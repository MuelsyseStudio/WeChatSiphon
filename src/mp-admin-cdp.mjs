/**
 * Zero-dependency Chromium / Microsoft Edge CDP Adapter for WeChat MP Admin Account Search (mp.weixin.qq.com)
 *
 * Uses the user's own visibly logged-in WeChat Official Account backend session (persistent profile
 * under data/mp-admin-profile/ on CDP port 9224) to search target official accounts by nickname via
 * `/cgi-bin/searchbiz?action=search_biz&...` and convert `fakeid` (__biz) into `MP_WXS_<digits>`
 * for Channel 1 (WeRead full-history archive & multi-account auto-subscriptions).
 *
 * Note: WeChat officially restricted/closed cross-account `/cgi-bin/appmsg` & `/cgi-bin/appmsgpublish`
 * `list_ex` endpoints in July 2026; this module focuses strictly on the working `searchbiz` lookup.
 * Strictly compliant: user scans QR themselves; never bypasses auth, CAPTCHAs, or rate limits.
 */
import { randomUUID } from "node:crypto";
import fsSync from "node:fs";
import fs from "node:fs/promises";
import path from "node:path";
import {
  detectWeReadSoftError,
  detectWechatBlockOrUnavailable,
  extractJsonErrorSignals,
  isWechatVerifyUrl,
} from "./html-to-md.mjs";
import {
  CdpClient,
  DATA_DIR,
  ERROR_KINDS,
  IN_PAGE_BOUNDED_BODY_JS,
  abortableSleep,
  attachCdpVerifyRedirectGuard,
  bizToWeReadBookId,
  buildCdpLaunchArgs,
  buildInPageAbortCleanupJs,
  buildInPageAbortRegisterJs,
  classifyCdpOrNetworkError,
  ensureWindowsWindowVisibleAndFront,
  fetchCdpJson,
  findChromiumExecutable,
  isBlankOrNewTabUrl,
  isQrRectAlignedWithClip,
  isSameOriginUrl,
  launchVisibleBrowserProcess,
  resolveLiveTargetUrlBeforeClose,
  runWithCdpLock,
} from "./weread-cdp.mjs";

export const MP_ADMIN_ORIGIN = "https://mp.weixin.qq.com";
export const MP_ADMIN_PROFILE_DIR = path.join(DATA_DIR, "mp-admin-profile");
export const MP_ADMIN_CDP_PORT = Number(process.env.MP_ADMIN_CDP_PORT || 9224);

export function buildMpAdminLaunchArgs({
  port = MP_ADMIN_CDP_PORT,
  profileDir = MP_ADMIN_PROFILE_DIR,
  originUrl = `${MP_ADMIN_ORIGIN}/`,
  windowPosition = "160,100",
  windowSize = "1180,820",
} = {}) {
  return buildCdpLaunchArgs({
    port: Number(port) || MP_ADMIN_CDP_PORT,
    profileDir,
    originUrl,
    windowPosition,
    windowSize,
  });
}

export function formatMpAdminError(ret, errMsg = "") {
  const code = Number(ret);
  if (code === 200013) {
    return "触发公众号后台接口频控 (200013: freq control)，已按合规策略立即停止。请等待 15~30 分钟并调大等待间隔后再继续";
  }
  if (code === 200003 || code === 200040) {
    return `公众号后台登录已过期或 token 失效 (${code}${errMsg ? `: ${errMsg}` : ""})，请重新点击「登录公众号后台」扫码`;
  }
  if (code === 200002) {
    return `公众号后台参数无效 (${code}${errMsg ? `: ${errMsg}` : ""})，请确认公众号 __biz / fakeid 或名称是否正确`;
  }
  return `公众号后台接口返回错误 (${ret}${errMsg ? `: ${errMsg}` : ""})`;
}

export async function ensureMpAdminBrowserRunning({
  autoLaunch = true,
  ensureVisible = false,
  port = MP_ADMIN_CDP_PORT,
  signal = null,
} = {}) {
  if (signal?.aborted) {
    throw Object.assign(new Error("用户手动中止任务"), {
      code: ERROR_KINDS.ABORTED,
      errorKind: ERROR_KINDS.ABORTED,
    });
  }
  const existing = await fetchCdpJson("/json/version", { timeoutMs: 900, port, signal });
  if (signal?.aborted) {
    throw Object.assign(new Error("用户手动中止任务"), {
      code: ERROR_KINDS.ABORTED,
      errorKind: ERROR_KINDS.ABORTED,
    });
  }
  if (existing && existing.webSocketDebuggerUrl) {
    if (ensureVisible && process.platform === "win32") {
      await ensureWindowsWindowVisibleAndFront(port).catch(() => {});
    }
    return { running: true, launchedNow: false, version: existing };
  }

  if (!autoLaunch) {
    return { running: false, launchedNow: false, version: null };
  }

  const { executablePath, browserName } = findChromiumExecutable();
  if (!executablePath) {
    throw new Error(
      "未在本机找到 Microsoft Edge 或 Google Chrome，请安装 Edge/Chrome 或设置环境变量 WEREAD_BROWSER_PATH"
    );
  }

  await fs.mkdir(MP_ADMIN_PROFILE_DIR, { recursive: true });

  const launchArgs = buildMpAdminLaunchArgs({
    port,
    profileDir: MP_ADMIN_PROFILE_DIR,
  });

  await launchVisibleBrowserProcess(executablePath, launchArgs);

  const deadline = Date.now() + 15000;
  while (Date.now() < deadline) {
    if (signal?.aborted) {
      throw Object.assign(new Error("用户手动中止任务"), {
        code: ERROR_KINDS.ABORTED,
        errorKind: ERROR_KINDS.ABORTED,
      });
    }
    await abortableSleep(300, signal);
    if (signal?.aborted) {
      throw Object.assign(new Error("用户手动中止任务"), {
        code: ERROR_KINDS.ABORTED,
        errorKind: ERROR_KINDS.ABORTED,
      });
    }
    const ver = await fetchCdpJson("/json/version", { timeoutMs: 900, port, signal });
    if (signal?.aborted) {
      throw Object.assign(new Error("用户手动中止任务"), {
        code: ERROR_KINDS.ABORTED,
        errorKind: ERROR_KINDS.ABORTED,
      });
    }
    if (ver && ver.webSocketDebuggerUrl) {
      if (ensureVisible && process.platform === "win32") {
        await abortableSleep(500, signal);
        await ensureWindowsWindowVisibleAndFront(port).catch(() => {});
      }
      return { running: true, launchedNow: true, browserName, version: ver };
    }
  }

  throw new Error(
    `已尝试启动 ${browserName} 打开公众号后台，但 15 秒内未能连上调试端口 127.0.0.1:${port}。`
  );
}

export class MpAdminSession {
  constructor({ port = MP_ADMIN_CDP_PORT } = {}) {
    this.port = port;
    this.version = null;
    this.pageTarget = null;
    this.targetId = "";
    this.cdp = null;
    this._targetInvalidated = false;
    this._unresponsiveTargetIds = new Set();
    this.token = "";
    this.accountName = "";
  }

  _markTargetUnresponsive(targetId) {
    const id = String(targetId || "").trim();
    if (!id) return;
    this._unresponsiveTargetIds.delete(id);
    this._unresponsiveTargetIds.add(id);
    while (this._unresponsiveTargetIds.size > 50) {
      const oldest = this._unresponsiveTargetIds.values().next().value;
      this._unresponsiveTargetIds.delete(oldest);
    }
  }

  isConnected() {
    return Boolean(this.cdp && !this.cdp.closed && !this._targetInvalidated);
  }

  async connect({ autoLaunch = true, bringToFront = false, createTargetIfMissing = true, signal = null } = {}) {
    return await runWithCdpLock(
      this.port,
      async () => {
        if (signal?.aborted) {
          throw Object.assign(new Error("用户手动中止任务"), {
            code: ERROR_KINDS.ABORTED,
            errorKind: ERROR_KINDS.ABORTED,
          });
        }
        if (this.cdp) {
          if (this.cdp.unresponsiveTarget && this.targetId) {
            this._markTargetUnresponsive(this.targetId);
          }
          this.cdp.close();
          this.cdp = null;
        }
        this.pageTarget = null;
        this.targetId = "";
        this._targetInvalidated = false;

        const boot = await ensureMpAdminBrowserRunning({
          autoLaunch,
          ensureVisible: bringToFront,
          port: this.port,
          signal,
        });
        if (!boot.running || !boot.version) {
          return { connected: false, launchedNow: false };
        }
        this.version = boot.version;

        let targets = (await fetchCdpJson("/json/list", { timeoutMs: 2500, port: this.port, signal })) || [];
        if (this._unresponsiveTargetIds.size > 0 && this.version?.webSocketDebuggerUrl) {
          const deadIdsInList = [];
          for (const id of this._unresponsiveTargetIds) {
            const match = targets.find((t) => String(t.id || t.targetId || "") === id);
            if (!match) continue;
            if (
              typeof match.url === "string" &&
              (isSameOriginUrl(match.url, MP_ADMIN_ORIGIN) || isBlankOrNewTabUrl(match.url))
            ) {
              deadIdsInList.push(id);
            }
          }
          if (deadIdsInList.length > 0) {
            const browserCdp = new CdpClient();
            try {
              await browserCdp.connect(this.version.webSocketDebuggerUrl, 2500, { signal });
              for (const deadId of deadIdsInList) {
                const liveUrl = await resolveLiveTargetUrlBeforeClose(browserCdp, deadId, {
                  port: this.port,
                  signal,
                });
                if (
                  typeof liveUrl === "string" &&
                  (isSameOriginUrl(liveUrl, MP_ADMIN_ORIGIN) || isBlankOrNewTabUrl(liveUrl))
                ) {
                  await browserCdp.send("Target.closeTarget", { targetId: deadId }, 2000, { signal }).catch(() => {});
                }
              }
            } catch (err) {
              if (signal?.aborted || err?.code === ERROR_KINDS.ABORTED || err?.errorKind === ERROR_KINDS.ABORTED) {
                throw err;
              }
              // Ignore browser closeTarget failures; deadIds remain excluded via _unresponsiveTargetIds
            } finally {
              browserCdp.close();
            }
          }
        }
        let page = targets.find(
          (t) =>
            t.type === "page" &&
            Boolean(t.webSocketDebuggerUrl) &&
            !this._unresponsiveTargetIds.has(String(t.id || t.targetId || "")) &&
            typeof t.url === "string" &&
            isSameOriginUrl(t.url, MP_ADMIN_ORIGIN)
        );

        let createdDedicated = false;
        if (!page) {
          if (!createTargetIfMissing) return { connected: false, noMatchingTarget: true };
          createdDedicated = true;
          page = await this._createDedicatedPageTarget({ preExistingTargets: targets, signal });
        }

        if (!page || !page.webSocketDebuggerUrl) {
          throw Object.assign(new Error("未能定位公众号后台浏览器标签页，请重新点击「登录公众号后台」"), {
            code: ERROR_KINDS.CDP_DISCONNECTED,
            errorKind: ERROR_KINDS.CDP_DISCONNECTED,
          });
        }

        const attachToTarget = async (targetPage) => {
          this.pageTarget = targetPage;
          this.targetId = String(targetPage.id || targetPage.targetId || "");
          const client = new CdpClient();
          client.targetId = this.targetId;
          this.cdp = client;
          await client.connect(targetPage.webSocketDebuggerUrl, 10000, { signal });
          const attachedTargetId = this.targetId;
          client.onClose(() => {
            this._targetInvalidated = true;
            this.pageTarget = null;
            if (client.unresponsiveTarget && attachedTargetId) {
              this._markTargetUnresponsive(attachedTargetId);
            }
          });
          await client.send("Page.enable", {}, 8000, { signal }).catch(() => {});
          await client.send("Network.enable", {}, 3000, { signal }).catch(() => {});
          await client.send("Target.setDiscoverTargets", { discover: true }, 3000, { signal }).catch(() => {});
        };

        await attachToTarget(page);

        let currentHref = String(
          (await this.cdp
            .evaluate("String(location.href || '')", { awaitPromise: false, timeoutMs: 4000, signal })
            .catch(() => "")) || ""
        );
        if (signal?.aborted) {
          throw Object.assign(new Error("用户手动中止任务"), {
            code: ERROR_KINDS.ABORTED,
            errorKind: ERROR_KINDS.ABORTED,
          });
        }
        if (!this.isConnected()) {
          throw Object.assign(new Error("公众号后台标签页连接异常，请重试"), {
            code: ERROR_KINDS.CDP_DISCONNECTED,
            errorKind: ERROR_KINDS.CDP_DISCONNECTED,
          });
        }
        if (!createdDedicated && !isSameOriginUrl(currentHref, MP_ADMIN_ORIGIN)) {
          if (this.cdp.unresponsiveTarget && this.targetId) {
            this._markTargetUnresponsive(this.targetId);
          }
          this.cdp.close();
          this.cdp = null;
          this._targetInvalidated = false;
          this.pageTarget = null;
          this.targetId = "";
          if (!createTargetIfMissing) return { connected: false, noMatchingTarget: true };
          createdDedicated = true;
          const latestTargets = (await fetchCdpJson("/json/list", { timeoutMs: 2500, port: this.port })) || targets;
          page = await this._createDedicatedPageTarget({ preExistingTargets: latestTargets, signal });
          if (!page || !page.webSocketDebuggerUrl) {
            throw Object.assign(new Error("未能定位公众号后台浏览器标签页，请重新点击「登录公众号后台」"), {
              code: ERROR_KINDS.CDP_DISCONNECTED,
              errorKind: ERROR_KINDS.CDP_DISCONNECTED,
            });
          }
          await attachToTarget(page);
          currentHref = String(
            (await this.cdp
              .evaluate("String(location.href || '')", { awaitPromise: false, timeoutMs: 4000, signal })
              .catch(() => "")) || ""
          );
          if (signal?.aborted) {
            throw Object.assign(new Error("用户手动中止任务"), {
              code: ERROR_KINDS.ABORTED,
              errorKind: ERROR_KINDS.ABORTED,
            });
          }
          if (!this.isConnected()) {
            throw Object.assign(new Error("公众号后台标签页连接异常，请重试"), {
              code: ERROR_KINDS.CDP_DISCONNECTED,
              errorKind: ERROR_KINDS.CDP_DISCONNECTED,
            });
          }
        }
        if (createdDedicated && !isSameOriginUrl(currentHref, MP_ADMIN_ORIGIN)) {
          await this.cdp.send("Page.navigate", { url: `${MP_ADMIN_ORIGIN}/` }, 15000, { signal });
          const navDeadline = Date.now() + 15000;
          while (Date.now() < navDeadline) {
            if (signal?.aborted) {
              throw Object.assign(new Error("用户手动中止任务"), {
                code: ERROR_KINDS.ABORTED,
                errorKind: ERROR_KINDS.ABORTED,
              });
            }
            if (!this.isConnected()) {
              throw Object.assign(new Error("公众号后台标签页在加载期间断开"), {
                code: ERROR_KINDS.CDP_DISCONNECTED,
                errorKind: ERROR_KINDS.CDP_DISCONNECTED,
              });
            }
            await abortableSleep(350, signal);
            if (signal?.aborted) {
              throw Object.assign(new Error("用户手动中止任务"), {
                code: ERROR_KINDS.ABORTED,
                errorKind: ERROR_KINDS.ABORTED,
              });
            }
            const st = await this.cdp
              .evaluate("({ href: location.href, ready: document.readyState })", {
                awaitPromise: false,
                timeoutMs: 4000,
                signal,
              })
              .catch(() => null);
            if (st && isSameOriginUrl(st.href, MP_ADMIN_ORIGIN) && st.ready !== "loading") break;
          }
        }

        if (bringToFront && this.isConnected()) {
          await this.cdp.send("Page.bringToFront", {}, 5000, { signal }).catch(() => {});
        }
        return { connected: true, launchedNow: boot.launchedNow, browserName: boot.browserName || "" };
      },
      { signal }
    );
  }

  async _createDedicatedPageTarget({ preExistingTargets = [], signal = null } = {}) {
    const preExistingIds = new Set(
      (Array.isArray(preExistingTargets) ? preExistingTargets : []).map((t) => String(t?.id || ""))
    );
    const browserCdp = new CdpClient();
    await browserCdp.connect(this.version.webSocketDebuggerUrl, 8000, { signal });
    try {
      const created = await browserCdp.send("Target.createTarget", { url: `${MP_ADMIN_ORIGIN}/` }, 8000, { signal });
      const targetId = String(created?.targetId || "");
      let page = null;
      const deadline = Date.now() + 2000;
      while (Date.now() < deadline) {
        if (signal?.aborted) {
          throw Object.assign(new Error("用户手动中止任务"), {
            code: ERROR_KINDS.ABORTED,
            errorKind: ERROR_KINDS.ABORTED,
          });
        }
        await abortableSleep(200, signal);
        if (signal?.aborted) {
          throw Object.assign(new Error("用户手动中止任务"), {
            code: ERROR_KINDS.ABORTED,
            errorKind: ERROR_KINDS.ABORTED,
          });
        }
        const targets = (await fetchCdpJson("/json/list", { timeoutMs: 2500, port: this.port })) || [];
        if (targetId) {
          page = targets.find((t) => t.id === targetId && t.webSocketDebuggerUrl);
          if (page) break;
        } else {
          page = targets.find(
            (t) =>
              t.type === "page" &&
              Boolean(t.webSocketDebuggerUrl) &&
              !preExistingIds.has(String(t.id || "")) &&
              !this._unresponsiveTargetIds.has(String(t.id || t.targetId || "")) &&
              (isSameOriginUrl(t.url, MP_ADMIN_ORIGIN) || isBlankOrNewTabUrl(t.url))
          );
          if (page) break;
        }
      }
      return page;
    } finally {
      browserCdp.close();
    }
  }

  async ensureConnected({ autoLaunch = false, bringToFront = false, signal = null } = {}) {
    return await runWithCdpLock(
      this.port,
      async () => {
        if (signal?.aborted) {
          throw Object.assign(new Error("用户手动中止任务"), {
            code: ERROR_KINDS.ABORTED,
            errorKind: ERROR_KINDS.ABORTED,
          });
        }
        if (this.isConnected()) {
          const alive = await this.cdp.ping(3000, { signal });
          if (signal?.aborted) {
            throw Object.assign(new Error("用户手动中止任务"), {
              code: ERROR_KINDS.ABORTED,
              errorKind: ERROR_KINDS.ABORTED,
            });
          }
          if (alive) {
            if (bringToFront) {
              await this.cdp.send("Page.bringToFront", {}, 5000, { signal }).catch((err) => {
                if (signal?.aborted || err?.code === ERROR_KINDS.ABORTED || err?.errorKind === ERROR_KINDS.ABORTED) {
                  throw err?.code === ERROR_KINDS.ABORTED
                    ? err
                    : Object.assign(new Error("用户手动中止任务"), {
                        code: ERROR_KINDS.ABORTED,
                        errorKind: ERROR_KINDS.ABORTED,
                      });
                }
              });
            }
            if (signal?.aborted) {
              throw Object.assign(new Error("用户手动中止任务"), {
                code: ERROR_KINDS.ABORTED,
                errorKind: ERROR_KINDS.ABORTED,
              });
            }
            return { connected: true, launchedNow: false, reconnected: false };
          }
          if (this.targetId) {
            this._markTargetUnresponsive(this.targetId);
          }
          this.close();
        }
        const conn = await this.connect({ autoLaunch, bringToFront, signal });
        return { ...conn, reconnected: Boolean(conn.connected) };
      },
      { signal }
    );
  }

  async reconnect({ autoLaunch = true, bringToFront = false, signal = null } = {}) {
    return await runWithCdpLock(
      this.port,
      async () => {
        if (this.cdp?.unresponsiveTarget && this.targetId) {
          this._markTargetUnresponsive(this.targetId);
        }
        this.close();
        this.version = null;
        return await this.connect({ autoLaunch, bringToFront, signal });
      },
      { signal }
    );
  }

  async _readCookieSummary({ signal = null } = {}) {
    if (signal?.aborted) {
      return { hasSessionCookie: false, cookieFetchError: true, aborted: true };
    }
    if (!this.isConnected()) {
      return { hasSessionCookie: false, cookieFetchError: true };
    }
    try {
      const cookieRes = await this.cdp.send("Network.getCookies", { urls: [MP_ADMIN_ORIGIN] }, 8000, { signal });
      const cookies = Array.isArray(cookieRes?.cookies) ? cookieRes.cookies : [];
      const byName = new Map(cookies.map((c) => [c.name, c.value]));
      const hasSessionCookie = Boolean(byName.get("slave_sid") && byName.get("slave_user"));
      return { hasSessionCookie, cookieFetchError: false };
    } catch (err) {
      return {
        hasSessionCookie: false,
        cookieFetchError: true,
        aborted: Boolean(signal?.aborted || err?.code === ERROR_KINDS.ABORTED),
      };
    }
  }

  async _readPageState({ signal = null } = {}) {
    if (!this.isConnected() || signal?.aborted) {
      return { href: "", token: "", nick: "", scanTip: "", ready: "" };
    }
    return await this.cdp
      .evaluate(
        `(() => {
          const href = String(location.href || '');
          const m = href.match(/[?&]token=(\\d+)/);
          const wxToken = (typeof window.wx === 'object' && window.wx?.data?.t) ? String(window.wx.data.t) : '';
          const nick =
            document.querySelector('.weui-desktop-account__nickname')?.textContent?.trim() ||
            document.querySelector('.account_name')?.textContent?.trim() ||
            (typeof window.wx === 'object' && window.wx?.cgiData?.nick_name) ||
            '';
          const scanTip =
            document.querySelector('.login__type__container__scan__info, .login_err_panel, .qrcode_login_status')?.textContent?.replace(/\\s+/g, ' ')?.trim() || '';
          return { href, token: m ? m[1] : wxToken, nick: String(nick || '').trim(), scanTip, ready: String(document.readyState || '') };
        })()`,
        { awaitPromise: false, timeoutMs: 4000, signal }
      )
      .catch(() => ({ href: "", token: "", nick: "", scanTip: "", ready: "" }));
  }

  async checkLogin({ probeApi = false, _allowOffOriginRetry = true, signal = null } = {}) {
    return await runWithCdpLock(
      this.port,
      async () => {
        if (signal?.aborted) {
          return {
            browserRunning: this.isConnected(),
            loggedIn: false,
            token: "",
            accountName: "",
            expired: false,
            probeFailed: false,
            aborted: true,
            errorKind: ERROR_KINDS.ABORTED,
            errMsg: "用户手动中止任务",
          };
        }
        if (!this.isConnected()) {
          return {
            browserRunning: false,
            loggedIn: false,
            token: "",
            accountName: "",
            expired: false,
            probeFailed: Boolean(probeApi),
            transientError: Boolean(probeApi),
            errorKind: ERROR_KINDS.CDP_DISCONNECTED,
          };
        }

        const { hasSessionCookie, cookieFetchError, aborted: cookieAborted } = await this._readCookieSummary({ signal });
        if (cookieAborted || signal?.aborted) {
          return {
            browserRunning: this.isConnected(),
            loggedIn: false,
            token: "",
            accountName: "",
            expired: false,
            probeFailed: false,
            aborted: true,
            errorKind: ERROR_KINDS.ABORTED,
            errMsg: "用户手动中止任务",
          };
        }
        if (!this.isConnected() || cookieFetchError) {
          return {
            browserRunning: this.isConnected(),
            loggedIn: false,
            token: "",
            accountName: "",
            expired: false,
            probeFailed: Boolean(probeApi),
            transientError: Boolean(probeApi),
            errorKind: this.isConnected() ? ERROR_KINDS.NETWORK_ERROR : ERROR_KINDS.CDP_DISCONNECTED,
          };
        }

        let st = await this._readPageState({ signal });

        // If cookies exist on disk (reopened browser) and page hasn't redirected to /cgi-bin/home yet, reload root once
        if (!st.token && hasSessionCookie && probeApi) {
          if (!isSameOriginUrl(st.href, MP_ADMIN_ORIGIN)) {
            this.close();
            try {
              const sw = await this.connect({ autoLaunch: false, bringToFront: false, signal });
              if (!sw?.connected || !this.isConnected()) {
                return {
                  browserRunning: false,
                  loggedIn: false,
                  token: "",
                  accountName: st.nick || "",
                  expired: false,
                  probeFailed: true,
                  transientError: true,
                  errorKind: ERROR_KINDS.CDP_DISCONNECTED,
                  errMsg: "公众号后台标签页已离开目标域名，且未能切换至专用标签页",
                };
              }
              st = await this._readPageState({ signal });
            } catch (swErr) {
              if (signal?.aborted || swErr?.code === ERROR_KINDS.ABORTED) {
                return {
                  browserRunning: this.isConnected(),
                  loggedIn: false,
                  token: "",
                  accountName: st.nick || "",
                  expired: false,
                  probeFailed: false,
                  aborted: true,
                  errorKind: ERROR_KINDS.ABORTED,
                  errMsg: "用户手动中止任务",
                };
              }
              return {
                browserRunning: false,
                loggedIn: false,
                token: "",
                accountName: st.nick || "",
                expired: false,
                probeFailed: true,
                transientError: true,
                errorKind: swErr?.code || classifyCdpOrNetworkError(swErr) || ERROR_KINDS.CDP_DISCONNECTED,
                errMsg: swErr?.message || "公众号后台专用标签页切换失败",
              };
            }
          }
        }
        if (!st.token && hasSessionCookie && probeApi) {
          let navErr = null;
          try {
            const navRes = await this.cdp.send("Page.navigate", { url: `${MP_ADMIN_ORIGIN}/` }, 15000, { signal });
            if (navRes?.errorText && navRes.errorText !== "net::ERR_ABORTED") {
              navErr = Object.assign(new Error(navRes.errorText), {
                code: classifyCdpOrNetworkError(navRes.errorText) || ERROR_KINDS.NETWORK_ERROR,
              });
            }
          } catch (err) {
            navErr = err;
          }
          if (signal?.aborted || navErr?.code === ERROR_KINDS.ABORTED) {
            return {
              browserRunning: this.isConnected(),
              loggedIn: false,
              token: "",
              accountName: st.nick || "",
              expired: false,
              probeFailed: false,
              aborted: true,
              errorKind: ERROR_KINDS.ABORTED,
              errMsg: "用户手动中止任务",
            };
          }
          if (navErr) {
            const errorKind =
              !this.isConnected() || navErr?.code === ERROR_KINDS.CDP_DISCONNECTED
                ? ERROR_KINDS.CDP_DISCONNECTED
                : navErr?.code || classifyCdpOrNetworkError(navErr) || ERROR_KINDS.NETWORK_ERROR;
            return {
              browserRunning: this.isConnected() && errorKind !== ERROR_KINDS.CDP_DISCONNECTED,
              loggedIn: false,
              token: "",
              accountName: st.nick || "",
              expired: false,
              probeFailed: true,
              transientError: true,
              errorKind,
              errMsg: navErr?.message || "公众号后台页面导航超时或失败",
            };
          }
          const deadline = Date.now() + 6000;
          while (Date.now() < deadline) {
            if (signal?.aborted || !this.isConnected()) break;
            await abortableSleep(400, signal);
            if (signal?.aborted) break;
            st = await this._readPageState({ signal });
            if (st.token) break;
          }
          if (signal?.aborted) {
            return {
              browserRunning: this.isConnected(),
              loggedIn: false,
              token: "",
              accountName: st.nick || "",
              expired: false,
              probeFailed: false,
              aborted: true,
              errorKind: ERROR_KINDS.ABORTED,
              errMsg: "用户手动中止任务",
            };
          }
        }

      if (!this.isConnected()) {
        return {
          browserRunning: false,
          loggedIn: false,
          token: "",
          accountName: "",
          expired: false,
          probeFailed: Boolean(probeApi),
          transientError: true,
          errorKind: ERROR_KINDS.CDP_DISCONNECTED,
        };
      }

      if (!st.token || !hasSessionCookie) {
        this.token = "";
        return {
          browserRunning: this.isConnected(),
          loggedIn: false,
          token: "",
          accountName: "",
          expired: Boolean(st.token && !hasSessionCookie),
          scanTip: st.scanTip || "",
        };
      }

      // Optional lightweight liveness check on /cgi-bin/home (does NOT spend searchbiz quota)
      if (probeApi) {
        const probeAbortToken = randomUUID();
        const verifyGuard = attachCdpVerifyRedirectGuard(this.cdp, probeAbortToken);
        try {
          let probe;
          try {
            probe = await this.cdp.evaluate(
              `(async () => {
                if (typeof location === 'object' && location !== null && location.origin !== ${JSON.stringify(MP_ADMIN_ORIGIN)}) {
                  return { ok: false, offOrigin: true, status: 0, error: 'off_origin' };
                }
                const ac = new AbortController();
                ${buildInPageAbortRegisterJs(probeAbortToken, "ac")}
                const timer = setTimeout(() => ac.abort(new Error('inpage_timeout')), 9000);
                let gotStatus = 0;
                let gotOk = false;
                let gotFinalUrl = '';
                ${IN_PAGE_BOUNDED_BODY_JS}
                try {
                  const res = await fetch('/cgi-bin/home?t=home/index&lang=zh_CN&token=' + encodeURIComponent(${JSON.stringify(
                    st.token
                  )}), { credentials: 'include', redirect: 'manual', signal: ac.signal });
                  const gotType = String(res.type || '');
                  gotStatus = Number(res.status || 0);
                  gotOk = Boolean(res.ok);
                  gotFinalUrl = String(res.url || '');
                  const gotLocation = (res.headers && typeof res.headers.get === 'function' ? res.headers.get('location') : '') || '';
                  if (gotType === 'opaqueredirect' || (gotStatus >= 300 && gotStatus < 400)) {
                    try { res.body && res.body.cancel && res.body.cancel().catch(() => {}); } catch {}
                    return {
                      ok: false,
                      status: gotStatus || 0,
                      finalUrl: gotFinalUrl || String(gotLocation || ''),
                      redirectBlocked: true,
                      opaqueredirect: gotType === 'opaqueredirect',
                      redirectLocation: String(gotLocation || ''),
                      error: '请求触发非预期重定向 (' + (gotType === 'opaqueredirect' ? 'opaqueredirect' : ('HTTP ' + gotStatus)) + ')'
                    };
                  }
                  const bRes = gotStatus === 429
                    ? await readBoundedBody(res, ac, 3000, 65536)
                    : await readBoundedBody(res, ac, 0, 2097152);
                  const txt = bRes.text || '';
                  const bodyTimedOut = Boolean(bRes.timedOut);
                  if (gotStatus !== 429 && bodyTimedOut) {
                    return {
                      ok: false,
                      status: gotStatus || 0,
                      finalUrl: gotFinalUrl,
                      aborted: true,
                      error: '请求超时 (9000ms)',
                      isLogin: false,
                      textHead: txt.slice(0, 8192)
                    };
                  }
                  const isLogin = /scanloginqrcode|login_frame|重新登录|登录超时/.test(txt) && !/weui-desktop-account__nickname|nick_name/.test(txt);
                  return {
                    ok: gotStatus === 429 ? false : gotOk,
                    status: gotStatus,
                    finalUrl: gotFinalUrl,
                    ...(gotStatus === 429 ? { rateLimited: true, bodyTimedOut } : {}),
                    isLogin,
                    textHead: txt.slice(0, 8192)
                  };
                } catch (e) {
                  if (gotStatus === 429) {
                    return { ok: false, status: 429, finalUrl: gotFinalUrl, rateLimited: true, bodyTimedOut: true, isLogin: false, textHead: '' };
                  }
                  const aborted = ac.signal.aborted || (e && e.name === 'AbortError');
                  return { ok: false, status: gotStatus || 0, finalUrl: gotFinalUrl, aborted, error: aborted ? '请求超时 (9000ms)' : String(e && e.message || e) };
                } finally {
                  clearTimeout(timer);
                  ${buildInPageAbortCleanupJs(probeAbortToken, "ac")}
                }
              })()`,
              { awaitPromise: true, timeoutMs: 12000, signal, abortToken: probeAbortToken }
            );
          } catch (evalErr) {
            if (verifyGuard.verifyRedirected && !signal?.aborted) {
              probe = { ok: false, status: 200, finalUrl: verifyGuard.verifyUrl, verifyRequired: true };
            } else {
              throw evalErr;
            }
          }
          if (verifyGuard.verifyRedirected && probe && !probe.verifyRequired) {
            probe = { ...probe, verifyRequired: true, finalUrl: verifyGuard.verifyUrl || probe.finalUrl };
          }
          if (probe?.offOrigin) {
            this.close();
            if (_allowOffOriginRetry && !signal?.aborted) {
              const sw = await this.connect({ autoLaunch: false, bringToFront: false, signal }).catch(() => ({
                connected: false,
              }));
              if (sw?.connected && this.isConnected()) {
                return await this.checkLogin({ probeApi, _allowOffOriginRetry: false, signal });
              }
            }
            return {
              browserRunning: false,
              loggedIn: false,
              token: "",
              accountName: st.nick || "",
              expired: false,
              probeFailed: true,
              transientError: true,
              errorKind: ERROR_KINDS.CDP_DISCONNECTED,
              errMsg: "公众号后台标签页已离开目标域名，连接已断开",
            };
          }
          const probeText = String(probe?.textHead || probe?.text || "");
          let probeJson = probe?.json || probe?.data || null;
          if (!probeJson && probeText.trim().startsWith("{")) {
            try {
              probeJson = JSON.parse(probeText);
            } catch {}
          }
          const probeErrSig = extractJsonErrorSignals(probeJson || probeText);
          const probeErrCode = probeErrSig.primaryCode;
          const probeJsonMsg = probeErrSig.primaryMsg || "";
          const soft = probeText ? detectWeReadSoftError(probeText) : { isError: false, kind: null, message: "" };
          const blk = probeText ? detectWechatBlockOrUnavailable(probeText) : { blocked: false };
          const hasPartialVerifyCode = /"(?:errCode|errcode|ret)"\s*:\s*"?-2041"?(?=\s*[,}\s]|$)/.test(probeText);
          const hasPartialRateCode = /"(?:errCode|errcode|ret)"\s*:\s*"?(?:-2013|200013)"?(?=\s*[,}\s]|$)/.test(probeText);

          if (
            probe?.verifyRequired ||
            isWechatVerifyUrl(probe?.redirectLocation) ||
            isWechatVerifyUrl(probe?.finalUrl) ||
            probeErrSig.hasVerify ||
            hasPartialVerifyCode ||
            soft.kind === "verify_required" ||
            (blk.blocked && blk.reason === "verification_required") ||
            /secitptpage\/verify|环境异常|完成验证后即可继续访问|ErrorNeedVerify/i.test(`${probeJsonMsg}\n${probeText}`)
          ) {
            this.token = "";
            return {
              browserRunning: this.isConnected(),
              loggedIn: false,
              token: "",
              accountName: st.nick || "",
              expired: false,
              probeFailed: true,
              transientError: false,
              verifyRequired: true,
              rateLimited: false,
              errCode: -2041,
              errorKind: ERROR_KINDS.VERIFY_REQUIRED,
              errMsg: soft.message || blk.message || probeErrSig.verifyMessage || probeJsonMsg || "公众号后台触发安全验证（环境异常），请稍后再试",
            };
          }
          if (
            probe?.status === 429 ||
            probe?.rateLimited ||
            probeErrSig.hasRateLimit ||
            hasPartialRateCode ||
            soft.kind === "rate_limit"
          ) {
            this.token = "";
            const rCode = probeErrSig.rateCode ?? (hasPartialRateCode ? -2013 : 429);
            return {
              browserRunning: this.isConnected(),
              loggedIn: false,
              token: "",
              accountName: st.nick || "",
              expired: false,
              probeFailed: true,
              transientError: false,
              verifyRequired: false,
              rateLimited: true,
              errCode: rCode,
              errorKind: ERROR_KINDS.RATE_LIMIT,
              errMsg: soft.message || probeErrSig.rateMessage || probeJsonMsg || formatMpAdminError(rCode) || "公众号后台请求过于频繁 (HTTP 429)，请稍后再试",
            };
          }
          if (
            probe?.isLogin ||
            probe?.status === 401 ||
            probeErrSig.hasAuthExpired
          ) {
            this.token = "";
            const authCode = probeErrSig.authCode;
            return {
              browserRunning: true,
              loggedIn: false,
              token: "",
              accountName: st.nick || "",
              expired: true,
              probeFailed: false,
              transientError: false,
              ...(authCode ? { errCode: authCode } : {}),
              errorKind: ERROR_KINDS.AUTH_EXPIRED,
              errMsg: probeJsonMsg || (authCode ? formatMpAdminError(authCode) : "公众号后台登录已失效，请重新微信扫码"),
            };
          }
          if (probeErrCode !== null && Number.isFinite(probeErrCode) && probeErrCode !== 0) {
            this.token = "";
            return {
              browserRunning: this.isConnected(),
              loggedIn: false,
              token: "",
              accountName: st.nick || "",
              expired: false,
              probeFailed: true,
              transientError: true,
              errCode: probeErrCode,
              errorKind: ERROR_KINDS.NETWORK_ERROR,
              errMsg: probeJsonMsg || formatMpAdminError(probeErrCode),
            };
          }
          if (probe?.redirectBlocked) {
            this.token = "";
            return {
              browserRunning: this.isConnected(),
              loggedIn: false,
              token: "",
              accountName: st.nick || "",
              expired: false,
              probeFailed: true,
              transientError: false,
              redirectBlocked: true,
              nonRetryable: true,
              errorKind: ERROR_KINDS.NETWORK_ERROR,
              errMsg: probe?.error || "公众号后台状态探测触发非预期重定向",
            };
          }
          if (!probe || probe.status === 0 || probe.aborted || probe.error || probe.status >= 500 || !probe.ok || probe.status >= 400) {
            const errorKind = !this.isConnected()
              ? ERROR_KINDS.CDP_DISCONNECTED
              : classifyCdpOrNetworkError(probe) || ERROR_KINDS.NETWORK_ERROR;
            return {
              browserRunning: this.isConnected(),
              loggedIn: false,
              token: "",
              accountName: st.nick || "",
              expired: false,
              probeFailed: true,
              transientError: true,
              errorKind,
              errMsg: probe?.error || `公众号后台状态探测异常 (HTTP ${probe?.status || 0})`,
            };
          }
        } catch (err) {
          if (signal?.aborted || err?.code === ERROR_KINDS.ABORTED) {
            return {
              browserRunning: this.isConnected(),
              loggedIn: false,
              token: "",
              accountName: st.nick || "",
              expired: false,
              probeFailed: false,
              aborted: true,
              errorKind: ERROR_KINDS.ABORTED,
              errMsg: "用户手动中止任务",
            };
          }
          const errorKind =
            err?.code ||
            (!this.isConnected() ? ERROR_KINDS.CDP_DISCONNECTED : classifyCdpOrNetworkError(err)) ||
            ERROR_KINDS.NETWORK_ERROR;
          return {
            browserRunning: this.isConnected() && errorKind !== ERROR_KINDS.CDP_DISCONNECTED,
            loggedIn: false,
            token: "",
            accountName: st.nick || "",
            expired: false,
            probeFailed: true,
            transientError: true,
            errorKind,
            errMsg: err?.message || "公众号后台状态探测失败",
          };
        } finally {
          verifyGuard.dispose();
        }
      }

      this.token = st.token;
      this.accountName = st.nick || "";
      return {
        browserRunning: true,
        loggedIn: true,
        token: this.token,
        accountName: this.accountName,
        expired: false,
        probeFailed: false,
        transientError: false,
        errorKind: null,
      };
    },
    { signal }
  );
  }

  /**
   * Capture a crisp PNG of the MP Admin QR login box (https://mp.weixin.qq.com/) for inline workbench modal display.
   */
  async captureLoginQr({ forceRefresh = false, _allowOffOriginRetry = true, signal = null } = {}) {
    return await runWithCdpLock(
      this.port,
      async () => {
        if (signal?.aborted) {
          throw Object.assign(new Error("用户手动中止任务"), {
            code: ERROR_KINDS.ABORTED,
            errorKind: ERROR_KINDS.ABORTED,
          });
        }
        if (!this.cdp || this.cdp.closed) return { ok: false, reason: "not_connected" };

        const handleMidFlowOffOrigin = async () => {
          this.close();
          if (_allowOffOriginRetry && !signal?.aborted) {
            const sw = await this.connect({ autoLaunch: false, bringToFront: false, signal }).catch(() => ({ connected: false }));
            if (signal?.aborted) {
              throw Object.assign(new Error("用户手动中止任务"), {
                code: ERROR_KINDS.ABORTED,
                errorKind: ERROR_KINDS.ABORTED,
              });
            }
            if (sw?.connected && this.isConnected()) {
              return await this.captureLoginQr({
                forceRefresh,
                _allowOffOriginRetry: false,
                signal,
              });
            }
          }
          return { ok: false, reason: "off_origin" };
        };

        const atomicOriginAndNavExpr = `(() => {
          if (typeof location !== 'object' || !location || location.origin !== ${JSON.stringify(MP_ADMIN_ORIGIN)}) {
            return { offOrigin: true, origin: typeof location === 'object' && location ? String(location.origin || '') : '' };
          }
          const href = String(location.href || '');
          if (${JSON.stringify(Boolean(forceRefresh))} || /[?&]token=\\d+/.test(href)) {
            location.replace(${JSON.stringify(`${MP_ADMIN_ORIGIN}/`)});
            return { offOrigin: false, navigated: true };
          }
          return { offOrigin: false, navigated: false, ready: true };
        })()`;

        let navState = await this.cdp
          .evaluate(atomicOriginAndNavExpr, { awaitPromise: false, timeoutMs: 4000, signal })
          .catch(() => null);
        if (signal?.aborted) {
          throw Object.assign(new Error("用户手动中止任务"), {
            code: ERROR_KINDS.ABORTED,
            errorKind: ERROR_KINDS.ABORTED,
          });
        }
        if (!navState || typeof navState !== "object" || navState.offOrigin) {
          this.close();
          const sw = await this.connect({ autoLaunch: false, bringToFront: false, signal }).catch(() => ({ connected: false }));
          if (signal?.aborted) {
            throw Object.assign(new Error("用户手动中止任务"), {
              code: ERROR_KINDS.ABORTED,
              errorKind: ERROR_KINDS.ABORTED,
            });
          }
          if (!sw?.connected || !this.isConnected()) {
            return { ok: false, reason: "cdp_disconnected" };
          }
          navState = await this.cdp
            .evaluate(atomicOriginAndNavExpr, { awaitPromise: false, timeoutMs: 4000, signal })
            .catch(() => null);
          if (signal?.aborted) {
            throw Object.assign(new Error("用户手动中止任务"), {
              code: ERROR_KINDS.ABORTED,
              errorKind: ERROR_KINDS.ABORTED,
            });
          }
          if (!navState || typeof navState !== "object" || navState.offOrigin) {
            this.close();
            return { ok: false, reason: "off_origin" };
          }
        }

        if (navState.navigated) {
          await abortableSleep(800, signal);
          if (signal?.aborted) {
            throw Object.assign(new Error("用户手动中止任务"), {
              code: ERROR_KINDS.ABORTED,
              errorKind: ERROR_KINDS.ABORTED,
            });
          }
        }

        // Wait up to 8s for login QR image to appear on https://mp.weixin.qq.com/
        let qrInfo = null;
        const deadline = Date.now() + 8000;
        while (Date.now() < deadline) {
          if (signal?.aborted) {
            throw Object.assign(new Error("用户手动中止任务"), {
              code: ERROR_KINDS.ABORTED,
              errorKind: ERROR_KINDS.ABORTED,
            });
          }
          await abortableSleep(400, signal);
          if (signal?.aborted) {
            throw Object.assign(new Error("用户手动中止任务"), {
              code: ERROR_KINDS.ABORTED,
              errorKind: ERROR_KINDS.ABORTED,
            });
          }
          if (!this.cdp || this.cdp.closed) return { ok: false, reason: "cdp_disconnected" };
          qrInfo = await this.cdp
            .evaluate(
              `(() => {
                if (typeof location !== 'object' || !location || location.origin !== ${JSON.stringify(MP_ADMIN_ORIGIN)}) {
                  return { offOrigin: true };
                }
                if (/[?&]token=\\d+/.test(location.href)) return { alreadyLoggedIn: true, origin: location.origin };
                // Click "使用账号登录" -> switch to QR if somehow on password tab
                const switchToScan = document.querySelector('.login__type__container__account .login__type__container__switch, [class*="switch_scan" i]');
                if (switchToScan && switchToScan.offsetParent !== null) {
                  switchToScan.click();
                }
                const img =
                  document.querySelector('img.login__type__container__scan__qrcode') ||
                  document.querySelector('img[src*="scanloginqrcode"]') ||
                  document.querySelector('img[src*="loginqrcode"]') ||
                  [...document.querySelectorAll('img')].find((im) => {
                    const r = im.getBoundingClientRect();
                    return r.width >= 110 && r.height >= 110 && r.width <= 320 && Math.abs(r.width - r.height) < 25 && im.complete && im.naturalWidth > 60 && im.closest('[class*="login" i], [class*="scan" i], [class*="qr" i]');
                  });
                if (!img || !img.complete || img.naturalWidth < 60) return null;
                const r = img.getBoundingClientRect();
                if (r.width < 80 || r.height < 80) return null;
                // Include a small margin around the QR code (or scan wrapper)
                const tip = document.querySelector('.login__type__container__scan__info, .login__type__container__scan__title')?.textContent?.replace(/\\s+/g, ' ')?.trim() || '';
                return {
                  origin: location.origin,
                  alreadyLoggedIn: false,
                  rect: { x: Math.max(0, r.left - 10), y: Math.max(0, r.top - 10), width: r.width + 20, height: r.height + 20 },
                  tip
                };
              })()`,
              { awaitPromise: false, timeoutMs: 4000, signal }
            )
            .catch(() => null);
          if (signal?.aborted) {
            throw Object.assign(new Error("用户手动中止任务"), {
              code: ERROR_KINDS.ABORTED,
              errorKind: ERROR_KINDS.ABORTED,
            });
          }
          if (qrInfo?.offOrigin) {
            return await handleMidFlowOffOrigin();
          }
          if (qrInfo?.alreadyLoggedIn) {
            return { ok: true, alreadyLoggedIn: true };
          }
          if (qrInfo?.rect) break;
        }

        if (
          !qrInfo?.rect ||
          !Number.isFinite(Number(qrInfo.rect.width)) ||
          !Number.isFinite(Number(qrInfo.rect.height)) ||
          Number(qrInfo.rect.width) < 100 ||
          Number(qrInfo.rect.height) < 100
        ) {
          return { ok: false, reason: "qr_not_found" };
        }
        if (qrInfo.origin && qrInfo.origin !== MP_ADMIN_ORIGIN) {
          return await handleMidFlowOffOrigin();
        }
        await this.cdp.send("Page.enable", {}, 3000, { signal }).catch(() => {});
        let navDrifted = false;
        const offNav =
          typeof this.cdp?.on === "function"
            ? this.cdp.on("Page.frameNavigated", (params) => {
                const isMainFrame = !params?.frame?.parentId;
                const navUrl = String(params?.frame?.url || params?.url || "");
                if (isMainFrame && (!navUrl || !isSameOriginUrl(navUrl, MP_ADMIN_ORIGIN))) {
                  navDrifted = true;
                }
              })
            : null;
        try {
          const preShotOrigin = await this.cdp
            .evaluate(
              `typeof location === 'object' && location ? String(location.origin || '') : ''`,
              { awaitPromise: false, timeoutMs: 3000, signal }
            )
            .catch(() => "");
          if (signal?.aborted) {
            throw Object.assign(new Error("用户手动中止任务"), {
              code: ERROR_KINDS.ABORTED,
              errorKind: ERROR_KINDS.ABORTED,
            });
          }
          if (navDrifted || preShotOrigin !== MP_ADMIN_ORIGIN) {
            return await handleMidFlowOffOrigin();
          }

          let targetClip = {
            x: Math.round(qrInfo.rect.x),
            y: Math.round(qrInfo.rect.y),
            width: Math.round(qrInfo.rect.width),
            height: Math.round(qrInfo.rect.height),
            scale: 1,
          };
          for (let shotAttempt = 0; shotAttempt < 2; shotAttempt++) {
            const shot = await this.cdp.send(
              "Page.captureScreenshot",
              {
                format: "png",
                clip: targetClip,
              },
              10000,
              { signal }
            );
            if (signal?.aborted) {
              throw Object.assign(new Error("用户手动中止任务"), {
                code: ERROR_KINDS.ABORTED,
                errorKind: ERROR_KINDS.ABORTED,
              });
            }
            if (navDrifted || !this.cdp || this.cdp.closed) {
              return await handleMidFlowOffOrigin();
            }
            const postShotOrigin = await this.cdp
              .evaluate(
                `typeof location === 'object' && location ? String(location.origin || '') : ''`,
                { awaitPromise: false, timeoutMs: 3000, signal }
              )
              .catch(() => "");
            if (signal?.aborted) {
              throw Object.assign(new Error("用户手动中止任务"), {
                code: ERROR_KINDS.ABORTED,
                errorKind: ERROR_KINDS.ABORTED,
              });
            }
            if (navDrifted || postShotOrigin !== MP_ADMIN_ORIGIN) {
              return await handleMidFlowOffOrigin();
            }
            const postShotQr = await this.cdp
              .evaluate(
                `(() => {
                  if (typeof location !== 'object' || !location || location.origin !== ${JSON.stringify(MP_ADMIN_ORIGIN)}) {
                    return { offOrigin: true };
                  }
                  if (/[?&]token=\\d+/.test(location.href)) return { alreadyLoggedIn: true, origin: location.origin };
                  const img =
                    document.querySelector('img.login__type__container__scan__qrcode') ||
                    document.querySelector('img[src*="scanloginqrcode"]') ||
                    document.querySelector('img[src*="loginqrcode"]') ||
                    [...document.querySelectorAll('img')].find((im) => {
                      const r = im.getBoundingClientRect();
                      return r.width >= 110 && r.height >= 110 && r.width <= 320 && Math.abs(r.width - r.height) < 25 && im.complete && im.naturalWidth > 60 && im.closest('[class*="login" i], [class*="scan" i], [class*="qr" i]');
                    });
                  const r = img ? img.getBoundingClientRect() : null;
                  return {
                    origin: location.origin,
                    alreadyLoggedIn: false,
                    hasQr: Boolean(img && r && r.width >= 80 && r.height >= 80),
                    rect: r ? { x: r.left, y: r.top, width: r.width, height: r.height } : null
                  };
                })()`,
                { awaitPromise: false, timeoutMs: 3000, signal }
              )
              .catch(() => null);
            if (signal?.aborted) {
              throw Object.assign(new Error("用户手动中止任务"), {
                code: ERROR_KINDS.ABORTED,
                errorKind: ERROR_KINDS.ABORTED,
              });
            }
            if (navDrifted || !postShotQr || postShotQr.offOrigin || (postShotQr.origin && postShotQr.origin !== MP_ADMIN_ORIGIN)) {
              return await handleMidFlowOffOrigin();
            }
            if (postShotQr.alreadyLoggedIn) {
              return { ok: true, alreadyLoggedIn: true };
            }
            const qrStillPresent =
              typeof postShotQr.hasQr === "boolean"
                ? postShotQr.hasQr
                : Boolean(
                    postShotQr.rect &&
                      Number(postShotQr.rect.width) >= 100 &&
                      Number(postShotQr.rect.height) >= 100
                  );
            if (!qrStillPresent) {
              return { ok: false, reason: "qr_not_found" };
            }
            const postRect = postShotQr.rect;
            if (!isQrRectAlignedWithClip(postRect, targetClip)) {
              if (
                shotAttempt === 0 &&
                postRect &&
                Number.isFinite(Number(postRect.x)) &&
                Number.isFinite(Number(postRect.y)) &&
                Number(postRect.width) >= 80 &&
                Number(postRect.height) >= 80
              ) {
                targetClip = {
                  x: Math.max(0, Math.round(Number(postRect.x) - 10)),
                  y: Math.max(0, Math.round(Number(postRect.y) - 10)),
                  width: Math.round(Number(postRect.width) + 20),
                  height: Math.round(Number(postRect.height) + 20),
                  scale: 1,
                };
                continue;
              }
              return { ok: false, reason: "qr_not_found" };
            }
            if (shot?.data) {
              return {
                ok: true,
                dataUrl: `data:image/png;base64,${shot.data}`,
                tip: qrInfo.tip || "",
              };
            }
            break;
          }
        } catch (shotErr) {
          if (signal?.aborted || shotErr?.code === ERROR_KINDS.ABORTED || shotErr?.errorKind === ERROR_KINDS.ABORTED) {
            throw shotErr;
          }
        } finally {
          if (offNav) offNav();
        }
        return { ok: false, reason: "screenshot_failed" };
      },
      { signal }
    );
  }

  /**
   * Search official accounts by nickname via /cgi-bin/searchbiz
   */
  async searchAccountByName(query, { count = 5, _allowReloadRetry = true, _allowOffOriginRetry = true, signal = null } = {}) {
    return await runWithCdpLock(
      this.port,
      async () => {
        if (signal?.aborted) {
          return {
            ok: false,
            ret: -1,
            status: 0,
            aborted: true,
            transientError: false,
            errorKind: ERROR_KINDS.ABORTED,
            errMsg: "用户手动中止任务",
          };
        }
        if (!this.isConnected()) {
          throw Object.assign(new Error("公众号后台连接已断开"), {
            code: ERROR_KINDS.CDP_DISCONNECTED,
            errorKind: ERROR_KINDS.CDP_DISCONNECTED,
          });
        }
        if (!this.token) {
          throw Object.assign(new Error("公众号后台未登录或连接已断开"), {
            code: ERROR_KINDS.AUTH_EXPIRED,
            errorKind: ERROR_KINDS.AUTH_EXPIRED,
          });
        }
        const endpoint = `/cgi-bin/searchbiz?action=search_biz&begin=0&count=${encodeURIComponent(
          String(count)
        )}&query=${encodeURIComponent(query)}&token=${encodeURIComponent(this.token)}&lang=zh_CN&f=json&ajax=1`;

        let res;
        const searchAbortToken = randomUUID();
        const verifyGuard = attachCdpVerifyRedirectGuard(this.cdp, searchAbortToken);
        try {
          res = await this.cdp.evaluate(
            `(async () => {
              if (typeof location === 'object' && location !== null && location.origin !== ${JSON.stringify(MP_ADMIN_ORIGIN)}) {
                return { ok: false, offOrigin: true, status: 0, error: 'off_origin' };
              }
              const ac = new AbortController();
              ${buildInPageAbortRegisterJs(searchAbortToken, "ac")}
              const timer = setTimeout(() => ac.abort(new Error('inpage_timeout')), 15000);
              let gotStatus = 0;
              let gotOk = false;
              let gotFinalUrl = '';
              ${IN_PAGE_BOUNDED_BODY_JS}
              try {
                const r = await fetch(${JSON.stringify(endpoint)}, {
                  method: 'GET',
                  credentials: 'include',
                  redirect: 'manual',
                  headers: { 'Accept': 'application/json, text/plain, */*', 'X-Requested-With': 'XMLHttpRequest' },
                  signal: ac.signal
                });
                const gotType = String(r.type || '');
                gotStatus = Number(r.status || 0);
                gotOk = Boolean(r.ok);
                gotFinalUrl = String(r.url || '');
                const gotLocation = (r.headers && typeof r.headers.get === 'function' ? r.headers.get('location') : '') || '';
                if (gotType === 'opaqueredirect' || (gotStatus >= 300 && gotStatus < 400)) {
                  try { r.body && r.body.cancel && r.body.cancel().catch(() => {}); } catch {}
                  return {
                    ok: false,
                    status: gotStatus || 0,
                    finalUrl: gotFinalUrl || String(gotLocation || ''),
                    redirectBlocked: true,
                    opaqueredirect: gotType === 'opaqueredirect',
                    redirectLocation: String(gotLocation || ''),
                    error: '请求触发非预期重定向 (' + (gotType === 'opaqueredirect' ? 'opaqueredirect' : ('HTTP ' + gotStatus)) + ')'
                  };
                }
                const bRes = gotStatus === 429
                  ? await readBoundedBody(r, ac, 3000, 65536)
                  : await readBoundedBody(r, ac, 0, 2097152);
                const text = bRes.text || '';
                const bodyTimedOut = Boolean(bRes.timedOut);
                if (gotStatus !== 429 && bodyTimedOut) {
                  return {
                    ok: false,
                    status: gotStatus || 0,
                    finalUrl: gotFinalUrl,
                    aborted: true,
                    error: '请求超时 (15000ms)',
                    json: null,
                    textHead: text.slice(0, 8192)
                  };
                }
                let json = null;
                try { json = JSON.parse(text); } catch {}
                return {
                  ok: gotStatus === 429 ? false : gotOk,
                  status: gotStatus,
                  finalUrl: gotFinalUrl,
                  ...(gotStatus === 429 ? { rateLimited: true, bodyTimedOut } : {}),
                  json,
                  textHead: json ? '' : text.slice(0, 8192)
                };
              } catch (e) {
                if (gotStatus === 429) {
                  return { ok: false, status: 429, finalUrl: gotFinalUrl, rateLimited: true, bodyTimedOut: true, json: null, textHead: '' };
                }
                const aborted = ac.signal.aborted || (e && e.name === 'AbortError');
                return { ok: false, status: gotStatus || 0, finalUrl: gotFinalUrl, aborted, error: aborted ? '请求超时 (15000ms)' : String(e && e.message || e) };
              } finally {
                clearTimeout(timer);
                ${buildInPageAbortCleanupJs(searchAbortToken, "ac")}
              }
            })()`,
            { awaitPromise: true, timeoutMs: 20000, signal, abortToken: searchAbortToken }
          );
        } catch (err) {
          if (verifyGuard.verifyRedirected && !signal?.aborted) {
            res = { ok: false, status: 200, finalUrl: verifyGuard.verifyUrl, verifyRequired: true };
          } else if (signal?.aborted || err?.code === ERROR_KINDS.ABORTED) {
            return {
              ok: false,
              ret: -1,
              status: 0,
              aborted: true,
              transientError: false,
              errorKind: ERROR_KINDS.ABORTED,
              errMsg: "用户手动中止任务",
            };
          } else {
            const errorKind =
              err?.code ||
              (!this.isConnected() ? ERROR_KINDS.CDP_DISCONNECTED : classifyCdpOrNetworkError(err)) ||
              ERROR_KINDS.NETWORK_ERROR;
            return {
              ok: false,
              ret: -1,
              status: 0,
              transientError: true,
              errorKind,
              errMsg: err?.message || "搜索公众号超时或连接断开",
            };
          }
        } finally {
          verifyGuard.dispose();
        }
        if (verifyGuard.verifyRedirected && res && !res.verifyRequired) {
          res = { ...res, verifyRequired: true, finalUrl: verifyGuard.verifyUrl || res.finalUrl };
        }

      if (res?.offOrigin) {
        this.close();
        if (_allowOffOriginRetry && !signal?.aborted) {
          const conn = await this.connect({ autoLaunch: false, bringToFront: false, signal }).catch(() => ({
            connected: false,
          }));
          if (conn?.connected && this.isConnected()) {
            const chk = await this.checkLogin({ probeApi: false, signal }).catch(() => null);
            if (chk?.aborted || signal?.aborted) {
              return {
                ok: false,
                ret: -1,
                status: 0,
                aborted: true,
                transientError: false,
                errorKind: ERROR_KINDS.ABORTED,
                errMsg: "用户手动中止任务",
              };
            }
            if (chk?.loggedIn && this.token) {
              return await this.searchAccountByName(query, {
                count,
                _allowReloadRetry,
                _allowOffOriginRetry: false,
                signal,
              });
            }
          }
        }
        return {
          ok: false,
          ret: -1,
          status: 0,
          transientError: true,
          errorKind: ERROR_KINDS.CDP_DISCONNECTED,
          errMsg: "公众号后台标签页已离开目标域名，连接已断开",
        };
      }

      const jsonObj = res?.json && typeof res.json === "object" ? res.json : null;
      const textSample = String(res?.textHead || res?.text || "");
      const jsonSig = extractJsonErrorSignals(jsonObj || textSample);
      const ret = jsonSig.primaryCode !== null ? jsonSig.primaryCode : -1;
      const jsonErrMsg = jsonSig.primaryMsg || "";
      const combinedSample = `${jsonErrMsg}\n${textSample}`;
      const soft = textSample ? detectWeReadSoftError(textSample) : { isError: false, kind: null, message: "" };
      const softJson = jsonErrMsg ? detectWeReadSoftError(jsonErrMsg) : { isError: false, kind: null, message: "" };
      const blk = textSample ? detectWechatBlockOrUnavailable(textSample) : { blocked: false };
      const hasPartialVerifyCode = /"(?:errCode|errcode|ret)"\s*:\s*"?-2041"?(?=\s*[,}\s]|$)/.test(combinedSample);
      const hasPartialRateCode = /"(?:errCode|errcode|ret)"\s*:\s*"?(?:-2013|200013)"?(?=\s*[,}\s]|$)/.test(combinedSample);

      if (
        res?.verifyRequired ||
        isWechatVerifyUrl(res?.redirectLocation) ||
        isWechatVerifyUrl(res?.finalUrl) ||
        jsonSig.hasVerify ||
        hasPartialVerifyCode ||
        soft.kind === "verify_required" ||
        softJson.kind === "verify_required" ||
        (blk.blocked && blk.reason === "verification_required") ||
        /secitptpage\/verify|环境异常|完成验证后即可继续访问|ErrorNeedVerify/i.test(combinedSample)
      ) {
        return {
          ok: false,
          ret: -2041,
          status: res?.status || 200,
          verifyRequired: true,
          rateLimited: false,
          transientError: false,
          errorKind: ERROR_KINDS.VERIFY_REQUIRED,
          errMsg:
            jsonSig.verifyMessage ||
            jsonErrMsg ||
            soft.message ||
            softJson.message ||
            blk.message ||
            "公众号后台搜索触发安全验证（环境异常），已立即停止",
        };
      }

      if (
        Number(res?.status) === 429 ||
        Boolean(res?.rateLimited) ||
        jsonSig.hasRateLimit ||
        hasPartialRateCode ||
        soft.kind === "rate_limit" ||
        softJson.kind === "rate_limit"
      ) {
        const rateRet = jsonSig.rateCode ?? (hasPartialRateCode ? -2013 : 200013);
        return {
          ok: false,
          ret: rateRet,
          status: Number(res?.status) || 429,
          verifyRequired: false,
          rateLimited: true,
          transientError: false,
          errorKind: ERROR_KINDS.RATE_LIMIT,
          errMsg:
            jsonSig.rateMessage ||
            jsonErrMsg ||
            soft.message ||
            softJson.message ||
            res?.error ||
            `公众号后台搜索触发限流 (HTTP ${res?.status || 429})，已立即停止`,
        };
      }

      if (
        Number(res?.status) === 401 ||
        /scanloginqrcode|login_frame|重新登录|登录超时/.test(combinedSample)
      ) {
        this.token = "";
        return {
          ok: false,
          ret: 200003,
          status: res?.status || 401,
          rateLimited: false,
          sessionExpired: true,
          transientError: false,
          errorKind: ERROR_KINDS.AUTH_EXPIRED,
          errMsg: "公众号后台登录已失效，请重新微信扫码",
        };
      }

      if (!res || res.error || !jsonObj) {
        if (res?.redirectBlocked) {
          return {
            ok: false,
            ret: -1,
            status: res?.status || 0,
            rateLimited: false,
            transientError: false,
            redirectBlocked: true,
            nonRetryable: true,
            errorKind: ERROR_KINDS.NETWORK_ERROR,
            errMsg: res?.error || "公众号后台搜索触发非预期重定向",
          };
        }
        const errorKind = !this.isConnected()
          ? ERROR_KINDS.CDP_DISCONNECTED
          : res?.aborted
          ? ERROR_KINDS.NETWORK_ERROR
          : classifyCdpOrNetworkError(res) || ERROR_KINDS.NETWORK_ERROR;
        return {
          ok: false,
          ret: -1,
          status: res?.status || 0,
          rateLimited: false,
          transientError: true,
          errorKind,
          errMsg: res?.error || `HTTP ${res?.status || 0} 搜索公众号失败`,
        };
      }

      if (!res.ok && ret === 0) {
        return {
          ok: false,
          ret: -1,
          status: res.status || 0,
          rateLimited: false,
          transientError: res.status >= 500,
          errorKind: ERROR_KINDS.NETWORK_ERROR,
          errMsg: `HTTP ${res.status || 0} 搜索公众号失败`,
        };
      }

      if (ret !== 0) {
        if ((ret === 200003 || ret === 200040) && _allowReloadRetry && !signal?.aborted) {
          const cookieCheck = await this._readCookieSummary({ signal });
          if (cookieCheck.aborted || signal?.aborted) {
            return {
              ok: false,
              ret: -1,
              status: 0,
              aborted: true,
              transientError: false,
              errorKind: ERROR_KINDS.ABORTED,
              errMsg: "用户手动中止任务",
            };
          }
          if (!this.isConnected()) {
            return {
              ok: false,
              ret: -1,
              status: 0,
              rateLimited: false,
              sessionExpired: false,
              transientError: true,
              errorKind: ERROR_KINDS.CDP_DISCONNECTED,
              errMsg: "公众号后台 CDP 连接已断开",
            };
          }
          if (cookieCheck.cookieFetchError) {
            return {
              ok: false,
              ret: -1,
              status: 0,
              rateLimited: false,
              sessionExpired: false,
              transientError: true,
              errorKind: ERROR_KINDS.NETWORK_ERROR,
              errMsg: "读取公众号后台 Cookie 失败",
            };
          }
          if (cookieCheck.hasSessionCookie && this.isConnected()) {
            const oldToken = this.token;
            let curState = await this._readPageState({ signal });
            if (signal?.aborted) {
              return {
                ok: false,
                ret: -1,
                status: 0,
                aborted: true,
                transientError: false,
                errorKind: ERROR_KINDS.ABORTED,
                errMsg: "用户手动中止任务",
              };
            }
            if (!this.isConnected()) {
              return {
                ok: false,
                ret: -1,
                status: 0,
                rateLimited: false,
                sessionExpired: false,
                transientError: true,
                errorKind: ERROR_KINDS.CDP_DISCONNECTED,
                errMsg: "公众号后台 CDP 连接已断开",
              };
            }
            // H4: Never call Page.navigate on a tab whose origin drifted or failed href confirmation.
            if (!isSameOriginUrl(curState.href, MP_ADMIN_ORIGIN)) {
              this.close();
              try {
                const sw = await this.connect({ autoLaunch: false, bringToFront: false, signal });
                if (!sw?.connected || !this.isConnected()) {
                  return {
                    ok: false,
                    ret: -1,
                    status: 0,
                    rateLimited: false,
                    sessionExpired: false,
                    transientError: true,
                    errorKind: ERROR_KINDS.CDP_DISCONNECTED,
                    errMsg: "公众号后台标签页已离开目标域名，且未能切换至专用标签页",
                  };
                }
                curState = await this._readPageState({ signal });
              } catch (swErr) {
                if (signal?.aborted || swErr?.code === ERROR_KINDS.ABORTED) {
                  return {
                    ok: false,
                    ret: -1,
                    status: 0,
                    aborted: true,
                    transientError: false,
                    errorKind: ERROR_KINDS.ABORTED,
                    errMsg: "用户手动中止任务",
                  };
                }
                const errorKind = swErr?.code || classifyCdpOrNetworkError(swErr) || ERROR_KINDS.CDP_DISCONNECTED;
                return {
                  ok: false,
                  ret: -1,
                  status: 0,
                  rateLimited: false,
                  sessionExpired: false,
                  transientError: true,
                  errorKind,
                  errMsg: swErr?.message || "公众号后台专用标签页切换失败",
                };
              }
            }

            const baselineToken = curState.token || oldToken;
            const preReloadReady = String(curState.ready || "");
            const reloadMarker = `__wx_mp_reload_${Date.now()}_${Math.random().toString(36).slice(2, 8)}`;
            const markerArmed =
              (await this.cdp
                .evaluate(
                  `(() => { try { window.__wxReloadMarker = ${JSON.stringify(reloadMarker)}; return window.__wxReloadMarker === ${JSON.stringify(reloadMarker)}; } catch { return false; } })()`,
                  { awaitPromise: false, timeoutMs: 2500, signal }
                )
                .catch(() => false)) === true;

            let loadFired = false;
            let navCommitted = false;
            const offLoad = this.cdp.on("Page.loadEventFired", () => {
              loadFired = true;
              navCommitted = true;
            });
            const offNav = this.cdp.on("Page.frameNavigated", (params) => {
              if (!params?.frame?.parentId) {
                navCommitted = true;
              }
            });
            let reloadedState = { token: "", nick: "", ready: "" };
            try {
              try {
                const navRes = await this.cdp.send("Page.reload", { ignoreCache: false }, 15000, { signal });
                if (navRes?.errorText && navRes.errorText !== "net::ERR_ABORTED") {
                  throw Object.assign(new Error(navRes.errorText), {
                    code: classifyCdpOrNetworkError(navRes.errorText) || ERROR_KINDS.NETWORK_ERROR,
                  });
                }
              } catch (reloadErr) {
                if (signal?.aborted || reloadErr?.code === ERROR_KINDS.ABORTED) {
                  return {
                    ok: false,
                    ret: -1,
                    status: 0,
                    aborted: true,
                    transientError: false,
                    errorKind: ERROR_KINDS.ABORTED,
                    errMsg: "用户手动中止任务",
                  };
                }
                const errorKind =
                  !this.isConnected() || reloadErr?.code === ERROR_KINDS.CDP_DISCONNECTED
                    ? ERROR_KINDS.CDP_DISCONNECTED
                    : reloadErr?.code || classifyCdpOrNetworkError(reloadErr) || ERROR_KINDS.NETWORK_ERROR;
                return {
                  ok: false,
                  ret: -1,
                  status: 0,
                  rateLimited: false,
                  sessionExpired: false,
                  transientError: true,
                  errorKind,
                  errMsg: reloadErr?.message || "公众号后台页面刷新失败",
                };
              }

              let loadedAt = 0;
              const deadline = Date.now() + 8000;
              while (Date.now() < deadline) {
                if (signal?.aborted || !this.isConnected()) break;
                await abortableSleep(250, signal);
                if (signal?.aborted || !this.isConnected()) break;
                reloadedState = await this._readPageState({ signal });
                if (signal?.aborted || !this.isConnected()) break;
                if (
                  (reloadedState.ready === "loading" && preReloadReady !== "loading") ||
                  (reloadedState.ready === "interactive" && preReloadReady === "complete")
                ) {
                  navCommitted = true;
                }
                if (markerArmed && !navCommitted) {
                  const markerStillPresent = await this.cdp
                    .evaluate(
                      `(() => { try { return window.__wxReloadMarker === ${JSON.stringify(reloadMarker)}; } catch { return null; } })()`,
                      { awaitPromise: false, timeoutMs: 2500, signal }
                    )
                    .catch(() => null);
                  if (markerStillPresent === false) {
                    navCommitted = true;
                  }
                }
                const tokenChanged = Boolean(reloadedState.token) && reloadedState.token !== baselineToken;
                const pageReloaded = loadFired || (navCommitted && reloadedState.ready === "complete");
                if (tokenChanged || (reloadedState.token && pageReloaded)) {
                  break;
                }
                if (pageReloaded) {
                  if (!loadedAt) loadedAt = Date.now();
                  if (Date.now() - loadedAt >= 600) {
                    break;
                  }
                }
              }
            } finally {
              offLoad();
              offNav();
            }

            if (signal?.aborted) {
              return {
                ok: false,
                ret: -1,
                status: 0,
                aborted: true,
                transientError: false,
                errorKind: ERROR_KINDS.ABORTED,
                errMsg: "用户手动中止任务",
              };
            }
            if (!this.isConnected()) {
              return {
                ok: false,
                ret: -1,
                status: 0,
                rateLimited: false,
                sessionExpired: false,
                transientError: true,
                errorKind: ERROR_KINDS.CDP_DISCONNECTED,
                errMsg: "公众号后台刷新期间 CDP 连接已断开",
              };
            }

            const cookieAfter = await this._readCookieSummary({ signal });
            if (cookieAfter.aborted || signal?.aborted) {
              return {
                ok: false,
                ret: -1,
                status: 0,
                aborted: true,
                transientError: false,
                errorKind: ERROR_KINDS.ABORTED,
                errMsg: "用户手动中止任务",
              };
            }
            if (!this.isConnected()) {
              return {
                ok: false,
                ret: -1,
                status: 0,
                rateLimited: false,
                sessionExpired: false,
                transientError: true,
                errorKind: ERROR_KINDS.CDP_DISCONNECTED,
                errMsg: "公众号后台刷新后 CDP 连接已断开",
              };
            }
            if (cookieAfter.cookieFetchError) {
              return {
                ok: false,
                ret: -1,
                status: 0,
                rateLimited: false,
                sessionExpired: false,
                transientError: true,
                errorKind: ERROR_KINDS.NETWORK_ERROR,
                errMsg: "读取公众号后台 Cookie 失败",
              };
            }
            if (reloadedState.token && cookieAfter.hasSessionCookie && this.isConnected()) {
              this.token = reloadedState.token;
              if (reloadedState.nick) this.accountName = reloadedState.nick;
              const retry = await this.searchAccountByName(query, { count, _allowReloadRetry: false, signal });
              return retry.ok ? { ...retry, tokenRefreshed: true } : retry;
            }
          }
        }
        const isExpired = ret === 200003 || ret === 200040 || ret === -2012 || ret === -2010;
        const isRate = ret === 200013 || ret === -2013;
        if (isExpired) {
          this.token = "";
        }
        return {
          ok: false,
          ret,
          status: res.status || 200,
          rateLimited: isRate,
          sessionExpired: isExpired,
          transientError: false,
          errorKind: isRate ? ERROR_KINDS.RATE_LIMIT : isExpired ? ERROR_KINDS.AUTH_EXPIRED : null,
          errMsg: formatMpAdminError(ret, jsonErrMsg),
        };
      }
      const list = (res.json.list || []).map((item) => {
        const fakeid = String(item.fakeid || "").trim();
        const conv = bizToWeReadBookId(fakeid);
        return {
          fakeid,
          biz: fakeid,
          bookId: conv.bookId || "",
          numericId: conv.numericId || "",
          nickname: String(item.nickname || "").trim(),
          alias: String(item.alias || "").trim(),
          serviceType: item.service_type,
          roundHeadImg: item.round_head_img || "",
        };
      });
      return { ok: true, ret: 0, total: Number(res.json.total || list.length), accounts: list };
    },
    { signal }
    );
  }

  close() {
    if (this.cdp) {
      if (this.cdp.unresponsiveTarget && this.targetId) {
        this._markTargetUnresponsive(this.targetId);
      }
      this.cdp.close();
      this.cdp = null;
    }
    this._targetInvalidated = true;
    this.pageTarget = null;
    this.targetId = "";
  }
}

/**
 * High-level helper: search WeChat Official Accounts by nickname via `/cgi-bin/searchbiz`
 * and return normalized `MP_WXS_<digits>` (`bookId`) + `__biz` (`fakeid`) candidates.
 */
export async function searchMpAdminAccountsByName(
  query,
  { count = 8, port = MP_ADMIN_CDP_PORT, autoLaunch = true, signal = null } = {}
) {
  const cleanQuery = String(query || "").trim();
  if (!cleanQuery) {
    return { ok: false, needsLogin: false, accounts: [], errMsg: "请输入要搜索的公众号名称" };
  }
  if (signal?.aborted) {
    return {
      ok: false,
      needsLogin: false,
      aborted: true,
      errorKind: ERROR_KINDS.ABORTED,
      accounts: [],
      errMsg: "用户手动中止任务",
    };
  }
  return await runWithCdpLock(
    port,
    async () => {
      if (signal?.aborted) {
        return {
          ok: false,
          needsLogin: false,
          aborted: true,
          errorKind: ERROR_KINDS.ABORTED,
          accounts: [],
          errMsg: "用户手动中止任务",
        };
      }
      const session = new MpAdminSession({ port });
      try {
        const conn = await session.connect({ autoLaunch, bringToFront: false, signal });
        if (!conn.connected) {
          return {
            ok: false,
            needsLogin: true,
            accounts: [],
            errMsg: "个人公众号后台尚未登录，请先点击「登录公众号后台」微信扫码",
          };
        }
        let login = await session.checkLogin({ probeApi: true, signal });
        if (login.aborted || login.errorKind === ERROR_KINDS.ABORTED || signal?.aborted) {
          return {
            ok: false,
            needsLogin: false,
            aborted: true,
            errorKind: ERROR_KINDS.ABORTED,
            accounts: [],
            errMsg: "用户手动中止任务",
          };
        }
        if (!login.loggedIn) {
          return {
            ok: false,
            needsLogin: Boolean(login.expired || (!login.probeFailed && !login.rateLimited && !login.verifyRequired)),
            probeFailed: Boolean(login.probeFailed),
            verifyRequired: Boolean(login.verifyRequired),
            rateLimited: Boolean(login.rateLimited),
            transientError: Boolean(
              login.transientError || (login.probeFailed && !login.rateLimited && !login.verifyRequired)
            ),
            errorKind: login.errorKind || (login.probeFailed ? ERROR_KINDS.NETWORK_ERROR : ERROR_KINDS.AUTH_EXPIRED),
            accounts: [],
            errMsg: login.errMsg || "个人公众号后台尚未登录或会话已过期，请重新扫码登录",
          };
        }
        const invokeSearch = async () => {
          try {
            return await session.searchAccountByName(cleanQuery, { count, signal });
          } catch (err) {
            if (signal?.aborted || err?.code === ERROR_KINDS.ABORTED) {
              return {
                ok: false,
                ret: -1,
                status: 0,
                aborted: true,
                transientError: false,
                errorKind: ERROR_KINDS.ABORTED,
                errMsg: "用户手动中止任务",
              };
            }
            const errorKind = err?.errorKind || err?.code || classifyCdpOrNetworkError(err) || ERROR_KINDS.CDP_DISCONNECTED;
            return {
              ok: false,
              ret: -1,
              status: 0,
              transientError: true,
              errorKind,
              errMsg: err?.message || "搜索公众号超时或连接断开",
            };
          }
        };
        let res = await invokeSearch();
        if (res?.aborted || res?.errorKind === ERROR_KINDS.ABORTED || signal?.aborted) {
          return {
            ok: false,
            needsLogin: false,
            aborted: true,
            errorKind: ERROR_KINDS.ABORTED,
            accounts: [],
            errMsg: "用户手动中止任务",
          };
        }
        const isRetryableDisconnect = (r) => {
          if (!r || r.ok || r.aborted || signal?.aborted) return false;
          if (r.rateLimited || r.sessionExpired || r.verifyRequired) return false;
          const kind = r.errorKind || classifyCdpOrNetworkError(r);
          if (
            kind === ERROR_KINDS.ABORTED ||
            kind === ERROR_KINDS.RATE_LIMIT ||
            kind === ERROR_KINDS.VERIFY_REQUIRED ||
            kind === ERROR_KINDS.AUTH_EXPIRED
          ) {
            return false;
          }
          return (
            kind === ERROR_KINDS.CDP_DISCONNECTED ||
            kind === ERROR_KINDS.NETWORK_CLOSED ||
            !session.isConnected()
          );
        };
        if (isRetryableDisconnect(res)) {
          const reConn = await session.reconnect({ autoLaunch, bringToFront: false, signal }).catch(() => ({ connected: false }));
          if (signal?.aborted) {
            return {
              ok: false,
              needsLogin: false,
              aborted: true,
              errorKind: ERROR_KINDS.ABORTED,
              accounts: [],
              errMsg: "用户手动中止任务",
            };
          }
          if (reConn?.connected) {
            const reLogin = await session.checkLogin({ probeApi: true, signal }).catch(() => null);
            if (reLogin?.aborted || reLogin?.errorKind === ERROR_KINDS.ABORTED || signal?.aborted) {
              return {
                ok: false,
                needsLogin: false,
                aborted: true,
                errorKind: ERROR_KINDS.ABORTED,
                accounts: [],
                errMsg: "用户手动中止任务",
              };
            }
            if (reLogin?.loggedIn) {
              login = reLogin;
              res = await invokeSearch();
            } else if (reLogin) {
              return {
                ok: false,
                needsLogin: Boolean(
                  reLogin.expired || (!reLogin.probeFailed && !reLogin.rateLimited && !reLogin.verifyRequired)
                ),
                probeFailed: Boolean(reLogin.probeFailed),
                verifyRequired: Boolean(reLogin.verifyRequired),
                rateLimited: Boolean(reLogin.rateLimited),
                transientError: Boolean(
                  reLogin.transientError || (reLogin.probeFailed && !reLogin.rateLimited && !reLogin.verifyRequired)
                ),
                errorKind:
                  reLogin.errorKind || (reLogin.probeFailed ? ERROR_KINDS.NETWORK_ERROR : ERROR_KINDS.AUTH_EXPIRED),
                accounts: [],
                errMsg: reLogin.errMsg || "个人公众号后台重连后登录态不可用",
              };
            }
          }
        }
        if (res?.aborted || res?.errorKind === ERROR_KINDS.ABORTED || signal?.aborted) {
          return {
            ok: false,
            needsLogin: false,
            aborted: true,
            errorKind: ERROR_KINDS.ABORTED,
            accounts: [],
            errMsg: "用户手动中止任务",
          };
        }
        if (!res.ok) {
          return {
            ok: false,
            needsLogin: Boolean(res.sessionExpired),
            rateLimited: Boolean(res.rateLimited),
            verifyRequired: Boolean(res.verifyRequired),
            transientError: Boolean(res.transientError),
            errorKind: res.errorKind || null,
            ret: res.ret,
            accounts: [],
            errMsg: res.errMsg,
          };
        }
        return {
          ok: true,
          needsLogin: false,
          query: cleanQuery,
          total: res.total,
          accountName: login.accountName || "",
          tokenRefreshed: Boolean(res.tokenRefreshed),
          accounts: res.accounts,
        };
      } catch (err) {
        if (signal?.aborted || err?.code === ERROR_KINDS.ABORTED || err?.errorKind === ERROR_KINDS.ABORTED) {
          return {
            ok: false,
            needsLogin: false,
            aborted: true,
            errorKind: ERROR_KINDS.ABORTED,
            accounts: [],
            errMsg: "用户手动中止任务",
          };
        }
        throw err;
      } finally {
        session.close();
      }
    },
    { signal }
  );
}

/**
 * Non-intrusive live status check for MP Admin backend (never launches browser by itself)
 */
export async function getMpAdminStatus({ probeApi = false, port = MP_ADMIN_CDP_PORT, signal = null } = {}) {
  if (signal?.aborted) {
    throw Object.assign(new Error("用户手动中止任务"), {
      code: ERROR_KINDS.ABORTED,
      errorKind: ERROR_KINDS.ABORTED,
    });
  }
  const { executablePath, browserName } = findChromiumExecutable();
  const profileExists = fsSync.existsSync(MP_ADMIN_PROFILE_DIR);
  return await runWithCdpLock(
    port,
    async () => {
      if (signal?.aborted) {
        throw Object.assign(new Error("用户手动中止任务"), {
          code: ERROR_KINDS.ABORTED,
          errorKind: ERROR_KINDS.ABORTED,
        });
      }
      const boot = await ensureMpAdminBrowserRunning({ autoLaunch: false, port, signal });
      if (!boot.running) {
        return {
          browserAvailable: Boolean(executablePath),
          browserName,
          browserRunning: false,
          loggedIn: false,
          profileExists,
          profileDir: MP_ADMIN_PROFILE_DIR,
          cdpPort: port,
          token: "",
          accountName: "",
          expired: false,
          probeFailed: false,
          transientError: false,
        };
      }

      const session = new MpAdminSession({ port });
      try {
        const conn = await session.connect({ autoLaunch: false, bringToFront: false, createTargetIfMissing: probeApi, signal });
        if (!conn.connected) {
          const probeFailed = !conn.noMatchingTarget;
          return {
            browserAvailable: Boolean(executablePath),
            browserName,
            browserRunning: true,
            loggedIn: false,
            profileExists,
            profileDir: MP_ADMIN_PROFILE_DIR,
            cdpPort: port,
            token: "",
            accountName: "",
            expired: false,
            probeFailed,
            transientError: probeFailed,
            errorKind: probeFailed ? ERROR_KINDS.CDP_DISCONNECTED : null,
            error: probeFailed ? "公众号后台标签页连接失败" : "",
          };
        }
        const login = await session.checkLogin({ probeApi, signal });
        return {
          browserAvailable: Boolean(executablePath),
          browserName,
          profileExists: true,
          profileDir: MP_ADMIN_PROFILE_DIR,
          cdpPort: port,
          ...login,
        };
      } catch (err) {
        if (signal?.aborted || err?.code === ERROR_KINDS.ABORTED || err?.errorKind === ERROR_KINDS.ABORTED) {
          throw err;
        }
        return {
          browserAvailable: Boolean(executablePath),
          browserName,
          browserRunning: true,
          loggedIn: false,
          profileExists,
          profileDir: MP_ADMIN_PROFILE_DIR,
          cdpPort: port,
          token: "",
          accountName: "",
          expired: false,
          probeFailed: true,
          transientError: true,
          errorKind: err?.code || classifyCdpOrNetworkError(err) || ERROR_KINDS.CDP_DISCONNECTED,
          error: String(err?.message || err),
        };
      } finally {
        session.close();
      }
    },
    { signal }
  );
}

/**
 * Open or focus visible Edge at https://mp.weixin.qq.com/ for user MP Admin QR login,
 * and capture crisp QR PNG for inline workbench modal display.
 */
export async function openMpAdminLoginWindow({ port = MP_ADMIN_CDP_PORT, includeQr = true, signal = null } = {}) {
  if (signal?.aborted) {
    throw Object.assign(new Error("用户手动中止任务"), {
      code: ERROR_KINDS.ABORTED,
      errorKind: ERROR_KINDS.ABORTED,
    });
  }
  return await runWithCdpLock(
    port,
    async () => {
      if (signal?.aborted) {
        throw Object.assign(new Error("用户手动中止任务"), {
          code: ERROR_KINDS.ABORTED,
          errorKind: ERROR_KINDS.ABORTED,
        });
      }
      const session = new MpAdminSession({ port });
      try {
        const conn = await session.connect({ autoLaunch: true, bringToFront: true, signal });
        const login = await session.checkLogin({ probeApi: true, signal });
        const { browserName } = findChromiumExecutable();

        let qrImageDataUrl = "";
        let qrTip = "";
        const skipQrCapture = Boolean(
          login.loggedIn || login.aborted || login.verifyRequired || login.rateLimited || login.probeFailed
        );
        if (!skipQrCapture && includeQr && !signal?.aborted) {
          const qr = await session.captureLoginQr({ forceRefresh: false, signal }).catch((qrErr) => {
            if (signal?.aborted || qrErr?.code === ERROR_KINDS.ABORTED) throw qrErr;
            return null;
          });
          if (qr?.alreadyLoggedIn) {
            const recheck = await session.checkLogin({ probeApi: false, signal });
            if (recheck.loggedIn) {
              return {
                status: "logged_in",
                launchedNow: conn.launchedNow,
                browserName: conn.browserName || browserName,
                profileDir: MP_ADMIN_PROFILE_DIR,
                cdpPort: port,
                qrImageDataUrl: "",
                ...recheck,
              };
            }
          }
          if (qr?.ok && qr.dataUrl) {
            qrImageDataUrl = qr.dataUrl;
            qrTip = qr.tip || "";
          }
        }

        return {
          status: login.aborted
            ? "aborted"
            : login.verifyRequired
            ? "verify_required"
            : login.rateLimited
            ? "rate_limited"
            : login.probeFailed
            ? "probe_failed"
            : login.loggedIn
            ? "logged_in"
            : "waiting_login",
          launchedNow: conn.launchedNow,
          browserName: conn.browserName || browserName,
          profileDir: MP_ADMIN_PROFILE_DIR,
          cdpPort: port,
          qrImageDataUrl,
          qrTip,
          ...login,
        };
      } finally {
        session.close();
      }
    },
    { signal }
  );
}

export async function refreshMpAdminLoginQr({ port = MP_ADMIN_CDP_PORT, signal = null } = {}) {
  if (signal?.aborted) {
    return {
      ok: false,
      loggedIn: false,
      aborted: true,
      errorKind: ERROR_KINDS.ABORTED,
      qrImageDataUrl: "",
      qrTip: "",
      errMsg: "用户手动中止任务",
    };
  }
  return await runWithCdpLock(
    port,
    async () => {
      if (signal?.aborted) {
        return {
          ok: false,
          loggedIn: false,
          aborted: true,
          errorKind: ERROR_KINDS.ABORTED,
          qrImageDataUrl: "",
          qrTip: "",
          errMsg: "用户手动中止任务",
        };
      }
      const session = new MpAdminSession({ port });
      try {
        const conn = await session.connect({ autoLaunch: true, bringToFront: false, signal });
        if (signal?.aborted) {
          return { ok: false, loggedIn: false, aborted: true, errorKind: ERROR_KINDS.ABORTED, qrImageDataUrl: "", qrTip: "" };
        }
        if (!conn.connected) return { ok: false, loggedIn: false };
        const login = await session.checkLogin({ probeApi: true, signal });
        if (login.aborted || login.verifyRequired || login.rateLimited || login.probeFailed) {
          return {
            ...login,
            ok: false,
            status: login.aborted
              ? "aborted"
              : login.verifyRequired
              ? "verify_required"
              : login.rateLimited
              ? "rate_limited"
              : "probe_failed",
            qrImageDataUrl: "",
            qrTip: "",
          };
        }
        if (login.loggedIn) {
          return { ok: true, status: "logged_in", loggedIn: true, ...login };
        }
        const qr = await session.captureLoginQr({ forceRefresh: true, signal }).catch((qrErr) => {
          if (signal?.aborted || qrErr?.code === ERROR_KINDS.ABORTED || qrErr?.errorKind === ERROR_KINDS.ABORTED) {
            return { ok: false, aborted: true, reason: "aborted" };
          }
          return null;
        });
        if (qr?.aborted || signal?.aborted) {
          return {
            ok: false,
            loggedIn: false,
            aborted: true,
            errorKind: ERROR_KINDS.ABORTED,
            qrImageDataUrl: "",
            qrTip: "",
            ...login,
          };
        }
        if (qr?.alreadyLoggedIn) {
          const recheck = await session.checkLogin({ probeApi: false, signal });
          return { ok: true, loggedIn: recheck.loggedIn, ...recheck };
        }
        return {
          ok: Boolean(qr?.ok),
          loggedIn: false,
          qrImageDataUrl: qr?.dataUrl || "",
          qrTip: qr?.tip || "",
          ...login,
        };
      } finally {
        session.close();
      }
    },
    { signal }
  );
}
