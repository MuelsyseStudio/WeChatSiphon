/**
 * Multi-Account WeChat Official Account Subscription Store & Incremental Auto-Sync Engine
 *
 * Persists subscribed accounts & scheduler config under data/subscriptions.json.
 * Performs fast, low-traffic incremental checks via WeRead (/web/mp/articles -> /web/mp/content),
 * stopping early as soon as already-archived articles are reached, with built-in rate-limit circuit breaking.
 */
import fs from "node:fs/promises";
import path from "node:path";
import { ArticleIndexStore, formatLocalIsoNow } from "./dedup.mjs";
import {
  DEFAULT_OUTPUT_DIR,
  resolveWeReadAccountsFromInputs,
  syncWeReadAccounts,
} from "./pipeline.mjs";
import {
  DATA_DIR,
  DEFAULT_DAILY_WEREAD_LIMIT,
  ERROR_KINDS,
  WeReadSession,
  abortableSleep,
  atomicWriteJson,
  bizToWeReadBookId,
  classifyCdpOrNetworkError,
  getActiveSchedulerBreakerState,
  isFutureIso,
  isRetryableNetworkOrCdpError,
  isSchedulerVerifyPaused,
  maxFutureCooldownIso,
  parseWeReadArticlesResponse,
  politeDelayAbortable,
  readActiveWeReadBreaker,
  readPerAccountWeReadCooldowns,
  readWeReadAccountProbeBreaker,
  runWithFileLock,
  saveWeReadAccount,
} from "./weread-cdp.mjs";
import { detectWeReadSoftError, parseWechatUrlIdentity } from "./html-to-md.mjs";
import { triggerNewArticlesPush } from "./notifier.mjs";

export {
  getActiveSchedulerBreakerState,
  isSchedulerVerifyPaused,
  readActiveWeReadBreaker,
  readWeReadAccountProbeBreaker,
};

export const SUBSCRIPTIONS_PATH = path.join(DATA_DIR, "subscriptions.json");

const DEFAULT_SCHEDULER = {
  enabled: true,
  verifyPaused: false,
  intervalMinutes: 60,
  delaySec: 4,
  lookbackPages: 2,
  maxPerCheck: 25,
  downloadImages: false,
  saveJsonl: false,
  lastGlobalCheckAt: "",
  nextGlobalCheckAt: "",
  cooldownUntil: "",
  cooldownReason: "",
  lastNotice: "",
};

function formatLocalIsoAt(epochMs) {
  const d = new Date(Number(epochMs) + 8 * 3600 * 1000);
  const pad = (n) => String(n).padStart(2, "0");
  return `${d.getUTCFullYear()}-${pad(d.getUTCMonth() + 1)}-${pad(d.getUTCDate())}T${pad(
    d.getUTCHours()
  )}:${pad(d.getUTCMinutes())}:${pad(d.getUTCSeconds())}+08:00`;
}

function isCatalogSoftRateLimit(res) {
  if (!res || res.verifyRequired || res.errorKind === ERROR_KINDS.VERIFY_REQUIRED) return false;
  if (Number(res.httpStatus) === 429) return false;
  return Boolean(res.softRateLimit);
}

function shuffleArray(list) {
  const arr = [...list];
  for (let i = arr.length - 1; i > 0; i--) {
    const j = Math.floor(Math.random() * (i + 1));
    [arr[i], arr[j]] = [arr[j], arr[i]];
  }
  return arr;
}

function normalizeSubscriptionData(raw) {
  const scheduler = {
    ...DEFAULT_SCHEDULER,
    ...(raw?.scheduler || {}),
  };
  scheduler.intervalMinutes = Math.max(5, Math.min(1440, Number(scheduler.intervalMinutes) || 60));
  scheduler.delaySec = Math.max(1, Math.min(60, Number(scheduler.delaySec) || 4));
  scheduler.lookbackPages = Math.max(1, Math.min(20, Number(scheduler.lookbackPages) || 2));
  scheduler.maxPerCheck = Math.max(1, Math.min(200, Number(scheduler.maxPerCheck) || 25));
  scheduler.enabled = Boolean(scheduler.enabled);
  scheduler.verifyPaused = Boolean(scheduler.verifyPaused);
  scheduler.cooldownUntil = typeof scheduler.cooldownUntil === "string" ? scheduler.cooldownUntil : "";
  scheduler.cooldownReason = typeof scheduler.cooldownReason === "string" ? scheduler.cooldownReason : "";
  scheduler.lastNotice = typeof scheduler.lastNotice === "string" ? scheduler.lastNotice : "";

  const accounts = (Array.isArray(raw?.accounts) ? raw.accounts : []).map((acc) => ({
    ...acc,
    consecutiveErrors: Math.max(0, Number(acc?.consecutiveErrors) || 0),
    cooldownUntil: typeof acc?.cooldownUntil === "string" ? acc.cooldownUntil : "",
  }));
  const recentRuns = Array.isArray(raw?.recentRuns) ? raw.recentRuns.slice(0, 30) : [];
  return {
    version: "1.0",
    updated_at: raw?.updated_at || "",
    scheduler,
    accounts,
    recentRuns,
  };
}

/**
 * Load subscriptions from disk. On first initialization, auto-seeds any accounts already
 * archived in index.json so the user can monitor them immediately.
 */
export async function loadSubscriptions({
  outputDir = DEFAULT_OUTPUT_DIR,
  subscriptionsPath = SUBSCRIPTIONS_PATH,
  signal = null,
} = {}) {
  if (signal?.aborted) {
    throw Object.assign(new Error("用户手动中止任务"), {
      code: ERROR_KINDS.ABORTED,
      errorKind: ERROR_KINDS.ABORTED,
    });
  }
  return await runWithFileLock(
    subscriptionsPath,
    async () => {
      if (signal?.aborted) {
        throw Object.assign(new Error("用户手动中止任务"), {
          code: ERROR_KINDS.ABORTED,
          errorKind: ERROR_KINDS.ABORTED,
        });
      }
      await fs.mkdir(path.dirname(path.resolve(subscriptionsPath)), { recursive: true });
      let data = null;
      let existed = false;

      try {
        const isTransientReadErr = (err) =>
          err?.code === "EPERM" || err?.code === "EBUSY" || err?.code === "EACCES";
        const isAbortErr = (err) =>
          Boolean(
            signal?.aborted ||
              err?.name === "AbortError" ||
              err?.code === "ABORT_ERR" ||
              err?.code === ERROR_KINDS.ABORTED ||
              err?.errorKind === ERROR_KINDS.ABORTED
          );
        let raw = "";
        for (let attempt = 1; attempt <= 4; attempt++) {
          if (signal?.aborted) {
            throw Object.assign(new Error("用户手动中止任务"), {
              code: ERROR_KINDS.ABORTED,
              errorKind: ERROR_KINDS.ABORTED,
            });
          }
          try {
            const readOpts = signal ? { encoding: "utf8", signal } : "utf8";
            raw = await fs.readFile(subscriptionsPath, readOpts);
            if (signal?.aborted) {
              throw Object.assign(new Error("用户手动中止任务"), {
                code: ERROR_KINDS.ABORTED,
                errorKind: ERROR_KINDS.ABORTED,
              });
            }
            existed = true;
            break;
          } catch (err) {
            if (isAbortErr(err)) {
              throw err?.code === ERROR_KINDS.ABORTED
                ? err
                : Object.assign(new Error("用户手动中止任务"), {
                    code: ERROR_KINDS.ABORTED,
                    errorKind: ERROR_KINDS.ABORTED,
                  });
            }
            if (err?.code === "ENOENT") {
              data = normalizeSubscriptionData({});
              existed = false;
              break;
            }
            if (isTransientReadErr(err) && attempt < 4) {
              await abortableSleep(15 + Math.floor(Math.random() * 16), signal);
              if (signal?.aborted) {
                throw Object.assign(new Error("用户手动中止任务"), {
                  code: ERROR_KINDS.ABORTED,
                  errorKind: ERROR_KINDS.ABORTED,
                });
              }
              continue;
            }
            throw err;
          }
        }
        if (existed) {
          const parsed = JSON.parse(raw);
          if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
            throw new Error(`subscriptions.json 格式异常：根节点必须是对象 (${subscriptionsPath})`);
          }
          if (
            parsed.scheduler !== undefined &&
            (!parsed.scheduler || typeof parsed.scheduler !== "object" || Array.isArray(parsed.scheduler))
          ) {
            throw new Error(`subscriptions.json 格式异常：scheduler 必须是对象 (${subscriptionsPath})`);
          }
          if (parsed.accounts !== undefined && !Array.isArray(parsed.accounts)) {
            throw new Error(`subscriptions.json 格式异常：accounts 必须是数组 (${subscriptionsPath})`);
          }
          if (parsed.recentRuns !== undefined && !Array.isArray(parsed.recentRuns)) {
            throw new Error(`subscriptions.json 格式异常：recentRuns 必须是数组 (${subscriptionsPath})`);
          }
          data = normalizeSubscriptionData(parsed);
        }
      } catch (err) {
        throw err;
      }

      // Reconcile local archived counts & latest article date/title from index.json
      const store = new ArticleIndexStore(outputDir);
      await store.load({ signal });

    const statsByBookId = new Map();
    for (const art of store.data.articles) {
      const bookId = art.weread_book_id || (art.biz ? bizToWeReadBookId(art.biz).bookId : "");
      if (!bookId) continue;
      const prev = statsByBookId.get(bookId) || {
        bookId,
        biz: art.biz || bizToWeReadBookId(bookId).biz,
        name: art.account || "未知公众号",
        sampleUrl: art.source_url || "",
        count: 0,
        latestDate: "",
        latestTitle: "",
      };
      prev.count++;
      if (art.account && art.account !== "未知公众号" && prev.name === "未知公众号") {
        prev.name = art.account;
      }
      const artDate = art.published_at || art.date || "";
      if (!prev.latestDate || artDate > prev.latestDate) {
        prev.latestDate = art.date || "";
        prev.latestTitle = art.title || "";
      }
      statsByBookId.set(bookId, prev);
    }

    // First-time bootstrap: seed known archived accounts as initial subscriptions
    if (!existed && statsByBookId.size > 0) {
      const now = formatLocalIsoNow();
      for (const st of statsByBookId.values()) {
        data.accounts.push({
          id: st.bookId,
          bookId: st.bookId,
          biz: st.biz,
          name: st.name,
          category: "默认订阅",
          sampleUrl: st.sampleUrl,
          enabled: true,
          since: "",
          tags: [],
          createdAt: now,
          lastCheckedAt: "",
          lastArticleDate: st.latestDate,
          lastArticleTitle: st.latestTitle,
          totalSynced: st.count,
          lastRunAdded: 0,
          lastStatus: "idle",
          lastError: "",
          consecutiveErrors: 0,
          cooldownUntil: "",
        });
      }
      await saveSubscriptions(data, { subscriptionsPath });
    } else {
      // Keep totalSynced / latestArticle fresh from index.json
      let dirty = false;
      for (const acc of data.accounts) {
        const st = statsByBookId.get(acc.bookId);
        if (st) {
          if (acc.totalSynced !== st.count) {
            acc.totalSynced = st.count;
            dirty = true;
          }
          if (st.latestDate && (!acc.lastArticleDate || st.latestDate >= acc.lastArticleDate)) {
            if (acc.lastArticleDate !== st.latestDate || acc.lastArticleTitle !== st.latestTitle) {
              acc.lastArticleDate = st.latestDate;
              acc.lastArticleTitle = st.latestTitle;
              dirty = true;
            }
          }
          if ((!acc.name || acc.name === "未知公众号") && st.name && st.name !== "未知公众号") {
            acc.name = st.name;
            dirty = true;
          }
        }
      }
      if (dirty && existed) {
        await saveSubscriptions(data, { subscriptionsPath });
      }
    }

    return data;
  }, { signal });
}

export async function saveSubscriptions(data, { subscriptionsPath = SUBSCRIPTIONS_PATH } = {}) {
  const normalized = normalizeSubscriptionData(data);
  normalized.updated_at = formatLocalIsoNow();
  await atomicWriteJson(subscriptionsPath, normalized);
  return normalized;
}

export async function updateSubscriptionConfig(
  patch = {},
  {
    outputDir = DEFAULT_OUTPUT_DIR,
    subscriptionsPath = SUBSCRIPTIONS_PATH,
    skipIfVerifyOrCooldownPaused = false,
    requireTransitionOrExplicitClear = false,
  } = {}
) {
  return await runWithFileLock(subscriptionsPath, async () => {
    const data = await loadSubscriptions({ outputDir, subscriptionsPath });
    const prevEnabled = Boolean(data.scheduler.enabled);
    const prevVerifyPaused = isSchedulerVerifyPaused(data.scheduler);
    const prevCooldownUntil = data.scheduler.cooldownUntil || "";
    const wasVerifyCooldown = /-2041|verify_required|安全校验|环境异常/i.test(
      `${data.scheduler.cooldownReason || ""} ${data.scheduler.lastNotice || ""}`
    );
    if (
      skipIfVerifyOrCooldownPaused &&
      patch.enabled === true &&
      (isFutureIso(prevCooldownUntil) || (!prevEnabled && prevVerifyPaused))
    ) {
      return {
        ...data,
        skippedDueToPause: true,
        pausedByVerifyOrCooldown: true,
      };
    }
    const patchClean = { ...patch };
    const explicitClear = patchClean.clearCooldown === true;
    const explicitKeep = patchClean.clearCooldown === false;
    delete patchClean.clearCooldown;
    const explicitResumeTransition =
      !requireTransitionOrExplicitClear &&
      !prevEnabled &&
      patchClean.enabled === true &&
      patchClean.cooldownUntil === undefined;
    const isPureEnableCall =
      !requireTransitionOrExplicitClear &&
      patchClean.enabled === true &&
      patchClean.cooldownUntil === undefined &&
      Object.keys(patchClean).every((k) => k === "enabled");
    const shouldClearCooldown =
      explicitClear ||
      (!explicitKeep &&
        (explicitResumeTransition || (isPureEnableCall && !wasVerifyCooldown && !prevVerifyPaused)));

    data.scheduler = {
      ...data.scheduler,
      ...patchClean,
    };
    if (prevVerifyPaused && !shouldClearCooldown) {
      data.scheduler.verifyPaused = true;
      data.scheduler.enabled = false;
    }
    if (shouldClearCooldown) {
      data.scheduler.verifyPaused = false;
      data.scheduler.cooldownUntil = "";
      data.scheduler.cooldownReason = "";
      data.scheduler.lastNotice = "";
      if (wasVerifyCooldown || !prevEnabled || explicitClear) {
        for (const acc of data.accounts) {
          if (
            explicitClear ||
            (prevCooldownUntil && acc.cooldownUntil === prevCooldownUntil) ||
            (wasVerifyCooldown && (acc.lastStatus === "rate_limited" || acc.verifyRequired || acc.verifyPaused))
          ) {
            acc.cooldownUntil = "";
            acc.verifyRequired = false;
            acc.verifyPaused = false;
          }
        }
      }
    }
    return await saveSubscriptions(data, { subscriptionsPath });
  });
}

function classifyExternalWeReadCircuitBreak(summary) {
  if (!summary || typeof summary !== "object") return { active: false, kind: null, durationMs: 0 };
  if (summary.skippedCooldown) return { active: false, kind: null, durationMs: 0 };
  const isVerify = Boolean(summary.verifyRequired || summary.stopErrorKind === ERROR_KINDS.VERIFY_REQUIRED);
  if (isVerify) {
    return { active: true, kind: "verify", durationMs: 2 * 60 * 60 * 1000 };
  }
  const isRate = Boolean(
    !summary.softRateLimit &&
      (summary.rateLimited || summary.stopErrorKind === ERROR_KINDS.RATE_LIMIT)
  );
  if (isRate) {
    return { active: true, kind: "rate", durationMs: 30 * 60 * 1000 };
  }
  const reasonStr = String(summary.stopReason || summary.message || "");
  const isNetworkBreaker = Boolean(
    !summary.softRateLimit &&
      summary.stopErrorKind !== ERROR_KINDS.CDP_DISCONNECTED &&
      summary.stopErrorKind !== ERROR_KINDS.AUTH_EXPIRED &&
      summary.stopErrorKind !== ERROR_KINDS.ABORTED &&
      summary.stopErrorKind !== ERROR_KINDS.QUOTA_EXCEEDED &&
      (summary.stopErrorKind === ERROR_KINDS.NETWORK_CLOSED ||
        (summary.stoppedEarly && /连续\s*3|熔断/.test(reasonStr)))
  );
  if (isNetworkBreaker) {
    return { active: true, kind: "network", durationMs: 15 * 60 * 1000 };
  }
  return { active: false, kind: null, durationMs: 0 };
}

export function isExternalWeReadCircuitBreak(summary) {
  return classifyExternalWeReadCircuitBreak(summary).active;
}

function applyExternalCircuitBreakToData(latest, summary) {
  const cls = classifyExternalWeReadCircuitBreak(summary);
  if (!cls.active) return false;

  const isVerify = cls.kind === "verify";
  const isNetworkBreaker = cls.kind === "network";
  const rawReason = String(summary.stopReason || summary.message || "").trim();
  const candidateIso = formatLocalIsoAt(Date.now() + cls.durationMs);
  const nextCooldownUntil = maxFutureCooldownIso(latest.scheduler.cooldownUntil, candidateIso);

  if (isVerify) {
    const cleanReason = rawReason || "触发安全校验 (-2041 / 环境异常)";
    const notice = `${cleanReason}（已自动暂停后台定时检查并进入 2 小时冷却保护，避免反复触碰延长冷却；解除验证后可重新开启定时）`;
    latest.scheduler.enabled = false;
    latest.scheduler.verifyPaused = true;
    latest.scheduler.nextGlobalCheckAt = "";
    latest.scheduler.cooldownUntil = nextCooldownUntil;
    latest.scheduler.cooldownReason = cleanReason;
    latest.scheduler.lastNotice = notice;

    const affectedIds = new Set();
    for (const a of summary.accounts || []) {
      if (a?.bookId) affectedIds.add(a.bookId);
    }
    for (const it of summary.items || []) {
      if (it?.bookId) affectedIds.add(it.bookId);
    }
    if (affectedIds.size > 0) {
      for (const acc of latest.accounts) {
        if (affectedIds.has(acc.bookId)) {
          acc.lastStatus = "rate_limited";
          acc.verifyRequired = true;
          acc.verifyPaused = true;
          acc.lastError = notice;
          acc.cooldownUntil = maxFutureCooldownIso(acc.cooldownUntil, nextCooldownUntil);
        }
      }
    }
  } else {
    const cleanReason = rawReason || (isNetworkBreaker ? "连续 3 次网络断连熔断保护" : "触发微信读书频控限速");
    latest.scheduler.cooldownUntil = nextCooldownUntil;
    latest.scheduler.cooldownReason = cleanReason;
    latest.scheduler.lastNotice = cleanReason;
  }
  return true;
}

export async function recordExternalWeReadCircuitBreak(
  summary,
  { outputDir = DEFAULT_OUTPUT_DIR, subscriptionsPath = SUBSCRIPTIONS_PATH } = {}
) {
  if (!isExternalWeReadCircuitBreak(summary)) return null;

  return await runWithFileLock(subscriptionsPath, async () => {
    const latest = await loadSubscriptions({ outputDir, subscriptionsPath });
    applyExternalCircuitBreakToData(latest, summary);
    return await saveSubscriptions(latest, { subscriptionsPath });
  });
}

/**
 * Add one or multiple WeChat Official Accounts to the subscription list.
 * Accepts single/multi-line article URLs, album URLs, __biz strings, or MP_WXS_<digits>.
 */
export async function addSubscriptions(
  inputs,
  {
    outputDir = DEFAULT_OUTPUT_DIR,
    subscriptionsPath = SUBSCRIPTIONS_PATH,
    saveAccountFn = saveWeReadAccount,
    session = null,
    createSession = () => new WeReadSession(),
    nameHint = "",
    category = "默认订阅",
    since = "",
    tags = [],
    force = false,
    signal = null,
    onProgress = null,
  } = {}
) {
  const rawList = Array.isArray(inputs) ? inputs : [inputs];
  const customSubsOpt =
    subscriptionsPath && path.resolve(subscriptionsPath) !== path.resolve(SUBSCRIPTIONS_PATH)
      ? { subscriptionsPath }
      : {};
  const activeBreaker = await readActiveWeReadBreaker({ outputDir, ...customSubsOpt, signal });
  const perAccountCooldowns = await readPerAccountWeReadCooldowns({
    outputDir,
    ...customSubsOpt,
    defaultOutputDir: DEFAULT_OUTPUT_DIR,
    signal,
  });

  // Try connecting to existing WeRead browser session (without forcing launch) to help resolve short URLs/names,
  // unless verify-pause / cooldown protection is active.
  let activeSession = session;
  let ownSession = false;
  if (!activeSession && !activeBreaker.active && !signal?.aborted) {
    try {
      const s = createSession();
      const conn = await s.connect({ autoLaunch: false, bringToFront: false, signal });
      if (conn?.connected) {
        activeSession = s;
        ownSession = true;
      } else {
        s.close();
      }
    } catch {}
  }

  try {
    const {
      accounts: resolved,
      warnings,
      verifyRequired: resolveVerify,
      rateLimited: resolveRateLimited,
      stopReason: resolveStopReason,
    } = await resolveWeReadAccountsFromInputs(rawList, {
      outputDir,
      session: activeBreaker.active ? null : activeSession,
      saveAccounts: saveAccountFn === saveWeReadAccount,
      signal,
      onProgress,
    });

    let verifyRequired = Boolean(resolveVerify);
    let rateLimited = Boolean(resolveRateLimited);
    let softRateLimit = false;
    let needsLogin = false;
    let stopReason = resolveStopReason || "";
    let stopErrorKind = verifyRequired
      ? ERROR_KINDS.VERIFY_REQUIRED
      : rateLimited
      ? ERROR_KINDS.RATE_LIMIT
      : null;

    if (activeBreaker.active) {
      warnings.push(activeBreaker.message);
    }

    if (resolved.length === 0) {
      let data;
      if (verifyRequired || rateLimited) {
        data = await recordExternalWeReadCircuitBreak(
          { verifyRequired, rateLimited, stopReason, stopErrorKind },
          { outputDir, subscriptionsPath }
        );
      } else {
        data = await loadSubscriptions({ outputDir, subscriptionsPath });
      }
      return {
        added: [],
        existing: [],
        warnings,
        ...(activeBreaker.active
          ? {
              skippedPeekCooldown: true,
              verifyPaused: activeBreaker.verifyPaused,
              ...(activeBreaker.cooldownUntil ? { cooldownUntil: activeBreaker.cooldownUntil } : {}),
            }
          : {}),
        ...(verifyRequired ? { verifyRequired: true } : {}),
        rateLimited: Boolean(rateLimited),
        ...(needsLogin ? { needsLogin: true } : {}),
        ...(stopReason ? { stopReason, stopMessage: stopReason } : {}),
        ...(stopErrorKind ? { stopErrorKind } : {}),
        error:
          stopReason ||
          warnings[0] ||
          "未能从输入中解析出任何公众号 ID（请粘贴文章链接、含 __biz 的合集链接，或直接输入 MP_WXS_<数字>）",
        data,
      };
    }

    const prepared = [];
    const peekTriggeredAccounts = [];
    let peekStopped = Boolean(verifyRequired || rateLimited || activeBreaker.active || signal?.aborted);
    let skippedPeekByAccount = false;
    let skippedAccVerifyPaused = false;
    let skippedAccCooldownUntil = "";
    let circuitBreakPersisted = false;
    try {
      for (const r of resolved) {
        let resolvedName = r.accountName || (resolved.length === 1 ? nameHint : "") || "";
        const accCooldown = r.bookId ? perAccountCooldowns.get(r.bookId) : null;
        if (accCooldown && (!resolvedName || resolvedName === "未知公众号") && !activeBreaker.active) {
          skippedPeekByAccount = true;
          if (accCooldown.verifyPaused) skippedAccVerifyPaused = true;
          if (accCooldown.cooldownUntil) {
            skippedAccCooldownUntil = maxFutureCooldownIso(skippedAccCooldownUntil, accCooldown.cooldownUntil);
          }
          if (accCooldown.reason && !warnings.includes(accCooldown.reason)) {
            warnings.push(accCooldown.reason);
          }
        }

        // If account name is still unknown and we have a logged-in WeRead session, peek 1 article to get mp_name
        if (
          (!resolvedName || resolvedName === "未知公众号") &&
          activeSession &&
          !peekStopped &&
          !accCooldown &&
          !signal?.aborted
        ) {
          try {
            const login = await activeSession.checkLogin({ probeApi: false, signal });
            if (login?.verifyRequired || login?.errorKind === ERROR_KINDS.VERIFY_REQUIRED) {
              verifyRequired = true;
              stopErrorKind = ERROR_KINDS.VERIFY_REQUIRED;
              stopReason = login.errMsg || login.transientError || "触发安全校验 (-2041 / 环境异常)";
              peekTriggeredAccounts.push(r);
              peekStopped = true;
            } else if (login?.rateLimited || login?.errorKind === ERROR_KINDS.RATE_LIMIT) {
              rateLimited = true;
              stopErrorKind = ERROR_KINDS.RATE_LIMIT;
              stopReason = login.errMsg || login.transientError || "触发微信读书频控限速";
              peekTriggeredAccounts.push(r);
              peekStopped = true;
            } else if (login?.expired || login?.errorKind === ERROR_KINDS.AUTH_EXPIRED) {
              needsLogin = true;
              stopErrorKind = ERROR_KINDS.AUTH_EXPIRED;
              stopReason = login.errMsg || "微信读书登录态已过期，请重新扫码";
              peekStopped = true;
            } else if (login?.loggedIn) {
              const pageRes = await activeSession.fetchArticlesPage(r.bookId, 0, { signal });
              if (pageRes?.ok) {
                const parsed = parseWeReadArticlesResponse(pageRes.data, { bookId: r.bookId });
                if (parsed.items[0]?.account && parsed.items[0].account !== "未知公众号") {
                  resolvedName = parsed.items[0].account;
                }
              } else if (pageRes) {
                const isVerify = Boolean(
                  pageRes.verifyRequired ||
                    pageRes.errCode === -2041 ||
                    pageRes.errorKind === ERROR_KINDS.VERIFY_REQUIRED
                );
                const isSoftRate = isCatalogSoftRateLimit(pageRes);
                const isRate = Boolean(
                  !isSoftRate &&
                    (pageRes.rateLimited ||
                      pageRes.errCode === -2013 ||
                      pageRes.errCode === 429 ||
                      pageRes.status === 429 ||
                      pageRes.errorKind === ERROR_KINDS.RATE_LIMIT)
                );
                const isAuth = Boolean(
                  pageRes.errCode === -2012 ||
                    pageRes.errCode === -2010 ||
                    pageRes.status === 401 ||
                    pageRes.errorKind === ERROR_KINDS.AUTH_EXPIRED
                );
                if (isVerify) {
                  verifyRequired = true;
                  stopErrorKind = ERROR_KINDS.VERIFY_REQUIRED;
                  stopReason = pageRes.errMsg || "触发安全校验 (-2041 / 环境异常)";
                  peekTriggeredAccounts.push(r);
                  peekStopped = true;
                } else if (isSoftRate) {
                  softRateLimit = true;
                  stopErrorKind = ERROR_KINDS.RATE_LIMIT;
                  stopReason = pageRes.errMsg || "触发微信读书操作频繁提示";
                  peekStopped = true;
                } else if (isRate) {
                  rateLimited = true;
                  stopErrorKind = ERROR_KINDS.RATE_LIMIT;
                  stopReason = pageRes.errMsg || "触发微信读书频控限速";
                  peekTriggeredAccounts.push(r);
                  peekStopped = true;
                } else if (isAuth) {
                  needsLogin = true;
                  stopErrorKind = ERROR_KINDS.AUTH_EXPIRED;
                  stopReason = pageRes.errMsg || "微信读书登录态已过期，请重新扫码";
                  peekStopped = true;
                }
              }
            }
          } catch (err) {
            if (signal?.aborted || err?.code === ERROR_KINDS.ABORTED || err?.errorKind === ERROR_KINDS.ABORTED) {
              peekStopped = true;
            } else if (
              err?.verifyRequired ||
              err?.errCode === -2041 ||
              err?.errorKind === ERROR_KINDS.VERIFY_REQUIRED ||
              err?.code === ERROR_KINDS.VERIFY_REQUIRED
            ) {
              verifyRequired = true;
              stopErrorKind = ERROR_KINDS.VERIFY_REQUIRED;
              stopReason = err?.message || "触发安全校验 (-2041 / 环境异常)";
              peekTriggeredAccounts.push(r);
              peekStopped = true;
            } else if (
              err?.rateLimited ||
              err?.errCode === -2013 ||
              err?.errCode === 429 ||
              err?.status === 429 ||
              err?.errorKind === ERROR_KINDS.RATE_LIMIT ||
              err?.code === ERROR_KINDS.RATE_LIMIT
            ) {
              rateLimited = true;
              stopErrorKind = ERROR_KINDS.RATE_LIMIT;
              stopReason = err?.message || "触发微信读书频控限速";
              peekTriggeredAccounts.push(r);
              peekStopped = true;
            } else if (
              err?.errCode === -2012 ||
              err?.errCode === -2010 ||
              err?.status === 401 ||
              err?.errorKind === ERROR_KINDS.AUTH_EXPIRED ||
              err?.code === ERROR_KINDS.AUTH_EXPIRED
            ) {
              needsLogin = true;
              stopErrorKind = ERROR_KINDS.AUTH_EXPIRED;
              stopReason = err?.message || "微信读书登录态已过期，请重新扫码";
              peekStopped = true;
            }
          }
        }

        if (!resolvedName) resolvedName = r.bookId;

        if (typeof saveAccountFn === "function") {
          await saveAccountFn({
            bookId: r.bookId,
            biz: r.biz,
            numericId: r.numericId,
            accountName: resolvedName,
            sampleUrl: r.sampleUrl || "",
          });
        }
        prepared.push({ r, resolvedName });
      }

      return await runWithFileLock(subscriptionsPath, async () => {
        const data = await loadSubscriptions({ outputDir, subscriptionsPath, signal });
        const added = [];
        const existing = [];
        const now = formatLocalIsoNow();

        for (const { r, resolvedName } of prepared) {
          const found = data.accounts.find((a) => a.bookId === r.bookId);
          if (found) {
            if (nameHint && resolved.length === 1) found.name = nameHint;
            else if ((found.name === found.bookId || found.name === "未知公众号") && resolvedName !== found.bookId) {
              found.name = resolvedName;
            }
            if (category && category !== "默认订阅") found.category = category;
            if (since) found.since = since;
            found.enabled = true;
            existing.push(found);
          } else {
            const entry = {
              id: r.bookId,
              bookId: r.bookId,
              biz: r.biz || "",
              name: resolvedName,
              category: category || "默认订阅",
              sampleUrl: r.sampleUrl || "",
              enabled: true,
              since: since || "",
              tags: Array.isArray(tags) ? tags : [],
              createdAt: now,
              lastCheckedAt: "",
              lastArticleDate: "",
              lastArticleTitle: "",
              totalSynced: 0,
              lastRunAdded: 0,
              lastStatus: "idle",
              lastError: "",
              consecutiveErrors: 0,
              cooldownUntil: "",
            };
            data.accounts.push(entry);
            added.push(entry);
          }
        }

        if (verifyRequired || (rateLimited && !softRateLimit)) {
          applyExternalCircuitBreakToData(data, {
            verifyRequired,
            rateLimited,
            softRateLimit,
            stopReason,
            stopErrorKind,
            accounts: peekTriggeredAccounts,
          });
        }
        const saved = await saveSubscriptions(data, { subscriptionsPath });
        circuitBreakPersisted = true;
        return {
          added,
          existing,
          warnings,
          ...(activeBreaker.active || skippedPeekByAccount
            ? {
                skippedPeekCooldown: true,
                verifyPaused: Boolean(activeBreaker.verifyPaused || skippedAccVerifyPaused),
                ...(activeBreaker.cooldownUntil || skippedAccCooldownUntil
                  ? { cooldownUntil: activeBreaker.cooldownUntil || skippedAccCooldownUntil }
                  : {}),
              }
            : {}),
          ...(verifyRequired ? { verifyRequired: true } : {}),
          rateLimited: Boolean(rateLimited),
          ...(softRateLimit ? { softRateLimit: true } : {}),
          ...(needsLogin ? { needsLogin: true } : {}),
          ...(stopReason ? { stopReason, stopMessage: stopReason } : {}),
          ...(stopErrorKind ? { stopErrorKind } : {}),
          data: saved,
        };
      });
    } finally {
      if ((verifyRequired || (rateLimited && !softRateLimit)) && !circuitBreakPersisted) {
        await recordExternalWeReadCircuitBreak(
          {
            verifyRequired,
            rateLimited,
            softRateLimit,
            stopReason,
            stopErrorKind,
            accounts: peekTriggeredAccounts,
          },
          { outputDir, subscriptionsPath }
        );
      }
    }
  } finally {
    if (ownSession && activeSession) activeSession.close();
  }
}

export async function updateSubscriptionAccount(
  bookId,
  patch = {},
  { outputDir = DEFAULT_OUTPUT_DIR, subscriptionsPath = SUBSCRIPTIONS_PATH } = {}
) {
  return await runWithFileLock(subscriptionsPath, async () => {
    const data = await loadSubscriptions({ outputDir, subscriptionsPath });
    const target = data.accounts.find((a) => a.bookId === bookId || a.id === bookId);
    if (!target) {
      throw new Error(`未找到订阅公众号：${bookId}`);
    }
    if (typeof patch.enabled === "boolean") {
      target.enabled = patch.enabled;
      if (patch.enabled === true && patch.cooldownUntil === undefined) {
        target.cooldownUntil = "";
        target.consecutiveErrors = 0;
        target.verifyRequired = false;
        target.verifyPaused = false;
      }
    }
    if (typeof patch.name === "string" && patch.name.trim()) target.name = patch.name.trim();
    if (typeof patch.category === "string") target.category = patch.category.trim() || "默认订阅";
    if (typeof patch.since === "string") target.since = patch.since.trim();
    if (Array.isArray(patch.tags)) target.tags = patch.tags;
    if (typeof patch.cooldownUntil === "string") target.cooldownUntil = patch.cooldownUntil;
    if (typeof patch.consecutiveErrors === "number") target.consecutiveErrors = Math.max(0, patch.consecutiveErrors);
    const saved = await saveSubscriptions(data, { subscriptionsPath });
    return { account: target, data: saved };
  });
}

export async function removeSubscriptionAccount(
  bookId,
  { outputDir = DEFAULT_OUTPUT_DIR, subscriptionsPath = SUBSCRIPTIONS_PATH } = {}
) {
  return await runWithFileLock(subscriptionsPath, async () => {
    const data = await loadSubscriptions({ outputDir, subscriptionsPath });
    const before = data.accounts.length;
    data.accounts = data.accounts.filter((a) => a.bookId !== bookId && a.id !== bookId);
    const removed = before - data.accounts.length;
    const saved = await saveSubscriptions(data, { subscriptionsPath });
    return { removed, data: saved };
  });
}

/**
 * Run incremental update check across all enabled subscriptions (or one specific bookId).
 * Optimized for minimal traffic: inspects only the top `lookbackPages` per account and stops paging
 * as soon as an entire page is already archived locally.
 */
export async function runSubscriptionsCheck({
  outputDir = DEFAULT_OUTPUT_DIR,
  bookId = "",
  trigger = "manual", // "manual" | "scheduled" | "digest_preflight" | "cli" | "mcp"
  delayMs = null,
  lookbackPages = null,
  maxPerAccount = null,
  downloadImages = null,
  saveJsonl = null,
  dailyLimit = null,
  skipRealtimePush = false,
  force = false,
  subscriptionsPath = SUBSCRIPTIONS_PATH,
  quotaPath = undefined,
  session = null,
  createSession = () => new WeReadSession(),
  syncWeReadAccountsFn = syncWeReadAccounts,
  pushFn = triggerNewArticlesPush,
  signal = null,
  onProgress = null,
} = {}) {
  const data = await loadSubscriptions({ outputDir, subscriptionsPath, signal });
  const initialCooldownUntil = data.scheduler.cooldownUntil || "";
  const initialAccState = new Map(
    data.accounts.map((a) => [
      a.bookId,
      {
        cooldownUntil: a.cooldownUntil || "",
        lastStatus: a.lastStatus || "",
        lastError: a.lastError || "",
      },
    ])
  );
  const cfg = data.scheduler;
  const hasExplicitFastDelay = delayMs !== null && delayMs !== undefined && Number(delayMs) < 100;
  const effDelayMs =
    delayMs !== null && delayMs !== undefined
      ? Math.max(0, Number(delayMs) || 0)
      : Math.max(1000, Number(cfg.delaySec) * 1000);
  const recoveryBackoffMs = hasExplicitFastDelay ? Math.min(Math.max(effDelayMs, 5), 100) : 3000;
  const effLookbackPages = Math.max(1, Number(lookbackPages ?? cfg.lookbackPages));
  const effMaxPerAccount = Math.max(1, Number(maxPerAccount ?? cfg.maxPerCheck));
  const effDownloadImages = downloadImages !== null ? Boolean(downloadImages) : Boolean(cfg.downloadImages);
  const effSaveJsonl = saveJsonl !== null ? Boolean(saveJsonl) : Boolean(cfg.saveJsonl);

  const targets = bookId
    ? data.accounts.filter((a) => a.bookId === bookId || a.id === bookId)
    : data.accounts.filter((a) => a.enabled);

  const runSummary = {
    kind: "subscription_sync",
    trigger,
    startedAt: formatLocalIsoNow(),
    finishedAt: "",
    accountsChecked: 0,
    totalNewArticles: 0,
    saved: 0,
    updated: 0,
    skipped: 0,
    filteredOut: 0,
    errors: 0,
    needsLogin: false,
    verifyRequired: false,
    schedulerPaused: false,
    skippedDisabled: false,
    skippedCooldown: false,
    stoppedEarly: false,
    stopReason: "",
    stopErrorKind: null,
    cooldownUntil: data.scheduler.cooldownUntil || "",
    cooldownReason: data.scheduler.cooldownReason || "",
    lastNotice: "",
    accountResults: [],
    newArticles: [],
    outputDir: path.resolve(outputDir),
    indexFile: path.join(path.resolve(outputDir), "00_文章索引.md"),
  };

  const verifyPaused = !data.scheduler.enabled && isSchedulerVerifyPaused(data.scheduler);
  if (!data.scheduler.enabled && (trigger === "scheduled" || (trigger === "digest_preflight" && verifyPaused))) {
    runSummary.finishedAt = formatLocalIsoNow();
    runSummary.schedulerPaused = true;
    runSummary.skippedDisabled = true;
    runSummary.stoppedEarly = true;
    if (verifyPaused) {
      runSummary.verifyRequired = true;
      runSummary.skippedCooldown = isFutureIso(data.scheduler.cooldownUntil);
      runSummary.stopErrorKind = ERROR_KINDS.VERIFY_REQUIRED;
    }
    runSummary.stopReason = verifyPaused
      ? "订阅调度因安全校验 (-2041 / 环境异常) 已暂停，跳过本次自动检查；请在完成人工验证并重新开启定时后恢复"
      : "后台定时订阅检查已关闭，跳过本次定时检查";
    if (verifyPaused && data.scheduler.lastNotice) {
      runSummary.lastNotice = data.scheduler.lastNotice;
    }
    return runSummary;
  }

  // Persisted global scheduler breaker gate across all triggers (manual, mcp, cli, single-bookId, digest_preflight, scheduled);
  // force only controls dedup-overwrite and never bypasses safety breaker or cooldowns.
  {
    const customSubsOpt =
      subscriptionsPath && path.resolve(subscriptionsPath) !== path.resolve(SUBSCRIPTIONS_PATH)
        ? { subscriptionsPath }
        : {};
    const breaker = await readActiveWeReadBreaker({ outputDir, ...customSubsOpt, signal });
    if (breaker.active) {
      runSummary.skippedCooldown = true;
      runSummary.stoppedEarly = true;
      runSummary.schedulerPaused = Boolean(breaker.verifyPaused);
      runSummary.verifyRequired = Boolean(breaker.verifyPaused);
      runSummary.rateLimited = Boolean(!breaker.verifyPaused && breaker.cooldownActive);
      runSummary.cooldownUntil = breaker.cooldownUntil || runSummary.cooldownUntil;
      runSummary.cooldownReason = breaker.cooldownReason || runSummary.cooldownReason;
      runSummary.stopErrorKind = breaker.stopErrorKind || ERROR_KINDS.RATE_LIMIT;
      runSummary.stopReason = breaker.message;
      runSummary.lastNotice = breaker.lastNotice || breaker.message;
      runSummary.finishedAt = formatLocalIsoNow();
      if (onProgress) {
        onProgress({ phase: "weread_warn", message: `⏳ ${runSummary.stopReason}` });
      }
      return runSummary;
    }
  }

  if (targets.length === 0) {
    runSummary.finishedAt = formatLocalIsoNow();
    runSummary.stopReason = bookId ? `未找到订阅公众号 ${bookId}` : "当前没有已启用的订阅公众号";
    return runSummary;
  }

  const touchedBookIds = new Set();
  let runClearedExpiredCooldown = false;

  if (!bookId && data.scheduler.cooldownUntil && !isFutureIso(data.scheduler.cooldownUntil)) {
    data.scheduler.cooldownUntil = "";
    data.scheduler.cooldownReason = "";
    runSummary.cooldownUntil = "";
    runSummary.cooldownReason = "";
    runClearedExpiredCooldown = true;
  }

  let runSetVerifyBreaker = false;
  let runSetCooldown = false;

  const persistMergedRunUpdates = async ({ includeRunRecord = false } = {}) => {
    await runWithFileLock(subscriptionsPath, async () => {
      const latest = await loadSubscriptions({ outputDir, subscriptionsPath });
      const latestByBookId = new Map(latest.accounts.map((a) => [a.bookId, a]));

      for (const id of touchedBookIds) {
        const runAcc = data.accounts.find((a) => a.bookId === id);
        const diskAcc = latestByBookId.get(id);
        if (!runAcc || !diskAcc) continue;
        diskAcc.lastCheckedAt = runAcc.lastCheckedAt;
        diskAcc.lastArticleDate = runAcc.lastArticleDate;
        diskAcc.lastArticleTitle = runAcc.lastArticleTitle;
        diskAcc.totalSynced = runAcc.totalSynced;
        diskAcc.lastRunAdded = runAcc.lastRunAdded;

        const initAcc = initialAccState.get(id);
        const diskCooldownChanged =
          Boolean(diskAcc.cooldownUntil) &&
          diskAcc.cooldownUntil !== (initAcc?.cooldownUntil || "") &&
          isFutureIso(diskAcc.cooldownUntil);
        const diskStatusConcurrentProtect =
          (diskAcc.lastStatus === "rate_limited" || diskAcc.lastStatus === "needs_login") &&
          diskAcc.lastStatus !== (initAcc?.lastStatus || "") &&
          (runAcc.lastStatus === "up_to_date" || runAcc.lastStatus === "updated" || runAcc.lastStatus === "cooldown");
        const preserveConcurrentAccBlock =
          (diskCooldownChanged || diskStatusConcurrentProtect) && runAcc.lastStatus !== "rate_limited";

        if (!preserveConcurrentAccBlock) {
          diskAcc.lastStatus = runAcc.lastStatus;
          diskAcc.lastError = runAcc.lastError;
          diskAcc.consecutiveErrors = runAcc.consecutiveErrors;
          if (typeof runAcc.verifyRequired === "boolean") {
            diskAcc.verifyRequired = runAcc.verifyRequired;
          }
          if (typeof runAcc.verifyPaused === "boolean") {
            diskAcc.verifyPaused = runAcc.verifyPaused;
          }
          const diskCoolMs = Date.parse(diskAcc.cooldownUntil || "");
          const runCoolMs = Date.parse(runAcc.cooldownUntil || "");
          const diskHasFuture = Number.isFinite(diskCoolMs) && diskCoolMs > Date.now();
          const runHasFuture = Number.isFinite(runCoolMs) && runCoolMs > Date.now();
          if (diskHasFuture && runHasFuture) {
            if (runCoolMs >= diskCoolMs) {
              diskAcc.cooldownUntil = runAcc.cooldownUntil;
            }
          } else if (runHasFuture) {
            diskAcc.cooldownUntil = runAcc.cooldownUntil;
          } else if (diskHasFuture) {
            const isCleanAccCompletion = runAcc.lastStatus === "up_to_date" || runAcc.lastStatus === "updated";
            if (!diskCooldownChanged && isCleanAccCompletion) {
              diskAcc.cooldownUntil = "";
            }
          } else {
            diskAcc.cooldownUntil = runAcc.cooldownUntil;
          }
        }
        if (
          (!diskAcc.name || diskAcc.name === diskAcc.bookId || diskAcc.name === "未知公众号") &&
          runAcc.name &&
          runAcc.name !== runAcc.bookId &&
          runAcc.name !== "未知公众号"
        ) {
          diskAcc.name = runAcc.name;
        }
      }

      if (includeRunRecord) {
        if (!bookId) {
          latest.scheduler.lastGlobalCheckAt = runSummary.finishedAt;
        }
        if (runSetVerifyBreaker) {
          latest.scheduler.enabled = false;
          latest.scheduler.verifyPaused = true;
          latest.scheduler.nextGlobalCheckAt = "";
          const latestCoolMs = Date.parse(latest.scheduler.cooldownUntil || "");
          const nextCoolMs = Date.parse(data.scheduler.cooldownUntil || "");
          if (!Number.isFinite(latestCoolMs) || (Number.isFinite(nextCoolMs) && nextCoolMs >= latestCoolMs)) {
            latest.scheduler.cooldownUntil = data.scheduler.cooldownUntil;
          }
          latest.scheduler.cooldownReason = data.scheduler.cooldownReason;
          latest.scheduler.lastNotice = data.scheduler.lastNotice;
        } else if (runSetCooldown) {
          const latestCoolMs = Date.parse(latest.scheduler.cooldownUntil || "");
          const nextCoolMs = Date.parse(data.scheduler.cooldownUntil || "");
          if (!Number.isFinite(latestCoolMs) || (Number.isFinite(nextCoolMs) && nextCoolMs >= latestCoolMs)) {
            latest.scheduler.cooldownUntil = data.scheduler.cooldownUntil;
            latest.scheduler.cooldownReason = data.scheduler.cooldownReason;
            latest.scheduler.lastNotice = data.scheduler.lastNotice;
          }
        } else if (!bookId && !runSummary.stoppedEarly && !runSummary.needsLogin && runSummary.errors === 0) {
          const latestVerifyPaused = !latest.scheduler.enabled && isSchedulerVerifyPaused(latest.scheduler);
          const cooldownChangedConcurrently =
            Boolean(latest.scheduler.cooldownUntil) &&
            latest.scheduler.cooldownUntil !== initialCooldownUntil &&
            isFutureIso(latest.scheduler.cooldownUntil);
          if (!latestVerifyPaused && !cooldownChangedConcurrently) {
            latest.scheduler.cooldownUntil = "";
            latest.scheduler.cooldownReason = "";
            latest.scheduler.lastNotice = "";
            latest.scheduler.verifyPaused = false;
            runSummary.cooldownUntil = "";
            runSummary.cooldownReason = "";
            runSummary.lastNotice = "";
          }
        } else if (
          runClearedExpiredCooldown &&
          !bookId &&
          !isFutureIso(latest.scheduler.cooldownUntil) &&
          !(!latest.scheduler.enabled && isSchedulerVerifyPaused(latest.scheduler))
        ) {
          latest.scheduler.cooldownUntil = "";
          latest.scheduler.cooldownReason = "";
        }

        latest.recentRuns.unshift({
          trigger,
          at: runSummary.finishedAt,
          accountsChecked: runSummary.accountsChecked,
          newArticles: runSummary.totalNewArticles,
          errors: runSummary.errors,
          stoppedEarly: runSummary.stoppedEarly,
          stopReason: runSummary.stopReason,
          titles: runSummary.newArticles.slice(0, 8).map((a) => `${a.account}: ${a.title}`),
        });
        latest.recentRuns = latest.recentRuns.slice(0, 30);
      } else if (
        runClearedExpiredCooldown &&
        !bookId &&
        !isFutureIso(latest.scheduler.cooldownUntil) &&
        !(!latest.scheduler.enabled && isSchedulerVerifyPaused(latest.scheduler))
      ) {
        latest.scheduler.cooldownUntil = "";
        latest.scheduler.cooldownReason = "";
      }

      await saveSubscriptions(latest, { subscriptionsPath });
    });
  };

  // Per-account cooldown / verify-pause partitioning (enforced for all enabled accounts and single-bookId checks; force only affects dedup)
  let activeTargets = [];
  for (const acc of targets) {
    const accVerifyPaused = Boolean(acc.verifyPaused || acc.verifyRequired);
    const hasFutureCooldown = isFutureIso(acc.cooldownUntil);
    if (accVerifyPaused || hasFutureCooldown) {
      if (accVerifyPaused) {
        acc.lastStatus = "rate_limited";
        if (acc.cooldownUntil && !hasFutureCooldown) {
          acc.cooldownUntil = "";
        }
      } else {
        acc.lastStatus = "cooldown";
      }
      touchedBookIds.add(acc.bookId);
      runSummary.accountResults.push({
        bookId: acc.bookId,
        name: acc.name,
        status: accVerifyPaused ? "verify_paused" : "cooldown",
        added: 0,
        ...(accVerifyPaused ? { verifyPaused: true } : {}),
        cooldownUntil: hasFutureCooldown ? acc.cooldownUntil : "",
      });
    } else {
      if (acc.cooldownUntil) {
        acc.cooldownUntil = "";
        touchedBookIds.add(acc.bookId);
      }
      activeTargets.push(acc);
    }
  }
  if (activeTargets.length === 0) {
    const anyVerifyPaused = targets.some((a) => Boolean(a.verifyPaused || a.verifyRequired));
    runSummary.skippedCooldown = true;
    runSummary.stoppedEarly = true;
    runSummary.verifyRequired = anyVerifyPaused;
    runSummary.rateLimited = !anyVerifyPaused;
    runSummary.stopErrorKind = anyVerifyPaused ? ERROR_KINDS.VERIFY_REQUIRED : ERROR_KINDS.RATE_LIMIT;
    runSummary.cooldownUntil =
      runSummary.cooldownUntil ||
      targets.map((a) => (isFutureIso(a.cooldownUntil) ? a.cooldownUntil : "")).filter(Boolean).sort().slice(-1)[0] ||
      "";
    runSummary.stopReason = anyVerifyPaused
      ? bookId
        ? `公众号 ${targets[0]?.name || bookId} 因安全校验 (-2041 / 环境异常) 已暂停，跳过本次检查`
        : "所有目标公众号均因安全校验 (-2041 / 环境异常) 处于暂停状态，跳过本次检查"
      : bookId
      ? `公众号 ${targets[0]?.name || bookId} 处于单号冷却期（至 ${targets[0]?.cooldownUntil}），跳过本次检查`
      : "所有已启用公众号均处于单号冷却期，跳过本次检查";
    runSummary.finishedAt = formatLocalIsoNow();
    await persistMergedRunUpdates({ includeRunRecord: false });
    return runSummary;
  }

  // Humanized traversal order without mutating persisted data.accounts order
  if (activeTargets.length > 1) {
    const healthy = shuffleArray(activeTargets.filter((a) => (a.consecutiveErrors || 0) === 0));
    const recovering = shuffleArray(activeTargets.filter((a) => (a.consecutiveErrors || 0) > 0));
    activeTargets = [...healthy, ...recovering];
  }

  const store = new ArticleIndexStore(outputDir);
  await store.load({ signal });

  const ownSession = !session;
  const activeSession = session || createSession();
  let savedInRun = false;

  const applyVerifyCircuitBreaker = (reason, acc = null) => {
    const cleanReason = reason || "触发安全校验 (-2041 / 环境异常)";
    const cooldownUntil = formatLocalIsoAt(Date.now() + 2 * 60 * 60 * 1000);
    runSetVerifyBreaker = true;
    runSetCooldown = true;
    runSummary.stoppedEarly = true;
    runSummary.verifyRequired = true;
    runSummary.stopErrorKind = ERROR_KINDS.VERIFY_REQUIRED;
    data.scheduler.enabled = false;
    data.scheduler.verifyPaused = true;
    data.scheduler.cooldownUntil = maxFutureCooldownIso(data.scheduler.cooldownUntil, cooldownUntil);
    data.scheduler.cooldownReason = cleanReason;
    runSummary.schedulerPaused = true;
    runSummary.cooldownUntil = data.scheduler.cooldownUntil;
    runSummary.cooldownReason = cleanReason;
    if (acc) {
      acc.lastStatus = "rate_limited";
      acc.verifyRequired = true;
      acc.verifyPaused = true;
      acc.cooldownUntil = maxFutureCooldownIso(acc.cooldownUntil, cooldownUntil);
      touchedBookIds.add(acc.bookId);
    }
    runSummary.stopReason = `${cleanReason}（已自动暂停后台定时检查并进入 2 小时冷却保护，避免反复触碰延长冷却；解除验证后可重新开启定时）`;
    data.scheduler.lastNotice = runSummary.stopReason;
    runSummary.lastNotice = runSummary.stopReason;
  };

  const applyRateLimitCooldown = (reason, minutes = 30) => {
    const cleanReason = reason || "触发微信读书频控限速";
    runSetCooldown = true;
    data.scheduler.cooldownUntil = formatLocalIsoAt(Date.now() + minutes * 60 * 1000);
    data.scheduler.cooldownReason = cleanReason;
    data.scheduler.lastNotice = cleanReason;
    runSummary.cooldownUntil = data.scheduler.cooldownUntil;
    runSummary.cooldownReason = cleanReason;
    runSummary.lastNotice = cleanReason;
  };

  const finalizeRunState = async () => {
    if (!runSummary.finishedAt) {
      runSummary.finishedAt = formatLocalIsoNow();
    }
    await persistMergedRunUpdates({ includeRunRecord: true });
    savedInRun = true;
  };

  const fetchArticlesPageWithRecovery = async (bookIdArg, offsetArg) => {
    const attemptFetch = async () => {
      try {
        return await activeSession.fetchArticlesPage(bookIdArg, offsetArg, { signal });
      } catch (err) {
        return {
          ok: false,
          thrown: true,
          status: 0,
          errCode: err?.errCode ?? -1,
          errorKind: err?.errorKind || err?.code || classifyCdpOrNetworkError(err),
          errMsg: String(err?.message || err),
          verifyRequired: Boolean(err?.verifyRequired),
        };
      }
    };

    const classifyPageFailure = (resOrErr) => {
      const msg = String(resOrErr?.errMsg || resOrErr?.message || "");
      const code = Number(resOrErr?.errCode || 0);
      if (
        resOrErr?.verifyRequired ||
        code === -2041 ||
        resOrErr?.errorKind === ERROR_KINDS.VERIFY_REQUIRED ||
        resOrErr?.code === ERROR_KINDS.VERIFY_REQUIRED ||
        detectWeReadSoftError(msg).kind === "verify_required"
      ) {
        return ERROR_KINDS.VERIFY_REQUIRED;
      }
      if (
        code === -2012 ||
        code === -2010 ||
        code === 401 ||
        resOrErr?.errorKind === ERROR_KINDS.AUTH_EXPIRED ||
        resOrErr?.code === ERROR_KINDS.AUTH_EXPIRED
      ) {
        return ERROR_KINDS.AUTH_EXPIRED;
      }
      if (
        resOrErr?.softRateLimit ||
        code === -2013 ||
        code === 429 ||
        resOrErr?.errorKind === ERROR_KINDS.RATE_LIMIT ||
        resOrErr?.code === ERROR_KINDS.RATE_LIMIT
      ) {
        return ERROR_KINDS.RATE_LIMIT;
      }
      const inferred =
        resOrErr?.errorKind ||
        resOrErr?.code ||
        classifyCdpOrNetworkError(resOrErr) ||
        (!activeSession.isConnected?.() ? ERROR_KINDS.CDP_DISCONNECTED : ERROR_KINDS.NETWORK_ERROR);
      return inferred;
    };

    let res = await attemptFetch();
    if (res?.ok) return { ok: true, pageRes: res };

    let kind = classifyPageFailure(res);
    const isSoftRate = isCatalogSoftRateLimit(res);
    if (kind === ERROR_KINDS.VERIFY_REQUIRED || kind === ERROR_KINDS.AUTH_EXPIRED || kind === ERROR_KINDS.RATE_LIMIT || kind === ERROR_KINDS.ABORTED) {
      return { ok: false, kind, softRateLimit: isSoftRate, errCode: res?.errCode, errMsg: res?.errMsg || "拉取目录失败" };
    }
    if (!isRetryableNetworkOrCdpError({ ...res, errorKind: kind })) {
      return { ok: false, kind, softRateLimit: isSoftRate, errCode: res?.errCode, errMsg: res?.errMsg || "拉取目录失败" };
    }

    if (signal?.aborted) {
      return { ok: false, kind: ERROR_KINDS.ABORTED, errMsg: "用户手动中止订阅检查" };
    }

    // On cdp_timeout, M1 already spent up to ~25s + cleanup; do NOT retry the same hung account
    // (which would double to ~50s+). Reset session cleanly before moving to the next account.
    if (kind === ERROR_KINDS.CDP_TIMEOUT) {
      const rc =
        typeof activeSession.reconnect === "function"
          ? await activeSession.reconnect({ autoLaunch: true, bringToFront: false, signal }).catch(() => ({ connected: false }))
          : typeof activeSession.ensureConnected === "function"
          ? await activeSession.ensureConnected({ autoLaunch: true, bringToFront: false, signal }).catch(() => ({ connected: false }))
          : { connected: false };
      if (signal?.aborted) {
        return { ok: false, kind: ERROR_KINDS.ABORTED, errMsg: "用户手动中止订阅检查" };
      }
      if (!rc?.connected) {
        return {
          ok: false,
          kind: ERROR_KINDS.CDP_DISCONNECTED,
          reconnectFailed: true,
          errCode: res?.errCode,
          errMsg: res?.errMsg ? `${res.errMsg}（浏览器 CDP 重连失败）` : "浏览器 CDP 重连失败",
        };
      }
      return {
        ok: false,
        kind: ERROR_KINDS.CDP_TIMEOUT,
        sessionReset: true,
        errCode: res?.errCode,
        errMsg: res?.errMsg || "拉取目录超时",
      };
    }

    await politeDelayAbortable(recoveryBackoffMs, signal);
    if (signal?.aborted) {
      return { ok: false, kind: ERROR_KINDS.ABORTED, errMsg: "用户手动中止订阅检查" };
    }

    if (kind === ERROR_KINDS.CDP_DISCONNECTED || !activeSession.isConnected?.()) {
      const rc =
        typeof activeSession.reconnect === "function"
          ? await activeSession.reconnect({ autoLaunch: true, bringToFront: false, signal }).catch(() => ({ connected: false }))
          : typeof activeSession.ensureConnected === "function"
          ? await activeSession.ensureConnected({ autoLaunch: true, bringToFront: false, signal }).catch(() => ({ connected: false }))
          : { connected: false };
      if (signal?.aborted) {
        return { ok: false, kind: ERROR_KINDS.ABORTED, errMsg: "用户手动中止订阅检查" };
      }
      if (!rc?.connected) {
        return {
          ok: false,
          kind: ERROR_KINDS.CDP_DISCONNECTED,
          reconnectFailed: true,
          errMsg: "浏览器 CDP 重连失败",
        };
      }
    }

    res = await attemptFetch();
    if (res?.ok) return { ok: true, pageRes: res };
    kind = classifyPageFailure(res);
    return {
      ok: false,
      kind,
      softRateLimit: isCatalogSoftRateLimit(res),
      errCode: res?.errCode,
      errMsg: res?.errMsg || "拉取目录失败",
    };
  };

  try {
    if (onProgress) {
      onProgress({
        phase: "sub",
        message: `开始执行订阅更新检查（${trigger === "scheduled" ? "定时自动" : "手动触发"}，共 ${activeTargets.length} 个公众号）...`,
      });
    }

    let conn = null;
    let connectErr = null;
    try {
      conn = await activeSession.connect({ autoLaunch: true, bringToFront: false, signal });
    } catch (err) {
      connectErr = err;
      conn = { connected: false };
    }
    if (!conn?.connected && !signal?.aborted) {
      try {
        if (typeof activeSession.reconnect === "function") {
          conn = await activeSession.reconnect({ autoLaunch: true, bringToFront: false, signal });
        }
      } catch (err) {
        connectErr = err;
        conn = { connected: false };
      }
    }
    if (!conn?.connected) {
      if (signal?.aborted || connectErr?.errorKind === ERROR_KINDS.ABORTED || connectErr?.code === ERROR_KINDS.ABORTED) {
        runSummary.stoppedEarly = true;
        runSummary.stopErrorKind = ERROR_KINDS.ABORTED;
        runSummary.stopReason = "用户手动中止订阅检查";
        await finalizeRunState();
        return runSummary;
      }
      runSummary.needsLogin = false;
      runSummary.stoppedEarly = true;
      runSummary.stopErrorKind = classifyCdpOrNetworkError(connectErr) || ERROR_KINDS.CDP_DISCONNECTED;
      runSummary.stopReason = connectErr?.message || "连接微信读书浏览器 CDP 会话失败，请检查浏览器窗口";
      for (const acc of activeTargets) {
        acc.lastStatus = "error";
        acc.lastError = runSummary.stopReason;
        touchedBookIds.add(acc.bookId);
        runSummary.errors++;
        runSummary.accountResults.push({
          bookId: acc.bookId,
          name: acc.name,
          status: "error",
          added: 0,
          error: runSummary.stopReason,
        });
      }
      await finalizeRunState();
      return runSummary;
    }

    const safeProbeLogin = async () => {
      try {
        return await activeSession.checkLogin({ probeApi: true, signal });
      } catch (err) {
        if (signal?.aborted || err?.errorKind === ERROR_KINDS.ABORTED || err?.code === ERROR_KINDS.ABORTED) {
          return {
            loggedIn: false,
            verified: false,
            probeFailed: false,
            aborted: true,
            errorKind: ERROR_KINDS.ABORTED,
            errMsg: "用户手动中止订阅检查",
          };
        }
        return {
          loggedIn: false,
          verified: false,
          probeFailed: true,
          transientError: String(err?.message || err),
          errorKind: classifyCdpOrNetworkError(err) || ERROR_KINDS.CDP_DISCONNECTED,
        };
      }
    };

    const handleRejectedLoginProbe = async (loginRes) => {
      if (signal?.aborted || loginRes?.aborted || loginRes?.errorKind === ERROR_KINDS.ABORTED) {
        runSummary.stoppedEarly = true;
        runSummary.stopErrorKind = ERROR_KINDS.ABORTED;
        runSummary.stopReason = "用户手动中止订阅检查";
        await finalizeRunState();
        return true;
      }
      if (loginRes.verifyRequired || loginRes.errorKind === ERROR_KINDS.VERIFY_REQUIRED) {
        applyVerifyCircuitBreaker(loginRes.errMsg || loginRes.transientError);
        for (const acc of activeTargets) {
          acc.lastStatus = "rate_limited";
          acc.verifyRequired = true;
          acc.verifyPaused = true;
          acc.lastError = runSummary.stopReason;
          acc.cooldownUntil = maxFutureCooldownIso(acc.cooldownUntil, runSummary.cooldownUntil);
          touchedBookIds.add(acc.bookId);
          runSummary.errors++;
          runSummary.accountResults.push({
            bookId: acc.bookId,
            name: acc.name,
            status: "rate_limited",
            verifyRequired: true,
            added: 0,
            error: runSummary.stopReason,
          });
        }
        await finalizeRunState();
        return true;
      }
      if (loginRes.rateLimited || loginRes.errorKind === ERROR_KINDS.RATE_LIMIT) {
        const msg = loginRes.errMsg || loginRes.transientError || "触发微信读书频控限速 (429 / -2013)";
        runSummary.needsLogin = false;
        runSummary.stoppedEarly = true;
        runSummary.stopErrorKind = ERROR_KINDS.RATE_LIMIT;
        runSummary.stopReason = msg;
        if (loginRes.softRateLimit) {
          runSummary.softRateLimit = true;
        } else {
          applyRateLimitCooldown(msg, 30);
        }
        for (const acc of activeTargets) {
          acc.lastStatus = "rate_limited";
          acc.lastError = msg;
          touchedBookIds.add(acc.bookId);
          runSummary.errors++;
          runSummary.accountResults.push({
            bookId: acc.bookId,
            name: acc.name,
            status: "rate_limited",
            added: 0,
            error: msg,
          });
        }
        await finalizeRunState();
        return true;
      }
      return false;
    };

    let login = await safeProbeLogin();
    if (await handleRejectedLoginProbe(login)) {
      return runSummary;
    }
    if (login.probeFailed && login.errCode !== 403 && !signal?.aborted) {
      if (onProgress) {
        onProgress({
          phase: "weread_warn",
          message: `⚠️ 微信读书连接探测波动（${login.transientError || "探测异常"}），正在尝试恢复后重试...`,
        });
      }
      if (
        !login.loggedIn ||
        !activeSession.isConnected?.() ||
        login.errorKind === ERROR_KINDS.CDP_TIMEOUT ||
        login.errorKind === ERROR_KINDS.CDP_DISCONNECTED
      ) {
        try {
          if (typeof activeSession.reconnect === "function") {
            await activeSession.reconnect({ autoLaunch: true, bringToFront: false, signal });
          } else if (typeof activeSession.ensureConnected === "function") {
            await activeSession.ensureConnected({ autoLaunch: true, bringToFront: false, signal });
          }
        } catch {}
      } else {
        await politeDelayAbortable(recoveryBackoffMs, signal);
      }
      login = await safeProbeLogin();
      if (await handleRejectedLoginProbe(login)) {
        return runSummary;
      }
    }

    if (!login.loggedIn && login.probeFailed) {
      runSummary.needsLogin = false;
      runSummary.stoppedEarly = true;
      runSummary.stopErrorKind = login.errorKind || ERROR_KINDS.CDP_DISCONNECTED;
      runSummary.stopReason = login.transientError || "微信读书连接探测失败，请检查网络或浏览器窗口";
      for (const acc of activeTargets) {
        acc.lastStatus = "error";
        acc.lastError = runSummary.stopReason;
        touchedBookIds.add(acc.bookId);
        runSummary.errors++;
        runSummary.accountResults.push({
          bookId: acc.bookId,
          name: acc.name,
          status: "error",
          added: 0,
          error: runSummary.stopReason,
        });
      }
      await finalizeRunState();
      return runSummary;
    }

    if (!login.loggedIn) {
      runSummary.needsLogin = true;
      runSummary.stoppedEarly = true;
      runSummary.stopErrorKind = ERROR_KINDS.AUTH_EXPIRED;
      runSummary.stopReason = login.expired
        ? login.errMsg || "微信读书登录已过期，请点击「登录微信读书」重新扫码"
        : "尚未登录微信读书，请先点击「登录微信读书」微信扫码";
      for (const acc of activeTargets) {
        acc.lastStatus = "needs_login";
        acc.lastError = runSummary.stopReason;
        touchedBookIds.add(acc.bookId);
        runSummary.accountResults.push({
          bookId: acc.bookId,
          name: acc.name,
          status: "needs_login",
          added: 0,
          error: runSummary.stopReason,
        });
      }
      await finalizeRunState();
      return runSummary;
    }

    if (login.loggedIn && login.probeFailed && onProgress) {
      onProgress({
        phase: "weread_warn",
        message: `⚠️ 会话实时探测受网络波动影响（${login.transientError || "探测异常"}），但本地登录态有效，尝试继续检查订阅...`,
      });
    }

    let globalApiCalls = 0;
    let consecutiveTransientFailures = 0;

    for (let idx = 0; idx < activeTargets.length; idx++) {
      if (signal?.aborted) {
        runSummary.stoppedEarly = true;
        runSummary.stopErrorKind = ERROR_KINDS.ABORTED;
        runSummary.stopReason = "用户手动中止订阅检查";
        break;
      }

      const acc = activeTargets[idx];
      if (idx > 0) {
        const interAccountMs = effDelayMs === 0 ? 0 : Math.round(effDelayMs * (1.0 + Math.random() * 0.8));
        await politeDelayAbortable(interAccountMs, signal);
        if (signal?.aborted) {
          runSummary.stoppedEarly = true;
          runSummary.stopErrorKind = ERROR_KINDS.ABORTED;
          runSummary.stopReason = "用户手动中止订阅检查";
          break;
        }
      }

      if (onProgress) {
        onProgress({
          phase: "sub",
          message: `[订阅 ${idx + 1}/${activeTargets.length}] 正在检查「${acc.name}」(${acc.bookId}) 是否有新文章...`,
        });
      }

      const newItems = [];
      let offset = 0;
      let accStopped = false;
      let accErr = "";
      let accErrKind = null;
      let accSoftRateLimit = false;
      let accReconnectFailed = false;
      let newestSeenDate = acc.lastArticleDate || "";
      let newestSeenTitle = acc.lastArticleTitle || "";

      for (let page = 1; page <= effLookbackPages; page++) {
        if (signal?.aborted) {
          accStopped = true;
          accErr = "用户手动中止订阅检查";
          accErrKind = ERROR_KINDS.ABORTED;
          break;
        }
        if (page > 1) {
          await politeDelayAbortable(effDelayMs, signal);
          if (signal?.aborted) {
            accStopped = true;
            accErr = "用户手动中止订阅检查";
            accErrKind = ERROR_KINDS.ABORTED;
            break;
          }
        }

        globalApiCalls++;
        const fetched = await fetchArticlesPageWithRecovery(acc.bookId, offset);
        if (!fetched.ok) {
          accStopped = true;
          accErr = fetched.errMsg || "拉取目录失败";
          accErrKind = fetched.kind || ERROR_KINDS.NETWORK_ERROR;
          accSoftRateLimit = Boolean(fetched.softRateLimit);
          accReconnectFailed = Boolean(fetched.reconnectFailed);
          break;
        }
        const pageRes = fetched.pageRes;

        const parsed = parseWeReadArticlesResponse(pageRes.data, {
          bookId: acc.bookId,
          accountHint: acc.name,
        });

        if (parsed.rawGroupCount === 0) break;
        offset += parsed.rawGroupCount;

        // Backfill real account name
        if (parsed.items[0]?.account && parsed.items[0].account !== "未知公众号") {
          if (!acc.name || acc.name === acc.bookId || acc.name === "未知公众号") {
            acc.name = parsed.items[0].account;
          }
        }
        if (parsed.items[0]?.date && (!newestSeenDate || parsed.items[0].date >= newestSeenDate)) {
          newestSeenDate = parsed.items[0].date;
          newestSeenTitle = parsed.items[0].title || newestSeenTitle;
        }

        let unseenOnThisPage = 0;
        let allOlderThanSince = Boolean(acc.since) && parsed.items.length > 0;

        for (const item of parsed.items) {
          if (acc.since && item.date && item.date >= acc.since) {
            allOlderThanSince = false;
          } else if (acc.since && !item.date) {
            allOlderThanSince = false;
          }
          if (acc.since && item.date && item.date < acc.since) continue;

          const uid = parseWechatUrlIdentity(item.url || "");
          const probe = {
            reviewId: item.reviewId,
            sourceUrl: uid.canonicalUrl || item.url || "",
            articleKey: uid.articleKey || "",
            account: item.account,
            date: item.date,
            publishedAt: item.publishedAt || "",
            title: item.title,
          };
          const dup = store.findDuplicate({
            meta: probe,
            contentHash: "",
          });
          const knownEmpty = store.findKnownEmpty(probe);

          if (force || (!dup.duplicate && !knownEmpty.knownEmpty)) {
            unseenOnThisPage++;
            newItems.push({ ...item, biz: acc.biz || "" });
            if (newItems.length >= effMaxPerAccount) break;
          }
        }

        // Fast early stop: if this entire page is already archived locally, no need to check older pages!
        if ((!force && unseenOnThisPage === 0) || allOlderThanSince || newItems.length >= effMaxPerAccount) {
          break;
        }
      }

      const nowIso = formatLocalIsoNow();
      touchedBookIds.add(acc.bookId);
      acc.lastCheckedAt = nowIso;
      if (newestSeenDate) acc.lastArticleDate = newestSeenDate;
      if (newestSeenTitle) acc.lastArticleTitle = newestSeenTitle;

      if (accStopped) {
        acc.lastRunAdded = 0;
        if (accErrKind === ERROR_KINDS.ABORTED) {
          acc.lastStatus = "error";
          acc.lastError = accErr;
          runSummary.stoppedEarly = true;
          runSummary.stopErrorKind = ERROR_KINDS.ABORTED;
          runSummary.stopReason = accErr;
          runSummary.accountResults.push({
            bookId: acc.bookId,
            name: acc.name,
            status: acc.lastStatus,
            added: 0,
            error: accErr,
          });
          break;
        }

        runSummary.errors++;
        if (accErrKind === ERROR_KINDS.AUTH_EXPIRED) {
          acc.lastStatus = "needs_login";
          acc.lastError = accErr;
          runSummary.needsLogin = true;
          runSummary.stoppedEarly = true;
          runSummary.stopErrorKind = ERROR_KINDS.AUTH_EXPIRED;
          runSummary.stopReason = accErr;
        } else if (accErrKind === ERROR_KINDS.VERIFY_REQUIRED) {
          acc.lastStatus = "rate_limited";
          acc.verifyRequired = true;
          acc.verifyPaused = true;
          acc.lastError = accErr;
          applyVerifyCircuitBreaker(accErr, acc);
        } else if (accErrKind === ERROR_KINDS.RATE_LIMIT) {
          acc.lastStatus = "rate_limited";
          acc.verifyRequired = false;
          acc.verifyPaused = false;
          acc.lastError = accErr;
          runSummary.stoppedEarly = true;
          runSummary.stopErrorKind = ERROR_KINDS.RATE_LIMIT;
          runSummary.stopReason = accErr;
          if (accSoftRateLimit) {
            runSummary.softRateLimit = true;
          } else {
            applyRateLimitCooldown(accErr, 30);
          }
        } else {
          acc.lastStatus = "error";
          acc.lastError = accErr;
          acc.consecutiveErrors = (acc.consecutiveErrors || 0) + 1;
          if (acc.consecutiveErrors >= 2) {
            const coolMin = Math.min(120, 5 * 2 ** (acc.consecutiveErrors - 2));
            acc.cooldownUntil = maxFutureCooldownIso(acc.cooldownUntil, formatLocalIsoAt(Date.now() + coolMin * 60 * 1000));
          }
          consecutiveTransientFailures++;
          if (accReconnectFailed) {
            runSummary.stoppedEarly = true;
            runSummary.stopErrorKind = ERROR_KINDS.CDP_DISCONNECTED;
            runSummary.stopReason = accErr || "浏览器 CDP 重连失败";
          } else if (consecutiveTransientFailures >= 3) {
            runSummary.stoppedEarly = true;
            runSummary.stopErrorKind = accErrKind;
            runSummary.stopReason = `连续 ${consecutiveTransientFailures} 个公众号检查遇到网络/CDP 异常（${accErr}），已进入 15 分钟冷却保护`;
            applyRateLimitCooldown(runSummary.stopReason, 15);
          }
        }

        runSummary.accountResults.push({
          bookId: acc.bookId,
          name: acc.name,
          status: acc.lastStatus,
          added: 0,
          error: accErr,
        });
        if (onProgress) {
          onProgress({ phase: "weread_warn", message: `⚠️ 「${acc.name}」检查中断：${accErr}` });
        }
        if (runSummary.stoppedEarly) break;
        if (!activeSession.isConnected?.() && typeof activeSession.ensureConnected === "function") {
          await activeSession.ensureConnected({ autoLaunch: true, bringToFront: false }).catch(() => {});
        }
        continue;
      }

      runSummary.accountsChecked++;

      if (newItems.length === 0) {
        consecutiveTransientFailures = 0;
        acc.consecutiveErrors = 0;
        acc.cooldownUntil = "";
        acc.verifyRequired = false;
        acc.verifyPaused = false;
        acc.lastStatus = "up_to_date";
        acc.lastError = "";
        acc.lastRunAdded = 0;
        runSummary.accountResults.push({
          bookId: acc.bookId,
          name: acc.name,
          status: "up_to_date",
          added: 0,
        });
        if (onProgress) {
          onProgress({
            phase: "sub",
            message: `✓ 「${acc.name}」已是最新（暂无新文章，跳过正文拉取）`,
          });
        }
        continue;
      }

      if (onProgress) {
        onProgress({
          phase: "sub_new",
          message: `发现「${acc.name}」有 ${newItems.length} 篇新文章！开始自动下载并清洗入库...`,
        });
      }

      // Close outer session temporarily before running syncWeReadAccountsFn with prefetchedItems
      activeSession.close();
      let syncRes = null;
      const parsedDailyLimit =
        dailyLimit !== null && dailyLimit !== undefined && !(typeof dailyLimit === "string" && dailyLimit.trim() === "")
          ? Number(dailyLimit)
          : NaN;
      const dailyLimitArg =
        dailyLimit !== null && dailyLimit !== undefined
          ? {
              dailyLimit: Number.isFinite(parsedDailyLimit)
                ? Math.max(0, Math.floor(parsedDailyLimit))
                : DEFAULT_DAILY_WEREAD_LIMIT,
            }
          : {};
      try {
        syncRes = await syncWeReadAccountsFn([], {
          outputDir: store.outputDir,
          delayMs: effDelayMs,
          maxArticles: effMaxPerAccount,
          downloadImages: effDownloadImages,
          saveJsonl: effSaveJsonl,
          extraTags: acc.tags || [],
          prefetchedItems: newItems,
          force: Boolean(force),
          ...dailyLimitArg,
          ...(quotaPath ? { quotaPath } : {}),
          signal,
          onProgress,
        });
      } catch (err) {
        syncRes = {
          saved: 0,
          updated: 0,
          skipped: 0,
          filteredOut: 0,
          errors: 1,
          stoppedEarly: true,
          stopErrorKind: classifyCdpOrNetworkError(err) || ERROR_KINDS.NETWORK_ERROR,
          stopReason: String(err?.message || err),
          items: [],
        };
      }

      // Reload store after syncWeReadAccounts flushed
      await store.load();

      acc.lastRunAdded = (syncRes.saved || 0) + (syncRes.updated || 0);
      acc.totalSynced = store.data.articles.filter(
        (a) => a.weread_book_id === acc.bookId || (acc.biz && a.biz === acc.biz)
      ).length;

      runSummary.saved += syncRes.saved || 0;
      runSummary.updated += syncRes.updated || 0;
      runSummary.skipped += syncRes.skipped || 0;
      runSummary.filteredOut += syncRes.filteredOut || 0;
      runSummary.errors += syncRes.errors || 0;
      runSummary.totalNewArticles += acc.lastRunAdded;

      for (const it of syncRes.items || []) {
        if (it.status === "saved" || it.status === "updated") {
          runSummary.newArticles.push({
            account: acc.name,
            bookId: acc.bookId,
            title: it.title,
            date: it.date,
            relativePath: it.relativePath,
          });
        }
      }

      if (syncRes.stoppedEarly) {
        const lastBlocked = [...(syncRes.items || [])].reverse().find((it) => it.status === "blocked");
        const blockedReason = String(lastBlocked?.reason || "");
        const inferredFromReason =
          blockedReason === "weread_err_-2041" || blockedReason === "weread_verify_required"
            ? ERROR_KINDS.VERIFY_REQUIRED
            : blockedReason === "weread_err_-2013" || blockedReason === "weread_soft_rate_limit"
            ? ERROR_KINDS.RATE_LIMIT
            : blockedReason === "weread_connection_closed"
            ? ERROR_KINDS.NETWORK_CLOSED
            : blockedReason === "quota_exceeded"
            ? ERROR_KINDS.QUOTA_EXCEEDED
            : null;
        const syncKind =
          syncRes.stopErrorKind ||
          (syncRes.verifyRequired ? ERROR_KINDS.VERIFY_REQUIRED : null) ||
          (syncRes.needsLogin ? ERROR_KINDS.AUTH_EXPIRED : null) ||
          (syncRes.rateLimited ? ERROR_KINDS.RATE_LIMIT : null) ||
          inferredFromReason ||
          classifyCdpOrNetworkError(syncRes.stopReason) ||
          ERROR_KINDS.NETWORK_ERROR;

        runSummary.stoppedEarly = true;
        runSummary.stopErrorKind = syncKind;
        runSummary.stopReason = syncRes.stopReason || "";

        if (syncKind === ERROR_KINDS.AUTH_EXPIRED) {
          runSummary.needsLogin = true;
          acc.lastStatus = "needs_login";
          acc.lastError = syncRes.stopReason || "";
        } else if (syncKind === ERROR_KINDS.VERIFY_REQUIRED) {
          acc.lastStatus = "rate_limited";
          acc.verifyRequired = true;
          acc.verifyPaused = true;
          acc.lastError = syncRes.stopReason || "";
          applyVerifyCircuitBreaker(syncRes.stopReason, acc);
        } else if (syncKind === ERROR_KINDS.RATE_LIMIT) {
          acc.lastStatus = "rate_limited";
          acc.verifyRequired = false;
          acc.verifyPaused = false;
          acc.lastError = syncRes.stopReason || "";
          if (syncRes.softRateLimit) {
            runSummary.softRateLimit = true;
          } else {
            applyRateLimitCooldown(syncRes.stopReason, 30);
          }
        } else if (syncKind === ERROR_KINDS.QUOTA_EXCEEDED) {
          acc.lastStatus = acc.lastRunAdded > 0 ? "updated" : "cooldown";
          acc.lastError = syncRes.stopReason || "";
        } else if (syncKind === ERROR_KINDS.ABORTED) {
          acc.lastStatus = acc.lastRunAdded > 0 ? "updated" : "error";
          acc.lastError = syncRes.stopReason || "";
        } else {
          acc.lastStatus = "error";
          acc.lastError = syncRes.stopReason || "";
          acc.consecutiveErrors = (acc.consecutiveErrors || 0) + 1;
          if (acc.consecutiveErrors >= 2) {
            const coolMin = Math.min(120, 5 * 2 ** (acc.consecutiveErrors - 2));
            acc.cooldownUntil = maxFutureCooldownIso(acc.cooldownUntil, formatLocalIsoAt(Date.now() + coolMin * 60 * 1000));
          }
          if (/连续\s*3|熔断/.test(syncRes.stopReason || "")) {
            applyRateLimitCooldown(syncRes.stopReason, 15);
          }
        }

        runSummary.accountResults.push({
          bookId: acc.bookId,
          name: acc.name,
          status: acc.lastStatus,
          ...(acc.verifyRequired ? { verifyRequired: true } : {}),
          added: acc.lastRunAdded,
          error: acc.lastError,
        });
        break;
      } else if (acc.lastRunAdded === 0 && (syncRes.errors || 0) > 0) {
        const errItem = (syncRes.items || []).find((it) => it.status === "error" || it.status === "blocked");
        acc.lastStatus = "error";
        acc.lastError = errItem?.message || errItem?.reason || syncRes.stopReason || "部分文章拉取失败";
        acc.consecutiveErrors = (acc.consecutiveErrors || 0) + 1;
        runSummary.accountResults.push({
          bookId: acc.bookId,
          name: acc.name,
          status: acc.lastStatus,
          added: 0,
          error: acc.lastError,
        });
      } else {
        consecutiveTransientFailures = 0;
        acc.consecutiveErrors = 0;
        acc.cooldownUntil = "";
        acc.verifyRequired = false;
        acc.verifyPaused = false;
        acc.lastStatus = acc.lastRunAdded > 0 ? "updated" : "up_to_date";
        acc.lastError = "";
        runSummary.accountResults.push({
          bookId: acc.bookId,
          name: acc.name,
          status: acc.lastStatus,
          added: acc.lastRunAdded,
        });
      }

      // Reconnect session if there are more accounts to check
      if (idx + 1 < activeTargets.length && !runSummary.stoppedEarly && !signal?.aborted) {
        let reConn = null;
        try {
          reConn = await activeSession.connect({ autoLaunch: true, bringToFront: false, signal });
        } catch {
          reConn = { connected: false };
        }
        if (!reConn?.connected && !signal?.aborted && typeof activeSession.reconnect === "function") {
          try {
            reConn = await activeSession.reconnect({ autoLaunch: true, bringToFront: false, signal });
          } catch {
            reConn = { connected: false };
          }
        }
        if (signal?.aborted) {
          runSummary.stoppedEarly = true;
          runSummary.stopErrorKind = ERROR_KINDS.ABORTED;
          runSummary.stopReason = "用户手动中止订阅检查";
          break;
        }
        if (!reConn?.connected) {
          runSummary.stoppedEarly = true;
          runSummary.stopErrorKind = ERROR_KINDS.CDP_DISCONNECTED;
          runSummary.stopReason = "同步后重连微信读书浏览器会话失败，已保存当前进度";
          break;
        }
      }
    }

    await finalizeRunState();

    // Optional realtime bot push when new subscribed articles arrive
    if (!skipRealtimePush && !signal?.aborted && runSummary.newArticles.length > 0 && typeof pushFn === "function") {
      try {
        const pushRes = await pushFn(runSummary.newArticles, {
          outputDir: store.outputDir,
          trigger,
          signal,
        });
        if (pushRes) {
          runSummary.pushResult = pushRes;
          if (onProgress) {
            onProgress({
              phase: pushRes.failed > 0 ? "weread_warn" : "sub_new",
              message: `📣 已触发新文实时推送（${runSummary.newArticles.length} 篇｜成功 ${pushRes.sent} 个通道｜失败 ${pushRes.failed} 个）`,
            });
          }
        }
      } catch (err) {
        if (onProgress) {
          onProgress({ phase: "weread_warn", message: `⚠️ 实时推送异常：${err?.message || err}` });
        }
      }
    }

    return runSummary;
  } finally {
    if (!savedInRun) {
      await finalizeRunState().catch(() => {});
    }
    if (ownSession) activeSession.close();
  }
}
