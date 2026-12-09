import test from "node:test";
import assert from "node:assert/strict";
import http from "node:http";
import crypto from "node:crypto";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import vm from "node:vm";

import { detectWeReadSoftError } from "../src/html-to-md.mjs";
import {
  CdpClient,
  ERROR_KINDS,
  WeReadSession,
  atomicWriteJson,
  buildCdpLaunchArgs,
  buildWeReadLaunchArgs,
  classifyCdpOrNetworkError,
  getDailyWeReadQuota,
  incrementDailyWeReadQuota,
  isRetryableNetworkOrCdpError,
  politeDelayAbortable,
  runWithCdpLock,
} from "../src/weread-cdp.mjs";
import {
  MpAdminSession,
  buildMpAdminLaunchArgs,
  searchMpAdminAccountsByName,
} from "../src/mp-admin-cdp.mjs";

const WS_MAGIC_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

function encodeWsFrame(opcode, payloadBuf) {
  const payload = Buffer.isBuffer(payloadBuf) ? payloadBuf : Buffer.from(String(payloadBuf), "utf8");
  const len = payload.length;
  let header;
  if (len < 126) {
    header = Buffer.alloc(2);
    header[0] = 0x80 | (opcode & 0x0f);
    header[1] = len;
  } else if (len < 65536) {
    header = Buffer.alloc(4);
    header[0] = 0x80 | (opcode & 0x0f);
    header[1] = 126;
    header.writeUInt16BE(len, 2);
  } else {
    header = Buffer.alloc(10);
    header[0] = 0x80 | (opcode & 0x0f);
    header[1] = 127;
    header.writeBigUInt64BE(BigInt(len), 2);
  }
  return Buffer.concat([header, payload]);
}

function wsSendJson(socket, obj) {
  if (!socket.destroyed && socket.writable) {
    socket.write(encodeWsFrame(0x1, Buffer.from(JSON.stringify(obj), "utf8")));
  }
}

async function createMockCdpServer() {
  const socketsByPath = new Map();
  const allSockets = new Set();
  const commands = [];
  let targets = [];
  let handler = async () => ({});

  const server = http.createServer((req, res) => {
    const urlPath = (req.url || "/").split("?")[0];
    const addr = server.address();
    const port = typeof addr === "object" && addr ? addr.port : 0;
    if (urlPath === "/json/version") {
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(
        JSON.stringify({
          Browser: "MockEdge/158.0",
          "Protocol-Version": "1.3",
          webSocketDebuggerUrl: `ws://127.0.0.1:${port}/devtools/browser/mock-browser`,
        })
      );
      return;
    }
    if (urlPath === "/json/list") {
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(
        JSON.stringify(
          targets.map((t) => ({
            ...t,
            webSocketDebuggerUrl: t.webSocketDebuggerUrl || `ws://127.0.0.1:${port}/devtools/page/${t.id}`,
          }))
        )
      );
      return;
    }
    res.writeHead(404);
    res.end("Not found");
  });

  server.on("upgrade", (req, socket) => {
    const key = req.headers["sec-websocket-key"];
    if (!key) {
      socket.destroy();
      return;
    }
    const accept = crypto.createHash("sha1").update(String(key) + WS_MAGIC_GUID).digest("base64");
    socket.write(
      "HTTP/1.1 101 Switching Protocols\r\n" +
        "Upgrade: websocket\r\n" +
        "Connection: Upgrade\r\n" +
        `Sec-WebSocket-Accept: ${accept}\r\n\r\n`
    );

    const wsPath = (req.url || "/").split("?")[0];
    if (!socketsByPath.has(wsPath)) socketsByPath.set(wsPath, new Set());
    socketsByPath.get(wsPath).add(socket);
    allSockets.add(socket);

    let buffer = Buffer.alloc(0);
    let fragments = [];

    const cleanup = () => {
      allSockets.delete(socket);
      const set = socketsByPath.get(wsPath);
      if (set) {
        set.delete(socket);
        if (set.size === 0) socketsByPath.delete(wsPath);
      }
    };
    socket.on("close", cleanup);
    socket.on("error", cleanup);

    socket.on("data", (chunk) => {
      buffer = Buffer.concat([buffer, chunk]);
      while (buffer.length >= 2) {
        const b0 = buffer[0];
        const b1 = buffer[1];
        const fin = (b0 & 0x80) !== 0;
        const opcode = b0 & 0x0f;
        const masked = (b1 & 0x80) !== 0;
        let payloadLen = b1 & 0x7f;
        let offset = 2;

        if (payloadLen === 126) {
          if (buffer.length < offset + 2) break;
          payloadLen = buffer.readUInt16BE(offset);
          offset += 2;
        } else if (payloadLen === 127) {
          if (buffer.length < offset + 8) break;
          payloadLen = Number(buffer.readBigUInt64BE(offset));
          offset += 8;
        }

        const maskLen = masked ? 4 : 0;
        if (buffer.length < offset + maskLen + payloadLen) break;

        let maskKey = null;
        if (masked) {
          maskKey = buffer.subarray(offset, offset + 4);
          offset += 4;
        }
        const rawPayload = Buffer.from(buffer.subarray(offset, offset + payloadLen));
        buffer = buffer.subarray(offset + payloadLen);

        if (masked && maskKey) {
          for (let i = 0; i < rawPayload.length; i++) {
            rawPayload[i] ^= maskKey[i % 4];
          }
        }

        if (opcode === 0x8) {
          if (!socket.destroyed && socket.writable) {
            socket.write(encodeWsFrame(0x8, Buffer.alloc(0)));
          }
          socket.end();
          return;
        }
        if (opcode === 0x9) {
          if (!socket.destroyed && socket.writable) {
            socket.write(encodeWsFrame(0xA, rawPayload));
          }
          continue;
        }

        if (opcode === 0x1 || opcode === 0x0) {
          fragments.push(rawPayload);
          if (!fin) continue;
          const text = Buffer.concat(fragments).toString("utf8");
          fragments = [];
          let msg;
          try {
            msg = JSON.parse(text);
          } catch {
            continue;
          }
          commands.push({ path: wsPath, id: msg.id, method: msg.method, params: msg.params });

          Promise.resolve(handler({ path: wsPath, id: msg.id, method: msg.method, params: msg.params, socket }))
            .then(async (outcome) => {
              if (!outcome || outcome.hang) return;
              if (outcome.delayMs > 0) {
                await new Promise((r) => setTimeout(r, outcome.delayMs));
              }
              if (socket.destroyed) return;
              if (outcome.error) {
                wsSendJson(socket, { id: msg.id, error: outcome.error });
              } else {
                const { delayMs: _d, hang: _h, ...rest } = outcome;
                wsSendJson(socket, { id: msg.id, result: rest });
              }
            })
            .catch((err) => {
              if (!socket.destroyed) {
                wsSendJson(socket, { id: msg.id, error: { code: -32000, message: String(err?.message || err) } });
              }
            });
        }
      }
    });
  });

  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const addr = server.address();
  const port = typeof addr === "object" && addr ? addr.port : 0;

  return {
    port,
    commands,
    setTargets(nextTargets) {
      targets = nextTargets.map((t) => ({ ...t }));
    },
    getTargets() {
      return targets;
    },
    setHandler(fn) {
      handler = fn;
    },
    emitEvent(wsPath, method, params = {}) {
      const set = socketsByPath.get(wsPath);
      if (!set) return;
      for (const s of set) {
        wsSendJson(s, { method, params });
      }
    },
    dropConnections(wsPath) {
      const list = wsPath ? [...(socketsByPath.get(wsPath) || [])] : [...allSockets];
      for (const s of list) {
        s.destroy();
      }
    },
    closeConnectionsGracefully(wsPath) {
      const list = wsPath ? [...(socketsByPath.get(wsPath) || [])] : [...allSockets];
      for (const s of list) {
        if (!s.destroyed && s.writable) {
          s.write(encodeWsFrame(0x8, Buffer.alloc(0)));
        }
        s.end();
      }
    },
    async close() {
      for (const s of allSockets) {
        s.destroy();
      }
      allSockets.clear();
      socketsByPath.clear();
      await new Promise((resolve) => server.close(resolve));
    },
  };
}

// ============================================================================
// F1: CDP Timeout, In-Page AbortController, Runtime.terminateExecution & Ping
// ============================================================================

test("F1: CdpClient.evaluate timeout triggers terminateExecution + liveness ping and preserves retryable code", async (t) => {
  const srv = await createMockCdpServer();
  t.after(() => srv.close());
  srv.setTargets([{ id: "page-1", type: "page", title: "WeRead", url: "https://weread.qq.com/" }]);

  srv.setHandler(({ method, params }) => {
    if (method === "Runtime.evaluate" && params?.expression === "1") {
      return { result: { value: 1 } };
    }
    if (method === "Runtime.evaluate") {
      return { hang: true };
    }
    if (method === "Runtime.terminateExecution") {
      return {};
    }
    return {};
  });

  const cdp = new CdpClient();
  t.after(() => cdp.close());
  await cdp.connect(`ws://127.0.0.1:${srv.port}/devtools/page/page-1`, 3000);

  await assert.rejects(
    () => cdp.evaluate("fetch('/slow')", { timeoutMs: 120 }),
    (err) => {
      assert.equal(err.code, ERROR_KINDS.CDP_TIMEOUT);
      assert.equal(isRetryableNetworkOrCdpError(err), true);
      return true;
    }
  );

  assert.equal(cdp.pending.size, 0);
  const methods = srv.commands.map((c) => c.method);
  assert.ok(methods.includes("Runtime.terminateExecution"));
  assert.equal(cdp.closed, false, "client stays open when ping succeeds after terminateExecution");
});

test("F1: CdpClient.evaluate closes dead client when ping fails after timeout", async (t) => {
  const srv = await createMockCdpServer();
  t.after(() => srv.close());
  srv.setTargets([{ id: "page-1", type: "page", title: "WeRead", url: "https://weread.qq.com/" }]);

  srv.setHandler(({ method }) => {
    if (method === "Runtime.evaluate") return { hang: true };
    if (method === "Runtime.terminateExecution") return {};
    return {};
  });

  const cdp = new CdpClient();
  t.after(() => cdp.close());
  await cdp.connect(`ws://127.0.0.1:${srv.port}/devtools/page/page-1`, 3000);

  await assert.rejects(
    () => cdp.evaluate("while(true){}", { timeoutMs: 80 }),
    (err) => err.code === ERROR_KINDS.CDP_TIMEOUT
  );

  assert.equal(cdp.closed, true);
  assert.match(cdp.disconnectReason, /无响应/);
});

test("F1: WeReadSession & MpAdminSession embed in-page AbortController with innerTimeout < cdpTimeout", async (t) => {
  const srv = await createMockCdpServer();
  t.after(() => srv.close());
  srv.setTargets([
    { id: "wr-1", type: "page", title: "WeRead", url: "https://weread.qq.com/" },
    { id: "mp-1", type: "page", title: "MP", url: "https://mp.weixin.qq.com/cgi-bin/home?token=123456" },
  ]);

  const evalExpressions = [];
  srv.setHandler(({ path: wsPath, method, params }) => {
    if (method === "Network.getCookies") {
      if (wsPath.includes("wr-1")) {
        return {
          cookies: [
            { name: "wr_vid", value: "10001" },
            { name: "wr_skey", value: "skey_ok", expires: Math.floor(Date.now() / 1000) + 3600 },
            { name: "wr_rt", value: "rt_ok", expires: Math.floor(Date.now() / 1000) + 86400 },
          ],
        };
      }
      return {
        cookies: [
          { name: "slave_sid", value: "sid_ok" },
          { name: "slave_user", value: "user_ok" },
        ],
      };
    }
    if (method === "Runtime.evaluate") {
      const expr = String(params?.expression || "");
      evalExpressions.push(expr);
      if (expr.includes("AbortController")) {
        return { result: { value: { ok: false, status: 0, aborted: true, error: "请求超时" } } };
      }
      if (expr.includes("weui-desktop-account__nickname")) {
        return {
          result: {
            value: {
              href: "https://mp.weixin.qq.com/cgi-bin/home?token=123456",
              token: "123456",
              nick: "MockAccount",
              scanTip: "",
            },
          },
        };
      }
      if (expr.includes("location.href")) {
        return {
          result: {
            value: wsPath.includes("wr-1")
              ? "https://weread.qq.com/"
              : "https://mp.weixin.qq.com/cgi-bin/home?token=123456",
          },
        };
      }
    }
    return {};
  });

  const wr = new WeReadSession({ port: srv.port });
  t.after(() => wr.close());
  await wr.connect({ autoLaunch: false });
  const artRes = await wr.fetchArticlesPage("MP_WXS_123456", 0);
  assert.equal(artRes.ok, false);
  assert.equal(artRes.isTimeout, true);
  assert.equal(artRes.errorKind, ERROR_KINDS.NETWORK_ERROR);

  const cntRes = await wr.fetchContentHtml("rev_1");
  assert.equal(cntRes.ok, false);
  assert.equal(cntRes.isTimeout, true);
  assert.equal(cntRes.errorKind, ERROR_KINDS.NETWORK_ERROR);

  const mp = new MpAdminSession({ port: srv.port });
  t.after(() => mp.close());
  await mp.connect({ autoLaunch: false });
  const mpLogin = await mp.checkLogin({ probeApi: true });
  assert.equal(mpLogin.loggedIn, false);
  assert.equal(mpLogin.probeFailed, true);
  assert.equal(mpLogin.transientError, true);

  mp.token = "123456";
  const mpSearch = await mp.searchAccountByName("Demo");
  assert.equal(mpSearch.ok, false);
  assert.equal(mpSearch.transientError, true);
  assert.equal(mpSearch.errorKind, ERROR_KINDS.NETWORK_ERROR);

  const fetchExprs = evalExpressions.filter((e) => e.includes("fetch("));
  assert.ok(fetchExprs.length >= 4);
  for (const e of fetchExprs) {
    assert.match(e, /new AbortController\(\)/);
    assert.match(e, /signal:\s*ac\.signal/);
  }
});

// ============================================================================
// F2: Target Selection (No Hijack), WS Disconnect, Crash/Detach & Recovery
// ============================================================================

test("F2: connect() never hijacks unrelated user tabs and opens a dedicated tab via Target.createTarget", async (t) => {
  const srv = await createMockCdpServer();
  t.after(() => srv.close());

  srv.setTargets([
    { id: "user-tab-1", type: "page", title: "Example", url: "https://example.com/research" },
  ]);

  srv.setHandler(({ method, params }) => {
    if (method === "Target.createTarget") {
      const targetId = params.url.includes("mp.weixin") ? "mp-new-1" : "wr-new-1";
      srv.setTargets([
        ...srv.getTargets(),
        { id: targetId, type: "page", title: "Target", url: params.url },
      ]);
      return { targetId };
    }
    if (method === "Runtime.evaluate") {
      if (String(params?.expression).includes("location.href")) {
        return { result: { value: "https://weread.qq.com/" } };
      }
      return { result: { value: 1 } };
    }
    return {};
  });

  const wr = new WeReadSession({ port: srv.port });
  t.after(() => wr.close());
  const conn = await wr.connect({ autoLaunch: false });
  assert.equal(conn.connected, true);
  assert.equal(wr.targetId, "wr-new-1");
  assert.notEqual(wr.targetId, "user-tab-1");
});

test("F2: WS disconnect, Inspector.detached, Target.targetCrashed, and unrelated temp-tab Target.targetDestroyed", async (t) => {
  const srv = await createMockCdpServer();
  t.after(() => srv.close());
  srv.setTargets([{ id: "wr-main", type: "page", title: "WeRead", url: "https://weread.qq.com/" }]);

  srv.setHandler(({ method, params }) => {
    if (method === "Runtime.evaluate") {
      if (String(params?.expression) === "1") return { result: { value: 1 } };
      if (String(params?.expression).includes("location.href")) return { result: { value: "https://weread.qq.com/" } };
      return { hang: true };
    }
    return {};
  });

  const wr = new WeReadSession({ port: srv.port });
  t.after(() => wr.close());
  await wr.connect({ autoLaunch: false });
  assert.equal(wr.isConnected(), true);

  // Emitting Target.targetDestroyed for an unrelated temp tab must NOT kill the main session
  srv.emitEvent("/devtools/page/wr-main", "Target.targetDestroyed", { targetId: "temp-tab-999" });
  await new Promise((r) => setTimeout(r, 40));
  assert.equal(wr.isConnected(), true, "unrelated temp-tab destruction must not disconnect main session");

  // Sudden WS drop rejects in-flight call with cdp_disconnected & ensureConnected recovers
  const inflight = wr.cdp.evaluate("fetch('/hang')", { timeoutMs: 5000 });
  setTimeout(() => srv.dropConnections("/devtools/page/wr-main"), 30);
  await assert.rejects(inflight, (err) => {
    assert.equal(err.code, ERROR_KINDS.CDP_DISCONNECTED);
    assert.equal(isRetryableNetworkOrCdpError(err), true);
    return true;
  });
  assert.equal(wr.isConnected(), false);

  const reconn = await wr.ensureConnected({ autoLaunch: false });
  assert.equal(reconn.connected, true);
  assert.equal(wr.isConnected(), true);

  // Inspector.detached invalidates session, reconnect() recovers
  const inflight2 = wr.cdp.evaluate("fetch('/hang2')", { timeoutMs: 5000 });
  setTimeout(() => srv.emitEvent("/devtools/page/wr-main", "Inspector.detached", { reason: "target_closed" }), 30);
  await assert.rejects(inflight2, (err) => err.code === ERROR_KINDS.CDP_DISCONNECTED);
  assert.equal(wr.isConnected(), false);

  const reconn2 = await wr.reconnect({ autoLaunch: false });
  assert.equal(reconn2.connected, true);
  assert.equal(wr.isConnected(), true);
});

test("F2: ERR_CONNECTION_CLOSED classification & isRetryableNetworkOrCdpError matrix", async (t) => {
  const srv = await createMockCdpServer();
  t.after(() => srv.close());
  srv.setTargets([{ id: "wr-1", type: "page", title: "WeRead", url: "https://weread.qq.com/" }]);

  srv.setHandler(({ method, params }) => {
    if (method === "Network.getCookies") {
      return {
        cookies: [
          { name: "wr_vid", value: "10001" },
          { name: "wr_skey", value: "skey_ok", expires: Math.floor(Date.now() / 1000) + 3600 },
          { name: "wr_rt", value: "rt_ok", expires: Math.floor(Date.now() / 1000) + 86400 },
        ],
      };
    }
    if (method === "Runtime.evaluate") {
      const expr = String(params?.expression || "");
      if (expr.includes("location.href")) return { result: { value: "https://weread.qq.com/" } };
      return { result: { value: { ok: false, status: 0, error: "TypeError: Failed to fetch" } } };
    }
    return {};
  });

  const wr = new WeReadSession({ port: srv.port });
  t.after(() => wr.close());
  await wr.connect({ autoLaunch: false });

  const artClosed = await wr.fetchArticlesPage("MP_WXS_123456", 0);
  assert.equal(artClosed.errorKind, ERROR_KINDS.NETWORK_CLOSED);
  assert.equal(isRetryableNetworkOrCdpError(artClosed), true);

  const cntClosed = await wr.fetchContentHtml("rev_1");
  assert.equal(cntClosed.errorKind, ERROR_KINDS.NETWORK_CLOSED);
  assert.equal(isRetryableNetworkOrCdpError(cntClosed), true);

  assert.equal(isRetryableNetworkOrCdpError({ errorKind: ERROR_KINDS.AUTH_EXPIRED }), false);
  assert.equal(isRetryableNetworkOrCdpError({ errorKind: ERROR_KINDS.VERIFY_REQUIRED, verifyRequired: true }), false);
  assert.equal(isRetryableNetworkOrCdpError({ errorKind: ERROR_KINDS.RATE_LIMIT, errCode: -2013 }), false);
  assert.equal(isRetryableNetworkOrCdpError({ errorKind: ERROR_KINDS.QUOTA_EXCEEDED }), false);
  assert.equal(isRetryableNetworkOrCdpError({ errorKind: ERROR_KINDS.ABORTED }), false);
  assert.equal(isRetryableNetworkOrCdpError({ deleted: true, errCode: -3 }), false);
  assert.equal(classifyCdpOrNetworkError("net::ERR_CONNECTION_CLOSED"), ERROR_KINDS.NETWORK_CLOSED);
});

// ============================================================================
// F3: wr_skey / wr_rt Renewal, ensureFreshSession & Honest checkLogin
// ============================================================================

test("F3: trySilentRenewSession single-flight mutex, stale-cookie rejection, valid renewal, wr_rt expiry & ensureFreshSession", async (t) => {
  const srv = await createMockCdpServer();
  t.after(() => srv.close());
  srv.setTargets([{ id: "wr-1", type: "page", title: "WeRead", url: "https://weread.qq.com/" }]);

  const nowSec = Math.floor(Date.now() / 1000);
  let scenario = "valid_renew";
  let reloadCount = 0;
  let currentSkey = "skey_old";
  let currentSkeyExp = nowSec + 120;
  let currentRt = "rt_valid";

  srv.setHandler(({ path: wsPath, method, params }) => {
    if (method === "Network.getCookies") {
      const cookies = [{ name: "wr_vid", value: "10001" }];
      if (currentSkey) cookies.push({ name: "wr_skey", value: currentSkey, expires: currentSkeyExp });
      if (currentRt) cookies.push({ name: "wr_rt", value: currentRt, expires: nowSec + 86400 });
      return { cookies };
    }
    if (method === "Page.reload") {
      reloadCount++;
      if (scenario === "valid_renew") {
        currentSkey = "skey_new_" + reloadCount;
        currentSkeyExp = nowSec + 7200;
      }
      setTimeout(() => srv.emitEvent(wsPath, "Page.loadEventFired", { timestamp: Date.now() }), 30);
      return {};
    }
    if (method === "Runtime.evaluate") {
      const expr = String(params?.expression || "");
      if (expr.includes("location.href")) return { result: { value: "https://weread.qq.com/" } };
      if (expr.includes("document.readyState")) return { result: { value: "complete" } };
      if (expr.includes("/web/user")) {
        if (scenario === "stale_cookie") {
          return { result: { value: { status: 200, data: { errCode: -2012, errMsg: "expired" } } } };
        }
        return { result: { value: { status: 200, data: { vid: 10001, name: "ReaderOne" } } } };
      }
    }
    return {};
  });

  const wr = new WeReadSession({ port: srv.port });
  t.after(() => wr.close());
  await wr.connect({ autoLaunch: false });

  // 1. Concurrent calls trigger only ONE Page.reload
  const [r1, r2, r3] = await Promise.all([
    wr.trySilentRenewSession({ verifyWithApi: true }),
    wr.trySilentRenewSession({ verifyWithApi: true }),
    wr.trySilentRenewSession({ verifyWithApi: true }),
  ]);
  assert.equal(reloadCount, 1, "concurrent trySilentRenewSession calls must share single-flight mutex");
  assert.equal(r1.renewed, true);
  assert.equal(r2.renewed, true);
  assert.equal(r3.renewed, true);
  assert.equal(r1.verified, true);

  // 2. ensureFreshSession skips reload when skeyExpires > minTtlSec
  const fresh = await wr.ensureFreshSession({ minTtlSec: 300 });
  assert.equal(fresh.fresh, true);
  assert.equal(fresh.renewed, false);
  assert.equal(reloadCount, 1);

  // 3. ensureFreshSession triggers reload when skeyExpires < minTtlSec
  currentSkeyExp = nowSec + 60;
  const renewedSoon = await wr.ensureFreshSession({ minTtlSec: 300 });
  assert.equal(renewedSoon.fresh, true);
  assert.equal(renewedSoon.renewed, true);
  assert.equal(reloadCount, 2);

  // 4. Stale cookie + -2012 API response -> must NOT falsely report renewed: true
  scenario = "stale_cookie";
  const staleRes = await wr.trySilentRenewSession({ verifyWithApi: true, force: true });
  assert.equal(staleRes.renewed, false);
  assert.equal(staleRes.expired, true);

  // 5. Missing wr_rt -> expired: true without reloading
  const beforeMissingRtReloads = reloadCount;
  currentRt = "";
  const noRtRes = await wr.trySilentRenewSession({ verifyWithApi: true, force: true });
  assert.equal(noRtRes.renewed, false);
  assert.equal(noRtRes.expired, true);
  assert.equal(noRtRes.reason, "wr_rt_missing");
  assert.equal(reloadCount, beforeMissingRtReloads);
});

test("F3: checkLogin({ probeApi: true }) reports honest probeFailed & transientError on timeout or disconnect", async (t) => {
  const srv = await createMockCdpServer();
  t.after(() => srv.close());
  srv.setTargets([{ id: "wr-1", type: "page", title: "WeRead", url: "https://weread.qq.com/" }]);

  const nowSec = Math.floor(Date.now() / 1000);
  let mode = "timeout";
  srv.setHandler(({ method, params }) => {
    if (method === "Network.getCookies") {
      return {
        cookies: [
          { name: "wr_vid", value: "10001" },
          { name: "wr_skey", value: "skey_ok", expires: nowSec + 3600 },
          { name: "wr_rt", value: "rt_ok", expires: nowSec + 86400 },
        ],
      };
    }
    if (method === "Runtime.evaluate") {
      const expr = String(params?.expression || "");
      if (expr.includes("location.href")) return { result: { value: "https://weread.qq.com/" } };
      if (expr.includes("/web/user")) {
        if (mode === "timeout") {
          return { result: { value: { status: 0, aborted: true, error: "请求超时 (8000ms)" } } };
        }
        return { hang: true };
      }
    }
    return {};
  });

  const wr = new WeReadSession({ port: srv.port });
  t.after(() => wr.close());
  await wr.connect({ autoLaunch: false });

  // Case A: CDP alive + valid cookies, but /web/user probe times out -> probeFailed: true, verified: false
  const resTimeout = await wr.checkLogin({ probeApi: true, autoRenew: false });
  assert.equal(resTimeout.loggedIn, true);
  assert.equal(resTimeout.verified, false);
  assert.equal(resTimeout.probeFailed, true);
  assert.ok(resTimeout.transientError);

  // Case B: CDP disconnects during /web/user probe -> loggedIn: false, probeFailed: true, cdp_disconnected
  mode = "disconnect";
  const checkPromise = wr.checkLogin({ probeApi: true, autoRenew: false });
  setTimeout(() => srv.dropConnections("/devtools/page/wr-1"), 40);
  const resDisc = await checkPromise;
  assert.equal(resDisc.loggedIn, false);
  assert.equal(resDisc.verified, false);
  assert.equal(resDisc.probeFailed, true);
  assert.equal(resDisc.errorKind, ERROR_KINDS.CDP_DISCONNECTED);
  assert.ok(resDisc.transientError);
});

// ============================================================================
// F4: MpAdminSession Honest Probe & 200003/200040 Silent Reload Retry
// ============================================================================

test("F4: MpAdminSession silent reload retry on 200003/200040 and honest probe failure", async (t) => {
  const srv = await createMockCdpServer();
  t.after(() => srv.close());
  srv.setTargets([
    { id: "mp-1", type: "page", title: "MP", url: "https://mp.weixin.qq.com/cgi-bin/home?token=111111" },
  ]);

  let currentToken = "111111";
  let hasCookies = true;
  let searchRetMode = "200003_then_ok";
  let reloadCount = 0;

  srv.setHandler(({ method, params }) => {
    if (method === "Network.getCookies") {
      return {
        cookies: hasCookies
          ? [
              { name: "slave_sid", value: "sid_1" },
              { name: "slave_user", value: "user_1" },
            ]
          : [],
      };
    }
    if (method === "Page.reload") {
      reloadCount++;
      currentToken = "222222";
      return {};
    }
    if (method === "Runtime.evaluate") {
      const expr = String(params?.expression || "");
      if (expr.includes("/cgi-bin/home") && expr.includes("fetch(")) {
        if (searchRetMode === "home_timeout") {
          return { result: { value: { ok: false, status: 0, aborted: true, error: "请求超时 (9000ms)" } } };
        }
        return { result: { value: { ok: true, status: 200, isLogin: false } } };
      }
      if (expr.includes("/cgi-bin/searchbiz") && expr.includes("fetch(")) {
        if (searchRetMode === "200003_then_ok") {
          if (expr.includes("token=111111")) {
            return { result: { value: { ok: true, status: 200, json: { base_resp: { ret: 200003, err_msg: "invalid session" } } } } };
          }
          return {
            result: {
              value: {
                ok: true,
                status: 200,
                json: {
                  base_resp: { ret: 0 },
                  total: 1,
                  list: [{ fakeid: "MTIzNDU2Nzg=", nickname: "DemoOrg", alias: "demoorg" }],
                },
              },
            },
          };
        }
        if (searchRetMode === "200040_persists") {
          return { result: { value: { ok: true, status: 200, json: { base_resp: { ret: 200040, err_msg: "invalid token" } } } } };
        }
      }
      if (expr.includes("weui-desktop-account__nickname")) {
        return {
          result: {
            value: {
              href: `https://mp.weixin.qq.com/cgi-bin/home?token=${currentToken}`,
              token: currentToken,
              nick: "TestOrg",
              scanTip: "",
            },
          },
        };
      }
      if (expr.includes("location.href")) {
        return { result: { value: `https://mp.weixin.qq.com/cgi-bin/home?token=${currentToken}` } };
      }
    }
    return {};
  });

  // 1. 200003 -> silent reload refreshes token -> succeeds with tokenRefreshed: true
  const mp = new MpAdminSession({ port: srv.port });
  t.after(() => mp.close());
  await mp.connect({ autoLaunch: false });
  const loginOk = await mp.checkLogin({ probeApi: true });
  assert.equal(loginOk.loggedIn, true);
  const resOk = await mp.searchAccountByName("DemoOrg");
  assert.equal(resOk.ok, true);
  assert.equal(resOk.tokenRefreshed, true);
  assert.equal(reloadCount, 1);
  assert.equal(resOk.accounts[0].bookId, "MP_WXS_12345678");

  // 2. Persistent 200040 after reload -> single reload only, then sessionExpired: true
  searchRetMode = "200040_persists";
  const resExpired = await mp.searchAccountByName("DemoOrg");
  assert.equal(resExpired.ok, false);
  assert.equal(resExpired.ret, 200040);
  assert.equal(resExpired.sessionExpired, true);
  assert.equal(resExpired.errorKind, ERROR_KINDS.AUTH_EXPIRED);
  assert.equal(reloadCount, 2, "must reload at most once per searchAccountByName call");

  // 3. /cgi-bin/home timeout -> searchMpAdminAccountsByName sets probeFailed: true & needsLogin: false
  searchRetMode = "home_timeout";
  const highLevel = await searchMpAdminAccountsByName("DemoOrg", { port: srv.port, autoLaunch: false });
  assert.equal(highLevel.ok, false);
  assert.equal(highLevel.probeFailed, true);
  assert.equal(highLevel.transientError, true);
  assert.equal(highLevel.needsLogin, false);
});

// ============================================================================
// F5: Browser Hygiene & detectWeReadSoftError Split
// ============================================================================

test("F5: Launch args hygiene & detectWeReadSoftError verify_required vs rate_limit split", async (t) => {
  for (const args of [
    buildCdpLaunchArgs({ port: 9555, profileDir: "/tmp/p1" }),
    buildWeReadLaunchArgs({ port: 9555, profileDir: "/tmp/p1" }),
    buildMpAdminLaunchArgs({ port: 9556, profileDir: "/tmp/p2" }),
  ]) {
    const expectedPort = args.includes("--remote-debugging-port=9556") ? 9556 : 9555;
    assert.ok(args.includes(`--remote-allow-origins=http://127.0.0.1:${expectedPort}`));
    assert.ok(args.includes("--disable-background-timer-throttling"));
    assert.ok(args.includes("--disable-backgrounding-occluded-windows"));
    assert.ok(args.includes("--disable-renderer-backgrounding"));
    assert.ok(args.includes("--disable-features=CalculateNativeWinOcclusion"));
    assert.equal(args.includes("--remote-allow-origins=*"), false);
    assert.equal(args.includes("--enable-automation"), false);
    assert.equal(args.includes("--headless"), false);
  }

  // Soft error split tests
  const verifyHtml1 = "<html><body><div>环境异常，完成验证后即可继续访问</div><a href='#'>去验证</a></body></html>";
  const rVerify1 = detectWeReadSoftError(verifyHtml1);
  assert.equal(rVerify1.isError, true);
  assert.equal(rVerify1.kind, "verify_required");
  assert.equal(rVerify1.code, -2041);

  const verifyScriptOnly = "<html><head><script>location.href='https://mp.weixin.qq.com/mp/secitptpage/verify?r=1'</script></head><body></body></html>";
  const rVerify2 = detectWeReadSoftError(verifyScriptOnly);
  assert.equal(rVerify2.isError, true);
  assert.equal(rVerify2.kind, "verify_required");

  const rateLimitHtml = "<html><body><p>操作频繁，请稍后再试。</p></body></html>";
  const rRate = detectWeReadSoftError(rateLimitHtml);
  assert.equal(rRate.isError, true);
  assert.equal(rRate.kind, "rate_limit");
  assert.equal(rRate.code, -2013);

  const deletedHtml = "<html><body><p>该内容已被发布者删除</p></body></html>";
  const rDel = detectWeReadSoftError(deletedHtml);
  assert.equal(rDel.isError, true);
  assert.equal(rDel.kind, "deleted");

  const normalArticle =
    `<html><body><div id="js_content">${"这是一篇讨论系统环境异常与操作频繁监控指标的长文分析内容。".repeat(12)}</div></body></html>`;
  const rOk = detectWeReadSoftError(normalArticle);
  assert.equal(rOk.isError, false);
  assert.equal(rOk.kind, null);

  // fetchArticlesPage soft-HTML & fetchContentHtml verify_required (no softRateLimit flag)
  const srv = await createMockCdpServer();
  t.after(() => srv.close());
  srv.setTargets([{ id: "wr-1", type: "page", title: "WeRead", url: "https://weread.qq.com/" }]);

  srv.setHandler(({ method, params }) => {
    if (method === "Network.getCookies") {
      return { cookies: [] };
    }
    if (method === "Runtime.evaluate") {
      const expr = String(params?.expression || "");
      if (expr.includes("location.href")) return { result: { value: "https://weread.qq.com/" } };
      if (expr.includes("/web/mp/articles")) {
        return { result: { value: { ok: true, status: 200, json: null, textHead: verifyHtml1 } } };
      }
      if (expr.includes("/web/mp/content")) {
        return { result: { value: { ok: true, status: 200, contentType: "text/html", text: verifyHtml1 } } };
      }
    }
    return {};
  });

  const wr = new WeReadSession({ port: srv.port });
  t.after(() => wr.close());
  await wr.connect({ autoLaunch: false });

  const artVerify = await wr.fetchArticlesPage("MP_WXS_123456", 0);
  assert.equal(artVerify.ok, false);
  assert.equal(artVerify.errCode, -2041);
  assert.equal(artVerify.verifyRequired, true);
  assert.equal(artVerify.errorKind, ERROR_KINDS.VERIFY_REQUIRED);

  const cntVerify = await wr.fetchContentHtml("rev_verify");
  assert.equal(cntVerify.ok, false);
  assert.equal(cntVerify.errCode, -2041);
  assert.equal(cntVerify.verifyRequired, true);
  assert.equal(cntVerify.softRateLimit, undefined);
  assert.equal(cntVerify.errorKind, ERROR_KINDS.VERIFY_REQUIRED);
});

// ============================================================================
// F6: runWithCdpLock, politeDelayAbortable, atomicWriteJson & Quota Atomicity
// ============================================================================

test("F6: runWithCdpLock serialization, re-entrancy, error isolation, politeDelayAbortable & atomic quota", async (t) => {
  // 1. Same-port serialization + re-entrancy + error isolation + cross-port concurrency
  const events = [];
  const p1 = runWithCdpLock(9771, async () => {
    events.push("A1-start");
    await runWithCdpLock(9771, async () => {
      events.push("A1-nested");
    });
    await new Promise((r) => setTimeout(r, 40));
    events.push("A1-end");
    return "a1";
  });
  const p2 = runWithCdpLock(9771, async () => {
    events.push("A2-throw");
    throw new Error("boom");
  }).catch((e) => e.message);
  const p3 = runWithCdpLock(9771, async () => {
    events.push("A3-ok");
    return "a3";
  });
  const pOther = runWithCdpLock(9772, async () => {
    events.push("B1-concurrent");
    return "b1";
  });

  const results = await Promise.all([p1, p2, p3, pOther]);
  assert.deepEqual(results, ["a1", "boom", "a3", "b1"]);
  assert.deepEqual(events.filter((e) => e.startsWith("A")), [
    "A1-start",
    "A1-nested",
    "A1-end",
    "A2-throw",
    "A3-ok",
  ]);
  assert.ok(events.indexOf("B1-concurrent") < events.indexOf("A1-end"), "different ports run concurrently");

  // 2. politeDelayAbortable early abort
  const ac = new AbortController();
  const t0 = Date.now();
  setTimeout(() => ac.abort(), 30);
  await politeDelayAbortable(5000, ac.signal);
  assert.ok(Date.now() - t0 < 500, "politeDelayAbortable must exit promptly on AbortSignal");

  // 3. atomicWriteJson + concurrent incrementDailyWeReadQuota in isolated tmpdir
  const tmpDir = await fs.mkdtemp(path.join(os.tmpdir(), "wxclean-m1-test-"));
  t.after(() => fs.rm(tmpDir, { recursive: true, force: true }));

  const jsonPath = path.join(tmpDir, "atomic.json");
  await Promise.all(Array.from({ length: 8 }, (_, i) => atomicWriteJson(jsonPath, { seq: i })));
  const finalObj = JSON.parse(await fs.readFile(jsonPath, "utf8"));
  assert.equal(typeof finalObj.seq, "number");

  const quotaPath = path.join(tmpDir, "quota.json");
  await Promise.all(
    Array.from({ length: 10 }, () => incrementDailyWeReadQuota(1, "", { quotaPath }))
  );
  const quota = await getDailyWeReadQuota("", { quotaPath });
  assert.equal(quota.contentFetches, 10);

  const files = await fs.readdir(tmpDir);
  assert.equal(
    files.some((f) => f.includes(".tmp.")),
    false,
    "no leftover .tmp files after atomic writes"
  );
});

// ============================================================================
// Iteration 2 Regression Tests (M1 Hardening)
// ============================================================================

test("Reg-1: trySilentRenewSession waits for slow 700ms Page.reload (ignoring frameStartedLoading & subframe nav), supports commit-without-loadEvent & reload disconnect", async (t) => {
  const srv = await createMockCdpServer();
  t.after(() => srv.close());
  srv.setTargets([{ id: "wr-slow", type: "page", title: "WeRead", url: "https://weread.qq.com/" }]);

  const nowSec = Math.floor(Date.now() / 1000);
  let currentSkey = "old_skey";
  let currentSkeyExp = nowSec + 30;
  let readyState = "complete";
  let reloadMode = "slow_700ms";

  srv.setHandler(({ path: wsPath, method, params }) => {
    if (method === "Network.getCookies") {
      return {
        cookies: [
          { name: "wr_vid", value: "10001" },
          { name: "wr_skey", value: currentSkey, expires: currentSkeyExp },
          { name: "wr_rt", value: "valid_rt", expires: nowSec + 86400 },
        ],
      };
    }
    if (method === "Page.reload") {
      if (reloadMode === "drop_ws") {
        setTimeout(() => srv.dropConnections(wsPath), 20);
        return { hang: true };
      }
      if (reloadMode === "slow_commit_no_load_event") {
        setTimeout(() => {
          srv.emitEvent(wsPath, "Page.frameStartedLoading", { frameId: "wr-slow" });
        }, 10);
        setTimeout(() => {
          readyState = "loading";
          srv.emitEvent(wsPath, "Page.frameNavigated", {
            frame: { id: "wr-slow", url: "https://weread.qq.com/" },
          });
        }, 500);
        setTimeout(() => {
          currentSkey = "new_skey_commit_only";
          currentSkeyExp = nowSec + 7200;
          readyState = "complete";
        }, 750);
        return {};
      }
      setTimeout(() => {
        srv.emitEvent(wsPath, "Page.frameStartedLoading", { frameId: "wr-slow" });
      }, 10);
      setTimeout(() => {
        srv.emitEvent(wsPath, "Page.frameNavigated", {
          frame: { id: "sub-1", parentId: "wr-slow", url: "https://weread.qq.com/sub" },
        });
      }, 50);
      setTimeout(() => {
        currentSkey = "new_skey_700ms";
        currentSkeyExp = nowSec + 7200;
        srv.emitEvent(wsPath, "Page.frameNavigated", {
          frame: { id: "wr-slow", url: "https://weread.qq.com/" },
        });
        srv.emitEvent(wsPath, "Page.loadEventFired", { timestamp: Date.now() });
      }, 700);
      return {};
    }
    if (method === "Runtime.evaluate") {
      const expr = String(params?.expression || "");
      if (expr.includes("location.href")) return { result: { value: "https://weread.qq.com/" } };
      if (expr.includes("document.readyState")) return { result: { value: readyState } };
      if (expr.includes("/web/user")) {
        if (currentSkey === "new_skey_700ms" || currentSkey === "new_skey_commit_only") {
          return { result: { value: { status: 200, data: { vid: 10001, name: "Reader" } } } };
        }
        return { result: { value: { status: 200, data: { errCode: -2012 } } } };
      }
    }
    return {};
  });

  const wr = new WeReadSession({ port: srv.port });
  t.after(() => wr.close());
  await wr.connect({ autoLaunch: false });

  // 1. Slow 700ms reload with frameStartedLoading at 10ms & subframe nav at 50ms must NOT prematurely break
  const res = await wr.trySilentRenewSession({ verifyWithApi: false });
  assert.equal(res.renewed, true);
  assert.equal(res.expired, false);
  assert.equal(res.skey, "new_skey_700ms");

  // 2. Slow commit without Page.loadEventFired (frameStartedLoading at 10ms, commit at 500ms, complete at 750ms)
  reloadMode = "slow_commit_no_load_event";
  currentSkeyExp = nowSec + 30;
  const res2 = await wr.trySilentRenewSession({ verifyWithApi: false, force: true });
  assert.equal(res2.renewed, true);
  assert.equal(res2.expired, false);
  assert.equal(res2.skey, "new_skey_commit_only");

  // 3. Page.reload disconnect must abort cleanly with cdp_disconnected & probeFailed: true
  reloadMode = "drop_ws";
  const discRes = await wr.trySilentRenewSession({ verifyWithApi: false, force: true });
  assert.equal(discRes.renewed, false);
  assert.equal(discRes.expired, false);
  assert.equal(discRes.probeFailed, true);
  assert.equal(discRes.reason, "cdp_disconnected");
  assert.equal(discRes.errorKind, ERROR_KINDS.CDP_DISCONNECTED);
});

test("Reg-2: WeReadSession.checkLogin handles post-renew probe timeout, mid-renew disconnect & Network.getCookies timeout", async (t) => {
  const srv = await createMockCdpServer();
  t.after(() => srv.close());
  srv.setTargets([{ id: "wr-chk", type: "page", title: "WeRead", url: "https://weread.qq.com/" }]);

  const nowSec = Math.floor(Date.now() / 1000);
  let mode = "cookies_timeout";

  srv.setHandler(({ path: wsPath, method, params }) => {
    if (method === "Network.getCookies") {
      if (mode === "cookies_timeout") {
        return { error: { code: -32000, message: "Network.getCookies timed out" } };
      }
      return {
        cookies: [
          { name: "wr_vid", value: "10001" },
          { name: "wr_rt", value: "valid_rt", expires: nowSec + 86400 },
        ],
      };
    }
    if (method === "Page.reload") {
      if (mode === "renew_disconnect") {
        setTimeout(() => srv.dropConnections(wsPath), 20);
        return { hang: true };
      }
      setTimeout(() => srv.emitEvent(wsPath, "Page.loadEventFired", { timestamp: Date.now() }), 30);
      return {};
    }
    if (method === "Runtime.evaluate") {
      const expr = String(params?.expression || "");
      if (expr.includes("location.href")) return { result: { value: "https://weread.qq.com/" } };
      if (expr.includes("document.readyState")) return { result: { value: "complete" } };
      if (expr.includes("/web/user")) {
        return { result: { value: { status: 0, aborted: true, error: "请求超时 (8000ms)" } } };
      }
    }
    return {};
  });

  const wr = new WeReadSession({ port: srv.port });
  t.after(() => wr.close());
  await wr.connect({ autoLaunch: false });

  // Case A: Network.getCookies error while CDP is alive
  const cookieErr = await wr.checkLogin({ probeApi: true, autoRenew: false });
  assert.equal(cookieErr.browserRunning, true);
  assert.equal(cookieErr.loggedIn, false);
  assert.equal(cookieErr.probeFailed, true);
  assert.equal(cookieErr.expired, false);
  assert.ok(cookieErr.transientError);

  // Case B: Missing wr_skey + valid wr_rt + post-renew /web/user timeout -> probeFailed: true, expired: false
  mode = "renew_probe_timeout";
  const renewTimeout = await wr.checkLogin({ probeApi: true, autoRenew: true });
  assert.equal(renewTimeout.browserRunning, true);
  assert.equal(renewTimeout.loggedIn, false);
  assert.equal(renewTimeout.verified, false);
  assert.equal(renewTimeout.probeFailed, true);
  assert.equal(renewTimeout.expired, false);
  assert.equal(renewTimeout.errorKind, ERROR_KINDS.NETWORK_ERROR);
  assert.ok(renewTimeout.transientError);

  // Case C: Missing wr_skey + valid wr_rt + CDP disconnect during renewal -> cdp_disconnected
  mode = "renew_disconnect";
  const renewDisc = await wr.checkLogin({ probeApi: true, autoRenew: true });
  assert.equal(renewDisc.browserRunning, false);
  assert.equal(renewDisc.loggedIn, false);
  assert.equal(renewDisc.probeFailed, true);
  assert.equal(renewDisc.expired, false);
  assert.equal(renewDisc.errorKind, ERROR_KINDS.CDP_DISCONNECTED);
});

test("Reg-3: MpAdminSession slow 500ms 200003 reload (with frameStartedLoading & subframe nav), commit-without-loadEvent, reload error, mid-reload WS drop & checkLogin post-nav disconnect", async (t) => {
  const srv = await createMockCdpServer();
  t.after(() => srv.close());
  srv.setTargets([
    { id: "mp-reg", type: "page", title: "MP", url: "https://mp.weixin.qq.com/cgi-bin/home?token=111111" },
  ]);

  let currentToken = "111111";
  let readyState = "complete";
  let mode = "slow_500ms";
  const searchTokensSeen = [];

  srv.setHandler(({ path: wsPath, method, params }) => {
    if (method === "Network.getCookies") {
      return {
        cookies: [
          { name: "slave_sid", value: "sid_1" },
          { name: "slave_user", value: "user_1" },
        ],
      };
    }
    if (method === "Page.reload") {
      if (mode === "reload_error") {
        return { error: { code: -32000, message: "Page.reload protocol error" } };
      }
      if (mode === "mid_reload_drop") {
        setTimeout(() => srv.dropConnections(wsPath), 60);
        return {};
      }
      if (mode === "slow_commit_no_load_event") {
        setTimeout(() => {
          srv.emitEvent(wsPath, "Page.frameStartedLoading", { frameId: "mp-main" });
        }, 10);
        setTimeout(() => {
          readyState = "loading";
          srv.emitEvent(wsPath, "Page.frameNavigated", {
            frame: { id: "mp-main", url: "https://mp.weixin.qq.com/cgi-bin/home?token=333333" },
          });
        }, 500);
        setTimeout(() => {
          currentToken = "333333";
          readyState = "complete";
        }, 750);
        return {};
      }
      setTimeout(() => {
        srv.emitEvent(wsPath, "Page.frameStartedLoading", { frameId: "mp-main" });
      }, 10);
      setTimeout(() => {
        srv.emitEvent(wsPath, "Page.frameNavigated", {
          frame: { id: "mp-sub", parentId: "mp-main", url: "https://mp.weixin.qq.com/sub" },
        });
      }, 50);
      setTimeout(() => {
        currentToken = "222222";
        srv.emitEvent(wsPath, "Page.frameNavigated", {
          frame: { id: "mp-main", url: "https://mp.weixin.qq.com/cgi-bin/home?token=222222" },
        });
        srv.emitEvent(wsPath, "Page.loadEventFired", { timestamp: Date.now() });
      }, 500);
      return {};
    }
    if (method === "Page.navigate") {
      if (mode === "check_login_nav_drop") {
        setTimeout(() => srv.dropConnections(wsPath), 40);
        return {};
      }
      return {};
    }
    if (method === "Runtime.evaluate") {
      const expr = String(params?.expression || "");
      if (expr.includes("/cgi-bin/searchbiz") && expr.includes("fetch(")) {
        const m = expr.match(/token=([^&"']+)/);
        if (m) searchTokensSeen.push(m[1]);
        if (expr.includes("token=111111")) {
          const retCode = mode === "slow_commit_no_load_event" ? 200040 : 200003;
          return { result: { value: { ok: true, status: 200, json: { base_resp: { ret: retCode, err_msg: "invalid" } } } } };
        }
        return {
          result: {
            value: {
              ok: true,
              status: 200,
              json: { base_resp: { ret: 0 }, total: 1, list: [{ fakeid: "MTIzNDU2Nzg=", nickname: "OrgA" }] },
            },
          },
        };
      }
      if (expr.includes("weui-desktop-account__nickname")) {
        const tok = mode === "check_login_nav_drop" ? "" : currentToken;
        return {
          result: {
            value: {
              href: tok ? `https://mp.weixin.qq.com/cgi-bin/home?token=${tok}` : "https://mp.weixin.qq.com/",
              token: tok,
              nick: "Org",
              scanTip: "",
              ready: readyState,
            },
          },
        };
      }
      if (expr.includes("location.href")) {
        return { result: { value: `https://mp.weixin.qq.com/cgi-bin/home?token=${currentToken}` } };
      }
    }
    return {};
  });

  const mp = new MpAdminSession({ port: srv.port });
  t.after(() => mp.close());
  await mp.connect({ autoLaunch: false });
  mp.token = "111111";

  // 1. Slow 500ms reload with frameStartedLoading at 10ms & subframe nav at 50ms: must NOT retry with stale "111111"
  const slowOk = await mp.searchAccountByName("OrgA");
  assert.equal(slowOk.ok, true);
  assert.equal(slowOk.tokenRefreshed, true);
  assert.deepEqual(searchTokensSeen, ["111111", "222222"]);

  // 1b. Slow commit without Page.loadEventFired (200040 -> frameStartedLoading at 10ms -> commit at 500ms -> complete at 750ms)
  currentToken = "111111";
  mp.token = "111111";
  readyState = "complete";
  searchTokensSeen.length = 0;
  mode = "slow_commit_no_load_event";
  const commitOk = await mp.searchAccountByName("OrgA");
  assert.equal(commitOk.ok, true);
  assert.equal(commitOk.tokenRefreshed, true);
  assert.deepEqual(searchTokensSeen, ["111111", "333333"]);

  // 2. Reload error: must return transientError: true, sessionExpired: false and preserve token
  currentToken = "111111";
  mp.token = "111111";
  readyState = "complete";
  mode = "reload_error";
  const errRes = await mp.searchAccountByName("OrgA");
  assert.equal(errRes.ok, false);
  assert.equal(errRes.transientError, true);
  assert.equal(errRes.sessionExpired, false);
  assert.equal(mp.token, "111111");

  // 3. Mid-reload WS drop: must return cdp_disconnected & transientError: true (NOT auth_expired)
  mode = "mid_reload_drop";
  const dropRes = await mp.searchAccountByName("OrgA");
  assert.equal(dropRes.ok, false);
  assert.equal(dropRes.transientError, true);
  assert.equal(dropRes.sessionExpired, false);
  assert.equal(dropRes.errorKind, ERROR_KINDS.CDP_DISCONNECTED);
  assert.equal(mp.token, "111111");

  // 4. MpAdminSession.checkLogin post-nav disconnect
  await mp.reconnect({ autoLaunch: false });
  mode = "check_login_nav_drop";
  const chkDisc = await mp.checkLogin({ probeApi: true });
  assert.equal(chkDisc.browserRunning, false);
  assert.equal(chkDisc.loggedIn, false);
  assert.equal(chkDisc.probeFailed, true);
  assert.equal(chkDisc.transientError, true);
  assert.equal(chkDisc.errorKind, ERROR_KINDS.CDP_DISCONNECTED);
});

test("Reg-4: 50-way concurrent atomicWriteJson completes without EPERM or leftover .tmp files", async (t) => {
  const tmpDir = await fs.mkdtemp(path.join(os.tmpdir(), "wxclean-m1-50way-"));
  t.after(() => fs.rm(tmpDir, { recursive: true, force: true }));
  const target = path.join(tmpDir, "concurrent.json");

  await Promise.all(Array.from({ length: 50 }, (_, i) => atomicWriteJson(target, { seq: i })));
  const parsed = JSON.parse(await fs.readFile(target, "utf8"));
  assert.equal(typeof parsed.seq, "number");
  const files = await fs.readdir(tmpDir);
  assert.equal(files.some((f) => f.includes(".tmp.")), false);
});

test("Reg-5: HTTP 401 probeFailed in fetchArticlesPage & fetchContentHtml, >1200-char verify HTML, and missing-skey pre-check", async (t) => {
  const srv = await createMockCdpServer();
  t.after(() => srv.close());
  srv.setTargets([{ id: "wr-401", type: "page", title: "WeRead", url: "https://weread.qq.com/" }]);

  const nowSec = Math.floor(Date.now() / 1000);
  let scenario = "401_probe_fail";
  let hasSkey = true;
  let reloadCount = 0;

  const longVerifyHtml = `<style>${".x{color:#000}".repeat(200)}</style><script>location.href="https://mp.weixin.qq.com/mp/secitptpage/verify?r=1"</script>`;
  assert.ok(longVerifyHtml.length > 2000);

  srv.setHandler(({ path: wsPath, method, params }) => {
    if (method === "Network.getCookies") {
      const cookies = [
        { name: "wr_vid", value: "10001" },
        { name: "wr_rt", value: "valid_rt", expires: nowSec + 86400 },
      ];
      if (hasSkey) cookies.push({ name: "wr_skey", value: "skey_ok", expires: nowSec + 3600 });
      return { cookies };
    }
    if (method === "Page.reload") {
      reloadCount++;
      hasSkey = true;
      setTimeout(() => srv.emitEvent(wsPath, "Page.loadEventFired", { timestamp: Date.now() }), 20);
      return {};
    }
    if (method === "Runtime.evaluate") {
      const expr = String(params?.expression || "");
      if (expr.includes("location.href")) return { result: { value: "https://weread.qq.com/" } };
      if (expr.includes("document.readyState")) return { result: { value: "complete" } };
      if (expr.includes("/web/user")) {
        if (scenario === "401_probe_fail") {
          return { result: { value: { status: 0, aborted: true, error: "请求超时 (8000ms)" } } };
        }
        return { result: { value: { status: 200, data: { vid: 10001, name: "OkUser" } } } };
      }
      if (expr.includes("/web/mp/articles")) {
        if (scenario === "long_verify") {
          const verifyMatch = longVerifyHtml.match(
            /.{0,200}(?:secitptpage\/verify|环境异常|完成验证后即可继续访问|去验证).{0,200}/is
          );
          return {
            result: {
              value: {
                ok: true,
                status: 200,
                json: null,
                textHead: longVerifyHtml.slice(0, 8192),
                verifySnippet: verifyMatch ? verifyMatch[0] : "",
              },
            },
          };
        }
        if (scenario === "missing_skey") {
          return { result: { value: { ok: true, status: 200, json: { reviews: [] } } } };
        }
        return { result: { value: { ok: false, status: 401, json: {} } } };
      }
      if (expr.includes("/web/mp/content")) {
        return { result: { value: { ok: false, status: 401, contentType: "text/plain", text: "Unauthorized" } } };
      }
    }
    return {};
  });

  const wr = new WeReadSession({ port: srv.port });
  t.after(() => wr.close());
  await wr.connect({ autoLaunch: false });

  // 1. HTTP 401 + renewal probe timeout -> probeFailed: true (NOT auth_expired)
  const art401 = await wr.fetchArticlesPage("MP_WXS_123456", 0);
  assert.equal(art401.ok, false);
  assert.equal(art401.probeFailed, true);
  assert.equal(art401.errorKind, ERROR_KINDS.NETWORK_ERROR);

  const cnt401 = await wr.fetchContentHtml("rev_401");
  assert.equal(cnt401.ok, false);
  assert.equal(cnt401.probeFailed, true);
  assert.equal(cnt401.errorKind, ERROR_KINDS.NETWORK_ERROR);

  // 2. >1200-char <style> header before secitptpage/verify -> verify_required
  scenario = "long_verify";
  const artVerify = await wr.fetchArticlesPage("MP_WXS_123456", 0);
  assert.equal(artVerify.ok, false);
  assert.equal(artVerify.errCode, -2041);
  assert.equal(artVerify.verifyRequired, true);
  assert.equal(artVerify.errorKind, ERROR_KINDS.VERIFY_REQUIRED);

  // 3. Proactive ensureFreshSession triggers when wr_skey is missing (skeyExpires === 0)
  scenario = "missing_skey";
  hasSkey = false;
  const reloadsBefore = reloadCount;
  const artFresh = await wr.fetchArticlesPage("MP_WXS_123456", 0);
  assert.equal(artFresh.ok, true);
  assert.equal(reloadCount, reloadsBefore + 1);
});

test("Reg-6: classifyCdpOrNetworkError precedence, exact-origin tab matching, Target.targetCrashed filter & renew cache invalidation", async (t) => {
  // 1. Precedence: -2041 with "network timeout" must classify as VERIFY_REQUIRED (non-retryable)
  assert.equal(classifyCdpOrNetworkError("-2041: network timeout"), ERROR_KINDS.VERIFY_REQUIRED);
  assert.equal(classifyCdpOrNetworkError("微信读书接口返回错误 (-2041: network timeout)"), ERROR_KINDS.VERIFY_REQUIRED);
  assert.equal(isRetryableNetworkOrCdpError({ message: "-2041: network timeout" }), false);
  assert.equal(classifyCdpOrNetworkError("-2012 timeout"), ERROR_KINDS.AUTH_EXPIRED);
  assert.equal(classifyCdpOrNetworkError("-2013 network timeout"), ERROR_KINDS.RATE_LIMIT);

  // 2. Lookalike domains must NOT be matched by connect()
  const srv = await createMockCdpServer();
  t.after(() => srv.close());
  srv.setTargets([
    { id: "evil-wr", type: "page", title: "Evil", url: "https://weread.qq.com.evil.example/" },
    { id: "evil-mp", type: "page", title: "EvilMP", url: "https://mp.weixin.qq.com.evil.example/" },
  ]);

  const nowSec = Math.floor(Date.now() / 1000);
  let apiMode = "expired_2012";
  let curSkey = "skey_old";
  srv.setHandler(({ path: wsPath, method, params }) => {
    if (method === "Target.createTarget") {
      const targetId = params.url.includes("mp.weixin") ? "real-mp" : "real-wr";
      srv.setTargets([...srv.getTargets(), { id: targetId, type: "page", title: "Real", url: params.url }]);
      return { targetId };
    }
    if (method === "Network.getCookies") {
      return {
        cookies: [
          { name: "wr_vid", value: "10001" },
          { name: "wr_skey", value: curSkey, expires: nowSec + 3600 },
          { name: "wr_rt", value: "valid_rt", expires: nowSec + 86400 },
        ],
      };
    }
    if (method === "Page.reload") {
      curSkey = "skey_new";
      setTimeout(() => srv.emitEvent(wsPath, "Page.loadEventFired", { timestamp: Date.now() }), 30);
      return {};
    }
    if (method === "Runtime.evaluate") {
      const expr = String(params?.expression || "");
      if (expr === "1") return { result: { value: 1 } };
      if (expr.includes("location.href")) {
        return {
          result: {
            value: wsPath.includes("real-mp") ? "https://mp.weixin.qq.com/" : "https://weread.qq.com/",
          },
        };
      }
      if (expr.includes("document.readyState")) return { result: { value: "complete" } };
      if (expr.includes("/web/user")) {
        return {
          result: {
            value:
              apiMode === "expired_2012"
                ? { status: 200, data: { errCode: -2012 } }
                : { status: 200, data: { vid: 10001 } },
          },
        };
      }
    }
    return {};
  });

  const wr = new WeReadSession({ port: srv.port });
  t.after(() => wr.close());
  await wr.connect({ autoLaunch: false });
  assert.equal(wr.targetId, "real-wr");
  assert.notEqual(wr.targetId, "evil-wr");

  const mp = new MpAdminSession({ port: srv.port });
  t.after(() => mp.close());
  await mp.connect({ autoLaunch: false });
  assert.equal(mp.targetId, "real-mp");
  assert.notEqual(mp.targetId, "evil-mp");

  // 3. Target.targetCrashed for unrelated tab must NOT disconnect main session
  srv.emitEvent("/devtools/page/real-wr", "Target.targetCrashed", { targetId: "unrelated-tab", status: "crashed" });
  await new Promise((r) => setTimeout(r, 40));
  assert.equal(wr.isConnected(), true);

  // 4. Concurrent verifyWithApi: true discovering -2012 invalidates _lastRenewResult cache
  const [rA, rB] = await Promise.all([
    wr.trySilentRenewSession({ verifyWithApi: false }),
    wr.trySilentRenewSession({ verifyWithApi: true }),
  ]);
  assert.equal(rA.renewed, true);
  assert.equal(rA.verified, false);
  assert.equal(rB.expired, true);
  // Subsequent call within 4s must NOT get stale cached { renewed: true }
  const rC = await wr.trySilentRenewSession({ verifyWithApi: false });
  assert.equal(rC.renewed, false);
  assert.equal(rC.expired, true);

  // 5. Target.targetCrashed for own targetId DOES disconnect main session
  srv.emitEvent("/devtools/page/real-wr", "Target.targetCrashed", { targetId: "real-wr", status: "crashed" });
  await new Promise((r) => setTimeout(r, 40));
  assert.equal(wr.isConnected(), false);
});

test("Reg-7: MpAdmin checkLogin Page.navigate timeout/rejection, fetchArticlesPage >8192-char <style> rate_limit & verify_required precedence, and openQrDialogAndCapture path check", async (t) => {
  // 1. MpAdminSession.checkLogin({ probeApi: true }) Page.navigate timeout/rejection -> probeFailed: true, needsLogin: false
  {
    const srv = await createMockCdpServer();
    t.after(() => srv.close());
    srv.setTargets([{ id: "mp-nav", type: "page", title: "MP", url: "https://mp.weixin.qq.com/" }]);

    srv.setHandler(({ method, params }) => {
      if (method === "Network.getCookies") {
        return {
          cookies: [
            { name: "slave_sid", value: "sid_1" },
            { name: "slave_user", value: "user_1" },
          ],
        };
      }
      if (method === "Page.navigate") {
        return { error: { code: -32000, message: "CDP 指令超时: Page.navigate" } };
      }
      if (method === "Runtime.evaluate") {
        const expr = String(params?.expression || "");
        if (expr.includes("weui-desktop-account__nickname")) {
          return {
            result: {
              value: {
                href: "https://mp.weixin.qq.com/",
                token: "",
                nick: "",
                scanTip: "",
                ready: "complete",
              },
            },
          };
        }
        if (expr.includes("location.href")) return { result: { value: "https://mp.weixin.qq.com/" } };
      }
      return {};
    });

    const mp = new MpAdminSession({ port: srv.port });
    t.after(() => mp.close());
    await mp.connect({ autoLaunch: false });

    const chk = await mp.checkLogin({ probeApi: true });
    assert.equal(chk.browserRunning, true);
    assert.equal(chk.loggedIn, false);
    assert.equal(chk.expired, false);
    assert.equal(chk.probeFailed, true);
    assert.equal(chk.transientError, true);
    assert.equal(chk.errorKind, ERROR_KINDS.CDP_TIMEOUT);

    const highLevel = await searchMpAdminAccountsByName("DemoOrg", { port: srv.port, autoLaunch: false });
    assert.equal(highLevel.ok, false);
    assert.equal(highLevel.probeFailed, true);
    assert.equal(highLevel.transientError, true);
    assert.equal(highLevel.needsLogin, false);
    assert.equal(highLevel.errorKind, ERROR_KINDS.CDP_TIMEOUT);
  }

  // 2. fetchArticlesPage >8192-char <style> + rate_limit vs early "请稍后再试" + later "环境异常" (executed via real in-page expr in vm)
  // 3. openQrDialogAndCapture slow "/" navigation path check
  {
    const srv = await createMockCdpServer();
    t.after(() => srv.close());
    srv.setTargets([{ id: "wr-soft", type: "page", title: "WeRead", url: "https://weread.qq.com/" }]);

    const nowSec = Math.floor(Date.now() / 1000);
    const longCss = `<style>${".wx_cls{color:#111;padding:4px;}".repeat(400)}</style>`;
    assert.ok(longCss.length > 9000);

    const longRateHtml = `${longCss}<div>${"提示信息".repeat(40)}</div><div>操作频繁，请稍后再试。</div>`;
    const rateThenVerifyHtml = `${longCss}<div>请稍后再试。</div><div>${"分隔内容".repeat(80)}</div><div>环境异常，完成验证后即可继续访问</div>`;

    let htmlScenario = "long_rate";
    let qrPath = "/web/shelf";

    srv.setHandler(async ({ method, params }) => {
      if (method === "Network.getCookies") {
        return {
          cookies: [
            { name: "wr_vid", value: "10001" },
            { name: "wr_skey", value: "skey_ok", expires: nowSec + 3600 },
            { name: "wr_rt", value: "rt_ok", expires: nowSec + 86400 },
          ],
        };
      }
      if (method === "Page.navigate") {
        setTimeout(() => {
          qrPath = "/";
        }, 700);
        return {};
      }
      if (method === "Runtime.evaluate") {
        const expr = String(params?.expression || "");
        if (expr.includes("/web/mp/articles")) {
          const payloadHtml = htmlScenario === "rate_then_verify" ? rateThenVerifyHtml : longRateHtml;
          const val = await vm.runInNewContext(expr, {
            AbortController,
            setTimeout,
            clearTimeout,
            Error,
            JSON,
            fetch: async () => ({
              ok: true,
              status: 200,
              text: async () => payloadHtml,
            }),
          });
          return { result: { value: val } };
        }
        if (expr.includes("location.replace") && expr.includes("location.origin")) {
          if (qrPath !== "/") {
            setTimeout(() => {
              qrPath = "/";
            }, 700);
            return { result: { value: { offOrigin: false, navigated: true } } };
          }
          return { result: { value: { offOrigin: false, navigated: false, ready: true } } };
        }
        if (expr.includes("location.pathname") && expr.includes("document.body")) {
          return {
            result: {
              value: {
                origin: "https://weread.qq.com",
                ready: "complete",
                path: qrPath,
                len: 120,
              },
            },
          };
        }
        if (expr.includes("location.pathname")) {
          return { result: { value: qrPath } };
        }
        if (expr.includes("wr_login_modal_qr_img")) {
          if (qrPath !== "/") {
            return { result: { value: null } };
          }
          if (expr.includes("already_open")) {
            return { result: { value: "clicked" } };
          }
          return {
            result: {
              value: {
                directSrc: "data:image/png;base64,iVBORw0KGgoAAAANSUhEUg==",
                statusText: "微信扫一扫登录",
                rect: { x: 10, y: 10, width: 200, height: 200 },
              },
            },
          };
        }
        if (expr.includes("location.href")) return { result: { value: "https://weread.qq.com/" } };
      }
      return {};
    });

    const wr = new WeReadSession({ port: srv.port });
    t.after(() => wr.close());
    await wr.connect({ autoLaunch: false });

    // Case 2a: >8192-char <style> + rate_limit -> -2013 RATE_LIMIT with clean errMsg
    htmlScenario = "long_rate";
    const rateRes = await wr.fetchArticlesPage("MP_WXS_123456", 0);
    assert.equal(rateRes.ok, false);
    assert.equal(rateRes.status, 429);
    assert.equal(rateRes.errCode, -2013);
    assert.equal(rateRes.softRateLimit, true);
    assert.equal(rateRes.errorKind, ERROR_KINDS.RATE_LIMIT);
    assert.equal(rateRes.errMsg.includes("wx_cls"), false, "CSS must not leak into errMsg");

    // Case 2b: >8192-char <style> + early "请稍后再试" + later "环境异常" -> verify_required (-2041) wins
    htmlScenario = "rate_then_verify";
    const verifyRes = await wr.fetchArticlesPage("MP_WXS_123456", 0);
    assert.equal(verifyRes.ok, false);
    assert.equal(verifyRes.errCode, -2041);
    assert.equal(verifyRes.verifyRequired, true);
    assert.equal(verifyRes.errorKind, ERROR_KINDS.VERIFY_REQUIRED);

    // Case 3: openQrDialogAndCapture waits for path === "/" when navigating from /web/shelf
    const qrRes = await wr.openQrDialogAndCapture();
    assert.equal(qrRes.ok, true);
    assert.equal(qrPath, "/");
    assert.ok(qrRes.dataUrl.startsWith("data:image/png;base64,"));
  }
});
