import { after, describe, it } from "node:test";
import assert from "node:assert/strict";
import http from "node:http";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";

import {
  downloadImagesLocally,
  fetchPublicAlbumArticles,
  fetchTextWithRetry,
} from "../src/fetcher.mjs";
import {
  batchFetchInputs,
  fetchAlbum,
  inspectWeReadAccounts,
  resolveWeReadAccountsFromInputs,
  syncWeReadAccounts,
} from "../src/pipeline.mjs";
import {
  loadSubscriptions,
  runSubscriptionsCheck,
  saveSubscriptions,
  updateSubscriptionConfig,
} from "../src/subscriptions.mjs";
import { ERROR_KINDS, getDailyWeReadQuota } from "../src/weread-cdp.mjs";

const tempDirs = [];

async function makeTempDir(prefix = "wx-m2-test-") {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), prefix));
  tempDirs.push(dir);
  return dir;
}

after(async () => {
  for (const dir of tempDirs) {
    await fs.rm(dir, { recursive: true, force: true }).catch(() => {});
  }
});

async function startHttpServer(handler) {
  const server = http.createServer(handler);
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const addr = server.address();
  const baseUrl = `http://127.0.0.1:${addr.port}`;
  return {
    baseUrl,
    close: () => new Promise((resolve) => server.close(resolve)),
  };
}

function makeValidWechatHtml({ title = "Test Article", account = "TestAccount", body = "这是一篇用于测试的微信公众号正文内容，包含足够长度的文本用于清洗归档验证。" } = {}) {
  return `<!DOCTYPE html><html><head><meta property="og:title" content="${title}"></head><body><script>var msg_title='${title}';var nickname='${account}';var ct='1764000000';</script><div id="js_content"><p>${body}</p></div></body></html>`;
}

function makeWeReadArticlesPayload(bookId, items = []) {
  return {
    reviews: items.map((it, idx) => ({
      createTime: it.time || 1764000000 - idx * 3600,
      review: {
        reviewId: it.reviewId,
        mpInfo: {
          title: it.title || `Article ${it.reviewId}`,
          mp_name: it.account || `Account ${bookId}`,
          time: it.time || 1764000000 - idx * 3600,
          originalId: it.originalId || `orig_${it.reviewId}`,
          readNum: it.readNum ?? 100,
          likeNum: it.likeNum ?? 10,
        },
      },
    })),
  };
}

function createMockSession(overrides = {}) {
  let connected = overrides.initialConnected ?? true;
  const session = {
    isConnected: () => connected,
    connect: async (opts) => {
      if (overrides.onConnect) return await overrides.onConnect(opts, (v) => { connected = v; });
      connected = true;
      return { connected: true, launchedNow: false, browserName: "MockEdge" };
    },
    ensureConnected: async (opts) => {
      if (overrides.onEnsureConnected) return await overrides.onEnsureConnected(opts, (v) => { connected = v; });
      connected = true;
      return { connected: true };
    },
    reconnect: async (opts) => {
      if (overrides.onReconnect) return await overrides.onReconnect(opts, (v) => { connected = v; });
      connected = true;
      return { connected: true };
    },
    ensureFreshSession: async (opts) => {
      if (overrides.onEnsureFreshSession) return await overrides.onEnsureFreshSession(opts);
      return { renewed: false, expired: false };
    },
    checkLogin: async (opts) => {
      if (overrides.onCheckLogin) return await overrides.onCheckLogin(opts);
      return { loggedIn: true, verified: true, probeFailed: false, vid: "mock_vid", userName: "MockUser" };
    },
    fetchArticlesPage: async (bookId, offset) => {
      if (overrides.onFetchArticlesPage) return await overrides.onFetchArticlesPage(bookId, offset);
      return { ok: true, status: 200, data: { reviews: [] } };
    },
    fetchContentHtml: async (reviewId) => {
      if (overrides.onFetchContentHtml) return await overrides.onFetchContentHtml(reviewId);
      return { ok: true, status: 200, html: makeValidWechatHtml({ title: `Title ${reviewId}` }) };
    },
    resolveBizInTempTab: async () => ({ ok: false }),
    close: () => {
      connected = false;
      overrides.onClose?.();
    },
  };
  return session;
}

describe("F7: fetcher.mjs resilience", () => {
  it("keeps AbortController timer active across body read and rejects stalled body with ETIMEDOUT", async () => {
    const openSockets = new Set();
    const srv = await startHttpServer((req, res) => {
      openSockets.add(req.socket);
      req.socket.on("close", () => openSockets.delete(req.socket));
      res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
      res.write("<html><body>partial...");
      // Intentionally stall before res.end()
    });
    try {
      await assert.rejects(
        () => fetchTextWithRetry(`${srv.baseUrl}/stalled`, { timeoutMs: 120, retries: 0 }),
        (err) => {
          assert.equal(err.isTimeout, true);
          assert.equal(err.code, "ETIMEDOUT");
          assert.equal(err.errorKind, ERROR_KINDS.NETWORK_ERROR);
          return true;
        }
      );
    } finally {
      for (const s of openSockets) s.destroy();
      await srv.close();
    }
  });

  it("enforces body-read timeout and signal abort in downloadImagesLocally without hanging", async () => {
    const tmpDir = await makeTempDir("wx-img-");
    const openSockets = new Set();
    const srv = await startHttpServer((req, res) => {
      openSockets.add(req.socket);
      req.socket.on("close", () => openSockets.delete(req.socket));
      res.writeHead(200, { "Content-Type": "image/png" });
      res.write(Buffer.from([0x89, 0x50, 0x4e, 0x47]));
      // Stall image body
    });
    try {
      const t0 = Date.now();
      const map = await downloadImagesLocally([`${srv.baseUrl}/a.png`], {
        assetsDir: path.join(tmpDir, "assets"),
        relativeBaseDir: tmpDir,
        timeoutMs: 100,
        delayMs: 0,
      });
      assert.equal(map.size, 0);
      assert.ok(Date.now() - t0 < 2000, "stalled image download should time out quickly");

      const ac = new AbortController();
      setTimeout(() => ac.abort(), 30);
      const t1 = Date.now();
      const abortedMap = await downloadImagesLocally([`${srv.baseUrl}/a.png`, `${srv.baseUrl}/b.png`], {
        assetsDir: path.join(tmpDir, "assets2"),
        relativeBaseDir: tmpDir,
        timeoutMs: 5000,
        delayMs: 5000,
        signal: ac.signal,
      });
      assert.equal(abortedMap.size, 0);
      assert.ok(Date.now() - t1 < 1000, "abort signal should stop image download loop promptly");
    } finally {
      for (const s of openSockets) s.destroy();
      await srv.close();
    }
  });

  it("propagates pre-aborted and mid-retry AbortSignal without retrying", async () => {
    let hits = 0;
    const srv = await startHttpServer((req, res) => {
      hits++;
      res.writeHead(502);
      res.end("bad gateway");
    });
    try {
      const preAc = new AbortController();
      preAc.abort();
      await assert.rejects(
        () => fetchTextWithRetry(`${srv.baseUrl}/pre`, { signal: preAc.signal, retries: 2 }),
        (err) => err.name === "AbortError" && err.errorKind === ERROR_KINDS.ABORTED
      );
      assert.equal(hits, 0);

      const midAc = new AbortController();
      setTimeout(() => midAc.abort(), 40);
      const t0 = Date.now();
      await assert.rejects(
        () =>
          fetchTextWithRetry(`${srv.baseUrl}/mid`, {
            signal: midAc.signal,
            retries: 3,
            retryBaseDelayMs: 5000,
          }),
        (err) => err.name === "AbortError" && err.errorKind === ERROR_KINDS.ABORTED
      );
      assert.equal(hits, 1);
      assert.ok(Date.now() - t0 < 1000);
    } finally {
      await srv.close();
    }
  });

  it("throws classified rate_limit error immediately on HTTP 429 with Retry-After", async () => {
    let hits = 0;
    const srv = await startHttpServer((req, res) => {
      hits++;
      res.writeHead(429, { "Retry-After": "45" });
      res.end("Too Many Requests");
    });
    try {
      await assert.rejects(
        () => fetchTextWithRetry(`${srv.baseUrl}/limit`, { retries: 3, retryBaseDelayMs: 10 }),
        (err) => {
          assert.equal(err.status, 429);
          assert.equal(err.code, ERROR_KINDS.RATE_LIMIT);
          assert.equal(err.errorKind, ERROR_KINDS.RATE_LIMIT);
          assert.equal(err.rateLimited, true);
          assert.equal(err.retryAfterMs, 45000);
          return true;
        }
      );
      assert.equal(hits, 1, "HTTP 429 must not be retried");
    } finally {
      await srv.close();
    }
  });

  it("retries 5xx and destroyed-socket network drops with backoff and sends modern Chrome headers", async () => {
    let seenHeaders = null;
    let attempt5xx = 0;
    const srv5xx = await startHttpServer((req, res) => {
      seenHeaders = req.headers;
      attempt5xx++;
      if (attempt5xx < 3) {
        res.writeHead(attempt5xx === 1 ? 502 : 503);
        res.end("upstream error");
        return;
      }
      res.writeHead(200, { "Content-Type": "text/plain" });
      res.end("ok-after-retry");
    });

    let attemptDrop = 0;
    const srvDrop = await startHttpServer((req, res) => {
      attemptDrop++;
      if (attemptDrop === 1) {
        req.socket.destroy();
        return;
      }
      res.writeHead(200, { "Content-Type": "text/plain" });
      res.end("recovered-after-drop");
    });

    const srvAlwaysDrop = await startHttpServer((req) => {
      req.socket.destroy();
    });

    try {
      const r1 = await fetchTextWithRetry(`${srv5xx.baseUrl}/5xx`, { retries: 2, retryBaseDelayMs: 15 });
      assert.equal(r1.status, 200);
      assert.equal(r1.text, "ok-after-retry");
      assert.equal(attempt5xx, 3);
      assert.match(seenHeaders["user-agent"], /Chrome\/135\./);
      assert.equal(seenHeaders["cache-control"], undefined);

      const r2 = await fetchTextWithRetry(`${srvDrop.baseUrl}/drop`, { retries: 1, retryBaseDelayMs: 15 });
      assert.equal(r2.status, 200);
      assert.equal(r2.text, "recovered-after-drop");
      assert.equal(attemptDrop, 2);

      await assert.rejects(
        () => fetchTextWithRetry(`${srvAlwaysDrop.baseUrl}/dead`, { retries: 1, retryBaseDelayMs: 10 }),
        (err) =>
          err.errorKind === ERROR_KINDS.NETWORK_CLOSED || err.errorKind === ERROR_KINDS.NETWORK_ERROR
      );
    } finally {
      await srv5xx.close();
      await srvDrop.close();
      await srvAlwaysDrop.close();
    }
  });

  it("rejects album verification HTML on page 1 and page 2 with verify_required instead of returning []", async () => {
    const origFetch = globalThis.fetch;
    const verifyHtml = "<html><body><div>环境异常</div><div>完成验证后即可继续访问</div></body></html>";
    const albumUrl = "https://mp.weixin.qq.com/mp/appmsgalbum?__biz=MzAwMDAwMDAwMQ==&action=getalbum&album_id=1001";
    try {
      // Page 1 verify HTML
      globalThis.fetch = async () =>
        new Response(verifyHtml, { status: 200, headers: { "Content-Type": "text/html" } });
      await assert.rejects(
        () => fetchPublicAlbumArticles(albumUrl, { delayMs: 0 }),
        (err) => err.errorKind === ERROR_KINDS.VERIFY_REQUIRED && err.verifyRequired === true
      );

      // Page 2 verify HTML
      let call = 0;
      globalThis.fetch = async () => {
        call++;
        if (call === 1) {
          return new Response(
            JSON.stringify({
              getalbum_resp: {
                continue_flag: "1",
                base_info: { title: "Album1" },
                article_list: [
                  {
                    url: "https://mp.weixin.qq.com/s/testalbum001",
                    title: "A1",
                    create_time: 1764000000,
                    msgid: "10",
                    itemidx: "1",
                  },
                ],
              },
            }),
            { status: 200, headers: { "Content-Type": "application/json" } }
          );
        }
        return new Response(verifyHtml, { status: 200, headers: { "Content-Type": "text/html" } });
      };
      await assert.rejects(
        () => fetchPublicAlbumArticles(albumUrl, { delayMs: 0 }),
        (err) => err.errorKind === ERROR_KINDS.VERIFY_REQUIRED && err.verifyRequired === true
      );
    } finally {
      globalThis.fetch = origFetch;
    }
  });
});

describe("F8: pipeline.mjs resilience", () => {
  it("preserves already-collected articles in inspectWeReadAccounts when mid-pagination throws cdp_timeout", async () => {
    const tmpDir = await makeTempDir("wx-inspect-");
    let pageCalls = 0;
    let reconnectCalls = 0;
    const session = createMockSession({
      onReconnect: async () => {
        reconnectCalls++;
        return { connected: true };
      },
      onFetchArticlesPage: async (bookId, offset) => {
        pageCalls++;
        if (offset === 0) {
          return {
            ok: true,
            status: 200,
            data: makeWeReadArticlesPayload(bookId, [
              { reviewId: "rev_p1_1", title: "Art 1", originalId: "orig_p1_1" },
              { reviewId: "rev_p1_2", title: "Art 2", originalId: "orig_p1_2" },
            ]),
          };
        }
        throw Object.assign(new Error("CDP 指令超时: Runtime.evaluate"), { code: ERROR_KINDS.CDP_TIMEOUT });
      },
    });

    const res = await inspectWeReadAccounts("MP_WXS_0000000001", {
      outputDir: tmpDir,
      delayMs: 5,
      session,
      saveAccounts: false,
    });
    assert.equal(res.articleCount, 2);
    assert.equal(res.articles.length, 2);
    assert.equal(res.stoppedEarly, true);
    assert.ok(res.stopReason.length > 0);
    assert.equal(reconnectCalls, 1);
    assert.equal(pageCalls, 3); // page 1 + page 2 attempt + 1 retry
  });

  it("handles login.probeFailed honestly without misclassifying transient failure as needsLogin", async () => {
    const tmpDir = await makeTempDir("wx-probe-");
    const quotaPath = path.join(tmpDir, "quota.json");

    // Case 1: loggedIn: false, probeFailed: true
    const disconnectedSession = createMockSession({
      onCheckLogin: async () => ({
        loggedIn: false,
        verified: false,
        probeFailed: true,
        transientError: "CDP 连接已断开",
        errorKind: ERROR_KINDS.CDP_DISCONNECTED,
      }),
    });
    const inspectFail = await inspectWeReadAccounts("MP_WXS_0000000001", {
      outputDir: tmpDir,
      session: disconnectedSession,
      saveAccounts: false,
    });
    assert.equal(inspectFail.needsLogin, false);
    assert.equal(inspectFail.probeFailed, true);
    assert.equal(inspectFail.stoppedEarly, true);

    const syncFail = await syncWeReadAccounts([], {
      outputDir: tmpDir,
      quotaPath,
      session: disconnectedSession,
      saveAccounts: false,
      prefetchedItems: [{ reviewId: "r1", bookId: "MP_WXS_0000000001", url: "https://mp.weixin.qq.com/s/test0000001" }],
    });
    assert.equal(syncFail.needsLogin, false);
    assert.equal(syncFail.probeFailed, true);
    assert.equal(syncFail.stoppedEarly, true);

    // Case 2: loggedIn: true, verified: false, probeFailed: true -> proceeds
    const warnSession = createMockSession({
      onCheckLogin: async () => ({
        loggedIn: true,
        verified: false,
        probeFailed: true,
        transientError: "timeout",
        errorKind: ERROR_KINDS.NETWORK_ERROR,
      }),
      onFetchContentHtml: async (reviewId) => ({
        ok: true,
        status: 200,
        html: makeValidWechatHtml({ title: `Probed ${reviewId}` }),
      }),
    });
    const syncWarnOk = await syncWeReadAccounts([], {
      outputDir: tmpDir,
      quotaPath,
      delayMs: 5,
      session: warnSession,
      saveAccounts: false,
      prefetchedItems: [
        {
          reviewId: "r_warn_1",
          bookId: "MP_WXS_0000000001",
          account: "TestAccount",
          date: "2026-11-25",
          title: "Probed r_warn_1",
          url: "https://mp.weixin.qq.com/s/testwarn0001",
        },
      ],
    });
    assert.equal(syncWarnOk.needsLogin, false);
    assert.equal(syncWarnOk.saved, 1);
  });

  it("recovers transient cdp_timeout and circuit-breaks on reconnect failure or 3 consecutive throws without spin-loop", async () => {
    // Case A: transient recovery
    const dirA = await makeTempDir("wx-sync-rec-");
    let firstTimeout = true;
    let reconnectCountA = 0;
    const sessionA = createMockSession({
      onReconnect: async () => {
        reconnectCountA++;
        return { connected: true };
      },
      onFetchContentHtml: async (reviewId) => {
        if (reviewId === "r1" && firstTimeout) {
          firstTimeout = false;
          throw Object.assign(new Error("CDP 指令超时: Runtime.evaluate"), { code: ERROR_KINDS.CDP_TIMEOUT });
        }
        return { ok: true, status: 200, html: makeValidWechatHtml({ title: `Title ${reviewId}` }) };
      },
    });
    const items3 = ["r1", "r2", "r3"].map((r, i) => ({
      reviewId: r,
      bookId: "MP_WXS_0000000001",
      account: "TestAccount",
      date: "2026-11-25",
      title: `Title ${r}`,
      url: `https://mp.weixin.qq.com/s/testrec0000${i}`,
    }));
    const resA = await syncWeReadAccounts([], {
      outputDir: dirA,
      quotaPath: path.join(dirA, "quota.json"),
      delayMs: 5,
      session: sessionA,
      saveAccounts: false,
      prefetchedItems: items3,
    });
    assert.equal(reconnectCountA, 1);
    assert.equal(resA.saved, 3);
    const idxA = JSON.parse(await fs.readFile(path.join(dirA, "index.json"), "utf8"));
    assert.equal(idxA.articles.length, 3);

    // Case B: reconnect returns { connected: false } -> breaks immediately after 1 item
    const dirB = await makeTempDir("wx-sync-norec-");
    let callsB = 0;
    const sessionB = createMockSession({
      onReconnect: async () => ({ connected: false }),
      onFetchContentHtml: async () => {
        callsB++;
        throw Object.assign(new Error("CDP 连接已断开"), { code: ERROR_KINDS.CDP_DISCONNECTED });
      },
    });
    const items10 = Array.from({ length: 10 }, (_, i) => ({
      reviewId: `rb_${i}`,
      bookId: "MP_WXS_0000000001",
      account: "TestAccount",
      date: "2026-11-25",
      title: `Title ${i}`,
      url: `https://mp.weixin.qq.com/s/testnorec00${i}`,
    }));
    const resB = await syncWeReadAccounts([], {
      outputDir: dirB,
      quotaPath: path.join(dirB, "quota.json"),
      delayMs: 5,
      session: sessionB,
      saveAccounts: false,
      prefetchedItems: items10,
    });
    assert.equal(callsB, 1, "must break immediately when reconnect returns connected: false");
    assert.equal(resB.stoppedEarly, true);

    // Case C: 3 consecutive cdp_timeout failures -> breaks at item 3 (items 4..10 never called)
    const dirC = await makeTempDir("wx-sync-3strike-");
    const calledIdsC = [];
    const sessionC = createMockSession({
      onFetchContentHtml: async (reviewId) => {
        calledIdsC.push(reviewId);
        throw Object.assign(new Error("CDP 指令超时: Runtime.evaluate"), { code: ERROR_KINDS.CDP_TIMEOUT });
      },
    });
    const resC = await syncWeReadAccounts([], {
      outputDir: dirC,
      quotaPath: path.join(dirC, "quota.json"),
      delayMs: 5,
      session: sessionC,
      saveAccounts: false,
      prefetchedItems: items10,
    });
    assert.equal(resC.stoppedEarly, true);
    assert.ok(!calledIdsC.includes("rb_3") && !calledIdsC.includes("rb_9"), "must not spin through items 4..10");
  });

  it("stops immediately without retry on -2041 / verify_required and flushes already saved articles", async () => {
    const tmpDir = await makeTempDir("wx-verify-");
    const called = [];
    const session = createMockSession({
      onFetchContentHtml: async (reviewId) => {
        called.push(reviewId);
        if (reviewId === "v1") {
          return { ok: true, status: 200, html: makeValidWechatHtml({ title: "Saved Before Verify" }) };
        }
        return {
          ok: false,
          status: 200,
          errCode: -2041,
          verifyRequired: true,
          errorKind: ERROR_KINDS.VERIFY_REQUIRED,
          errMsg: "触发安全校验 (-2041 / 环境异常)",
        };
      },
    });
    const res = await syncWeReadAccounts([], {
      outputDir: tmpDir,
      subscriptionsPath: path.join(tmpDir, "subscriptions.json"),
      quotaPath: path.join(tmpDir, "quota.json"),
      delayMs: 5,
      session,
      saveAccounts: false,
      prefetchedItems: [
        { reviewId: "v1", bookId: "MP_WXS_0000000001", account: "TestAccount", date: "2026-11-25", title: "Saved Before Verify", url: "https://mp.weixin.qq.com/s/testv0001" },
        { reviewId: "v2", bookId: "MP_WXS_0000000001", account: "TestAccount", date: "2026-11-25", title: "Verify Item", url: "https://mp.weixin.qq.com/s/testv0002" },
        { reviewId: "v3", bookId: "MP_WXS_0000000001", account: "TestAccount", date: "2026-11-25", title: "Never Reached", url: "https://mp.weixin.qq.com/s/testv0003" },
      ],
    });
    assert.deepEqual(called, ["v1", "v2"], "v2 must never be retried and v3 must not run");
    assert.equal(res.saved, 1);
    assert.equal(res.stoppedEarly, true);
    assert.equal(res.verifyRequired, true);
    const idx = JSON.parse(await fs.readFile(path.join(tmpDir, "index.json"), "utf8"));
    assert.equal(idx.articles.length, 1);
  });

  it("enforces dailyLimit cleanly and does not burn quota on pre-request cdp_disconnected", async () => {
    const tmpDir = await makeTempDir("wx-quota-");
    const quotaPath = path.join(tmpDir, "quota.json");
    let calls = 0;
    const disconnected = createMockSession({
      onReconnect: async () => ({ connected: false }),
      onFetchContentHtml: async () => {
        calls++;
        throw Object.assign(new Error("CDP 连接已断开"), { code: ERROR_KINDS.CDP_DISCONNECTED });
      },
    });
    const items = ["q1", "q2", "q3"].map((r, i) => ({
      reviewId: r,
      bookId: "MP_WXS_0000000001",
      account: "TestAccount",
      date: "2026-11-25",
      title: `Quota ${r}`,
      url: `https://mp.weixin.qq.com/s/testq000${i}`,
    }));
    await syncWeReadAccounts([], {
      outputDir: tmpDir,
      quotaPath,
      delayMs: 5,
      dailyLimit: 2,
      session: disconnected,
      saveAccounts: false,
      prefetchedItems: items,
    });
    const qAfterDisconn = await getDailyWeReadQuota(tmpDir, { quotaPath });
    assert.equal(qAfterDisconn.contentFetches, 0, "cdp_disconnected must not burn quota");

    let okCalls = 0;
    const okSession = createMockSession({
      onFetchContentHtml: async (reviewId) => {
        okCalls++;
        return { ok: true, status: 200, html: makeValidWechatHtml({ title: `Quota ${reviewId}` }) };
      },
    });
    const res2 = await syncWeReadAccounts([], {
      outputDir: tmpDir,
      quotaPath,
      delayMs: 5,
      dailyLimit: 2,
      session: okSession,
      saveAccounts: false,
      prefetchedItems: items,
    });
    assert.equal(okCalls, 2);
    assert.equal(res2.saved, 2);
    assert.equal(res2.stoppedEarly, true);
    assert.equal(res2.stopErrorKind, ERROR_KINDS.QUOTA_EXCEEDED);
    const qFinal = await getDailyWeReadQuota(tmpDir, { quotaPath });
    assert.equal(qFinal.contentFetches, 2);
  });

  it("flushes batchFetchInputs partial saves via try/finally on 429 and forwards signal/onPage in fetchAlbum", async () => {
    const tmpDir = await makeTempDir("wx-batch-");
    const origFetch = globalThis.fetch;
    try {
      globalThis.fetch = async (url) => {
        if (String(url).includes("good0001")) {
          return new Response(makeValidWechatHtml({ title: "Good Public 1", account: "PubA" }), { status: 200 });
        }
        return new Response("Too Many Requests", { status: 429, headers: { "Retry-After": "30" } });
      };
      const res = await batchFetchInputs(
        ["https://mp.weixin.qq.com/s/good0001", "https://mp.weixin.qq.com/s/ratelimit0002"],
        { outputDir: tmpDir, delayMs: 5 }
      );
      assert.equal(res.saved, 1);
      assert.equal(res.stoppedEarly, true);
      const idx = JSON.parse(await fs.readFile(path.join(tmpDir, "index.json"), "utf8"));
      assert.equal(idx.articles.length, 1);

      // fetchAlbum signal & onPage -> onProgress forwarding
      const progressEvents = [];
      const ac = new AbortController();
      globalThis.fetch = async (url) => {
        if (String(url).includes("action=getalbum")) {
          return new Response(
            JSON.stringify({
              getalbum_resp: {
                continue_flag: "0",
                base_info: { title: "AlbumTest" },
                article_list: [
                  { url: "https://mp.weixin.qq.com/s/albumart0001", title: "Alb1", create_time: 1764000000, msgid: "1", itemidx: "1" },
                ],
              },
            }),
            { status: 200, headers: { "Content-Type": "application/json" } }
          );
        }
        ac.abort();
        return new Response(makeValidWechatHtml({ title: "Alb1" }), { status: 200 });
      };
      const albRes = await fetchAlbum(
        "https://mp.weixin.qq.com/mp/appmsgalbum?__biz=MzAwMDAwMDAwMQ==&action=getalbum&album_id=2001",
        {
          outputDir: tmpDir,
          delayMs: 5,
          signal: ac.signal,
          onProgress: (ev) => progressEvents.push(ev),
        }
      );
      assert.ok(progressEvents.some((e) => e.phase === "album"));
      assert.equal(albRes.discovered, 1);
    } finally {
      globalThis.fetch = origFetch;
    }
  });

  it("does not double-retry inspectWeReadAccounts page on throw->non-ok and breaks syncWeReadAccounts when reconnect fails on non-throwing drop", async () => {
    // 1. inspectWeReadAccounts: page 1 throws retryable error, retry returns { ok: false, network_closed } -> must NOT retry a 2nd time
    const dirInsp = await makeTempDir("wx-insp-noretry2-");
    let inspCalls = 0;
    const inspSess = createMockSession({
      onFetchArticlesPage: async () => {
        inspCalls++;
        if (inspCalls === 1) {
          throw Object.assign(new Error("CDP 连接已断开"), { code: ERROR_KINDS.CDP_DISCONNECTED });
        }
        return {
          ok: false,
          status: 0,
          errCode: -1,
          errorKind: ERROR_KINDS.NETWORK_CLOSED,
          errMsg: "ERR_CONNECTION_CLOSED",
        };
      },
    });
    const inspRes = await inspectWeReadAccounts("MP_WXS_0000000001", {
      outputDir: dirInsp,
      delayMs: 5,
      session: inspSess,
      saveAccounts: false,
    });
    assert.equal(inspCalls, 2, "initial attempt + 1 retry only (no 3rd call)");
    assert.equal(inspRes.stoppedEarly, true);
    assert.equal(inspRes.stopErrorKind, ERROR_KINDS.NETWORK_CLOSED);

    // 2. syncWeReadAccounts: non-throwing !contentRes.ok + disconnected session + failed reconnect -> breaks without retrying on dead session
    const dirSync = await makeTempDir("wx-sync-deadrec-");
    let syncCalls = 0;
    let connectedFlag = true;
    const deadSess = createMockSession({
      onReconnect: async () => ({ connected: false }),
      onFetchContentHtml: async () => {
        syncCalls++;
        connectedFlag = false;
        return {
          ok: false,
          status: 0,
          errCode: -1,
          errorKind: ERROR_KINDS.NETWORK_CLOSED,
          errMsg: "ERR_CONNECTION_CLOSED",
        };
      },
    });
    deadSess.isConnected = () => connectedFlag;
    const syncRes = await syncWeReadAccounts([], {
      outputDir: dirSync,
      quotaPath: path.join(dirSync, "quota.json"),
      delayMs: 5,
      session: deadSess,
      saveAccounts: false,
      prefetchedItems: [
        { reviewId: "dr1", bookId: "MP_WXS_0000000001", account: "TestAccount", date: "2026-11-25", title: "Dead1", url: "https://mp.weixin.qq.com/s/testdr001" },
        { reviewId: "dr2", bookId: "MP_WXS_0000000001", account: "TestAccount", date: "2026-11-25", title: "Dead2", url: "https://mp.weixin.qq.com/s/testdr002" },
      ],
    });
    assert.equal(syncCalls, 1, "must break cleanly instead of retrying on dead session when reconnect fails");
    assert.equal(syncRes.stoppedEarly, true);
    assert.equal(syncRes.stopErrorKind, ERROR_KINDS.CDP_DISCONNECTED);
  });

  it("stops resolveWeReadAccountsFromInputs cleanly on abort signal without writing data/", async () => {
    const tmpDir = await makeTempDir("wx-resolve-");
    const ac = new AbortController();
    ac.abort();
    const res = await resolveWeReadAccountsFromInputs("MP_WXS_0000000001\nTestAccountNameOnly", {
      outputDir: tmpDir,
      signal: ac.signal,
      saveAccounts: false,
    });
    assert.equal(res.accounts.length, 1);
    assert.equal(res.warnings.length, 0);
  });
});

describe("F9: subscriptions.mjs resilience", () => {
  async function setupSubEnv(accounts) {
    const tmpDir = await makeTempDir("wx-subs-");
    const subscriptionsPath = path.join(tmpDir, "subscriptions.json");
    const quotaPath = path.join(tmpDir, "quota.json");
    await saveSubscriptions(
      {
        scheduler: { enabled: true, delaySec: 1, lookbackPages: 2, maxPerCheck: 10 },
        accounts,
        recentRuns: [],
      },
      { subscriptionsPath }
    );
    return { tmpDir, subscriptionsPath, quotaPath };
  }

  function makeAcc(n, extra = {}) {
    const bookId = `MP_WXS_${String(n).padStart(10, "0")}`;
    return {
      id: bookId,
      bookId,
      biz: `MzAwMDAwMDAw${n}==`,
      name: `TestAccount${n}`,
      enabled: true,
      lastStatus: "idle",
      lastError: "",
      consecutiveErrors: 0,
      cooldownUntil: "",
      ...extra,
    };
  }

  it("does not double-retry fetchArticlesPage on cdp_timeout, resets session cleanly, and isolates failure without stopping other accounts", async () => {
    const { tmpDir, subscriptionsPath, quotaPath } = await setupSubEnv([makeAcc(1), makeAcc(2)]);
    let acc1Calls = 0;
    let acc2Calls = 0;
    let reconnectCalls = 0;
    const sessionTimeout = createMockSession({
      onReconnect: async () => {
        reconnectCalls++;
        return { connected: true };
      },
      onFetchArticlesPage: async (bookId) => {
        if (bookId === "MP_WXS_0000000001") {
          acc1Calls++;
          throw Object.assign(new Error("CDP 指令超时: Runtime.evaluate"), { code: ERROR_KINDS.CDP_TIMEOUT });
        }
        acc2Calls++;
        return { ok: true, status: 200, data: { reviews: [] } };
      },
    });
    const res1 = await runSubscriptionsCheck({
      outputDir: tmpDir,
      subscriptionsPath,
      quotaPath,
      delayMs: 5,
      skipRealtimePush: true,
      createSession: () => sessionTimeout,
    });
    assert.equal(acc1Calls, 1, "cdp_timeout must NOT double-retry fetchArticlesPage on the same hung account");
    assert.equal(reconnectCalls, 1, "reconnect must reset session cleanly after cdp_timeout");
    assert.equal(acc2Calls, 1, "Account 2 must still be checked cleanly");
    assert.equal(res1.stoppedEarly, false);
    assert.equal(res1.accountsChecked, 1);

    const saved = await loadSubscriptions({ outputDir: tmpDir, subscriptionsPath });
    const a1 = saved.accounts.find((a) => a.bookId === "MP_WXS_0000000001");
    const a2 = saved.accounts.find((a) => a.bookId === "MP_WXS_0000000002");
    assert.equal(a1.lastStatus, "error");
    assert.equal(a1.consecutiveErrors, 1);
    assert.equal(a2.lastStatus, "up_to_date");

    // If reconnect fails after cdp_timeout, stop cleanly with CDP_DISCONNECTED
    const envDead = await setupSubEnv([makeAcc(1), makeAcc(2)]);
    let deadCalls = 0;
    const sessionDead = createMockSession({
      onReconnect: async () => ({ connected: false }),
      onFetchArticlesPage: async () => {
        deadCalls++;
        throw Object.assign(new Error("CDP 指令超时: Runtime.evaluate"), { code: ERROR_KINDS.CDP_TIMEOUT });
      },
    });
    const resDead = await runSubscriptionsCheck({
      outputDir: envDead.tmpDir,
      subscriptionsPath: envDead.subscriptionsPath,
      quotaPath: envDead.quotaPath,
      delayMs: 5,
      skipRealtimePush: true,
      createSession: () => sessionDead,
    });
    assert.equal(deadCalls, 1, "must stop cleanly without checking 2nd account when reconnect fails");
    assert.equal(resDead.stoppedEarly, true);
    assert.equal(resDead.stopErrorKind, ERROR_KINDS.CDP_DISCONNECTED);
    const savedDead = await loadSubscriptions({ outputDir: envDead.tmpDir, subscriptionsPath: envDead.subscriptionsPath });
    assert.equal(savedDead.accounts.find((a) => a.lastStatus === "error")?.consecutiveErrors, 1);
  });

  it("handles initial session.connect failure and post-sync reconnect failure cleanly without throwing", async () => {
    const { tmpDir, subscriptionsPath, quotaPath } = await setupSubEnv([makeAcc(1), makeAcc(2)]);
    const failConnect = createMockSession({
      initialConnected: false,
      onConnect: async () => ({ connected: false }),
      onReconnect: async () => ({ connected: false }),
    });
    const resFail = await runSubscriptionsCheck({
      outputDir: tmpDir,
      subscriptionsPath,
      quotaPath,
      delayMs: 5,
      skipRealtimePush: true,
      createSession: () => failConnect,
    });
    assert.equal(resFail.stoppedEarly, true);
    assert.equal(resFail.needsLogin, false);
    const loaded1 = await loadSubscriptions({ outputDir: tmpDir, subscriptionsPath });
    assert.equal(loaded1.recentRuns.length, 1);
    assert.equal(loaded1.accounts[0].lastStatus, "error");

    // Post-sync reconnect failure preserves Account 1 "updated"
    let connectCount = 0;
    const postSyncDrop = createMockSession({
      onConnect: async () => {
        connectCount++;
        if (connectCount === 1) return { connected: true };
        return { connected: false };
      },
      onReconnect: async () => ({ connected: false }),
      onFetchArticlesPage: async (bookId) => ({
        ok: true,
        status: 200,
        data: makeWeReadArticlesPayload(bookId, [{ reviewId: `post_${bookId}`, title: "New Article" }]),
      }),
    });
    const resPost = await runSubscriptionsCheck({
      outputDir: tmpDir,
      subscriptionsPath,
      quotaPath,
      delayMs: 5,
      skipRealtimePush: true,
      createSession: () => postSyncDrop,
      syncWeReadAccountsFn: async () => ({
        saved: 1,
        updated: 0,
        skipped: 0,
        filteredOut: 0,
        errors: 0,
        stoppedEarly: false,
        items: [{ status: "saved", title: "New Article", date: "2026-11-25", relativePath: "a.md" }],
      }),
    });
    assert.equal(resPost.stoppedEarly, true);
    assert.equal(resPost.stopErrorKind, ERROR_KINDS.CDP_DISCONNECTED);
    const loaded2 = await loadSubscriptions({ outputDir: tmpDir, subscriptionsPath });
    const updatedAcc = loaded2.accounts.find((a) => a.lastStatus === "updated");
    assert.ok(updatedAcc, "Account 1 updated status must be persisted");
  });

  it("distinguishes checkLogin probeFailed from confirmed auth expiry", async () => {
    const { tmpDir, subscriptionsPath, quotaPath } = await setupSubEnv([makeAcc(1)]);
    const probeFailSess = createMockSession({
      onCheckLogin: async () => ({
        loggedIn: false,
        verified: false,
        probeFailed: true,
        transientError: "CDP disconnected",
        errorKind: ERROR_KINDS.CDP_DISCONNECTED,
      }),
    });
    const r1 = await runSubscriptionsCheck({
      outputDir: tmpDir,
      subscriptionsPath,
      quotaPath,
      delayMs: 5,
      skipRealtimePush: true,
      createSession: () => probeFailSess,
    });
    assert.equal(r1.needsLogin, false);
    assert.equal((await loadSubscriptions({ outputDir: tmpDir, subscriptionsPath })).accounts[0].lastStatus, "error");

    const progressMsgs = [];
    const probeWarnOkSess = createMockSession({
      onCheckLogin: async () => ({
        loggedIn: true,
        verified: false,
        probeFailed: true,
        transientError: "web/user blip",
        errorKind: ERROR_KINDS.NETWORK_ERROR,
      }),
    });
    const r2 = await runSubscriptionsCheck({
      outputDir: tmpDir,
      subscriptionsPath,
      quotaPath,
      delayMs: 5,
      skipRealtimePush: true,
      onProgress: (ev) => progressMsgs.push(ev),
      createSession: () => probeWarnOkSess,
    });
    assert.equal(r2.needsLogin, false);
    assert.equal(r2.stoppedEarly, false);
    assert.ok(progressMsgs.some((m) => m.phase === "weread_warn"));

    const expiredSess = createMockSession({
      onCheckLogin: async () => ({
        loggedIn: false,
        verified: false,
        probeFailed: false,
        expired: true,
        errMsg: "登录已过期",
      }),
    });
    const r3 = await runSubscriptionsCheck({
      outputDir: tmpDir,
      subscriptionsPath,
      quotaPath,
      delayMs: 5,
      skipRealtimePush: true,
      createSession: () => expiredSess,
    });
    assert.equal(r3.needsLogin, true);
    assert.equal((await loadSubscriptions({ outputDir: tmpDir, subscriptionsPath })).accounts[0].lastStatus, "needs_login");
  });

  it("retries single status:0 drop once and trips 3-strike circuit breaker across 3 failing accounts", async () => {
    const { tmpDir, subscriptionsPath, quotaPath } = await setupSubEnv([
      makeAcc(1),
      makeAcc(2),
      makeAcc(3),
      makeAcc(4),
    ]);
    let s0Attempt = 0;
    const singleDropRecover = createMockSession({
      onFetchArticlesPage: async (bookId) => {
        if (bookId === "MP_WXS_0000000001") {
          s0Attempt++;
          if (s0Attempt === 1) {
            return {
              ok: false,
              status: 0,
              errCode: -1,
              errorKind: ERROR_KINDS.NETWORK_CLOSED,
              errMsg: "ERR_CONNECTION_CLOSED",
            };
          }
        }
        return { ok: true, status: 200, data: { reviews: [] } };
      },
    });
    const r1 = await runSubscriptionsCheck({
      outputDir: tmpDir,
      subscriptionsPath,
      quotaPath,
      delayMs: 5,
      skipRealtimePush: true,
      createSession: () => singleDropRecover,
    });
    assert.equal(r1.stoppedEarly, false);
    assert.equal(r1.accountsChecked, 4);

    // 3-strike across accounts -> trips on 3rd account, skips 4th
    const touched = new Set();
    const threeStrikeSess = createMockSession({
      onFetchArticlesPage: async (bookId) => {
        touched.add(bookId);
        return {
          ok: false,
          status: 0,
          errCode: -1,
          errorKind: ERROR_KINDS.NETWORK_CLOSED,
          errMsg: "ERR_CONNECTION_CLOSED",
        };
      },
    });
    const r2 = await runSubscriptionsCheck({
      outputDir: tmpDir,
      subscriptionsPath,
      quotaPath,
      delayMs: 5,
      skipRealtimePush: true,
      createSession: () => threeStrikeSess,
    });
    assert.equal(r2.stoppedEarly, true);
    assert.equal(touched.size, 3, "4th account must be skipped after 3 consecutive transient failures");
    const saved = await loadSubscriptions({ outputDir: tmpDir, subscriptionsPath });
    assert.ok(Date.parse(saved.scheduler.cooldownUntil) > Date.now());
  });

  it("unifies -2041 / verify_required circuit breaker across catalog and syncWeReadAccounts", async () => {
    // 1. Catalog -2041 during scheduled run
    const env1 = await setupSubEnv([makeAcc(1)]);
    let fetchCalls1 = 0;
    const r1 = await runSubscriptionsCheck({
      outputDir: env1.tmpDir,
      subscriptionsPath: env1.subscriptionsPath,
      quotaPath: env1.quotaPath,
      trigger: "scheduled",
      delayMs: 5,
      skipRealtimePush: true,
      createSession: () =>
        createMockSession({
          onFetchArticlesPage: async () => {
            fetchCalls1++;
            return {
              ok: false,
              status: 200,
              errCode: -2041,
              verifyRequired: true,
              errorKind: ERROR_KINDS.VERIFY_REQUIRED,
              errMsg: "环境异常 (-2041)",
            };
          },
        }),
    });
    assert.equal(fetchCalls1, 1, "-2041 must not be retried");
    assert.equal(r1.verifyRequired, true);
    assert.equal(r1.schedulerPaused, true);
    const s1 = await loadSubscriptions({ outputDir: env1.tmpDir, subscriptionsPath: env1.subscriptionsPath });
    assert.equal(s1.scheduler.enabled, false);
    assert.ok(Date.parse(s1.scheduler.cooldownUntil) > Date.now());
    assert.ok(Date.parse(s1.accounts[0].cooldownUntil) > Date.now());
    assert.ok(s1.scheduler.lastNotice.length > 0);
    assert.equal(s1.accounts[0].lastStatus, "rate_limited");

    // 2. Sync -2041 during digest_preflight
    const env2 = await setupSubEnv([makeAcc(1)]);
    const r2 = await runSubscriptionsCheck({
      outputDir: env2.tmpDir,
      subscriptionsPath: env2.subscriptionsPath,
      quotaPath: env2.quotaPath,
      trigger: "digest_preflight",
      delayMs: 5,
      skipRealtimePush: true,
      createSession: () =>
        createMockSession({
          onFetchArticlesPage: async (bookId) => ({
            ok: true,
            status: 200,
            data: makeWeReadArticlesPayload(bookId, [{ reviewId: "rev_sync_2041", title: "New" }]),
          }),
        }),
      syncWeReadAccountsFn: async () => ({
        saved: 0,
        updated: 0,
        skipped: 0,
        filteredOut: 0,
        errors: 1,
        stoppedEarly: true,
        verifyRequired: true,
        stopErrorKind: ERROR_KINDS.VERIFY_REQUIRED,
        stopReason: "触发安全校验 (-2041)",
        items: [{ status: "blocked", reason: "weread_err_-2041" }],
      }),
    });
    assert.equal(r2.verifyRequired, true);
    assert.equal(r2.schedulerPaused, true);
    const s2 = await loadSubscriptions({ outputDir: env2.tmpDir, subscriptionsPath: env2.subscriptionsPath });
    assert.equal(s2.scheduler.enabled, false);
    assert.ok(Date.parse(s2.scheduler.cooldownUntil) > Date.now());
    assert.ok(Date.parse(s2.accounts[0].cooldownUntil) > Date.now());
    assert.equal(s2.accounts[0].lastStatus, "rate_limited");

    // 3. Manual -2041 ALSO pauses scheduler, sets acc.cooldownUntil & scheduler.cooldownUntil,
    //    blocks immediate follow-up manual run, and clears cleanly on updateSubscriptionConfig({ enabled: true })
    const env3 = await setupSubEnv([makeAcc(1)]);
    const r3 = await runSubscriptionsCheck({
      outputDir: env3.tmpDir,
      subscriptionsPath: env3.subscriptionsPath,
      quotaPath: env3.quotaPath,
      trigger: "manual",
      delayMs: 5,
      skipRealtimePush: true,
      createSession: () =>
        createMockSession({
          onFetchArticlesPage: async () => ({
            ok: false,
            status: 200,
            errCode: -2041,
            verifyRequired: true,
            errorKind: ERROR_KINDS.VERIFY_REQUIRED,
            errMsg: "环境异常 (-2041)",
          }),
        }),
    });
    assert.equal(r3.verifyRequired, true);
    assert.equal(r3.schedulerPaused, true);
    assert.ok(Date.parse(r3.cooldownUntil) > Date.now());
    assert.ok(r3.lastNotice.length > 0);
    const s3 = await loadSubscriptions({ outputDir: env3.tmpDir, subscriptionsPath: env3.subscriptionsPath });
    assert.equal(s3.scheduler.enabled, false, "manual -2041 must pause scheduler.enabled");
    assert.ok(Date.parse(s3.scheduler.cooldownUntil) > Date.now());
    assert.ok(Date.parse(s3.accounts[0].cooldownUntil) > Date.now(), "acc.cooldownUntil must be persisted on -2041");
    assert.equal(s3.accounts[0].lastStatus, "rate_limited");

    // Immediate follow-up manual run (without force) skips via persisted cooldown without connecting
    let followUpConnects = 0;
    const rFollowUp = await runSubscriptionsCheck({
      outputDir: env3.tmpDir,
      subscriptionsPath: env3.subscriptionsPath,
      quotaPath: env3.quotaPath,
      trigger: "manual",
      delayMs: 5,
      skipRealtimePush: true,
      createSession: () =>
        createMockSession({
          onConnect: async () => {
            followUpConnects++;
            return { connected: true };
          },
        }),
    });
    assert.equal(rFollowUp.skippedCooldown, true);
    assert.equal(followUpConnects, 0, "cooldown-protected follow-up manual run must not call connect");

    // Re-enabling scheduler after verification clears both scheduler and -2041 account cooldown
    const reEnabled = await updateSubscriptionConfig(
      { enabled: true },
      { outputDir: env3.tmpDir, subscriptionsPath: env3.subscriptionsPath }
    );
    assert.equal(reEnabled.scheduler.enabled, true);
    assert.equal(reEnabled.scheduler.cooldownUntil, "");
    assert.equal(reEnabled.accounts[0].cooldownUntil, "");

    let afterEnableConnects = 0;
    const rAfterEnable = await runSubscriptionsCheck({
      outputDir: env3.tmpDir,
      subscriptionsPath: env3.subscriptionsPath,
      quotaPath: env3.quotaPath,
      trigger: "manual",
      delayMs: 5,
      skipRealtimePush: true,
      createSession: () =>
        createMockSession({
          onConnect: async () => {
            afterEnableConnects++;
            return { connected: true };
          },
        }),
    });
    assert.equal(rAfterEnable.skippedCooldown, false);
    assert.equal(afterEnableConnects, 1);
    assert.equal(rAfterEnable.accountsChecked, 1);
  });

  it("enforces persisted scheduler & per-account cooldowns and clears stale cooldown on enable", async () => {
    const futureIso = new Date(Date.now() + 60 * 60 * 1000).toISOString();
    const { tmpDir, subscriptionsPath, quotaPath } = await setupSubEnv([
      makeAcc(1, { cooldownUntil: futureIso }),
      makeAcc(2),
    ]);
    await updateSubscriptionConfig(
      { enabled: true, cooldownUntil: futureIso, cooldownReason: "rate limit test" },
      { outputDir: tmpDir, subscriptionsPath }
    );

    let connectCalls = 0;
    const skippedRes = await runSubscriptionsCheck({
      outputDir: tmpDir,
      subscriptionsPath,
      quotaPath,
      trigger: "scheduled",
      delayMs: 5,
      skipRealtimePush: true,
      createSession: () =>
        createMockSession({
          onConnect: async () => {
            connectCalls++;
            return { connected: true };
          },
        }),
    });
    assert.equal(skippedRes.skippedCooldown, true);
    assert.equal(connectCalls, 0);

    // Re-enabling clears scheduler cooldown
    const cleared = await updateSubscriptionConfig(
      { enabled: true },
      { outputDir: tmpDir, subscriptionsPath }
    );
    assert.equal(cleared.scheduler.cooldownUntil, "");

    // Account 1 is still in per-account cooldown -> skipped while Account 2 runs
    const checkedBookIds = [];
    const r2 = await runSubscriptionsCheck({
      outputDir: tmpDir,
      subscriptionsPath,
      quotaPath,
      trigger: "scheduled",
      delayMs: 5,
      skipRealtimePush: true,
      createSession: () =>
        createMockSession({
          onFetchArticlesPage: async (bookId) => {
            checkedBookIds.push(bookId);
            return { ok: true, status: 200, data: { reviews: [] } };
          },
        }),
    });
    assert.deepEqual(checkedBookIds, ["MP_WXS_0000000002"]);
    assert.equal(r2.accountResults.find((x) => x.bookId === "MP_WXS_0000000001")?.status, "cooldown");
  });

  it("sets cooldown on -2013/429 without disabling scheduler and forwards dailyLimit", async () => {
    const { tmpDir, subscriptionsPath, quotaPath } = await setupSubEnv([makeAcc(1)]);
    let receivedDailyLimit = null;
    const rSync = await runSubscriptionsCheck({
      outputDir: tmpDir,
      subscriptionsPath,
      quotaPath,
      dailyLimit: 77,
      delayMs: 5,
      skipRealtimePush: true,
      createSession: () =>
        createMockSession({
          onFetchArticlesPage: async (bookId) => ({
            ok: true,
            status: 200,
            data: makeWeReadArticlesPayload(bookId, [{ reviewId: "rev_dl_1", title: "Art" }]),
          }),
        }),
      syncWeReadAccountsFn: async (_inputs, opts) => {
        receivedDailyLimit = opts.dailyLimit;
        return {
          saved: 0,
          updated: 0,
          skipped: 0,
          filteredOut: 0,
          errors: 1,
          stoppedEarly: true,
          rateLimited: true,
          stopErrorKind: ERROR_KINDS.RATE_LIMIT,
          stopReason: "触发微信读书接口限速 (-2013)",
          items: [{ status: "blocked", reason: "weread_err_-2013" }],
        };
      },
    });
    assert.equal(receivedDailyLimit, 77);
    assert.equal(rSync.stoppedEarly, true);
    const saved = await loadSubscriptions({ outputDir: tmpDir, subscriptionsPath });
    assert.equal(saved.scheduler.enabled, true, "-2013 must keep scheduler.enabled true");
    assert.ok(Date.parse(saved.scheduler.cooldownUntil) > Date.now());
    assert.equal(saved.accounts[0].lastStatus, "rate_limited");
  });

  it("handles mid-run AbortController cleanly without cooldowns/errors and writes subscriptions.json atomically", async () => {
    const { tmpDir, subscriptionsPath, quotaPath } = await setupSubEnv([makeAcc(1), makeAcc(2)]);
    const ac = new AbortController();
    const res = await runSubscriptionsCheck({
      outputDir: tmpDir,
      subscriptionsPath,
      quotaPath,
      delayMs: 5,
      skipRealtimePush: true,
      signal: ac.signal,
      createSession: () =>
        createMockSession({
          onFetchArticlesPage: async () => {
            ac.abort();
            return { ok: true, status: 200, data: { reviews: [] } };
          },
        }),
    });
    assert.equal(res.stoppedEarly, true);
    assert.equal(res.stopErrorKind, ERROR_KINDS.ABORTED);
    const saved = await loadSubscriptions({ outputDir: tmpDir, subscriptionsPath });
    assert.equal(saved.scheduler.cooldownUntil, "");
    assert.equal(saved.accounts[0].consecutiveErrors, 0);
    const files = await fs.readdir(tmpDir);
    assert.equal(files.some((f) => f.includes(".tmp.")), false, "no leftover .tmp.* files");
  });
});
