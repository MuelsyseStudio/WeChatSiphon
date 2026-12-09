import assert from "node:assert/strict";
import fs from "node:fs/promises";
import path from "node:path";
import { describe, test } from "node:test";
import { pathToFileURL } from "node:url";
import vm from "node:vm";
import {
  PROJECT_ROOT,
  TEST_ACCOUNTS,
  createIsolatedWorkspace,
  createMockCdpServer,
  createMockHttpServer,
  getTodayShanghaiDate,
  makeWeReadCatalogResponse,
  makeWechatArticleHtml,
  readSseEvents,
  runIsolatedCli,
  sleep,
  spawnIsolatedMcpStdio,
  startIsolatedMcpHttpServer,
  startIsolatedWebServer,
  waitForJobTerminal,
} from "./helpers.mjs";

describe("Tier 1: Feature Coverage (R1-R4)", { concurrency: 4 }, () => {
  // --- R1: Full-Chain Timeout Protection & Recovery ---

  test("T1-R1-01: WeRead CDP Runtime.evaluate hang (>25s) terminates cleanly and recovers server", { timeout: 60000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: { enabled: false, intervalMinutes: 60, delaySec: 1, lookbackPages: 1, maxPerCheck: 5 },
      accounts: [
        {
          id: TEST_ACCOUNTS.A.bookId,
          bookId: TEST_ACCOUNTS.A.bookId,
          biz: TEST_ACCOUNTS.A.biz,
          name: TEST_ACCOUNTS.A.name,
          enabled: true,
          lastStatus: "idle",
        },
      ],
    });

    const cdp = await createMockCdpServer({
      kind: "weread",
      onArticles: () => "hang",
      // ping "1" responds normally by default
    });
    t.after(() => cdp.close());

    const srv = await startIsolatedWebServer(ws, { wereadPort: cdp.port });
    t.after(() => srv.stop());

    const startRes = await fetch(`${srv.baseUrl}/api/run/subscriptions-sync`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ delaySec: 1 }),
    });
    assert.equal(startRes.status, 202);
    const { jobId } = await startRes.json();

    const { terminal } = await waitForJobTerminal(srv.baseUrl, jobId, { timeoutMs: 45000 });
    assert.ok(terminal, "Job should reach terminal SSE event without hanging");
    assert.ok(cdp.log.terminations >= 1, `Expected Runtime.terminateExecution >= 1, got ${cdp.log.terminations}`);

    const subs = await ws.readSubscriptions();
    assert.equal(subs.accounts[0].lastStatus, "error");
    assert.ok(subs.accounts[0].lastError.length > 0, "Expected non-empty lastError on hung account");

    const stateRes = await fetch(`${srv.baseUrl}/api/state`);
    assert.equal(stateRes.status, 200);
  });

  test("T1-R1-02: WeRead /web/mp/content in-page AbortController aborts cleanly", { timeout: 30000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const observedTimeouts = [];
    let sawAbortFiredInFetch = false;
    let vmResult = null;
    const cdp = await createMockCdpServer({
      kind: "weread",
      onArticles: ({ offset }) => ({
        ok: true,
        status: 200,
        json: offset === 0 ? makeWeReadCatalogResponse([{ reviewId: "rev_r1_02", title: "挂起正文测试" }]) : { reviews: [] },
        textHead: "",
      }),
      onContent: async ({ expr }) => {
        const sandbox = {
          AbortController,
          Error,
          DOMException,
          setTimeout: (fn, ms, ...args) => {
            observedTimeouts.push(Number(ms));
            // Accelerate the 22000ms timer in sandbox while preserving exact timeout verification
            return setTimeout(fn, Number(ms) >= 10000 ? 35 : Number(ms), ...args);
          },
          clearTimeout,
          fetch: (_url, opts = {}) =>
            new Promise((_resolve, reject) => {
              const sig = opts?.signal;
              if (!sig || typeof sig.addEventListener !== "function") {
                setTimeout(() => reject(new Error("fetch_called_without_abort_signal")), 250);
                return;
              }
              const onAbort = () => {
                sawAbortFiredInFetch = true;
                reject(sig.reason || new DOMException("The operation was aborted", "AbortError"));
              };
              if (sig.aborted) {
                onAbort();
              } else {
                sig.addEventListener("abort", onAbort, { once: true });
              }
            }),
        };
        vmResult = await vm.runInNewContext(expr, sandbox, { timeout: 2000 });
        return vmResult;
      },
    });
    t.after(() => cdp.close());

    const srv = await startIsolatedWebServer(ws, { wereadPort: cdp.port });
    t.after(() => srv.stop());

    const startRes = await fetch(`${srv.baseUrl}/api/run/weread-sync`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ rawText: TEST_ACCOUNTS.A.bookId, delaySec: 0 }),
    });
    assert.equal(startRes.status, 202);
    const { jobId } = await startRes.json();

    const { terminal } = await waitForJobTerminal(srv.baseUrl, jobId, { timeoutMs: 20000 });
    assert.ok(observedTimeouts.includes(22000), `Expected 22000ms AbortController timeout, saw ${JSON.stringify(observedTimeouts)}`);
    assert.ok(sawAbortFiredInFetch, "In-page fetch() must wire AbortController.signal and abort on timeout");
    assert.equal(vmResult?.aborted, true, `Expected in-page expression to return aborted:true, got ${JSON.stringify(vmResult)}`);
    assert.equal(terminal?.event, "done");
    assert.equal(terminal.data.data.errors, 1);
    assert.equal(terminal.data.data.saved, 0);
  });

  test("T1-R1-03: Unresponsive /web/user + unresponsive ping closes dead target <18s", { timeout: 35000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const cdp = await createMockCdpServer({
      kind: "weread",
      onUserProbe: () => "hang",
      onPing: () => "hang",
    });
    t.after(() => cdp.close());

    const srv = await startIsolatedWebServer(ws, { wereadPort: cdp.port });
    t.after(() => srv.stop());

    const t0 = Date.now();
    const res = await fetch(`${srv.baseUrl}/api/weread/status?probe=1`);
    const elapsed = Date.now() - t0;
    assert.equal(res.status, 200);
    const body = await res.json();

    assert.ok(elapsed < 18000, `Expected bounded probe <18000ms, took ${elapsed}ms`);
    assert.equal(body.probeFailed, true);
    assert.ok(body.transientError, "Expected non-empty transientError");
    assert.ok(cdp.log.terminations >= 1, "Expected Runtime.terminateExecution on hung probe");
  });

  test("T1-R1-04: MP Admin /cgi-bin/searchbiz CDP hang returns bounded failure", { timeout: 40000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const mpCdp = await createMockCdpServer({
      kind: "mp-admin",
      onSearchBiz: () => "hang",
    });
    t.after(() => mpCdp.close());

    const srv = await startIsolatedWebServer(ws, { mpAdminPort: mpCdp.port });
    t.after(() => srv.stop());

    const res = await fetch(`${srv.baseUrl}/api/mp-admin/search`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ query: TEST_ACCOUNTS.A.name }),
    });
    assert.equal(res.status, 200);
    const body = await res.json();
    assert.equal(body.ok, false);
    assert.ok(
      ["cdp_timeout", "network_error"].includes(body.errorKind),
      `Unexpected errorKind: ${body.errorKind}`
    );
    assert.ok(mpCdp.log.terminations >= 1);

    const stateRes = await fetch(`${srv.baseUrl}/api/state`);
    assert.equal(stateRes.status, 200);
  });

  test("T1-R1-05: Mock HTTP server stalling body after 200 headers aborts without hanging", { timeout: 90000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const mockHttp = await createMockHttpServer((rec, res) => {
      if (rec.pathname === "/stalled-article") {
        res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
        res.flushHeaders?.();
        // Intentionally never call res.end()
        return true;
      }
      return false;
    });
    t.after(() => mockHttp.close());

    const cli = await runIsolatedCli(
      ws,
      ["fetch", `${mockHttp.baseUrl}/stalled-article`, "--json"],
      { timeoutMs: 80000 }
    );
    assert.equal(cli.timedOut, false, "CLI fetch must abort on stalled body instead of hanging");
    assert.notEqual(cli.code, 0, "Stalled article fetch should fail cleanly with non-zero exit");
    assert.ok(mockHttp.requests.length >= 1, "Mock HTTP server should have received the article request");
  });

  test("T1-R1-06: Job cancel during politeDelayAbortable aborts promptly and flushes completed items", { timeout: 45000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const cdp = await createMockCdpServer({
      kind: "weread",
      onArticles: ({ offset }) => ({
        ok: true,
        status: 200,
        json: offset === 0
          ? makeWeReadCatalogResponse([
              { reviewId: "rev_cancel_1", title: "取消测试第一篇" },
              { reviewId: "rev_cancel_2", title: "取消测试第二篇" },
              { reviewId: "rev_cancel_3", title: "取消测试第三篇" },
            ])
          : { reviews: [] },
        textHead: "",
      }),
      onContent: ({ reviewId }) => ({
        ok: true,
        status: 200,
        contentType: "text/html; charset=utf-8",
        text: makeWechatArticleHtml({ title: `文章 ${reviewId}` }),
      }),
    });
    t.after(() => cdp.close());

    const srv = await startIsolatedWebServer(ws, { wereadPort: cdp.port });
    t.after(() => srv.stop());

    const startRes = await fetch(`${srv.baseUrl}/api/run/weread-sync`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ rawText: TEST_ACCOUNTS.A.bookId, maxPages: 1, delaySec: 10 }),
    });
    assert.equal(startRes.status, 202);
    const { jobId } = await startRes.json();

    // Wait for article 1 saved SSE progress event, then cancel immediately during 15s delay before article 2
    let cancelSentAt = 0;
    let cancelRes = null;
    const ac = new AbortController();
    const events = [];
    const sseRes = await fetch(`${srv.baseUrl}/api/jobs/${jobId}/events`, { signal: ac.signal });
    const reader = sseRes.body.getReader();
    const decoder = new TextDecoder();
    let sseBuf = "";
    let curEvt = "";
    let curData = [];
    let cancelled = false;

    const sseLoop = (async () => {
      try {
        while (true) {
          const { value, done } = await reader.read();
          if (done) break;
          sseBuf += decoder.decode(value, { stream: true });
          const lines = sseBuf.split(/\r?\n/);
          sseBuf = lines.pop() || "";
          for (const line of lines) {
            if (line === "") {
              if (curData.length > 0) {
                const parsed = JSON.parse(curData.join("\n"));
                const evtName = curEvt || parsed?.type || "message";
                events.push({ event: evtName, data: parsed });
                if (!cancelled && evtName === "progress" && parsed?.data?.status === "saved") {
                  cancelled = true;
                  cancelSentAt = Date.now();
                  cancelRes = await fetch(`${srv.baseUrl}/api/jobs/${jobId}/cancel`, { method: "POST" });
                }
                if (evtName === "done" || evtName === "error_event") return;
              }
              curEvt = "";
              curData = [];
            } else if (line.startsWith("event:")) {
              curEvt = line.slice(6).trim();
            } else if (line.startsWith("data:")) {
              curData.push(line.slice(5).trim());
            }
          }
        }
      } finally {
        await reader.cancel().catch(() => {});
      }
    })();

    const deadlineTimer = setTimeout(() => ac.abort(new Error("sse_timeout")), 30000);
    try {
      await sseLoop;
    } finally {
      clearTimeout(deadlineTimer);
    }

    assert.ok(cancelRes && cancelRes.status === 200, "Expected POST /api/jobs/:id/cancel -> 200");
    const cancelBody = await cancelRes.json();
    assert.equal(cancelBody.status, "cancelling");

    const cancelElapsed = Date.now() - cancelSentAt;
    assert.ok(cancelElapsed < 5000, `Cancel took too long (${cancelElapsed}ms), politeDelayAbortable did not abort promptly`);

    const terminal = events.find((e) => e.event === "done" || e.event === "error_event");
    assert.equal(terminal?.event, "done");
    assert.equal(terminal.data.data.stoppedEarly, true);

    const idx = await ws.readIndex();
    assert.ok(idx && idx.articles.length >= 1, "Completed article 1 should be flushed to index.json");
  });

  // --- R2: Disconnect Reconnect & Session Lifecycle ---

  test("T1-R2-01: Mid-sync CDP WebSocket disconnect triggers reconnect and completes remaining articles", { timeout: 30000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    let droppedOnce = false;
    const cdp = await createMockCdpServer({
      kind: "weread",
      onArticles: ({ offset }) => ({
        ok: true,
        status: 200,
        json: offset === 0
          ? makeWeReadCatalogResponse([
              { reviewId: "rev_ws_1", title: "断线重连测试一" },
              { reviewId: "rev_ws_2", title: "断线重连测试二" },
            ])
          : { reviews: [] },
        textHead: "",
      }),
      onContent: ({ reviewId }) => {
        if (reviewId === "rev_ws_2" && !droppedOnce) {
          droppedOnce = true;
          cdp.replacePageTarget({ id: "page-2" });
          return "close_ws";
        }
        return {
          ok: true,
          status: 200,
          contentType: "text/html; charset=utf-8",
          text: makeWechatArticleHtml({ title: `文章 ${reviewId}` }),
        };
      },
    });
    t.after(() => cdp.close());

    const srv = await startIsolatedWebServer(ws, { wereadPort: cdp.port });
    t.after(() => srv.stop());

    const startRes = await fetch(`${srv.baseUrl}/api/run/weread-sync`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ rawText: TEST_ACCOUNTS.A.bookId, delaySec: 0 }),
    });
    assert.equal(startRes.status, 202);
    const { jobId } = await startRes.json();

    const { terminal } = await waitForJobTerminal(srv.baseUrl, jobId, { timeoutMs: 25000 });
    assert.equal(terminal?.event, "done");
    assert.equal(terminal.data.data.saved, 2, `Expected both articles saved after reconnect, got ${JSON.stringify(terminal.data.data)}`);
  });

  test("T1-R2-02: Target.targetCrashed invalidates target and reconnects cleanly without hijacking unrelated tab", { timeout: 30000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: { enabled: false, intervalMinutes: 60, delaySec: 1, lookbackPages: 1, maxPerCheck: 5 },
      accounts: [
        {
          id: TEST_ACCOUNTS.A.bookId,
          bookId: TEST_ACCOUNTS.A.bookId,
          biz: TEST_ACCOUNTS.A.biz,
          name: TEST_ACCOUNTS.A.name,
          enabled: true,
          lastStatus: "idle",
        },
      ],
    });

    let crashedOnce = false;
    const cdp = await createMockCdpServer({
      kind: "weread",
      initialTargets: [
        { id: "unrelated-1", type: "page", url: "https://example.com/", title: "Example", wsPath: "/devtools/page/unrelated-1" },
        { id: "page-1", type: "page", url: "https://weread.qq.com/", title: "微信读书", wsPath: "/devtools/page/page-1" },
      ],
      onArticles: () => {
        if (!crashedOnce) {
          crashedOnce = true;
          cdp.pushEvent("Target.targetCrashed", { targetId: "page-1", status: "crashed" }, "page-1");
          // Provide fresh page target on /json/list (keeping unrelated-1 first)
          cdp.state.targets = [
            { id: "unrelated-1", type: "page", url: "https://example.com/", title: "Example", wsPath: "/devtools/page/unrelated-1" },
            { id: "page-2", type: "page", url: "https://weread.qq.com/", title: "微信读书", wsPath: "/devtools/page/page-2" },
          ];
          return "hang";
        }
        return {
          ok: true,
          status: 200,
          json: makeWeReadCatalogResponse([{ reviewId: "rev_crash_1", title: "崩溃恢复文章" }]),
          textHead: "",
        };
      },
      onContent: () => ({
        ok: true,
        status: 200,
        contentType: "text/html; charset=utf-8",
        text: makeWechatArticleHtml({ title: "崩溃恢复文章" }),
      }),
    });
    t.after(() => cdp.close());

    const srv = await startIsolatedWebServer(ws, { wereadPort: cdp.port });
    t.after(() => srv.stop());

    const startRes = await fetch(`${srv.baseUrl}/api/run/subscriptions-sync`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ delaySec: 1 }),
    });
    assert.equal(startRes.status, 202);
    const { jobId } = await startRes.json();

    const { terminal } = await waitForJobTerminal(srv.baseUrl, jobId, { timeoutMs: 25000 });
    assert.equal(terminal?.event, "done");
    // Unrelated tab must never have received commands
    const unrelatedCmds = cdp.log.commands.filter((c) => c.targetId === "unrelated-1");
    assert.equal(unrelatedCmds.length, 0, "Unrelated https://example.com tab must never be hijacked");
    assert.equal(terminal.data.data.saved, 1);
  });

  test("T1-R2-03: Inspector.detached re-attaches cleanly on weread-inspect", { timeout: 30000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    let detachedOnce = false;
    const cdp = await createMockCdpServer({
      kind: "weread",
      onArticles: ({ offset }) => {
        if (offset === 0 && !detachedOnce) {
          detachedOnce = true;
          cdp.pushEvent("Inspector.detached", { reason: "target_closed" }, "page-1");
          cdp.replacePageTarget({ id: "page-2" });
          return "hang";
        }
        return {
          ok: true,
          status: 200,
          json: offset === 0 ? makeWeReadCatalogResponse([{ reviewId: "rev_det_1", title: "重附着目录测试" }]) : { reviews: [] },
          textHead: "",
        };
      },
    });
    t.after(() => cdp.close());

    const srv = await startIsolatedWebServer(ws, { wereadPort: cdp.port });
    t.after(() => srv.stop());

    const startRes = await fetch(`${srv.baseUrl}/api/run/weread-inspect`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ rawText: TEST_ACCOUNTS.A.bookId, maxPages: 1, delaySec: 0 }),
    });
    assert.equal(startRes.status, 202);
    const { jobId } = await startRes.json();

    const { terminal } = await waitForJobTerminal(srv.baseUrl, jobId, { timeoutMs: 25000 });
    assert.equal(terminal?.event, "done");
    assert.ok(terminal.data.data.articleCount >= 1, `Expected recovered catalog >= 1 article, got ${JSON.stringify(terminal.data.data)}`);
  });

  test("T1-R2-04: WeRead -2012 triggers wr_rt silent renewal via Page.reload and saves article", { timeout: 30000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    let contentCalls = 0;
    const cdp = await createMockCdpServer({
      kind: "weread",
      onReload: ({ state }) => {
        const skey = state.cookies.find((c) => c.name === "wr_skey");
        if (skey) {
          skey.value = "skey_renewed_002";
          skey.expires = Math.floor(Date.now() / 1000) + 7200;
        }
      },
      onArticles: ({ offset }) => ({
        ok: true,
        status: 200,
        json: offset === 0 ? makeWeReadCatalogResponse([{ reviewId: "rev_2012_ok", title: "续期成功文章" }]) : { reviews: [] },
        textHead: "",
      }),
      onContent: () => {
        contentCalls++;
        if (contentCalls === 1) {
          return {
            ok: false,
            status: 200,
            contentType: "application/json",
            text: JSON.stringify({ errCode: -2012, errMsg: "skey expired" }),
          };
        }
        return {
          ok: true,
          status: 200,
          contentType: "text/html; charset=utf-8",
          text: makeWechatArticleHtml({ title: "续期成功文章" }),
        };
      },
    });
    t.after(() => cdp.close());

    const srv = await startIsolatedWebServer(ws, { wereadPort: cdp.port });
    t.after(() => srv.stop());

    const startRes = await fetch(`${srv.baseUrl}/api/run/weread-sync`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ rawText: TEST_ACCOUNTS.A.bookId, delaySec: 0 }),
    });
    assert.equal(startRes.status, 202);
    const { jobId } = await startRes.json();

    const { terminal } = await waitForJobTerminal(srv.baseUrl, jobId, { timeoutMs: 25000 });
    assert.equal(terminal?.event, "done");
    assert.equal(terminal.data.data.saved, 1);
    assert.ok(cdp.log.reloads >= 1, "Expected Page.reload during silent wr_skey renewal");
    assert.equal(terminal.data.data.items[0].status, "saved");
  });

  test("T1-R2-05: WeRead -2012 with expired/missing wr_rt stops early with needs_login and zero reload loop", { timeout: 30000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: { enabled: false, intervalMinutes: 60, delaySec: 1, lookbackPages: 1, maxPerCheck: 5 },
      accounts: [
        {
          id: TEST_ACCOUNTS.A.bookId,
          bookId: TEST_ACCOUNTS.A.bookId,
          biz: TEST_ACCOUNTS.A.biz,
          name: TEST_ACCOUNTS.A.name,
          enabled: true,
          lastStatus: "idle",
        },
      ],
    });

    const future = Math.floor(Date.now() / 1000) + 7200;
    const cdp = await createMockCdpServer({
      kind: "weread",
      cookies: [
        { name: "wr_vid", value: "990001", domain: ".weread.qq.com", path: "/", expires: future },
        { name: "wr_skey", value: "skey_stale", domain: ".weread.qq.com", path: "/", expires: future },
        // wr_rt intentionally omitted (missing/expired)
      ],
      onArticles: () => ({
        ok: true,
        status: 200,
        json: { errCode: -2012, errMsg: "session expired" },
        textHead: "",
      }),
    });
    t.after(() => cdp.close());

    const srv = await startIsolatedWebServer(ws, { wereadPort: cdp.port });
    t.after(() => srv.stop());

    const startRes = await fetch(`${srv.baseUrl}/api/run/subscriptions-sync`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ delaySec: 1 }),
    });
    assert.equal(startRes.status, 202);
    const { jobId } = await startRes.json();

    const { terminal } = await waitForJobTerminal(srv.baseUrl, jobId, { timeoutMs: 25000 });
    assert.equal(terminal?.event, "done");
    assert.equal(terminal.data.data.needsLogin, true);
    assert.equal(terminal.data.data.stoppedEarly, true);
    assert.equal(cdp.log.reloads, 0, "Must NOT attempt Page.reload loop when wr_rt is missing");

    const subs = await ws.readSubscriptions();
    assert.equal(subs.accounts[0].lastStatus, "needs_login");
  });

  test("T1-R2-06: MP Admin ret=200003 with valid session cookies refreshes token via single reload", { timeout: 30000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    let searchCalls = 0;
    const mpCdp = await createMockCdpServer({
      kind: "mp-admin",
      onReload: ({ state }) => {
        state.pageState.token = "200002";
        state.pageState.href = "https://mp.weixin.qq.com/cgi-bin/home?t=home/index&lang=zh_CN&token=200002";
      },
      onSearchBiz: ({ query }) => {
        searchCalls++;
        if (searchCalls === 1) {
          return {
            ok: true,
            status: 200,
            json: { base_resp: { ret: 200003, err_msg: "invalid session" } },
          };
        }
        return {
          ok: true,
          status: 200,
          json: {
            base_resp: { ret: 0, err_msg: "ok" },
            total: 1,
            list: [{ fakeid: TEST_ACCOUNTS.A.biz, nickname: query, alias: "test_a", service_type: 1 }],
          },
        };
      },
    });
    t.after(() => mpCdp.close());

    const srv = await startIsolatedWebServer(ws, { mpAdminPort: mpCdp.port });
    t.after(() => srv.stop());

    const res = await fetch(`${srv.baseUrl}/api/mp-admin/search`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ query: TEST_ACCOUNTS.A.name }),
    });
    assert.equal(res.status, 200);
    const body = await res.json();
    assert.equal(body.ok, true);
    assert.equal(body.tokenRefreshed, true);
    assert.equal(mpCdp.log.reloads, 1);
    assert.equal(body.accounts[0].bookId, TEST_ACCOUNTS.A.bookId);
  });

  // --- R3: Compliant Anti-Bot Hygiene & Rate-Limit Pacing ---

  test("T1-R3-01: WeRead catalog -2041 (ErrorNeedVerify) stops immediately with zero retry", { timeout: 30000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: { enabled: true, intervalMinutes: 60, delaySec: 1, lookbackPages: 1, maxPerCheck: 5 },
      accounts: [
        {
          id: TEST_ACCOUNTS.A.bookId,
          bookId: TEST_ACCOUNTS.A.bookId,
          biz: TEST_ACCOUNTS.A.biz,
          name: TEST_ACCOUNTS.A.name,
          enabled: true,
          lastStatus: "idle",
        },
        {
          id: TEST_ACCOUNTS.B.bookId,
          bookId: TEST_ACCOUNTS.B.bookId,
          biz: TEST_ACCOUNTS.B.biz,
          name: TEST_ACCOUNTS.B.name,
          enabled: true,
          lastStatus: "idle",
        },
      ],
    });

    const cdp = await createMockCdpServer({
      kind: "weread",
      onArticles: () => ({
        ok: true,
        status: 200,
        json: { errCode: -2041, errMsg: "ErrorNeedVerify" },
        textHead: "",
      }),
    });
    t.after(() => cdp.close());

    const srv = await startIsolatedWebServer(ws, { wereadPort: cdp.port });
    t.after(() => srv.stop());

    const startRes = await fetch(`${srv.baseUrl}/api/run/subscriptions-sync`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ delaySec: 1 }),
    });
    assert.equal(startRes.status, 202);
    const { jobId } = await startRes.json();

    const { terminal } = await waitForJobTerminal(srv.baseUrl, jobId, { timeoutMs: 25000 });
    assert.equal(terminal?.event, "done");
    assert.equal(terminal.data.data.stoppedEarly, true);
    assert.equal(cdp.state.articlesCallCount, 1, "Must stop immediately on -2041 with zero retry or 2nd account call");

    const subs = await ws.readSubscriptions();
    assert.equal(subs.scheduler.enabled, false, "Unified -2041 auto-pause must disable scheduler");
  });

  test("T1-R3-02: WeRead content HTTP 200 环境异常 + secitptpage/verify stops immediately and is excluded from skipped_empty", { timeout: 30000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const cdp = await createMockCdpServer({
      kind: "weread",
      onArticles: ({ offset }) => ({
        ok: true,
        status: 200,
        json: offset === 0
          ? makeWeReadCatalogResponse([
              { reviewId: "rev_verify_1", title: "环境异常测试一" },
              { reviewId: "rev_verify_2", title: "环境异常测试二" },
            ])
          : { reviews: [] },
        textHead: "",
      }),
      onContent: () => ({
        ok: true,
        status: 200,
        contentType: "text/html; charset=utf-8",
        text: "<html><body><div>当前环境异常，完成验证后即可继续访问</div><a href='https://mp.weixin.qq.com/secitptpage/verify'>去验证</a></body></html>",
      }),
    });
    t.after(() => cdp.close());

    const srv = await startIsolatedWebServer(ws, { wereadPort: cdp.port });
    t.after(() => srv.stop());

    const startRes = await fetch(`${srv.baseUrl}/api/run/weread-sync`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ rawText: TEST_ACCOUNTS.A.bookId, delaySec: 0 }),
    });
    assert.equal(startRes.status, 202);
    const { jobId } = await startRes.json();

    const { terminal } = await waitForJobTerminal(srv.baseUrl, jobId, { timeoutMs: 25000 });
    assert.equal(terminal?.event, "done");
    assert.equal(terminal.data.data.stoppedEarly, true);
    assert.match(terminal.data.data.stopReason || "", /安全验证|环境异常|-2041/);
    assert.match(terminal.data.data.items[0]?.reason || "", /^weread_(verify_required|err_-2041)$/);
    assert.equal(cdp.state.contentCallCount, 1, "Must NOT retry verify_required");

    const idx = await ws.readIndex();
    const skippedEmpty = idx?.skipped_empty || [];
    assert.equal(skippedEmpty.length, 0, "verify_required must NEVER enter skipped_empty");
  });

  test("T1-R3-03: WeRead content HTTP 200 操作频繁，请稍后再试 cools down, retries once, and saves article", { timeout: 35000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    let contentCalls = 0;
    const cdp = await createMockCdpServer({
      kind: "weread",
      onArticles: ({ offset }) => ({
        ok: true,
        status: 200,
        json: offset === 0 ? makeWeReadCatalogResponse([{ reviewId: "rev_soft_2013", title: "软频控重试测试" }]) : { reviews: [] },
        textHead: "",
      }),
      onContent: () => {
        contentCalls++;
        if (contentCalls === 1) {
          return {
            ok: true,
            status: 200,
            contentType: "text/html; charset=utf-8",
            text: "<html><body><p>操作频繁，请稍后再试。</p></body></html>",
          };
        }
        return {
          ok: true,
          status: 200,
          contentType: "text/html; charset=utf-8",
          text: makeWechatArticleHtml({ title: "软频控重试测试" }),
        };
      },
    });
    t.after(() => cdp.close());

    const srv = await startIsolatedWebServer(ws, { wereadPort: cdp.port });
    t.after(() => srv.stop());

    const startRes = await fetch(`${srv.baseUrl}/api/run/weread-sync`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ rawText: TEST_ACCOUNTS.A.bookId, delaySec: 0 }),
    });
    assert.equal(startRes.status, 202);
    const { jobId } = await startRes.json();

    const { terminal } = await waitForJobTerminal(srv.baseUrl, jobId, { timeoutMs: 30000 });
    assert.equal(terminal?.event, "done");
    assert.equal(contentCalls, 2);
    assert.equal(terminal.data.data.saved, 1);
  });

  test("T1-R3-04: MP Admin ret=200013 (freq control) stops immediately with zero retry", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const mpCdp = await createMockCdpServer({
      kind: "mp-admin",
      onSearchBiz: () => ({
        ok: true,
        status: 200,
        json: { base_resp: { ret: 200013, err_msg: "freq control" } },
      }),
    });
    t.after(() => mpCdp.close());

    const srv = await startIsolatedWebServer(ws, { mpAdminPort: mpCdp.port });
    t.after(() => srv.stop());

    const res = await fetch(`${srv.baseUrl}/api/mp-admin/search`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ query: TEST_ACCOUNTS.A.name }),
    });
    assert.equal(res.status, 200);
    const body = await res.json();
    assert.equal(body.ok, false);
    assert.equal(body.rateLimited, true);
    assert.equal(body.errorKind, "rate_limit");
    assert.equal(mpCdp.state.searchBizCallCount, 1);
    assert.equal(mpCdp.log.reloads, 0);
  });

  test("T1-R3-05: Pre-seeded daily quota at limit stops CLI sync before network fetch", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const today = getTodayShanghaiDate();
    await ws.seedDailyQuota({
      date: today,
      contentFetches: 5,
      updatedAt: new Date().toISOString(),
    });

    const cdp = await createMockCdpServer({ kind: "weread" });
    t.after(() => cdp.close());

    const cli = await runIsolatedCli(
      ws,
      ["sync", TEST_ACCOUNTS.A.bookId, "--daily-limit", "5", "--json"],
      { wereadPort: cdp.port }
    );
    assert.equal(cli.code, 0, `CLI stderr: ${cli.stderr}`);
    const parsed = JSON.parse(cli.stdout);
    assert.equal(parsed.stoppedEarly, true);
    assert.equal(cdp.state.contentCallCount, 0, "Must stop before making any /web/mp/content call");
    const quotaAfter = await ws.readDailyQuota();
    assert.equal(quotaAfter.contentFetches, 5);
  });

  test("T1-R3-06: Browser launch args enforce scoped origins & anti-throttling without stealth flags, and politeDelayAbortable jitters", { timeout: 15000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const mod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const args = mod.buildCdpLaunchArgs({ port: 19223, profileDir: path.join(ws.dataDir, "weread-profile") });

    assert.ok(args.includes("--remote-allow-origins=http://127.0.0.1:19223"));
    assert.ok(args.includes("--remote-debugging-address=127.0.0.1"));
    assert.ok(args.includes("--disable-background-timer-throttling"));
    assert.ok(args.includes("--disable-renderer-backgrounding"));
    assert.ok(
      !args.some((a) => /AutomationControlled|webdriver|stealth|undetected/i.test(a)),
      "Must NEVER include stealth or anti-bot evasion flags"
    );

    const samples = [];
    for (let i = 0; i < 6; i++) {
      const t0 = performance.now();
      await mod.politeDelayAbortable(120);
      samples.push(Math.round(performance.now() - t0));
    }
    const min = Math.min(...samples);
    const max = Math.max(...samples);
    assert.ok(max > min, `Expected non-constant jittered delays, got [${samples.join(", ")}]`);
  });

  // --- R4: Compliance, Zero-Dep, Privacy & Server/CLI/MCP Interfaces ---

  test("T1-R4-01: Unified WeRead/CDP task lock rejects concurrent manual triggers with HTTP 409", { timeout: 30000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: { enabled: false, intervalMinutes: 60, delaySec: 1, lookbackPages: 1, maxPerCheck: 5 },
      accounts: [
        {
          id: TEST_ACCOUNTS.A.bookId,
          bookId: TEST_ACCOUNTS.A.bookId,
          biz: TEST_ACCOUNTS.A.biz,
          name: TEST_ACCOUNTS.A.name,
          enabled: true,
        },
      ],
    });

    const cdp = await createMockCdpServer({
      kind: "weread",
      onArticles: ({ offset }) => ({
        ok: true,
        status: 200,
        json: offset === 0 ? makeWeReadCatalogResponse([{ reviewId: "rev_lock_1", title: "锁测试文章" }]) : { reviews: [] },
        textHead: "",
      }),
      onContent: async () => {
        await sleep(2500);
        return {
          ok: true,
          status: 200,
          contentType: "text/html; charset=utf-8",
          text: makeWechatArticleHtml({ title: "锁测试文章" }),
        };
      },
    });
    t.after(() => cdp.close());

    const srv = await startIsolatedWebServer(ws, { wereadPort: cdp.port });
    t.after(() => srv.stop());

    const first = await fetch(`${srv.baseUrl}/api/run/weread-sync`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ rawText: TEST_ACCOUNTS.A.bookId, delaySec: 0 }),
    });
    assert.equal(first.status, 202);
    const { jobId } = await first.json();

    const dupSync = await fetch(`${srv.baseUrl}/api/run/weread-sync`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ rawText: TEST_ACCOUNTS.B.bookId }),
    });
    assert.equal(dupSync.status, 409, "Concurrent weread-sync must return 409 Conflict");
    const dupBody = await dupSync.json();
    assert.ok(dupBody.error && dupBody.activeTask, "409 payload must include { error, activeTask }");

    const dupSub = await fetch(`${srv.baseUrl}/api/run/subscriptions-sync`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({}),
    });
    assert.equal(dupSub.status, 409, "Concurrent subscriptions-sync during weread-sync must return 409 Conflict");

    await waitForJobTerminal(srv.baseUrl, jobId, { timeoutMs: 20000 });
  });

  test("T1-R4-02: GET /api/jobs/:id returns job snapshot and SSE /events emits frames + keepalive", { timeout: 35000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const cdp = await createMockCdpServer({
      kind: "weread",
      onArticles: ({ offset }) => ({
        ok: true,
        status: 200,
        json: offset === 0 ? makeWeReadCatalogResponse([{ reviewId: "rev_sse_1", title: "SSE保活测试" }]) : { reviews: [] },
        textHead: "",
      }),
      onContent: async () => {
        await sleep(16500);
        return {
          ok: true,
          status: 200,
          contentType: "text/html; charset=utf-8",
          text: makeWechatArticleHtml({ title: "SSE保活测试" }),
        };
      },
    });
    t.after(() => cdp.close());

    const srv = await startIsolatedWebServer(ws, { wereadPort: cdp.port });
    t.after(() => srv.stop());

    const startRes = await fetch(`${srv.baseUrl}/api/run/weread-sync`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ rawText: TEST_ACCOUNTS.A.bookId, delaySec: 0 }),
    });
    assert.equal(startRes.status, 202);
    const { jobId } = await startRes.json();

    const snapRes = await fetch(`${srv.baseUrl}/api/jobs/${jobId}`);
    assert.equal(snapRes.status, 200, "GET /api/jobs/:id must return 200");
    const snap = await snapRes.json();
    assert.equal(snap.id, jobId);
    assert.equal(snap.kind, "weread-sync");
    assert.equal(snap.status, "running");
    assert.ok(snap.startedAt, "Job snapshot must include startedAt");

    const { events, comments, terminal } = await waitForJobTerminal(srv.baseUrl, jobId, { timeoutMs: 28000 });
    assert.equal(terminal?.event, "done");
    assert.ok(events.some((e) => e.event === "log"), "Expected log event in SSE stream");
    assert.ok(
      comments.some((c) => /keepalive/i.test(c)),
      `Expected : keepalive comment on SSE stream, got comments: ${JSON.stringify(comments)}`
    );

    const doneSnapRes = await fetch(`${srv.baseUrl}/api/jobs/${jobId}`);
    assert.equal(doneSnapRes.status, 200);
    const doneSnap = await doneSnapRes.json();
    assert.equal(doneSnap.status, "done");
    assert.ok(doneSnap.finishedAt, "Completed job snapshot must include finishedAt");
  });

  test("T1-R4-03: mcp-server.mjs works in both stdio and --http modes", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    // 1. stdio mode
    const stdio = spawnIsolatedMcpStdio(ws);
    t.after(() => stdio.stop());

    const initStdio = await stdio.rpc({
      jsonrpc: "2.0",
      id: 1,
      method: "initialize",
      params: { protocolVersion: "2025-06-18", capabilities: {}, clientInfo: { name: "e2e", version: "1.0" } },
    });
    assert.equal(initStdio.result.serverInfo.version, "2.4.0");

    const listStdio = await stdio.rpc({ jsonrpc: "2.0", id: 2, method: "tools/list", params: {} });
    assert.ok(Array.isArray(listStdio.result.tools) && listStdio.result.tools.length >= 16);

    const callStdio = await stdio.rpc({
      jsonrpc: "2.0",
      id: 3,
      method: "tools/call",
      params: { name: "search_cleaned_articles", arguments: { output_dir: ws.outputDir, limit: 10 } },
    });
    assert.equal(callStdio.result.isError, false);
    await stdio.stop();

    // 2. --http mode
    const mcpHttp = await startIsolatedMcpHttpServer(ws);
    t.after(() => mcpHttp.stop());

    const healthRes = await fetch(`${mcpHttp.baseUrl}/health`);
    assert.equal(healthRes.status, 200);
    const healthJson = await healthRes.json();
    assert.equal(healthJson.status, "ok");

    const initHttp = await fetch(`${mcpHttp.baseUrl}/mcp`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        jsonrpc: "2.0",
        id: 10,
        method: "initialize",
        params: { protocolVersion: "2025-06-18", capabilities: {}, clientInfo: { name: "e2e", version: "1.0" } },
      }),
    });
    assert.equal(initHttp.status, 200);
    const sid = initHttp.headers.get("mcp-session-id");
    assert.ok(sid, "Expected Mcp-Session-Id header on initialize");

    const callHttp = await fetch(`${mcpHttp.baseUrl}/mcp`, {
      method: "POST",
      headers: { "Content-Type": "application/json", "Mcp-Session-Id": sid },
      body: JSON.stringify({
        jsonrpc: "2.0",
        id: 11,
        method: "tools/call",
        params: { name: "search_cleaned_articles", arguments: { output_dir: ws.outputDir } },
      }),
    });
    assert.equal(callHttp.status, 200);
    const callBody = await callHttp.json();
    assert.equal(callBody.result.isError, false);
  });

  test("T1-R4-04: cli.mjs doctor, sub-add, sub-list, and index write solely inside isolated sandbox", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const cdp = await createMockCdpServer({
      kind: "weread",
      onArticles: () => ({
        ok: true,
        status: 200,
        json: makeWeReadCatalogResponse([{ reviewId: "rev_cli_1", title: "CLI测试文章" }]),
        textHead: "",
      }),
    });
    t.after(() => cdp.close());

    const doc = await runIsolatedCli(ws, ["doctor", "--json"], { wereadPort: cdp.port });
    assert.equal(doc.code, 0, doc.stderr);
    const docJson = JSON.parse(doc.stdout);
    assert.ok("weread" in docJson && "mpAdminSearch" in docJson);

    const add = await runIsolatedCli(ws, ["sub-add", TEST_ACCOUNTS.A.bookId, "--json"], { wereadPort: cdp.port });
    assert.equal(add.code, 0, add.stderr);
    const addJson = JSON.parse(add.stdout);
    assert.equal(addJson.added.length, 1);

    const list = await runIsolatedCli(ws, ["sub-list", "--json"], { wereadPort: cdp.port });
    assert.equal(list.code, 0, list.stderr);
    const listJson = JSON.parse(list.stdout);
    assert.equal(listJson.accounts[0].bookId, TEST_ACCOUNTS.A.bookId);

    const idx = await runIsolatedCli(ws, ["index", "--json"], { wereadPort: cdp.port });
    assert.equal(idx.code, 0, idx.stderr);
    const idxJson = JSON.parse(idx.stdout);
    assert.equal(path.resolve(idxJson.outputDir), path.resolve(ws.outputDir));
  });

  test("T1-R4-05: Zero external dependencies and zero personal paths/IDs/bypass logic in tracked sources", { timeout: 20000 }, async () => {
    const pkg = JSON.parse(await fs.readFile(path.join(PROJECT_ROOT, "package.json"), "utf8"));
    assert.equal(pkg.dependencies, undefined, "package.json must have zero dependencies");
    assert.equal(pkg.devDependencies, undefined, "package.json must have zero devDependencies");

    // Scan tracked source, test, public, and script files (excluding data/, node_modules/, dist/, .git/)
    const filesToScan = [];
    async function walk(dir) {
      const entries = await fs.readdir(dir, { withFileTypes: true });
      for (const e of entries) {
        if (["data", "node_modules", "dist", ".git", "公众号清洗归档"].includes(e.name)) continue;
        const full = path.join(dir, e.name);
        if (e.isDirectory()) await walk(full);
        else if (/\.(mjs|js|html|css|json|ps1|md)$/i.test(e.name)) filesToScan.push(full);
      }
    }
    await walk(PROJECT_ROOT);

    const leakPattern = new RegExp(
      [
        "[A-Z]:(?:[/\\\\]{1,2})Users(?:[/\\\\]{1,2})",
        ["", "Users", ""].join("/"),
        ["", "home", ""].join("/"),
      ].join("|"),
      "i"
    );
    const wxidPattern = new RegExp(["wxid", "[a-z0-9_-]+"].join("_"), "i");
    const mpWxsPattern = new RegExp(["MP", "WXS", "(\\d+)"].join("_"), "g");
    const e2eAllowedMpWxs = new Set([
      "MP_WXS_1234567890",
      "MP_WXS_0000000001",
      "MP_WXS_0000000002",
    ]);
    const repoAllowedMpWxs = new Set([
      ...e2eAllowedMpWxs,
      ["MP", "WXS", "123456"].join("_"),
      ["MP", "WXS", "12345678"].join("_"),
    ]);
    const bypassPattern = new RegExp(["solve" + "Captcha", "bypass" + "Captcha", "2cap" + "tcha", "anti" + "captcha", "puppeteer-extra-plugin-" + "stealth"].join("|"), "i");
    for (const file of filesToScan) {
      const text = await fs.readFile(file, "utf8");
      const rel = path.relative(PROJECT_ROOT, file);
      assert.ok(!leakPattern.test(text), `Personal local path leak found in ${rel}`);
      assert.ok(!wxidPattern.test(text), `Personal wxid leak found in ${rel}`);
      assert.ok(!bypassPattern.test(text), `Anti-bot bypass pattern found in ${rel}`);
      const allowlist = rel.startsWith(`test${path.sep}e2e${path.sep}`) ? e2eAllowedMpWxs : repoAllowedMpWxs;
      for (const m of text.matchAll(mpWxsPattern)) {
        assert.ok(allowlist.has(m[0]), `Unexpected non-allowlisted ${m[0]} ID found in ${rel}`);
      }
    }
  });

  test("T1-R4-06: Multi-channel webhook digest push delivers to mock WeCom/Feishu/DingTalk/custom and writes 00_每日订阅日报.md", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const nowIso = new Date().toISOString();
    const today = getTodayShanghaiDate();
    await ws.seedIndex({
      version: "2.1",
      updated_at: nowIso,
      articles: [
        {
          title: "日报汇总测试文章",
          account: TEST_ACCOUNTS.A.name,
          date: today,
          published_at: `${today} 08:30`,
          source_url: "https://mp.weixin.qq.com/s/SYNTH_DIGEST_1",
          source_channel: "weread",
          article_key: "key_digest_1",
          biz: TEST_ACCOUNTS.A.biz,
          weread_book_id: TEST_ACCOUNTS.A.bookId,
          review_id: "rev_digest_1",
          word_count: 520,
          read_num: 1500,
          content_sha256: "abc123",
          relative_path: `${TEST_ACCOUNTS.A.name}/${today}_日报汇总测试文章.md`,
          fetched_at: nowIso,
        },
      ],
      skipped_empty: [],
    });

    const mockHttp = await createMockHttpServer();
    t.after(() => mockHttp.close());

    await ws.seedPushConfig({
      version: "1.0",
      settings: {
        pushOnNewArticles: false,
        dailyDigestEnabled: false,
        syncBeforeDigest: false,
        lookbackHours: 24,
      },
      channels: [
        { id: "ch_wecom", name: "企微测试", type: "wecom", enabled: true, webhookUrl: `${mockHttp.baseUrl}/wecom` },
        { id: "ch_feishu", name: "飞书测试", type: "feishu", enabled: true, webhookUrl: `${mockHttp.baseUrl}/feishu`, secret: "fs_sec" },
        { id: "ch_ding", name: "钉钉测试", type: "dingtalk", enabled: true, webhookUrl: `${mockHttp.baseUrl}/dingtalk`, secret: "SECtest" },
        { id: "ch_custom", name: "自定义测试", type: "custom_webhook", enabled: true, webhookUrl: `${mockHttp.baseUrl}/custom` },
      ],
      history: [],
    });

    const srv = await startIsolatedWebServer(ws);
    t.after(() => srv.stop());

    const res = await fetch(`${srv.baseUrl}/api/push/send-digest`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ syncFirst: false }),
    });
    assert.equal(res.status, 200);
    const body = await res.json();
    assert.equal(body.ok, true);
    assert.equal(body.sent, 4);
    assert.equal(body.failed, 0);

    assert.ok(mockHttp.requests.some((r) => r.pathname === "/wecom" && r.json?.msgtype === "markdown"));
    assert.ok(mockHttp.requests.some((r) => r.pathname === "/feishu" && r.json?.msg_type === "interactive" && r.json?.sign));
    assert.ok(mockHttp.requests.some((r) => r.pathname === "/dingtalk" && r.searchParams.get("sign")));
    assert.ok(mockHttp.requests.some((r) => r.pathname === "/custom" && r.json?.articleCount === 1));

    const digestFile = await fs.readFile(path.join(ws.outputDir, "00_每日订阅日报.md"), "utf8");
    assert.ok(digestFile.includes("日报汇总测试文章"));

    const cfg = await ws.readPushConfig();
    assert.ok(cfg.channels.every((c) => c.lastStatus === "ok"));
  });
});
