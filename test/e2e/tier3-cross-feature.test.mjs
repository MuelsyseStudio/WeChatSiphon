import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import path from "node:path";
import { describe, test } from "node:test";
import {
  TEST_ACCOUNTS,
  buildIsolatedEnv,
  createIsolatedWorkspace,
  createMockCdpServer,
  createMockHttpServer,
  getTodayShanghaiDate,
  makeWeReadCatalogResponse,
  makeWechatArticleHtml,
  readSseEvents,
  runIsolatedCli,
  sleep,
  startIsolatedWebServer,
  terminateChildTree,
  waitForJobTerminal,
} from "./helpers.mjs";

describe("Tier 3: Cross-Feature Pairwise Combinations", { concurrency: 3 }, () => {
  test("T3-01: Active weread-sync + rapid /api/state polling + mid-job SSE drop & GET /api/jobs/:id re-attach", { timeout: 35000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const cdp = await createMockCdpServer({
      kind: "weread",
      onArticles: ({ offset }) => ({
        ok: true,
        status: 200,
        json: offset === 0
          ? makeWeReadCatalogResponse([
              { reviewId: "rev_t3_1", title: "并发组合测试一" },
              { reviewId: "rev_t3_2", title: "并发组合测试二" },
              { reviewId: "rev_t3_3", title: "并发组合测试三" },
            ])
          : { reviews: [] },
        textHead: "",
      }),
      onContent: async ({ reviewId }) => {
        await sleep(800);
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

    // 1. Connect SSE, read initial events, then abort stream mid-job
    const dropAc = new AbortController();
    const firstSse = readSseEvents(`${srv.baseUrl}/api/jobs/${jobId}/events`, {
      stopOnTypes: ["done", "error_event"],
      timeoutMs: 10000,
      signal: dropAc.signal,
    }).catch(() => ({ events: [], comments: [] }));

    // 2. Simultaneously poll GET /api/state every 180ms (must not deadlock or reload CDP)
    const stateResults = [];
    for (let i = 0; i < 6; i++) {
      const sr = await fetch(`${srv.baseUrl}/api/state`);
      assert.equal(sr.status, 200);
      stateResults.push(await sr.json());
      if (i === 2) dropAc.abort();
      await sleep(180);
    }
    await firstSse;

    // 3. Query GET /api/jobs/:id and re-attach SSE stream
    const jobRes = await fetch(`${srv.baseUrl}/api/jobs/${jobId}`);
    assert.equal(jobRes.status, 200);
    const snap = await jobRes.json();
    assert.equal(snap.id, jobId);

    const { events, terminal } = await waitForJobTerminal(srv.baseUrl, jobId, { timeoutMs: 25000 });
    assert.equal(terminal?.event, "done");
    assert.equal(terminal.data.data.saved, 3);
    assert.ok(events.length >= 2, "Re-attached SSE should replay history and reach done");
    assert.equal(cdp.log.reloads, 0, "/api/state polling during active job must be non-intrusive (no reload)");
  });

  test("T3-02: Daily digest syncBeforeDigest (-2041) stops immediately, disables scheduler, persists cooldown", { timeout: 30000 }, async (t) => {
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
        },
        {
          id: TEST_ACCOUNTS.B.bookId,
          bookId: TEST_ACCOUNTS.B.bookId,
          biz: TEST_ACCOUNTS.B.biz,
          name: TEST_ACCOUNTS.B.name,
          enabled: true,
        },
      ],
    });

    const mockHttp = await createMockHttpServer();
    t.after(() => mockHttp.close());

    await ws.seedPushConfig({
      version: "1.0",
      settings: {
        pushOnNewArticles: false,
        dailyDigestEnabled: false,
        syncBeforeDigest: true,
        lookbackHours: 24,
      },
      channels: [
        { id: "ch_t302", name: "T302", type: "custom_webhook", enabled: true, webhookUrl: `${mockHttp.baseUrl}/custom` },
      ],
      history: [],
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

    const res = await fetch(`${srv.baseUrl}/api/push/send-digest`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ syncFirst: true }),
    });
    assert.equal(res.status, 200);
    const body = await res.json();
    assert.equal(body.syncResult.stoppedEarly, true);
    assert.equal(cdp.state.articlesCallCount, 1, "Must stop immediately on -2041 without checking 2nd account");

    const subs = await ws.readSubscriptions();
    assert.equal(subs.scheduler.enabled, false, "Unified -2041 auto-pause must disable scheduler even in digest_preflight");
    assert.ok(subs.accounts[0].cooldownUntil || subs.scheduler.cooldownUntil, "Cooldown timestamp should be persisted");
  });

  test("T3-03: 4-article sync hits -2012 renewal on article 2 and daily quota limit on article 4, flushing all 3", { timeout: 35000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    // 6 seeded + art1 (1) + art2 (-2012 + post-renewal retry = 2) + art3 (1) = 10/10, stopping before art4
    await ws.seedDailyQuota({
      date: getTodayShanghaiDate(),
      contentFetches: 6,
      updatedAt: new Date().toISOString(),
    });

    let art2Attempts = 0;
    const cdp = await createMockCdpServer({
      kind: "weread",
      onReload: ({ state }) => {
        const skey = state.cookies.find((c) => c.name === "wr_skey");
        if (skey) {
          skey.value = "skey_t303_renewed";
          skey.expires = Math.floor(Date.now() / 1000) + 7200;
        }
      },
      onArticles: ({ offset }) => ({
        ok: true,
        status: 200,
        json: offset === 0
          ? makeWeReadCatalogResponse([
              { reviewId: "rev_q_1", title: "配额联动1" },
              { reviewId: "rev_q_2", title: "配额联动2" },
              { reviewId: "rev_q_3", title: "配额联动3" },
              { reviewId: "rev_q_4", title: "配额联动4" },
            ])
          : { reviews: [] },
        textHead: "",
      }),
      onContent: ({ reviewId }) => {
        if (reviewId === "rev_q_2") {
          art2Attempts++;
          if (art2Attempts === 1) {
            return { ok: true, status: 200, contentType: "application/json", text: JSON.stringify({ errCode: -2012 }) };
          }
        }
        return {
          ok: true,
          status: 200,
          contentType: "text/html; charset=utf-8",
          text: makeWechatArticleHtml({ title: `配额联动 ${reviewId}` }),
        };
      },
    });
    t.after(() => cdp.close());

    const srv = await startIsolatedWebServer(ws, { wereadPort: cdp.port });
    t.after(() => srv.stop());

    const startRes = await fetch(`${srv.baseUrl}/api/run/weread-sync`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ rawText: TEST_ACCOUNTS.A.bookId, dailyLimit: 10, delaySec: 0 }),
    });
    assert.equal(startRes.status, 202);
    const { jobId } = await startRes.json();

    const { events, terminal } = await waitForJobTerminal(srv.baseUrl, jobId, { timeoutMs: 30000 });
    assert.equal(terminal?.event, "done");
    const summary = terminal.data.data;
    assert.equal(summary.saved, 3, `Expected 3 saved, got ${JSON.stringify(summary)}`);
    assert.equal(summary.stoppedEarly, true);
    assert.match(summary.stopReason, /10\/10|上限/);
    assert.ok(cdp.log.reloads >= 1);
    assert.ok(events.some((e) => e.event === "progress" && /续期/.test(e.data?.data?.message || "")));

    const idx = await ws.readIndex();
    assert.equal(idx.articles.length, 3);
    const quota = await ws.readDailyQuota();
    assert.equal(quota.contentFetches, 10);
  });

  test("T3-04: 2-account subscription check survives 25s hang + WS disconnect on account A and syncs account B", { timeout: 60000 }, async (t) => {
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
        {
          id: TEST_ACCOUNTS.B.bookId,
          bookId: TEST_ACCOUNTS.B.bookId,
          biz: TEST_ACCOUNTS.B.biz,
          name: TEST_ACCOUNTS.B.name,
          enabled: true,
        },
      ],
    });

    const cdp = await createMockCdpServer({
      kind: "weread",
      onPing: ({ targetId }) => (targetId === "page-1" ? "hang" : undefined),
      onArticles: ({ bookId, offset }) => {
        if (bookId === TEST_ACCOUNTS.A.bookId) {
          // Hang AND make ping fail on 1st target ("page-1"), then provide fresh page target for reconnect
          cdp.replacePageTarget({ id: "page-recovered" });
          return "hang";
        }
        return {
          ok: true,
          status: 200,
          json: offset === 0 ? makeWeReadCatalogResponse([{ reviewId: "rev_b_ok", account: TEST_ACCOUNTS.B.name, title: "B号正常新文" }]) : { reviews: [] },
          textHead: "",
        };
      },
      onContent: () => ({
        ok: true,
        status: 200,
        contentType: "text/html; charset=utf-8",
        text: makeWechatArticleHtml({ title: "B号正常新文", account: TEST_ACCOUNTS.B.name }),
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

    const { terminal } = await waitForJobTerminal(srv.baseUrl, jobId, { timeoutMs: 50000 });
    assert.equal(terminal?.event, "done");
    assert.equal(terminal.data.data.saved, 1);

    const subs = await ws.readSubscriptions();
    const accA = subs.accounts.find((a) => a.bookId === TEST_ACCOUNTS.A.bookId);
    const accB = subs.accounts.find((a) => a.bookId === TEST_ACCOUNTS.B.bookId);
    assert.equal(accA.lastStatus, "error");
    assert.ok(accA.lastError);
    assert.equal(accB.lastStatus, "updated");
    assert.equal(accB.lastRunAdded, 1);
  });

  test("T3-05: cli.mjs sub-add + sub-sync resolves account via MP Admin searchbiz (200003 reload) then syncs article", { timeout: 35000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    let mpSearchCalls = 0;
    const mpCdp = await createMockCdpServer({
      kind: "mp-admin",
      onReload: ({ state }) => {
        state.pageState.token = "200099";
        state.pageState.href = "https://mp.weixin.qq.com/cgi-bin/home?t=home/index&lang=zh_CN&token=200099";
      },
      onSearchBiz: ({ query }) => {
        mpSearchCalls++;
        if (mpSearchCalls === 1) {
          return { ok: true, status: 200, json: { base_resp: { ret: 200003, err_msg: "expired" } } };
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

    const wrCdp = await createMockCdpServer({
      kind: "weread",
      onArticles: ({ offset }) => ({
        ok: true,
        status: 200,
        json: offset === 0 ? makeWeReadCatalogResponse([{ reviewId: "rev_t305", account: TEST_ACCOUNTS.A.name, title: "CLI搜号订阅文章" }]) : { reviews: [] },
        textHead: "",
      }),
      onContent: () => ({
        ok: true,
        status: 200,
        contentType: "text/html; charset=utf-8",
        text: makeWechatArticleHtml({ title: "CLI搜号订阅文章", account: TEST_ACCOUNTS.A.name }),
      }),
    });
    t.after(() => wrCdp.close());

    const addCli = await runIsolatedCli(ws, ["sub-add", TEST_ACCOUNTS.A.name, "--json"], {
      wereadPort: wrCdp.port,
      mpAdminPort: mpCdp.port,
    });
    assert.equal(addCli.code, 0, addCli.stderr);
    const addJson = JSON.parse(addCli.stdout);
    assert.equal(addJson.added[0].bookId, TEST_ACCOUNTS.A.bookId);
    assert.equal(mpCdp.log.reloads, 1);

    const savedAccounts = await ws.readWeReadAccounts();
    assert.ok(savedAccounts.some((a) => a.bookId === TEST_ACCOUNTS.A.bookId));

    const syncCli = await runIsolatedCli(ws, ["sub-sync", "--delay", "0", "--json"], {
      wereadPort: wrCdp.port,
      mpAdminPort: mpCdp.port,
    });
    assert.equal(syncCli.code, 0, syncCli.stderr);
    const syncJson = JSON.parse(syncCli.stdout);
    assert.equal(syncJson.saved, 1);
  });

  test("T3-06: cli.mjs sub-watch --interval 5 hitting -2041 persists scheduler.enabled=false + cooldown without spin-loop", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: { enabled: true, intervalMinutes: 5, delaySec: 1, lookbackPages: 1, maxPerCheck: 5 },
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
      onArticles: () => ({
        ok: true,
        status: 200,
        json: { errCode: -2041, errMsg: "ErrorNeedVerify" },
        textHead: "",
      }),
    });
    t.after(() => cdp.close());

    const child = spawn(process.execPath, [path.join(ws.rootDir, "cli.mjs"), "sub-watch", "--interval", "5"], {
      cwd: ws.rootDir,
      env: await buildIsolatedEnv(ws, { wereadPort: cdp.port }),
      stdio: ["ignore", "pipe", "pipe"],
      windowsHide: true,
    });
    ws.deferCleanup(() => terminateChildTree(child));

    let stdout = "";
    let stderr = "";
    child.stdout.on("data", (d) => {
      stdout += d.toString("utf8");
    });
    child.stderr.on("data", (d) => {
      stderr += d.toString("utf8");
    });

    // Wait for first loop iteration + bounded polling (up to 5000ms) for scheduler auto-pause & stdout log
    const deadline = Date.now() + 8000;
    while (cdp.state.articlesCallCount === 0 && Date.now() < deadline) {
      await sleep(100);
    }
    const pollDeadline = Date.now() + 5000;
    let subs = null;
    while (Date.now() < pollDeadline) {
      subs = await ws.readSubscriptions();
      if (subs?.scheduler?.enabled === false && /-2041|安全校验|暂停/.test(stdout)) {
        break;
      }
      await sleep(150);
    }
    // Brief settle window to confirm no spin-loop retries
    await sleep(400);

    assert.equal(cdp.state.articlesCallCount, 1, "sub-watch must NOT spin-loop on -2041");
    assert.ok(!/Unhandled|TypeError|ReferenceError/i.test(stderr), `Unexpected stderr crash: ${stderr}`);
    assert.match(stdout, /-2041|安全校验|暂停/);

    subs = await ws.readSubscriptions();
    assert.equal(subs.scheduler.enabled, false);
    assert.ok(subs.accounts[0].cooldownUntil || subs.scheduler.cooldownUntil, "Cooldown should be persisted");
  });
});
