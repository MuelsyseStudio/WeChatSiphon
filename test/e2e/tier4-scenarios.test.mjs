import assert from "node:assert/strict";
import fs from "node:fs/promises";
import path from "node:path";
import { describe, test } from "node:test";
import {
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
  startIsolatedWebServer,
  waitForJobTerminal,
} from "./helpers.mjs";

describe("Tier 4: Real-World Application Scenarios", { concurrency: 3 }, () => {
  test("T4-01: Full isolated web-server startup + 2-account subscription sync + YAML/index.json/00_文章索引.md verification", { timeout: 45000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const cdp = await createMockCdpServer({
      kind: "weread",
      onArticles: ({ bookId, offset }) => {
        if (offset > 0) return { ok: true, status: 200, json: { reviews: [] }, textHead: "" };
        if (bookId === TEST_ACCOUNTS.A.bookId) {
          return {
            ok: true,
            status: 200,
            json: makeWeReadCatalogResponse([
              { reviewId: "rev_t401_a1", account: TEST_ACCOUNTS.A.name, title: "A号深度研报1" },
              { reviewId: "rev_t401_a2", account: TEST_ACCOUNTS.A.name, title: "A号深度研报2" },
            ]),
            textHead: "",
          };
        }
        return {
          ok: true,
          status: 200,
          json: makeWeReadCatalogResponse([
            { reviewId: "rev_t401_b1", account: TEST_ACCOUNTS.B.name, title: "B号深度研报1" },
            { reviewId: "rev_t401_b2", account: TEST_ACCOUNTS.B.name, title: "B号深度研报2" },
          ]),
          textHead: "",
        };
      },
      onContent: ({ reviewId }) => {
        const account = reviewId.includes("_a") ? TEST_ACCOUNTS.A.name : TEST_ACCOUNTS.B.name;
        return {
          ok: true,
          status: 200,
          contentType: "text/html; charset=utf-8",
          text: makeWechatArticleHtml({ title: `文章_${reviewId}`, account }),
        };
      },
    });
    t.after(() => cdp.close());

    const srv = await startIsolatedWebServer(ws, { wereadPort: cdp.port });
    t.after(() => srv.stop());

    const addA = await fetch(`${srv.baseUrl}/api/subscriptions/add`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ inputs: [TEST_ACCOUNTS.A.bookId], nameHint: TEST_ACCOUNTS.A.name }),
    });
    assert.equal(addA.status, 200);

    const addB = await fetch(`${srv.baseUrl}/api/subscriptions/add`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ inputs: [TEST_ACCOUNTS.B.bookId], nameHint: TEST_ACCOUNTS.B.name }),
    });
    assert.equal(addB.status, 200);

    const syncRes = await fetch(`${srv.baseUrl}/api/run/subscriptions-sync`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ delaySec: 1 }),
    });
    assert.equal(syncRes.status, 202);
    const { jobId } = await syncRes.json();

    const { terminal } = await waitForJobTerminal(srv.baseUrl, jobId, { timeoutMs: 35000 });
    assert.equal(terminal?.event, "done");
    assert.equal(terminal.data.data.saved, 4);

    const artRes = await fetch(`${srv.baseUrl}/api/articles`);
    assert.equal(artRes.status, 200);
    const artJson = await artRes.json();
    assert.equal(artJson.total, 4);

    const idx = await ws.readIndex();
    assert.equal(idx.version, "2.1");
    assert.equal(idx.articles.length, 4);

    for (const art of idx.articles) {
      const mdPath = path.join(ws.outputDir, art.relative_path);
      const md = await fs.readFile(mdPath, "utf8");
      assert.ok(md.startsWith("---\n"), `Expected YAML frontmatter in ${art.relative_path}`);
      assert.ok(md.includes('evidence_level: "C"'));
      assert.ok(md.includes('source_type: "wechat_weread_article"'));
      assert.ok(!md.includes("预览时标签不可点"), "WeChat footer noise must be cleaned");
    }

    const indexMd = await fs.readFile(path.join(ws.outputDir, "00_文章索引.md"), "utf8");
    assert.ok(indexMd.includes("A号深度研报1") && indexMd.includes("B号深度研报2"));
  });

  test("T4-02: Multi-account subscription sync survives >25s Runtime.evaluate hang on account A and completes account B", { timeout: 60000 }, async (t) => {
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
      onArticles: ({ bookId, offset }) => {
        if (bookId === TEST_ACCOUNTS.A.bookId) {
          return "hang";
        }
        return {
          ok: true,
          status: 200,
          json: offset === 0 ? makeWeReadCatalogResponse([{ reviewId: "rev_t402_b1", account: TEST_ACCOUNTS.B.name, title: "B号恢复文章" }]) : { reviews: [] },
          textHead: "",
        };
      },
      onContent: () => ({
        ok: true,
        status: 200,
        contentType: "text/html; charset=utf-8",
        text: makeWechatArticleHtml({ title: "B号恢复文章", account: TEST_ACCOUNTS.B.name }),
      }),
    });
    t.after(() => cdp.close());

    const srv = await startIsolatedWebServer(ws, { wereadPort: cdp.port });
    t.after(() => srv.stop());

    const syncRes = await fetch(`${srv.baseUrl}/api/run/subscriptions-sync`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ delaySec: 1 }),
    });
    assert.equal(syncRes.status, 202);
    const { jobId } = await syncRes.json();

    const { terminal } = await waitForJobTerminal(srv.baseUrl, jobId, { timeoutMs: 50000 });
    assert.equal(terminal?.event, "done");
    assert.ok(cdp.log.terminations >= 1);
    assert.equal(terminal.data.data.saved, 1);

    const subs = await ws.readSubscriptions();
    const accA = subs.accounts.find((a) => a.bookId === TEST_ACCOUNTS.A.bookId);
    const accB = subs.accounts.find((a) => a.bookId === TEST_ACCOUNTS.B.bookId);
    assert.equal(accA.lastStatus, "error");
    assert.equal(accB.lastStatus, "updated");
    assert.equal(accB.lastRunAdded, 1);

    const idx = await ws.readIndex();
    assert.equal(idx.articles.length, 1);
    assert.equal(idx.articles[0].account, TEST_ACCOUNTS.B.name);
  });

  test("T4-03: Mid-batch 4-article WeRead sync survives WS drop, -2012 wr_skey renewal, and transient status:0 with quota=6 and zero duplicates on re-run", { timeout: 45000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    let droppedArt2 = false;
    let art3Calls = 0;
    let art4Calls = 0;
    const cdp = await createMockCdpServer({
      kind: "weread",
      onReload: ({ state }) => {
        const skey = state.cookies.find((c) => c.name === "wr_skey");
        if (skey) {
          skey.value = "skey_t403_renewed";
          skey.expires = Math.floor(Date.now() / 1000) + 7200;
        }
      },
      onArticles: ({ offset }) => ({
        ok: true,
        status: 200,
        json: offset === 0
          ? makeWeReadCatalogResponse([
              { reviewId: "rev_t403_1", title: "全链路样本1" },
              { reviewId: "rev_t403_2", title: "全链路样本2" },
              { reviewId: "rev_t403_3", title: "全链路样本3" },
              { reviewId: "rev_t403_4", title: "全链路样本4" },
            ])
          : { reviews: [] },
        textHead: "",
      }),
      onContent: ({ reviewId }) => {
        if (reviewId === "rev_t403_2" && !droppedArt2) {
          droppedArt2 = true;
          cdp.replacePageTarget({ id: "page-t403-2" });
          return "close_ws";
        }
        if (reviewId === "rev_t403_3") {
          art3Calls++;
          if (art3Calls === 1) {
            return { ok: true, status: 200, contentType: "application/json", text: JSON.stringify({ errCode: -2012 }) };
          }
        }
        if (reviewId === "rev_t403_4") {
          art4Calls++;
          if (art4Calls === 1) {
            return { ok: false, status: 0, error: "TypeError: Failed to fetch (ERR_CONNECTION_CLOSED)" };
          }
        }
        return {
          ok: true,
          status: 200,
          contentType: "text/html; charset=utf-8",
          text: makeWechatArticleHtml({ title: `样本_${reviewId}` }),
        };
      },
    });
    t.after(() => cdp.close());

    const srv = await startIsolatedWebServer(ws, { wereadPort: cdp.port });
    t.after(() => srv.stop());

    const run1 = await fetch(`${srv.baseUrl}/api/run/weread-sync`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ rawText: TEST_ACCOUNTS.A.bookId, delaySec: 0 }),
    });
    assert.equal(run1.status, 202);
    const job1 = (await run1.json()).jobId;
    const done1 = await waitForJobTerminal(srv.baseUrl, job1, { timeoutMs: 35000 });
    assert.equal(done1.terminal.data.data.saved, 4);

    const snap = await (await fetch(`${srv.baseUrl}/api/jobs/${job1}`)).json();
    assert.equal(snap.status, "done");

    const idx = await ws.readIndex();
    assert.equal(idx.articles.length, 4);
    const quota = await ws.readDailyQuota();
    // 4 articles + 1 countable -2012 post-renewal retry (rev_t403_3) + 1 countable ERR_CONNECTION_CLOSED retry (rev_t403_4) = 6 countable /web/mp/content attempts
    assert.equal(quota.contentFetches, 6);

    // Re-run must deduplicate cleanly with zero additional content fetches
    const callsBeforeRerun = cdp.state.contentCallCount;
    const run2 = await fetch(`${srv.baseUrl}/api/run/weread-sync`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ rawText: TEST_ACCOUNTS.A.bookId, delaySec: 0 }),
    });
    const job2 = (await run2.json()).jobId;
    const done2 = await waitForJobTerminal(srv.baseUrl, job2, { timeoutMs: 20000 });
    assert.equal(done2.terminal.data.data.saved, 0);
    assert.equal(done2.terminal.data.data.skipped, 4);
    assert.equal(cdp.state.contentCallCount, callsBeforeRerun);
  });

  test("T4-04: Scheduled daily digest hitting HTTP 200 环境异常 (-2041) pauses scheduler, persists cooldown, and delivers existing archive digest", { timeout: 90000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const today = getTodayShanghaiDate();
    const nowIso = new Date().toISOString();
    await ws.seedIndex({
      version: "2.1",
      updated_at: nowIso,
      articles: [
        {
          title: "已归档历史日报文章",
          account: TEST_ACCOUNTS.A.name,
          date: today,
          published_at: `${today} 07:00`,
          source_url: "https://mp.weixin.qq.com/s/SYNTH_T404",
          source_channel: "weread",
          article_key: "key_t404",
          biz: TEST_ACCOUNTS.A.biz,
          weread_book_id: TEST_ACCOUNTS.A.bookId,
          review_id: "rev_t404_old",
          word_count: 420,
          content_sha256: "hash404",
          relative_path: `${TEST_ACCOUNTS.A.name}/${today}_已归档历史日报文章.md`,
          fetched_at: nowIso,
        },
      ],
      skipped_empty: [],
    });

    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: { enabled: true, intervalMinutes: 30, delaySec: 1, lookbackPages: 1, maxPerCheck: 5 },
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

    const mockHttp = await createMockHttpServer();
    t.after(() => mockHttp.close());

    await ws.seedPushConfig({
      version: "1.0",
      settings: {
        pushOnNewArticles: false,
        dailyDigestEnabled: true,
        syncBeforeDigest: true,
        dailyDigestTime: "00:00",
        lookbackHours: 24,
        lastDigestDate: "",
      },
      channels: [
        { id: "ch_t404", name: "T404Webhook", type: "custom_webhook", enabled: true, webhookUrl: `${mockHttp.baseUrl}/custom` },
      ],
      history: [],
    });

    const cdp = await createMockCdpServer({
      kind: "weread",
      onArticles: () => ({
        ok: true,
        status: 200,
        json: null,
        textHead: "<html><body><div>环境异常，完成验证后即可继续访问</div><a href='https://mp.weixin.qq.com/secitptpage/verify'>去验证</a></body></html>",
      }),
    });
    t.after(() => cdp.close());

    const srv = await startIsolatedWebServer(ws, { wereadPort: cdp.port });
    t.after(() => srv.stop());

    // Wait for the real 60s scheduled daily digest tick
    const deadline = Date.now() + 75000;
    while (mockHttp.requests.filter((r) => r.pathname === "/custom").length === 0 && Date.now() < deadline) {
      await sleep(500);
    }

    const hooks = mockHttp.requests.filter((r) => r.pathname === "/custom");
    assert.equal(hooks.length, 1, "Webhook should receive already-archived digest");
    assert.equal(hooks[0].json.articleCount, 1);
    assert.equal(cdp.state.articlesCallCount, 1, "Must stop immediately on -2041 with zero bypass/retry");

    const subs = await ws.readSubscriptions();
    assert.equal(subs.scheduler.enabled, false, "Scheduler must auto-pause on -2041");
    assert.ok(subs.accounts[0].cooldownUntil || subs.scheduler.cooldownUntil, "Cooldown must be persisted");

    // Subsequent sync attempt while cooldown active should not bypass/poke WeRead
    const callsAfterPause = cdp.state.articlesCallCount;
    const subSync2 = await fetch(`${srv.baseUrl}/api/run/subscriptions-sync`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({}),
    });
    if (subSync2.status === 202) {
      const j2 = (await subSync2.json()).jobId;
      await waitForJobTerminal(srv.baseUrl, j2, { timeoutMs: 15000 });
    }
    assert.equal(cdp.state.articlesCallCount, callsAfterPause, "Cooldown-protected account must not be poked again");
  });

  test("T4-05: Concurrent Workbench workflow (active sync + /api/state + 409 lock + SSE drop + /api/jobs/:id + MCP + CLI)", { timeout: 45000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const cdp = await createMockCdpServer({
      kind: "weread",
      onArticles: ({ offset }) => ({
        ok: true,
        status: 200,
        json: offset === 0
          ? makeWeReadCatalogResponse([
              { reviewId: "rev_t405_1", title: "工作台协同1" },
              { reviewId: "rev_t405_2", title: "工作台协同2" },
            ])
          : { reviews: [] },
        textHead: "",
      }),
      onContent: async ({ reviewId }) => {
        await sleep(700);
        return {
          ok: true,
          status: 200,
          contentType: "text/html; charset=utf-8",
          text: makeWechatArticleHtml({ title: `协同_${reviewId}` }),
        };
      },
    });
    t.after(() => cdp.close());

    const srv = await startIsolatedWebServer(ws, { wereadPort: cdp.port });
    t.after(() => srv.stop());

    // 1. Start sync job
    const startRes = await fetch(`${srv.baseUrl}/api/run/weread-sync`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ rawText: TEST_ACCOUNTS.A.bookId, delaySec: 0 }),
    });
    assert.equal(startRes.status, 202);
    const { jobId } = await startRes.json();

    // 2. Duplicate sync must return 409 Conflict
    const dupRes = await fetch(`${srv.baseUrl}/api/run/weread-sync`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ rawText: TEST_ACCOUNTS.B.bookId }),
    });
    assert.equal(dupRes.status, 409);

    // 3. /api/state works concurrently without deadlock
    const stateRes = await fetch(`${srv.baseUrl}/api/state`);
    assert.equal(stateRes.status, 200);

    // 4. Connect & abort SSE, then re-attach via GET /api/jobs/:id + /events
    const ac = new AbortController();
    const dropped = readSseEvents(`${srv.baseUrl}/api/jobs/${jobId}/events`, {
      timeoutMs: 8000,
      signal: ac.signal,
    }).catch(() => {});
    await sleep(250);
    ac.abort();
    await dropped;

    const jobSnap = await (await fetch(`${srv.baseUrl}/api/jobs/${jobId}`)).json();
    assert.equal(jobSnap.id, jobId);

    const { terminal } = await waitForJobTerminal(srv.baseUrl, jobId, { timeoutMs: 25000 });
    assert.equal(terminal?.event, "done");
    assert.equal(terminal.data.data.saved, 2);

    // 5. MCP /mcp tools/call search_cleaned_articles matches index.json
    const mcpRes = await fetch(`${srv.baseUrl}/mcp`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        jsonrpc: "2.0",
        id: 77,
        method: "tools/call",
        params: { name: "search_cleaned_articles", arguments: { output_dir: ws.outputDir, limit: 10 } },
      }),
    });
    assert.equal(mcpRes.status, 200);
    const mcpJson = await mcpRes.json();
    const mcpPayload = JSON.parse(mcpJson.result.content[0].text);
    assert.equal(mcpPayload.total, 2);

    // 6. CLI index --json matches index.json
    const cliRes = await runIsolatedCli(ws, ["index", "--json"], { wereadPort: cdp.port });
    assert.equal(cliRes.code, 0, cliRes.stderr);
    const cliJson = JSON.parse(cliRes.stdout);
    assert.equal(cliJson.total, 2);
  });
});
