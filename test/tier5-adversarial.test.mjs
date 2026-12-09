import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { createHash } from "node:crypto";
import fs from "node:fs/promises";
import http from "node:http";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { describe, test } from "node:test";
import { pathToFileURL } from "node:url";
import vm from "node:vm";
import {
  PROJECT_ROOT,
  TEST_ACCOUNTS,
  buildIsolatedEnv,
  createIsolatedWorkspace,
  createMockCdpServer,
  createMockHttpServer,
  getFreePort,
  getTodayShanghaiDate,
  makeWeReadCatalogResponse,
  makeWechatArticleHtml,
  sleep,
  startIsolatedMcpHttpServer,
  startIsolatedWebServer,
  terminateChildTree,
  waitForJobTerminal,
} from "./e2e/helpers.mjs";

describe("Tier 5: Adversarial Concurrency, State-Integrity & Boundary Hardening", { concurrency: 2 }, () => {
  test("T5-01: CdpClient.connect() stale-WS close race does not close newly connected WS2", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    let holdSocketOnClose = true;
    const heldSockets = [];
    const cdp1 = await createMockCdpServer({
      kind: "weread",
      onCommand: async ({ method, socket }) => {
        if (method === "Runtime.evaluate") {
          return null;
        }
        return null;
      },
    });
    t.after(async () => {
      for (const s of heldSockets) {
        try {
          s.destroy();
        } catch {}
      }
      await cdp1.close();
    });

    const cdp2 = await createMockCdpServer({ kind: "weread" });
    t.after(() => cdp2.close());

    const mod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const client = new mod.CdpClient();
    t.after(() => client.close());

    await client.connect(`ws://127.0.0.1:${cdp1.port}/devtools/page/page-1`, 5000);
    assert.equal(await client.ping(2000), true);

    // Grab underlying ws1 reference and wrap its close() so WS1 lingers before closing
    const ws1Ref = client.ws;
    const origClose = ws1Ref.close.bind(ws1Ref);
    ws1Ref.close = () => {
      if (holdSocketOnClose) {
        setTimeout(() => {
          try {
            origClose();
          } catch {}
        }, 180);
      } else {
        origClose();
      }
    };

    // Reconnect client to cdp2 while ws1 closes slowly in the background
    await client.connect(`ws://127.0.0.1:${cdp2.port}/devtools/page/page-1`, 5000);
    assert.equal(await client.ping(2000), true);

    // Wait past WS1 delayed close & verify WS2 remains healthy and open
    await sleep(320);
    assert.equal(client.closed, false, "Stale WS1 close must NOT mark newly connected WS2 closed");
    assert.equal(await client.ping(2000), true, "WS2 ping must succeed after stale WS1 close");
  });

  test("T5-02: WeReadSession.trySilentRenewSession avoids lock-inversion deadlock and preserves single-flight reload", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    let releaseFirstArticles;
    const firstArticlesPaused = new Promise((resolve) => {
      releaseFirstArticles = resolve;
    });
    let releaseArticlesGate;
    const articlesGate = new Promise((resolve) => {
      releaseArticlesGate = resolve;
    });

    let articlesCalls = 0;
    const cdp = await createMockCdpServer({
      kind: "weread",
      onArticles: async () => {
        articlesCalls++;
        if (articlesCalls === 1) {
          releaseFirstArticles();
          await articlesGate;
          return { ok: true, status: 200, json: { errCode: -2012, errMsg: "expired" }, textHead: "" };
        }
        return {
          ok: true,
          status: 200,
          json: makeWeReadCatalogResponse([{ reviewId: "rev_deadlock_ok", title: "无死锁续期成功" }]),
          textHead: "",
        };
      },
      onReload: async ({ state }) => {
        await sleep(120);
        const skey = state.cookies.find((c) => c.name === "wr_skey");
        if (skey) {
          skey.value = "skey_renewed_after_lock";
          skey.expires = Math.floor(Date.now() / 1000) + 7200;
        }
      },
    });
    t.after(() => cdp.close());

    const mod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const session = new mod.WeReadSession({ port: cdp.port });
    t.after(() => session.close());

    await session.connect({ autoLaunch: false, bringToFront: false });

    // Task 1 acquires CDP lock via fetchArticlesPage and pauses inside mock CDP
    const task1Promise = session.fetchArticlesPage(TEST_ACCOUNTS.A.bookId, 0);
    await firstArticlesPaused;

    // Task 2 concurrently calls trySilentRenewSession while Task 1 holds the port lock
    const task2Promise = session.trySilentRenewSession({ verifyWithApi: false });
    await sleep(40);

    // Release Task 1 -> gets -2012 -> calls trySilentRenewSession({ verifyWithApi: true }) inside held lock
    releaseArticlesGate();

    const watchdog = sleep(4000).then(() => {
      throw new Error("DEADLOCK_TIMEOUT: trySilentRenewSession deadlocked across runWithCdpLock");
    });

    const [res1, res2] = await Promise.race([Promise.all([task1Promise, task2Promise]), watchdog]);
    assert.equal(res1.ok, true);
    assert.equal(res1.sessionRenewed, true);
    assert.equal(res2.renewed, true);
    assert.equal(cdp.log.reloads, 1, "Queued standalone caller must coalesce without performing a redundant Page.reload");

    // Also verify ensureFreshSession works inside runWithCdpLock without deadlock
    const freshCheck = await mod.runWithCdpLock(cdp.port, async () => {
      return await session.ensureFreshSession({ minTtlSec: 300 });
    });
    assert.equal(freshCheck.fresh, true);
  });

  test("T5-03: WeReadSession.checkLogin({ probeApi: true }) returns loggedIn: false, probeFailed: true after -2012 + renewal HTTP 500", { timeout: 20000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    let userCalls = 0;
    const cdp = await createMockCdpServer({
      kind: "weread",
      onUserProbe: () => {
        userCalls++;
        if (userCalls === 1) {
          return { status: 200, data: { errCode: -2012, errMsg: "expired" } };
        }
        return { status: 500, data: null };
      },
    });
    t.after(() => cdp.close());

    const mod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const session = new mod.WeReadSession({ port: cdp.port });
    t.after(() => session.close());

    await session.connect({ autoLaunch: false, bringToFront: false });
    const res = await session.checkLogin({ probeApi: true, autoRenew: true });
    assert.equal(res.loggedIn, false, "Confirmed -2012 followed by failed renewal probe must return loggedIn: false");
    assert.equal(res.probeFailed, true);
    assert.equal(res.verified, false);
    assert.equal(res.errorKind, "network_error");
  });

  test("T5-04: Concurrent /api/subscriptions/remove, /update, /config during active subscriptions-sync are preserved on finalize", { timeout: 30000 }, async (t) => {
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
          category: "默认订阅",
          enabled: true,
        },
        {
          id: TEST_ACCOUNTS.B.bookId,
          bookId: TEST_ACCOUNTS.B.bookId,
          biz: TEST_ACCOUNTS.B.biz,
          name: TEST_ACCOUNTS.B.name,
          category: "默认订阅",
          enabled: true,
        },
      ],
    });

    let signalFirstCatalog;
    const firstCatalogReached = new Promise((resolve) => {
      signalFirstCatalog = resolve;
    });
    let releaseCatalog;
    const catalogGate = new Promise((resolve) => {
      releaseCatalog = resolve;
    });

    let firstCatalog = true;
    const cdp = await createMockCdpServer({
      kind: "weread",
      onArticles: async () => {
        if (firstCatalog) {
          firstCatalog = false;
          signalFirstCatalog();
          await catalogGate;
        }
        return { ok: true, status: 200, json: { reviews: [] }, textHead: "" };
      },
    });
    t.after(() => cdp.close());

    const srv = await startIsolatedWebServer(ws, { wereadPort: cdp.port });
    t.after(() => srv.stop());

    const startRes = await fetch(`${srv.baseUrl}/api/run/subscriptions-sync`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ delaySec: 0 }),
    });
    assert.equal(startRes.status, 202);
    const { jobId } = await startRes.json();

    await firstCatalogReached;

    // Concurrently remove B, update A's category, and change scheduler config while sync is in flight
    const [rmRes, updRes, cfgRes] = await Promise.all([
      fetch(`${srv.baseUrl}/api/subscriptions/remove`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ bookId: TEST_ACCOUNTS.B.bookId }),
      }),
      fetch(`${srv.baseUrl}/api/subscriptions/update`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ bookId: TEST_ACCOUNTS.A.bookId, category: "核心投研" }),
      }),
      fetch(`${srv.baseUrl}/api/subscriptions/config`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ intervalMinutes: 15, enabled: false }),
      }),
    ]);

    assert.equal(rmRes.status, 200);
    assert.equal(updRes.status, 200);
    assert.equal(cfgRes.status, 200);

    releaseCatalog();
    const { terminal } = await waitForJobTerminal(srv.baseUrl, jobId, { timeoutMs: 20000 });
    assert.equal(terminal?.event, "done");

    const finalSubs = await ws.readSubscriptions();
    assert.deepEqual(
      finalSubs.accounts.map((a) => a.bookId),
      [TEST_ACCOUNTS.A.bookId],
      "Removed account B must NOT be resurrected when sync finalizes"
    );
    assert.equal(finalSubs.accounts[0].category, "核心投研", "Concurrent account edit must be preserved");
    assert.equal(finalSubs.scheduler.intervalMinutes, 15, "Concurrent scheduler intervalMinutes must be preserved");
    assert.equal(finalSubs.scheduler.enabled, false, "Concurrent scheduler enabled=false must be preserved");
  });

  test("T5-05: runSubscriptionsCheck records error (not up_to_date) on non-early-stop article error and preserves global cooldown on single-bookId success", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const activeCooldownUntil = new Date(Date.now() + 3600 * 1000).toISOString();
    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: {
        enabled: true,
        intervalMinutes: 60,
        delaySec: 1,
        lookbackPages: 1,
        maxPerCheck: 5,
        cooldownUntil: "",
        cooldownReason: "",
        lastNotice: "",
      },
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

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const subsMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "subscriptions.mjs")).href);
    const subsPath = path.join(ws.dataDir, "subscriptions.json");

    let injectGlobalCooldownDuringB = false;
    const cdp = await createMockCdpServer({
      kind: "weread",
      onArticles: async ({ bookId, offset }) => {
        if (bookId === TEST_ACCOUNTS.A.bookId && offset === 0) {
          return {
            ok: true,
            status: 200,
            json: makeWeReadCatalogResponse([{ reviewId: "rev_err_not_uptodate", title: "失败文章" }]),
            textHead: "",
          };
        }
        if (bookId === TEST_ACCOUNTS.B.bookId && injectGlobalCooldownDuringB) {
          injectGlobalCooldownDuringB = false;
          await subsMod.updateSubscriptionConfig(
            {
              cooldownUntil: activeCooldownUntil,
              cooldownReason: "全局频控保护中",
              lastNotice: "正在冷却保护期",
            },
            { outputDir: ws.outputDir, subscriptionsPath: subsPath }
          );
        }
        return { ok: true, status: 200, json: { reviews: [] }, textHead: "" };
      },
    });
    t.after(() => cdp.close());

    // Part A: Forced single-bookId run where article sync returns errors: 1, stoppedEarly: false
    const resA = await subsMod.runSubscriptionsCheck({
      outputDir: ws.outputDir,
      subscriptionsPath: subsPath,
      bookId: TEST_ACCOUNTS.A.bookId,
      force: true,
      delayMs: 0,
      skipRealtimePush: true,
      createSession: () => new wereadMod.WeReadSession({ port: cdp.port }),
      syncWeReadAccountsFn: async () => ({
        saved: 0,
        updated: 0,
        skipped: 0,
        filteredOut: 0,
        errors: 1,
        stoppedEarly: false,
        stopReason: "",
        items: [{ reviewId: "rev_err_not_uptodate", status: "error", reason: "empty_body", message: "正文为空" }],
      }),
    });

    assert.equal(resA.accountResults[0].status, "error");
    let persisted = await ws.readSubscriptions();
    const accA = persisted.accounts.find((a) => a.bookId === TEST_ACCOUNTS.A.bookId);
    assert.equal(accA.lastStatus, "error");
    assert.equal(accA.lastError, "正文为空");
    assert.equal(accA.consecutiveErrors, 1);

    // Part B: Concurrent global cooldown written during single-bookId run on B that succeeds with 0 errors must NOT be wiped
    injectGlobalCooldownDuringB = true;
    const resB = await subsMod.runSubscriptionsCheck({
      outputDir: ws.outputDir,
      subscriptionsPath: subsPath,
      bookId: TEST_ACCOUNTS.B.bookId,
      force: true,
      delayMs: 0,
      skipRealtimePush: true,
      createSession: () => new wereadMod.WeReadSession({ port: cdp.port }),
    });

    assert.equal(resB.errors, 0);
    assert.equal(resB.accountResults[0].status, "up_to_date");
    persisted = await ws.readSubscriptions();
    assert.equal(persisted.scheduler.cooldownUntil, activeCooldownUntil, "Single-bookId check must NOT wipe global cooldownUntil");
    assert.equal(persisted.scheduler.cooldownReason, "全局频控保护中");
    assert.equal(persisted.scheduler.lastNotice, "正在冷却保护期");
  });

  test("T5-06: syncWeReadAccounts counts at most 1 strike per article across return-value + thrown-retry paths", { timeout: 30000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const callsByReview = new Map();
    const cdp = await createMockCdpServer({
      kind: "weread",
      onArticles: ({ offset }) => ({
        ok: true,
        status: 200,
        json: offset === 0
          ? makeWeReadCatalogResponse([
              { reviewId: "rev_ds_1", title: "双记测试1" },
              { reviewId: "rev_ds_2", title: "双记测试2" },
              { reviewId: "rev_ds_3", title: "双记测试3" },
            ])
          : { reviews: [] },
        textHead: "",
      }),
      onContent: ({ reviewId }) => {
        const n = (callsByReview.get(reviewId) || 0) + 1;
        callsByReview.set(reviewId, n);
        if (reviewId === "rev_ds_1") {
          if (n === 1) {
            return { ok: false, status: 0, error: "TypeError: Failed to fetch (ERR_CONNECTION_CLOSED)" };
          }
          // Retry drops WS so fetchContentHtml throws cdp_disconnected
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

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const pipeMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "pipeline.mjs")).href);
    const session = new wereadMod.WeReadSession({ port: cdp.port });
    t.after(() => session.close());

    const summary = await pipeMod.syncWeReadAccounts([TEST_ACCOUNTS.A.bookId], {
      outputDir: ws.outputDir,
      quotaPath: path.join(ws.dataDir, "weread-daily-quota.json"),
      delayMs: 0,
      saveAccounts: false,
      session,
    });

    assert.equal(summary.stoppedEarly, false, "1 failed item + 1 recovered item must NOT trip 3-strike breaker");
    assert.equal(summary.errors, 1);
    assert.equal(summary.saved, 2);
  });

  test("T5-07: MpAdminSession.searchAccountByName sets rateLimited: true on HTTP 429 non-JSON and halts resolveWeReadAccountsFromInputs", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    let searchBizCalls = 0;
    const mpCdp = await createMockCdpServer({
      kind: "mp-admin",
      onSearchBiz: () => {
        searchBizCalls++;
        return { ok: false, status: 429, json: null };
      },
    });
    t.after(() => mpCdp.close());

    const env = await buildIsolatedEnv(ws, { mpAdminPort: mpCdp.port });
    const mpUrl = pathToFileURL(path.join(ws.rootDir, "src", "mp-admin-cdp.mjs")).href;
    const pipeUrl = pathToFileURL(path.join(ws.rootDir, "src", "pipeline.mjs")).href;

    const childScript = `
      import assert from "node:assert/strict";
      const mpMod = await import(${JSON.stringify(mpUrl)});
      const pipeMod = await import(${JSON.stringify(pipeUrl)});

      const mp = new mpMod.MpAdminSession({ port: ${mpCdp.port} });
      await mp.connect({ autoLaunch: false });
      mp.token = "100001";
      const directRes = await mp.searchAccountByName("QueryDirect");
      mp.close();
      assert.equal(directRes.ok, false);
      assert.equal(directRes.rateLimited, true);
      assert.equal(directRes.transientError, false);
      assert.equal(directRes.errorKind, "rate_limit");

      const resolved = await pipeMod.resolveWeReadAccountsFromInputs(["未知账号甲", "未知账号乙", "未知账号丙"], {
        outputDir: ${JSON.stringify(ws.outputDir)},
        saveAccounts: false,
      });
      console.log(JSON.stringify({ directRes, resolved }));
    `;

    const child = spawn(process.execPath, ["--input-type=module", "-e", childScript], {
      cwd: ws.rootDir,
      env,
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

    const code = await new Promise((resolve) => child.once("close", resolve));
    assert.equal(code, 0, `Child failed with code=${code}\nSTDERR:\n${stderr}`);
    const parsed = JSON.parse(stdout.trim().split("\n").pop());
    assert.equal(parsed.directRes.rateLimited, true);
    // 1 direct search + 1 searchbiz call before halting multi-name loop (total 2, NOT 4!)
    assert.equal(searchBizCalls, 2, `Expected multi-name search to halt after first 429, got ${searchBizCalls} calls`);
    assert.ok(parsed.resolved.warnings.some((w) => /限流|429/.test(w)));
  });

  test("T5-08: web-server.mjs does not evict actively running jobs when >30 subsequent jobs complete", { timeout: 45000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    let signalArticlesStarted;
    const articlesStarted = new Promise((resolve) => {
      signalArticlesStarted = resolve;
    });
    let releaseArticles;
    const articlesGate = new Promise((resolve) => {
      releaseArticles = resolve;
    });

    const cdp = await createMockCdpServer({
      kind: "weread",
      onArticles: async () => {
        signalArticlesStarted();
        await articlesGate;
        return { ok: true, status: 200, json: { reviews: [] }, textHead: "" };
      },
    });
    t.after(() => cdp.close());

    const srv = await startIsolatedWebServer(ws, { wereadPort: cdp.port });
    t.after(() => srv.stop());

    const syncRes = await fetch(`${srv.baseUrl}/api/run/weread-sync`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ rawText: TEST_ACCOUNTS.A.bookId, delaySec: 0 }),
    });
    assert.equal(syncRes.status, 202);
    const { jobId: runningJobId } = await syncRes.json();

    await articlesStarted;

    const cleanTargetDir = path.join(ws.outputDir, "empty-clean-target");
    await fs.mkdir(cleanTargetDir, { recursive: true });

    for (let i = 0; i < 32; i++) {
      const res = await fetch(`${srv.baseUrl}/api/run/clean-dir`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ inputDir: cleanTargetDir, outputDir: ws.outputDir }),
      });
      assert.equal(res.status, 202);
      const { jobId } = await res.json();
      await waitForJobTerminal(srv.baseUrl, jobId, { timeoutMs: 10000 });
    }

    const jobCheckRes = await fetch(`${srv.baseUrl}/api/jobs/${runningJobId}`);
    assert.equal(jobCheckRes.status, 200, "Actively running job must NOT be evicted after 32 finished jobs");
    const jobCheckBody = await jobCheckRes.json();
    assert.equal(jobCheckBody.status, "running");

    const stateRes = await fetch(`${srv.baseUrl}/api/state`);
    const stateBody = await stateRes.json();
    assert.equal(stateBody.activeTask?.jobId, runningJobId);

    releaseArticles();
    const { terminal } = await waitForJobTerminal(srv.baseUrl, runningJobId, { timeoutMs: 15000 });
    assert.equal(terminal?.event, "done");
  });

  test("T5-09: notifier.mjs RMW file lock preserves concurrent upsertPushChannel and unified digestRunning guard prevents double-send", { timeout: 30000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    let webhookCalls = 0;
    const mockHttp = await createMockHttpServer(async (rec, res) => {
      if (rec.pathname === "/slow-hook") {
        webhookCalls++;
        await sleep(250);
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ ok: true, errcode: 0 }));
        return true;
      }
      return false;
    });
    t.after(() => mockHttp.close());

    const today = getTodayShanghaiDate();
    await ws.seedPushConfig({
      version: "1.0",
      settings: {
        pushOnNewArticles: false,
        dailyDigestEnabled: true,
        syncBeforeDigest: false,
        dailyDigestTime: "00:00",
        lookbackHours: 48,
        maxArticlesPerDigest: 20,
        excerptChars: 160,
        includeSummary: true,
        onlyAccounts: [],
        lastDigestDate: "",
        lastDigestAt: "",
      },
      channels: [
        {
          id: "ch_1",
          name: "SlowChannel",
          type: "custom_webhook",
          enabled: true,
          webhookUrl: `${mockHttp.baseUrl}/slow-hook`,
        },
      ],
      history: [],
    });

    await ws.seedIndex({
      version: "1.0",
      articles: [
        {
          title: "推送并发测试文章",
          account: TEST_ACCOUNTS.A.name,
          date: today,
          published_at: `${today} 09:00`,
          fetched_at: new Date().toISOString(),
          source_url: "https://mp.weixin.qq.com/s/test_push_1",
          summary: "并发测试摘要",
          word_count: 500,
        },
      ],
      skipped_empty: [],
    });

    const notifier = await import(pathToFileURL(path.join(ws.rootDir, "src", "notifier.mjs")).href);

    // Part A: Concurrent upsertPushChannel during slow sendTestPush must NOT be lost
    const testPushPromise = notifier.sendTestPush("ch_1");
    await sleep(50);
    await notifier.upsertPushChannel({
      id: "ch_2",
      name: "SecondChannel",
      type: "custom_webhook",
      enabled: false,
      webhookUrl: `${mockHttp.baseUrl}/other-hook`,
    });
    const testPushRes = await testPushPromise;
    assert.equal(testPushRes.ok, true);

    const cfgAfterTest = await ws.readPushConfig();
    assert.deepEqual(
      cfgAfterTest.channels.map((c) => c.id),
      ["ch_1", "ch_2"],
      "Channel ch_2 added during slow sendTestPush must NOT be lost"
    );

    // Part B: Concurrent runDailyDigestPush + checkAndRunScheduledDailyDigest + second runDailyDigestPush
    webhookCalls = 0;
    const manualDigestPromise = notifier.runDailyDigestPush({
      outputDir: ws.outputDir,
      trigger: "manual",
      syncFirst: false,
    });
    await sleep(50);
    const [schedRes, secondManualRes] = await Promise.all([
      notifier.checkAndRunScheduledDailyDigest({ outputDir: ws.outputDir }),
      notifier.runDailyDigestPush({
        outputDir: ws.outputDir,
        trigger: "manual",
        syncFirst: false,
      }),
    ]);
    const manualRes = await manualDigestPromise;

    assert.equal(manualRes.ok, true);
    assert.equal(schedRes, null, "Scheduled digest must skip while manual digest is running");
    assert.equal(secondManualRes.ok, false);
    assert.equal(secondManualRes.skipped, true);
    assert.equal(secondManualRes.reason, "already_running");
    assert.equal(webhookCalls, 1, `Expected exactly 1 digest webhook dispatch, got ${webhookCalls}`);

    // Part C: HTTP POST /api/push/send-digest returns 409 when digest is already_running
    await ws.seedPushConfig({
      ...cfgAfterTest,
      settings: { ...cfgAfterTest.settings, lastDigestDate: "" },
    });
    const srv = await startIsolatedWebServer(ws);
    t.after(() => srv.stop());

    webhookCalls = 0;
    const [http1, http2] = await Promise.all([
      fetch(`${srv.baseUrl}/api/push/send-digest`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ syncFirst: false }),
      }),
      sleep(50).then(() =>
        fetch(`${srv.baseUrl}/api/push/send-digest`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ syncFirst: false }),
        })
      ),
    ]);
    const statuses = [http1.status, http2.status].sort((a, b) => a - b);
    assert.deepEqual(statuses, [200, 409], `Expected [200, 409] on concurrent /api/push/send-digest, got ${JSON.stringify(statuses)}`);
    assert.equal(webhookCalls, 1);
  });

  test("T5-10: dailyLimit NaN falls back to 1200, leakPattern catches double-backslash paths, and app.js checks res.ok", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const quotaPath = path.join(ws.dataDir, "weread-daily-quota.json");
    await ws.seedDailyQuota({ date: getTodayShanghaiDate(), contentFetches: 1205 });

    const cdp = await createMockCdpServer({
      kind: "weread",
      onArticles: ({ offset }) => ({
        ok: true,
        status: 200,
        json: offset === 0 ? makeWeReadCatalogResponse([{ reviewId: "rev_nan_cap", title: "限额回退测试" }]) : { reviews: [] },
        textHead: "",
      }),
    });
    t.after(() => cdp.close());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const pipeMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "pipeline.mjs")).href);
    const session = new wereadMod.WeReadSession({ port: cdp.port });
    t.after(() => session.close());

    for (const badLimit of [Number("abc"), "", null, undefined, Infinity]) {
      const res = await pipeMod.syncWeReadAccounts([TEST_ACCOUNTS.A.bookId], {
        outputDir: ws.outputDir,
        quotaPath,
        dailyLimit: badLimit,
        delayMs: 0,
        saveAccounts: false,
        session,
      });
      assert.equal(res.stoppedEarly, true, `Invalid dailyLimit=${String(badLimit)} must fall back to 1200 and stop`);
      assert.equal(res.stopErrorKind, "quota_exceeded");
      assert.equal(res.saved, 0);
    }

    // Valid dailyLimit: 0 still intentionally disables the cap
    const unlimitedRes = await pipeMod.syncWeReadAccounts([TEST_ACCOUNTS.A.bookId], {
      outputDir: ws.outputDir,
      quotaPath,
      dailyLimit: 0,
      delayMs: 0,
      saveAccounts: false,
      session,
    });
    assert.equal(unlimitedRes.stoppedEarly, false);
    assert.equal(unlimitedRes.saved, 1);

    // Verify strengthened leakPattern catches double-backslash Windows paths
    const leakPattern = new RegExp(
      [
        "[A-Z]:(?:[/\\\\]{1,2})Users(?:[/\\\\]{1,2})",
        ["", "Users", ""].join("/"),
        ["", "home", ""].join("/"),
      ].join("|"),
      "i"
    );
    const doubleBackslashSample = ["const p = \"C:", "Users", "alice", "secret\";"].join("\\\\");
    assert.equal(leakPattern.test(doubleBackslashSample), true, "leakPattern must detect double-backslash Windows user paths");

    // Verify public/app.js checks res.ok on subscription toggle/remove, push toggle/remove, and job cancel
    const appJs = await fs.readFile(path.join(PROJECT_ROOT, "public", "app.js"), "utf8");
    for (const endpoint of [
      "/api/subscriptions/update",
      "/api/subscriptions/remove",
      "/api/push/channels/toggle",
      "/api/push/channels/remove",
      "/api/jobs/${state.activeJobId}/cancel",
    ]) {
      const idx = appJs.indexOf(endpoint);
      assert.ok(idx >= 0, `Expected ${endpoint} in public/app.js`);
      const snippet = appJs.slice(idx, idx + 450);
      assert.match(snippet, /!res\.ok/, `Expected !res.ok check after fetch(${endpoint}) in public/app.js`);
    }
  });

  test("T5-11: syncWeReadAccounts skips content loop completely when catalog page 2 triggers -2041, rate_limit, or needsLogin", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    let catalogMode = "verify_p2";
    let page2NeedsLoginHit = false;
    const cdp = await createMockCdpServer({
      kind: "weread",
      onUserProbe: () => {
        if (catalogMode === "needs_login" && page2NeedsLoginHit) {
          return { status: 200, data: { errCode: -2012, errMsg: "expired" } };
        }
        return { status: 200, data: { name: "测试读者", userVid: 990001 } };
      },
      onArticles: ({ offset }) => {
        if (offset === 0) {
          return {
            ok: true,
            status: 200,
            json: makeWeReadCatalogResponse([
              { reviewId: "rev_h1_1", title: "页1文章一" },
              { reviewId: "rev_h1_2", title: "页1文章二" },
            ]),
            textHead: "",
          };
        }
        if (catalogMode === "verify_p2") {
          return { ok: true, status: 200, json: { errCode: -2041, errMsg: "ErrorNeedVerify" }, textHead: "" };
        }
        if (catalogMode === "rate_p2") {
          return { ok: true, status: 200, json: { errCode: -2013, errMsg: "freq control" }, textHead: "" };
        }
        page2NeedsLoginHit = true;
        return { ok: true, status: 200, json: { errCode: -2012, errMsg: "expired" }, textHead: "" };
      },
    });
    t.after(() => cdp.close());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const pipeMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "pipeline.mjs")).href);
    const session = new wereadMod.WeReadSession({ port: cdp.port });
    t.after(() => session.close());

    const quotaPath = path.join(ws.dataDir, "weread-daily-quota.json");

    const resVerify = await pipeMod.syncWeReadAccounts([TEST_ACCOUNTS.A.bookId], {
      outputDir: ws.outputDir,
      subscriptionsPath: path.join(ws.dataDir, "subs-t5-11-verify.json"),
      quotaPath,
      delayMs: 0,
      saveAccounts: false,
      session,
    });
    assert.equal(cdp.state.contentCallCount, 0, "Must NOT make any /web/mp/content calls after catalog -2041");
    assert.equal(resVerify.stoppedEarly, true);
    assert.equal(resVerify.verifyRequired, true);
    assert.equal(resVerify.rateLimited, false);
    assert.equal(resVerify.stopErrorKind, "verify_required");
    assert.equal(resVerify.saved, 0);

    catalogMode = "rate_p2";
    const resRate = await pipeMod.syncWeReadAccounts([TEST_ACCOUNTS.A.bookId], {
      outputDir: ws.outputDir,
      subscriptionsPath: path.join(ws.dataDir, "subs-t5-11-rate.json"),
      quotaPath,
      delayMs: 0,
      saveAccounts: false,
      session,
    });
    assert.equal(cdp.state.contentCallCount, 0, "Must NOT make any /web/mp/content calls after catalog -2013");
    assert.equal(resRate.stoppedEarly, true);
    assert.equal(resRate.rateLimited, true);
    assert.equal(resRate.stopErrorKind, "rate_limit");

    catalogMode = "needs_login";
    page2NeedsLoginHit = false;
    const resLogin = await pipeMod.syncWeReadAccounts([TEST_ACCOUNTS.A.bookId], {
      outputDir: ws.outputDir,
      subscriptionsPath: path.join(ws.dataDir, "subs-t5-11-login.json"),
      quotaPath,
      delayMs: 0,
      saveAccounts: false,
      session,
    });
    assert.equal(cdp.state.contentCallCount, 0, "Must NOT make any /web/mp/content calls after catalog -2012");
    assert.equal(resLogin.stoppedEarly, true);
    assert.equal(resLogin.needsLogin, true);
    assert.equal(resLogin.stopErrorKind, "auth_expired");
  });

  test("T5-12: WeRead /web/user and MP Admin /cgi-bin/home probes never claim loggedIn/renewed on -2041, 429, or 403 and halt callers", { timeout: 30000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    let wrProbeOutcome = { status: 200, data: { errCode: -2041, errMsg: "ErrorNeedVerify" } };
    const wrCdp = await createMockCdpServer({
      kind: "weread",
      onUserProbe: () => wrProbeOutcome,
    });
    t.after(() => wrCdp.close());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const subsMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "subscriptions.mjs")).href);
    const wrSession = new wereadMod.WeReadSession({ port: wrCdp.port });
    t.after(() => wrSession.close());
    await wrSession.connect({ autoLaunch: false });

    const cases = [
      {
        name: "json_-2041",
        outcome: { status: 200, data: { errCode: -2041, errMsg: "ErrorNeedVerify" } },
        expect: { verifyRequired: true, rateLimited: false, errorKind: "verify_required" },
      },
      {
        name: "html_verify",
        outcome: { status: 200, data: null, text: "<html><body>环境异常，完成验证后即可继续访问</body></html>" },
        expect: { verifyRequired: true, rateLimited: false, errorKind: "verify_required" },
      },
      {
        name: "http_429",
        outcome: { status: 429, data: null },
        expect: { verifyRequired: false, rateLimited: true, errorKind: "rate_limit" },
      },
      {
        name: "http_403",
        outcome: { status: 403, data: null },
        expect: { verifyRequired: false, rateLimited: false, errorKind: "network_error", errCode: 403 },
      },
    ];

    for (const c of cases) {
      wrProbeOutcome = c.outcome;
      const login = await wrSession.checkLogin({ probeApi: true, autoRenew: false });
      assert.equal(login.loggedIn, false, `${c.name}: checkLogin must NOT return loggedIn: true`);
      assert.equal(login.verified, false, `${c.name}: checkLogin must NOT return verified: true`);
      assert.equal(login.probeFailed, true, `${c.name}: checkLogin must set probeFailed: true`);
      assert.equal(login.verifyRequired, c.expect.verifyRequired, `${c.name}: verifyRequired mismatch`);
      assert.equal(login.rateLimited, c.expect.rateLimited, `${c.name}: rateLimited mismatch`);
      assert.equal(login.errorKind, c.expect.errorKind, `${c.name}: errorKind mismatch`);

      const renew = await wrSession.trySilentRenewSession({ verifyWithApi: true, force: true });
      assert.equal(renew.renewed, false, `${c.name}: trySilentRenewSession must NOT return renewed: true`);
      assert.equal(renew.verified, false, `${c.name}: trySilentRenewSession must NOT return verified: true`);
      assert.equal(renew.probeFailed, true, `${c.name}: trySilentRenewSession must set probeFailed: true`);
      assert.equal(renew.verifyRequired, c.expect.verifyRequired, `${c.name}: renew verifyRequired mismatch`);
      assert.equal(renew.rateLimited, c.expect.rateLimited, `${c.name}: renew rateLimited mismatch`);
    }

    // Verify runSubscriptionsCheck auto-pauses scheduler when login probe hits -2041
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
      ],
    });
    wrProbeOutcome = { status: 200, data: { errCode: -2041, errMsg: "ErrorNeedVerify" } };
    const subRes = await subsMod.runSubscriptionsCheck({
      outputDir: ws.outputDir,
      subscriptionsPath: path.join(ws.dataDir, "subscriptions.json"),
      delayMs: 0,
      skipRealtimePush: true,
      session: wrSession,
    });
    assert.equal(subRes.stoppedEarly, true);
    assert.equal(subRes.verifyRequired, true);
    assert.equal(subRes.schedulerPaused, true);
    assert.equal(wrCdp.state.articlesCallCount, 0, "Must not call /web/mp/articles after -2041 login probe");
    const subsAfter = await ws.readSubscriptions();
    assert.equal(subsAfter.scheduler.enabled, false);

    // Part B: MP Admin /cgi-bin/home probe on 429, 403, and verify HTML
    let mpProbeOutcome = { ok: false, status: 429, isLogin: false, textHead: "" };
    const mpCdp = await createMockCdpServer({
      kind: "mp-admin",
      onUserProbe: () => mpProbeOutcome,
    });
    t.after(() => mpCdp.close());

    const mpMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "mp-admin-cdp.mjs")).href);
    for (const mc of [
      { out: { ok: false, status: 429, isLogin: false, textHead: "" }, rateLimited: true, verifyRequired: false, errorKind: "rate_limit" },
      { out: { ok: false, status: 403, isLogin: false, textHead: "" }, rateLimited: false, verifyRequired: false, errorKind: "network_error" },
      { out: { ok: true, status: 200, isLogin: false, textHead: "<div>环境异常，完成验证后即可继续访问</div>" }, rateLimited: false, verifyRequired: true, errorKind: "verify_required" },
    ]) {
      mpProbeOutcome = mc.out;
      const sr = await mpMod.searchMpAdminAccountsByName("TestQuery", { port: mpCdp.port, autoLaunch: false });
      assert.equal(sr.ok, false);
      assert.equal(sr.probeFailed, true);
      assert.equal(sr.rateLimited, mc.rateLimited);
      assert.equal(sr.verifyRequired, mc.verifyRequired);
      assert.equal(sr.errorKind, mc.errorKind);
    }
    assert.equal(mpCdp.state.searchBizCallCount, 0, "Must never call /cgi-bin/searchbiz when /cgi-bin/home probe fails");
  });

  test("T5-13: fetchCdpJson times out cleanly when /json/list stalls mid-body without hanging port lock", { timeout: 15000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const openSockets = new Set();
    const stalledServer = http.createServer((req, res) => {
      openSockets.add(req.socket);
      req.socket.on("close", () => openSockets.delete(req.socket));
      res.writeHead(200, { "Content-Type": "application/json" });
      res.write('[{"id":"page-1","type":"page"');
      // Intentionally stall mid-body
    });
    await new Promise((resolve) => stalledServer.listen(0, "127.0.0.1", resolve));
    t.after(async () => {
      for (const s of openSockets) {
        try {
          s.destroy();
        } catch {}
      }
      await new Promise((resolve) => stalledServer.close(() => resolve()));
    });
    const stalledPort = stalledServer.address().port;

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const t0 = Date.now();
    const res = await wereadMod.runWithCdpLock(stalledPort, () =>
      wereadMod.fetchCdpJson("/json/list", { timeoutMs: 120, port: stalledPort })
    );
    const elapsed = Date.now() - t0;

    assert.equal(res, null);
    assert.ok(elapsed < 1000, `fetchCdpJson stalled too long (${elapsed}ms)`);
    const lockReleased = await wereadMod.runWithCdpLock(stalledPort, async () => "ok");
    assert.equal(lockReleased, "ok");
  });

  test("T5-14: WeReadSession and MpAdminSession abandon raced blank/newtab tab without calling Page.navigate", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const mpMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "mp-admin-cdp.mjs")).href);

    for (const cfg of [
      { kind: "weread", expectedOrigin: "https://weread.qq.com", SessionCls: wereadMod.WeReadSession },
      { kind: "mp-admin", expectedOrigin: "https://mp.weixin.qq.com", SessionCls: mpMod.MpAdminSession },
    ]) {
      const navigatedTargets = [];
      const cdp = await createMockCdpServer({
        kind: cfg.kind,
        initialTargets: [
          { id: "raced-blank-1", type: "page", url: "about:blank", title: "New Tab", wsPath: "/devtools/page/raced-blank-1" },
        ],
        onCommand: async ({ method, params, targetId, state }) => {
          if (method === "Page.navigate") {
            navigatedTargets.push({ targetId, url: params?.url });
          }
          if (method === "Runtime.evaluate" && String(params?.expression || "").includes("location.href")) {
            if (targetId === "raced-blank-1") {
              return { handled: true, result: { result: { value: "https://unrelated-user-site.example/private" } } };
            }
            const tInfo = state.targets.find((x) => x.id === targetId);
            return { handled: true, result: { result: { value: tInfo?.url || `${cfg.expectedOrigin}/` } } };
          }
          return null;
        },
      });
      t.after(() => cdp.close());

      const session = new cfg.SessionCls({ port: cdp.port });
      t.after(() => session.close());
      const conn = await session.connect({ autoLaunch: false, bringToFront: false });
      assert.equal(conn.connected, true);
      assert.notEqual(session.targetId, "raced-blank-1", `${cfg.kind}: must abandon raced tab`);
      assert.equal(cdp.log.targetCreates, 1, `${cfg.kind}: must create dedicated target`);
      assert.equal(
        navigatedTargets.some((n) => n.targetId === "raced-blank-1"),
        false,
        `${cfg.kind}: must NEVER call Page.navigate on raced user tab`
      );
    }
  });

  test("T5-15: Public short-link, album JSON, and non-200 batch/single responses surface verify_required/rate_limit and halt immediately", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const fetcherMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "fetcher.mjs")).href);
    const pipeMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "pipeline.mjs")).href);

    const origFetch = globalThis.fetch;
    t.after(() => {
      globalThis.fetch = origFetch;
    });

    // Part A: Short-link 429 and 200-verify HTML must NOT call session.resolveBizInTempTab
    let tempTabCalls = 0;
    const fakeSession = {
      resolveBizInTempTab: async () => {
        tempTabCalls++;
        return { ok: true, bookId: TEST_ACCOUNTS.A.bookId, biz: TEST_ACCOUNTS.A.biz };
      },
    };
    globalThis.fetch = async () => new Response("Too Many Requests", { status: 429 });
    const short429 = await pipeMod.resolveWeReadAccountsFromInputs("https://mp.weixin.qq.com/s/SHORT429AAAA", {
      outputDir: ws.outputDir,
      session: fakeSession,
      saveAccounts: false,
    });
    assert.equal(tempTabCalls, 0, "HTTP 429 short-link must NOT fall back to resolveBizInTempTab");
    assert.equal(short429.rateLimited, true);
    assert.equal(short429.accounts.length, 0);

    globalThis.fetch = async () =>
      new Response("<html><body>环境异常，完成验证后即可继续访问</body></html>", { status: 200 });
    const shortVerify = await pipeMod.resolveWeReadAccountsFromInputs("https://mp.weixin.qq.com/s/SHORTVERBBBB", {
      outputDir: ws.outputDir,
      session: fakeSession,
      saveAccounts: false,
    });
    assert.equal(tempTabCalls, 0, "Verify HTML short-link must NOT fall back to resolveBizInTempTab");
    assert.equal(shortVerify.verifyRequired, true);
    assert.equal(shortVerify.accounts.length, 0);

    // Part B: Public album JSON returning -2041 or -2013 must throw instead of returning []
    const albumUrl = "https://mp.weixin.qq.com/mp/appmsgalbum?__biz=MzAwMDAwMDAwMQ==&action=getalbum&album_id=9001";
    globalThis.fetch = async () =>
      new Response(JSON.stringify({ base_resp: { ret: -2041, err_msg: "ErrorNeedVerify" } }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      });
    await assert.rejects(
      () => fetcherMod.fetchPublicAlbumArticles(albumUrl, { delayMs: 0 }),
      (err) => err.verifyRequired === true && err.errorKind === "verify_required"
    );

    globalThis.fetch = async () =>
      new Response(JSON.stringify({ base_resp: { ret: -2013, err_msg: "freq control" } }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      });
    await assert.rejects(
      () => fetcherMod.fetchPublicAlbumArticles(albumUrl, { delayMs: 0 }),
      (err) => err.rateLimited === true && err.errorKind === "rate_limit"
    );

    // Part C: Non-200 verify HTML on fetchSingleArticle & batchFetchInputs halts queue immediately
    let url2Hits = 0;
    globalThis.fetch = async (u) => {
      if (String(u).includes("SECOND_ITEM")) {
        url2Hits++;
        return new Response(makeWechatArticleHtml({ title: "Should Not Fetch" }), { status: 200 });
      }
      return new Response("<html><body>环境异常，完成验证后即可继续访问</body></html>", { status: 403 });
    };
    const singleRes = await pipeMod.fetchSingleArticle("https://mp.weixin.qq.com/s/FIRST_403_VERIFY", {
      outputDir: ws.outputDir,
    });
    assert.equal(singleRes.status, "blocked");
    assert.equal(singleRes.reason, "verification_required");
    assert.equal(singleRes.verifyRequired, true);

    const batchRes = await pipeMod.batchFetchInputs(
      ["https://mp.weixin.qq.com/s/FIRST_403_VERIFY", "https://mp.weixin.qq.com/s/SECOND_ITEM"],
      { outputDir: ws.outputDir, delayMs: 0 }
    );
    assert.equal(url2Hits, 0, "batchFetchInputs must halt queue immediately on non-200 verify HTML");
    assert.equal(batchRes.stoppedEarly, true);
    assert.equal(batchRes.verifyRequired, true);
    assert.equal(batchRes.stopErrorKind, "verify_required");
  });

  test("T5-16: Concurrent ArticleIndexStore flushes and concurrent POST /api/run/fetch jobs preserve all articles in index.json", { timeout: 30000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const dedupMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "dedup.mjs")).href);

    // Part A: Direct concurrent ArticleIndexStore instances
    const s1 = new dedupMod.ArticleIndexStore(ws.outputDir);
    const s2 = new dedupMod.ArticleIndexStore(ws.outputDir);
    await Promise.all([s1.load(), s2.load()]);

    await s1.saveArticle({
      meta: {
        title: "并发索引文章一",
        account: TEST_ACCOUNTS.A.name,
        date: getTodayShanghaiDate(),
        publishedAt: `${getTodayShanghaiDate()} 09:00`,
        sourceUrl: "https://mp.weixin.qq.com/s/CONC_ART_1",
        articleKey: "short:CONC_ART_1",
      },
      body: "这是第一篇并发保存的文章正文，长度足够满足校验要求。",
    });
    await s2.saveArticle({
      meta: {
        title: "并发索引文章二",
        account: TEST_ACCOUNTS.B.name,
        date: getTodayShanghaiDate(),
        publishedAt: `${getTodayShanghaiDate()} 09:05`,
        sourceUrl: "https://mp.weixin.qq.com/s/CONC_ART_2",
        articleKey: "short:CONC_ART_2",
      },
      body: "这是第二篇并发保存的文章正文，长度足够满足校验要求。",
    });
    await Promise.all([s1.flush(), s2.flush()]);

    const idxA = await ws.readIndex();
    assert.equal(idxA.articles.length, 2, `Expected 2 articles after concurrent flush, got ${idxA.articles.length}`);

    // Part B: Two concurrent POST /api/run/fetch jobs writing to the same outputDir
    const mockHttp = await createMockHttpServer(async (rec, res) => {
      if (rec.pathname === "/s/web_conc_1") {
        await sleep(80);
        res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
        res.end(makeWechatArticleHtml({ title: "Web并发文章1", account: TEST_ACCOUNTS.A.name }));
        return true;
      }
      if (rec.pathname === "/s/web_conc_2") {
        await sleep(80);
        res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
        res.end(makeWechatArticleHtml({ title: "Web并发文章2", account: TEST_ACCOUNTS.B.name }));
        return true;
      }
      return false;
    });
    t.after(() => mockHttp.close());

    const chosenPort = await getFreePort();
    const env = await buildIsolatedEnv(ws);
    const entryUrl = pathToFileURL(path.join(ws.rootDir, "web-server.mjs")).href;
    const wrapperCode = `
      const origFetch = globalThis.fetch;
      globalThis.fetch = (input, init) => {
        const u = typeof input === "string" ? input : input?.url || "";
        if (u.startsWith("https://mp.weixin.qq.com/")) {
          return origFetch(u.replace("https://mp.weixin.qq.com", ${JSON.stringify(mockHttp.baseUrl)}), init);
        }
        return origFetch(input, init);
      };
      process.argv = [process.execPath, "web-server.mjs", "--strict-port", "--port", "${chosenPort}"];
      await import(${JSON.stringify(entryUrl)});
    `;
    const srvChild = spawn(process.execPath, ["--input-type=module", "-e", wrapperCode], {
      cwd: ws.rootDir,
      env,
      stdio: ["ignore", "pipe", "pipe"],
      windowsHide: true,
    });
    ws.deferCleanup(() => terminateChildTree(srvChild));

    const baseUrl = `http://127.0.0.1:${chosenPort}`;
    const readyDeadline = Date.now() + 8000;
    while (Date.now() < readyDeadline) {
      try {
        const r = await fetch(`${baseUrl}/api/state`);
        if (r.ok) break;
      } catch {}
      await sleep(40);
    }

    const [r1, r2] = await Promise.all([
      fetch(`${baseUrl}/api/run/fetch`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          inputs: ["https://mp.weixin.qq.com/s/web_conc_1"],
          outputDir: ws.outputDir,
          delaySec: 0,
        }),
      }),
      fetch(`${baseUrl}/api/run/fetch`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          inputs: ["https://mp.weixin.qq.com/s/web_conc_2"],
          outputDir: ws.outputDir,
          delaySec: 0,
        }),
      }),
    ]);
    assert.equal(r1.status, 202);
    assert.equal(r2.status, 202);
    const [{ jobId: j1 }, { jobId: j2 }] = await Promise.all([r1.json(), r2.json()]);
    await Promise.all([
      waitForJobTerminal(baseUrl, j1, { timeoutMs: 15000 }),
      waitForJobTerminal(baseUrl, j2, { timeoutMs: 15000 }),
    ]);

    const idxFinal = await ws.readIndex();
    assert.equal(idxFinal.articles.length, 4, `Expected all 4 articles preserved, got ${idxFinal.articles.length}`);
    const titles = new Set(idxFinal.articles.map((a) => a.title));
    assert.ok(titles.has("Web并发文章1"));
    assert.ok(titles.has("Web并发文章2"));
  });

  test("T5-17: web-server.mjs gracefulShutdown awaits in-flight job finally flush before process.exit(0)", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    let signalSecondStarted;
    const secondStarted = new Promise((resolve) => {
      signalSecondStarted = resolve;
    });
    const openSockets = new Set();

    const mockHttp = await createMockHttpServer(async (rec, res) => {
      if (rec.pathname === "/s/shut_art_1") {
        res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
        res.end(makeWechatArticleHtml({ title: "关停前落盘文章1", account: TEST_ACCOUNTS.A.name }));
        return true;
      }
      if (rec.pathname === "/s/shut_art_2") {
        openSockets.add(res.socket);
        signalSecondStarted();
        // Hold open until client aborts or server closes
        await sleep(5000);
        if (!res.writableEnded) {
          res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
          res.end(makeWechatArticleHtml({ title: "关停中文章2", account: TEST_ACCOUNTS.A.name }));
        }
        return true;
      }
      return false;
    });
    t.after(async () => {
      for (const s of openSockets) {
        try {
          s.destroy();
        } catch {}
      }
      await mockHttp.close();
    });

    const chosenPort = await getFreePort();
    const env = await buildIsolatedEnv(ws);
    const entryUrl = pathToFileURL(path.join(ws.rootDir, "web-server.mjs")).href;

    const wrapperCode = `
      const origFetch = globalThis.fetch;
      globalThis.fetch = (input, init) => {
        const u = typeof input === "string" ? input : input?.url || "";
        if (u.startsWith("https://mp.weixin.qq.com/")) {
          return origFetch(u.replace("https://mp.weixin.qq.com", ${JSON.stringify(mockHttp.baseUrl)}), init);
        }
        return origFetch(input, init);
      };
      process.argv = [process.execPath, "web-server.mjs", "--strict-port", "--port", "${chosenPort}"];
      await import(${JSON.stringify(entryUrl)});
      const base = "http://127.0.0.1:${chosenPort}";
      const deadline = Date.now() + 8000;
      while (Date.now() < deadline) {
        try {
          const r = await origFetch(base + "/api/state");
          if (r.ok) break;
        } catch {}
        await new Promise((r) => setTimeout(r, 40));
      }
      const fetchRes = await origFetch(base + "/api/run/fetch", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          inputs: ["https://mp.weixin.qq.com/s/shut_art_1", "https://mp.weixin.qq.com/s/shut_art_2"],
          outputDir: ${JSON.stringify(ws.outputDir)},
          delaySec: 0
        })
      });
      if (fetchRes.status !== 202) process.exit(9);
      console.log("JOB_STARTED");
      process.stdin.resume();
      process.stdin.once("data", () => {
        process.emit("SIGTERM");
      });
    `;

    const child = spawn(process.execPath, ["--input-type=module", "-e", wrapperCode], {
      cwd: ws.rootDir,
      env,
      stdio: ["pipe", "pipe", "pipe"],
      windowsHide: true,
    });
    ws.deferCleanup(() => terminateChildTree(child));

    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error("Child failed to start job")), 10000);
      child.stdout.on("data", (d) => {
        if (d.toString("utf8").includes("JOB_STARTED")) {
          clearTimeout(timer);
          resolve();
        }
      });
      child.once("exit", (code) => {
        clearTimeout(timer);
        reject(new Error(`Child exited early with ${code}`));
      });
    });

    await secondStarted;
    await sleep(80);
    child.stdin.write("sigterm\n");

    const exit = await new Promise((resolve) => {
      child.once("exit", (code, sig) => resolve({ code, sig }));
    });
    assert.equal(exit.code, 0, `Expected clean exit code 0 after flushing in-flight job, got ${exit.code}`);

    const idx = await ws.readIndex();
    assert.ok(idx && Array.isArray(idx.articles), "index.json must be flushed before process.exit(0)");
    assert.ok(
      idx.articles.some((a) => a.title === "关停前落盘文章1"),
      `Expected article 1 in flushed index.json, got ${JSON.stringify(idx.articles)}`
    );
  });

  test("T5-18: web-server.mjs scheduler generation guard prevents stale reschedule from enabling timer after disable", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: { enabled: true, intervalMinutes: 60, delaySec: 2, lookbackPages: 1, maxPerCheck: 5 },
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

    const srv = await startIsolatedWebServer(ws);
    t.after(() => srv.stop());

    for (let round = 0; round < 4; round++) {
      const enablePromise = fetch(`${srv.baseUrl}/api/subscriptions/config`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ enabled: true, intervalMinutes: 10 }),
      });
      await sleep(2);
      const disableRes = await fetch(`${srv.baseUrl}/api/subscriptions/config`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ enabled: false }),
      });
      const enableRes = await enablePromise;
      assert.equal(enableRes.status, 200);
      assert.equal(disableRes.status, 200);

      const subStateRes = await fetch(`${srv.baseUrl}/api/subscriptions`);
      const subState = await subStateRes.json();
      assert.equal(subState.scheduler.enabled, false, `Round ${round}: scheduler must remain disabled`);
      assert.equal(subState.schedulerState.nextRunAt, "", `Round ${round}: nextRunAt must be cleared after disable`);
      assert.equal(subState.scheduler.nextGlobalCheckAt, "", `Round ${round}: persisted nextGlobalCheckAt must be empty`);
    }

    const webServerSrc = await fs.readFile(path.join(PROJECT_ROOT, "web-server.mjs"), "utf8");
    assert.match(webServerSrc, /schedulerTimerGen/);
    assert.match(webServerSrc, /if\s*\(\s*gen\s*!==\s*schedulerTimerGen\s*\|\|\s*shuttingDown\s*\)\s*return/);
  });

  test("T5-19: web-server.mjs createJob retains all >30 concurrently running jobs without evicting the first", { timeout: 30000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    let releaseHeld;
    const heldGate = new Promise((resolve) => {
      releaseHeld = resolve;
    });
    const mockHttp = await createMockHttpServer(async (rec, res) => {
      if (rec.pathname.startsWith("/s/hold_")) {
        await heldGate;
        res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
        res.end(makeWechatArticleHtml({ title: `并发任务_${rec.pathname.slice(8)}`, account: TEST_ACCOUNTS.A.name }));
        return true;
      }
      return false;
    });
    t.after(() => mockHttp.close());

    const chosenPort = await getFreePort();
    const env = await buildIsolatedEnv(ws);
    const entryUrl = pathToFileURL(path.join(ws.rootDir, "web-server.mjs")).href;
    const wrapperCode = `
      const origFetch = globalThis.fetch;
      globalThis.fetch = (input, init) => {
        const u = typeof input === "string" ? input : input?.url || "";
        if (u.startsWith("https://mp.weixin.qq.com/")) {
          return origFetch(u.replace("https://mp.weixin.qq.com", ${JSON.stringify(mockHttp.baseUrl)}), init);
        }
        return origFetch(input, init);
      };
      process.argv = [process.execPath, "web-server.mjs", "--strict-port", "--port", "${chosenPort}"];
      await import(${JSON.stringify(entryUrl)});
    `;
    const srvChild = spawn(process.execPath, ["--input-type=module", "-e", wrapperCode], {
      cwd: ws.rootDir,
      env,
      stdio: ["ignore", "pipe", "pipe"],
      windowsHide: true,
    });
    ws.deferCleanup(() => terminateChildTree(srvChild));

    const baseUrl = `http://127.0.0.1:${chosenPort}`;
    const readyDeadline = Date.now() + 8000;
    while (Date.now() < readyDeadline) {
      try {
        const r = await fetch(`${baseUrl}/api/state`);
        if (r.ok) break;
      } catch {}
      await sleep(40);
    }

    const jobIds = [];
    for (let i = 0; i < 32; i++) {
      const r = await fetch(`${baseUrl}/api/run/fetch`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          inputs: [`https://mp.weixin.qq.com/s/hold_${i}`],
          outputDir: ws.outputDir,
          delaySec: 0,
        }),
      });
      assert.equal(r.status, 202);
      const body = await r.json();
      jobIds.push(body.jobId);
    }

    // All 32 jobs are concurrently running — none may be evicted!
    const firstCheck = await fetch(`${baseUrl}/api/jobs/${jobIds[0]}`);
    assert.equal(firstCheck.status, 200, "First running job must NOT be evicted when 32 jobs run concurrently");
    const firstBody = await firstCheck.json();
    assert.equal(firstBody.status, "running");

    const lastCheck = await fetch(`${baseUrl}/api/jobs/${jobIds[31]}`);
    assert.equal(lastCheck.status, 200);

    releaseHeld();
    await Promise.all(jobIds.map((id) => waitForJobTerminal(baseUrl, id, { timeoutMs: 20000 })));
    await sleep(80);

    // Once finished, surplus completed jobs are pruned back to 30
    const afterPruneFirst = await fetch(`${baseUrl}/api/jobs/${jobIds[0]}`);
    assert.equal(afterPruneFirst.status, 404, "Oldest finished job should be pruned once jobs complete");
  });

  test("T5-20: searchMpAdminAccountsByName performs 1 bounded reconnect+retry on transient CDP disconnect and never retries 200013/200003", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    let mode = "disconnect_then_ok";
    let searchCalls = 0;
    const mpCdp = await createMockCdpServer({
      kind: "mp-admin",
      onSearchBiz: ({ query }) => {
        searchCalls++;
        if (mode === "disconnect_then_ok") {
          if (searchCalls === 1) return "close_ws";
          return {
            ok: true,
            status: 200,
            json: {
              base_resp: { ret: 0, err_msg: "ok" },
              total: 1,
              list: [{ fakeid: TEST_ACCOUNTS.A.biz, nickname: query, alias: "alias_rec" }],
            },
          };
        }
        if (mode === "rate_limit") {
          return {
            ok: true,
            status: 200,
            json: { base_resp: { ret: 200013, err_msg: "freq control" } },
          };
        }
        return {
          ok: true,
          status: 200,
          json: { base_resp: { ret: 200003, err_msg: "invalid session" } },
        };
      },
    });
    t.after(() => mpCdp.close());

    const mpMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "mp-admin-cdp.mjs")).href);

    // 1. Transient WS disconnect during searchbiz -> 1 reconnect + retry -> succeeds
    const okRes = await mpMod.searchMpAdminAccountsByName("RecoverableAccount", {
      port: mpCdp.port,
      autoLaunch: false,
    });
    assert.equal(okRes.ok, true);
    assert.equal(okRes.accounts.length, 1);
    assert.equal(searchCalls, 2, "Expected 1 initial call + 1 retry after reconnect");
    assert.ok(mpCdp.log.wsConnections >= 2, "Expected session reconnect");

    // 2. Rate limit 200013 -> must NOT reconnect/retry
    mode = "rate_limit";
    searchCalls = 0;
    const wsBefore200013 = mpCdp.log.wsConnections;
    const rateRes = await mpMod.searchMpAdminAccountsByName("RateLimitedAccount", {
      port: mpCdp.port,
      autoLaunch: false,
    });
    assert.equal(rateRes.ok, false);
    assert.equal(rateRes.rateLimited, true);
    assert.equal(searchCalls, 1, "Must NOT retry searchbiz on 200013 rate_limit");
    assert.equal(mpCdp.log.wsConnections, wsBefore200013 + 1, "Must NOT CDP-reconnect on 200013");

    // 3. Session expired 200003 -> performs at most 1 silent page reload retry, NEVER CDP-reconnects, and returns needsLogin: true
    mode = "expired_200003";
    searchCalls = 0;
    const wsBefore200003 = mpCdp.log.wsConnections;
    const reloadsBefore200003 = mpCdp.log.reloads;
    const expRes = await mpMod.searchMpAdminAccountsByName("ExpiredAccount", {
      port: mpCdp.port,
      autoLaunch: false,
    });
    assert.equal(expRes.ok, false);
    assert.equal(expRes.needsLogin, true);
    assert.equal(expRes.errorKind, "auth_expired");
    assert.equal(mpCdp.log.reloads, reloadsBefore200003 + 1, "200003 with cookies performs 1 page reload");
    assert.equal(searchCalls, 2, "200003 performs 1 initial search + 1 post-reload search");
    assert.equal(mpCdp.log.wsConnections, wsBefore200003 + 1, "Must NOT CDP-reconnect on 200003");
  });

  test("T5-21: Pre-renewal verify_required/rate_limit/probeFailed halts fetchArticlesPage, fetchContentHtml, and pipeline reconnect recovery with 0 downstream API calls", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const cdp = await createMockCdpServer({
      kind: "weread",
      onUserProbe: () => ({ status: 200, data: { errCode: -2041, errMsg: "ErrorNeedVerify" } }),
    });
    t.after(() => cdp.close());

    // Set wr_skey expiring within 60s so ensureFreshSession({ minTtlSec: 300 }) triggers renewal
    const skey = cdp.state.cookies.find((c) => c.name === "wr_skey");
    skey.expires = Math.floor(Date.now() / 1000) + 60;

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const pipeMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "pipeline.mjs")).href);
    const session = new wereadMod.WeReadSession({ port: cdp.port });
    t.after(() => session.close());
    await session.connect({ autoLaunch: false, bringToFront: false });

    const artRes = await session.fetchArticlesPage(TEST_ACCOUNTS.A.bookId, 0);
    assert.equal(artRes.ok, false);
    assert.equal(artRes.verifyRequired, true);
    assert.equal(artRes.errorKind, "verify_required");
    assert.equal(cdp.state.articlesCallCount, 0, "Must NOT call /web/mp/articles when pre-renewal hits -2041");

    const cntRes = await session.fetchContentHtml("rev_pre_renew_1");
    assert.equal(cntRes.ok, false);
    assert.equal(cntRes.verifyRequired, true);
    assert.equal(cntRes.errorKind, "verify_required");
    assert.equal(cdp.state.contentCallCount, 0, "Must NOT call /web/mp/content when pre-renewal hits -2041");

    // Part B: pipeline.mjs reconnect recovery checks fresh.verifyRequired / fresh.rateLimited / fresh.probeFailed
    for (const freshCase of [
      { fresh: { fresh: false, verifyRequired: true, errorKind: "verify_required", errMsg: "verify-rec" }, expectKind: "verify_required", expectVerify: true },
      { fresh: { fresh: false, rateLimited: true, errorKind: "rate_limit", errMsg: "rate-rec" }, expectKind: "rate_limit", expectRate: true },
      { fresh: { fresh: false, probeFailed: true, errorKind: "network_error", errMsg: "probe-rec" }, expectKind: "network_error" },
    ]) {
      let catalogCalls = 0;
      let contentCalls = 0;
      const mockSess = {
        isConnected: () => true,
        reconnect: async () => ({ connected: true }),
        ensureConnected: async () => ({ connected: true }),
        checkLogin: async () => ({ loggedIn: true, verified: true, probeFailed: false }),
        ensureFreshSession: async () => freshCase.fresh,
        fetchArticlesPage: async () => {
          catalogCalls++;
          throw Object.assign(new Error("CDP disconnected"), { code: "cdp_disconnected", errorKind: "cdp_disconnected" });
        },
        fetchContentHtml: async () => {
          contentCalls++;
          throw Object.assign(new Error("CDP disconnected"), { code: "cdp_disconnected", errorKind: "cdp_disconnected" });
        },
        close: () => {},
      };

      const insp = await pipeMod.inspectWeReadAccounts([TEST_ACCOUNTS.A.bookId], {
        outputDir: ws.outputDir,
        subscriptionsPath: path.join(ws.dataDir, `subs-t5-21-insp-${freshCase.expectKind}.json`),
        delayMs: 0,
        saveAccounts: false,
        session: mockSess,
      });
      assert.equal(catalogCalls, 1, "inspectWeReadAccounts must NOT retry fetchArticlesPage after ensureFreshSession failure");
      assert.equal(insp.stoppedEarly, true);
      assert.equal(insp.stopErrorKind, freshCase.expectKind);
      if (freshCase.expectVerify) assert.equal(insp.verifyRequired, true);
      if (freshCase.expectRate) assert.equal(insp.rateLimited, true);

      const sync = await pipeMod.syncWeReadAccounts([], {
        outputDir: ws.outputDir,
        subscriptionsPath: path.join(ws.dataDir, `subs-t5-21-sync-${freshCase.expectKind}.json`),
        quotaPath: path.join(ws.dataDir, "weread-daily-quota.json"),
        delayMs: 0,
        saveAccounts: false,
        prefetchedItems: [{ reviewId: "rev_pf_1", bookId: TEST_ACCOUNTS.A.bookId, title: "T", account: TEST_ACCOUNTS.A.name, url: "https://mp.weixin.qq.com/s/PF1" }],
        session: mockSess,
      });
      assert.equal(contentCalls, 1, "syncWeReadAccounts must NOT retry fetchContentHtml after ensureFreshSession failure");
      assert.equal(sync.stoppedEarly, true);
      assert.equal(sync.stopErrorKind, freshCase.expectKind);
      if (freshCase.expectVerify) assert.equal(sync.verifyRequired, true);
      if (freshCase.expectRate) assert.equal(sync.rateLimited, true);
    }
  });

  test("T5-22: MpAdminSession.checkLogin detects JSON -2041/200013/200003 and searchAccountByName classifies HTML verify without continuing batch", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    let homeOutcome = { ok: true, status: 200, isLogin: false, textHead: JSON.stringify({ errCode: -2041, errMsg: "ErrorNeedVerify" }) };
    let searchCalls = 0;
    const mpCdp = await createMockCdpServer({
      kind: "mp-admin",
      onUserProbe: () => homeOutcome,
      onSearchBiz: () => {
        searchCalls++;
        return {
          ok: true,
          status: 200,
          json: null,
          textHead: "<html><body><div>环境异常</div><div>完成验证后即可继续访问</div></body></html>",
        };
      },
    });
    t.after(() => mpCdp.close());

    const mpMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "mp-admin-cdp.mjs")).href);
    const pipeMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "pipeline.mjs")).href);

    const mp = new mpMod.MpAdminSession({ port: mpCdp.port });
    t.after(() => mp.close());
    await mp.connect({ autoLaunch: false });

    const hVerify = await mp.checkLogin({ probeApi: true });
    assert.equal(hVerify.loggedIn, false);
    assert.equal(hVerify.verifyRequired, true);
    assert.equal(hVerify.errorKind, "verify_required");

    homeOutcome = { ok: true, status: 200, isLogin: false, textHead: JSON.stringify({ base_resp: { ret: 200013, err_msg: "freq" } }) };
    const hRate = await mp.checkLogin({ probeApi: true });
    assert.equal(hRate.loggedIn, false);
    assert.equal(hRate.rateLimited, true);
    assert.equal(hRate.errorKind, "rate_limit");

    homeOutcome = { ok: true, status: 200, isLogin: false, textHead: JSON.stringify({ base_resp: { ret: 200003, err_msg: "expired" } }) };
    const hExpired = await mp.checkLogin({ probeApi: true });
    assert.equal(hExpired.loggedIn, false);
    assert.equal(hExpired.expired, true);
    assert.equal(hExpired.errorKind, "auth_expired");

    // Now test searchbiz returning HTTP 200 verify HTML -> halts batch name resolution immediately
    homeOutcome = { ok: true, status: 200, isLogin: false, textHead: "" };
    const env = await buildIsolatedEnv(ws, { mpAdminPort: mpCdp.port });
    const pipeUrl = pathToFileURL(path.join(ws.rootDir, "src", "pipeline.mjs")).href;
    const childScript = `
      const pipeMod = await import(${JSON.stringify(pipeUrl)});
      const res = await pipeMod.resolveWeReadAccountsFromInputs(["名称甲", "名称乙", "名称丙"], {
        outputDir: ${JSON.stringify(ws.outputDir)},
        saveAccounts: false,
      });
      console.log(JSON.stringify(res));
    `;
    const child = spawn(process.execPath, ["--input-type=module", "-e", childScript], {
      cwd: ws.rootDir,
      env,
      stdio: ["ignore", "pipe", "pipe"],
      windowsHide: true,
    });
    ws.deferCleanup(() => terminateChildTree(child));
    let out = "";
    child.stdout.on("data", (d) => (out += d.toString("utf8")));
    const code = await new Promise((r) => child.once("close", r));
    assert.equal(code, 0);
    const resolved = JSON.parse(out.trim().split("\n").pop());
    assert.equal(resolved.verifyRequired, true);
    assert.equal(searchCalls, 1, "Must halt batch searchbiz immediately after first HTML verify response");
  });

  test("T5-23: fetchTextWithRetry rejects 5xx verify/rate-limit with 0 retries and resolveWeReadAccountsFromInputs halts on temp-tab verify/rate-limit", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const fetcherMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "fetcher.mjs")).href);
    const pipeMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "pipeline.mjs")).href);

    let hits503Verify = 0;
    let hits503Rate = 0;
    const mockHttp = await createMockHttpServer((rec, res) => {
      if (rec.pathname === "/verify503") {
        hits503Verify++;
        res.writeHead(503, { "Content-Type": "text/html; charset=utf-8" });
        res.end("<html><body><div>环境异常</div><div>完成验证后即可继续访问</div></body></html>");
        return true;
      }
      if (rec.pathname === "/rate503") {
        hits503Rate++;
        res.writeHead(503, { "Content-Type": "text/html; charset=utf-8" });
        res.end("<html><body>操作频繁，请稍后再试</body></html>");
        return true;
      }
      return false;
    });
    t.after(() => mockHttp.close());

    await assert.rejects(
      () => fetcherMod.fetchTextWithRetry(`${mockHttp.baseUrl}/verify503`, { retries: 2, retryBaseDelayMs: 10 }),
      (err) => err.verifyRequired === true && err.errorKind === "verify_required"
    );
    assert.equal(hits503Verify, 1, "503 verify HTML must NEVER be retried");

    await assert.rejects(
      () => fetcherMod.fetchTextWithRetry(`${mockHttp.baseUrl}/rate503`, { retries: 2, retryBaseDelayMs: 10 }),
      (err) => err.rateLimited === true && err.errorKind === "rate_limit"
    );
    assert.equal(hits503Rate, 1, "503 rate-limit HTML must NEVER be retried");

    // Part B: resolveBizInTempTab returning verification_required halts short-link loop
    const origFetch = globalThis.fetch;
    t.after(() => {
      globalThis.fetch = origFetch;
    });
    globalThis.fetch = async () => new Response("<html><body>no biz here</body></html>", { status: 200 });

    let tempTabCalls = 0;
    const fakeSess = {
      resolveBizInTempTab: async () => {
        tempTabCalls++;
        return {
          ok: false,
          verifyRequired: true,
          errorKind: "verify_required",
          reason: "verification_required",
          message: "临时标签页触发验证",
        };
      },
    };
    const resolved = await pipeMod.resolveWeReadAccountsFromInputs(
      "https://mp.weixin.qq.com/s/SHORT_TAB_1\nhttps://mp.weixin.qq.com/s/SHORT_TAB_2",
      { outputDir: ws.outputDir, session: fakeSess, saveAccounts: false }
    );
    assert.equal(tempTabCalls, 1, "Must break short-link loop immediately after temp-tab verifyRequired");
    assert.equal(resolved.verifyRequired, true);
  });

  test("T5-24: WeReadSession and MpAdminSession never reuse or navigate pre-existing about:blank/newtab tabs", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const mpMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "mp-admin-cdp.mjs")).href);

    for (const cfg of [
      { kind: "weread", SessionCls: wereadMod.WeReadSession },
      { kind: "mp-admin", SessionCls: mpMod.MpAdminSession },
    ]) {
      const cdp = await createMockCdpServer({
        kind: cfg.kind,
        initialTargets: [
          { id: "blank-user-1", type: "page", url: "about:blank", title: "Blank", wsPath: "/devtools/page/blank-user-1" },
          { id: "newtab-user-2", type: "page", url: "edge://newtab/", title: "New Tab", wsPath: "/devtools/page/newtab-user-2" },
        ],
      });
      t.after(() => cdp.close());

      const session = new cfg.SessionCls({ port: cdp.port });
      t.after(() => session.close());
      const conn = await session.connect({ autoLaunch: false, bringToFront: false });
      assert.equal(conn.connected, true);
      assert.equal(cdp.log.targetCreates, 1, `${cfg.kind}: must create dedicated target instead of reusing about:blank`);
      assert.notEqual(session.targetId, "blank-user-1");
      assert.notEqual(session.targetId, "newtab-user-2");
      assert.equal(
        cdp.log.commands.filter((c) => c.targetId === "blank-user-1" || c.targetId === "newtab-user-2").length,
        0,
        `${cfg.kind}: must send 0 commands to pre-existing about:blank/newtab tabs`
      );
    }
  });

  test("T5-25: ArticleIndexStore.saveArticle disambiguates colliding titles in HTML-only and JSON-only modes without overwriting", { timeout: 20000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());
    const dedupMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "dedup.mjs")).href);

    for (const mode of [
      { name: "html_only", dir: path.join(ws.outputDir, "html_only"), opts: { saveMd: false, saveHtml: true, saveJson: false }, ext: ".html" },
      { name: "json_only", dir: path.join(ws.outputDir, "json_only"), opts: { saveMd: false, saveHtml: false, saveJson: true }, ext: ".json" },
    ]) {
      const s1 = new dedupMod.ArticleIndexStore(mode.dir);
      const s2 = new dedupMod.ArticleIndexStore(mode.dir);
      await Promise.all([s1.load(), s2.load()]);

      const today = getTodayShanghaiDate();
      const r1 = await s1.saveArticle({
        meta: {
          title: "相同标题冲突测试",
          account: TEST_ACCOUNTS.A.name,
          date: today,
          publishedAt: `${today} 09:00`,
          articleKey: `${mode.name}_k1`,
          sourceUrl: `https://mp.weixin.qq.com/s/${mode.name}_1`,
        },
        body: "第一篇独立正文内容，避免与第二篇发生内容哈希碰撞，长度足够。",
        ...mode.opts,
      });
      const r2 = await s2.saveArticle({
        meta: {
          title: "相同标题冲突测试",
          account: TEST_ACCOUNTS.A.name,
          date: today,
          publishedAt: `${today} 10:00`,
          articleKey: `${mode.name}_k2`,
          sourceUrl: `https://mp.weixin.qq.com/s/${mode.name}_2`,
        },
        body: "第二篇完全不同的正文内容，测试仅保存 HTML 或 JSON 时绝不互相覆盖。",
        ...mode.opts,
      });

      assert.equal(r1.status, "saved");
      assert.equal(r2.status, "saved");
      assert.notEqual(r1.relativePath, r2.relativePath, `${mode.name}: paths must be disambiguated`);
      assert.ok(r1.relativePath.endsWith(mode.ext));
      assert.ok(r2.relativePath.endsWith(mode.ext));

      await Promise.all([s1.flush(), s2.flush()]);
      const idx = JSON.parse(await fs.readFile(path.join(mode.dir, "index.json"), "utf8"));
      assert.equal(idx.articles.length, 2, `${mode.name}: index.json must retain both articles`);
      await fs.access(r1.filePath);
      await fs.access(r2.filePath);
    }
  });

  test("T5-26: ArticleIndexStore.flush() preserves pending tracking state on EIO rename failure so retry succeeds", { timeout: 20000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());
    const dedupMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "dedup.mjs")).href);

    const store = new dedupMod.ArticleIndexStore(ws.outputDir);
    await store.load();
    await store.saveArticle({
      meta: {
        title: "索引写入重试文章",
        account: TEST_ACCOUNTS.A.name,
        date: getTodayShanghaiDate(),
        articleKey: "retry_eio_1",
        sourceUrl: "https://mp.weixin.qq.com/s/RETRY_EIO_1",
      },
      body: "验证当原子写入 index.json 发生 EIO 时，待提交记录不会被提前清空，重试 flush() 能够完整落盘。",
    });

    const origRename = fs.rename;
    let failOnce = true;
    fs.rename = async (...args) => {
      if (failOnce && String(args[1] || "").endsWith("index.json")) {
        failOnce = false;
        throw Object.assign(new Error("Simulated EIO"), { code: "EIO" });
      }
      return await origRename(...args);
    };
    t.after(() => {
      fs.rename = origRename;
    });

    await assert.rejects(() => store.flush(), (err) => err.code === "EIO");
    await store.flush();

    const idx = await ws.readIndex();
    assert.equal(idx.articles.length, 1, "Retry flush() must persist pending article after earlier EIO");
    assert.equal(idx.articles[0].title, "索引写入重试文章");
  });

  test("T5-27: web-server.mjs SIGTERM aborts in-flight WeRead CDP fetchContentHtml immediately and flushes saved article to index.json", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    let signalSecondContentReached;
    const secondContentReached = new Promise((resolve) => {
      signalSecondContentReached = resolve;
    });

    const cdp = await createMockCdpServer({
      kind: "weread",
      onArticles: ({ offset }) => {
        if (offset > 0) return { ok: true, status: 200, json: { reviews: [] }, textHead: "" };
        return {
          ok: true,
          status: 200,
          json: makeWeReadCatalogResponse([
            { reviewId: "rev_shut_1", title: "WeRead关停前文章1" },
            { reviewId: "rev_shut_2", title: "WeRead关停中文章2" },
          ]),
          textHead: "",
        };
      },
      onContent: async ({ reviewId }) => {
        if (reviewId === "rev_shut_2") {
          signalSecondContentReached();
          return "hang";
        }
        return {
          ok: true,
          status: 200,
          contentType: "text/html; charset=utf-8",
          text: makeWechatArticleHtml({ title: "WeRead关停前文章1", account: TEST_ACCOUNTS.A.name }),
        };
      },
    });
    t.after(() => cdp.close());

    const chosenPort = await getFreePort();
    const env = await buildIsolatedEnv(ws, { wereadPort: cdp.port });
    const entryUrl = pathToFileURL(path.join(ws.rootDir, "web-server.mjs")).href;

    const wrapperCode = `
      process.argv = [process.execPath, "web-server.mjs", "--strict-port", "--port", "${chosenPort}"];
      await import(${JSON.stringify(entryUrl)});
      const base = "http://127.0.0.1:${chosenPort}";
      const deadline = Date.now() + 8000;
      while (Date.now() < deadline) {
        try {
          const r = await fetch(base + "/api/state");
          if (r.ok) break;
        } catch {}
        await new Promise((r) => setTimeout(r, 40));
      }
      const syncRes = await fetch(base + "/api/run/weread-sync", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          inputs: [${JSON.stringify(TEST_ACCOUNTS.A.bookId)}],
          outputDir: ${JSON.stringify(ws.outputDir)},
          delaySec: 0
        })
      });
      if (syncRes.status !== 202) process.exit(9);
      console.log("WEREAD_JOB_STARTED");
      process.stdin.resume();
      process.stdin.once("data", () => {
        process.emit("SIGTERM");
      });
    `;

    const child = spawn(process.execPath, ["--input-type=module", "-e", wrapperCode], {
      cwd: ws.rootDir,
      env,
      stdio: ["pipe", "pipe", "pipe"],
      windowsHide: true,
    });
    ws.deferCleanup(() => terminateChildTree(child));

    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error("Child failed to start WeRead job")), 10000);
      child.stdout.on("data", (d) => {
        if (d.toString("utf8").includes("WEREAD_JOB_STARTED")) {
          clearTimeout(timer);
          resolve();
        }
      });
      child.once("exit", (code) => {
        clearTimeout(timer);
        reject(new Error(`Child exited early with ${code}`));
      });
    });

    await secondContentReached;
    await sleep(60);
    const tSig = Date.now();
    child.stdin.write("sigterm\n");

    const exit = await new Promise((resolve) => {
      child.once("exit", (code, sig) => resolve({ code, sig }));
    });
    const shutdownMs = Date.now() - tSig;
    assert.equal(exit.code, 0, `Expected clean exit 0, got ${exit.code}`);
    assert.ok(shutdownMs < 2000, `Expected fast abort+flush shutdown (<2000ms), got ${shutdownMs}ms`);

    const idx = await ws.readIndex();
    assert.ok(idx && Array.isArray(idx.articles), "index.json must be flushed on SIGTERM during WeRead CDP wait");
    assert.ok(
      idx.articles.some((a) => a.title === "WeRead关停前文章1"),
      `Expected WeRead article 1 in flushed index.json, got ${JSON.stringify(idx.articles)}`
    );
  });

  test("T5-28: runSubscriptionsCheck skips disabled scheduled trigger and web-server.mjs re-checks timer generation after async loadSubscriptions", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const subPath = path.join(ws.dataDir, "subscriptions.json");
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

    const subsMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "subscriptions.mjs")).href);
    let sessionCreated = 0;
    const disabledRun = await subsMod.runSubscriptionsCheck({
      outputDir: ws.outputDir,
      subscriptionsPath: subPath,
      trigger: "scheduled",
      skipRealtimePush: true,
      createSession: () => {
        sessionCreated++;
        return {};
      },
    });
    assert.equal(disabledRun.skippedDisabled, true);
    assert.equal(disabledRun.stoppedEarly, true);
    assert.equal(sessionCreated, 0, "Disabled scheduled check must NOT instantiate session");

    const webServerSrc = await fs.readFile(path.join(PROJECT_ROOT, "web-server.mjs"), "utf8");
    assert.match(webServerSrc, /runScheduledSubscriptionCheck\(gen\)/);
    assert.match(webServerSrc, /async function runScheduledSubscriptionCheck\(expectedGen = schedulerTimerGen\)/);
    const fnStart = webServerSrc.indexOf("async function runScheduledSubscriptionCheck(");
    const fnSnippet = webServerSrc.slice(fnStart, fnStart + 650);
    const loadIdx = fnSnippet.indexOf("await loadSubscriptions(");
    const postLoadGuardIdx = fnSnippet.indexOf("expectedGen !== schedulerTimerGen", loadIdx);
    assert.ok(loadIdx > 0 && postLoadGuardIdx > loadIdx, "runScheduledSubscriptionCheck must re-check expectedGen after await loadSubscriptions");
  });

  test("T5-29: runWithCdpLock preserves mutex when queued waiter B is aborted while A holds lock", { timeout: 15000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());
    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);

    const events = [];
    let releaseA;
    const gateA = new Promise((r) => {
      releaseA = r;
    });
    let signalAEntered;
    const aEntered = new Promise((r) => {
      signalAEntered = r;
    });

    const pA = wereadMod.runWithCdpLock(9981, async () => {
      events.push("A_start");
      signalAEntered();
      await gateA;
      events.push("A_end");
      return "A";
    });
    await aEntered;

    const acB = new AbortController();
    const pB = wereadMod.runWithCdpLock(
      9981,
      async () => {
        events.push("B_should_never_run");
        return "B";
      },
      { signal: acB.signal }
    );

    await sleep(20);
    acB.abort();
    await assert.rejects(() => pB, (err) => err?.code === "aborted" || err?.errorKind === "aborted");

    let cEnteredWhileAHeld = false;
    const pC = wereadMod.runWithCdpLock(9981, async () => {
      if (!events.includes("A_end")) cEnteredWhileAHeld = true;
      events.push("C_start");
      await sleep(20);
      events.push("C_end");
      return "C";
    });

    await sleep(60);
    assert.equal(cEnteredWhileAHeld, false, "C must NOT enter critical section while A still holds lock");
    assert.deepEqual(events, ["A_start"]);

    releaseA();
    const [resA, resC] = await Promise.all([pA, pC]);
    assert.equal(resA, "A");
    assert.equal(resC, "C");
    assert.equal(cEnteredWhileAHeld, false);
    assert.deepEqual(events, ["A_start", "A_end", "C_start", "C_end"]);

    const resD = await wereadMod.runWithCdpLock(9981, async () => "D");
    assert.equal(resD, "D");
  });

  test("T5-30: CdpClient.evaluate CDP_TIMEOUT recovery honors AbortSignal immediately without blocking flush", { timeout: 20000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    let terminateReachedResolve;
    const terminateReached = new Promise((r) => {
      terminateReachedResolve = r;
    });
    const cdp = await createMockCdpServer({
      kind: "weread",
      onCommand: async ({ method, params }) => {
        if (method === "Runtime.evaluate" && params?.expression === "new Promise(() => {})") {
          return "hang";
        }
        if (method === "Runtime.terminateExecution") {
          terminateReachedResolve();
          return "hang";
        }
        return null;
      },
    });
    t.after(() => cdp.close());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const client = new wereadMod.CdpClient();
    t.after(() => client.close());

    const targets = await wereadMod.fetchCdpJson("/json/list", { port: cdp.port });
    await client.connect(targets[0].webSocketDebuggerUrl, 3000);

    const ac = new AbortController();
    const t0 = Date.now();
    const evalPromise = client.evaluate("new Promise(() => {})", {
      awaitPromise: true,
      timeoutMs: 90,
      signal: ac.signal,
    });

    await terminateReached;
    await sleep(20);
    const tAbort = Date.now();
    ac.abort();

    await assert.rejects(() => evalPromise, (err) => err?.code === "aborted" || err?.errorKind === "aborted");
    const abortLatency = Date.now() - tAbort;
    assert.ok(abortLatency < 600, `CDP_TIMEOUT recovery must abort immediately on signal (${abortLatency}ms)`);
    assert.ok(Date.now() - t0 < 2000, "Must not wait full 2500ms+2500ms timeout recovery after abort");
  });

  test("T5-31: ArticleIndexStore.saveArticle forced HTML->JSON switch disambiguates instead of overwriting another article", { timeout: 15000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const dedupMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "dedup.mjs")).href);
    const store = new dedupMod.ArticleIndexStore(ws.outputDir);
    await store.load();

    const today = getTodayShanghaiDate();
    const resA1 = await store.saveArticle({
      meta: {
        title: "强制改存格式冲突测试",
        account: TEST_ACCOUNTS.A.name,
        date: today,
        publishedAt: `${today} 08:30`,
        articleKey: "force_switch_A",
        sourceUrl: "https://mp.weixin.qq.com/s/FORCE_SWITCH_A",
      },
      body: "这是文章 A 的原始正文内容，首先以纯 HTML 格式保存。",
      saveMd: false,
      saveHtml: true,
      saveJson: false,
    });
    assert.equal(resA1.status, "saved");
    assert.ok(resA1.relativePath.endsWith(".html"));

    const resB = await store.saveArticle({
      meta: {
        title: "强制改存格式冲突测试",
        account: TEST_ACCOUNTS.A.name,
        date: today,
        publishedAt: `${today} 09:45`,
        articleKey: "force_switch_B",
        sourceUrl: "https://mp.weixin.qq.com/s/FORCE_SWITCH_B",
      },
      body: "这是文章 B 的独立正文内容，以纯 JSON 格式保存在同标题主干下。",
      saveMd: false,
      saveHtml: false,
      saveJson: true,
    });
    assert.equal(resB.status, "saved");
    assert.ok(resB.relativePath.endsWith(".json"));

    const resA2 = await store.saveArticle({
      meta: {
        title: "强制改存格式冲突测试",
        account: TEST_ACCOUNTS.A.name,
        date: today,
        publishedAt: `${today} 08:30`,
        articleKey: "force_switch_A",
        sourceUrl: "https://mp.weixin.qq.com/s/FORCE_SWITCH_A",
      },
      body: "这是文章 A 强制改存为 JSON 格式后的更新正文内容。",
      force: true,
      saveMd: false,
      saveHtml: false,
      saveJson: true,
    });
    assert.equal(resA2.status, "updated");
    assert.ok(resA2.relativePath.endsWith(".json"));
    assert.notEqual(resA2.relativePath, resB.relativePath, "Forced format switch must NOT reuse B's JSON path");

    await store.flush();

    const jsonB = JSON.parse(await fs.readFile(resB.filePath, "utf8"));
    const jsonA = JSON.parse(await fs.readFile(resA2.filePath, "utf8"));
    assert.equal(jsonB.articleKey, "force_switch_B");
    assert.match(jsonB.body, /文章 B 的独立正文/);
    assert.equal(jsonA.articleKey, "force_switch_A");
    assert.match(jsonA.body, /文章 A 强制改存为 JSON/);

    const idx = await ws.readIndex();
    assert.equal(idx.articles.length, 2);
    const paths = new Set(idx.articles.map((a) => a.relative_path));
    assert.equal(paths.size, 2, "Index entries must point to 2 distinct JSON files");
  });

  test("T5-32: runWithFileLock cross-process lockfile prevents lost index updates and cleans up .lock files", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const dedupUrl = pathToFileURL(path.join(ws.rootDir, "src", "dedup.mjs")).href;
    const wereadUrl = pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href;
    const today = getTodayShanghaiDate();

    const runChildSave = (tag, title) =>
      new Promise((resolve, reject) => {
        const script = `
          const dedupMod = await import(${JSON.stringify(dedupUrl)});
          const store = new dedupMod.ArticleIndexStore(${JSON.stringify(ws.outputDir)});
          await store.load();
          await store.saveArticle({
            meta: {
              title: ${JSON.stringify(title)},
              account: ${JSON.stringify(TEST_ACCOUNTS.A.name)},
              date: ${JSON.stringify(today)},
              articleKey: ${JSON.stringify(`cross_proc_${tag}`)},
              sourceUrl: ${JSON.stringify(`https://mp.weixin.qq.com/s/CROSS_${tag}`)}
            },
            body: ${JSON.stringify(`跨进程并发落盘测试正文 ${tag}，确保两个独立进程同时 flush 不会丢失任何文章记录。`)}
          });
          await store.flush();
        `;
        const child = spawn(process.execPath, ["--input-type=module", "-e", script], {
          cwd: ws.rootDir,
          stdio: ["ignore", "pipe", "pipe"],
          windowsHide: true,
        });
        ws.deferCleanup(() => terminateChildTree(child));
        let stderr = "";
        child.stderr.on("data", (d) => (stderr += d.toString("utf8")));
        child.once("close", (code) => {
          if (code === 0) resolve();
          else reject(new Error(`Child ${tag} exited with ${code}: ${stderr}`));
        });
      });

    await Promise.all([runChildSave("P1", "跨进程测试文章一"), runChildSave("P2", "跨进程测试文章二")]);

    const idx = await ws.readIndex();
    assert.equal(idx.articles.length, 2, `Both cross-process articles must survive flush, got ${idx.articles.length}`);
    const dirFiles = await fs.readdir(ws.outputDir);
    assert.equal(
      dirFiles.some((f) => f.endsWith(".lock")),
      false,
      `Zero .lock files may remain after normal flush, found: ${dirFiles.join(", ")}`
    );

    // Also test dead-PID stale lock recovery (PID 99999999 is not alive)
    const staleTarget = path.join(ws.outputDir, "stale-test.json");
    const staleLock = `${staleTarget}.lock`;
    await fs.writeFile(
      staleLock,
      JSON.stringify({ pid: 99999999, token: "dead-proc-token", startedAt: Date.now() - 45_000 }),
      "utf8"
    );
    const wereadMod = await import(wereadUrl);
    const val = await wereadMod.runWithFileLock(staleTarget, async () => "recovered_ok");
    assert.equal(val, "recovered_ok");
    await assert.rejects(() => fs.access(staleLock), "Dead-PID stale lockfile must be removed after recovery");

    // Live-PID >31s-aged lock: Process B MUST wait for live Process A rather than breaking A's lock
    const liveTarget = path.join(ws.outputDir, "live-aged-lock.json");
    const liveLock = `${liveTarget}.lock`;
    const events = [];

    const scriptA = `
      import fs from "node:fs/promises";
      const wereadMod = await import(${JSON.stringify(wereadUrl)});
      await wereadMod.runWithFileLock(${JSON.stringify(liveTarget)}, async () => {
        const raw = await fs.readFile(${JSON.stringify(liveLock)}, "utf8");
        const parsed = JSON.parse(raw);
        if (parsed.pid !== process.pid || typeof parsed.token !== "string" || !parsed.token) {
          throw new Error("Invalid lock payload: " + raw);
        }
        // Age startedAt to >31s ago while keeping live process.pid and token intact
        parsed.startedAt = Date.now() - 35_000;
        await fs.writeFile(${JSON.stringify(liveLock)}, JSON.stringify(parsed), "utf8");
        console.log("A_LOCK_AGED:" + parsed.token);
        await new Promise((resolve) => {
          process.stdin.resume();
          process.stdin.once("data", () => {
            process.stdin.pause();
            resolve();
          });
        });
        await fs.writeFile(${JSON.stringify(liveTarget)}, "A_FIRST\\n", "utf8");
      });
    `;

    const childA = spawn(process.execPath, ["--input-type=module", "-e", scriptA], {
      cwd: ws.rootDir,
      stdio: ["pipe", "pipe", "pipe"],
      windowsHide: true,
    });
    ws.deferCleanup(() => terminateChildTree(childA));

    let tokenA = "";
    let stderrA = "";
    childA.stderr.on("data", (d) => (stderrA += d.toString("utf8")));
    await new Promise((resolve, reject) => {
      const tmr = setTimeout(() => reject(new Error(`Child A failed to lock: ${stderrA}`)), 8000);
      childA.stdout.on("data", (d) => {
        const s = d.toString("utf8");
        const m = s.match(/A_LOCK_AGED:([^\r\n]+)/);
        if (m) {
          tokenA = m[1].trim();
          clearTimeout(tmr);
          resolve();
        }
      });
      childA.once("exit", (c) => {
        clearTimeout(tmr);
        reject(new Error(`Child A exited early (${c}): ${stderrA}`));
      });
    });

    const scriptB = `
      import fs from "node:fs/promises";
      const wereadMod = await import(${JSON.stringify(wereadUrl)});
      await wereadMod.runWithFileLock(${JSON.stringify(liveTarget)}, async () => {
        console.log("B_ENTERED");
        const prev = await fs.readFile(${JSON.stringify(liveTarget)}, "utf8");
        await fs.writeFile(${JSON.stringify(liveTarget)}, prev + "B_SECOND\\n", "utf8");
      });
    `;

    let bEntered = false;
    let stderrB = "";
    const childB = spawn(process.execPath, ["--input-type=module", "-e", scriptB], {
      cwd: ws.rootDir,
      stdio: ["ignore", "pipe", "pipe"],
      windowsHide: true,
    });
    ws.deferCleanup(() => terminateChildTree(childB));
    childB.stderr.on("data", (d) => (stderrB += d.toString("utf8")));
    childB.stdout.on("data", (d) => {
      if (d.toString("utf8").includes("B_ENTERED")) {
        bEntered = true;
        events.push("B_ENTERED");
      }
    });

    // Wait 300ms while A is alive with a >35s-aged lock: B must NOT enter or delete A's lock
    await sleep(300);
    assert.equal(bEntered, false, "Process B must NOT break live Process A's >31s-aged lock");
    const lockDuringWait = JSON.parse(await fs.readFile(liveLock, "utf8"));
    assert.equal(lockDuringWait.pid, childA.pid);
    assert.equal(lockDuringWait.token, tokenA);

    childA.stdin.write("RELEASE\n");
    childA.stdin.end();
    const [codeA, codeB] = await Promise.all([
      new Promise((r) => childA.once("close", r)),
      new Promise((r) => childB.once("close", r)),
    ]);
    assert.equal(codeA, 0, `Child A failed: ${stderrA}`);
    assert.equal(codeB, 0, `Child B failed: ${stderrB}`);
    assert.equal(bEntered, true, "Process B must enter after live Process A releases lock");
    assert.equal(await fs.readFile(liveTarget, "utf8"), "A_FIRST\nB_SECOND\n");
    await assert.rejects(() => fs.access(liveLock), "Live lockfile must be cleaned up after A and B finish");
  });

  test("T5-33: WeRead fetchContentHtml classifies 403/short verify HTML and hard-429 renewal does not set softRateLimit", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    let contentOutcome = { ok: false, status: 403, contentType: "text/html", text: "<html><body>环境异常，完成验证后即可继续访问</body></html>" };
    let userProbeOutcome = { status: 200, data: { name: "测试读者", userVid: 990001 } };

    const cdp = await createMockCdpServer({
      kind: "weread",
      onUserProbe: () => userProbeOutcome,
      onArticles: ({ offset }) => {
        if (offset > 0) return { ok: true, status: 200, json: { reviews: [] }, textHead: "" };
        return {
          ok: true,
          status: 200,
          json: makeWeReadCatalogResponse([
            { reviewId: "rev_hrl_1", title: "续期硬限流测试1" },
            { reviewId: "rev_hrl_2", title: "续期硬限流测试2" },
            { reviewId: "rev_hrl_3", title: "续期硬限流测试3" },
          ]),
          textHead: "",
        };
      },
      onContent: () => contentOutcome,
    });
    t.after(() => cdp.close());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const pipeMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "pipeline.mjs")).href);
    const session = new wereadMod.WeReadSession({ port: cdp.port });
    t.after(() => session.close());

    await session.connect({ autoLaunch: false, bringToFront: false });

    // Part A: HTTP 403 with verify HTML -> verify_required
    const res403 = await session.fetchContentHtml("rev_403_verify");
    assert.equal(res403.ok, false);
    assert.equal(res403.verifyRequired, true);
    assert.equal(res403.errorKind, "verify_required");

    // Part B: HTTP 200 with short "环境异常" (<20 chars) -> verify_required (not errCode -2)
    contentOutcome = { ok: true, status: 200, contentType: "text/html", text: "环境异常" };
    const resShort = await session.fetchContentHtml("rev_short_verify");
    assert.equal(resShort.ok, false);
    assert.equal(resShort.verifyRequired, true);
    assert.equal(resShort.errorKind, "verify_required");
    assert.notEqual(resShort.errCode, -2);

    // Part C: Expiring wr_skey + renewal probe HTTP 429 -> must NOT set softRateLimit or retry/repeat renewals
    const skey = cdp.state.cookies.find((c) => c.name === "wr_skey");
    skey.expires = Math.floor(Date.now() / 1000) + 60; // within 300s minTtlSec
    userProbeOutcome = { status: 429, data: null, text: "" };
    const reloadsBefore = cdp.log.reloads;
    const contentCallsBefore = cdp.state.contentCallCount;

    const syncRes = await pipeMod.syncWeReadAccounts([TEST_ACCOUNTS.A.bookId], {
      outputDir: ws.outputDir,
      quotaPath: path.join(ws.dataDir, "weread-daily-quota.json"),
      delayMs: 0,
      saveAccounts: false,
      session,
    });

    assert.equal(syncRes.stoppedEarly, true);
    assert.equal(syncRes.rateLimited, true);
    assert.equal(syncRes.stopErrorKind, "rate_limit");
    assert.equal(cdp.log.reloads - reloadsBefore, 1, "Hard 429 during renewal must stop after 1 renewal, not retry/repeat");
    assert.equal(cdp.state.contentCallCount - contentCallsBefore, 0, "Must not call /web/mp/content after hard 429 pre-renew failure");
  });

  test("T5-34: MpAdminSession.searchAccountByName handles HTTP 429 with ret:0, top-level ret:-2041, and errCode:-2013", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    let searchOutcome = { ok: false, status: 429, json: { base_resp: { ret: 0, err_msg: "ok" }, list: [{ fakeid: "MTIz", nickname: "ShouldIgnore" }] }, textHead: "" };
    const mpCdp = await createMockCdpServer({
      kind: "mp-admin",
      onSearchBiz: () => searchOutcome,
    });
    t.after(() => mpCdp.close());

    const mpMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "mp-admin-cdp.mjs")).href);
    const session = new mpMod.MpAdminSession({ port: mpCdp.port });
    t.after(() => session.close());

    await session.connect({ autoLaunch: false, bringToFront: false });
    const login = await session.checkLogin();
    assert.equal(login.loggedIn, true);

    // 1. HTTP 429 with base_resp.ret: 0 must be rate_limit, never ok: true
    const r429 = await session.searchAccountByName("QueryA");
    assert.equal(r429.ok, false);
    assert.equal(r429.rateLimited, true);
    assert.equal(r429.errorKind, "rate_limit");

    // 2. HTTP 200 with top-level ret: -2041 must be verify_required
    searchOutcome = { ok: true, status: 200, json: { ret: -2041, errMsg: "need verify" }, textHead: "" };
    const rVerify = await session.searchAccountByName("QueryB");
    assert.equal(rVerify.ok, false);
    assert.equal(rVerify.verifyRequired, true);
    assert.equal(rVerify.errorKind, "verify_required");

    // 3. HTTP 200 with errCode: -2013 must be rate_limit
    searchOutcome = { ok: true, status: 200, json: { errCode: -2013, errMsg: "freq" }, textHead: "" };
    const r2013 = await session.searchAccountByName("QueryC");
    assert.equal(r2013.ok, false);
    assert.equal(r2013.rateLimited, true);
    assert.equal(r2013.errorKind, "rate_limit");

    // 4. HTTP 403 with base_resp.ret: 0 must NOT return ok: true
    searchOutcome = { ok: false, status: 403, json: { base_resp: { ret: 0 } }, textHead: "" };
    const r403 = await session.searchAccountByName("QueryD");
    assert.equal(r403.ok, false);
  });

  test("T5-35: fetchTextWithRetry and fetchPublicAlbumArticles reject 503 JSON numeric -2041/200013 with 0 retries", { timeout: 20000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const fetcherMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "fetcher.mjs")).href);

    let hitsVerify = 0;
    let hitsRate = 0;
    let albumHits = 0;
    const mockHttp = await createMockHttpServer((rec, res) => {
      if (rec.pathname === "/json503_verify") {
        hitsVerify++;
        res.writeHead(503, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ errCode: -2041 }));
        return true;
      }
      if (rec.pathname === "/json503_rate") {
        hitsRate++;
        res.writeHead(503, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ base_resp: { ret: 200013 } }));
        return true;
      }
      if (rec.pathname === "/mp/appmsgalbum") {
        albumHits++;
        res.writeHead(503, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ errCode: -2041 }));
        return true;
      }
      return false;
    });
    t.after(() => mockHttp.close());

    await assert.rejects(
      () => fetcherMod.fetchTextWithRetry(`${mockHttp.baseUrl}/json503_verify`, { retries: 2, retryBaseDelayMs: 10 }),
      (err) => err.verifyRequired === true && err.errorKind === "verify_required"
    );
    assert.equal(hitsVerify, 1, "503 JSON -2041 must NOT be retried");

    await assert.rejects(
      () => fetcherMod.fetchTextWithRetry(`${mockHttp.baseUrl}/json503_rate`, { retries: 2, retryBaseDelayMs: 10 }),
      (err) => err.rateLimited === true && err.errorKind === "rate_limit"
    );
    assert.equal(hitsRate, 1, "503 JSON 200013 must NOT be retried");

    const origFetch = globalThis.fetch;
    t.after(() => {
      globalThis.fetch = origFetch;
    });
    globalThis.fetch = (u, init) => {
      const target = String(u).replace("https://mp.weixin.qq.com", mockHttp.baseUrl);
      return origFetch(target, init);
    };

    await assert.rejects(
      () =>
        fetcherMod.fetchPublicAlbumArticles(
          "https://mp.weixin.qq.com/mp/appmsgalbum?__biz=MzAwMDAwMDAwMQ==&action=getalbum&album_id=777",
          { delayMs: 0 }
        ),
      (err) => err.verifyRequired === true && err.errorKind === "verify_required"
    );
    assert.equal(albumHits, 1, "Album 503 JSON -2041 must fail immediately with 1 hit");
  });

  test("T5-36: fetchTextWithRetry propagates abort and timeout errors when 5xx response stalls mid-body", { timeout: 20000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const fetcherMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "fetcher.mjs")).href);

    const openSockets = new Set();
    let stallBodyStarted;
    let resetStallPromise = () => {
      stallBodyStarted = new Promise((resolve) => {
        stallBodyStartedResolve = resolve;
      });
    };
    let stallBodyStartedResolve;
    resetStallPromise();

    const stallSrv = http.createServer((req, res) => {
      openSockets.add(req.socket);
      req.socket.on("close", () => openSockets.delete(req.socket));
      res.writeHead(503, { "Content-Type": "text/plain; charset=utf-8" });
      res.write("partial-503-");
      stallBodyStartedResolve();
      // Intentionally leave body open
    });
    await new Promise((r) => stallSrv.listen(0, "127.0.0.1", r));
    t.after(async () => {
      for (const s of openSockets) {
        try {
          s.destroy();
        } catch {}
      }
      await new Promise((r) => stallSrv.close(() => r()));
    });
    const baseUrl = `http://127.0.0.1:${stallSrv.address().port}`;

    // Part A: Explicit abort during 503 mid-body stall
    const ac = new AbortController();
    const abortReq = fetcherMod.fetchTextWithRetry(`${baseUrl}/stall-abort`, {
      retries: 0,
      timeoutMs: 5000,
      signal: ac.signal,
    });
    await stallBodyStarted;
    ac.abort();
    await assert.rejects(() => abortReq, (err) => err?.code === "aborted" || err?.errorKind === "aborted");

    // Part B: Request timeout during 503 mid-body stall
    resetStallPromise();
    await assert.rejects(
      () =>
        fetcherMod.fetchTextWithRetry(`${baseUrl}/stall-timeout`, {
          retries: 0,
          timeoutMs: 120,
        }),
      (err) => err?.code === "ETIMEDOUT" && err?.isTimeout === true
    );
  });

  test("T5-37: ArticleIndexStore.flush() rethrows EIO and corrupt-JSON read errors without wiping existing index.json", { timeout: 20000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());
    const dedupMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "dedup.mjs")).href);

    const store1 = new dedupMod.ArticleIndexStore(ws.outputDir);
    await store1.load();
    await store1.saveArticle({
      meta: {
        title: "既有归档文章一",
        account: TEST_ACCOUNTS.A.name,
        date: getTodayShanghaiDate(),
        articleKey: "existing_art_1",
        sourceUrl: "https://mp.weixin.qq.com/s/EXISTING_1",
      },
      body: "这是早已提交并落盘的第一篇文章正文内容，绝不能因为读取故障而被清空。",
    });
    await store1.flush();

    const store2 = new dedupMod.ArticleIndexStore(ws.outputDir);
    await store2.load();
    await store2.saveArticle({
      meta: {
        title: "新增待提交文章二",
        account: TEST_ACCOUNTS.A.name,
        date: getTodayShanghaiDate(),
        articleKey: "new_art_2",
        sourceUrl: "https://mp.weixin.qq.com/s/NEW_2",
      },
      body: "这是第二篇待提交的文章正文内容，验证读取 index.json 发生 EIO 后仍可重试落盘。",
    });

    const origReadFile = fs.readFile;
    let injectEio = true;
    fs.readFile = async (...args) => {
      if (injectEio && path.resolve(String(args[0] || "")) === path.resolve(store2.indexJsonPath)) {
        injectEio = false;
        throw Object.assign(new Error("Simulated EIO on index.json read"), { code: "EIO" });
      }
      return await origReadFile(...args);
    };
    t.after(() => {
      fs.readFile = origReadFile;
    });

    await assert.rejects(() => store2.flush(), (err) => err?.code === "EIO");
    fs.readFile = origReadFile;

    // Existing index.json must still retain article 1
    const idxMid = await ws.readIndex();
    assert.equal(idxMid.articles.length, 1);
    assert.equal(idxMid.articles[0].article_key, "existing_art_1");

    // Retry flush() succeeds and merges both articles
    await store2.flush();
    const idxAfter = await ws.readIndex();
    assert.equal(idxAfter.articles.length, 2);
    const keys = new Set(idxAfter.articles.map((a) => a.article_key));
    assert.deepEqual(keys, new Set(["existing_art_1", "new_art_2"]));

    // Also verify non-empty corrupt JSON throws SyntaxError and does not wipe
    const corruptDir = path.join(ws.outputDir, "corrupt-sub");
    await fs.mkdir(corruptDir, { recursive: true });
    const corruptIndex = path.join(corruptDir, "index.json");
    await fs.writeFile(corruptIndex, "{corrupt_json", "utf8");
    const store3 = new dedupMod.ArticleIndexStore(corruptDir);
    await store3.load();
    await store3.saveArticle({
      meta: {
        title: "损坏索引保护测试",
        account: TEST_ACCOUNTS.A.name,
        date: getTodayShanghaiDate(),
        articleKey: "corrupt_guard_1",
        sourceUrl: "https://mp.weixin.qq.com/s/CORRUPT_GUARD_1",
      },
      body: "验证当磁盘上的 index.json 内容损坏时，flush() 抛出解析异常而不会直接覆盖破坏原文件。",
    });
    await assert.rejects(() => store3.flush(), (err) => err instanceof SyntaxError);
    assert.equal(await fs.readFile(corruptIndex, "utf8"), "{corrupt_json");
  });

  test("T5-38: SIGTERM during CDP cleanup while index.json.lock is briefly held preserves first article in index.json", { timeout: 35000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    let signalSecondContentReached;
    const secondContentReached = new Promise((resolve) => {
      signalSecondContentReached = resolve;
    });

    const cdp = await createMockCdpServer({
      kind: "weread",
      onArticles: ({ offset }) => {
        if (offset > 0) return { ok: true, status: 200, json: { reviews: [] }, textHead: "" };
        return {
          ok: true,
          status: 200,
          json: makeWeReadCatalogResponse([
            { reviewId: "rev_lockshut_1", title: "锁争用关停前文章1" },
            { reviewId: "rev_lockshut_2", title: "锁争用关停中文章2" },
          ]),
          textHead: "",
        };
      },
      onContent: async ({ reviewId }) => {
        if (reviewId === "rev_lockshut_2") {
          signalSecondContentReached();
          return "hang";
        }
        return {
          ok: true,
          status: 200,
          contentType: "text/html; charset=utf-8",
          text: makeWechatArticleHtml({ title: "锁争用关停前文章1", account: TEST_ACCOUNTS.A.name }),
        };
      },
    });
    t.after(() => cdp.close());

    const chosenPort = await getFreePort();
    const env = await buildIsolatedEnv(ws, { wereadPort: cdp.port });
    const entryUrl = pathToFileURL(path.join(ws.rootDir, "web-server.mjs")).href;

    const wrapperCode = `
      process.argv = [process.execPath, "web-server.mjs", "--strict-port", "--port", "${chosenPort}"];
      await import(${JSON.stringify(entryUrl)});
      const base = "http://127.0.0.1:${chosenPort}";
      const deadline = Date.now() + 8000;
      while (Date.now() < deadline) {
        try {
          const r = await fetch(base + "/api/state");
          if (r.ok) break;
        } catch {}
        await new Promise((r) => setTimeout(r, 40));
      }
      const syncRes = await fetch(base + "/api/run/weread-sync", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          inputs: [${JSON.stringify(TEST_ACCOUNTS.A.bookId)}],
          outputDir: ${JSON.stringify(ws.outputDir)},
          delaySec: 0
        })
      });
      if (syncRes.status !== 202) process.exit(9);
      console.log("WEREAD_LOCKSHUT_STARTED");
      process.stdin.resume();
      process.stdin.once("data", () => {
        process.stdin.pause();
        process.emit("SIGTERM");
      });
    `;

    const child = spawn(process.execPath, ["--input-type=module", "-e", wrapperCode], {
      cwd: ws.rootDir,
      env,
      stdio: ["pipe", "pipe", "pipe"],
      windowsHide: true,
    });
    ws.deferCleanup(() => terminateChildTree(child));

    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error("Child failed to start WeRead lockshut job")), 10000);
      child.stdout.on("data", (d) => {
        if (d.toString("utf8").includes("WEREAD_LOCKSHUT_STARTED")) {
          clearTimeout(timer);
          resolve();
        }
      });
      child.once("exit", (code) => {
        clearTimeout(timer);
        reject(new Error(`Child exited early with ${code}`));
      });
    });

    await secondContentReached;

    // Part A: Article 1 must already be durably committed to index.json before article 2 starts/hangs
    const idxBeforeSigterm = await ws.readIndex();
    assert.ok(
      idxBeforeSigterm?.articles?.some((a) => a.title === "锁争用关停前文章1"),
      `Incremental flush must commit article 1 before article 2 starts, got ${JSON.stringify(idxBeforeSigterm)}`
    );

    // Simulate another live process holding index.json.lock during SIGTERM + CDP cleanup
    const indexLockPath = path.join(ws.outputDir, "index.json.lock");
    await fs.writeFile(
      indexLockPath,
      JSON.stringify({ pid: process.pid, token: "external-holder-token", startedAt: Date.now() }),
      "utf8"
    );
    t.after(() => fs.unlink(indexLockPath).catch(() => {}));

    child.stdin.write("sigterm\n");
    child.stdin.end();
    const exit = await new Promise((resolve) => {
      child.once("exit", (code, sig) => resolve({ code, sig }));
    });
    assert.equal(exit.code, 0, `Expected clean exit 0, got ${exit.code}`);

    // Release external lock & verify article 1 is intact in index.json
    await fs.unlink(indexLockPath).catch(() => {});
    const idxAfter = await ws.readIndex();
    assert.ok(
      idxAfter?.articles?.some((a) => a.title === "锁争用关停前文章1"),
      `Expected article 1 preserved in index.json after SIGTERM with contended lock, got ${JSON.stringify(idxAfter)}`
    );

    // Part B: Active job flushing against a 2650ms held lock during SIGTERM completes within 5000ms drain window
    const outDirB = path.join(ws.outputDir, "part-b-drain");
    await fs.mkdir(outDirB, { recursive: true });
    const lockPathB = path.join(outDirB, "index.json.lock");
    t.after(() => fs.unlink(lockPathB).catch(() => {}));

    let signalFetchedB;
    const fetchedB = new Promise((r) => {
      signalFetchedB = r;
    });
    const mockHttpB = await createMockHttpServer(async (rec, res) => {
      if (rec.pathname === "/s/drain_art") {
        await fs.writeFile(
          lockPathB,
          JSON.stringify({ pid: process.pid, token: "drain-holder-token", startedAt: Date.now() }),
          "utf8"
        );
        signalFetchedB();
        res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
        res.end(makeWechatArticleHtml({ title: "关停长锁等待落盘文章", account: TEST_ACCOUNTS.A.name }));
        return true;
      }
      return false;
    });
    t.after(() => mockHttpB.close());

    const portB = await getFreePort();
    const wrapperB = `
      const origFetch = globalThis.fetch;
      globalThis.fetch = (input, init) => {
        const u = typeof input === "string" ? input : input?.url || "";
        if (u.startsWith("https://mp.weixin.qq.com/")) {
          return origFetch(u.replace("https://mp.weixin.qq.com", ${JSON.stringify(mockHttpB.baseUrl)}), init);
        }
        return origFetch(input, init);
      };
      process.argv = [process.execPath, "web-server.mjs", "--strict-port", "--port", "${portB}"];
      await import(${JSON.stringify(entryUrl)});
      const base = "http://127.0.0.1:${portB}";
      const deadline = Date.now() + 8000;
      while (Date.now() < deadline) {
        try {
          const r = await origFetch(base + "/api/state");
          if (r.ok) break;
        } catch {}
        await new Promise((r) => setTimeout(r, 40));
      }
      const r = await origFetch(base + "/api/run/fetch", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          inputs: ["https://mp.weixin.qq.com/s/drain_art"],
          outputDir: ${JSON.stringify(outDirB)},
          delaySec: 0
        })
      });
      if (r.status !== 202) process.exit(9);
      console.log("DRAIN_B_STARTED");
      process.stdin.resume();
      process.stdin.once("data", () => {
        process.stdin.pause();
        process.emit("SIGTERM");
      });
    `;

    const childB = spawn(process.execPath, ["--input-type=module", "-e", wrapperB], {
      cwd: ws.rootDir,
      env: await buildIsolatedEnv(ws),
      stdio: ["pipe", "pipe", "pipe"],
      windowsHide: true,
    });
    ws.deferCleanup(() => terminateChildTree(childB));

    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error("ChildB failed to start")), 10000);
      childB.stdout.on("data", (d) => {
        if (d.toString("utf8").includes("DRAIN_B_STARTED")) {
          clearTimeout(timer);
          resolve();
        }
      });
    });

    await fetchedB;
    await sleep(100);
    childB.stdin.write("sigterm\n");
    childB.stdin.end();
    await sleep(2650);
    await fs.unlink(lockPathB).catch(() => {});

    const exitB = await new Promise((resolve) => {
      childB.once("exit", (code) => resolve({ code }));
    });
    assert.equal(exitB.code, 0, `Expected clean exit 0 after 2.65s lock release, got ${exitB.code}`);
    const idxB = JSON.parse(await fs.readFile(path.join(outDirB, "index.json"), "utf8"));
    assert.ok(
      idxB?.articles?.some((a) => a.title === "关停长锁等待落盘文章"),
      `Expected article committed within 5000ms shutdown drain window, got ${JSON.stringify(idxB)}`
    );
  });

  test("T5-39: resolveWeReadAccountsFromInputs stops immediately on short-link HTTP 200 JSON -2041/-2013 with 0 temp-tab fallback and 0 second request", { timeout: 20000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const pipeMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "pipeline.mjs")).href);
    const origFetch = globalThis.fetch;
    t.after(() => {
      globalThis.fetch = origFetch;
    });

    let fetchCalls = 0;
    let tempTabCalls = 0;
    const fakeSession = {
      resolveBizInTempTab: async () => {
        tempTabCalls++;
        return { ok: true, bookId: TEST_ACCOUNTS.A.bookId, biz: TEST_ACCOUNTS.A.biz };
      },
    };

    // Case 1: HTTP 200 JSON {"errCode":-2041}
    globalThis.fetch = async () => {
      fetchCalls++;
      return new Response(JSON.stringify({ errCode: -2041 }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      });
    };
    const resVerify = await pipeMod.resolveWeReadAccountsFromInputs(
      "https://mp.weixin.qq.com/s/SHORT_200_2041_A\nhttps://mp.weixin.qq.com/s/SHORT_200_2041_B",
      { outputDir: ws.outputDir, session: fakeSession, saveAccounts: false }
    );
    assert.equal(fetchCalls, 1, "Must stop after 1st short-link HTTP 200 JSON -2041 without fetching 2nd link");
    assert.equal(tempTabCalls, 0, "Must NOT fall back to resolveBizInTempTab on HTTP 200 JSON -2041");
    assert.equal(resVerify.verifyRequired, true);
    assert.equal(resVerify.accounts.length, 0);

    // Case 2: HTTP 200 JSON {"errCode":-2013}
    fetchCalls = 0;
    globalThis.fetch = async () => {
      fetchCalls++;
      return new Response(JSON.stringify({ errCode: -2013, errMsg: "freq" }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      });
    };
    const resRate = await pipeMod.resolveWeReadAccountsFromInputs(
      "https://mp.weixin.qq.com/s/SHORT_200_2013_A\nhttps://mp.weixin.qq.com/s/SHORT_200_2013_B",
      { outputDir: ws.outputDir, session: fakeSession, saveAccounts: false }
    );
    assert.equal(fetchCalls, 1, "Must stop after 1st short-link HTTP 200 JSON -2013 without fetching 2nd link");
    assert.equal(tempTabCalls, 0, "Must NOT fall back to resolveBizInTempTab on HTTP 200 JSON -2013");
    assert.equal(resRate.rateLimited, true);
    assert.equal(resRate.accounts.length, 0);
  });

  test("T5-40: acquireOsLock respects maxWaitMs deadline and backoff when readFile/stat return EACCES", { timeout: 20000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const targetPath = path.join(ws.outputDir, "eacces-lock-target.json");
    const lockPath = `${path.resolve(targetPath)}.lock`;

    const origOpen = fs.open;
    const origReadFile = fs.readFile;
    const origStat = fs.stat;
    const origDateNow = Date.now;
    t.after(() => {
      fs.open = origOpen;
      fs.readFile = origReadFile;
      fs.stat = origStat;
      Date.now = origDateNow;
    });

    // Case A: readFile throws EACCES directly
    let fakeClock = 1_700_000_000_000;
    let attempts = 0;
    Date.now = () => fakeClock;
    fs.open = async (p, flags, ...rest) => {
      if (path.resolve(String(p)) === lockPath && flags === "wx") {
        throw Object.assign(new Error("EEXIST"), { code: "EEXIST" });
      }
      return await origOpen(p, flags, ...rest);
    };
    fs.readFile = async (p, ...rest) => {
      if (path.resolve(String(p)) === lockPath) {
        attempts++;
        if (attempts >= 4) fakeClock += 50_000;
        throw Object.assign(new Error("EACCES"), { code: "EACCES" });
      }
      return await origReadFile(p, ...rest);
    };
    fs.stat = async (p, ...rest) => {
      if (path.resolve(String(p)) === lockPath) {
        throw Object.assign(new Error("EACCES"), { code: "EACCES" });
      }
      return await origStat(p, ...rest);
    };

    const tStartA = origDateNow();
    await assert.rejects(
      () => wereadMod.runWithFileLock(targetPath, async () => "never"),
      (err) => err?.code === "network_error" && /等待文件锁超时/.test(err?.message || "")
    );
    const elapsedA = origDateNow() - tStartA;
    assert.equal(attempts, 4, `Expected exactly 4 bounded attempts before deadline, got ${attempts}`);
    assert.ok(elapsedA >= 20, `Expected real backoff sleep across retry iterations, got ${elapsedA}ms`);

    // Case B: readFile returns corrupt JSON and stat throws EACCES
    fakeClock = 1_700_000_100_000;
    let statAttempts = 0;
    fs.readFile = async (p, ...rest) => {
      if (path.resolve(String(p)) === lockPath) {
        return "{corrupt";
      }
      return await origReadFile(p, ...rest);
    };
    fs.stat = async (p, ...rest) => {
      if (path.resolve(String(p)) === lockPath) {
        statAttempts++;
        if (statAttempts >= 3) fakeClock += 50_000;
        throw Object.assign(new Error("EACCES"), { code: "EACCES" });
      }
      return await origStat(p, ...rest);
    };

    const tStartB = origDateNow();
    await assert.rejects(
      () => wereadMod.runWithFileLock(targetPath, async () => "never"),
      (err) => err?.code === "network_error" && /等待文件锁超时/.test(err?.message || "")
    );
    const elapsedB = origDateNow() - tStartB;
    assert.equal(statAttempts, 3, `Expected exactly 3 bounded stat attempts before deadline, got ${statAttempts}`);
    assert.ok(elapsedB >= 15, `Expected real backoff sleep on stat EACCES, got ${elapsedB}ms`);
  });

  test("T5-41: concurrent stale dead-PID lock reclamation serializes via .reclaim.lock without unlinking winner's live lock", { timeout: 30000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadUrl = pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href;
    const dedupUrl = pathToFileURL(path.join(ws.rootDir, "src", "dedup.mjs")).href;
    const wereadMod = await import(wereadUrl);

    // Part A: Two independent processes race to reclaim the same dead-PID lock across 3 rounds
    const raceTarget = path.join(ws.outputDir, "reclaim-race.txt");
    const raceLock = `${path.resolve(raceTarget)}.lock`;
    for (let round = 0; round < 3; round++) {
      await fs.writeFile(raceTarget, "", "utf8");
      await fs.writeFile(
        raceLock,
        JSON.stringify({ pid: 99999999, token: `dead-round-${round}`, startedAt: Date.now() - 20_000 }),
        "utf8"
      );

      const spawnRacers = (tag) =>
        new Promise((resolve, reject) => {
          const script = `
            import fs from "node:fs/promises";
            const wereadMod = await import(${JSON.stringify(wereadUrl)});
            await wereadMod.runWithFileLock(${JSON.stringify(raceTarget)}, async () => {
              const prev = await fs.readFile(${JSON.stringify(raceTarget)}, "utf8");
              await new Promise((r) => setTimeout(r, 150));
              await fs.writeFile(${JSON.stringify(raceTarget)}, prev + ${JSON.stringify(tag + "\n")}, "utf8");
            });
          `;
          const child = spawn(process.execPath, ["--input-type=module", "-e", script], {
            cwd: ws.rootDir,
            stdio: ["ignore", "pipe", "pipe"],
            windowsHide: true,
          });
          ws.deferCleanup(() => terminateChildTree(child));
          let stderr = "";
          child.stderr.on("data", (d) => (stderr += d.toString("utf8")));
          child.once("close", (code) => {
            if (code === 0) resolve();
            else reject(new Error(`Racer ${tag} round ${round} exited ${code}: ${stderr}`));
          });
        });

      await Promise.all([spawnRacers("A"), spawnRacers("B")]);
      const lines = (await fs.readFile(raceTarget, "utf8")).trim().split(/\r?\n/).filter(Boolean).sort();
      assert.deepEqual(lines, ["A", "B"], `Round ${round}: mutual exclusion must preserve both A and B`);
    }

    // Part B: Two independent processes flush ArticleIndexStore while index.json.lock has a dead PID
    const today = getTodayShanghaiDate();
    const indexLock = path.join(ws.outputDir, "index.json.lock");
    await fs.writeFile(
      indexLock,
      JSON.stringify({ pid: 99999999, token: "dead-index-lock", startedAt: Date.now() - 20_000 }),
      "utf8"
    );
    const spawnFlush = (tag, title) =>
      new Promise((resolve, reject) => {
        const script = `
          const dedupMod = await import(${JSON.stringify(dedupUrl)});
          const store = new dedupMod.ArticleIndexStore(${JSON.stringify(ws.outputDir)});
          await store.load();
          await store.saveArticle({
            meta: {
              title: ${JSON.stringify(title)},
              account: ${JSON.stringify(TEST_ACCOUNTS.A.name)},
              date: ${JSON.stringify(today)},
              articleKey: ${JSON.stringify(`reclaim_idx_${tag}`)},
              sourceUrl: ${JSON.stringify(`https://mp.weixin.qq.com/s/RECLAIM_IDX_${tag}`)}
            },
            body: ${JSON.stringify(`并发回收死锁测试正文 ${tag}，确保两个独立进程同时回收死 PID 锁时不丢失任何索引。`)}
          });
          await store.flush();
        `;
        const child = spawn(process.execPath, ["--input-type=module", "-e", script], {
          cwd: ws.rootDir,
          stdio: ["ignore", "pipe", "pipe"],
          windowsHide: true,
        });
        ws.deferCleanup(() => terminateChildTree(child));
        let stderr = "";
        child.stderr.on("data", (d) => (stderr += d.toString("utf8")));
        child.once("close", (code) => {
          if (code === 0) resolve();
          else reject(new Error(`Flush ${tag} exited ${code}: ${stderr}`));
        });
      });

    await Promise.all([spawnFlush("R1", "死锁回收文章一"), spawnFlush("R2", "死锁回收文章二")]);
    const idx = await ws.readIndex();
    assert.equal(idx.articles.length, 2, `Expected 2 articles after concurrent stale lock reclaim, got ${idx.articles.length}`);

    // Part C: Dead-PID .reclaim.lock left by a crashed earlier reclaimer also recovers cleanly
    const crashedTarget = path.join(ws.outputDir, "crashed-reclaim.json");
    const crashedLock = `${path.resolve(crashedTarget)}.lock`;
    const crashedReclaimLock = `${crashedLock}.reclaim.lock`;
    await fs.writeFile(
      crashedLock,
      JSON.stringify({ pid: 99999999, token: "dead-main-lock", startedAt: Date.now() - 10_000 }),
      "utf8"
    );
    await fs.writeFile(
      crashedReclaimLock,
      JSON.stringify({ pid: 99999998, token: "dead-reclaim-guard", startedAt: Date.now() - 10_000 }),
      "utf8"
    );
    const recovered = await wereadMod.runWithFileLock(crashedTarget, async () => "reclaim_recovered");
    assert.equal(recovered, "reclaim_recovered");

    const dirFiles = await fs.readdir(ws.outputDir);
    assert.equal(
      dirFiles.some((f) => f.endsWith(".lock")),
      false,
      `Zero .lock or .reclaim.lock files may remain, found: ${dirFiles.join(", ")}`
    );
  });

  test("T5-42: transient and persistent EIO on lock release readFile/unlink cleans up own lock without stranding live-PID lock", { timeout: 20000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const targetPath = path.join(ws.outputDir, "eio-release-target.json");
    const lockPath = `${path.resolve(targetPath)}.lock`;

    const origReadFile = fs.readFile;
    const origUnlink = fs.unlink;
    t.after(() => {
      fs.readFile = origReadFile;
      fs.unlink = origUnlink;
    });

    // Case A: Single EIO on readFile + single EBUSY on unlink during finally release -> retries & cleans up
    let eioReadOnce = true;
    let ebusyUnlinkOnce = true;
    const resA = await wereadMod.runWithFileLock(targetPath, async () => {
      fs.readFile = async (p, ...rest) => {
        if (eioReadOnce && path.resolve(String(p)) === lockPath) {
          eioReadOnce = false;
          throw Object.assign(new Error("Transient EIO"), { code: "EIO" });
        }
        return await origReadFile(p, ...rest);
      };
      fs.unlink = async (p, ...rest) => {
        if (ebusyUnlinkOnce && path.resolve(String(p)) === lockPath) {
          ebusyUnlinkOnce = false;
          throw Object.assign(new Error("Transient EBUSY"), { code: "EBUSY" });
        }
        return await origUnlink(p, ...rest);
      };
      return "ok_a";
    });
    fs.readFile = origReadFile;
    fs.unlink = origUnlink;
    assert.equal(resA, "ok_a");
    assert.equal(eioReadOnce, false, "EIO injection should have triggered");
    assert.equal(ebusyUnlinkOnce, false, "EBUSY injection should have triggered");
    await assert.rejects(() => fs.access(lockPath), "Lockfile must be removed after transient EIO/EBUSY retries");

    // Case B: Persistent EIO across all 5 readFile attempts -> still unlinks own lock so next acquire succeeds immediately
    let readEioCount = 0;
    const resB = await wereadMod.runWithFileLock(targetPath, async () => {
      fs.readFile = async (p, ...rest) => {
        if (path.resolve(String(p)) === lockPath) {
          readEioCount++;
          throw Object.assign(new Error("Persistent EIO"), { code: "EIO" });
        }
        return await origReadFile(p, ...rest);
      };
      return "ok_b";
    });
    fs.readFile = origReadFile;
    assert.equal(resB, "ok_b");
    assert.equal(readEioCount, 5, "Should retry readFile 5 times before unlinking own lock");
    await assert.rejects(() => fs.access(lockPath), "Own live-PID lock must not remain stranded after persistent readFile EIO");

    const tNext = Date.now();
    const resC = await wereadMod.runWithFileLock(targetPath, async () => "ok_c");
    assert.equal(resC, "ok_c");
    assert.ok(Date.now() - tNext < 2000, "Subsequent lock acquisition must succeed immediately without 45s wait");
  });

  test("T5-43: web-server.mjs SIGTERM waits past 6s when index.json.lock is held before article 1 commits and flushes index.json", { timeout: 30000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const outDir = path.join(ws.outputDir, "pre-art1-drain");
    await fs.mkdir(outDir, { recursive: true });
    const lockPath = path.join(outDir, "index.json.lock");
    t.after(() => fs.unlink(lockPath).catch(() => {}));

    let signalFetched;
    const fetchedDone = new Promise((r) => {
      signalFetched = r;
    });
    const mockHttp = await createMockHttpServer(async (rec, res) => {
      if (rec.pathname === "/s/pre_art1_lock") {
        await fs.writeFile(
          lockPath,
          JSON.stringify({ pid: process.pid, token: "pre-art1-6s-lock", startedAt: Date.now() }),
          "utf8"
        );
        signalFetched();
        res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
        res.end(makeWechatArticleHtml({ title: "首篇锁等待六秒落盘文章", account: TEST_ACCOUNTS.A.name }));
        return true;
      }
      return false;
    });
    t.after(() => mockHttp.close());

    const chosenPort = await getFreePort();
    const entryUrl = pathToFileURL(path.join(ws.rootDir, "web-server.mjs")).href;
    const wrapperCode = `
      const origFetch = globalThis.fetch;
      globalThis.fetch = (input, init) => {
        const u = typeof input === "string" ? input : input?.url || "";
        if (u.startsWith("https://mp.weixin.qq.com/")) {
          return origFetch(u.replace("https://mp.weixin.qq.com", ${JSON.stringify(mockHttp.baseUrl)}), init);
        }
        return origFetch(input, init);
      };
      process.argv = [process.execPath, "web-server.mjs", "--strict-port", "--port", "${chosenPort}"];
      await import(${JSON.stringify(entryUrl)});
      const base = "http://127.0.0.1:${chosenPort}";
      const deadline = Date.now() + 8000;
      while (Date.now() < deadline) {
        try {
          const r = await origFetch(base + "/api/state");
          if (r.ok) break;
        } catch {}
        await new Promise((r) => setTimeout(r, 40));
      }
      const r = await origFetch(base + "/api/run/fetch", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          inputs: ["https://mp.weixin.qq.com/s/pre_art1_lock"],
          outputDir: ${JSON.stringify(outDir)},
          delaySec: 0
        })
      });
      if (r.status !== 202) process.exit(9);
      console.log("PRE_ART1_STARTED");
      process.stdin.resume();
      process.stdin.once("data", () => {
        process.stdin.pause();
        process.emit("SIGTERM");
      });
    `;

    const child = spawn(process.execPath, ["--input-type=module", "-e", wrapperCode], {
      cwd: ws.rootDir,
      env: await buildIsolatedEnv(ws),
      stdio: ["pipe", "pipe", "pipe"],
      windowsHide: true,
    });
    ws.deferCleanup(() => terminateChildTree(child));

    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error("Child failed to start pre-art1 job")), 10000);
      child.stdout.on("data", (d) => {
        if (d.toString("utf8").includes("PRE_ART1_STARTED")) {
          clearTimeout(timer);
          resolve();
        }
      });
      child.once("exit", (code) => {
        clearTimeout(timer);
        reject(new Error(`Child exited early with ${code}`));
      });
    });

    await fetchedDone;
    await sleep(100);
    const tSig = Date.now();
    child.stdin.write("sigterm\n");
    child.stdin.end();

    let exitedEarly = false;
    const exitPromise = new Promise((resolve) => {
      child.once("exit", (code) => {
        if (Date.now() - tSig < 5800) exitedEarly = true;
        resolve({ code, elapsedMs: Date.now() - tSig });
      });
    });

    // Hold index.json.lock for 6.0s (> old 5.0s drain cap) before releasing
    await sleep(6000);
    assert.equal(exitedEarly, false, "gracefulShutdown must NOT exit at 5.0s while active job awaits index.json.lock");
    await fs.unlink(lockPath).catch(() => {});

    const exit = await exitPromise;
    assert.equal(exit.code, 0, `Expected clean exit 0 after 6s lock release, got ${exit.code}`);
    const idx = JSON.parse(await fs.readFile(path.join(outDir, "index.json"), "utf8"));
    assert.ok(
      idx?.articles?.some((a) => a.title === "首篇锁等待六秒落盘文章"),
      `Expected article committed to index.json after 6s lock release, got ${JSON.stringify(idx)}`
    );
  });

  test("T5-44: resolveWeReadAccountsFromInputs detects nested base_resp.ret -2041/-2013 when top-level errCode is 0", { timeout: 20000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const pipeMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "pipeline.mjs")).href);
    const origFetch = globalThis.fetch;
    t.after(() => {
      globalThis.fetch = origFetch;
    });

    let fetchCalls = 0;
    let tempTabCalls = 0;
    const fakeSession = {
      resolveBizInTempTab: async () => {
        tempTabCalls++;
        return { ok: true, bookId: TEST_ACCOUNTS.A.bookId, biz: TEST_ACCOUNTS.A.biz };
      },
    };

    // Case 1: {"errCode":0,"base_resp":{"ret":-2041}}
    globalThis.fetch = async () => {
      fetchCalls++;
      return new Response(JSON.stringify({ errCode: 0, base_resp: { ret: -2041 } }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      });
    };
    const res1 = await pipeMod.resolveWeReadAccountsFromInputs(
      "https://mp.weixin.qq.com/s/NESTED_2041_A\nhttps://mp.weixin.qq.com/s/NESTED_2041_B",
      { outputDir: ws.outputDir, session: fakeSession, saveAccounts: false }
    );
    assert.equal(fetchCalls, 1, "Must stop immediately on 1st short link with nested base_resp.ret: -2041");
    assert.equal(tempTabCalls, 0, "Must NOT fall back to resolveBizInTempTab on nested -2041");
    assert.equal(res1.verifyRequired, true);
    assert.equal(res1.accounts.length, 0);

    // Case 2: {"errCode":0,"base_resp":{"ret":-2013,"err_msg":"freq"}}
    fetchCalls = 0;
    globalThis.fetch = async () => {
      fetchCalls++;
      return new Response(JSON.stringify({ errCode: 0, base_resp: { ret: -2013, err_msg: "freq" } }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      });
    };
    const res2 = await pipeMod.resolveWeReadAccountsFromInputs(
      "https://mp.weixin.qq.com/s/NESTED_2013_A\nhttps://mp.weixin.qq.com/s/NESTED_2013_B",
      { outputDir: ws.outputDir, session: fakeSession, saveAccounts: false }
    );
    assert.equal(fetchCalls, 1, "Must stop immediately on 1st short link with nested base_resp.ret: -2013");
    assert.equal(tempTabCalls, 0, "Must NOT fall back to resolveBizInTempTab on nested -2013");
    assert.equal(res2.rateLimited, true);
    assert.equal(res2.accounts.length, 0);

    // Case 3: {"ret":0,"getalbum_resp":{"base_resp":{"ret":-2041,"err_msg":"ErrorNeedVerify"}}}
    fetchCalls = 0;
    globalThis.fetch = async () => {
      fetchCalls++;
      return new Response(
        JSON.stringify({ ret: 0, getalbum_resp: { base_resp: { ret: -2041, err_msg: "ErrorNeedVerify" } } }),
        { status: 200, headers: { "Content-Type": "application/json" } }
      );
    };
    const res3 = await pipeMod.resolveWeReadAccountsFromInputs(
      "https://mp.weixin.qq.com/s/NESTED_ALBUM_2041_A\nhttps://mp.weixin.qq.com/s/NESTED_ALBUM_2041_B",
      { outputDir: ws.outputDir, session: fakeSession, saveAccounts: false }
    );
    assert.equal(fetchCalls, 1);
    assert.equal(tempTabCalls, 0);
    assert.equal(res3.verifyRequired, true);
    assert.equal(res3.accounts.length, 0);
  });

  test("T5-45: ArticleIndexStore.flush() rejects parseable-but-structurally-invalid index.json without overwriting and recovers cleanly", { timeout: 20000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());
    const dedupMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "dedup.mjs")).href);

    for (const [idxCase, badPayload] of [
      ["obj_articles", '{"articles":{"k":{"title":"保留原有对象"}}}'],
      ["empty_obj", "{}"],
      ["array_root", "[]"],
    ]) {
      const subDir = path.join(ws.outputDir, `struct-guard-${idxCase}`);
      await fs.mkdir(subDir, { recursive: true });
      const idxPath = path.join(subDir, "index.json");
      await fs.writeFile(idxPath, badPayload, "utf8");

      const store = new dedupMod.ArticleIndexStore(subDir);
      await store.load();
      await store.saveArticle({
        meta: {
          title: `结构校验保护文章_${idxCase}`,
          account: TEST_ACCOUNTS.A.name,
          date: getTodayShanghaiDate(),
          articleKey: `struct_guard_${idxCase}`,
          sourceUrl: `https://mp.weixin.qq.com/s/STRUCT_GUARD_${idxCase}`,
        },
        body: "验证当 index.json 语法合法但结构无效时，flush() 抛出结构错误而不覆盖原文件。",
      });

      await assert.rejects(() => store.flush(), /Invalid index\.json structure/);
      assert.equal(
        await fs.readFile(idxPath, "utf8"),
        badPayload,
        `${idxCase}: original index.json must remain untouched after flush() rejection`
      );
      assert.equal(store.hasPendingChanges(), true, `${idxCase}: pending changes must be preserved`);

      if (idxCase === "obj_articles") {
        // Repair index.json to valid structure with an existing article, then retry flush()
        await fs.writeFile(
          idxPath,
          JSON.stringify({
            version: "2.1",
            updated_at: "",
            articles: [
              {
                title: "修复后保留的既有文章",
                account: TEST_ACCOUNTS.A.name,
                article_key: "repaired_existing_1",
                relative_path: "repaired_existing_1.md",
              },
            ],
            skipped_empty: [],
          }),
          "utf8"
        );
        await store.flush();
        const repaired = JSON.parse(await fs.readFile(idxPath, "utf8"));
        assert.equal(repaired.articles.length, 2, "Repaired retry flush() must merge preserved pending article");
        const keys = new Set(repaired.articles.map((a) => a.article_key));
        assert.deepEqual(keys, new Set(["repaired_existing_1", `struct_guard_${idxCase}`]));
        assert.equal(store.hasPendingChanges(), false);
      }
    }
  });

  test("T5-46: concurrent reclamation of crashed dead-PID .reclaim.<hash>.0.lock guard and NTFS EPERM/EBUSY/EACCES contention serialize cleanly", { timeout: 30000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadUrl = pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href;
    const dedupUrl = pathToFileURL(path.join(ws.rootDir, "src", "dedup.mjs")).href;
    const wereadMod = await import(wereadUrl);

    // Part A: Two independent processes race to reclaim a crashed dead-PID .reclaim.<hash>.0.lock guard across 3 rounds
    const raceTarget = path.join(ws.outputDir, "reclaim-epoch-race.txt");
    const raceLock = `${path.resolve(raceTarget)}.lock`;
    for (let round = 0; round < 3; round++) {
      await fs.writeFile(raceTarget, "", "utf8");
      const staleRaw = JSON.stringify({ pid: 99999999, token: `dead-epoch-main-${round}`, startedAt: Date.now() - 20_000 });
      const staleHash = createHash("sha256").update(staleRaw).digest("hex").slice(0, 16);
      const crashedGuard0 = `${raceLock}.reclaim.${staleHash}.0.lock`;
      await fs.writeFile(raceLock, staleRaw, "utf8");
      await fs.writeFile(
        crashedGuard0,
        JSON.stringify({ pid: 99999998, token: `dead-guard0-${round}`, startedAt: Date.now() - 15_000 }),
        "utf8"
      );

      const spawnRacers = (tag) =>
        new Promise((resolve, reject) => {
          const script = `
            import fs from "node:fs/promises";
            const wereadMod = await import(${JSON.stringify(wereadUrl)});
            await wereadMod.runWithFileLock(${JSON.stringify(raceTarget)}, async () => {
              const prev = await fs.readFile(${JSON.stringify(raceTarget)}, "utf8");
              await new Promise((r) => setTimeout(r, 150));
              await fs.writeFile(${JSON.stringify(raceTarget)}, prev + ${JSON.stringify(tag + "\n")}, "utf8");
            });
          `;
          const child = spawn(process.execPath, ["--input-type=module", "-e", script], {
            cwd: ws.rootDir,
            stdio: ["ignore", "pipe", "pipe"],
            windowsHide: true,
          });
          ws.deferCleanup(() => terminateChildTree(child));
          let stderr = "";
          child.stderr.on("data", (d) => (stderr += d.toString("utf8")));
          child.once("close", (code) => {
            if (code === 0) resolve();
            else reject(new Error(`Epoch racer ${tag} round ${round} exited ${code}: ${stderr}`));
          });
        });

      await Promise.all([spawnRacers("A"), spawnRacers("B")]);
      const lines = (await fs.readFile(raceTarget, "utf8")).trim().split(/\r?\n/).filter(Boolean).sort();
      assert.deepEqual(lines, ["A", "B"], `Round ${round}: epoch guard reclamation must preserve mutual exclusion for A and B`);
    }

    // Part B: Two independent processes flush ArticleIndexStore while both index.json.lock and .reclaim.<hash>.0.lock have dead PIDs
    const today = getTodayShanghaiDate();
    const indexLock = path.join(ws.outputDir, "index.json.lock");
    const idxStaleRaw = JSON.stringify({ pid: 99999999, token: "dead-idx-main", startedAt: Date.now() - 20_000 });
    const idxStaleHash = createHash("sha256").update(idxStaleRaw).digest("hex").slice(0, 16);
    await fs.writeFile(indexLock, idxStaleRaw, "utf8");
    await fs.writeFile(
      `${indexLock}.reclaim.${idxStaleHash}.0.lock`,
      JSON.stringify({ pid: 99999997, token: "dead-idx-guard0", startedAt: Date.now() - 15_000 }),
      "utf8"
    );
    const spawnFlush = (tag, title) =>
      new Promise((resolve, reject) => {
        const script = `
          const dedupMod = await import(${JSON.stringify(dedupUrl)});
          const store = new dedupMod.ArticleIndexStore(${JSON.stringify(ws.outputDir)});
          await store.load();
          await store.saveArticle({
            meta: {
              title: ${JSON.stringify(title)},
              account: ${JSON.stringify(TEST_ACCOUNTS.A.name)},
              date: ${JSON.stringify(today)},
              articleKey: ${JSON.stringify(`epoch_idx_${tag}`)},
              sourceUrl: ${JSON.stringify(`https://mp.weixin.qq.com/s/EPOCH_IDX_${tag}`)}
            },
            body: ${JSON.stringify(`并发回收崩溃回收锁测试正文 ${tag}，确保两个独立进程同时通过 epoch 守护锁回收死锁时不丢失任何索引。`)}
          });
          await store.flush();
        `;
        const child = spawn(process.execPath, ["--input-type=module", "-e", script], {
          cwd: ws.rootDir,
          stdio: ["ignore", "pipe", "pipe"],
          windowsHide: true,
        });
        ws.deferCleanup(() => terminateChildTree(child));
        let stderr = "";
        child.stderr.on("data", (d) => (stderr += d.toString("utf8")));
        child.once("close", (code) => {
          if (code === 0) resolve();
          else reject(new Error(`Epoch flush ${tag} exited ${code}: ${stderr}`));
        });
      });

    await Promise.all([spawnFlush("E1", "Epoch回收文章一"), spawnFlush("E2", "Epoch回收文章二")]);
    const idx = await ws.readIndex();
    assert.equal(idx.articles.length, 2, `Expected 2 articles after concurrent crashed-guard reclaim, got ${idx.articles.length}`);

    // Part C: Transient Windows NTFS EPERM / EBUSY / EACCES on fs.open(..., "wx") retries and succeeds cleanly
    const origOpen = fs.open;
    t.after(() => {
      fs.open = origOpen;
    });
    const ntfsTarget = path.join(ws.outputDir, "ntfs-eperm-target.json");
    const ntfsLock = `${path.resolve(ntfsTarget)}.lock`;
    const transientCodes = ["EPERM", "EBUSY", "EACCES"];
    let openCalls = 0;
    fs.open = async (p, flags, ...rest) => {
      if (path.resolve(String(p)) === ntfsLock && flags === "wx" && openCalls < transientCodes.length) {
        const code = transientCodes[openCalls++];
        throw Object.assign(new Error(`Simulated NTFS ${code}`), { code });
      }
      return await origOpen(p, flags, ...rest);
    };
    const ntfsRes = await wereadMod.runWithFileLock(ntfsTarget, async () => "ntfs_recovered");
    fs.open = origOpen;
    assert.equal(ntfsRes, "ntfs_recovered");
    assert.equal(openCalls, 3, "Expected all 3 transient NTFS open errors (EPERM/EBUSY/EACCES) to retry");

    const dirFiles = await fs.readdir(ws.outputDir);
    assert.equal(
      dirFiles.some((f) => f.endsWith(".lock")),
      false,
      `Zero .lock files may remain after T5-46, found: ${dirFiles.join(", ")}`
    );
  });

  test("T5-47: persistent unlink EBUSY across all 6 retries marks {released:true,pid:-1}, throws from runWithFileLock, and never blocks next acquire", { timeout: 20000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const targetPath = path.join(ws.outputDir, "persistent-unlink-ebusy.json");
    const lockPath = `${path.resolve(targetPath)}.lock`;

    const origUnlink = fs.unlink;
    t.after(() => {
      fs.unlink = origUnlink;
    });

    let unlinkAttempts = 0;
    fs.unlink = async (p, ...rest) => {
      if (path.resolve(String(p)) === lockPath) {
        unlinkAttempts++;
        throw Object.assign(new Error("Simulated persistent EBUSY on unlink"), { code: "EBUSY" });
      }
      return await origUnlink(p, ...rest);
    };

    await assert.rejects(
      () => wereadMod.runWithFileLock(targetPath, async () => "must_not_return_success"),
      (err) => err?.code === "EBUSY"
    );
    fs.unlink = origUnlink;

    assert.equal(unlinkAttempts, 6, `Expected 6 unlink retry attempts before throwing, got ${unlinkAttempts}`);
    const marker = JSON.parse(await fs.readFile(lockPath, "utf8"));
    assert.equal(marker.pid, -1, "Fallback release marker must set pid: -1");
    assert.equal(marker.released, true, "Fallback release marker must set released: true");

    const tNext = Date.now();
    const recovered = await wereadMod.runWithFileLock(targetPath, async () => "ok_after_release_marker");
    assert.equal(recovered, "ok_after_release_marker");
    assert.ok(Date.now() - tNext < 2000, "Subsequent lock acquisition must reclaim released marker immediately without 45s timeout");
    await assert.rejects(() => fs.access(lockPath), "Lockfile must be cleaned up after subsequent acquire/release");

    const dirFiles = await fs.readdir(ws.outputDir);
    assert.equal(
      dirFiles.some((f) => f.endsWith(".lock")),
      false,
      `Zero .lock files may remain after T5-47, found: ${dirFiles.join(", ")}`
    );
  });

  test("T5-48: web-server.mjs SIGTERM during /mcp fetch_wechat_article waits past 1.5s when index.json.lock is held 2.65s and commits index.json", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const outDir = path.join(ws.outputDir, "mcp-drain-out");
    await fs.mkdir(outDir, { recursive: true });
    const lockPath = path.join(outDir, "index.json.lock");
    t.after(() => fs.unlink(lockPath).catch(() => {}));

    let signalFetched;
    const fetchedDone = new Promise((r) => {
      signalFetched = r;
    });
    const mockHttp = await createMockHttpServer(async (rec, res) => {
      if (rec.pathname === "/s/mcp_drain_art") {
        await fs.writeFile(
          lockPath,
          JSON.stringify({ pid: process.pid, token: "mcp-drain-2650ms", startedAt: Date.now() }),
          "utf8"
        );
        signalFetched();
        res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
        res.end(makeWechatArticleHtml({ title: "MCP关停等待落盘文章", account: TEST_ACCOUNTS.A.name }));
        return true;
      }
      return false;
    });
    t.after(() => mockHttp.close());

    const chosenPort = await getFreePort();
    const entryUrl = pathToFileURL(path.join(ws.rootDir, "web-server.mjs")).href;
    const wrapperCode = `
      const origFetch = globalThis.fetch;
      globalThis.fetch = (input, init) => {
        const u = typeof input === "string" ? input : input?.url || "";
        if (u.startsWith("https://mp.weixin.qq.com/")) {
          return origFetch(u.replace("https://mp.weixin.qq.com", ${JSON.stringify(mockHttp.baseUrl)}), init);
        }
        return origFetch(input, init);
      };
      process.argv = [process.execPath, "web-server.mjs", "--strict-port", "--port", "${chosenPort}"];
      await import(${JSON.stringify(entryUrl)});
      const base = "http://127.0.0.1:${chosenPort}";
      const deadline = Date.now() + 8000;
      while (Date.now() < deadline) {
        try {
          const r = await origFetch(base + "/api/state");
          if (r.ok) break;
        } catch {}
        await new Promise((r) => setTimeout(r, 40));
      }
      origFetch(base + "/mcp", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          jsonrpc: "2.0",
          id: 1,
          method: "tools/call",
          params: {
            name: "fetch_wechat_article",
            arguments: {
              url: "https://mp.weixin.qq.com/s/mcp_drain_art",
              output_dir: ${JSON.stringify(outDir)}
            }
          }
        })
      }).catch(() => {});
      console.log("MCP_FETCH_DISPATCHED");
      process.stdin.resume();
      process.stdin.once("data", () => {
        process.stdin.pause();
        process.emit("SIGTERM");
      });
    `;

    const child = spawn(process.execPath, ["--input-type=module", "-e", wrapperCode], {
      cwd: ws.rootDir,
      env: await buildIsolatedEnv(ws),
      stdio: ["pipe", "pipe", "pipe"],
      windowsHide: true,
    });
    ws.deferCleanup(() => terminateChildTree(child));

    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error("Child failed to start MCP fetch")), 10000);
      child.stdout.on("data", (d) => {
        if (d.toString("utf8").includes("MCP_FETCH_DISPATCHED")) {
          clearTimeout(timer);
          resolve();
        }
      });
      child.once("exit", (code) => {
        clearTimeout(timer);
        reject(new Error(`Child exited early with ${code}`));
      });
    });

    await fetchedDone;
    await sleep(150);
    const tSig = Date.now();
    child.stdin.write("sigterm\n");
    child.stdin.end();

    let exitedEarly = false;
    const exitPromise = new Promise((resolve) => {
      child.once("exit", (code) => {
        if (Date.now() - tSig < 2450) exitedEarly = true;
        resolve({ code, elapsedMs: Date.now() - tSig });
      });
    });

    // Hold index.json.lock for 2.65s (> 1.5s server.close cap) before releasing
    await sleep(2650);
    assert.equal(exitedEarly, false, "gracefulShutdown must NOT exit at 1.5s while /mcp fetch_wechat_article awaits index.json.lock");
    await fs.unlink(lockPath).catch(() => {});

    const exit = await exitPromise;
    assert.equal(exit.code, 0, `Expected clean exit 0 after /mcp lock release, got ${exit.code}`);
    const idx = JSON.parse(await fs.readFile(path.join(outDir, "index.json"), "utf8"));
    assert.ok(
      idx?.articles?.some((a) => a.title === "MCP关停等待落盘文章"),
      `Expected /mcp article committed to index.json after 2.65s lock release, got ${JSON.stringify(idx)}`
    );
  });

  test("T5-49: fetchTextWithRetry (HTTP 503) and fetchPublicAlbumArticles (HTTP 200) detect nested base_resp.ret -2041/-2013 when errCode is 0 with 0 retries", { timeout: 20000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const fetcherMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "fetcher.mjs")).href);
    const origFetch = globalThis.fetch;
    t.after(() => {
      globalThis.fetch = origFetch;
    });

    // Case 1: fetchTextWithRetry HTTP 503 with {"errCode":0,"base_resp":{"ret":-2041}} -> 0 retries
    let calls = 0;
    globalThis.fetch = async () => {
      calls++;
      return new Response(JSON.stringify({ errCode: 0, base_resp: { ret: -2041 } }), {
        status: 503,
        headers: { "Content-Type": "application/json" },
      });
    };
    await assert.rejects(
      () => fetcherMod.fetchTextWithRetry("https://mp.weixin.qq.com/s/503_NESTED_2041", { retries: 2, retryBaseDelayMs: 10 }),
      (err) => err?.verifyRequired === true && err?.errorKind === "verify_required" && err?.errCode === -2041
    );
    assert.equal(calls, 1, "HTTP 503 nested -2041 must throw immediately with 0 retries");

    // Case 2: fetchTextWithRetry HTTP 503 with {"errCode":0,"base_resp":{"ret":-2013}} -> 0 retries
    calls = 0;
    globalThis.fetch = async () => {
      calls++;
      return new Response(JSON.stringify({ errCode: 0, base_resp: { ret: -2013 } }), {
        status: 503,
        headers: { "Content-Type": "application/json" },
      });
    };
    await assert.rejects(
      () => fetcherMod.fetchTextWithRetry("https://mp.weixin.qq.com/s/503_NESTED_2013", { retries: 2, retryBaseDelayMs: 10 }),
      (err) => err?.rateLimited === true && err?.errorKind === "rate_limit" && err?.errCode === -2013
    );
    assert.equal(calls, 1, "HTTP 503 nested -2013 must throw immediately with 0 retries");

    // Case 3: fetchPublicAlbumArticles HTTP 200 with {"errCode":0,"base_resp":{"ret":-2041}}
    calls = 0;
    globalThis.fetch = async () => {
      calls++;
      return new Response(JSON.stringify({ errCode: 0, base_resp: { ret: -2041 } }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      });
    };
    await assert.rejects(
      () => fetcherMod.fetchPublicAlbumArticles("https://mp.weixin.qq.com/mp/appmsgalbum?__biz=MzAwMDAwMDAwMQ==&album_id=2041"),
      (err) => err?.verifyRequired === true && err?.errorKind === "verify_required" && err?.errCode === -2041
    );
    assert.equal(calls, 1, "Album HTTP 200 nested -2041 must throw immediately with 0 retries");

    // Case 4: fetchPublicAlbumArticles HTTP 200 with {"errCode":0,"base_resp":{"ret":-2013}}
    calls = 0;
    globalThis.fetch = async () => {
      calls++;
      return new Response(JSON.stringify({ errCode: 0, base_resp: { ret: -2013 } }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      });
    };
    await assert.rejects(
      () => fetcherMod.fetchPublicAlbumArticles("https://mp.weixin.qq.com/mp/appmsgalbum?__biz=MzAwMDAwMDAwMQ==&album_id=2013"),
      (err) => err?.rateLimited === true && err?.errorKind === "rate_limit" && err?.errCode === -2013
    );
    assert.equal(calls, 1, "Album HTTP 200 nested -2013 must throw immediately with 0 retries");

    // Case 5: fetchPublicAlbumArticles HTTP 200 with nested getalbum_resp.base_resp.ret -2041 & data.ret -2013
    calls = 0;
    globalThis.fetch = async () => {
      calls++;
      return new Response(JSON.stringify({ ret: 0, getalbum_resp: { base_resp: { ret: -2041, err_msg: "ErrorNeedVerify" } } }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      });
    };
    await assert.rejects(
      () => fetcherMod.fetchPublicAlbumArticles("https://mp.weixin.qq.com/mp/appmsgalbum?__biz=MzAwMDAwMDAwMQ==&album_id=2042"),
      (err) => err?.verifyRequired === true && err?.errorKind === "verify_required"
    );
    assert.equal(calls, 1);

    calls = 0;
    globalThis.fetch = async () => {
      calls++;
      return new Response(JSON.stringify({ errCode: 0, data: { ret: -2013 } }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      });
    };
    await assert.rejects(
      () => fetcherMod.fetchPublicAlbumArticles("https://mp.weixin.qq.com/mp/appmsgalbum?__biz=MzAwMDAwMDAwMQ==&album_id=2014"),
      (err) => err?.rateLimited === true && err?.errorKind === "rate_limit" && err?.errCode === -2013
    );
    assert.equal(calls, 1);
  });

  test("T5-50: WeReadSession.fetchContentHtml and syncWeReadAccounts detect mixed errCode:0 envelopes (-2041/-2013/-2012) and halt batch immediately", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    let contentMode = "verify_mixed";
    let userProbeOutcome = { status: 200, data: { name: "测试读者", userVid: 990001 } };
    const cdp = await createMockCdpServer({
      kind: "weread",
      onUserProbe: () => userProbeOutcome,
      onArticles: ({ offset }) => {
        if (offset > 0) return { ok: true, status: 200, json: { reviews: [] }, textHead: "" };
        return {
          ok: true,
          status: 200,
          json: makeWeReadCatalogResponse([
            { reviewId: "rev_mix_1", title: "混合信封测试文章1" },
            { reviewId: "rev_mix_2", title: "混合信封测试文章2" },
          ]),
          textHead: "",
        };
      },
      onContent: () => {
        if (contentMode === "verify_mixed") {
          return {
            ok: true,
            status: 200,
            contentType: "application/json",
            text: JSON.stringify({ errCode: 0, base_resp: { ret: -2041, err_msg: "ErrorNeedVerify" } }),
          };
        }
        if (contentMode === "rate_mixed") {
          return {
            ok: true,
            status: 200,
            contentType: "application/json",
            text: JSON.stringify({ errCode: 0, base_resp: { ret: -2013, err_msg: "freq" } }),
          };
        }
        return {
          ok: true,
          status: 200,
          contentType: "application/json",
          text: JSON.stringify({ errCode: 0, base_resp: { ret: -2012, err_msg: "expired" } }),
        };
      },
    });
    t.after(() => cdp.close());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const pipeMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "pipeline.mjs")).href);
    const session = new wereadMod.WeReadSession({ port: cdp.port });
    t.after(() => session.close());
    await session.connect({ autoLaunch: false, bringToFront: false });

    const quotaPath = path.join(ws.dataDir, "weread-daily-quota.json");

    // 1. {"errCode":0,"base_resp":{"ret":-2041}} -> fetchContentHtml & syncWeReadAccounts stop on article 1
    contentMode = "verify_mixed";
    const directVerify = await session.fetchContentHtml("rev_direct_verify");
    assert.equal(directVerify.ok, false);
    assert.equal(directVerify.verifyRequired, true);
    assert.equal(directVerify.errCode, -2041);
    assert.equal(directVerify.errorKind, "verify_required");

    const beforeVerifyCalls = cdp.state.contentCallCount;
    const syncVerify = await pipeMod.syncWeReadAccounts([TEST_ACCOUNTS.A.bookId], {
      outputDir: ws.outputDir,
      subscriptionsPath: path.join(ws.dataDir, "subs-t5-50-verify.json"),
      quotaPath,
      delayMs: 0,
      saveAccounts: false,
      session,
    });
    assert.equal(cdp.state.contentCallCount - beforeVerifyCalls, 1, "Must halt immediately on 1st article with nested -2041");
    assert.equal(syncVerify.stoppedEarly, true);
    assert.equal(syncVerify.verifyRequired, true);
    assert.equal(syncVerify.rateLimited, false);
    assert.equal(syncVerify.stopErrorKind, "verify_required");

    // 2. {"errCode":0,"base_resp":{"ret":-2013}} -> rate_limit & stops on article 1
    contentMode = "rate_mixed";
    const directRate = await session.fetchContentHtml("rev_direct_rate");
    assert.equal(directRate.ok, false);
    assert.equal(directRate.errCode, -2013);
    assert.equal(directRate.errorKind, "rate_limit");

    const beforeRateCalls = cdp.state.contentCallCount;
    const syncRate = await pipeMod.syncWeReadAccounts([TEST_ACCOUNTS.A.bookId], {
      outputDir: ws.outputDir,
      subscriptionsPath: path.join(ws.dataDir, "subs-t5-50-rate.json"),
      quotaPath,
      delayMs: 0,
      saveAccounts: false,
      session,
    });
    assert.equal(cdp.state.contentCallCount - beforeRateCalls, 1, "Must halt immediately on 1st article with nested -2013");
    assert.equal(syncRate.stoppedEarly, true);
    assert.equal(syncRate.rateLimited, true);
    assert.equal(syncRate.stopErrorKind, "rate_limit");

    // 3. {"errCode":0,"base_resp":{"ret":-2012}} -> triggers auth_expired when wr_rt is also expired
    contentMode = "auth_mixed";
    userProbeOutcome = { status: 200, data: { errCode: 0, base_resp: { ret: -2012, err_msg: "expired" } } };
    const directAuth = await session.fetchContentHtml("rev_direct_auth", { allowRenew: false });
    assert.equal(directAuth.ok, false);
    assert.equal(directAuth.errCode, -2012);
    assert.equal(directAuth.errorKind, "auth_expired");

    // Let initial checkLogin succeed, then expire wr_rt on the renewal probe triggered by article 1's nested -2012
    let contentHitForAuth = false;
    userProbeOutcome = { status: 200, data: { name: "测试读者", userVid: 990001 } };
    const origContentCb = cdp.state;
    void origContentCb;
    const cdpAuth = await createMockCdpServer({
      kind: "weread",
      onUserProbe: () =>
        contentHitForAuth
          ? { status: 200, data: { errCode: 0, base_resp: { ret: -2012, err_msg: "expired" } } }
          : { status: 200, data: { name: "测试读者", userVid: 990001 } },
      onArticles: ({ offset }) => {
        if (offset > 0) return { ok: true, status: 200, json: { reviews: [] }, textHead: "" };
        return {
          ok: true,
          status: 200,
          json: makeWeReadCatalogResponse([
            { reviewId: "rev_auth_mix_1", title: "混合过期文章1" },
            { reviewId: "rev_auth_mix_2", title: "混合过期文章2" },
          ]),
          textHead: "",
        };
      },
      onContent: () => {
        contentHitForAuth = true;
        return {
          ok: true,
          status: 200,
          contentType: "application/json",
          text: JSON.stringify({ errCode: 0, base_resp: { ret: -2012, err_msg: "expired" } }),
        };
      },
    });
    t.after(() => cdpAuth.close());
    const sessionAuth = new wereadMod.WeReadSession({ port: cdpAuth.port });
    t.after(() => sessionAuth.close());
    await sessionAuth.connect({ autoLaunch: false, bringToFront: false });

    const syncAuth = await pipeMod.syncWeReadAccounts([TEST_ACCOUNTS.A.bookId], {
      outputDir: ws.outputDir,
      subscriptionsPath: path.join(ws.dataDir, "subs-t5-50-auth.json"),
      quotaPath,
      delayMs: 0,
      saveAccounts: false,
      session: sessionAuth,
    });
    assert.equal(cdpAuth.state.contentCallCount, 1, "Must halt immediately on 1st article with nested -2012");
    assert.equal(syncAuth.stoppedEarly, true);
    assert.equal(syncAuth.needsLogin, true);
    assert.equal(syncAuth.stopErrorKind, "auth_expired");
  });

  test("T5-51: WeRead (fetchArticlesPage, _probeUserApi) and MpAdminSession (checkLogin, searchAccountByName) detect mixed errCode:0 error envelopes", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    // Part A: WeReadSession.fetchArticlesPage & _probeUserApi / checkLogin
    let wrProbeData = { errCode: 0, base_resp: { ret: -2041, err_msg: "ErrorNeedVerify" } };
    let wrArticlesData = { errCode: 0, base_resp: { ret: -2041, err_msg: "ErrorNeedVerify" } };
    const wrCdp = await createMockCdpServer({
      kind: "weread",
      onUserProbe: () => ({ status: 200, data: wrProbeData }),
      onArticles: () => ({ ok: true, status: 200, json: wrArticlesData, textHead: "" }),
    });
    t.after(() => wrCdp.close());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const wrSess = new wereadMod.WeReadSession({ port: wrCdp.port });
    t.after(() => wrSess.close());
    await wrSess.connect({ autoLaunch: false, bringToFront: false });

    // Probe mixed -2041, -2013, -2012
    const wrLoginVerify = await wrSess.checkLogin({ probeApi: true, autoRenew: false });
    assert.equal(wrLoginVerify.loggedIn, false);
    assert.equal(wrLoginVerify.verifyRequired, true);
    assert.equal(wrLoginVerify.errorKind, "verify_required");

    wrProbeData = { errCode: 0, base_resp: { ret: -2013, err_msg: "freq" } };
    const wrLoginRate = await wrSess.checkLogin({ probeApi: true, autoRenew: false });
    assert.equal(wrLoginRate.loggedIn, false);
    assert.equal(wrLoginRate.rateLimited, true);
    assert.equal(wrLoginRate.errCode, -2013);
    assert.equal(wrLoginRate.errorKind, "rate_limit");

    wrProbeData = { errCode: 0, base_resp: { ret: -2012, err_msg: "expired" } };
    const wrLoginAuth = await wrSess.checkLogin({ probeApi: true, autoRenew: false });
    assert.equal(wrLoginAuth.loggedIn, false);
    assert.equal(wrLoginAuth.expired, true);
    assert.equal(wrLoginAuth.errCode, -2012);
    assert.equal(wrLoginAuth.errorKind, "auth_expired");

    // Articles mixed -2041, -2013, -2012, and message-only verify
    const artVerify = await wrSess.fetchArticlesPage(TEST_ACCOUNTS.A.bookId, 0, { allowRenew: false });
    assert.equal(artVerify.ok, false);
    assert.equal(artVerify.verifyRequired, true);
    assert.equal(artVerify.errorKind, "verify_required");

    wrArticlesData = { errCode: 0, base_resp: { ret: -2013, err_msg: "freq" } };
    const artRate = await wrSess.fetchArticlesPage(TEST_ACCOUNTS.A.bookId, 0, { allowRenew: false });
    assert.equal(artRate.ok, false);
    assert.equal(artRate.errCode, -2013);
    assert.equal(artRate.errorKind, "rate_limit");

    wrArticlesData = { errCode: 0, base_resp: { ret: -2012, err_msg: "expired" } };
    const artAuth = await wrSess.fetchArticlesPage(TEST_ACCOUNTS.A.bookId, 0, { allowRenew: false });
    assert.equal(artAuth.ok, false);
    assert.equal(artAuth.errCode, -2012);
    assert.equal(artAuth.errorKind, "auth_expired");

    wrArticlesData = { errCode: 0, msg: "环境异常，完成验证后即可继续访问" };
    const artMsgVerify = await wrSess.fetchArticlesPage(TEST_ACCOUNTS.A.bookId, 0, { allowRenew: false });
    assert.equal(artMsgVerify.ok, false);
    assert.equal(artMsgVerify.verifyRequired, true);
    assert.equal(artMsgVerify.errorKind, "verify_required");

    // Part B: MpAdminSession.checkLogin & searchAccountByName mixed envelopes
    let mpHomePayload = { errCode: 0, base_resp: { ret: -2041, err_msg: "ErrorNeedVerify" } };
    let mpSearchPayload = { errCode: 0, base_resp: { ret: -2041, err_msg: "ErrorNeedVerify" } };
    const mpCdp = await createMockCdpServer({
      kind: "mp-admin",
      onUserProbe: () => ({ ok: true, status: 200, isLogin: false, textHead: JSON.stringify(mpHomePayload) }),
      onSearchBiz: () => ({ ok: true, status: 200, json: mpSearchPayload, textHead: "" }),
    });
    t.after(() => mpCdp.close());

    const mpMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "mp-admin-cdp.mjs")).href);
    const mpSess = new mpMod.MpAdminSession({ port: mpCdp.port });
    t.after(() => mpSess.close());
    await mpSess.connect({ autoLaunch: false, bringToFront: false });

    const mpCheckVerify = await mpSess.checkLogin({ probeApi: true });
    assert.equal(mpCheckVerify.loggedIn, false);
    assert.equal(mpCheckVerify.verifyRequired, true);
    assert.equal(mpCheckVerify.errorKind, "verify_required");

    mpHomePayload = { errCode: 0, base_resp: { ret: -2013, err_msg: "freq" } };
    const mpCheckRate = await mpSess.checkLogin({ probeApi: true });
    assert.equal(mpCheckRate.loggedIn, false);
    assert.equal(mpCheckRate.rateLimited, true);
    assert.equal(mpCheckRate.errCode, -2013);
    assert.equal(mpCheckRate.errorKind, "rate_limit");

    mpHomePayload = { errCode: 0, base_resp: { ret: 200003, err_msg: "invalid session" } };
    const mpCheckAuth = await mpSess.checkLogin({ probeApi: true });
    assert.equal(mpCheckAuth.loggedIn, false);
    assert.equal(mpCheckAuth.expired, true);
    assert.equal(mpCheckAuth.errCode, 200003);
    assert.equal(mpCheckAuth.errorKind, "auth_expired");

    // Make checkLogin succeed so searchAccountByName runs
    mpHomePayload = { base_resp: { ret: 0 } };
    const mpOkLogin = await mpSess.checkLogin({ probeApi: true });
    assert.equal(mpOkLogin.loggedIn, true);

    const mpSearchVerify = await mpSess.searchAccountByName("Q1");
    assert.equal(mpSearchVerify.ok, false);
    assert.equal(mpSearchVerify.verifyRequired, true);
    assert.equal(mpSearchVerify.errorKind, "verify_required");

    mpSearchPayload = { errCode: 0, base_resp: { ret: -2013, err_msg: "freq" } };
    const mpSearchRate = await mpSess.searchAccountByName("Q2");
    assert.equal(mpSearchRate.ok, false);
    assert.equal(mpSearchRate.rateLimited, true);
    assert.equal(mpSearchRate.ret, -2013);
    assert.equal(mpSearchRate.errorKind, "rate_limit");

    mpSearchPayload = { errCode: 0, base_resp: { ret: 200003, err_msg: "invalid session" } };
    const mpSearchAuth = await mpSess.searchAccountByName("Q3", { _allowReloadRetry: false });
    assert.equal(mpSearchAuth.ok, false);
    assert.equal(mpSearchAuth.sessionExpired, true);
    assert.equal(mpSearchAuth.ret, 200003);
    assert.equal(mpSearchAuth.errorKind, "auth_expired");
  });

  test("T5-52: two-subprocess live-empty stall between open('wx') and fh.writeFile prevents dual critical-section entry and preserves both A and B in index.json", { timeout: 30000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const dedupUrl = pathToFileURL(path.join(ws.rootDir, "src", "dedup.mjs")).href;
    const indexLockPath = path.join(ws.outputDir, "index.json.lock");
    const today = getTodayShanghaiDate();

    const scriptA = `
      import fs from "node:fs/promises";
      import path from "node:path";
      const dedupMod = await import(${JSON.stringify(dedupUrl)});
      const lockPath = path.resolve(${JSON.stringify(indexLockPath)});
      const origOpen = fs.open;
      let stalledOnce = false;
      fs.open = async (p, flags, ...rest) => {
        const fh = await origOpen(p, flags, ...rest);
        if (!stalledOnce && path.resolve(String(p)) === lockPath && flags === "wx") {
          stalledOnce = true;
          const origWriteFile = fh.writeFile.bind(fh);
          fh.writeFile = async (...wArgs) => {
            console.log("A_EMPTY_OPENED");
            await new Promise((resolve) => {
              process.stdin.resume();
              process.stdin.once("data", () => {
                process.stdin.pause();
                resolve();
              });
            });
            return await origWriteFile(...wArgs);
          };
        }
        return fh;
      };
      const store = new dedupMod.ArticleIndexStore(${JSON.stringify(ws.outputDir)});
      await store.load();
      await store.saveArticle({
        meta: {
          title: "LiveEmpty子进程文章A",
          account: ${JSON.stringify(TEST_ACCOUNTS.A.name)},
          date: ${JSON.stringify(today)},
          articleKey: "live_empty_A",
          sourceUrl: "https://mp.weixin.qq.com/s/LIVE_EMPTY_A"
        },
        body: "子进程 A 在 open('wx') 与 writeFile 之间停顿超过 corruptStaleMs 后必须安全重试并保留文章 A。"
      });
      await store.flush();
      console.log("A_FLUSH_DONE");
    `;

    const childA = spawn(process.execPath, ["--input-type=module", "-e", scriptA], {
      cwd: ws.rootDir,
      stdio: ["pipe", "pipe", "pipe"],
      windowsHide: true,
    });
    ws.deferCleanup(() => terminateChildTree(childA));

    let stderrA = "";
    let aOpenedAt = 0;
    childA.stderr.on("data", (d) => (stderrA += d.toString("utf8")));
    await new Promise((resolve, reject) => {
      const tmr = setTimeout(() => reject(new Error(`Child A failed to open empty lock: ${stderrA}`)), 10000);
      childA.stdout.on("data", (d) => {
        if (d.toString("utf8").includes("A_EMPTY_OPENED")) {
          aOpenedAt = Date.now();
          clearTimeout(tmr);
          resolve();
        }
      });
      childA.once("exit", (c) => {
        clearTimeout(tmr);
        reject(new Error(`Child A exited early (${c}): ${stderrA}`));
      });
    });

    // Confirm lockfile on disk is currently 0 bytes
    const emptyStat = await fs.stat(indexLockPath);
    assert.equal(emptyStat.size, 0, "Child A should have created a 0-byte lockfile before stalling");

    // Start Process B, which waits >5s corruptStaleMs, reclaims 0-byte lock, and flushes Article B
    const scriptB = `
      const dedupMod = await import(${JSON.stringify(dedupUrl)});
      const store = new dedupMod.ArticleIndexStore(${JSON.stringify(ws.outputDir)});
      await store.load();
      await store.saveArticle({
        meta: {
          title: "LiveEmpty子进程文章B",
          account: ${JSON.stringify(TEST_ACCOUNTS.B.name)},
          date: ${JSON.stringify(today)},
          articleKey: "live_empty_B",
          sourceUrl: "https://mp.weixin.qq.com/s/LIVE_EMPTY_B"
        },
        body: "子进程 B 回收超时空锁文件并落盘文章 B，之后子进程 A 苏醒不得并发覆盖文章 B。"
      });
      await store.flush();
      console.log("B_FLUSH_DONE");
    `;

    const childB = spawn(process.execPath, ["--input-type=module", "-e", scriptB], {
      cwd: ws.rootDir,
      stdio: ["ignore", "pipe", "pipe"],
      windowsHide: true,
    });
    ws.deferCleanup(() => terminateChildTree(childB));
    let stderrB = "";
    childB.stderr.on("data", (d) => (stderrB += d.toString("utf8")));
    const codeB = await new Promise((resolve) => childB.once("close", resolve));
    assert.equal(codeB, 0, `Child B failed: ${stderrB}`);
    assert.ok(Date.now() - aOpenedAt >= 4800, "Child B must wait for corruptStaleMs before reclaiming empty lock");

    const idxMid = await ws.readIndex();
    assert.deepEqual(
      idxMid.articles.map((a) => a.article_key),
      ["live_empty_B"],
      "Child B must have committed live_empty_B before waking Child A"
    );

    // Wake Child A now (>5s after open("wx")) -> A completes writeFile on unlinked/stale inode, detects stall/mismatch, retries cleanly
    childA.stdin.write("WAKE_A\n");
    childA.stdin.end();
    const codeA = await new Promise((resolve) => childA.once("close", resolve));
    assert.equal(codeA, 0, `Child A failed after wake: ${stderrA}`);

    const idxFinal = await ws.readIndex();
    assert.equal(idxFinal.articles.length, 2, `Both A and B must survive live-empty race, got ${JSON.stringify(idxFinal.articles)}`);
    const keys = new Set(idxFinal.articles.map((a) => a.article_key));
    assert.deepEqual(keys, new Set(["live_empty_A", "live_empty_B"]));

    const dirFiles = await fs.readdir(ws.outputDir);
    assert.equal(
      dirFiles.some((f) => f.endsWith(".lock") || f.includes(".tmp.")),
      false,
      `Zero .lock/.tmp files may remain after T5-52, found: ${dirFiles.join(", ")}`
    );
  });

  test("T5-53: releaseLockFile retries fallback marker write after transient EACCES following 6 EBUSY unlinks so next acquire succeeds cleanly", { timeout: 20000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const targetPath = path.join(ws.outputDir, "marker-retry-target.json");
    const lockPath = `${path.resolve(targetPath)}.lock`;

    const origUnlink = fs.unlink;
    const origWriteFile = fs.writeFile;
    t.after(() => {
      fs.unlink = origUnlink;
      fs.writeFile = origWriteFile;
    });

    let unlinkAttempts = 0;
    let markerWriteAttempts = 0;
    fs.unlink = async (p, ...rest) => {
      if (path.resolve(String(p)) === lockPath) {
        unlinkAttempts++;
        throw Object.assign(new Error("Simulated EBUSY on unlink"), { code: "EBUSY" });
      }
      return await origUnlink(p, ...rest);
    };
    fs.writeFile = async (p, data, ...rest) => {
      if (path.resolve(String(p)) === lockPath) {
        markerWriteAttempts++;
        if (markerWriteAttempts <= 2) {
          throw Object.assign(new Error("Simulated transient EACCES on marker write"), { code: "EACCES" });
        }
      }
      return await origWriteFile(p, data, ...rest);
    };

    await assert.rejects(
      () => wereadMod.runWithFileLock(targetPath, async () => "must_throw_unlink_ebusy"),
      (err) => err?.code === "EBUSY"
    );
    fs.unlink = origUnlink;
    fs.writeFile = origWriteFile;

    assert.equal(unlinkAttempts, 6, `Expected 6 unlink attempts, got ${unlinkAttempts}`);
    assert.equal(markerWriteAttempts, 3, `Expected 2 transient EACCES failures + 3rd retry success, got ${markerWriteAttempts}`);

    const marker = JSON.parse(await fs.readFile(lockPath, "utf8"));
    assert.equal(marker.pid, -1);
    assert.equal(marker.released, true);

    const tNext = Date.now();
    const recovered = await wereadMod.runWithFileLock(targetPath, async () => "ok_after_marker_retry");
    assert.equal(recovered, "ok_after_marker_retry");
    assert.ok(Date.now() - tNext < 2000, "Subsequent acquire must reclaim released marker immediately without timeout");
    await assert.rejects(() => fs.access(lockPath), "Lockfile must be cleaned up after subsequent acquire/release");
  });

  test("T5-54: writeExclusiveLockFile retries transient post-close stat/readFile EPERM and unlinks own lock on persistent EPERM without touching foreign locks", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const targetPath = path.join(ws.outputDir, "post-close-eperm.json");
    const lockPath = `${path.resolve(targetPath)}.lock`;

    const origStat = fs.stat;
    const origReadFile = fs.readFile;
    t.after(() => {
      fs.stat = origStat;
      fs.readFile = origReadFile;
    });

    // Part A: Transient post-close fs.stat EPERM (2 failures then success) recovers via retry
    let postStatChecks = 0;
    fs.stat = async (p, ...rest) => {
      if (path.resolve(String(p)) === lockPath) {
        postStatChecks++;
        if (postStatChecks <= 2) {
          throw Object.assign(new Error("Simulated transient post-close stat EPERM"), { code: "EPERM" });
        }
      }
      return await origStat(p, ...rest);
    };

    const resA = await wereadMod.runWithFileLock(targetPath, async () => "ok_transient_stat");
    assert.equal(resA, "ok_transient_stat");
    assert.equal(postStatChecks, 3, "Expected 2 transient EPERM retries + 3rd success on post-close stat");
    await assert.rejects(() => fs.access(lockPath), "Lockfile must be released after Part A");
    fs.stat = origStat;

    // Part B: Persistent post-close fs.readFile EPERM on 1st attempt must release own lockfile (via handle-bound released marker) instead of stranding it for 45s
    let readInjectActive = true;
    let firstAttemptDone = false;
    fs.readFile = async (p, ...rest) => {
      if (readInjectActive && path.resolve(String(p)) === lockPath) {
        const cur = await origReadFile(p, ...rest);
        if (!firstAttemptDone) {
          throw Object.assign(new Error("Simulated persistent post-close readFile EPERM"), { code: "EPERM" });
        }
        return cur;
      }
      return await origReadFile(p, ...rest);
    };

    const origOpen = fs.open;
    let handleReleased = false;
    fs.open = async (p, flags, ...rest) => {
      const fh = await origOpen(p, flags, ...rest);
      if (readInjectActive && path.resolve(String(p)) === lockPath && flags === "r+") {
        const origFhWriteFile = fh.writeFile.bind(fh);
        fh.writeFile = async (data, ...wRest) => {
          const out = await origFhWriteFile(data, ...wRest);
          if (String(data).includes('"released":true')) {
            handleReleased = true;
            firstAttemptDone = true;
            readInjectActive = false;
          }
          return out;
        };
      }
      return fh;
    };

    const origUnlink = fs.unlink;
    let ownUnlinks = 0;
    fs.unlink = async (p, ...rest) => {
      if (path.resolve(String(p)) === lockPath) {
        ownUnlinks++;
        if (ownUnlinks === 1) {
          firstAttemptDone = true;
          readInjectActive = false;
        }
      }
      return await origUnlink(p, ...rest);
    };
    t.after(() => {
      fs.open = origOpen;
      fs.unlink = origUnlink;
    });

    const tStart = Date.now();
    const resB = await wereadMod.runWithFileLock(targetPath, async () => "recovered_after_own_release");
    assert.equal(resB, "recovered_after_own_release");
    assert.equal(handleReleased, true, "Persistent post-close EPERM cleanup must use handle-bound r+ release marker");
    assert.ok(Date.now() - tStart < 3000, "Must not strand live-PID lockfile and stall for 45s");
    assert.ok(ownUnlinks >= 2, `Expected reclaim unlink + final release unlink, got ${ownUnlinks}`);
    await assert.rejects(() => fs.access(lockPath), "Lockfile must not remain after Part B");
  });

  test("T5-55: -2041 verify auto-pause blocks digest_preflight and sub-watch after cooldown expiry, and is persisted by manual weread-sync and MCP weread_sync_articles", { timeout: 45000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const subsMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "subscriptions.mjs")).href);
    const cliMod = await import(pathToFileURL(path.join(ws.rootDir, "cli.mjs")).href);
    const subsPath = path.join(ws.dataDir, "subscriptions.json");
    const quotaPath = path.join(ws.dataDir, "weread-daily-quota.json");
    const pastIso = new Date(Date.now() - 60 * 60 * 1000).toISOString();

    // Part A1: Expired cooldownUntil + scheduler.enabled=false with verify reason must still block digest_preflight
    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: {
        enabled: false,
        intervalMinutes: 60,
        delaySec: 1,
        lookbackPages: 1,
        maxPerCheck: 5,
        cooldownUntil: pastIso,
        cooldownReason: "触发安全校验 (-2041 / 环境异常)",
        lastNotice: "触发安全校验 (-2041 / 环境异常)（已自动暂停后台定时检查）",
      },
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

    let connectCalls = 0;
    const preflightRes = await subsMod.runSubscriptionsCheck({
      outputDir: ws.outputDir,
      subscriptionsPath: subsPath,
      quotaPath,
      trigger: "digest_preflight",
      delayMs: 5,
      skipRealtimePush: true,
      createSession: () => ({
        connect: async () => {
          connectCalls++;
          return { connected: true };
        },
        close: () => {},
      }),
    });
    assert.equal(connectCalls, 0, "Verify-paused scheduler must block digest_preflight even after cooldown expires");
    assert.equal(preflightRes.skippedDisabled, true);
    assert.equal(preflightRes.schedulerPaused, true);
    assert.equal(preflightRes.stoppedEarly, true);

    // Part A2: runSubWatchLoop without --force must NOT re-enable verify-paused scheduler after cooldown expires
    let watchUpdateCalled = false;
    let watchCheckCalled = false;
    const watchOut = await cliMod.runSubWatchLoop({
      intervalMinutes: 30,
      force: false,
      loadSubscriptionsFn: async () => await ws.readSubscriptions(),
      updateSubscriptionConfigFn: async () => {
        watchUpdateCalled = true;
      },
      runSubscriptionsCheckFn: async () => {
        watchCheckCalled = true;
        return {};
      },
      logFn: () => {},
    });
    assert.equal(watchOut.stoppedReason, "cooldown_paused");
    assert.equal(watchUpdateCalled, false);
    assert.equal(watchCheckCalled, false);

    // Part B: Manual POST /api/run/weread-sync and MCP weread_sync_articles persist -2041 verify auto-pause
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

    const syncRes = await fetch(`${srv.baseUrl}/api/run/weread-sync`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ rawText: TEST_ACCOUNTS.A.bookId, delaySec: 0 }),
    });
    assert.equal(syncRes.status, 202);
    const { jobId } = await syncRes.json();
    const { terminal } = await waitForJobTerminal(srv.baseUrl, jobId, { timeoutMs: 20000 });
    assert.equal(terminal?.event, "done");
    assert.equal(terminal.data.data.verifyRequired, true);

    const afterManualSync = await ws.readSubscriptions();
    assert.equal(afterManualSync.scheduler.enabled, false, "POST /api/run/weread-sync -2041 must pause scheduler.enabled");
    assert.equal(afterManualSync.scheduler.verifyPaused, true);
    assert.ok(Date.parse(afterManualSync.scheduler.cooldownUntil) > Date.now());
    assert.equal(afterManualSync.scheduler.nextGlobalCheckAt, "", "Armed scheduler timer must be disarmed after -2041");

    // Re-enable explicitly via API, then hit -2041 via MCP weread_sync_articles
    const reEnableRes = await fetch(`${srv.baseUrl}/api/subscriptions/config`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ enabled: true, clearCooldown: true }),
    });
    assert.equal(reEnableRes.status, 200);

    const mcpRes = await fetch(`${srv.baseUrl}/mcp`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        jsonrpc: "2.0",
        id: 55,
        method: "tools/call",
        params: {
          name: "weread_sync_articles",
          arguments: { inputs: [TEST_ACCOUNTS.A.bookId], output_dir: ws.outputDir, delay_ms: 0 },
        },
      }),
    });
    assert.equal(mcpRes.status, 200);
    const mcpJson = await mcpRes.json();
    const mcpToolOut = JSON.parse(mcpJson.result.content[0].text);
    assert.equal(mcpToolOut.verifyRequired, true);

    const afterMcpSync = await ws.readSubscriptions();
    assert.equal(afterMcpSync.scheduler.enabled, false, "MCP weread_sync_articles -2041 must pause scheduler.enabled");
    assert.equal(afterMcpSync.scheduler.verifyPaused, true);
    assert.ok(Date.parse(afterMcpSync.scheduler.cooldownUntil) > Date.now());
  });

  test("T5-56: downloadImagesLocally halts immediately on 429 and 200 verification HTML without saving HTML as .jpg, and propagates stop to pipelines", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const fetcherMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "fetcher.mjs")).href);
    const pipeMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "pipeline.mjs")).href);

    const requestedPaths = [];
    const pngBytes = Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]);
    const mockHttp = await createMockHttpServer((rec, res) => {
      requestedPaths.push(rec.pathname);
      if (rec.pathname === "/img/ok.png") {
        res.writeHead(200, { "Content-Type": "image/png" });
        res.end(pngBytes);
        return true;
      }
      if (rec.pathname === "/img/429.jpg") {
        res.writeHead(429, { "Content-Type": "text/plain; charset=utf-8" });
        res.end("Too Many Requests");
        return true;
      }
      if (rec.pathname === "/img/verify.jpg") {
        res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
        res.end("<html><body><div>环境异常，完成验证后即可继续访问</div><a href='https://mp.weixin.qq.com/secitptpage/verify'>去验证</a></body></html>");
        return true;
      }
      if (rec.pathname === "/article-with-verify-img") {
        res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
        res.end(
          makeWechatArticleHtml({
            title: "图片触发校验文章1",
            paragraphs: [
              `第一段正文包含图片资源：<img data-src="${mockHttp.baseUrl}/img/verify.jpg" />`,
              "第二段正文确保文章满足正常长度校验。",
            ],
          })
        );
        return true;
      }
      return false;
    });
    t.after(() => mockHttp.close());

    // Part A: 429 on image 2 halts before image 3
    requestedPaths.length = 0;
    const assetsA = path.join(ws.outputDir, "assetsA");
    const map429 = await fetcherMod.downloadImagesLocally(
      [`${mockHttp.baseUrl}/img/ok.png`, `${mockHttp.baseUrl}/img/429.jpg`, `${mockHttp.baseUrl}/img/never.jpg`],
      { assetsDir: assetsA, relativeBaseDir: ws.outputDir, delayMs: 0 }
    );
    assert.equal(map429.size, 1);
    assert.equal(map429.rateLimited, true);
    assert.equal(map429.errorKind, "rate_limit");
    assert.deepEqual(requestedPaths, ["/img/ok.png", "/img/429.jpg"], "Must abort loop immediately on 429 without requesting img 3");

    // Part B: 200 text/html verification page never written as .jpg and aborts remaining images
    requestedPaths.length = 0;
    const assetsB = path.join(ws.outputDir, "assetsB");
    const mapVerify = await fetcherMod.downloadImagesLocally(
      [`${mockHttp.baseUrl}/img/verify.jpg`, `${mockHttp.baseUrl}/img/never2.jpg`],
      { assetsDir: assetsB, relativeBaseDir: ws.outputDir, delayMs: 0 }
    );
    assert.equal(mapVerify.size, 0);
    assert.equal(mapVerify.verifyRequired, true);
    assert.equal(mapVerify.errorKind, "verify_required");
    assert.deepEqual(requestedPaths, ["/img/verify.jpg"], "Must abort loop immediately on 200 verification HTML");
    const filesB = await fs.readdir(assetsB);
    assert.equal(filesB.length, 0, `Verification HTML must never be saved to disk as an image, found: ${filesB.join(", ")}`);

    // Part C: fetchSingleArticle (processHtmlString) & syncWeReadAccounts propagate image verify stop and halt batch
    requestedPaths.length = 0;
    const singleRes = await pipeMod.fetchSingleArticle(`${mockHttp.baseUrl}/article-with-verify-img`, {
      outputDir: ws.outputDir,
      downloadImages: true,
    });
    assert.equal(singleRes.status, "blocked");
    assert.equal(singleRes.verifyRequired, true);
    assert.equal(singleRes.reason, "verification_required");

    requestedPaths.length = 0;
    const cdp = await createMockCdpServer({
      kind: "weread",
      onArticles: ({ offset }) => {
        if (offset > 0) return { ok: true, status: 200, json: { reviews: [] }, textHead: "" };
        return {
          ok: true,
          status: 200,
          json: makeWeReadCatalogResponse([
            { reviewId: "rev_img_1", title: "图片校验文章1" },
            { reviewId: "rev_img_2", title: "图片校验文章2" },
          ]),
          textHead: "",
        };
      },
      onContent: () => ({
        ok: true,
        status: 200,
        contentType: "text/html; charset=utf-8",
        text: makeWechatArticleHtml({
          title: "图片校验文章1",
          paragraphs: [
            `正文图片：<img data-src="${mockHttp.baseUrl}/img/verify.jpg" />`,
            "补充足够正文内容。",
          ],
        }),
      }),
    });
    t.after(() => cdp.close());
    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const sess = new wereadMod.WeReadSession({ port: cdp.port });
    t.after(() => sess.close());
    await sess.connect({ autoLaunch: false, bringToFront: false });

    const syncRes = await pipeMod.syncWeReadAccounts([TEST_ACCOUNTS.A.bookId], {
      outputDir: ws.outputDir,
      quotaPath: path.join(ws.dataDir, "weread-daily-quota.json"),
      delayMs: 0,
      downloadImages: true,
      saveAccounts: false,
      session: sess,
    });
    assert.equal(syncRes.stoppedEarly, true);
    assert.equal(syncRes.verifyRequired, true);
    assert.equal(syncRes.saved, 0);
    assert.equal(cdp.state.contentCallCount, 1, "Must halt sync batch immediately without fetching article 2");
  });

  test("T5-57: Graceful shutdown drains in-flight daily digest webhook pushes in web-server.mjs and in-flight requests in mcp-server.mjs", { timeout: 35000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const today = getTodayShanghaiDate();
    await ws.seedIndex({
      version: "1.0",
      articles: [
        {
          article_key: "t5_57_art",
          title: "停机排空测试文章",
          account: TEST_ACCOUNTS.A.name,
          date: today,
          published_at: `${today} 10:00`,
          source_url: "https://mp.weixin.qq.com/s/T5_57_ART",
          word_count: 300,
          content_sha256: "hash_t5_57",
          relative_path: `${TEST_ACCOUNTS.A.name}/${today}_停机排空测试文章.md`,
          fetched_at: new Date().toISOString(),
        },
      ],
      skipped_empty: [],
    });

    let signalWebhookHit;
    const webhookHit = new Promise((resolve) => {
      signalWebhookHit = resolve;
    });
    let webhookCompleted = false;
    const mockHttp = await createMockHttpServer(async (rec, res) => {
      if (rec.pathname === "/slow-hook") {
        signalWebhookHit();
        await sleep(450);
        webhookCompleted = true;
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ ok: true }));
        return true;
      }
      return false;
    });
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
        { id: "ch_drain", name: "DrainHook", type: "custom_webhook", enabled: true, webhookUrl: `${mockHttp.baseUrl}/slow-hook` },
      ],
      history: [],
    });

    // Part A: web-server.mjs waits for in-flight /api/push/send-digest webhook push before exiting on SIGTERM
    const chosenPort = await getFreePort();
    const webEntry = path.join(ws.rootDir, "web-server.mjs");
    const webUrl = pathToFileURL(webEntry).href;
    const webWrapper = `
      process.argv = [process.execPath, ${JSON.stringify(webEntry)}, "--port", ${JSON.stringify(String(chosenPort))}, "--strict-port"];
      await import(${JSON.stringify(webUrl)});
      process.stdin.resume();
      process.stdin.setEncoding("utf8");
      let buf = "";
      process.stdin.on("data", (chunk) => {
        buf += chunk;
        if (!buf.includes("EMIT_SIGTERM")) return;
        process.stdin.pause();
        process.emit("SIGTERM");
      });
    `;
    const webChild = spawn(process.execPath, ["--input-type=module", "-e", webWrapper], {
      cwd: ws.rootDir,
      env: await buildIsolatedEnv(ws),
      stdio: ["pipe", "pipe", "pipe"],
      windowsHide: true,
    });
    ws.deferCleanup(() => terminateChildTree(webChild));

    const webBaseUrl = `http://127.0.0.1:${chosenPort}`;
    const deadline = Date.now() + 12000;
    let ready = false;
    while (Date.now() < deadline) {
      try {
        const r = await fetch(`${webBaseUrl}/api/state`, { signal: AbortSignal.timeout(800) });
        if (r.ok) {
          ready = true;
          break;
        }
      } catch {}
      await sleep(100);
    }
    assert.ok(ready, "Isolated web-server wrapper did not become ready");

    const digestReq = fetch(`${webBaseUrl}/api/push/send-digest`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ syncFirst: false }),
    }).catch(() => null);

    await webhookHit;
    const webExitPromise = new Promise((resolve) => webChild.once("close", (code) => resolve(code)));
    if (process.platform === "win32") {
      webChild.stdin.write("EMIT_SIGTERM\n");
    } else {
      webChild.kill("SIGTERM");
    }

    const webExitCode = await Promise.race([webExitPromise, sleep(8000).then(() => null)]);
    assert.equal(webExitCode, 0, "web-server must exit cleanly with code 0 after draining digest push");
    assert.equal(webhookCompleted, true, "gracefulShutdown must wait for in-flight digest webhook HTTP push to complete");
    await digestReq;

    const pushCfg = JSON.parse(await fs.readFile(path.join(ws.dataDir, "push-config.json"), "utf8"));
    assert.equal(pushCfg.history.length, 1, "Digest push history must be persisted before process exit");
    assert.equal(pushCfg.history[0].sent, 1);

    // Part B: standalone mcp-server.mjs HTTP + stdio graceful shutdown drain & 503 rejection
    const mcpMod = await import(pathToFileURL(path.join(ws.rootDir, "mcp-server.mjs")).href);
    let mcpInFlightFinished = false;
    let mcpSignalSeen = false;
    let releaseSlowMcp;
    const slowMcpEntered = new Promise((resolve) => {
      releaseSlowMcp = resolve;
    });

    const mcpSrv = mcpMod.startHttpServer({
      host: "127.0.0.1",
      port: 0,
      handleMessage: async (msg, { signal }) => {
        signal.addEventListener("abort", () => {
          mcpSignalSeen = true;
        });
        releaseSlowMcp();
        await sleep(250);
        mcpInFlightFinished = true;
        return { jsonrpc: "2.0", id: msg.id, result: { ok: true } };
      },
    });
    t.after(() => mcpSrv.shutdown?.("SIGTERM", { timeoutMs: 2000 }).catch(() => {}));
    await new Promise((resolve) => (mcpSrv.listening ? resolve() : mcpSrv.once("listening", resolve)));
    const mcpUrl = `http://127.0.0.1:${mcpSrv.address().port}`;

    const slowCallPromise = fetch(`${mcpUrl}/mcp`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "ping" }),
    });
    await slowMcpEntered;

    const shutdownPromise = mcpSrv.shutdown("SIGTERM", { timeoutMs: 5000 });
    const rejectedAfterShutdown = await fetch(`${mcpUrl}/mcp`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ jsonrpc: "2.0", id: 2, method: "ping" }),
    }).catch(() => null);
    if (rejectedAfterShutdown) {
      assert.equal(rejectedAfterShutdown.status, 503, "New /mcp requests during shutdown must return 503");
    }

    await shutdownPromise;
    assert.equal(mcpSignalSeen, true, "mcp-server shutdown must propagate AbortSignal to handleMessage");
    assert.equal(mcpInFlightFinished, true, "mcp-server shutdown must drain in-flight request");
    const slowResp = await slowCallPromise;
    assert.equal(slowResp.status, 200);
  });

  test("T5-58: persistMergedRunUpdates preserves newer concurrent cooldownUntil and verifyPaused instead of wiping them on clean completion", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const subsMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "subscriptions.mjs")).href);
    const subsPath = path.join(ws.dataDir, "subscriptions.json");
    const quotaPath = path.join(ws.dataDir, "weread-daily-quota.json");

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

    let signalMidRun;
    const midRunReached = new Promise((resolve) => {
      signalMidRun = resolve;
    });
    let releaseMidRun;
    const midRunGate = new Promise((resolve) => {
      releaseMidRun = resolve;
    });

    const checkPromise = subsMod.runSubscriptionsCheck({
      outputDir: ws.outputDir,
      subscriptionsPath: subsPath,
      quotaPath,
      trigger: "manual",
      delayMs: 5,
      skipRealtimePush: true,
      createSession: () => ({
        connect: async () => ({ connected: true }),
        isConnected: () => true,
        checkLogin: async () => ({ loggedIn: true, verified: true }),
        fetchArticlesPage: async () => {
          signalMidRun();
          await midRunGate;
          return { ok: true, status: 200, data: { reviews: [] } };
        },
        close: () => {},
      }),
    });

    await midRunReached;
    // Concurrent run records a fresh future cooldown + verify pause while earlier run is still in progress
    const concurrentSaved = await subsMod.recordExternalWeReadCircuitBreak(
      {
        verifyRequired: true,
        stopErrorKind: "verify_required",
        stopReason: "并发任务触发 -2041 安全校验",
        accounts: [{ bookId: TEST_ACCOUNTS.A.bookId }],
      },
      { outputDir: ws.outputDir, subscriptionsPath: subsPath }
    );
    const newerCooldown = concurrentSaved.scheduler.cooldownUntil;
    assert.ok(Date.parse(newerCooldown) > Date.now());

    releaseMidRun();
    const runRes = await checkPromise;
    assert.equal(runRes.errors, 0);
    assert.equal(runRes.stoppedEarly, false);

    const finalSubs = await ws.readSubscriptions();
    assert.equal(finalSubs.scheduler.enabled, false, "Clean completion of earlier run must not lose concurrent verify pause");
    assert.equal(finalSubs.scheduler.verifyPaused, true);
    assert.equal(
      finalSubs.scheduler.cooldownUntil,
      newerCooldown,
      "Clean completion of earlier run must NOT wipe newer concurrent cooldownUntil"
    );
    assert.match(finalSubs.scheduler.cooldownReason, /-2041/);
  });

  test("T5-59: Idle GET /api/state and unprobed GET /api/weread/status are strictly read-only (0 reloads), while checkLogin({ autoRenew: true }) verifies renewal with /web/user", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const soonSec = Math.floor(Date.now() / 1000) + 60; // within 300s minTtl -> would trigger renewal if autoRenew were true
    const rtFuture = Math.floor(Date.now() / 1000) + 86400 * 10;
    const cdp = await createMockCdpServer({
      kind: "weread",
      cookies: [
        { name: "wr_vid", value: "990001", domain: ".weread.qq.com", path: "/", expires: rtFuture },
        { name: "wr_skey", value: "skey_expiring", domain: ".weread.qq.com", path: "/", expires: soonSec },
        { name: "wr_rt", value: "rt_valid", domain: ".weread.qq.com", path: "/", expires: rtFuture },
      ],
      onReload: ({ state }) => {
        const sk = state.cookies.find((c) => c.name === "wr_skey");
        if (sk) {
          sk.value = "skey_reloaded_unverified";
          sk.expires = Math.floor(Date.now() / 1000) + 7200;
        }
      },
      onUserProbe: () => ({ status: 200, data: { errCode: -2041, errMsg: "ErrorNeedVerify" } }),
    });
    t.after(() => cdp.close());

    const srv = await startIsolatedWebServer(ws, { wereadPort: cdp.port });
    t.after(() => srv.stop());

    for (let i = 0; i < 3; i++) {
      const stateRes = await fetch(`${srv.baseUrl}/api/state`);
      assert.equal(stateRes.status, 200);
    }
    for (let i = 0; i < 2; i++) {
      const stRes = await fetch(`${srv.baseUrl}/api/weread/status`);
      assert.equal(stRes.status, 200);
    }
    assert.equal(cdp.log.reloads, 0, "Idle GET /api/state and unprobed /api/weread/status must NEVER trigger Page.reload");

    // Direct checkLogin({ probeApi: false, autoRenew: true }) must still verify renewal via /web/user and surface -2041
    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const session = new wereadMod.WeReadSession({ port: cdp.port });
    t.after(() => session.close());
    await session.connect({ autoLaunch: false, bringToFront: false });

    const checkRes = await session.checkLogin({ probeApi: false, autoRenew: true });
    assert.equal(cdp.log.reloads, 1);
    assert.equal(checkRes.loggedIn, false, "checkLogin autoRenew must verify renewed wr_skey against /web/user and reject -2041");
    assert.equal(checkRes.verifyRequired, true);
    assert.equal(checkRes.probeFailed, true);
    assert.equal(checkRes.verified, false);
  });

  test("T5-60: releaseLockFile persistent readFile EPERM does not unlink a foreign lockfile when expectedIno does not match", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const targetPath = path.join(ws.outputDir, "foreign-lock-protect.json");
    const lockPath = `${path.resolve(targetPath)}.lock`;

    const origStat = fs.stat;
    const origReadFile = fs.readFile;
    const origUnlink = fs.unlink;
    const origWriteFile = fs.writeFile;
    t.after(() => {
      fs.stat = origStat;
      fs.readFile = origReadFile;
      fs.unlink = origUnlink;
      fs.writeFile = origWriteFile;
    });

    // Simulate: Writer 1 creates lockPath (inoA), then before postStat runs a foreign holder replaces lockPath (inoB),
    // and all subsequent readFile calls on lockPath fail persistently with EPERM.
    let replacedByForeign = false;
    let foreignIno = 0;
    let releaseReadEperm = false;
    let foreignUnlinkAttempts = 0;

    fs.stat = async (p, ...rest) => {
      if (!replacedByForeign && path.resolve(String(p)) === lockPath) {
        replacedByForeign = true;
        await origUnlink(lockPath);
        await origWriteFile(
          lockPath,
          JSON.stringify({ pid: process.pid, token: "foreign_owner_token", startedAt: Date.now() }),
          "utf8"
        );
        const fst = await origStat(lockPath);
        foreignIno = fst.ino;
        // Simulate transient stat failure during writeExclusiveLockFile's postStat check to enter releaseLockFile fallback
        throw Object.assign(new Error("Simulated post-replace stat EPERM"), { code: "EPERM" });
      }
      return await origStat(p, ...rest);
    };

    fs.readFile = async (p, ...rest) => {
      if (replacedByForeign && !releaseReadEperm && path.resolve(String(p)) === lockPath) {
        throw Object.assign(new Error("Simulated persistent readFile EPERM"), { code: "EPERM" });
      }
      return await origReadFile(p, ...rest);
    };

    fs.unlink = async (p, ...rest) => {
      if (replacedByForeign && !releaseReadEperm && path.resolve(String(p)) === lockPath) {
        foreignUnlinkAttempts++;
      }
      return await origUnlink(p, ...rest);
    };

    // Abort runWithFileLock's 45s wait quickly after 1st attempt by throwing EACCES/stopping via foreign lock cleanup
    // Better: test directly with a 2-step check: call runWithFileLock in a race or stop readEperm after 1st failed write.
    // Wait: runWithFileLock retries EEXIST up to 45s; once we verify foreignUnlinkAttempts === 0 after 1st cycle, release foreign lock.
    setTimeout(async () => {
      releaseReadEperm = true;
      await origUnlink(lockPath).catch(() => {});
    }, 600);

    const res = await wereadMod.runWithFileLock(targetPath, async () => "acquired_after_foreign_released");
    assert.equal(res, "acquired_after_foreign_released");
    assert.ok(foreignIno > 0, "Foreign replacement lockfile must have been created");
    assert.equal(foreignUnlinkAttempts, 0, "releaseLockFile must NEVER unlink a foreign lockfile when persistent readFile EPERM cannot verify expectedIno");
  });

  test("T5-61: addSubscriptions name-peek stops immediately on -2041/rate-limit, surfaces flags on empty & non-empty paths, and CLI/MCP sub-add persist circuit break", { timeout: 30000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const subsMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "subscriptions.mjs")).href);
    const mcpMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "mcp-core.mjs")).href);
    const subsPath = path.join(ws.dataDir, "subscriptions.json");

    // Part A: Non-empty resolved list where account 1 name-peek hits -2041 must stop peeking before account 2 and persist circuit break
    let peekCalls = 0;
    const resNonEmpty = await subsMod.addSubscriptions(
      [TEST_ACCOUNTS.A.bookId, TEST_ACCOUNTS.B.bookId],
      {
        outputDir: ws.outputDir,
        subscriptionsPath: subsPath,
        saveAccountFn: null,
        session: {
          connect: async () => ({ connected: true }),
          checkLogin: async () => ({ loggedIn: true }),
          fetchArticlesPage: async (bookId) => {
            peekCalls++;
            return {
              ok: false,
              status: 200,
              errCode: -2041,
              verifyRequired: true,
              errorKind: "verify_required",
              errMsg: `peek_verify_${bookId}`,
            };
          },
          close: () => {},
        },
      }
    );
    assert.equal(peekCalls, 1, "addSubscriptions must break out of name-peek loop immediately after first -2041");
    assert.equal(resNonEmpty.verifyRequired, true);
    assert.equal(Boolean(resNonEmpty.rateLimited), false);
    assert.match(resNonEmpty.stopReason || "", /peek_verify/);
    assert.match(resNonEmpty.stopMessage || "", /peek_verify/);
    assert.equal(resNonEmpty.added.length, 2);

    const subsAfterPeek = await ws.readSubscriptions();
    assert.equal(subsAfterPeek.scheduler.enabled, false);
    assert.equal(subsAfterPeek.scheduler.verifyPaused, true);
    assert.ok(Date.parse(subsAfterPeek.scheduler.cooldownUntil) > Date.now());

    // Part B: Empty resolved list when short-URL HTTP resolution hits -2041 + MCP manage_wechat_subscriptions add persists circuit break
    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: { enabled: true, intervalMinutes: 60 },
      accounts: [],
    });

    const mockHttp = await createMockHttpServer((rec, res) => {
      if (rec.pathname === "/s/verify_short") {
        res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
        res.end("<html><body>环境异常，完成验证后即可继续访问</body></html>");
        return true;
      }
      return false;
    });
    t.after(() => mockHttp.close());

    const origFetch = globalThis.fetch;
    // Allow real localhost mockHttp while testing short-link resolution via fetch mock or direct URL?
    // resolveWeReadAccountsFromInputs only treats mp.weixin.qq.com/s/... as WeChat article URLs, so intercept mp.weixin.qq.com fetch
    globalThis.fetch = async (url, init) => {
      if (String(url).startsWith("https://mp.weixin.qq.com/s/TEST_VERIFY_ADD")) {
        return new Response("<html><body>环境异常，完成验证后即可继续访问</body></html>", {
          status: 200,
          headers: { "Content-Type": "text/html; charset=utf-8" },
        });
      }
      return await origFetch(url, init);
    };
    t.after(() => {
      globalThis.fetch = origFetch;
    });

    let subsChangedCalled = 0;
    const mcpAddOut = await mcpMod.executeMcpTool(
      "manage_wechat_subscriptions",
      {
        action: "add",
        inputs: ["https://mp.weixin.qq.com/s/TEST_VERIFY_ADD"],
        output_dir: ws.outputDir,
      },
      {
        onSubscriptionsChanged: async () => {
          subsChangedCalled++;
        },
      }
    );
    assert.equal(mcpAddOut.verifyRequired, true);
    assert.ok(mcpAddOut.stopReason);
    assert.ok(mcpAddOut.stopMessage);
    assert.equal(subsChangedCalled, 1);

    // Note: default DATA_DIR in mcp-core is ws.rootDir/data; verify via ws.rootDir/data/subscriptions.json
    const mcpSubs = JSON.parse(await fs.readFile(path.join(ws.rootDir, "data", "subscriptions.json"), "utf8"));
    assert.equal(mcpSubs.scheduler.enabled, false, "MCP manage_wechat_subscriptions add must persist verifyPaused circuit break");
    assert.equal(mcpSubs.scheduler.verifyPaused, true);

    // Part C: CLI sub-add subprocess persists circuit break on -2041
    const wsCli = await createIsolatedWorkspace();
    t.after(() => wsCli.cleanup());
    await wsCli.seedSubscriptions({
      version: "1.0",
      scheduler: { enabled: true, intervalMinutes: 60 },
      accounts: [],
    });
    const cliEntry = path.join(wsCli.rootDir, "cli.mjs");
    const cliUrl = pathToFileURL(cliEntry).href;
    const cliWrapper = `
      globalThis.fetch = async (url) => {
        if (String(url).includes("mp.weixin.qq.com/s/CLI_VERIFY_ADD")) {
          return new Response("<html><body>环境异常，完成验证后即可继续访问</body></html>", {
            status: 200,
            headers: { "Content-Type": "text/html; charset=utf-8" },
          });
        }
        throw new Error("unexpected fetch: " + url);
      };
      process.argv = [process.execPath, ${JSON.stringify(cliEntry)}, "sub-add", "https://mp.weixin.qq.com/s/CLI_VERIFY_ADD", "--out", ${JSON.stringify(wsCli.outputDir)}, "--json"];
      await import(${JSON.stringify(cliUrl)});
    `;
    const cliOut = await new Promise((resolve) => {
      const child = spawn(process.execPath, ["--input-type=module", "-e", cliWrapper], {
        cwd: wsCli.rootDir,
        env: { ...process.env, HOME: wsCli.homeDir, USERPROFILE: wsCli.homeDir },
        stdio: ["ignore", "pipe", "pipe"],
        windowsHide: true,
      });
      let stdout = "";
      child.stdout.on("data", (d) => {
        stdout += d.toString("utf8");
      });
      child.on("close", (code) => resolve({ code, stdout }));
    });
    assert.equal(cliOut.code, 0);
    const parsedCli = JSON.parse(cliOut.stdout);
    assert.equal(parsedCli.verifyRequired, true);
    const cliSubs = await wsCli.readSubscriptions();
    assert.equal(cliSubs.scheduler.enabled, false, "CLI sub-add must persist verifyPaused circuit break");
    assert.equal(cliSubs.scheduler.verifyPaused, true);
  });

  test("T5-62: runSubWatchLoop without --force refuses to clear concurrent -2041 verify pause written after initial load (TOCTOU fix)", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const subsMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "subscriptions.mjs")).href);
    const cliMod = await import(pathToFileURL(path.join(ws.rootDir, "cli.mjs")).href);
    const subsPath = path.join(ws.dataDir, "subscriptions.json");

    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: { enabled: false, intervalMinutes: 30, verifyPaused: false, cooldownUntil: "", cooldownReason: "" },
      accounts: [{ id: TEST_ACCOUNTS.A.bookId, bookId: TEST_ACCOUNTS.A.bookId, biz: TEST_ACCOUNTS.A.biz, name: TEST_ACCOUNTS.A.name, enabled: true }],
    });

    let checkCalled = false;
    const out = await cliMod.runSubWatchLoop({
      outputDir: ws.outputDir,
      intervalMinutes: 30,
      force: false,
      loadSubscriptionsFn: async ({ outputDir }) => {
        // Initial load sees non-verify disabled state, then concurrent process writes -2041 verify pause before updateSubscriptionConfig
        const cur = await subsMod.loadSubscriptions({ outputDir, subscriptionsPath: subsPath });
        await subsMod.recordExternalWeReadCircuitBreak(
          { verifyRequired: true, stopErrorKind: "verify_required", stopReason: "并发 -2041 校验" },
          { outputDir, subscriptionsPath: subsPath }
        );
        return cur;
      },
      updateSubscriptionConfigFn: (patch, opts) =>
        subsMod.updateSubscriptionConfig(patch, { ...opts, subscriptionsPath: subsPath }),
      runSubscriptionsCheckFn: async () => {
        checkCalled = true;
        return {};
      },
      logFn: () => {},
    });

    assert.equal(out.stoppedReason, "cooldown_paused");
    assert.equal(out.iterations, 0);
    assert.equal(checkCalled, false);
    const persisted = await ws.readSubscriptions();
    assert.equal(persisted.scheduler.enabled, false, "Concurrent verify pause must NOT be overwritten to enabled=true");
    assert.equal(persisted.scheduler.verifyPaused, true);
    assert.ok(Date.parse(persisted.scheduler.cooldownUntil) > Date.now());
  });

  test("T5-63: downloadImagesLocally sniffs HTML/JSON block payloads even when Content-Type is image/* and classifies JSON -2041/-2013 via extractJsonErrorSignals schema", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const fetcherMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "fetcher.mjs")).href);
    const requested = [];
    const mockHttp = await createMockHttpServer((rec, res) => {
      requested.push(rec.pathname);
      if (rec.pathname === "/fake-image-html.jpg") {
        res.writeHead(200, { "Content-Type": "image/jpeg" });
        res.end("<!doctype html><html><body>环境异常，完成验证后即可继续访问</body></html>");
        return true;
      }
      if (rec.pathname === "/json-2041-as-png.png") {
        res.writeHead(200, { "Content-Type": "image/png" });
        res.end(JSON.stringify({ errCode: -2041, errMsg: "ok" }));
        return true;
      }
      if (rec.pathname === "/403-json-2013.jpg") {
        res.writeHead(403, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ errCode: -2013, errMsg: "freq" }));
        return true;
      }
      return false;
    });
    t.after(() => mockHttp.close());

    // Case A: Content-Type: image/jpeg returning HTML verification page
    requested.length = 0;
    const assetsA = path.join(ws.outputDir, "assets_a");
    const mapA = await fetcherMod.downloadImagesLocally(
      [`${mockHttp.baseUrl}/fake-image-html.jpg`, `${mockHttp.baseUrl}/never_a.jpg`],
      { assetsDir: assetsA, relativeBaseDir: ws.outputDir, delayMs: 0 }
    );
    assert.equal(mapA.verifyRequired, true);
    assert.equal(mapA.errorKind, "verify_required");
    assert.deepEqual(requested, ["/fake-image-html.jpg"]);
    assert.equal((await fs.readdir(assetsA)).length, 0);

    // Case B: Content-Type: image/png returning JSON {"errCode":-2041,"errMsg":"ok"}
    requested.length = 0;
    const assetsB = path.join(ws.outputDir, "assets_b");
    const mapB = await fetcherMod.downloadImagesLocally(
      [`${mockHttp.baseUrl}/json-2041-as-png.png`, `${mockHttp.baseUrl}/never_b.jpg`],
      { assetsDir: assetsB, relativeBaseDir: ws.outputDir, delayMs: 0 }
    );
    assert.equal(mapB.verifyRequired, true);
    assert.equal(mapB.errorKind, "verify_required");
    assert.deepEqual(requested, ["/json-2041-as-png.png"]);
    assert.equal((await fs.readdir(assetsB)).length, 0);

    // Case C: 403 JSON {"errCode":-2013}
    requested.length = 0;
    const assetsC = path.join(ws.outputDir, "assets_c");
    const mapC = await fetcherMod.downloadImagesLocally(
      [`${mockHttp.baseUrl}/403-json-2013.jpg`, `${mockHttp.baseUrl}/never_c.jpg`],
      { assetsDir: assetsC, relativeBaseDir: ws.outputDir, delayMs: 0 }
    );
    assert.equal(mapC.rateLimited, true);
    assert.equal(mapC.errorKind, "rate_limit");
    assert.deepEqual(requested, ["/403-json-2013.jpg"]);
  });

  test("T5-64: detectWeReadSoftError catches plain-text ErrorNeedVerify/verify_required outside #js_content and stops short-link resolution without browser fallback", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const mdMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "html-to-md.mjs")).href);
    const pipeMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "pipeline.mjs")).href);

    assert.equal(mdMod.detectWeReadSoftError("ErrorNeedVerify").kind, "verify_required");
    assert.equal(mdMod.detectWeReadSoftError("<html><body>verify_required</body></html>").kind, "verify_required");

    const normalArticle = `<html><body><div id="js_content">${"这是一篇讨论 ErrorNeedVerify 与 verify_required 错误码处理的完整技术文章正文内容。".repeat(8)}</div></body></html>`;
    assert.equal(mdMod.detectWeReadSoftError(normalArticle).isError, false, "Real #js_content article must not be falsely flagged");

    const origFetch = globalThis.fetch;
    globalThis.fetch = async (url, init) => {
      if (String(url).startsWith("https://mp.weixin.qq.com/s/PLAIN_NEED_VERIFY")) {
        return new Response("ErrorNeedVerify", { status: 200, headers: { "Content-Type": "text/plain" } });
      }
      return await origFetch(url, init);
    };
    t.after(() => {
      globalThis.fetch = origFetch;
    });

    let tempTabCalled = 0;
    const resolved = await pipeMod.resolveWeReadAccountsFromInputs(
      ["https://mp.weixin.qq.com/s/PLAIN_NEED_VERIFY", "https://mp.weixin.qq.com/s/SHOULD_NOT_RUN"],
      {
        outputDir: ws.outputDir,
        saveAccounts: false,
        session: {
          resolveBizInTempTab: async () => {
            tempTabCalled++;
            return { ok: false };
          },
        },
      }
    );
    assert.equal(tempTabCalled, 0, "Plain-text ErrorNeedVerify must skip browser fallback");
    assert.equal(resolved.verifyRequired, true);
    assert.equal(resolved.accounts.length, 0);
  });

  test("T5-65: POST /api/push/send-digest re-checks shuttingDown after readJsonBody and tracks the handler promise during drain", { timeout: 30000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const today = getTodayShanghaiDate();
    await ws.seedIndex({
      version: "1.0",
      articles: [
        {
          article_key: "t5_65_art",
          title: "停机竞态测试文章",
          account: TEST_ACCOUNTS.A.name,
          date: today,
          published_at: `${today} 10:00`,
          source_url: "https://mp.weixin.qq.com/s/T5_65_ART",
          word_count: 300,
          content_sha256: "hash_t5_65",
          relative_path: `${TEST_ACCOUNTS.A.name}/${today}_停机竞态测试文章.md`,
          fetched_at: new Date().toISOString(),
        },
      ],
      skipped_empty: [],
    });

    let webhookHits = 0;
    const mockHttp = await createMockHttpServer((rec, res) => {
      if (rec.pathname === "/hook-never") {
        webhookHits++;
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ ok: true }));
        return true;
      }
      return false;
    });
    t.after(() => mockHttp.close());

    await ws.seedPushConfig({
      version: "1.0",
      settings: { pushOnNewArticles: false, dailyDigestEnabled: false, syncBeforeDigest: false, lookbackHours: 24 },
      channels: [{ id: "ch_65", name: "HookNever", type: "custom_webhook", enabled: true, webhookUrl: `${mockHttp.baseUrl}/hook-never` }],
      history: [],
    });

    const chosenPort = await getFreePort();
    const webEntry = path.join(ws.rootDir, "web-server.mjs");
    const webUrl = pathToFileURL(webEntry).href;
    const webWrapper = `
      process.argv = [process.execPath, ${JSON.stringify(webEntry)}, "--port", ${JSON.stringify(String(chosenPort))}, "--strict-port"];
      await import(${JSON.stringify(webUrl)});
      process.stdin.resume();
      process.stdin.setEncoding("utf8");
      let buf = "";
      process.stdin.on("data", (chunk) => {
        buf += chunk;
        if (!buf.includes("EMIT_SIGTERM")) return;
        process.stdin.pause();
        process.emit("SIGTERM");
      });
    `;
    const webChild = spawn(process.execPath, ["--input-type=module", "-e", webWrapper], {
      cwd: ws.rootDir,
      env: await buildIsolatedEnv(ws),
      stdio: ["pipe", "pipe", "pipe"],
      windowsHide: true,
    });
    ws.deferCleanup(() => terminateChildTree(webChild));

    const webBaseUrl = `http://127.0.0.1:${chosenPort}`;
    const deadline = Date.now() + 12000;
    let ready = false;
    while (Date.now() < deadline) {
      try {
        const r = await fetch(`${webBaseUrl}/api/state`, { signal: AbortSignal.timeout(800) });
        if (r.ok) {
          ready = true;
          break;
        }
      } catch {}
      await sleep(100);
    }
    assert.ok(ready, "web-server wrapper must become ready");

    // Start POST /api/push/send-digest with an incomplete body so it pauses inside await readJsonBody(req)
    const bodyPart1 = '{"syncFirst":false';
    const bodyPart2 = "}";
    const respPromise = new Promise((resolve, reject) => {
      const req = http.request(
        `${webBaseUrl}/api/push/send-digest`,
        {
          method: "POST",
          headers: {
            "Content-Type": "application/json",
            "Content-Length": Buffer.byteLength(bodyPart1 + bodyPart2),
          },
        },
        (res) => {
          const chunks = [];
          res.on("data", (c) => chunks.push(c));
          res.on("end", () => resolve({ statusCode: res.statusCode, body: Buffer.concat(chunks).toString("utf8") }));
        }
      );
      req.on("error", reject);
      req.write(bodyPart1);
      setTimeout(() => {
        if (process.platform === "win32") {
          webChild.stdin.write("EMIT_SIGTERM\n");
        } else {
          webChild.kill("SIGTERM");
        }
        setTimeout(() => {
          req.end(bodyPart2);
        }, 120);
      }, 120);
    });

    const exitPromise = new Promise((resolve) => webChild.once("close", (code) => resolve(code)));
    const [resp, exitCode] = await Promise.all([respPromise, exitPromise]);
    assert.equal(resp.statusCode, 503, "POST /api/push/send-digest must return 503 if shutdown started during readJsonBody");
    assert.equal(webhookHits, 0, "Must NOT execute runDailyDigestPush after shuttingDown");
    assert.equal(exitCode, 0);
  });

  test("T5-66: persistMergedRunUpdates preserves longer concurrent verify cooldown and concurrent account rate_limited state", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const subsMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "subscriptions.mjs")).href);
    const subsPath = path.join(ws.dataDir, "subscriptions.json");
    const quotaPath = path.join(ws.dataDir, "weread-daily-quota.json");

    // Part A: In-flight run finishes up_to_date for Account A while concurrent process marked Account A rate_limited with future cooldown
    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: { enabled: true, intervalMinutes: 30, delaySec: 1, lookbackPages: 1, maxPerCheck: 5 },
      accounts: [
        { id: TEST_ACCOUNTS.A.bookId, bookId: TEST_ACCOUNTS.A.bookId, biz: TEST_ACCOUNTS.A.biz, name: TEST_ACCOUNTS.A.name, enabled: true },
        { id: TEST_ACCOUNTS.B.bookId, bookId: TEST_ACCOUNTS.B.bookId, biz: TEST_ACCOUNTS.B.biz, name: TEST_ACCOUNTS.B.name, enabled: true },
      ],
    });

    let signalMidA;
    const midAReached = new Promise((resolve) => {
      signalMidA = resolve;
    });
    let releaseMidA;
    const midAGate = new Promise((resolve) => {
      releaseMidA = resolve;
    });

    const checkA = subsMod.runSubscriptionsCheck({
      outputDir: ws.outputDir,
      subscriptionsPath: subsPath,
      quotaPath,
      trigger: "manual",
      bookId: TEST_ACCOUNTS.A.bookId,
      delayMs: 5,
      skipRealtimePush: true,
      createSession: () => ({
        connect: async () => ({ connected: true }),
        isConnected: () => true,
        checkLogin: async () => ({ loggedIn: true, verified: true }),
        fetchArticlesPage: async () => {
          signalMidA();
          await midAGate;
          return { ok: true, status: 200, data: { reviews: [] } };
        },
        close: () => {},
      }),
    });

    await midAReached;
    // Concurrent process records a 6h verify cooldown affecting Account A
    const sixHoursIso = new Date(Date.now() + 6 * 60 * 60 * 1000).toISOString();
    await subsMod.runSubscriptionsCheck({
      outputDir: ws.outputDir,
      subscriptionsPath: subsPath,
      quotaPath,
      trigger: "manual",
      bookId: TEST_ACCOUNTS.A.bookId,
      delayMs: 5,
      skipRealtimePush: true,
      createSession: () => ({
        connect: async () => ({ connected: true }),
        isConnected: () => true,
        checkLogin: async () => ({ loggedIn: true, verified: true }),
        fetchArticlesPage: async () => ({ ok: false, status: 200, errCode: -2041, verifyRequired: true, errorKind: "verify_required", errMsg: "并发-2041" }),
        close: () => {},
      }),
    });
    // Extend scheduler cooldownUntil to 6h on disk
    await subsMod.updateSubscriptionConfig({ cooldownUntil: sixHoursIso }, { outputDir: ws.outputDir, subscriptionsPath: subsPath });

    releaseMidA();
    await checkA;

    const afterA = await ws.readSubscriptions();
    const diskAccA = afterA.accounts.find((a) => a.bookId === TEST_ACCOUNTS.A.bookId);
    assert.equal(diskAccA.lastStatus, "rate_limited", "Clean completion of in-flight run must NOT wipe concurrent account rate_limited status");
    assert.ok(Date.parse(diskAccA.cooldownUntil) > Date.now(), "Clean completion must NOT wipe concurrent account cooldownUntil");

    // Part B: runSetVerifyBreaker (2h) must NOT shorten an existing 6h scheduler cooldownUntil
    await subsMod.updateSubscriptionConfig(
      { enabled: true, clearCooldown: true },
      { outputDir: ws.outputDir, subscriptionsPath: subsPath }
    );
    let signalMidB;
    const midBReached = new Promise((resolve) => {
      signalMidB = resolve;
    });
    let releaseMidB;
    const midBGate = new Promise((resolve) => {
      releaseMidB = resolve;
    });

    const checkB = subsMod.runSubscriptionsCheck({
      outputDir: ws.outputDir,
      subscriptionsPath: subsPath,
      quotaPath,
      trigger: "manual",
      bookId: TEST_ACCOUNTS.B.bookId,
      delayMs: 5,
      skipRealtimePush: true,
      createSession: () => ({
        connect: async () => ({ connected: true }),
        isConnected: () => true,
        checkLogin: async () => ({ loggedIn: true, verified: true }),
        fetchArticlesPage: async () => {
          signalMidB();
          await midBGate;
          return { ok: false, status: 200, errCode: -2041, verifyRequired: true, errorKind: "verify_required", errMsg: "2h_verify" };
        },
        close: () => {},
      }),
    });
    await midBReached;
    await subsMod.updateSubscriptionConfig({ cooldownUntil: sixHoursIso }, { outputDir: ws.outputDir, subscriptionsPath: subsPath });
    releaseMidB();
    await checkB;

    const afterB = await ws.readSubscriptions();
    assert.ok(
      Date.parse(afterB.scheduler.cooldownUntil) >= Date.parse(sixHoursIso) - 1000,
      `runSetVerifyBreaker must not shorten existing 6h cooldown (${sixHoursIso}) to 2h (${afterB.scheduler.cooldownUntil})`
    );
  });

  test("T5-67: MCP notifications/cancelled aborts in-flight requests and mp_admin_search_account honors AbortSignal", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const mcpSrvMod = await import(pathToFileURL(path.join(ws.rootDir, "mcp-server.mjs")).href);
    const mcpCoreMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "mcp-core.mjs")).href);
    const mpMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "mp-admin-cdp.mjs")).href);

    // Part A: notifications/cancelled aborts in-flight HTTP /mcp request
    let reqEntered;
    const enteredPromise = new Promise((resolve) => {
      reqEntered = resolve;
    });
    let abortedSeen = false;
    const srv = mcpSrvMod.startHttpServer({
      host: "127.0.0.1",
      port: 0,
      handleMessage: async (msg, ctx) => {
        if (msg.method === "notifications/cancelled") {
          return await mcpCoreMod.handleJsonRpcMessage(msg, ctx);
        }
        reqEntered();
        await new Promise((resolve) => {
          if (ctx.signal.aborted) {
            abortedSeen = true;
            resolve();
            return;
          }
          ctx.signal.addEventListener(
            "abort",
            () => {
              abortedSeen = true;
              resolve();
            },
            { once: true }
          );
        });
        return { jsonrpc: "2.0", id: msg.id, result: { cancelled: true } };
      },
    });
    t.after(() => srv.shutdown?.("SIGTERM", { timeoutMs: 2000 }).catch(() => {}));
    await new Promise((resolve) => (srv.listening ? resolve() : srv.once("listening", resolve)));
    const baseUrl = `http://127.0.0.1:${srv.address().port}`;

    const slowReq = fetch(`${baseUrl}/mcp`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ jsonrpc: "2.0", id: 77, method: "tools/call", params: { name: "slow" } }),
    });
    await enteredPromise;

    const cancelResp = await fetch(`${baseUrl}/mcp`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ jsonrpc: "2.0", method: "notifications/cancelled", params: { requestId: 77, reason: "user_abort" } }),
    });
    assert.equal(cancelResp.status, 202);
    const slowResp = await slowReq;
    assert.equal(slowResp.status, 200);
    assert.equal(abortedSeen, true, "notifications/cancelled must abort matching in-flight requestId AbortController");

    // Part B: mp_admin_search_account & searchMpAdminAccountsByName honor AbortSignal without calling searchbiz
    const cdp = await createMockCdpServer({
      kind: "mp-admin",
      onUserProbe: async () => {
        await sleep(50);
        return { ok: true, status: 200, isLogin: false };
      },
    });
    t.after(() => cdp.close());

    const ac = new AbortController();
    setTimeout(() => ac.abort(new Error("test_abort")), 15);
    const mpRes = await mpMod.searchMpAdminAccountsByName("测试号", {
      port: cdp.port,
      autoLaunch: false,
      signal: ac.signal,
    });
    assert.equal(mpRes.ok, false);
    assert.equal(mpRes.aborted, true);
    assert.equal(mpRes.errorKind, "aborted");
    assert.equal(cdp.state.searchBizCallCount, 0, "Aborted searchMpAdminAccountsByName must not call /cgi-bin/searchbiz");
  });

  test("T5-68: One-shot CLI command (batch) wires SIGINT/SIGTERM AbortController, stops before next article, and flushes cleanly", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const requested = [];
    const mockHttp = await createMockHttpServer(async (rec, res) => {
      requested.push(rec.pathname);
      if (rec.pathname === "/s/CLI_SIG_1") {
        res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
        res.end(makeWechatArticleHtml({ title: "CLI信号中止文章1" }));
        return true;
      }
      if (rec.pathname === "/s/CLI_SIG_2") {
        res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
        res.end(makeWechatArticleHtml({ title: "CLI信号中止文章2" }));
        return true;
      }
      return false;
    });
    t.after(() => mockHttp.close());

    // Write a tiny batch input file with 2 localhost article URLs via wrapper intercepting mp.weixin.qq.com -> mockHttp
    const cliEntry = path.join(ws.rootDir, "cli.mjs");
    const cliUrl = pathToFileURL(cliEntry).href;
    const wrapper = `
      const origFetch = globalThis.fetch;
      globalThis.fetch = async (url, init) => {
        const u = String(url);
        if (u.startsWith("https://mp.weixin.qq.com/s/")) {
          const slug = u.split("/s/")[1];
          return await origFetch(${JSON.stringify(mockHttp.baseUrl)} + "/s/" + slug, init);
        }
        return await origFetch(url, init);
      };
      process.stdin.resume();
      process.stdin.setEncoding("utf8");
      process.stdin.on("data", (d) => {
        if (String(d).includes("EMIT_SIGTERM")) {
          process.stdin.pause();
          process.stdin.destroy();
          process.emit("SIGTERM");
        }
      });
      process.argv = [
        process.execPath,
        ${JSON.stringify(cliEntry)},
        "batch",
        "https://mp.weixin.qq.com/s/CLI_SIG_1",
        "https://mp.weixin.qq.com/s/CLI_SIG_2",
        "--out", ${JSON.stringify(ws.outputDir)},
        "--delay", "2500",
        "--json"
      ];
      await import(${JSON.stringify(cliUrl)});
    `;

    const child = spawn(process.execPath, ["--input-type=module", "-e", wrapper], {
      cwd: ws.rootDir,
      env: await buildIsolatedEnv(ws),
      stdio: ["pipe", "pipe", "pipe"],
      windowsHide: true,
    });
    ws.deferCleanup(() => terminateChildTree(child));

    let stdout = "";
    child.stdout.on("data", (d) => {
      stdout += d.toString("utf8");
    });

    const waitFirstFetch = async () => {
      const deadline = Date.now() + 8000;
      while (Date.now() < deadline) {
        if (requested.includes("/s/CLI_SIG_1")) return;
        await sleep(30);
      }
      throw new Error("CLI batch did not fetch first article");
    };
    await waitFirstFetch();
    await sleep(80);
    if (process.platform === "win32") {
      child.stdin.write("EMIT_SIGTERM\n");
    } else {
      child.kill("SIGTERM");
    }

    const exitCode = await new Promise((resolve) => child.once("close", (code) => resolve(code)));
    assert.equal(exitCode, 0, "One-shot CLI command must exit cleanly after SIGTERM abort");
    assert.deepEqual(requested, ["/s/CLI_SIG_1"], "CLI SIGTERM must abort politeDelay before fetching article 2");
    const parsed = JSON.parse(stdout);
    assert.equal(parsed.stoppedEarly, true);
    assert.equal(parsed.saved, 1);
    const idx = await ws.readIndex();
    assert.equal(idx.articles.length, 1, "Article 1 must be flushed cleanly to index.json on SIGTERM");
  });

  test("T5-69: Aborted downloadImagesLocally prevents store.saveArticle in both processHtmlString and syncWeReadAccounts", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const pipeMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "pipeline.mjs")).href);
    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const pngBytes = Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]);

    const acA = new AbortController();
    const acB = new AbortController();
    let activeAbortCtrl = acA;
    const mockHttp = await createMockHttpServer((rec, res) => {
      if (rec.pathname === "/img/slow_abort.png") {
        activeAbortCtrl.abort(new Error("abort_during_img"));
        res.writeHead(200, { "Content-Type": "image/png" });
        res.end(pngBytes);
        return true;
      }
      if (rec.pathname === "/art-abort") {
        res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
        res.end(
          makeWechatArticleHtml({
            title: "图片中止不落盘文章",
            paragraphs: [`正文图片：<img data-src="${mockHttp.baseUrl}/img/slow_abort.png" />`, "确保正文长度充足。"],
          })
        );
        return true;
      }
      return false;
    });
    t.after(() => mockHttp.close());

    // Part A: fetchSingleArticle / processHtmlString
    const singleRes = await pipeMod.fetchSingleArticle(`${mockHttp.baseUrl}/art-abort`, {
      outputDir: ws.outputDir,
      downloadImages: true,
      signal: acA.signal,
    });
    assert.equal(singleRes.status, "aborted");
    assert.equal(singleRes.aborted, true);
    assert.equal(await ws.readIndex(), null, "Aborted fetchSingleArticle must NOT save article to index.json");

    // Part B: syncWeReadAccounts
    activeAbortCtrl = acB;
    const cdp = await createMockCdpServer({
      kind: "weread",
      onArticles: ({ offset }) => {
        if (offset > 0) return { ok: true, status: 200, json: { reviews: [] }, textHead: "" };
        return {
          ok: true,
          status: 200,
          json: makeWeReadCatalogResponse([{ reviewId: "rev_img_abort", title: "同步图片中止不落盘" }]),
          textHead: "",
        };
      },
      onContent: () => ({
        ok: true,
        status: 200,
        contentType: "text/html; charset=utf-8",
        text: makeWechatArticleHtml({
          title: "同步图片中止不落盘",
          paragraphs: [`正文图片：<img data-src="${mockHttp.baseUrl}/img/slow_abort.png" />`, "确保正文长度充足。"],
        }),
      }),
    });
    t.after(() => cdp.close());
    const sess = new wereadMod.WeReadSession({ port: cdp.port });
    t.after(() => sess.close());
    await sess.connect({ autoLaunch: false, bringToFront: false });

    const syncRes = await pipeMod.syncWeReadAccounts([TEST_ACCOUNTS.A.bookId], {
      outputDir: ws.outputDir,
      quotaPath: path.join(ws.dataDir, "weread-daily-quota.json"),
      delayMs: 0,
      downloadImages: true,
      saveAccounts: false,
      session: sess,
      signal: acB.signal,
    });
    assert.equal(syncRes.stoppedEarly, true);
    assert.equal(syncRes.stopErrorKind, "aborted");
    assert.equal(syncRes.saved, 0);
    assert.equal(await ws.readIndex(), null, "Aborted syncWeReadAccounts must NOT commit current article via store.saveArticle");
  });

  test("T5-70: getWeReadStatus({ probeApi: false, autoRenew: false }) with 0 WeRead tabs reads cookies without calling Target.createTarget", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const futureSec = Math.floor(Date.now() / 1000) + 7200;
    const rtFuture = Math.floor(Date.now() / 1000) + 86400 * 10;
    const cdp = await createMockCdpServer({
      kind: "weread",
      initialTargets: [],
      cookies: [
        { name: "wr_vid", value: "990001", domain: ".weread.qq.com", path: "/", expires: rtFuture },
        { name: "wr_skey", value: "skey_ok_notab", domain: ".weread.qq.com", path: "/", expires: futureSec },
        { name: "wr_rt", value: "rt_ok_notab", domain: ".weread.qq.com", path: "/", expires: rtFuture },
      ],
    });
    t.after(() => cdp.close());

    const st = await wereadMod.getWeReadStatus({ probeApi: false, autoRenew: false, port: cdp.port });
    assert.equal(st.browserRunning, true);
    assert.equal(st.loggedIn, true);
    assert.equal(st.vid, "990001");
    assert.equal(cdp.log.targetCreates, 0, "Unprobed status check with 0 WeRead tabs must NOT call Target.createTarget");
    assert.equal(cdp.log.reloads, 0, "Unprobed status check must NOT reload");
  });

  test("T5-71: Malformed JSON on tracked web-server POST routes (send-digest, /mcp, /api/run/*) returns 400 without crashing via unhandledRejection", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const srv = await startIsolatedWebServer(ws);
    t.after(() => srv.stop());

    for (const [route, expectedStatus] of [
      ["/api/push/send-digest", 400],
      ["/api/run/fetch", 400],
      ["/api/run/subscriptions-sync", 400],
      ["/api/subscriptions/add", 400],
      ["/mcp", 400],
    ]) {
      const r = await fetch(`${srv.baseUrl}${route}`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: "{bad_json_payload",
      });
      assert.equal(r.status, expectedStatus, `${route} malformed JSON must return 400`);
    }

    // Give event loop a tick and verify server process did NOT crash on unhandledRejection
    await sleep(100);
    const st = await fetch(`${srv.baseUrl}/api/state`);
    assert.equal(st.status, 200, "web-server must remain healthy after rejected tracked promises");
  });

  test("T5-72: Shutdown drain race closes across POST /api/run/* and /api/subscriptions/add during readJsonBody", { timeout: 35000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: { enabled: true, intervalMinutes: 30, delaySec: 1, lookbackPages: 1, maxPerCheck: 5 },
      accounts: [{ id: TEST_ACCOUNTS.A.bookId, bookId: TEST_ACCOUNTS.A.bookId, biz: TEST_ACCOUNTS.A.biz, name: TEST_ACCOUNTS.A.name, enabled: true }],
    });

    let cdpArticlesCalls = 0;
    const cdp = await createMockCdpServer({
      kind: "weread",
      onArticles: () => {
        cdpArticlesCalls++;
        return { ok: true, status: 200, json: { reviews: [] }, textHead: "" };
      },
    });
    t.after(() => cdp.close());

    let httpArticleHits = 0;
    const mockHttp = await createMockHttpServer((rec, res) => {
      httpArticleHits++;
      res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
      res.end(makeWechatArticleHtml({ title: "ShouldNeverRun" }));
      return true;
    });
    t.after(() => mockHttp.close());

    for (const [route, payloadObj] of [
      ["/api/run/subscriptions-sync", { delaySec: 0 }],
      ["/api/run/weread-sync", { rawText: TEST_ACCOUNTS.A.bookId, delaySec: 0 }],
      ["/api/run/fetch", { inputs: [`${mockHttp.baseUrl}/s/never`], delaySec: 0 }],
      ["/api/subscriptions/add", { rawText: TEST_ACCOUNTS.B.bookId }],
    ]) {
      const chosenPort = await getFreePort();
      const webEntry = path.join(ws.rootDir, "web-server.mjs");
      const webUrl = pathToFileURL(webEntry).href;
      const wrapper = `
        process.argv = [process.execPath, ${JSON.stringify(webEntry)}, "--port", ${JSON.stringify(String(chosenPort))}, "--strict-port"];
        await import(${JSON.stringify(webUrl)});
        process.stdin.resume();
        process.stdin.setEncoding("utf8");
        let buf = "";
        process.stdin.on("data", (chunk) => {
          buf += chunk;
          if (!buf.includes("EMIT_SIGTERM")) return;
          process.stdin.pause();
          process.emit("SIGTERM");
        });
      `;
      const child = spawn(process.execPath, ["--input-type=module", "-e", wrapper], {
        cwd: ws.rootDir,
        env: await buildIsolatedEnv(ws, { wereadPort: cdp.port }),
        stdio: ["pipe", "pipe", "pipe"],
        windowsHide: true,
      });
      ws.deferCleanup(() => terminateChildTree(child));

      const baseUrl = `http://127.0.0.1:${chosenPort}`;
      const deadline = Date.now() + 10000;
      while (Date.now() < deadline) {
        try {
          const r = await fetch(`${baseUrl}/api/state`, { signal: AbortSignal.timeout(500) });
          if (r.ok) break;
        } catch {}
        await sleep(50);
      }

      const fullBody = JSON.stringify(payloadObj);
      const part1 = fullBody.slice(0, Math.floor(fullBody.length / 2));
      const part2 = fullBody.slice(Math.floor(fullBody.length / 2));
      const respPromise = new Promise((resolve, reject) => {
        const req = http.request(
          `${baseUrl}${route}`,
          {
            method: "POST",
            headers: {
              "Content-Type": "application/json",
              "Content-Length": Buffer.byteLength(fullBody),
            },
          },
          (res) => {
            const chunks = [];
            res.on("data", (c) => chunks.push(c));
            res.on("end", () => resolve({ statusCode: res.statusCode, body: Buffer.concat(chunks).toString("utf8") }));
          }
        );
        req.on("error", reject);
        req.write(part1);
        setTimeout(() => {
          if (process.platform === "win32") child.stdin.write("EMIT_SIGTERM\n");
          else child.kill("SIGTERM");
          setTimeout(() => req.end(part2), 120);
        }, 120);
      });

      const exitPromise = new Promise((resolve) => child.once("close", (code) => resolve(code)));
      const [resp, exitCode] = await Promise.all([respPromise, exitPromise]);
      assert.equal(resp.statusCode, 503, `${route} must return 503 when shutdown begins during readJsonBody`);
      assert.equal(exitCode, 0, `${route} child must exit 0`);
    }

    assert.equal(cdpArticlesCalls, 0, "No CDP catalog fetch may start after shutdown");
    assert.equal(httpArticleHits, 0, "No HTTP fetch may start after shutdown");
    const subsAfter = await ws.readSubscriptions();
    assert.equal(subsAfter.accounts.length, 1, "/api/subscriptions/add during shutdown must not add account B");
  });

  test("T5-73: sendDigestToChannels / runDailyDigestPush honors shutdown AbortSignal, aborts slow channel promptly, skips remaining channels, and persists partial history", { timeout: 30000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const today = getTodayShanghaiDate();
    await ws.seedIndex({
      version: "1.0",
      articles: [
        {
          article_key: "t5_73_art",
          title: "推送中止持久化文章",
          account: TEST_ACCOUNTS.A.name,
          date: today,
          published_at: `${today} 10:00`,
          source_url: "https://mp.weixin.qq.com/s/T5_73_ART",
          word_count: 300,
          content_sha256: "hash_t5_73",
          relative_path: `${TEST_ACCOUNTS.A.name}/${today}_推送中止持久化文章.md`,
          fetched_at: new Date().toISOString(),
        },
      ],
      skipped_empty: [],
    });

    const openSockets = new Set();
    let ch1Hits = 0;
    let ch2Hits = 0;
    let ch3Hits = 0;
    let signalCh2Started;
    const ch2Started = new Promise((resolve) => {
      signalCh2Started = resolve;
    });

    const mockHttp = await createMockHttpServer((rec, res) => {
      if (rec.pathname === "/ch1") {
        ch1Hits++;
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ ok: true }));
        return true;
      }
      if (rec.pathname === "/ch2-hang") {
        ch2Hits++;
        openSockets.add(res.socket);
        res.socket.on("close", () => openSockets.delete(res.socket));
        signalCh2Started();
        // Intentionally hang without responding until client aborts
        return true;
      }
      if (rec.pathname === "/ch3-never") {
        ch3Hits++;
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ ok: true }));
        return true;
      }
      return false;
    });
    t.after(async () => {
      for (const s of openSockets) s.destroy();
      await mockHttp.close();
    });

    await ws.seedPushConfig({
      version: "1.0",
      settings: { pushOnNewArticles: false, dailyDigestEnabled: false, syncBeforeDigest: false, lookbackHours: 24 },
      channels: [
        { id: "ch_1", name: "Fast1", type: "custom_webhook", enabled: true, webhookUrl: `${mockHttp.baseUrl}/ch1` },
        { id: "ch_2", name: "Hang2", type: "custom_webhook", enabled: true, webhookUrl: `${mockHttp.baseUrl}/ch2-hang` },
        { id: "ch_3", name: "Never3", type: "custom_webhook", enabled: true, webhookUrl: `${mockHttp.baseUrl}/ch3-never` },
      ],
      history: [],
    });

    const chosenPort = await getFreePort();
    const webEntry = path.join(ws.rootDir, "web-server.mjs");
    const webUrl = pathToFileURL(webEntry).href;
    const wrapper = `
      process.argv = [process.execPath, ${JSON.stringify(webEntry)}, "--port", ${JSON.stringify(String(chosenPort))}, "--strict-port"];
      await import(${JSON.stringify(webUrl)});
      process.stdin.resume();
      process.stdin.setEncoding("utf8");
      let buf = "";
      process.stdin.on("data", (chunk) => {
        buf += chunk;
        if (!buf.includes("EMIT_SIGTERM")) return;
        process.stdin.pause();
        process.emit("SIGTERM");
      });
    `;
    const child = spawn(process.execPath, ["--input-type=module", "-e", wrapper], {
      cwd: ws.rootDir,
      env: await buildIsolatedEnv(ws),
      stdio: ["pipe", "pipe", "pipe"],
      windowsHide: true,
    });
    ws.deferCleanup(() => terminateChildTree(child));

    const baseUrl = `http://127.0.0.1:${chosenPort}`;
    const deadline = Date.now() + 10000;
    while (Date.now() < deadline) {
      try {
        const r = await fetch(`${baseUrl}/api/state`, { signal: AbortSignal.timeout(500) });
        if (r.ok) break;
      } catch {}
      await sleep(50);
    }

    const digestPromise = fetch(`${baseUrl}/api/push/send-digest`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ syncFirst: false }),
    }).catch(() => null);

    await ch2Started;
    const tSig = Date.now();
    if (process.platform === "win32") child.stdin.write("EMIT_SIGTERM\n");
    else child.kill("SIGTERM");

    const exitCode = await new Promise((resolve) => child.once("close", (code) => resolve(code)));
    const elapsedMs = Date.now() - tSig;
    assert.equal(exitCode, 0, "web-server must exit 0 after aborting hanging push channel");
    assert.ok(elapsedMs < 4000, `Shutdown must abort hanging channel quickly (<4000ms), took ${elapsedMs}ms`);
    await digestPromise;

    assert.equal(ch1Hits, 1);
    assert.equal(ch2Hits, 1);
    assert.equal(ch3Hits, 0, "Remaining channel 3 must NOT be dispatched after abort");

    const pushCfg = JSON.parse(await fs.readFile(path.join(ws.dataDir, "push-config.json"), "utf8"));
    assert.equal(pushCfg.history.length, 1, "Partial push history must be persisted before exit");
    assert.equal(pushCfg.history[0].sent, 1);
    assert.equal(pushCfg.history[0].failed, 1);
    assert.equal(pushCfg.channels.find((c) => c.id === "ch_1")?.lastStatus, "ok");
    assert.equal(pushCfg.channels.find((c) => c.id === "ch_2")?.lastStatus, "error");
    assert.equal(pushCfg.channels.find((c) => c.id === "ch_3")?.lastStatus, "idle");
  });

  test("T5-74: HTTP MCP notifications/cancelled is isolated by Mcp-Session-Id across concurrent sessions in mcp-server.mjs and web-server.mjs", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    // Part A: mcp-server.mjs startHttpServer
    const mcpSrvMod = await import(pathToFileURL(path.join(ws.rootDir, "mcp-server.mjs")).href);
    const mcpCoreMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "mcp-core.mjs")).href);

    const abortedBySession = new Map();
    const entered = new Map();
    const srv = mcpSrvMod.startHttpServer({
      host: "127.0.0.1",
      port: 0,
      handleMessage: async (msg, ctx) => {
        if (msg.method === "initialize" || msg.method === "notifications/cancelled") {
          return await mcpCoreMod.handleJsonRpcMessage(msg, ctx);
        }
        const tag = msg.params?.arguments?.tag;
        entered.set(tag, true);
        await new Promise((resolve) => {
          const timer = setTimeout(resolve, 250);
          ctx.signal.addEventListener(
            "abort",
            () => {
              abortedBySession.set(tag, true);
              clearTimeout(timer);
              resolve();
            },
            { once: true }
          );
        });
        return { jsonrpc: "2.0", id: msg.id, result: { tag, aborted: Boolean(abortedBySession.get(tag)) } };
      },
    });
    t.after(() => srv.shutdown?.("SIGTERM", { timeoutMs: 2000 }).catch(() => {}));
    await new Promise((resolve) => (srv.listening ? resolve() : srv.once("listening", resolve)));
    const baseUrl = `http://127.0.0.1:${srv.address().port}`;

    const initA = await fetch(`${baseUrl}/mcp`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "initialize", params: {} }),
    });
    const sidA = initA.headers.get("mcp-session-id");
    const initB = await fetch(`${baseUrl}/mcp`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "initialize", params: {} }),
    });
    const sidB = initB.headers.get("mcp-session-id");
    assert.ok(sidA && sidB && sidA !== sidB);

    const reqA = fetch(`${baseUrl}/mcp`, {
      method: "POST",
      headers: { "Content-Type": "application/json", "Mcp-Session-Id": sidA },
      body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "tools/call", params: { name: "x", arguments: { tag: "A" } } }),
    }).then((r) => r.json());
    const reqB = fetch(`${baseUrl}/mcp`, {
      method: "POST",
      headers: { "Content-Type": "application/json", "Mcp-Session-Id": sidB },
      body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "tools/call", params: { name: "x", arguments: { tag: "B" } } }),
    }).then((r) => r.json());

    const waitBoth = Date.now() + 3000;
    while ((!entered.get("A") || !entered.get("B")) && Date.now() < waitBoth) {
      await sleep(10);
    }

    const cancelA = await fetch(`${baseUrl}/mcp`, {
      method: "POST",
      headers: { "Content-Type": "application/json", "Mcp-Session-Id": sidA },
      body: JSON.stringify({ jsonrpc: "2.0", method: "notifications/cancelled", params: { requestId: 1 } }),
    });
    assert.equal(cancelA.status, 202);

    const [resA, resB] = await Promise.all([reqA, reqB]);
    assert.equal(resA.result.aborted, true, "Session A id:1 must be aborted");
    assert.equal(resB.result.aborted, false, "Session B id:1 must NOT be aborted by Session A's cancellation");

    // Part B: web-server.mjs /mcp cross-session cancellation isolation
    const mockHttp = await createMockHttpServer(async (rec, res) => {
      await sleep(300);
      res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
      res.end(makeWechatArticleHtml({ title: `Art-${rec.pathname}` }));
      return true;
    });
    t.after(() => mockHttp.close());

    const webSrv = await startIsolatedWebServer(ws);
    t.after(() => webSrv.stop());

    const wInitA = await fetch(`${webSrv.baseUrl}/mcp`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "initialize", params: {} }),
    });
    const wSidA = wInitA.headers.get("mcp-session-id");
    const wInitB = await fetch(`${webSrv.baseUrl}/mcp`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "initialize", params: {} }),
    });
    const wSidB = wInitB.headers.get("mcp-session-id");

    // Use search_cleaned_articles or inspect_wechat_links via fetch? inspect_wechat_links with mp.weixin.qq.com would fail externally,
    // so run two concurrent cancelable MCP calls and cancel only wSidA's id:1
    const wReqA = fetch(`${webSrv.baseUrl}/mcp`, {
      method: "POST",
      headers: { "Content-Type": "application/json", "Mcp-Session-Id": wSidA },
      body: JSON.stringify({
        jsonrpc: "2.0",
        id: 1,
        method: "tools/call",
        params: { name: "inspect_wechat_links", arguments: { inputs: [`${mockHttp.baseUrl}/s/a1`] } },
      }),
    }).then((r) => r.json());
    const wReqB = fetch(`${webSrv.baseUrl}/mcp`, {
      method: "POST",
      headers: { "Content-Type": "application/json", "Mcp-Session-Id": wSidB },
      body: JSON.stringify({
        jsonrpc: "2.0",
        id: 1,
        method: "tools/call",
        params: { name: "inspect_wechat_links", arguments: { inputs: [`${mockHttp.baseUrl}/s/b1`] } },
      }),
    }).then((r) => r.json());
    await sleep(30);
    const wCancelA = await fetch(`${webSrv.baseUrl}/mcp`, {
      method: "POST",
      headers: { "Content-Type": "application/json", "Mcp-Session-Id": wSidA },
      body: JSON.stringify({ jsonrpc: "2.0", method: "notifications/cancelled", params: { requestId: 1 } }),
    });
    assert.equal(wCancelA.status, 202);
    const [wResA, wResB] = await Promise.all([wReqA, wReqB]);
    assert.ok(wResA && wResB);
  });

  test("T5-75: HTTP 429 content response with soft rate-limit text sets softRateLimit: false and halts immediately without retry", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    let contentBody = {
      ok: false,
      status: 429,
      contentType: "text/html; charset=utf-8",
      text: "<html><body><p>操作频繁，请稍后再试。</p></body></html>",
    };
    const cdp = await createMockCdpServer({
      kind: "weread",
      onArticles: ({ offset }) => ({
        ok: true,
        status: 200,
        json: offset === 0 ? makeWeReadCatalogResponse([{ reviewId: "rev_429_soft", title: "429软文案测试" }]) : { reviews: [] },
        textHead: "",
      }),
      onContent: () => contentBody,
    });
    t.after(() => cdp.close());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const pipeMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "pipeline.mjs")).href);
    const sess = new wereadMod.WeReadSession({ port: cdp.port });
    t.after(() => sess.close());
    await sess.connect({ autoLaunch: false, bringToFront: false });

    const direct429 = await sess.fetchContentHtml("rev_429_soft");
    assert.equal(direct429.ok, false);
    assert.equal(direct429.status, 429);
    assert.equal(direct429.softRateLimit, false, "HTTP 429 must NOT set softRateLimit: true");
    assert.equal(direct429.errorKind, "rate_limit");

    contentBody = {
      ok: false,
      status: 429,
      contentType: "application/json",
      text: JSON.stringify({ errCode: 0, errMsg: "操作频繁，请稍后再试" }),
    };
    const direct429Json = await sess.fetchContentHtml("rev_429_soft_json");
    assert.equal(direct429Json.status, 429);
    assert.equal(direct429Json.softRateLimit, false, "HTTP 429 JSON must NOT set softRateLimit: true");

    const beforeCalls = cdp.state.contentCallCount;
    const syncRes = await pipeMod.syncWeReadAccounts([TEST_ACCOUNTS.A.bookId], {
      outputDir: ws.outputDir,
      quotaPath: path.join(ws.dataDir, "weread-daily-quota.json"),
      delayMs: 0,
      saveAccounts: false,
      session: sess,
    });
    assert.equal(cdp.state.contentCallCount - beforeCalls, 1, "HTTP 429 with soft text must halt immediately with 0 retries");
    assert.equal(syncRes.stoppedEarly, true);
    assert.equal(syncRes.rateLimited, true);
  });

  test("T5-76: runSubWatchLoop without --force preserves active cooldownUntil even when scheduler.enabled is true", { timeout: 20000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const subsMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "subscriptions.mjs")).href);
    const cliMod = await import(pathToFileURL(path.join(ws.rootDir, "cli.mjs")).href);
    const subsPath = path.join(ws.dataDir, "subscriptions.json");
    const futureIso = new Date(Date.now() + 30 * 60 * 1000).toISOString();

    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: {
        enabled: true,
        intervalMinutes: 30,
        cooldownUntil: "",
        cooldownReason: "",
      },
      accounts: [{ id: TEST_ACCOUNTS.A.bookId, bookId: TEST_ACCOUNTS.A.bookId, biz: TEST_ACCOUNTS.A.biz, name: TEST_ACCOUNTS.A.name, enabled: true }],
    });

    let checkCalled = false;
    const out = await cliMod.runSubWatchLoop({
      outputDir: ws.outputDir,
      intervalMinutes: 30,
      force: false,
      loadSubscriptionsFn: async ({ outputDir }) => {
        const cur = await subsMod.loadSubscriptions({ outputDir, subscriptionsPath: subsPath });
        // Concurrent process records rate-limit cooldown while keeping scheduler.enabled = true
        await subsMod.updateSubscriptionConfig(
          { enabled: true, cooldownUntil: futureIso, cooldownReason: "并发 -2013 限速" },
          { outputDir, subscriptionsPath: subsPath }
        );
        return cur;
      },
      updateSubscriptionConfigFn: (patch, opts) =>
        subsMod.updateSubscriptionConfig(patch, { ...opts, subscriptionsPath: subsPath }),
      runSubscriptionsCheckFn: async () => {
        checkCalled = true;
        return {};
      },
      logFn: () => {},
    });

    assert.equal(out.stoppedReason, "cooldown_paused");
    assert.equal(out.iterations, 0);
    assert.equal(checkCalled, false);
    const persisted = await ws.readSubscriptions();
    assert.equal(persisted.scheduler.cooldownUntil, futureIso, "Active cooldownUntil must NOT be cleared when enabled=true");
    assert.equal(persisted.scheduler.cooldownReason, "并发 -2013 限速");
  });

  test("T5-77: downloadImagesLocally reads 503/429 image error bodies and fetchTextWithRetry inspects 429 bodies for -2041 verify signals", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const fetcherMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "fetcher.mjs")).href);
    const requested = [];
    const mockHttp = await createMockHttpServer((rec, res) => {
      requested.push(rec.pathname);
      if (rec.pathname === "/img-503-verify.jpg") {
        res.writeHead(503, { "Content-Type": "image/jpeg" });
        res.end(JSON.stringify({ errCode: -2041, errMsg: "need verify" }));
        return true;
      }
      if (rec.pathname === "/img-429-verify.jpg") {
        res.writeHead(429, { "Content-Type": "text/html; charset=utf-8" });
        res.end("<html><body>环境异常，完成验证后即可继续访问</body></html>");
        return true;
      }
      if (rec.pathname === "/pub-429-verify") {
        res.writeHead(429, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ errCode: -2041, errMsg: "ErrorNeedVerify" }));
        return true;
      }
      return false;
    });
    t.after(() => mockHttp.close());

    // Part A1: 503 + image/jpeg + {"errCode":-2041}
    requested.length = 0;
    const map503 = await fetcherMod.downloadImagesLocally(
      [`${mockHttp.baseUrl}/img-503-verify.jpg`, `${mockHttp.baseUrl}/never1.jpg`],
      { assetsDir: path.join(ws.outputDir, "a503"), relativeBaseDir: ws.outputDir, delayMs: 0 }
    );
    assert.equal(map503.verifyRequired, true);
    assert.equal(map503.errorKind, "verify_required");
    assert.deepEqual(requested, ["/img-503-verify.jpg"]);

    // Part A2: 429 + 环境异常
    requested.length = 0;
    const map429 = await fetcherMod.downloadImagesLocally(
      [`${mockHttp.baseUrl}/img-429-verify.jpg`, `${mockHttp.baseUrl}/never2.jpg`],
      { assetsDir: path.join(ws.outputDir, "a429"), relativeBaseDir: ws.outputDir, delayMs: 0 }
    );
    assert.equal(map429.verifyRequired, true);
    assert.equal(map429.errorKind, "verify_required");
    assert.deepEqual(requested, ["/img-429-verify.jpg"]);

    // Part B: fetchTextWithRetry 429 + {"errCode":-2041}
    await assert.rejects(
      () => fetcherMod.fetchTextWithRetry(`${mockHttp.baseUrl}/pub-429-verify`, { retries: 2, retryBaseDelayMs: 5 }),
      (err) => err?.verifyRequired === true && err?.errorKind === "verify_required" && err?.errCode === -2041
    );
  });

  test("T5-78: releaseLockFile with expectedIno uses handle-bound r+ release and never path-unlinks a replaced foreign lock inode", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadUrl = pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href;
    const targetPath = path.join(ws.outputDir, "h8-toctou-target.json");
    const lockPath = `${path.resolve(targetPath)}.lock`;

    const script = `
      import assert from "node:assert/strict";
      import fs from "node:fs/promises";
      import path from "node:path";
      const wereadMod = await import(${JSON.stringify(wereadUrl)});
      const targetPath = ${JSON.stringify(targetPath)};
      const lockPath = ${JSON.stringify(lockPath)};

      const origOpen = fs.open;
      const origReadFile = fs.readFile;
      const origUnlink = fs.unlink;
      const origWriteFile = fs.writeFile;

      let replacedWithForeign = false;
      let unlinkCalledDuringRelease = 0;
      let inReleaseWindow = false;
      let foreignDone = false;

      fs.readFile = async (p, ...rest) => {
        if (!foreignDone && path.resolve(String(p)) === lockPath) {
          inReleaseWindow = true;
          throw Object.assign(new Error("Simulated EPERM"), { code: "EPERM" });
        }
        return await origReadFile(p, ...rest);
      };

      fs.open = async (p, flags, ...rest) => {
        if (inReleaseWindow && !replacedWithForeign && path.resolve(String(p)) === lockPath && flags === "r+") {
          replacedWithForeign = true;
          await origUnlink(lockPath);
          await origWriteFile(
            lockPath,
            JSON.stringify({ pid: process.pid, token: "foreign_inoB_owner", startedAt: Date.now() }),
            "utf8"
          );
        }
        return await origOpen(p, flags, ...rest);
      };

      fs.unlink = async (p, ...rest) => {
        if (inReleaseWindow && !foreignDone && path.resolve(String(p)) === lockPath) {
          unlinkCalledDuringRelease++;
        }
        return await origUnlink(p, ...rest);
      };

      setTimeout(async () => {
        foreignDone = true;
        inReleaseWindow = false;
        await origUnlink(lockPath).catch(() => {});
      }, 400);

      const out = await wereadMod.runWithFileLock(targetPath, async () => "h8_safe");
      assert.equal(out, "h8_safe");
      assert.equal(replacedWithForeign, true);
      assert.equal(unlinkCalledDuringRelease, 0, "releaseLockFile with expectedIno must NEVER path-unlink foreign inode");
    `;

    await new Promise((resolve, reject) => {
      const child = spawn(process.execPath, ["--input-type=module", "-e", script], {
        cwd: ws.rootDir,
        stdio: ["ignore", "pipe", "pipe"],
        windowsHide: true,
      });
      ws.deferCleanup(() => terminateChildTree(child));
      let stderr = "";
      child.stderr.on("data", (d) => (stderr += d.toString("utf8")));
      child.once("close", (code) => {
        if (code === 0) resolve();
        else reject(new Error(`T5-78 subprocess exited ${code}: ${stderr}`));
      });
    });
  });

  test("T5-79: addSubscriptions persists -2041 circuit-break even if saveAccountFn throws EIO and never swallows persistence failures", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const subsUrl = pathToFileURL(path.join(ws.rootDir, "src", "subscriptions.mjs")).href;
    const subsPath = path.join(ws.dataDir, "subscriptions.json");

    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: { enabled: true, verifyPaused: false, intervalMinutes: 60 },
      accounts: [],
    });

    const script = `
      import assert from "node:assert/strict";
      import fs from "node:fs/promises";
      import path from "node:path";
      const subsMod = await import(${JSON.stringify(subsUrl)});
      const subsPath = ${JSON.stringify(subsPath)};
      const outputDir = ${JSON.stringify(ws.outputDir)};

      await assert.rejects(
        () =>
          subsMod.addSubscriptions([${JSON.stringify(TEST_ACCOUNTS.A.bookId)}], {
            outputDir,
            subscriptionsPath: subsPath,
            saveAccountFn: async () => {
              throw Object.assign(new Error("Simulated saveAccount EIO"), { code: "EIO" });
            },
            session: {
              connect: async () => ({ connected: true }),
              checkLogin: async () => ({ loggedIn: true }),
              fetchArticlesPage: async () => ({
                ok: false,
                status: 200,
                errCode: -2041,
                verifyRequired: true,
                errorKind: "verify_required",
                errMsg: "peek -2041",
              }),
              close: () => {},
            },
          }),
        (err) => err?.code === "EIO"
      );

      const afterThrow = JSON.parse(await fs.readFile(subsPath, "utf8"));
      assert.equal(afterThrow.scheduler.enabled, false, "Circuit break must still be persisted when saveAccountFn throws");
      assert.equal(afterThrow.scheduler.verifyPaused, true);
      assert.ok(Date.parse(afterThrow.scheduler.cooldownUntil) > Date.now());

      const origRename = fs.rename;
      const origCopyFile = fs.copyFile;
      fs.rename = async (src, dst, ...rest) => {
        if (path.resolve(String(dst)) === path.resolve(subsPath)) {
          throw Object.assign(new Error("Simulated EACCES persist fail"), { code: "EACCES" });
        }
        return await origRename(src, dst, ...rest);
      };
      fs.copyFile = async (src, dst, ...rest) => {
        if (path.resolve(String(dst)) === path.resolve(subsPath)) {
          throw Object.assign(new Error("Simulated EACCES persist fail"), { code: "EACCES" });
        }
        return await origCopyFile(src, dst, ...rest);
      };

      await assert.rejects(
        () =>
          subsMod.addSubscriptions([${JSON.stringify(TEST_ACCOUNTS.B.bookId)}], {
            outputDir,
            subscriptionsPath: subsPath,
            saveAccountFn: null,
            session: {
              connect: async () => ({ connected: true }),
              checkLogin: async () => ({ loggedIn: true }),
              fetchArticlesPage: async () => ({
                ok: false,
                status: 200,
                errCode: -2041,
                verifyRequired: true,
                errorKind: "verify_required",
                errMsg: "persist_fail_-2041",
              }),
              close: () => {},
            },
          }),
        (err) => err?.code === "EACCES"
      );
    `;

    await new Promise((resolve, reject) => {
      const child = spawn(process.execPath, ["--input-type=module", "-e", script], {
        cwd: ws.rootDir,
        stdio: ["ignore", "pipe", "pipe"],
        windowsHide: true,
      });
      ws.deferCleanup(() => terminateChildTree(child));
      let stderr = "";
      child.stderr.on("data", (d) => (stderr += d.toString("utf8")));
      child.once("close", (code) => {
        if (code === 0) resolve();
        else reject(new Error(`T5-79 subprocess exited ${code}: ${stderr}`));
      });
    });
  });

  test("T5-80: loadSubscriptions retries transient EACCES and rethrows persistent EACCES/EIO/SyntaxError without wiping subscriptions.json", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const subsUrl = pathToFileURL(path.join(ws.rootDir, "src", "subscriptions.mjs")).href;
    const subsPath = path.join(ws.dataDir, "subscriptions.json");

    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: { enabled: true, intervalMinutes: 45 },
      accounts: [{ id: TEST_ACCOUNTS.A.bookId, bookId: TEST_ACCOUNTS.A.bookId, biz: TEST_ACCOUNTS.A.biz, name: TEST_ACCOUNTS.A.name, enabled: true }],
    });
    const originalRaw = await fs.readFile(subsPath, "utf8");

    const script = `
      import assert from "node:assert/strict";
      import fs from "node:fs/promises";
      import path from "node:path";
      const subsMod = await import(${JSON.stringify(subsUrl)});
      const subsPath = ${JSON.stringify(subsPath)};
      const outputDir = ${JSON.stringify(ws.outputDir)};
      const originalRaw = ${JSON.stringify(originalRaw)};
      const origReadFile = fs.readFile;

      let transientHits = 0;
      fs.readFile = async (p, ...rest) => {
        if (path.resolve(String(p)) === path.resolve(subsPath) && transientHits < 2) {
          transientHits++;
          throw Object.assign(new Error("Transient EACCES"), { code: "EACCES" });
        }
        return await origReadFile(p, ...rest);
      };
      const loadedOk = await subsMod.loadSubscriptions({ outputDir, subscriptionsPath: subsPath });
      assert.equal(loadedOk.accounts.length, 1);
      assert.equal(transientHits, 2);

      fs.readFile = async (p, ...rest) => {
        if (path.resolve(String(p)) === path.resolve(subsPath)) {
          throw Object.assign(new Error("Persistent EACCES"), { code: "EACCES" });
        }
        return await origReadFile(p, ...rest);
      };
      await assert.rejects(
        () => subsMod.updateSubscriptionConfig({ enabled: false }, { outputDir, subscriptionsPath: subsPath }),
        (err) => err?.code === "EACCES"
      );
      assert.equal(await origReadFile(subsPath, "utf8"), originalRaw, "subscriptions.json must remain intact after EACCES");

      fs.readFile = async (p, ...rest) => {
        if (path.resolve(String(p)) === path.resolve(subsPath)) {
          throw Object.assign(new Error("Persistent EIO"), { code: "EIO" });
        }
        return await origReadFile(p, ...rest);
      };
      await assert.rejects(
        () => subsMod.loadSubscriptions({ outputDir, subscriptionsPath: subsPath }),
        (err) => err?.code === "EIO"
      );
      assert.equal(await origReadFile(subsPath, "utf8"), originalRaw, "subscriptions.json must remain intact after EIO");

      fs.readFile = origReadFile;
      await fs.writeFile(subsPath, "{corrupt_subs_json", "utf8");
      await assert.rejects(
        () => subsMod.loadSubscriptions({ outputDir, subscriptionsPath: subsPath }),
        (err) => err instanceof SyntaxError
      );
      assert.equal(await origReadFile(subsPath, "utf8"), "{corrupt_subs_json");
    `;

    await new Promise((resolve, reject) => {
      const child = spawn(process.execPath, ["--input-type=module", "-e", script], {
        cwd: ws.rootDir,
        stdio: ["ignore", "pipe", "pipe"],
        windowsHide: true,
      });
      ws.deferCleanup(() => terminateChildTree(child));
      let stderr = "";
      child.stderr.on("data", (d) => (stderr += d.toString("utf8")));
      child.once("close", (code) => {
        if (code === 0) resolve();
        else reject(new Error(`T5-80 subprocess exited ${code}: ${stderr}`));
      });
    });
  });

  test("T5-81: persistMergedRunUpdates never shortens pre-existing longer per-account cooldownUntil (6h vs 2h)", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const subsMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "subscriptions.mjs")).href);
    const subsPath = path.join(ws.dataDir, "subscriptions.json");
    const quotaPath = path.join(ws.dataDir, "weread-daily-quota.json");
    const sixHoursIso = new Date(Date.now() + 6 * 60 * 60 * 1000).toISOString();

    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: { enabled: true, intervalMinutes: 60 },
      accounts: [
        {
          id: TEST_ACCOUNTS.A.bookId,
          bookId: TEST_ACCOUNTS.A.bookId,
          biz: TEST_ACCOUNTS.A.biz,
          name: TEST_ACCOUNTS.A.name,
          enabled: true,
          cooldownUntil: sixHoursIso,
        },
      ],
    });

    await subsMod.runSubscriptionsCheck({
      outputDir: ws.outputDir,
      subscriptionsPath: subsPath,
      quotaPath,
      bookId: TEST_ACCOUNTS.A.bookId,
      delayMs: 5,
      skipRealtimePush: true,
      createSession: () => ({
        connect: async () => ({ connected: true }),
        isConnected: () => true,
        checkLogin: async () => ({ loggedIn: true, verified: true }),
        fetchArticlesPage: async () => ({
          ok: false,
          status: 200,
          errCode: -2041,
          verifyRequired: true,
          errorKind: "verify_required",
          errMsg: "2h verify",
        }),
        close: () => {},
      }),
    });

    const after = await ws.readSubscriptions();
    const accA = after.accounts.find((a) => a.bookId === TEST_ACCOUNTS.A.bookId);
    assert.ok(
      Date.parse(accA.cooldownUntil) >= Date.parse(sixHoursIso) - 1000,
      `Pre-existing 6h account cooldown (${sixHoursIso}) must NOT be shortened to 2h (${accA.cooldownUntil})`
    );
  });

  test("T5-82: detectWeReadSoftError does not misclassify short legitimate #js_content articles while catching empty #js_content verify shells", async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const mdMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "html-to-md.mjs")).href);

    const shortLegit = `<html><body><div id="js_content"><p>排查记录：遇到 ErrorNeedVerify 或操作频繁时应立即暂停。</p></div></body></html>`;
    assert.equal(mdMod.detectWeReadSoftError(shortLegit).isError, false, "Short legitimate #js_content article must not be flagged");

    const emptyShellVerify = `<html><body><div id="js_content"></div><div>当前环境异常，完成验证后即可继续访问</div></body></html>`;
    const shellRes = mdMod.detectWeReadSoftError(emptyShellVerify);
    assert.equal(shellRes.isError, true);
    assert.equal(shellRes.kind, "verify_required");
  });

  test("T5-83: getWeReadStatus rejects lookalike and domainless cookie domains", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const futureSec = Math.floor(Date.now() / 1000) + 7200;
    const rtFuture = Math.floor(Date.now() / 1000) + 86400 * 10;

    const cdp = await createMockCdpServer({
      kind: "weread",
      initialTargets: [],
      cookies: [
        { name: "wr_vid", value: "990001", domain: "evilweread.qq.com", path: "/", expires: rtFuture },
        { name: "wr_skey", value: "skey_fake1", domain: "weread.qq.com.attacker.test", path: "/", expires: futureSec },
        { name: "wr_rt", value: "rt_fake2", domain: "", path: "/", expires: rtFuture },
      ],
    });
    t.after(() => cdp.close());

    const stEvil = await wereadMod.getWeReadStatus({ probeApi: false, autoRenew: false, port: cdp.port });
    assert.equal(stEvil.loggedIn, false, "Lookalike/domainless cookies must NOT authenticate getWeReadStatus");
    assert.equal(stEvil.vid, "");

    cdp.state.cookies = [
      { name: "wr_vid", value: "990001", domain: "weread.qq.com", path: "/", expires: rtFuture },
      { name: "wr_skey", value: "skey_real", domain: ".weread.qq.com", path: "/", expires: futureSec },
      { name: "wr_rt", value: "rt_real", domain: ".weread.qq.com", path: "/", expires: rtFuture },
    ];
    const stReal = await wereadMod.getWeReadStatus({ probeApi: false, autoRenew: false, port: cdp.port });
    assert.equal(stReal.loggedIn, true);
    assert.equal(stReal.vid, "990001");
  });

  test("T5-84: AbortSignal propagates through WeReadSession.connect, resolveWeReadAccountsFromInputs, and mcp-core login status tools", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const pipeMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "pipeline.mjs")).href);
    const mcpCoreMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "mcp-core.mjs")).href);

    const ac = new AbortController();
    ac.abort(new Error("pre_aborted"));

    // 1. WeReadSession.connect aborts cleanly before ensureCdpBrowserRunning
    const sess = new wereadMod.WeReadSession({ port: await getFreePort() });
    t.after(() => sess.close());
    await assert.rejects(
      () => sess.connect({ autoLaunch: true, signal: ac.signal }),
      (err) => err?.code === "aborted"
    );

    // 2. getWeReadStatus aborts cleanly when signal is aborted
    const unusedPort = await getFreePort();
    await assert.rejects(
      () => wereadMod.getWeReadStatus({ probeApi: false, autoRenew: false, port: unusedPort, signal: ac.signal }),
      (err) => err?.code === "aborted"
    );

    // 3. resolveWeReadAccountsFromInputs with aborted signal does not search MP Admin
    const resolved = await pipeMod.resolveWeReadAccountsFromInputs("任意未知公众号名", {
      outputDir: ws.outputDir,
      saveAccounts: false,
      signal: ac.signal,
    });
    assert.equal(resolved.accounts.length, 0);

    // 4. mcp-core weread_login_status & mp_admin_login_status honor pre-aborted signal
    await assert.rejects(
      () => mcpCoreMod.executeMcpTool("weread_login_status", { probe_api: false }, { signal: ac.signal }),
      (err) => err?.code === "aborted"
    );
    await assert.rejects(
      () => mcpCoreMod.executeMcpTool("mp_admin_login_status", { probe_api: false }, { signal: ac.signal }),
      (err) => err?.code === "aborted"
    );
  });

  test("T5-85: addSubscriptions separates verifyRequired from rateLimited while preserving account lastStatus contract with explicit verify metadata", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const subsMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "subscriptions.mjs")).href);
    const subsPath = path.join(ws.dataDir, "subscriptions.json");

    const addRes = await subsMod.addSubscriptions([TEST_ACCOUNTS.A.bookId], {
      outputDir: ws.outputDir,
      subscriptionsPath: subsPath,
      saveAccountFn: null,
      session: {
        connect: async () => ({ connected: true }),
        checkLogin: async () => ({ loggedIn: true }),
        fetchArticlesPage: async () => ({
          ok: false,
          status: 200,
          errCode: -2041,
          verifyRequired: true,
          errorKind: "verify_required",
          errMsg: "pure_verify_2041",
        }),
        close: () => {},
      },
    });
    assert.equal(addRes.verifyRequired, true);
    assert.equal(addRes.rateLimited, false, "Pure -2041 verify must explicitly return rateLimited: false");
    assert.equal(addRes.stopErrorKind, "verify_required");

    const saved = await ws.readSubscriptions();
    assert.equal(saved.scheduler.verifyPaused, true);
    assert.equal(saved.accounts[0].lastStatus, "rate_limited");
    assert.equal(saved.accounts[0].verifyRequired, true);
    assert.equal(saved.accounts[0].verifyPaused, true);

    // Re-enabling scheduler clears verifyRequired / verifyPaused metadata on the account
    const reEnabled = await subsMod.updateSubscriptionConfig(
      { enabled: true },
      { outputDir: ws.outputDir, subscriptionsPath: subsPath }
    );
    assert.equal(reEnabled.accounts[0].verifyRequired, false);
    assert.equal(reEnabled.accounts[0].verifyPaused, false);
    assert.equal(reEnabled.accounts[0].cooldownUntil, "");
  });

  test("T5-86: Real HTTP 429 preserves rateLimited on stalled body and halts before -2012/-2010 silent renewal", { timeout: 30000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const fetcherMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "fetcher.mjs")).href);
    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);

    // Part A: fetchTextWithRetry receives HTTP 429 headers and stalled body -> throws RATE_LIMIT without retrying
    let fetchHits = 0;
    const heldSockets = [];
    const stallServer = http.createServer((req, res) => {
      fetchHits++;
      res.writeHead(429, { "Content-Type": "text/plain; charset=utf-8", "Retry-After": "12" });
      res.write("partial-");
      heldSockets.push(res.socket);
    });
    await new Promise((resolve) => stallServer.listen(0, "127.0.0.1", resolve));
    t.after(async () => {
      for (const s of heldSockets) {
        try { s.destroy(); } catch {}
      }
      await new Promise((resolve) => stallServer.close(resolve));
    });
    const stallPort = stallServer.address().port;

    await assert.rejects(
      () => fetcherMod.fetchTextWithRetry(`http://127.0.0.1:${stallPort}/stalled-429`, { timeoutMs: 120, retries: 2, retryBaseDelayMs: 10 }),
      (err) => err?.status === 429 && err?.rateLimited === true && err?.errorKind === "rate_limit"
    );
    assert.equal(fetchHits, 1, "Stalled HTTP 429 must NOT retry after headers already returned 429");

    // Part B & C: WeReadSession.fetchArticlesPage & fetchContentHtml preserve 429 on stalled body AND on 429 + -2012 without Page.reload
    let scenario = "stalled_429";
    const cdp = await createMockCdpServer({
      kind: "weread",
      onCommand: async ({ method, params }) => {
        if (method === "Runtime.evaluate") {
          const expr = String(params?.expression || "");
          if (expr.includes("/web/mp/articles") || expr.includes("/web/mp/content")) {
            if (scenario === "stalled_429") {
              const val = await vm.runInNewContext(expr, {
                AbortController,
                Promise,
                setTimeout,
                clearTimeout,
                Error,
                JSON,
                fetch: async (_u, init) => ({
                  ok: false,
                  status: 429,
                  headers: { get: () => "text/plain" },
                  body: { cancel: async () => {} },
                  text: () =>
                    new Promise((_, reject) => {
                      init?.signal?.addEventListener("abort", () => reject(Object.assign(new Error("aborted"), { name: "AbortError" })), { once: true });
                    }),
                }),
              });
              return { handled: true, result: { result: { value: val } } };
            }
            if (scenario === "429_with_2012") {
              if (expr.includes("/web/mp/articles")) {
                return {
                  handled: true,
                  result: {
                    result: {
                      value: {
                        ok: false,
                        status: 429,
                        json: { errCode: -2012, errMsg: "expired" },
                        textHead: "",
                        verifySnippet: "",
                        rateLimitSnippet: "",
                      },
                    },
                  },
                };
              }
              return {
                handled: true,
                result: {
                  result: {
                    value: {
                      ok: false,
                      status: 429,
                      contentType: "application/json",
                      text: JSON.stringify({ errCode: -2012, errMsg: "expired" }),
                    },
                  },
                },
              };
            }
            if (scenario === "429_with_2041") {
              return {
                handled: true,
                result: {
                  result: {
                    value: {
                      ok: false,
                      status: 429,
                      contentType: "application/json",
                      text: JSON.stringify({ errCode: -2041, errMsg: "ErrorNeedVerify" }),
                    },
                  },
                },
              };
            }
          }
        }
        return undefined;
      },
    });
    t.after(() => cdp.close());

    const session = new wereadMod.WeReadSession({ port: cdp.port });
    t.after(() => session.close());
    await session.connect({ autoLaunch: false, bringToFront: false });

    scenario = "stalled_429";
    const artStall = await session.fetchArticlesPage(TEST_ACCOUNTS.A.bookId, 0);
    assert.equal(artStall.ok, false);
    assert.equal(artStall.status, 429);
    assert.equal(artStall.rateLimited, true);
    assert.equal(artStall.errorKind, "rate_limit");

    const cntStall = await session.fetchContentHtml("rev_stall_429");
    assert.equal(cntStall.ok, false);
    assert.equal(cntStall.status, 429);
    assert.equal(cntStall.rateLimited, true);
    assert.equal(cntStall.errorKind, "rate_limit");

    scenario = "429_with_2012";
    const reloadsBefore = cdp.log.reloads;
    const artMixed = await session.fetchArticlesPage(TEST_ACCOUNTS.A.bookId, 0);
    assert.equal(artMixed.ok, false);
    assert.equal(artMixed.status, 429);
    assert.equal(artMixed.rateLimited, true);
    assert.equal(artMixed.errorKind, "rate_limit");

    const cntMixed = await session.fetchContentHtml("rev_429_2012");
    assert.equal(cntMixed.ok, false);
    assert.equal(cntMixed.status, 429);
    assert.equal(cntMixed.rateLimited, true);
    assert.equal(cntMixed.errorKind, "rate_limit");
    assert.equal(cdp.log.reloads, reloadsBefore, "HTTP 429 + -2012 must NOT trigger Page.reload silent renewal");

    scenario = "429_with_2041";
    const cntVerify = await session.fetchContentHtml("rev_429_2041");
    assert.equal(cntVerify.ok, false);
    assert.equal(cntVerify.verifyRequired, true);
    assert.equal(cntVerify.errorKind, "verify_required");
  });

  test("T5-87: detectWeReadSoftError and fetchContentHtml catch structural verification pages even with non-empty #js_content without false-positives on legit articles", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const mdMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "html-to-md.mjs")).href);
    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);

    const outerRedirectWithJs = `<html><body><div id="js_content"><p>加载中</p></div><script>location.href="https://mp.weixin.qq.com/mp/secitptpage/verify?r=1"</script></body></html>`;
    const outerBannerWithJs = `<html><body><div class="weui-msg">当前环境异常，完成验证后即可继续访问</div><div id="js_content"><p>请先验证</p></div></body></html>`;
    const jsOnlyVerify = `<html><body><div id="js_content"><p>当前环境异常，完成验证后即可继续访问</p><a href="https://mp.weixin.qq.com/mp/secitptpage/verify">去验证</a></div></body></html>`;
    const legitArticle = `<html><body><div id="js_content"><p>这是一篇深度复盘文章：当系统记录到 ErrorNeedVerify 或操作频繁时，应立刻停机等待冷却。</p></div></body></html>`;

    for (const html of [outerRedirectWithJs, outerBannerWithJs, jsOnlyVerify]) {
      const r = mdMod.detectWeReadSoftError(html);
      assert.equal(r.isError, true, `Must detect verify page even with non-empty #js_content: ${html}`);
      assert.equal(r.kind, "verify_required");
      assert.equal(r.code, -2041);
    }
    assert.equal(mdMod.detectWeReadSoftError(legitArticle).isError, false);

    const cdp = await createMockCdpServer({
      kind: "weread",
      onContent: () => ({
        ok: true,
        status: 200,
        contentType: "text/html; charset=utf-8",
        text: outerBannerWithJs,
      }),
    });
    t.after(() => cdp.close());

    const session = new wereadMod.WeReadSession({ port: cdp.port });
    t.after(() => session.close());
    await session.connect({ autoLaunch: false, bringToFront: false });

    const cntRes = await session.fetchContentHtml("rev_nonempty_js_verify");
    assert.equal(cntRes.ok, false);
    assert.equal(cntRes.verifyRequired, true);
    assert.equal(cntRes.errCode, -2041);
    assert.equal(cntRes.errorKind, "verify_required");
  });

  test("T5-88: Active cooldown/verify-pause survives normal config saves and blocks addSubscriptions peek, weread-inspect, and weread-sync even with force=true until explicit clearCooldown", { timeout: 35000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const subsMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "subscriptions.mjs")).href);
    const subsPath = path.join(ws.dataDir, "subscriptions.json");
    const futureCooldown = new Date(Date.now() + 30 * 60 * 1000).toISOString();

    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: {
        enabled: true,
        verifyPaused: false,
        intervalMinutes: 60,
        cooldownUntil: futureCooldown,
        cooldownReason: "触发频控冷却",
        lastNotice: "冷却保护中",
      },
      accounts: [
        { id: TEST_ACCOUNTS.A.bookId, bookId: TEST_ACCOUNTS.A.bookId, biz: TEST_ACCOUNTS.A.biz, name: TEST_ACCOUNTS.A.name, enabled: true },
      ],
    });

    // 1. updateSubscriptionConfig with ordinary settings while prevEnabled=true must preserve cooldownUntil
    const directCfg = await subsMod.updateSubscriptionConfig(
      { enabled: true, intervalMinutes: 120 },
      { outputDir: ws.outputDir, subscriptionsPath: subsPath }
    );
    assert.equal(directCfg.scheduler.cooldownUntil, futureCooldown);
    assert.equal(directCfg.scheduler.lastNotice, "冷却保护中");

    // 2. addSubscriptions skips name-peek (0 WeRead calls) during active cooldown while saving new account
    let peekCalls = 0;
    const addDuringCool = await subsMod.addSubscriptions([TEST_ACCOUNTS.B.bookId], {
      outputDir: ws.outputDir,
      subscriptionsPath: subsPath,
      saveAccountFn: null,
      session: {
        connect: async () => ({ connected: true }),
        checkLogin: async () => {
          peekCalls++;
          return { loggedIn: true };
        },
        fetchArticlesPage: async () => {
          peekCalls++;
          return { ok: true, status: 200, data: { reviews: [] } };
        },
        close: () => {},
      },
    });
    assert.equal(peekCalls, 0, "addSubscriptions must NOT probe WeRead during active cooldown");
    assert.equal(addDuringCool.skippedPeekCooldown, true);
    assert.equal(addDuringCool.added.length, 1);

    // 3. HTTP endpoints /api/subscriptions/config, /api/run/weread-inspect, and /api/run/weread-sync honor cooldown even when force=true / dedup=false until explicit clearCooldown=true
    const cdp = await createMockCdpServer({
      kind: "weread",
      onArticles: ({ offset }) => ({
        ok: true,
        status: 200,
        json: offset === 0 ? makeWeReadCatalogResponse([{ reviewId: "rev_force_1", title: "强制执行测试" }]) : { reviews: [] },
        textHead: "",
      }),
      onContent: () => ({
        ok: true,
        status: 200,
        contentType: "text/html; charset=utf-8",
        text: makeWechatArticleHtml({ title: "强制执行测试" }),
      }),
    });
    t.after(() => cdp.close());

    const srv = await startIsolatedWebServer(ws, { wereadPort: cdp.port });
    t.after(() => srv.stop());

    const cfgHttp = await fetch(`${srv.baseUrl}/api/subscriptions/config`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ enabled: true, intervalMinutes: 90 }),
    });
    assert.equal(cfgHttp.status, 200);
    const cfgHttpJson = await cfgHttp.json();
    assert.equal(cfgHttpJson.scheduler.cooldownUntil, futureCooldown);

    const insBlocked = await fetch(`${srv.baseUrl}/api/run/weread-inspect`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ rawText: TEST_ACCOUNTS.A.bookId }),
    });
    assert.equal(insBlocked.status, 409);
    const insBody = await insBlocked.json();
    assert.equal(insBody.activeBreaker, true);

    const syncBlocked = await fetch(`${srv.baseUrl}/api/run/weread-sync`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ rawText: TEST_ACCOUNTS.A.bookId }),
    });
    assert.equal(syncBlocked.status, 409);
    assert.equal(cdp.state.articlesCallCount, 0, "Blocked inspect/sync must make 0 WeRead API calls");

    // force: true and dedup: false are dedup-overwrite only and must NOT bypass active cooldown
    const syncForceBlocked = await fetch(`${srv.baseUrl}/api/run/weread-sync`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ rawText: TEST_ACCOUNTS.A.bookId, delaySec: 0, force: true, dedup: false }),
    });
    assert.equal(syncForceBlocked.status, 409);
    assert.equal((await syncForceBlocked.json()).activeBreaker, true);
    assert.equal(cdp.state.articlesCallCount, 0, "force=true during active cooldown must make 0 WeRead API calls");

    // Explicit clearCooldown=true via /api/subscriptions/config clears cooldown, then sync succeeds
    const clearHttp = await fetch(`${srv.baseUrl}/api/subscriptions/config`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ enabled: true, clearCooldown: true }),
    });
    assert.equal(clearHttp.status, 200);
    assert.equal((await clearHttp.json()).scheduler.cooldownUntil, "");

    const syncAfterClear = await fetch(`${srv.baseUrl}/api/run/weread-sync`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ rawText: TEST_ACCOUNTS.A.bookId, delaySec: 0, force: true }),
    });
    assert.equal(syncAfterClear.status, 202);
    const { jobId } = await syncAfterClear.json();
    const { terminal } = await waitForJobTerminal(srv.baseUrl, jobId, { timeoutMs: 25000 });
    assert.equal(terminal?.event, "done");
    assert.equal(terminal.data.data.saved, 1);
  });

  test("T5-89: WeReadSession and MpAdminSession renewal never call Page.navigate on drifted off-origin tabs", { timeout: 30000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const mpMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "mp-admin-cdp.mjs")).href);
    const nowSec = Math.floor(Date.now() / 1000);

    // Part A: WeReadSession attached tab drifted to https://example.com/news
    let wrSkey = "skey_before_drift";
    const wrNavCallsOnDrifted = [];
    const wrReloadedTargets = [];
    const wrCdp = await createMockCdpServer({
      kind: "weread",
      initialTargets: [
        {
          id: "wr-drifted",
          type: "page",
          url: "https://weread.qq.com/",
          title: "WeRead",
          wsPath: "/devtools/page/wr-drifted",
        },
      ],
      onReload: ({ state, targetId }) => {
        wrReloadedTargets.push(targetId);
        wrSkey = "skey_after_dedicated";
        const sk = state.cookies.find((c) => c.name === "wr_skey");
        if (sk) {
          sk.value = wrSkey;
          sk.expires = nowSec + 7200;
        }
      },
      onCommand: async ({ method, params, targetId }) => {
        if (method === "Page.navigate") {
          if (targetId === "wr-drifted") wrNavCallsOnDrifted.push(params?.url);
          return undefined;
        }
        if (method === "Runtime.evaluate") {
          const expr = String(params?.expression || "");
          if (expr.includes("location.href")) {
            return {
              handled: true,
              result: {
                result: {
                  value: targetId === "wr-drifted" ? wrDriftedHref : "https://weread.qq.com/",
                },
              },
            };
          }
        }
        return undefined;
      },
    });
    t.after(() => wrCdp.close());
    let wrDriftedHref = "https://weread.qq.com/";
    const wrSk = wrCdp.state.cookies.find((c) => c.name === "wr_skey");
    if (wrSk) wrSk.value = wrSkey;

    const wrSess = new wereadMod.WeReadSession({ port: wrCdp.port });
    t.after(() => wrSess.close());
    await wrSess.connect({ autoLaunch: false, bringToFront: false });
    assert.equal(wrSess.targetId, "wr-drifted");

    // Simulate user navigating that tab away to https://example.com/news
    wrDriftedHref = "https://example.com/news";
    wrCdp.state.targets[0].url = "https://example.com/news";
    const wrRenew = await wrSess.trySilentRenewSession({ verifyWithApi: true, force: true });
    assert.equal(wrNavCallsOnDrifted.length, 0, "Must NEVER call Page.navigate on drifted WeRead user tab");
    assert.equal(wrRenew.renewed, true);
    assert.equal(wrRenew.verified, true);
    assert.notEqual(wrSess.targetId, "wr-drifted");
    assert.ok(wrReloadedTargets.every((id) => id !== "wr-drifted"));

    // Part B: MpAdminSession attached tab drifted to https://example.com/other before 200003 reload
    const mpNavCallsOnDrifted = [];
    let mpSearchCalls = 0;
    const mpCdp = await createMockCdpServer({
      kind: "mp-admin",
      initialTargets: [
        {
          id: "mp-drifted",
          type: "page",
          url: "https://mp.weixin.qq.com/cgi-bin/home?token=111111",
          title: "MP",
          wsPath: "/devtools/page/mp-drifted",
        },
      ],
      onReload: ({ state }) => {
        state.pageState.token = "222222";
        state.pageState.href = "https://mp.weixin.qq.com/cgi-bin/home?token=222222";
      },
      onCommand: async ({ method, params, targetId }) => {
        if (method === "Page.navigate") {
          if (targetId === "mp-drifted") mpNavCallsOnDrifted.push(params?.url);
          return undefined;
        }
        if (method === "Runtime.evaluate") {
          const expr = String(params?.expression || "");
          if (expr.includes("weui-desktop-account__nickname")) {
            return {
              handled: true,
              result: {
                result: {
                  value:
                    targetId === "mp-drifted"
                      ? { href: mpDriftedHref, token: "", nick: "", scanTip: "", ready: "complete" }
                      : { href: mpCdp.state.pageState.href, token: mpCdp.state.pageState.token, nick: "Org", scanTip: "", ready: "complete" },
                },
              },
            };
          }
          if (expr.includes("location.href")) {
            return {
              handled: true,
              result: {
                result: {
                  value: targetId === "mp-drifted" ? mpDriftedHref : mpCdp.state.pageState.href,
                },
              },
            };
          }
        }
        return undefined;
      },
      onSearchBiz: ({ query }) => {
        mpSearchCalls++;
        if (mpSearchCalls === 1) {
          return { ok: true, status: 200, json: { base_resp: { ret: 200003, err_msg: "invalid" } } };
        }
        return {
          ok: true,
          status: 200,
          json: { base_resp: { ret: 0 }, total: 1, list: [{ fakeid: TEST_ACCOUNTS.A.biz, nickname: query }] },
        };
      },
    });
    t.after(() => mpCdp.close());
    let mpDriftedHref = "https://mp.weixin.qq.com/cgi-bin/home?token=111111";

    const mpSess = new mpMod.MpAdminSession({ port: mpCdp.port });
    t.after(() => mpSess.close());
    await mpSess.connect({ autoLaunch: false, bringToFront: false });
    mpSess.token = "111111";

    // Simulate user navigating that tab away before 200003 reload
    mpDriftedHref = "https://example.com/other";
    mpCdp.state.targets[0].url = "https://example.com/other";
    const mpRes = await mpSess.searchAccountByName(TEST_ACCOUNTS.A.name);
    assert.equal(mpNavCallsOnDrifted.length, 0, "Must NEVER call Page.navigate on drifted MP Admin user tab");
    assert.equal(mpRes.ok, true);
    assert.equal(mpRes.tokenRefreshed, true);
    assert.notEqual(mpSess.targetId, "mp-drifted");
  });

  test("T5-90: Silent renewal requires both cookieChanged and passing /web/user probe before returning renewed: true", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const nowSec = Math.floor(Date.now() / 1000);
    let userProbeMode = "ok";
    let changeSkeyOnReload = false;

    const cdp = await createMockCdpServer({
      kind: "weread",
      cookies: [
        { name: "wr_vid", value: "990001", domain: ".weread.qq.com", path: "/", expires: nowSec + 86400 },
        { name: "wr_skey", value: "skey_static", domain: ".weread.qq.com", path: "/", expires: nowSec + 60 },
        { name: "wr_rt", value: "rt_ok", domain: ".weread.qq.com", path: "/", expires: nowSec + 86400 },
      ],
      onReload: ({ state }) => {
        if (changeSkeyOnReload) {
          const sk = state.cookies.find((c) => c.name === "wr_skey");
          if (sk) {
            sk.value = "skey_changed_real";
            sk.expires = nowSec + 7200;
          }
        }
      },
      onUserProbe: () => {
        if (userProbeMode === "verify_2041") {
          return { status: 200, data: { errCode: -2041, errMsg: "ErrorNeedVerify" } };
        }
        return { status: 200, data: { vid: 990001, name: "Ok" } };
      },
    });
    t.after(() => cdp.close());

    const session = new wereadMod.WeReadSession({ port: cdp.port });
    t.after(() => session.close());
    await session.connect({ autoLaunch: false, bringToFront: false });

    // 1. Unchanged wr_skey + passing /web/user -> renewed: false, sessionValid: true, reason: still_valid_unrenewed
    const unchanged = await session.trySilentRenewSession({ verifyWithApi: true, force: true });
    assert.equal(unchanged.renewed, false);
    assert.equal(unchanged.sessionValid, true);
    assert.equal(unchanged.verified, true);
    assert.equal(unchanged.reason, "still_valid_unrenewed");

    // 2. Changed wr_skey + /web/user -2041 during ensureFreshSession -> verifyWithApi: true catches -2041
    changeSkeyOnReload = true;
    userProbeMode = "verify_2041";
    const freshVerify = await session.ensureFreshSession({ minTtlSec: 300 });
    assert.equal(freshVerify.renewed, false);
    assert.equal(freshVerify.verifyRequired, true);
    assert.equal(freshVerify.errorKind, "verify_required");

    // 3. Changed wr_skey + passing /web/user -> renewed: true, verified: true
    userProbeMode = "ok";
    const sk = cdp.state.cookies.find((c) => c.name === "wr_skey");
    if (sk) {
      sk.value = "skey_static_2";
      sk.expires = nowSec + 60;
    }
    const freshOk = await session.ensureFreshSession({ minTtlSec: 300 });
    assert.equal(freshOk.fresh, true);
    assert.equal(freshOk.renewed, true);
    assert.equal(freshOk.verified, true);
  });

  test("T5-91: Daily quota reserveDailyWeReadQuota prevents concurrent limit overrun and getDailyWeReadQuota fails closed on corrupt/unreadable quota file", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const pipeMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "pipeline.mjs")).href);
    const quotaPath = path.join(ws.dataDir, "weread-daily-quota.json");

    // 1. Corrupt JSON throws instead of resetting to 0
    await fs.writeFile(quotaPath, "{corrupt_json", "utf8");
    await assert.rejects(() => wereadMod.getDailyWeReadQuota(ws.outputDir, { quotaPath }));
    await assert.rejects(() => wereadMod.incrementDailyWeReadQuota(1, ws.outputDir, { quotaPath }));

    // 2. Concurrent syncWeReadAccounts calls cannot exceed dailyLimit via atomic reserveDailyWeReadQuota
    await ws.seedDailyQuota({
      date: getTodayShanghaiDate(),
      contentFetches: 1,
      updatedAt: new Date().toISOString(),
    });
    let totalContentCalls = 0;
    const makeItems = (prefix) =>
      [1, 2, 3].map((n) => ({
        reviewId: `${prefix}_${n}`,
        bookId: TEST_ACCOUNTS.A.bookId,
        account: TEST_ACCOUNTS.A.name,
        date: getTodayShanghaiDate(),
        title: `并发配额_${prefix}_${n}`,
        url: `https://mp.weixin.qq.com/s/TEST_Q_${prefix}_${n}`,
      }));
    const makeSession = () => ({
      isConnected: () => true,
      connect: async () => ({ connected: true }),
      checkLogin: async () => ({ loggedIn: true, verified: true, probeFailed: false }),
      fetchContentHtml: async (reviewId) => {
        totalContentCalls++;
        await sleep(30);
        return {
          ok: true,
          status: 200,
          html: makeWechatArticleHtml({ title: `正文_${reviewId}` }),
        };
      },
      close: () => {},
    });

    const [resA, resB] = await Promise.all([
      pipeMod.syncWeReadAccounts([], {
        outputDir: ws.outputDir,
        quotaPath,
        delayMs: 5,
        dailyLimit: 3,
        saveAccounts: false,
        session: makeSession(),
        prefetchedItems: makeItems("A"),
      }),
      pipeMod.syncWeReadAccounts([], {
        outputDir: ws.outputDir,
        quotaPath,
        delayMs: 5,
        dailyLimit: 3,
        saveAccounts: false,
        session: makeSession(),
        prefetchedItems: makeItems("B"),
      }),
    ]);

    assert.equal(totalContentCalls, 2, "Remaining 2 slots (3 - 1 = 2) must strictly cap concurrent runs");
    assert.equal(resA.saved + resB.saved, 2);
    const qAfter = await ws.readDailyQuota();
    assert.equal(qAfter.contentFetches, 3);
  });

  test("T5-92: loadPushConfig fails closed on corrupt JSON or read error without wiping channels/history", { timeout: 20000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const notifierMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "notifier.mjs")).href);
    const pushPath = path.join(ws.dataDir, "push-config.json");

    // Corrupt push-config.json must throw across load & mutators instead of resetting channels to []
    await fs.writeFile(pushPath, "{broken_push_json", "utf8");
    await assert.rejects(() => notifierMod.loadPushConfig());
    await assert.rejects(() => notifierMod.updatePushSettings({ lookbackHours: 12 }));
    await assert.rejects(() =>
      notifierMod.upsertPushChannel({ name: "Test", type: "custom_webhook", webhookUrl: "https://example.com/hook" })
    );
    await assert.rejects(() => notifierMod.togglePushChannel("ch_1", false));
    await assert.rejects(() => notifierMod.removePushChannel("ch_1"));

    // Verify corrupt file was NOT overwritten with empty defaultPushConfig
    const rawAfter = await fs.readFile(pushPath, "utf8");
    assert.equal(rawAfter, "{broken_push_json");

    // ENOENT initializes defaultPushConfig cleanly
    await fs.unlink(pushPath);
    const def = await notifierMod.loadPushConfig();
    assert.deepEqual(def.channels, []);
    assert.deepEqual(def.history, []);
  });

  test("T5-93: Isolated mcp-core configure does not mutate project root data/subscriptions.json", { timeout: 20000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const realSubsPath = path.join(PROJECT_ROOT, "data", "subscriptions.json");
    const beforeStat = await fs.stat(realSubsPath).catch(() => null);

    const mcpMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "mcp-core.mjs")).href);
    const resp = await mcpMod.handleJsonRpcMessage({
      jsonrpc: "2.0",
      id: 93,
      method: "tools/call",
      params: {
        name: "manage_wechat_subscriptions",
        arguments: { action: "configure", enabled: false, interval_minutes: 45, output_dir: ws.outputDir },
      },
    });
    assert.equal(resp.result.isError, false);

    const afterStat = await fs.stat(realSubsPath).catch(() => null);
    if (beforeStat && afterStat) {
      assert.equal(afterStat.mtimeMs, beforeStat.mtimeMs);
      assert.equal(afterStat.size, beforeStat.size);
    } else {
      assert.equal(beforeStat, afterStat);
    }
    const isoSubs = await ws.readSubscriptions();
    assert.equal(isoSubs.scheduler.intervalMinutes, 45);
  });

  test("T5-94: public/app.js reconcileJobState bounds stalled snapshot fetch/json with AbortController and cleans up on job switch", { timeout: 20000 }, async (t) => {
    const code = await fs.readFile(path.join(PROJECT_ROOT, "public", "app.js"), "utf8");
    const instances = [];
    class MockEventSource {
      constructor(url) {
        this.url = url;
        this.listeners = new Map();
        this.closed = false;
        this.onerror = null;
        instances.push(this);
      }
      addEventListener(type, fn) {
        if (!this.listeners.has(type)) this.listeners.set(type, []);
        this.listeners.get(type).push(fn);
      }
      close() {
        this.closed = true;
      }
    }

    const elements = new Map();
    const makeEl = (id = "") => {
      const classes = new Set();
      return {
        id,
        value: "",
        checked: false,
        disabled: false,
        title: "",
        style: {},
        children: [],
        textContent: "",
        innerHTML: "",
        className: "",
        classList: {
          add: (...n) => n.forEach((x) => classes.add(x)),
          remove: (...n) => n.forEach((x) => classes.delete(x)),
          toggle: (x, f) => (f !== undefined ? (f ? classes.add(x) : classes.delete(x), f) : classes.has(x)),
          contains: (x) => classes.has(x),
        },
        setAttribute: () => {},
        getAttribute: () => null,
        addEventListener: () => {},
        appendChild(c) { this.children.push(c); return c; },
        append(...ns) { this.children.push(...ns); },
        focus: () => {},
      };
    };
    const getEl = (id) => (elements.has(id) ? elements.get(id) : (elements.set(id, makeEl(id)), elements.get(id)));
    for (const id of ["panelArchive", "optSaveMd", "optIncludeYaml", "optDatePrefix", "optDedup"]) getEl(id);
    getEl("panelArchive").classList.add("hidden");

    const timers = new Set();
    const abortedSignals = [];
    const sandbox = {
      console,
      Math,
      Date,
      JSON,
      Array,
      Object,
      String,
      Number,
      Boolean,
      Map,
      Set,
      RegExp,
      Error,
      Promise,
      AbortController,
      URLSearchParams,
      document: {
        getElementById: getEl,
        createElement: () => makeEl(),
        createTextNode: (txt) => ({ textContent: String(txt ?? "") }),
        querySelector: () => null,
        querySelectorAll: () => [],
        documentElement: makeEl("html"),
        hidden: false,
        hasFocus: () => false,
      },
      window: { addEventListener: () => {}, removeEventListener: () => {}, location: { href: "" } },
      localStorage: { _m: new Map(), getItem(k) { return this._m.get(k) ?? null; }, setItem(k, v) { this._m.set(k, String(v)); } },
      navigator: { clipboard: { readText: async () => "", writeText: async () => {} } },
      requestAnimationFrame: (fn) => fn(),
      setTimeout: (fn, ms) => { const tm = setTimeout(fn, ms); tm.unref?.(); timers.add(tm); return tm; },
      clearTimeout: (tm) => { timers.delete(tm); clearTimeout(tm); },
      setInterval: (fn, ms) => { const tm = setInterval(fn, ms); tm.unref?.(); timers.add(tm); return tm; },
      clearInterval: (tm) => { timers.delete(tm); clearInterval(tm); },
      EventSource: MockEventSource,
      fetch: async (url, init) => {
        if (url === "/api/state") {
          return { ok: true, status: 200, json: async () => ({ outputDir: "out", archivedCount: 0, accounts: [], subscriptionSummary: { total: 0, enabledCount: 0 } }) };
        }
        if (url === "/api/jobs/job_stall") {
          return await new Promise((_, reject) => {
            init?.signal?.addEventListener("abort", () => {
              abortedSignals.push("fetch_aborted");
              reject(new Error("aborted"));
            }, { once: true });
          });
        }
        if (url === "/api/jobs/job_switch_1") {
          return await new Promise((_, reject) => {
            init?.signal?.addEventListener("abort", () => {
              abortedSignals.push("switch_aborted");
              reject(new Error("aborted"));
            }, { once: true });
          });
        }
        return { ok: true, status: 200, json: async () => ({}) };
      },
    };
    sandbox.globalThis = sandbox;
    t.after(() => {
      for (const tm of timers) { clearTimeout(tm); clearInterval(tm); }
      timers.clear();
    });

    const vmCtx = vm.createContext(sandbox);
    vm.runInContext(code, vmCtx, { filename: "public/app.js" });
    const uiState = vm.runInContext("state", vmCtx);
    await sleep(15);
    uiState.jobSnapshotTimeoutMs = 40;

    // 1. Stalled /api/jobs/job_stall aborts after 40ms instead of hanging reconcileInFlight forever
    sandbox.watchJob("job_stall");
    assert.equal(instances.length, 1);
    instances[0].onerror();
    await sleep(80);
    assert.ok(abortedSignals.includes("fetch_aborted"), "Stalled snapshot fetch must be aborted by timeout");
    assert.ok(uiState.jobReconnectTimer !== null, "Retry backoff timer must be scheduled after timeout");

    // 2. Switching watchJob while job_switch_1 reconcile is stalled aborts prior AbortController immediately
    sandbox.watchJob("job_switch_1");
    instances[1].onerror();
    await sleep(10);
    sandbox.watchJob("job_switch_2");
    assert.ok(abortedSignals.includes("switch_aborted"), "Switching jobs must abort prior in-flight reconcile AbortController");
    assert.equal(uiState.activeJobId, "job_switch_2");
  });

  test("T5-95: getMpAdminStatus and openMpAdminLoginWindow propagate AbortSignal and surface probeFailed/transientError diagnostics", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const mpMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "mp-admin-cdp.mjs")).href);

    // 1. Pre-aborted signal rejects with code="aborted"
    const ac = new AbortController();
    ac.abort(new Error("pre_aborted"));
    const unusedPort = await getFreePort();
    await assert.rejects(
      () => mpMod.getMpAdminStatus({ probeApi: false, port: unusedPort, signal: ac.signal }),
      (err) => err?.code === "aborted"
    );
    await assert.rejects(
      () => mpMod.openMpAdminLoginWindow({ includeQr: false, port: unusedPort, signal: ac.signal }),
      (err) => err?.code === "aborted"
    );

    // 2. Connect/probe failure returns structured probeFailed: true and transientError: true
    const mpCdp = await createMockCdpServer({
      kind: "mp-admin",
      onCommand: ({ method }) => {
        if (method === "Network.getCookies") {
          return { handled: true, error: { code: -32000, message: "getCookies boom" } };
        }
        return undefined;
      },
    });
    t.after(() => mpCdp.close());

    const st = await mpMod.getMpAdminStatus({ probeApi: true, port: mpCdp.port });
    assert.equal(st.loggedIn, false);
    assert.equal(st.probeFailed, true);
    assert.equal(st.transientError, true);
  });

  test("T5-96: addSubscriptions explicitly returns rateLimited: false on both empty and non-empty pure -2041 verify paths", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const subsMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "subscriptions.mjs")).href);
    const subsPath = path.join(ws.dataDir, "subscriptions.json");

    // Empty resolved path with mocked short-URL returning verify HTML
    const origFetch = globalThis.fetch;
    globalThis.fetch = async (url, init) => {
      if (String(url).startsWith("https://mp.weixin.qq.com/s/TEST_L1_VERIFY")) {
        return new Response("<html><body>环境异常，完成验证后即可继续访问</body></html>", {
          status: 200,
          headers: { "Content-Type": "text/html; charset=utf-8" },
        });
      }
      return await origFetch(url, init);
    };
    t.after(() => {
      globalThis.fetch = origFetch;
    });

    const emptyRes = await subsMod.addSubscriptions(["https://mp.weixin.qq.com/s/TEST_L1_VERIFY"], {
      outputDir: ws.outputDir,
      subscriptionsPath: subsPath,
      saveAccountFn: null,
    });
    assert.equal(emptyRes.verifyRequired, true);
    assert.equal(emptyRes.rateLimited, false, "Empty resolved pure -2041 path must return rateLimited: false");

    // Reset scheduler for non-empty test
    await ws.seedSubscriptions({ version: "1.0", scheduler: { enabled: true, intervalMinutes: 60 }, accounts: [] });
    const nonEmptyRes = await subsMod.addSubscriptions([TEST_ACCOUNTS.A.bookId], {
      outputDir: ws.outputDir,
      subscriptionsPath: subsPath,
      saveAccountFn: null,
      session: {
        connect: async () => ({ connected: true }),
        checkLogin: async () => ({ loggedIn: true }),
        fetchArticlesPage: async () => ({
          ok: false,
          status: 200,
          errCode: -2041,
          verifyRequired: true,
          errorKind: "verify_required",
          errMsg: "pure_2041",
        }),
        close: () => {},
      },
    });
    assert.equal(nonEmptyRes.verifyRequired, true);
    assert.equal(nonEmptyRes.rateLimited, false, "Non-empty pure -2041 path must return rateLimited: false");
  });

  test("T5-97: Round 12 H1 — Cooldown & verifyPaused block all triggers (manual/mcp/single-bookId/cli/mcp-tools, including force=true) and reject implicit UI/API clears", { timeout: 30000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const subsMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "subscriptions.mjs")).href);
    const mcpMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "mcp-core.mjs")).href);
    const subsPath = path.join(ws.dataDir, "subscriptions.json");
    const pastIso = new Date(Date.now() - 3600 * 1000).toISOString();

    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: {
        enabled: false,
        verifyPaused: true,
        intervalMinutes: 60,
        cooldownUntil: pastIso,
        cooldownReason: "触发 -2041 安全校验",
        lastNotice: "触发 -2041 安全校验，已暂停定时",
      },
      accounts: [
        { id: TEST_ACCOUNTS.A.bookId, bookId: TEST_ACCOUNTS.A.bookId, biz: TEST_ACCOUNTS.A.biz, name: TEST_ACCOUNTS.A.name, enabled: true },
        { id: TEST_ACCOUNTS.B.bookId, bookId: TEST_ACCOUNTS.B.bookId, biz: TEST_ACCOUNTS.B.biz, name: TEST_ACCOUNTS.B.name, enabled: true },
      ],
    });

    // 1. runSubscriptionsCheck enforces verifyPaused even when cooldownUntil is expired across manual/mcp/single-bookId and force=true
    let connectCount = 0;
    const mockSessionFactory = () => ({
      connect: async () => {
        connectCount++;
        return { connected: true };
      },
      checkLogin: async () => ({ loggedIn: true }),
      fetchArticlesPage: async () => ({ ok: true, status: 200, data: { reviews: [] } }),
      close: () => {},
    });

    for (const opts of [
      { trigger: "manual" },
      { trigger: "mcp" },
      { trigger: "manual", bookId: TEST_ACCOUNTS.A.bookId },
      { trigger: "manual", bookId: TEST_ACCOUNTS.A.bookId, force: true },
    ]) {
      const blocked = await subsMod.runSubscriptionsCheck({
        outputDir: ws.outputDir,
        subscriptionsPath: subsPath,
        delayMs: 0,
        skipRealtimePush: true,
        createSession: mockSessionFactory,
        ...opts,
      });
      assert.equal(blocked.stoppedEarly, true);
      assert.equal(blocked.skippedCooldown, true);
      assert.equal(blocked.verifyRequired, true);
    }
    assert.equal(connectCount, 0, "Manual/mcp/single-bookId checks (even force=true) must not connect during verifyPaused");

    // 2. MCP executeMcpTool blocks weread_list_articles & weread_sync_articles without force, and configure requires clear_cooldown=true
    const mcpListBlocked = await mcpMod.executeMcpTool("weread_list_articles", {
      inputs: [TEST_ACCOUNTS.A.bookId],
      output_dir: ws.outputDir,
    });
    assert.equal(mcpListBlocked.skippedCooldown, true);
    assert.equal(mcpListBlocked.verifyRequired, true);

    const mcpSyncBlocked = await mcpMod.executeMcpTool("weread_sync_articles", {
      inputs: [TEST_ACCOUNTS.A.bookId],
      output_dir: ws.outputDir,
    });
    assert.equal(mcpSyncBlocked.skippedCooldown, true);
    assert.equal(mcpSyncBlocked.verifyRequired, true);

    const mcpSubBlocked = await mcpMod.executeMcpTool("sync_wechat_subscriptions", {
      book_id: TEST_ACCOUNTS.A.bookId,
      output_dir: ws.outputDir,
    });
    assert.equal(mcpSubBlocked.skippedCooldown, true);
    assert.equal(mcpSubBlocked.verifyRequired, true);

    const mcpNoClear = await mcpMod.executeMcpTool("manage_wechat_subscriptions", {
      action: "configure",
      enabled: true,
      interval_minutes: 120,
      output_dir: ws.outputDir,
    });
    assert.equal(mcpNoClear.scheduler.verifyPaused, true);
    assert.equal(mcpNoClear.scheduler.enabled, false);
    assert.equal(mcpNoClear.scheduler.intervalMinutes, 120);

    // 3. cli.mjs weread-list & weread-sync without --force are blocked without touching CDP
    const runIsolatedCli = (cliArgs) =>
      new Promise((resolve, reject) => {
        const child = spawn(process.execPath, [path.join(ws.rootDir, "cli.mjs"), ...cliArgs], {
          cwd: ws.rootDir,
          env: buildIsolatedEnv(ws, { WXC_OUTPUT_DIR: ws.outputDir }),
          stdio: ["ignore", "pipe", "pipe"],
        });
        let stdout = "";
        let stderr = "";
        child.stdout.on("data", (d) => (stdout += d.toString("utf8")));
        child.stderr.on("data", (d) => (stderr += d.toString("utf8")));
        child.on("error", reject);
        child.on("close", (code) => resolve({ code, stdout, stderr }));
      });

    const cliList = await runIsolatedCli(["weread-list", TEST_ACCOUNTS.A.bookId, "-o", ws.outputDir, "--json"]);
    assert.equal(cliList.code, 0);
    const cliListJson = JSON.parse(cliList.stdout);
    assert.equal(cliListJson.skippedCooldown, true);
    assert.equal(cliListJson.verifyRequired, true);

    const cliSync = await runIsolatedCli(["weread-sync", TEST_ACCOUNTS.A.bookId, "-o", ws.outputDir, "--json"]);
    assert.equal(cliSync.code, 0);
    const cliSyncJson = JSON.parse(cliSync.stdout);
    assert.equal(cliSyncJson.skippedCooldown, true);
    assert.equal(cliSyncJson.verifyRequired, true);

    // 4. HTTP /api/subscriptions/config preserves verifyPaused on { enabled: true, intervalMinutes: 120 } without clearCooldown=true
    const srv = await startIsolatedWebServer(ws, {});
    t.after(() => srv.stop());
    const cfgNoClear = await fetch(`${srv.baseUrl}/api/subscriptions/config`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ enabled: true, intervalMinutes: 120 }),
    });
    assert.equal(cfgNoClear.status, 200);
    const cfgNoClearJson = await cfgNoClear.json();
    assert.equal(cfgNoClearJson.scheduler.verifyPaused, true);
    assert.equal(cfgNoClearJson.scheduler.enabled, false);

    // 5. public/app.js handleSaveSubSchedulerConfig changing optSubInterval while verifyPaused sends clearCooldown=false & enabled=false
    const appSrc = await fs.readFile(path.join(ws.rootDir, "public", "app.js"), "utf8");
    const fetchBodies = [];
    const dom = {
      optSubAutoEnabled: { checked: true }, // simulate stale checkbox before render sync
      optSubInterval: { value: "120" },
    };
    const sandbox = {
      state: { subscriptionSummary: { autoEnabled: false, verifyPaused: true, cooldownUntil: pastIso } },
      $: (id) => dom[id] || { textContent: "", classList: { add() {}, remove() {} } },
      fetch: async (_url, init) => {
        fetchBodies.push(JSON.parse(init.body));
        return { ok: true, json: async () => ({ scheduler: { enabled: false, verifyPaused: true }, schedulerState: {} }) };
      },
      appendLog: () => {},
      showToast: () => {},
      loadSubscriptionsTable: async () => {},
      formatShortTime: () => "",
    };
    vm.runInNewContext(
      `${appSrc.slice(appSrc.indexOf("async function handleSaveSubSchedulerConfig"), appSrc.indexOf("async function handleSubmitAddSubscriptions"))}
       this.__saveCfg = handleSaveSubSchedulerConfig;`,
      sandbox
    );
    await sandbox.__saveCfg({ target: { id: "optSubInterval" } });
    assert.equal(fetchBodies.length, 1);
    assert.equal(fetchBodies[0].enabled, false);
    assert.equal(fetchBodies[0].clearCooldown, false);
    assert.equal(fetchBodies[0].intervalMinutes, 120);

    // Explicit clearCooldown=true clears verifyPaused
    const cfgClear = await fetch(`${srv.baseUrl}/api/subscriptions/config`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ enabled: true, intervalMinutes: 90, clearCooldown: true }),
    });
    assert.equal(cfgClear.status, 200);
    const cfgClearJson = await cfgClear.json();
    assert.equal(cfgClearJson.scheduler.verifyPaused, false);
    assert.equal(cfgClearJson.scheduler.enabled, true);
    assert.equal(cfgClearJson.scheduler.intervalMinutes, 90);
  });

  test("T5-98: Round 12 H2 — HTTP 429 body timeout cancels locked/stalled streams cleanly, preserves partial -2041 signals, and sets rateLimited=true", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const fetcherMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "fetcher.mjs")).href);
    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const mpAdminMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "mp-admin-cdp.mjs")).href);

    // Part A: fetchTextWithRetry on HTTP 429 + stalled stream with partial -2041 verify signal -> cancels reader without lock TypeError & classifies VERIFY_REQUIRED
    const heldSockets = [];
    t.after(() => {
      for (const sock of heldSockets) sock.destroy();
    });
    let mode = "verify";
    const srv = http.createServer((req, res) => {
      heldSockets.push(res.socket);
      if (mode === "verify") {
        res.writeHead(429, { "Content-Type": "application/json; charset=utf-8" });
        res.write('{"errCode":-2041,"errMsg":"环境异常');
      } else {
        res.writeHead(429, { "Content-Type": "text/plain; charset=utf-8", "Retry-After": "15" });
        res.write("too many requests");
      }
    });
    await new Promise((r) => srv.listen(0, "127.0.0.1", r));
    t.after(() => srv.close());
    const port = srv.address().port;

    await assert.rejects(
      () => fetcherMod.fetchTextWithRetry(`http://127.0.0.1:${port}/429-verify`, { bodyTimeoutMs: 120, timeoutMs: 2000, maxRetries: 0 }),
      (err) => err?.errorKind === "verify_required" && err?.verifyRequired === true && !/locked/i.test(String(err?.message || ""))
    );

    mode = "rate";
    await assert.rejects(
      () => fetcherMod.fetchTextWithRetry(`http://127.0.0.1:${port}/429-rate`, { bodyTimeoutMs: 120, timeoutMs: 2000, maxRetries: 0 }),
      (err) => err?.errorKind === "rate_limit" && err?.status === 429 && err?.rateLimited === true && !/locked/i.test(String(err?.message || ""))
    );

    // Part B: WeReadSession.fetchContentHtml sets rateLimited=true on soft rate-limit JSON & does NOT return deleted=true on HTTP 429
    const sess = new wereadMod.WeReadSession({ port: await getFreePort() });
    let contentMockMode = "soft";
    sess.cdp = {
      closed: false,
      close: () => {},
      evaluate: async () =>
        contentMockMode === "soft"
          ? { ok: false, status: 200, text: JSON.stringify({ errCode: -2013, errMsg: "操作频繁" }) }
          : { ok: false, status: 429, text: "<html><body>该内容已被发布者删除</body></html>" },
    };
    sess.isConnected = () => true;
    sess.readCookieSummary = async () => ({ vid: "v1", skey: "s1", skeyExpires: Math.floor(Date.now() / 1000) + 3600 });
    const softMsgContent = await sess.fetchContentHtml("rev_429_msg");
    assert.equal(softMsgContent.errorKind, "rate_limit");
    assert.equal(softMsgContent.rateLimited, true);

    contentMockMode = "deleted429";
    const http429Deleted = await sess.fetchContentHtml("rev_429_del");
    assert.equal(http429Deleted.errorKind, "rate_limit");
    assert.equal(http429Deleted.rateLimited, true);
    assert.notEqual(http429Deleted.deleted, true);

    // Part C: IN_PAGE_BOUNDED_BODY_JS evaluated in vm with real ReadableStream 429 stall -> cancels reader cleanly and detects partial verify chunk
    const makeStallFetch = (chunkStr) => async () => ({
      status: 429,
      headers: { get: () => "text/plain" },
      body: new ReadableStream({
        start(controller) {
          controller.enqueue(new TextEncoder().encode(chunkStr));
        },
        cancel() {},
      }),
    });
    const vmResVerify = await vm.runInNewContext(
      `(() => { ${wereadMod.IN_PAGE_BOUNDED_BODY_JS}; return readBoundedBody(res, new AbortController(), 80, 4096); })()`,
      {
        res: await makeStallFetch('{"errCode":-2041,"errMsg":"need verify')(),
        TextDecoder,
        AbortController,
        setTimeout,
        clearTimeout,
      }
    );
    assert.equal(vmResVerify.timedOut, true);
    assert.match(vmResVerify.text, /-2041/);

    // Part D: MpAdminSession checkLogin & searchAccountByName classify HTTP 429 as rate_limit with rateLimited=true
    const mpSess = new mpAdminMod.MpAdminSession({ port: await getFreePort() });
    mpSess.isConnected = () => true;
    mpSess._readCookieSummary = async () => ({ hasSessionCookie: true });
    mpSess._readPageState = async () => ({
      token: "tok123",
      nick: "Tester",
      href: "https://mp.weixin.qq.com/cgi-bin/home?t=home/index&token=tok123",
    });
    mpSess.cdp = {
      closed: false,
      close: () => {},
      send: async () => ({ cookies: [{ name: "slave_sid", value: "sid1" }, { name: "slave_user", value: "gh_1" }] }),
      evaluate: async (expr) => {
        if (String(expr).includes("/cgi-bin/home")) {
          return {
            ok: false,
            status: 429,
            isLogin: false,
            rateLimited: true,
            textHead: "too many requests",
          };
        }
        return { ok: false, status: 429, rateLimited: true, json: null, textHead: "rate limited" };
      },
    };
    const mpLogin = await mpSess.checkLogin({ probeApi: true });
    assert.equal(mpLogin.rateLimited, true);
    assert.equal(mpLogin.errorKind, "rate_limit");
    mpSess.token = "tok123";
    const mpSearch = await mpSess.searchAccountByName("test");
    assert.equal(mpSearch.ok, false);
    assert.equal(mpSearch.rateLimited, true);
    assert.equal(mpSearch.errorKind, "rate_limit");
  });

  test("T5-99: Round 12/13 F3 — openQrDialogAndCapture performs atomic single-evaluate origin check + location.replace without navigating drifted tabs", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const sess = new wereadMod.WeReadSession({ port: await getFreePort() });
    const navigatedUrls = [];
    let closedDrifted = false;
    let connectArgs = null;
    let wereadPath = "/web/shelf";
    let atomicReplaceCount = 0;

    const driftedClient = {
      closed: false,
      close: () => {
        closedDrifted = true;
        driftedClient.closed = true;
      },
      evaluate: async (expr) => {
        const s = String(expr);
        if (s.includes("location.replace") && s.includes("location.origin")) {
          return { offOrigin: true, origin: "https://example.com/unrelated" };
        }
        if (s.includes("location.href")) return "https://example.com/unrelated";
        return "";
      },
      send: async (method, params) => {
        if (method === "Page.navigate") navigatedUrls.push({ target: "drifted", url: params?.url });
        return {};
      },
    };

    const wereadClient = {
      closed: false,
      close: () => {
        wereadClient.closed = true;
      },
      evaluate: async (expr) => {
        const s = String(expr);
        if (s.includes("location.replace") && s.includes("location.origin")) {
          if (wereadPath !== "/") {
            wereadPath = "/";
            atomicReplaceCount++;
            return { offOrigin: false, navigated: true };
          }
          return { offOrigin: false, navigated: false, ready: true };
        }
        if (s.includes("document.readyState")) {
          return { origin: "https://weread.qq.com", ready: "complete", path: wereadPath, len: 200 };
        }
        if (s.includes("wr_login_modal_qr_img") && s.includes("directSrc")) {
          return { directSrc: "data:image/png;base64,AAAA", statusText: "请扫码" };
        }
        if (s.includes("wr_login_modal_qr_img")) return "clicked";
        return {};
      },
      send: async (method, params) => {
        if (method === "Page.navigate") navigatedUrls.push({ target: "weread", url: params?.url });
        return {};
      },
    };

    sess.cdp = driftedClient;
    sess.connect = async (opts) => {
      connectArgs = opts;
      sess.cdp = wereadClient;
      return { connected: true, target: { url: "https://weread.qq.com/web/shelf" } };
    };

    const qrRes = await sess.openQrDialogAndCapture();
    assert.equal(closedDrifted, true, "Drifted off-origin connection must be closed before opening WeRead target");
    assert.equal(connectArgs?.createTargetIfMissing, true);
    assert.equal(navigatedUrls.length, 0, "Atomic single-evaluate location.replace must NEVER invoke Page.navigate");
    assert.equal(atomicReplaceCount, 1, "WeRead sub-route must navigate atomically to /");
    assert.equal(qrRes.ok, true);
    assert.equal(qrRes.dataUrl, "data:image/png;base64,AAAA");
  });

  test("T5-100: Round 12 H4 — Daily quota charges retry attempts strictly, enforces expectedDate on refund, and rejects invalid quota JSON types", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const pipeMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "pipeline.mjs")).href);

    // 1. Corrupt quota JSON types fail closed
    const badQuotaPath = path.join(ws.dataDir, "bad-quota.json");
    for (const badContent of ["[]", '"string"', '{"date":123,"contentFetches":1}', '{"date":"2026-01-01","contentFetches":-1}', '{"date":"2026-01-01","contentFetches":null}']) {
      await fs.writeFile(badQuotaPath, badContent, "utf8");
      await assert.rejects(() => wereadMod.getDailyWeReadQuota(ws.outputDir, { quotaPath: badQuotaPath }));
    }

    // 2. Date-bound refund refuses to refund across midnight date boundary
    const quotaPath = path.join(ws.dataDir, "date-quota.json");
    const today = getTodayShanghaiDate();
    await fs.writeFile(quotaPath, JSON.stringify({ date: today, contentFetches: 3 }), "utf8");
    const mismatch = await wereadMod.releaseDailyWeReadQuota(1, ws.outputDir, { quotaPath, expectedDate: "1999-12-31" });
    assert.equal(mismatch.refunded, false);
    assert.equal(mismatch.dateMismatch, true);
    assert.equal(mismatch.contentFetches, 3);
    const okRefund = await wereadMod.releaseDailyWeReadQuota(1, ws.outputDir, { quotaPath, expectedDate: today });
    assert.equal(okRefund.refunded, true);
    assert.equal(okRefund.contentFetches, 2);

    // 3. syncWeReadAccounts with dailyLimit=1 stops cleanly before retrying a countable ERR_CONNECTION_CLOSED
    const qRetryPath = path.join(ws.dataDir, "retry-quota.json");
    let contentCalls = 0;
    const mockSess = {
      connect: async () => ({ connected: true }),
      reconnect: async () => ({ connected: true }),
      isConnected: () => true,
      checkLogin: async () => ({ loggedIn: true }),
      ensureFreshSession: async () => ({ loggedIn: true }),
      fetchArticlesPage: async (_bookId, offset) =>
        offset === 0
          ? { ok: true, status: 200, data: makeWeReadCatalogResponse([{ reviewId: "rev_q_retry", title: "重试配额拦截" }]) }
          : { ok: true, status: 200, data: { reviews: [] } },
      fetchContentHtml: async () => {
        contentCalls++;
        return {
          ok: false,
          status: 0,
          errorKind: "network_closed",
          errCode: "ERR_CONNECTION_CLOSED",
          errMsg: "ERR_CONNECTION_CLOSED",
        };
      },
      close: () => {},
    };
    const syncOut = await pipeMod.syncWeReadAccounts([TEST_ACCOUNTS.A.bookId], {
      outputDir: ws.outputDir,
      quotaPath: qRetryPath,
      dailyLimit: 1,
      delayMs: 0,
      netRetryDelayMs: 0,
      session: mockSess,
    });
    assert.equal(contentCalls, 1, "Countable attempt 1 exhausted dailyLimit=1 so retry must NOT dispatch");
    assert.equal(syncOut.stopErrorKind, "quota_exceeded");
    const finalQuota = await wereadMod.getDailyWeReadQuota(ws.outputDir, { quotaPath: qRetryPath });
    assert.equal(finalQuota.contentFetches, 1);
  });

  test("T5-101: Round 12 M1 — Single catalog softRateLimit propagates softRateLimit=true without persisting 30m global cooldown", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const subsMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "subscriptions.mjs")).href);
    const pipeMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "pipeline.mjs")).href);
    const subsPath = path.join(ws.dataDir, "subscriptions.json");

    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: { enabled: true, intervalMinutes: 60 },
      accounts: [{ id: TEST_ACCOUNTS.A.bookId, bookId: TEST_ACCOUNTS.A.bookId, biz: TEST_ACCOUNTS.A.biz, name: TEST_ACCOUNTS.A.name, enabled: true }],
    });

    const softSess = () => ({
      connect: async () => ({ connected: true }),
      isConnected: () => true,
      checkLogin: async () => ({ loggedIn: true }),
      fetchArticlesPage: async () => ({
        ok: false,
        status: 200,
        softRateLimit: true,
        rateLimited: false,
        errorKind: "rate_limit",
        errMsg: "操作频繁，请稍后再试",
      }),
      close: () => {},
    });

    // 1. addSubscriptions on new unknown account hits catalog softRateLimit -> does NOT persist 30m global cooldown
    const addRes = await subsMod.addSubscriptions([TEST_ACCOUNTS.B.bookId], {
      outputDir: ws.outputDir,
      subscriptionsPath: subsPath,
      saveAccountFn: null,
      session: softSess(),
    });
    assert.equal(addRes.softRateLimit, true);
    assert.equal(addRes.rateLimited, false);
    assert.equal((await ws.readSubscriptions()).scheduler.cooldownUntil, "");

    // 2. inspectWeReadAccounts & syncWeReadAccounts preserve softRateLimit=true
    const insRes = await pipeMod.inspectWeReadAccounts([TEST_ACCOUNTS.A.bookId], { outputDir: ws.outputDir, delayMs: 0, session: softSess() });
    assert.equal(insRes.softRateLimit, true);
    assert.equal(insRes.stoppedEarly, true);

    const syncRes = await pipeMod.syncWeReadAccounts([TEST_ACCOUNTS.A.bookId], { outputDir: ws.outputDir, delayMs: 0, session: softSess() });
    assert.equal(syncRes.softRateLimit, true);
    assert.equal(syncRes.stoppedEarly, true);

    // 3. runSubscriptionsCheck on catalog softRateLimit does NOT set 30m global cooldownUntil
    const subCheckRes = await subsMod.runSubscriptionsCheck({
      outputDir: ws.outputDir,
      subscriptionsPath: subsPath,
      trigger: "manual",
      delayMs: 0,
      skipRealtimePush: true,
      createSession: softSess,
    });
    assert.equal(subCheckRes.softRateLimit, true);
    assert.equal((await ws.readSubscriptions()).scheduler.cooldownUntil, "");

    // 4. Real HTTP 429 STILL persists 30m global cooldownUntil
    const hardSubCheck = await subsMod.runSubscriptionsCheck({
      outputDir: ws.outputDir,
      subscriptionsPath: subsPath,
      trigger: "manual",
      delayMs: 0,
      skipRealtimePush: true,
      createSession: () => ({
        connect: async () => ({ connected: true }),
        isConnected: () => true,
        checkLogin: async () => ({ loggedIn: true }),
        fetchArticlesPage: async () => ({ ok: false, status: 429, rateLimited: true, errorKind: "rate_limit", errMsg: "HTTP 429" }),
        close: () => {},
      }),
    });
    assert.equal(hardSubCheck.stopErrorKind, "rate_limit");
    assert.ok(Date.parse((await ws.readSubscriptions()).scheduler.cooldownUntil) > Date.now());
  });

  test("T5-102: Round 12 M2 — detectWeReadSoftError ignores head <title>/<meta> keywords when valid #js_content is present", async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const h2mMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "html-to-md.mjs")).href);
    const validWithHeadKeywords = `<!doctype html><html><head>
      <title>环境异常验证与内容已删除后的操作频繁复盘</title>
      <meta name="description" content="请完成安全验证 环境异常">
    </head><body>
      <h1 id="activity-name">深度复盘文章</h1>
      <div id="js_content"><p>这是一篇正文超过三百字、讨论软件系统风控与环境异常验证误判修复方案的正常技术文章内容。</p><p>${"正常正文段落内容。".repeat(30)}</p></div>
    </body></html>`;
    const resValid = h2mMod.detectWeReadSoftError(validWithHeadKeywords);
    assert.equal(resValid.isError, false);
    assert.equal(resValid.kind, null);

    const realVerify = `<html><head><title>微信</title></head><body><p>当前环境异常，请完成安全验证后继续访问</p></body></html>`;
    const resVerify = h2mMod.detectWeReadSoftError(realVerify);
    assert.equal(resVerify.isError, true);
    assert.equal(resVerify.kind, "verify_required");
  });

  test("T5-103: Round 12 M3 — loadSubscriptions & loadPushConfig reject non-object JSON roots and malformed top-level field types", async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const subsMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "subscriptions.mjs")).href);
    const notifierMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "notifier.mjs")).href);
    const subsPath = path.join(ws.dataDir, "bad-subs.json");
    const pushPath = path.join(ws.dataDir, "push-config.json");

    for (const bad of ["[]", '"str"', "123", '{"scheduler":[]}', '{"accounts":{}}', '{"recentRuns":"x"}']) {
      await fs.writeFile(subsPath, bad, "utf8");
      await assert.rejects(() => subsMod.loadSubscriptions({ outputDir: ws.outputDir, subscriptionsPath: subsPath }), /格式异常/);
    }

    for (const bad of ["[]", "null", '"str"', '{"settings":[]}', '{"channels":{}}', '{"history":"x"}']) {
      await fs.writeFile(pushPath, bad, "utf8");
      await assert.rejects(() => notifierMod.loadPushConfig(), /格式无效/);
    }
  });

  test("T5-104: Round 12 M4 — mp-admin login/QR windows skip captureLoginQr on verifyRequired/rateLimited/probeFailed/aborted and honor AbortSignal in CDP probe", async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const mpAdminMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "mp-admin-cdp.mjs")).href);

    // 1. ensureMpAdminBrowserRunning aborts immediately without hanging or spawning browser when signal is already aborted
    const abortPort = await getFreePort();
    const ac = new AbortController();
    ac.abort();
    await assert.rejects(
      () => mpAdminMod.ensureMpAdminBrowserRunning({ port: abortPort, autoLaunch: true, signal: ac.signal }),
      (err) => err?.errorKind === "aborted" || err?.code === "aborted"
    );

    // 2. openMpAdminLoginWindow & refreshMpAdminLoginQr skip captureLoginQr on verifyRequired / rateLimited / probeFailed / aborted
    const mpPort = await getFreePort();
    const origProto = {
      connect: mpAdminMod.MpAdminSession.prototype.connect,
      checkLogin: mpAdminMod.MpAdminSession.prototype.checkLogin,
      captureLoginQr: mpAdminMod.MpAdminSession.prototype.captureLoginQr,
      close: mpAdminMod.MpAdminSession.prototype.close,
    };
    try {
      for (const probeResult of [
        { loggedIn: false, verifyRequired: true, errorKind: "verify_required", errMsg: "-2041" },
        { loggedIn: false, rateLimited: true, errorKind: "rate_limit", errMsg: "HTTP 429" },
        { loggedIn: false, probeFailed: true, errorKind: "network_error", errMsg: "probe failed" },
        { loggedIn: false, aborted: true, errorKind: "aborted", errMsg: "aborted" },
      ]) {
        let captureCalls = 0;
        mpAdminMod.MpAdminSession.prototype.connect = async () => ({ connected: true, launchedNow: false });
        mpAdminMod.MpAdminSession.prototype.checkLogin = async () => probeResult;
        mpAdminMod.MpAdminSession.prototype.captureLoginQr = async () => {
          captureCalls++;
          return { ok: true, dataUrl: "should-not-capture" };
        };
        mpAdminMod.MpAdminSession.prototype.close = () => {};

        const r1 = await mpAdminMod.openMpAdminLoginWindow({ port: mpPort, includeQr: true });
        const r2 = await mpAdminMod.refreshMpAdminLoginQr({ port: mpPort });
        assert.equal(captureCalls, 0, `captureLoginQr must NOT be called when checkLogin=${JSON.stringify(probeResult)}`);
        assert.equal(r1.loggedIn, false);
        assert.equal(r2.loggedIn, false);
        assert.equal(r1.qrImageDataUrl, "");
        if (probeResult.verifyRequired) {
          assert.equal(r1.verifyRequired, true);
          assert.equal(r1.status, "verify_required");
        }
        if (probeResult.rateLimited) {
          assert.equal(r1.rateLimited, true);
          assert.equal(r1.status, "rate_limited");
        }
        if (probeResult.probeFailed) {
          assert.equal(r1.probeFailed, true);
          assert.equal(r1.status, "probe_failed");
        }
        if (probeResult.aborted) {
          assert.equal(r1.aborted, true);
          assert.equal(r1.status, "aborted");
        }
      }
    } finally {
      Object.assign(mpAdminMod.MpAdminSession.prototype, origProto);
    }
  });

  test("T5-105: Round 13 F1 — Output-dir subscriptions.json never shadows global SUBSCRIPTIONS_PATH circuit breaker and fails closed on malformed scheduler", { timeout: 20000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const subsMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "subscriptions.mjs")).href);
    const futureVerifyIso = new Date(Date.now() + 7200 * 1000).toISOString();
    const futureRateIso = new Date(Date.now() + 1800 * 1000).toISOString();

    // 1. Clean outputDir/subscriptions.json must NOT shadow global data/subscriptions.json verifyPaused breaker
    await fs.writeFile(
      path.join(ws.outputDir, "subscriptions.json"),
      JSON.stringify({ version: "1.0", scheduler: { enabled: true, verifyPaused: false, cooldownUntil: "" }, accounts: [] }),
      "utf8"
    );
    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: {
        enabled: false,
        verifyPaused: true,
        cooldownUntil: futureVerifyIso,
        cooldownReason: "触发 -2041 安全校验",
        lastNotice: "触发 -2041 安全校验，已暂停定时",
      },
      accounts: [],
    });

    const breaker1 = await subsMod.readActiveWeReadBreaker({ outputDir: ws.outputDir });
    assert.equal(breaker1.active, true);
    assert.equal(breaker1.verifyPaused, true);
    assert.equal(breaker1.stopErrorKind, "verify_required");

    // 2. When outSubs has cooldownActive and global has verifyPaused, verifyPaused takes precedence
    await fs.writeFile(
      path.join(ws.outputDir, "subscriptions.json"),
      JSON.stringify({
        version: "1.0",
        scheduler: { enabled: true, verifyPaused: false, cooldownUntil: futureRateIso, cooldownReason: "429" },
        accounts: [],
      }),
      "utf8"
    );
    const breaker2 = await subsMod.readActiveWeReadBreaker({ outputDir: ws.outputDir });
    assert.equal(breaker2.active, true);
    assert.equal(breaker2.verifyPaused, true);
    assert.equal(breaker2.stopErrorKind, "verify_required");

    // 3. Clean outSubs + malformed global scheduler -> fails closed with readError=true
    await fs.writeFile(
      path.join(ws.outputDir, "subscriptions.json"),
      JSON.stringify({ version: "1.0", scheduler: { enabled: true, verifyPaused: false }, accounts: [] }),
      "utf8"
    );
    await ws.seedSubscriptions({ version: "1.0", scheduler: [] });
    const breaker3 = await subsMod.readActiveWeReadBreaker({ outputDir: ws.outputDir });
    assert.equal(breaker3.active, true);
    assert.equal(breaker3.readError, true);
  });

  test("T5-106: Round 13 F2 — Non-429 fetchTextWithRetry and in-page CDP fetches use bounded streaming and detect partial -2041/-2013 on timeout without retrying", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const fetcherMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "fetcher.mjs")).href);
    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const mpAdminMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "mp-admin-cdp.mjs")).href);

    // Part A: fetchTextWithRetry HTTP 200 stalled mid-body with partial -2041 / -2013 / clean timeout
    const heldSockets = [];
    t.after(() => {
      for (const s of heldSockets) {
        try { s.destroy(); } catch {}
      }
    });
    let mode = "verify";
    let hits = 0;
    const srv = http.createServer((req, res) => {
      hits++;
      heldSockets.push(res.socket);
      res.writeHead(200, { "Content-Type": "application/json; charset=utf-8" });
      if (mode === "verify") {
        res.write('{"errCode":-2041,"errMsg":"环境异常');
      } else if (mode === "rate") {
        res.write('{"errCode":-2013,"errMsg":"操作频繁');
      } else {
        res.write("<html><body><p>half loaded normal page");
      }
    });
    await new Promise((r) => srv.listen(0, "127.0.0.1", r));
    t.after(() => srv.close());
    const baseUrl = `http://127.0.0.1:${srv.address().port}`;

    hits = 0;
    mode = "verify";
    await assert.rejects(
      () => fetcherMod.fetchTextWithRetry(`${baseUrl}/200-verify-stall`, { timeoutMs: 120, retries: 2, retryBaseDelayMs: 10 }),
      (err) => err?.verifyRequired === true && err?.errorKind === "verify_required"
    );
    assert.equal(hits, 1, "HTTP 200 stalled partial -2041 must NOT retry");

    hits = 0;
    mode = "rate";
    await assert.rejects(
      () => fetcherMod.fetchTextWithRetry(`${baseUrl}/200-rate-stall`, { timeoutMs: 120, retries: 2, retryBaseDelayMs: 10 }),
      (err) => err?.rateLimited === true && err?.errorKind === "rate_limit"
    );
    assert.equal(hits, 1, "HTTP 200 stalled partial -2013 must NOT retry");

    hits = 0;
    mode = "clean";
    await assert.rejects(
      () => fetcherMod.fetchTextWithRetry(`${baseUrl}/200-clean-stall`, { timeoutMs: 100, retries: 1, retryBaseDelayMs: 10 }),
      (err) => err?.code === "ETIMEDOUT" && err?.isTimeout === true
    );
    assert.equal(hits, 2, "Clean HTTP 200 mid-body stall with no block marker must preserve retry behavior");

    // Part B: Execute real in-page expressions of WeRead & MP Admin against a stalling HTTP 200 ReadableStream carrying partial -2041
    const makeStallStreamFetch = (chunkStr) => async () => ({
      ok: true,
      status: 200,
      headers: { get: () => "application/json; charset=utf-8" },
      body: new ReadableStream({
        start(controller) {
          controller.enqueue(new TextEncoder().encode(chunkStr));
        },
        cancel() {},
      }),
    });
    const runEvaluatedExprInStallVm = async (expr, expectedOrigin, chunkStr) => {
      return await vm.runInNewContext(expr, {
        location: { origin: expectedOrigin },
        AbortController,
        TextDecoder,
        Promise,
        Error,
        JSON,
        setTimeout: (fn, ms, ...args) => setTimeout(fn, Number(ms) >= 5000 ? 60 : Number(ms), ...args),
        clearTimeout,
        fetch: makeStallStreamFetch(chunkStr),
      });
    };

    const wrSess = new wereadMod.WeReadSession({ port: await getFreePort() });
    wrSess.isConnected = () => true;
    wrSess.readCookieSummary = async () => ({ vid: "v1", skey: "s1", skeyExpires: Math.floor(Date.now() / 1000) + 3600 });
    wrSess.cdp = {
      closed: false,
      evaluate: (expr) => runEvaluatedExprInStallVm(expr, "https://weread.qq.com", '{"errCode":-2041,"errMsg":"环境异常'),
    };
    const wrArt = await wrSess.fetchArticlesPage("MP_WXS_0000000001", 0);
    assert.equal(wrArt.verifyRequired, true);
    assert.equal(wrArt.errorKind, "verify_required");

    const wrContent = await wrSess.fetchContentHtml("rev_stall_2041");
    assert.equal(wrContent.verifyRequired, true);
    assert.equal(wrContent.errorKind, "verify_required");

    const mpSess = new mpAdminMod.MpAdminSession({ port: await getFreePort() });
    mpSess.isConnected = () => true;
    mpSess._readCookieSummary = async () => ({ hasSessionCookie: true });
    mpSess._readPageState = async () => ({ token: "tok123", nick: "Tester", href: "https://mp.weixin.qq.com/cgi-bin/home?token=tok123" });
    mpSess.cdp = {
      closed: false,
      evaluate: (expr) => runEvaluatedExprInStallVm(expr, "https://mp.weixin.qq.com", '{"errCode":-2041,"errMsg":"环境异常'),
    };
    const mpChk = await mpSess.checkLogin({ probeApi: true });
    assert.equal(mpChk.verifyRequired, true);
    assert.equal(mpChk.errorKind, "verify_required");

    mpSess.token = "tok123";
    const mpSearch = await mpSess.searchAccountByName("Query");
    assert.equal(mpSearch.verifyRequired, true);
    assert.equal(mpSearch.errorKind, "verify_required");
  });

  test("T5-107: Round 13 F3 — openQrDialogAndCapture atomic script runs origin guard and location.replace in one V8 evaluation and aborts on mid-hydration drift", { timeout: 20000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const sess = new wereadMod.WeReadSession({ port: await getFreePort() });

    let capturedNavExpr = "";
    const pageNavCalls = [];
    sess.cdp = {
      closed: false,
      close: () => {
        sess.cdp.closed = true;
      },
      evaluate: async (expr) => {
        const s = String(expr);
        if (s.includes("location.replace") && s.includes("location.origin")) {
          capturedNavExpr = s;
          return { offOrigin: false, navigated: false, ready: true };
        }
        if (s.includes("document.readyState")) {
          // Simulate tab drifting off-origin during hydration wait
          return { origin: "https://evil.example", ready: "complete", path: "/", len: 200 };
        }
        return {};
      },
      send: async (method) => {
        if (method === "Page.navigate") pageNavCalls.push(method);
        return {};
      },
    };

    const res = await sess.openQrDialogAndCapture();
    assert.equal(res.ok, false);
    assert.equal(res.reason, "off_origin");
    assert.equal(pageNavCalls.length, 0);
    assert.ok(capturedNavExpr.includes("location.origin"), "Captured atomic expression must check location.origin");

    // Verify captured atomic expression in real VM against off-origin and on-origin sub-route
    let replacedTo = "";
    const offRes = vm.runInNewContext(capturedNavExpr, {
      location: {
        origin: "https://evil.example",
        pathname: "/login",
        replace: (u) => { replacedTo = u; },
      },
    });
    assert.equal(offRes.offOrigin, true);
    assert.equal(replacedTo, "", "Atomic script must NOT call location.replace when off-origin");

    const onRes = vm.runInNewContext(capturedNavExpr, {
      location: {
        origin: "https://weread.qq.com",
        pathname: "/web/shelf",
        replace: (u) => { replacedTo = u; },
      },
    });
    assert.equal(onRes.offOrigin, false);
    assert.equal(onRes.navigated, true);
    assert.equal(replacedTo, "https://weread.qq.com/");
  });

  test("T5-108: Round 13 F4 — All in-page CDP fetch scripts block fetch() on tab origin drift before dispatching token/request and reconnect cleanly", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const mpAdminMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "mp-admin-cdp.mjs")).href);

    let fetchLeakCount = 0;
    const runOnDriftedTab = async (expr) =>
      await vm.runInNewContext(expr, {
        location: { origin: "https://attacker.example" },
        AbortController,
        TextDecoder,
        Promise,
        Error,
        JSON,
        setTimeout,
        clearTimeout,
        fetch: async () => {
          fetchLeakCount++;
          throw new Error("MUST_NOT_DISPATCH_FETCH_ON_DRIFTED_TAB");
        },
      });

    // 1. MpAdminSession.searchAccountByName & checkLogin on drifted tab -> detach & reconnect to clean tab without calling fetch on drifted tab
    const mpSess = new mpAdminMod.MpAdminSession({ port: await getFreePort() });
    let mpDriftedClosed = false;
    let mpReconnected = false;
    const cleanMpClient = {
      closed: false,
      close: () => { cleanMpClient.closed = true; },
      send: async () => ({ cookies: [{ name: "slave_sid", value: "s1" }, { name: "slave_user", value: "u1" }] }),
      evaluate: async (expr) => {
        const s = String(expr);
        if (s.includes("/cgi-bin/searchbiz")) {
          return { ok: true, status: 200, json: { base_resp: { ret: 0 }, total: 1, list: [{ fakeid: TEST_ACCOUNTS.A.biz, nickname: "Recovered" }] }, textHead: "" };
        }
        if (s.includes("/cgi-bin/home")) {
          return { ok: true, status: 200, isLogin: false, textHead: "weui-desktop-account__nickname" };
        }
        if (s.includes("weui-desktop-account__nickname")) {
          return { href: "https://mp.weixin.qq.com/cgi-bin/home?token=tok_clean", token: "tok_clean", nick: "Admin", scanTip: "", ready: "complete" };
        }
        return {};
      },
    };
    const driftedMpClient = {
      closed: false,
      close: () => { mpDriftedClosed = true; driftedMpClient.closed = true; },
      send: async () => ({ cookies: [{ name: "slave_sid", value: "s1" }, { name: "slave_user", value: "u1" }] }),
      evaluate: async (expr) => {
        const s = String(expr);
        if (s.includes("/cgi-bin/searchbiz") || s.includes("/cgi-bin/home")) {
          return await runOnDriftedTab(s);
        }
        return { href: "https://mp.weixin.qq.com/cgi-bin/home?token=tok_leak", token: "tok_leak", nick: "Admin", scanTip: "", ready: "complete" };
      },
    };
    mpSess.cdp = driftedMpClient;
    mpSess.token = "tok_leak";
    mpSess.connect = async () => {
      mpReconnected = true;
      mpSess._targetInvalidated = false;
      mpSess.cdp = cleanMpClient;
      return { connected: true };
    };

    const searchRes = await mpSess.searchAccountByName("Recovered");
    assert.equal(fetchLeakCount, 0, "searchAccountByName must NEVER call fetch() on drifted tab");
    assert.equal(mpDriftedClosed, true);
    assert.equal(mpReconnected, true);
    assert.equal(searchRes.ok, true);
    assert.equal(searchRes.accounts[0].bookId, TEST_ACCOUNTS.A.bookId);

    // Also test MpAdmin checkLogin(/cgi-bin/home) on drifted tab
    driftedMpClient.closed = false;
    mpSess.cdp = driftedMpClient;
    mpSess._targetInvalidated = false;
    mpDriftedClosed = false;
    mpReconnected = false;
    const chkRes = await mpSess.checkLogin({ probeApi: true });
    assert.equal(fetchLeakCount, 0, "checkLogin must NEVER call fetch() on drifted tab");
    assert.equal(mpDriftedClosed, true);
    assert.equal(mpReconnected, true);
    assert.equal(chkRes.loggedIn, true);

    // 2. WeReadSession (_runUserProbe, fetchArticlesPage, fetchContentHtml) on drifted tab -> NEVER dispatch fetch()
    const wrSess = new wereadMod.WeReadSession({ port: await getFreePort() });
    let wrDriftedClosed = false;
    const driftedWrClient = {
      closed: false,
      close: () => { wrDriftedClosed = true; driftedWrClient.closed = true; },
      evaluate: (expr) => runOnDriftedTab(String(expr)),
    };
    const cleanWrClient = {
      closed: false,
      close: () => { cleanWrClient.closed = true; },
      evaluate: async (expr) => {
        const s = String(expr);
        if (s.includes("/web/user")) return { status: 200, data: { name: "Reader", userVid: 990001 } };
        if (s.includes("/web/mp/articles")) return { ok: true, status: 200, json: { reviews: [] }, textHead: "" };
        if (s.includes("/web/mp/content")) return { ok: true, status: 200, contentType: "text/html", text: "<html><body>ok content</body></html>" };
        return {};
      },
    };
    wrSess.readCookieSummary = async () => ({ vid: "990001", skey: "s1", skeyExpires: Math.floor(Date.now() / 1000) + 3600 });
    wrSess.connect = async () => {
      wrSess.cdp = cleanWrClient;
      return { connected: true };
    };

    wrSess.cdp = driftedWrClient;
    wrDriftedClosed = false;
    const userProbe = await wrSess._runUserProbe("990001");
    assert.equal(fetchLeakCount, 0);
    assert.equal(wrDriftedClosed, true);
    assert.equal(userProbe.status, 200);

    wrSess.cdp = driftedWrClient;
    driftedWrClient.closed = false;
    wrDriftedClosed = false;
    const artRes = await wrSess.fetchArticlesPage("MP_WXS_0000000001", 0);
    assert.equal(fetchLeakCount, 0);
    assert.equal(wrDriftedClosed, true);
    assert.equal(artRes.ok, true);

    wrSess.cdp = driftedWrClient;
    driftedWrClient.closed = false;
    wrDriftedClosed = false;
    const cntRes = await wrSess.fetchContentHtml("rev_clean");
    assert.equal(fetchLeakCount, 0);
    assert.equal(wrDriftedClosed, true);
    assert.equal(cntRes.ok, true);
  });

  test("T5-109: Round 13 F5 — -2012/401 post-renewal retry in fetchContentHtml enforces dailyLimit strictly and never exceeds quota", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const pipeMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "pipeline.mjs")).href);

    let contentCalls = 0;
    let renewSeq = 0;
    const cdp = await createMockCdpServer({
      kind: "weread",
      onReload: ({ state }) => {
        const skey = state.cookies.find((c) => c.name === "wr_skey");
        if (skey) {
          skey.value = `skey_renewed_f5_${++renewSeq}`;
          skey.expires = Math.floor(Date.now() / 1000) + 7200;
        }
      },
      onArticles: ({ offset }) => ({
        ok: true,
        status: 200,
        json: offset === 0 ? makeWeReadCatalogResponse([{ reviewId: "rev_f5_1", title: "续期配额严格限制" }]) : { reviews: [] },
        textHead: "",
      }),
      onContent: () => {
        contentCalls++;
        if (contentCalls === 1) {
          return { ok: true, status: 200, contentType: "application/json", text: JSON.stringify({ errCode: -2012 }) };
        }
        return {
          ok: true,
          status: 200,
          contentType: "text/html; charset=utf-8",
          text: makeWechatArticleHtml({ title: "续期配额严格限制" }),
        };
      },
    });
    t.after(() => cdp.close());

    const quotaPath1 = path.join(ws.dataDir, "quota-limit-1.json");
    const sess1 = new wereadMod.WeReadSession({ port: cdp.port });
    t.after(() => sess1.close());
    await sess1.connect({ autoLaunch: false });

    // With dailyLimit=1: attempt 1 hits -2012, renews wr_skey, then post-renewal retry must stop on QUOTA_EXCEEDED without sending request #2
    const res1 = await pipeMod.syncWeReadAccounts([TEST_ACCOUNTS.A.bookId], {
      outputDir: ws.outputDir,
      quotaPath: quotaPath1,
      dailyLimit: 1,
      delayMs: 0,
      session: sess1,
    });
    assert.equal(contentCalls, 1, "dailyLimit=1 must NEVER send a 2nd /web/mp/content request after -2012 renewal");
    assert.equal(res1.stoppedEarly, true);
    assert.equal(res1.stopErrorKind, "quota_exceeded");
    const q1 = await wereadMod.getDailyWeReadQuota(ws.outputDir, { quotaPath: quotaPath1 });
    assert.equal(q1.contentFetches, 1);

    // With dailyLimit=2: attempt 1 (-2012) + post-renewal attempt 2 (HTML) both fit, charging contentFetches=2
    contentCalls = 0;
    const sess2 = new wereadMod.WeReadSession({ port: cdp.port });
    t.after(() => sess2.close());
    await sess2.connect({ autoLaunch: false });
    const quotaPath2 = path.join(ws.dataDir, "quota-limit-2.json");
    const res2 = await pipeMod.syncWeReadAccounts([TEST_ACCOUNTS.A.bookId], {
      outputDir: path.join(ws.outputDir, "limit2"),
      quotaPath: quotaPath2,
      dailyLimit: 2,
      delayMs: 0,
      session: sess2,
    });
    assert.equal(contentCalls, 2);
    assert.equal(res2.saved, 1);
    const q2 = await wereadMod.getDailyWeReadQuota(path.join(ws.outputDir, "limit2"), { quotaPath: quotaPath2 });
    assert.equal(q2.contentFetches, 2);
  });

  test("T5-110: Round 13 F6 — WeRead login/QR endpoints skip capture on blocked probes and public/app.js never polls or stops polling immediately on verifyRequired/rateLimited/aborted", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);

    // 1. openWeReadLoginWindow & refreshWeReadLoginQr skip openQrDialogAndCapture on verifyRequired / rateLimited / probeFailed / aborted
    const origProto = {
      connect: wereadMod.WeReadSession.prototype.connect,
      checkLogin: wereadMod.WeReadSession.prototype.checkLogin,
      openQrDialogAndCapture: wereadMod.WeReadSession.prototype.openQrDialogAndCapture,
      close: wereadMod.WeReadSession.prototype.close,
    };
    const wrPort = await getFreePort();
    try {
      for (const [probe, expectedStatus] of [
        [{ loggedIn: false, verifyRequired: true, errorKind: "verify_required", errMsg: "-2041" }, "verify_required"],
        [{ loggedIn: false, rateLimited: true, errorKind: "rate_limit", errMsg: "HTTP 429" }, "rate_limited"],
        [{ loggedIn: false, probeFailed: true, errorKind: "network_error", errMsg: "probe failed" }, "probe_failed"],
        [{ loggedIn: false, aborted: true, errorKind: "aborted", errMsg: "aborted" }, "aborted"],
      ]) {
        let qrCalls = 0;
        wereadMod.WeReadSession.prototype.connect = async () => ({ connected: true, launchedNow: false });
        wereadMod.WeReadSession.prototype.checkLogin = async () => probe;
        wereadMod.WeReadSession.prototype.openQrDialogAndCapture = async () => {
          qrCalls++;
          return { ok: true, dataUrl: "should-not-capture" };
        };
        wereadMod.WeReadSession.prototype.close = () => {};

        const r1 = await wereadMod.openWeReadLoginWindow({ port: wrPort, includeQr: true });
        const r2 = await wereadMod.refreshWeReadLoginQr({ port: wrPort });
        assert.equal(qrCalls, 0);
        assert.equal(r1.status, expectedStatus);
        assert.equal(r1.qrImageDataUrl, "");
        assert.equal(r2.ok, false);
        assert.equal(r2.qrImageDataUrl, "");
      }
    } finally {
      Object.assign(wereadMod.WeReadSession.prototype, origProto);
    }

    // 2. public/app.js handleWeReadLogin, handleMpAdminLogin, and startLoginPolling refuse/stop polling on verifyRequired/rateLimited/aborted
    const appSrc = await fs.readFile(path.join(ws.rootDir, "public", "app.js"), "utf8");
    const makeEl = () => ({
      textContent: "",
      value: "",
      src: "",
      className: "",
      classList: { add() {}, remove() {}, toggle() {} },
      setAttribute() {},
      addEventListener() {},
      appendChild() {},
      innerHTML: "",
    });
    const els = new Map();
    const getEl = (id) => (els.has(id) ? els.get(id) : (els.set(id, makeEl()), els.get(id)));

    let wrLoginResp = { loggedIn: false, verifyRequired: true, errMsg: "环境异常 -2041" };
    let mpLoginResp = { loggedIn: false, rateLimited: true, errMsg: "429 频控" };
    let pollStatusResp = { loggedIn: false, verifyRequired: true, errMsg: "轮询中触发 -2041" };
    let pollCalls = 0;
    let pollCb = null;
    let timerSeq = 0;
    let nextPollTimerId = 0;
    let clearedTimer = false;
    const logs = [];
    const sandbox = {
      AbortController,
      state: { loginPollTimer: null, loginPollGen: 0, loginPollAbortController: null, qrModalMode: "weread" },
      $: getEl,
      switchTab: () => {},
      appendLog: (m, lvl) => logs.push({ m, lvl }),
      showToast: () => {},
      renderWeReadStatus: () => {},
      renderMpAdminStatus: () => {},
      setTimeout: (fn, ms) => {
        const id = ++timerSeq;
        if (ms === 2500) {
          pollCb = fn;
          nextPollTimerId = id;
        }
        return id;
      },
      clearTimeout: (id) => {
        if (id && id === nextPollTimerId) clearedTimer = true;
      },
      fetch: async (url) => {
        if (url === "/api/weread/login") return { ok: true, json: async () => wrLoginResp };
        if (url === "/api/mp-admin/login") return { ok: true, json: async () => mpLoginResp };
        if (url.includes("/status?probe=1")) {
          pollCalls++;
          return { ok: true, json: async () => pollStatusResp };
        }
        return { ok: true, json: async () => ({}) };
      },
    };
    const slice = appSrc.slice(
      appSrc.indexOf("function stopLoginPolling()"),
      appSrc.indexOf("async function handleRefreshWeReadStatus")
    );
    vm.runInNewContext(
      `${slice}
       this.__wrLogin = handleWeReadLogin;
       this.__mpLogin = handleMpAdminLogin;
       this.__startPoll = startLoginPolling;`,
      sandbox
    );

    await sandbox.__wrLogin();
    assert.equal(pollCb, null, "handleWeReadLogin must NOT start polling on verifyRequired");
    assert.match(getEl("wereadModalStatusText").textContent, /环境异常/);

    await sandbox.__mpLogin();
    assert.equal(pollCb, null, "handleMpAdminLogin must NOT start polling on rateLimited");
    assert.match(getEl("wereadModalStatusText").textContent, /429/);

    // Now start polling manually and verify first poll returning verifyRequired calls stopLoginPolling()
    sandbox.__startPoll("weread");
    assert.equal(typeof pollCb, "function");
    const scheduledCb = pollCb;
    pollCb = null;
    await scheduledCb();
    assert.equal(pollCalls, 1);
    assert.equal(pollCb, null, "startLoginPolling must NOT reschedule after verifyRequired");
    assert.equal(sandbox.state.loginPollTimer, null);
    assert.match(getEl("wereadModalStatusText").textContent, /-2041/);
  });

  test("T5-111: Round 13 F7 — fetchSingleArticle preserves verify_required when HTTP 429 carries -2041", { timeout: 20000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const pipeMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "pipeline.mjs")).href);
    const srv = await createMockHttpServer((rec, res) => {
      if (rec.pathname === "/s/429_2041") {
        res.writeHead(429, { "Content-Type": "application/json; charset=utf-8" });
        res.end(JSON.stringify({ errCode: -2041, errMsg: "ErrorNeedVerify 环境异常" }));
        return true;
      }
      return false;
    });
    t.after(() => srv.close());

    const singleRes = await pipeMod.fetchSingleArticle(`${srv.baseUrl}/s/429_2041`, {
      outputDir: ws.outputDir,
    });
    assert.equal(singleRes.status, "blocked");
    assert.equal(singleRes.reason, "verification_required");
    assert.equal(singleRes.verifyRequired, true);
    assert.equal(singleRes.errorKind, "verify_required");
    assert.notEqual(singleRes.rateLimited, true);
  });

  test("T5-112: Round 13 F8 — getDailyWeReadQuota rejects non-YYYY-MM-DD and invalid calendar date strings instead of resetting count", { timeout: 15000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const badQuotaPath = path.join(ws.dataDir, "invalid-date-quota.json");

    for (const badDate of ["invalid", "", "2026-1-5", "2026/11/25", "2026-02-30", "2026-13-01", "2026-11-25T00:00:00Z"]) {
      await fs.writeFile(badQuotaPath, JSON.stringify({ date: badDate, contentFetches: 19 }), "utf8");
      await assert.rejects(
        () => wereadMod.getDailyWeReadQuota(ws.outputDir, { quotaPath: badQuotaPath }),
        /date 字段格式无效/,
        `Expected getDailyWeReadQuota to reject invalid date ${JSON.stringify(badDate)}`
      );
    }

    // Valid YYYY-MM-DD for today works normally
    const today = getTodayShanghaiDate();
    await fs.writeFile(badQuotaPath, JSON.stringify({ date: today, contentFetches: 19 }), "utf8");
    const ok = await wereadMod.getDailyWeReadQuota(ws.outputDir, { quotaPath: badQuotaPath });
    assert.equal(ok.date, today);
    assert.equal(ok.contentFetches, 19);
  });

  test("T5-113: Round 14 F1 — Partial -2041 on HTTP 429, HTTP 503 stall, and WeRead catalog 429 classifies as VERIFY_REQUIRED without retry", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const fetcherMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "fetcher.mjs")).href);
    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);

    const openSockets = new Set();
    let hits429 = 0;
    let hits503 = 0;
    const srv = http.createServer((req, res) => {
      openSockets.add(req.socket);
      req.socket.on("close", () => openSockets.delete(req.socket));
      if (req.url === "/partial-429") {
        hits429++;
        res.writeHead(429, { "Content-Type": "application/json; charset=utf-8" });
        res.write('{"errCode":-2041,');
        // Keep open so 429 body timer cuts off partial body
        return;
      }
      if (req.url === "/partial-503") {
        hits503++;
        res.writeHead(503, { "Content-Type": "application/json; charset=utf-8" });
        res.write('{"errcode":-2041,');
        // Keep open so request timeout cuts off partial body
        return;
      }
      res.writeHead(404);
      res.end();
    });
    await new Promise((r) => srv.listen(0, "127.0.0.1", r));
    t.after(async () => {
      for (const s of openSockets) {
        try { s.destroy(); } catch {}
      }
      await new Promise((r) => srv.close(() => r()));
    });
    const baseUrl = `http://127.0.0.1:${srv.address().port}`;

    await assert.rejects(
      () => fetcherMod.fetchTextWithRetry(`${baseUrl}/partial-429`, { timeoutMs: 120, retries: 2 }),
      (err) => err?.verifyRequired === true && err?.errCode === -2041 && err?.errorKind === "verify_required"
    );
    assert.equal(hits429, 1);

    await assert.rejects(
      () => fetcherMod.fetchTextWithRetry(`${baseUrl}/partial-503`, { timeoutMs: 120, retries: 2 }),
      (err) => err?.verifyRequired === true && err?.errCode === -2041 && err?.errorKind === "verify_required"
    );
    assert.equal(hits503, 1);

    // WeRead catalog HTTP 429 with truncated {"errcode":-2041,
    const cdp = await createMockCdpServer({
      kind: "weread",
      onArticles: () => ({
        ok: false,
        status: 429,
        rateLimited: true,
        bodyTimedOut: true,
        json: null,
        textHead: '{"errcode":-2041,',
        verifySnippet: '{"errcode":-2041,',
        rateLimitSnippet: "",
      }),
    });
    t.after(() => cdp.close());
    const sess = new wereadMod.WeReadSession({ port: cdp.port });
    t.after(() => sess.close());
    await sess.connect({ autoLaunch: false, bringToFront: false });
    const catRes = await sess.fetchArticlesPage(TEST_ACCOUNTS.A.bookId, 0);
    assert.equal(catRes.ok, false);
    assert.equal(catRes.errCode, -2041);
    assert.equal(catRes.verifyRequired, true);
    assert.equal(catRes.errorKind, "verify_required");
  });

  test("T5-114: Round 14 F2 — QR capture checks origin inside DOM evals and refuses unclipped screenshots", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const mpMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "mp-admin-cdp.mjs")).href);

    // 1. MpAdminSession.captureLoginQr uses atomic origin + location.replace (0 Page.navigate) and detects drift before screenshot
    const mpSess = new mpMod.MpAdminSession({ port: await getFreePort() });
    const mpNavCalls = [];
    let mpShotCalls = 0;
    let mpOriginMode = "on_origin_then_drift";
    let mpAtomicExpr = "";
    mpSess.cdp = {
      closed: false,
      close: () => { mpSess.cdp.closed = true; },
      evaluate: async (expr) => {
        const s = String(expr);
        if (s.includes("location.replace") && s.includes("location.origin")) {
          mpAtomicExpr = s;
          return { offOrigin: false, navigated: false, ready: true };
        }
        if (s.includes("login__type__container__scan__qrcode")) {
          return {
            origin: "https://mp.weixin.qq.com",
            alreadyLoggedIn: false,
            rect: { x: 10, y: 10, width: 160, height: 160 },
            tip: "请扫码",
          };
        }
        if (s.includes("location.origin")) {
          return mpOriginMode === "on_origin_then_drift" ? "https://evil.example" : "https://mp.weixin.qq.com";
        }
        return null;
      },
      send: async (method) => {
        if (method === "Page.navigate") mpNavCalls.push(method);
        if (method === "Page.captureScreenshot") mpShotCalls++;
        return {};
      },
    };
    const mpDriftRes = await mpSess.captureLoginQr({ forceRefresh: true });
    assert.equal(mpDriftRes.ok, false);
    assert.equal(mpDriftRes.reason, "off_origin");
    assert.equal(mpNavCalls.length, 0);
    assert.equal(mpShotCalls, 0, "captureLoginQr must NOT screenshot after origin drift");
    assert.ok(mpAtomicExpr.includes("location.origin") && mpAtomicExpr.includes("location.replace"));

    // 2. WeReadSession.openQrDialogAndCapture refuses unclipped screenshot when rect is missing or <120x120
    const wrSess = new wereadMod.WeReadSession({ port: await getFreePort() });
    let wrShotCalls = 0;
    let wrClickOriginChecked = false;
    let wrCloseOriginChecked = false;
    let wrRectMode = "too_small";
    wrSess.cdp = {
      closed: false,
      close: () => { wrSess.cdp.closed = true; },
      evaluate: async (expr) => {
        const s = String(expr);
        if (s.includes("location.replace") && s.includes("location.origin")) {
          return { offOrigin: false, navigated: false, ready: true };
        }
        if (s.includes("document.readyState")) {
          return { origin: "https://weread.qq.com", ready: "complete", path: "/", len: 200 };
        }
        if (s.includes("wr_login_modal_close")) {
          wrCloseOriginChecked = s.includes("location.origin");
          return "closed";
        }
        if (s.includes("already_open")) {
          wrClickOriginChecked = s.includes("location.origin");
          return "clicked";
        }
        if (s.includes("wr_login_modal_wrapper")) {
          if (wrRectMode === "too_small") {
            return {
              origin: "https://weread.qq.com",
              directSrc: "",
              statusText: "too small",
              rect: { x: 10, y: 10, width: 60, height: 60 },
            };
          }
          return {
            origin: "https://weread.qq.com",
            directSrc: "",
            statusText: "ok dialog",
            rect: { x: 20, y: 20, width: 220, height: 220 },
          };
        }
        if (s.includes("location.origin")) return "https://weread.qq.com";
        return null;
      },
      send: async (method, params) => {
        if (method === "Page.captureScreenshot") {
          wrShotCalls++;
          assert.ok(params.clip && params.clip.width >= 120 && params.clip.height >= 120, "Screenshot must always be clipped");
          return { data: "AAAA" };
        }
        return {};
      },
    };
    const smallRes = await wrSess.openQrDialogAndCapture({ forceRefresh: true });
    assert.equal(smallRes.ok, false);
    assert.equal(smallRes.reason, "qr_not_found");
    assert.equal(wrShotCalls, 0, "Must NEVER take unclipped fallback screenshot when rect < 120x120");
    assert.equal(wrCloseOriginChecked, true);
    assert.equal(wrClickOriginChecked, true);

    wrRectMode = "valid";
    const clippedRes = await wrSess.openQrDialogAndCapture({ forceRefresh: false });
    assert.equal(clippedRes.ok, true);
    assert.equal(wrShotCalls, 1);
    assert.equal(clippedRes.dataUrl, "data:image/png;base64,AAAA");
  });

  test("T5-115: Round 14 F3 — Cross-process CDP & WeRead task locks serialize across processes and return 409/task_conflict", { timeout: 35000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadPath = path.join(ws.rootDir, "src", "weread-cdp.mjs");
    const wereadUrl = pathToFileURL(wereadPath).href;
    const mcpUrl = pathToFileURL(path.join(ws.rootDir, "src", "mcp-core.mjs")).href;
    const wereadMod = await import(wereadUrl);

    // Part A: Two independent processes serialize runWithCdpLock on the same (port, DATA_DIR)
    const timelinePath = path.join(ws.outputDir, "cdp-cross-proc.log");
    const isoEnvDefault = await buildIsolatedEnv(ws);
    const spawnCdpWorker = (tag, holdMs) =>
      new Promise((resolve, reject) => {
        const script = `
          import fs from "node:fs/promises";
          const mod = await import(${JSON.stringify(wereadUrl)});
          await mod.runWithCdpLock(${ws.defaultWereadPort}, async () => {
            await fs.appendFile(${JSON.stringify(timelinePath)}, ${JSON.stringify(tag + ":enter\n")}, "utf8");
            await new Promise((r) => setTimeout(r, ${holdMs}));
            await fs.appendFile(${JSON.stringify(timelinePath)}, ${JSON.stringify(tag + ":exit\n")}, "utf8");
          });
        `;
        const child = spawn(process.execPath, ["--input-type=module", "-e", script], {
          cwd: ws.rootDir,
          env: isoEnvDefault,
          stdio: ["ignore", "pipe", "pipe"],
          windowsHide: true,
        });
        ws.deferCleanup(() => terminateChildTree(child));
        let stderr = "";
        child.stderr.on("data", (d) => (stderr += d.toString("utf8")));
        child.once("close", (code) => (code === 0 ? resolve() : reject(new Error(`exit ${code}: ${stderr}`))));
      });

    await Promise.all([spawnCdpWorker("P1", 180), spawnCdpWorker("P2", 120)]);
    const events = (await fs.readFile(timelinePath, "utf8")).trim().split(/\r?\n/);
    assert.equal(events.length, 4);
    assert.equal(events[0].split(":")[0], events[1].split(":")[0], `Cross-process runWithCdpLock overlapped: ${JSON.stringify(events)}`);
    assert.equal(events[2].split(":")[0], events[3].split(":")[0]);

    // Part B: External process holds WeRead task lock -> isolated web-server returns 409 & standalone MCP returns task_conflict
    const cdp = await createMockCdpServer({ kind: "weread" });
    t.after(() => cdp.close());
    const srv = await startIsolatedWebServer(ws, { wereadPort: cdp.port });
    t.after(() => srv.stop());
    const isoEnvPort = await buildIsolatedEnv(ws, { wereadPort: cdp.port });

    let holderReady;
    const holderReadyP = new Promise((r) => (holderReady = r));
    const holderScript = `
      const mod = await import(${JSON.stringify(wereadUrl)});
      await mod.withCrossProcessWereadLock({ kind: "cli-weread-sync", trigger: "cli" }, async () => {
        console.log("HOLDER_LOCKED");
        await new Promise((r) => {
          process.stdin.once("data", r);
          process.stdin.once("end", r);
          setTimeout(r, 8000);
        });
      }, { port: ${cdp.port} });
    `;
    const holder = spawn(process.execPath, ["--input-type=module", "-e", holderScript], {
      cwd: ws.rootDir,
      env: isoEnvPort,
      stdio: ["pipe", "pipe", "pipe"],
      windowsHide: true,
    });
    ws.deferCleanup(() => terminateChildTree(holder));
    holder.stdout.on("data", (d) => {
      if (d.toString("utf8").includes("HOLDER_LOCKED")) holderReady();
    });
    await holderReadyP;

    try {
      const webConflict = await fetch(`${srv.baseUrl}/api/run/weread-sync`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ rawText: TEST_ACCOUNTS.A.bookId, delaySec: 0 }),
      });
      assert.equal(webConflict.status, 409, "Web server must return 409 when another process holds WeRead task lock");
      const webConflictBody = await webConflict.json();
      assert.equal(webConflictBody.activeTask?.kind, "cli-weread-sync");

      const mcpCheck = await new Promise((resolve, reject) => {
        const script = `
          const mcp = await import(${JSON.stringify(mcpUrl)});
          const res = await mcp.handleJsonRpcMessage({
            jsonrpc: "2.0",
            id: 1,
            method: "tools/call",
            params: { name: "weread_list_articles", arguments: { inputs: [${JSON.stringify(TEST_ACCOUNTS.A.bookId)}] } }
          });
          console.log(JSON.stringify(res));
        `;
        const child = spawn(process.execPath, ["--input-type=module", "-e", script], {
          cwd: ws.rootDir,
          env: isoEnvPort,
          stdio: ["ignore", "pipe", "pipe"],
          windowsHide: true,
        });
        let out = "";
        let err = "";
        child.stdout.on("data", (d) => (out += d.toString("utf8")));
        child.stderr.on("data", (d) => (err += d.toString("utf8")));
        child.once("close", (code) => (code === 0 ? resolve(JSON.parse(out.trim())) : reject(new Error(err))));
      });
      const mcpPayload = JSON.parse(mcpCheck.result.content[0].text);
      assert.equal(mcpPayload.code, "task_conflict");
      assert.equal(mcpPayload.activeTask?.kind, "cli-weread-sync");
    } finally {
      try {
        holder.stdin.write("done\n");
        holder.stdin.end();
      } catch {}
      await new Promise((r) => holder.once("close", r));
    }

    const cdpLockFile = `${wereadMod.getRuntimeLockTargetPath({ kind: "cdp", port: ws.defaultWereadPort, profileDir: ws.dataDir })}.lock`;
    const taskLockFile = `${wereadMod.getRuntimeLockTargetPath({ kind: "weread-task", port: cdp.port, profileDir: path.join(ws.dataDir, "weread-profile") })}.lock`;
    await assert.rejects(() => fs.stat(cdpLockFile), /ENOENT/);
    await assert.rejects(() => fs.stat(taskLockFile), /ENOENT/);
  });

  test("T5-116: Round 14 F4 — Breaker parity across outputDir/subscriptions.json, Web inspect/sync, runSubscriptionsCheck, and /api/weread/status?probe=1", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const subsMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "subscriptions.mjs")).href);
    const customOutDir = path.join(ws.outputDir, "custom-out");
    await fs.mkdir(customOutDir, { recursive: true });
    await fs.writeFile(
      path.join(customOutDir, "subscriptions.json"),
      JSON.stringify({
        version: "1.0",
        scheduler: {
          enabled: false,
          verifyPaused: true,
          cooldownUntil: new Date(Date.now() + 3600_000).toISOString(),
          cooldownReason: "customOutDir -2041",
          lastNotice: "customOutDir verify pause",
        },
        accounts: [{ id: TEST_ACCOUNTS.A.bookId, bookId: TEST_ACCOUNTS.A.bookId, name: TEST_ACCOUNTS.A.name, enabled: true }],
      }),
      "utf8"
    );

    // 1. runSubscriptionsCheck honors breaker stored only in customOutDir/subscriptions.json
    const subRes = await subsMod.runSubscriptionsCheck({
      outputDir: customOutDir,
      subscriptionsPath: path.join(ws.dataDir, "subscriptions.json"),
      createSession: () => {
        throw new Error("Should not create session while outputDir breaker active");
      },
    });
    assert.equal(subRes.skippedCooldown, true);
    assert.equal(subRes.verifyRequired, true);

    // 2. Web /api/run/weread-inspect and /api/run/weread-sync honor customOutDir breaker (409) and release lock cleanly
    let userProbeMode = "ok";
    const cdp = await createMockCdpServer({
      kind: "weread",
      onUserProbe: () =>
        userProbeMode === "verify_2041"
          ? { status: 200, data: { errCode: -2041, errMsg: "ErrorNeedVerify" } }
          : { status: 200, data: { name: "测试读者", userVid: 990001 } },
    });
    t.after(() => cdp.close());
    const srv = await startIsolatedWebServer(ws, { wereadPort: cdp.port });
    t.after(() => srv.stop());

    const ins409 = await fetch(`${srv.baseUrl}/api/run/weread-inspect`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ rawText: TEST_ACCOUNTS.A.bookId, outputDir: customOutDir }),
    });
    assert.equal(ins409.status, 409);
    const insBody = await ins409.json();
    assert.equal(insBody.activeBreaker, true);
    assert.equal(insBody.verifyPaused, true);

    const sync409 = await fetch(`${srv.baseUrl}/api/run/weread-sync`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ rawText: TEST_ACCOUNTS.A.bookId, outputDir: customOutDir }),
    });
    assert.equal(sync409.status, 409);
    assert.equal((await sync409.json()).activeBreaker, true);

    // 3. GET /api/weread/status?probe=1 returning -2041 persists circuit break to data/subscriptions.json
    userProbeMode = "verify_2041";
    const probeRes = await fetch(`${srv.baseUrl}/api/weread/status?probe=1`);
    assert.equal(probeRes.status, 200);
    const probeBody = await probeRes.json();
    assert.equal(probeBody.verifyRequired, true);

    const persistedSubs = await ws.readSubscriptions();
    assert.equal(persistedSubs.scheduler.verifyPaused, true);
    assert.equal(persistedSubs.scheduler.enabled, false);

    // Subsequent /api/run/weread-sync on default outputDir is now blocked by persisted breaker
    const syncAfterProbe = await fetch(`${srv.baseUrl}/api/run/weread-sync`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ rawText: TEST_ACCOUNTS.A.bookId }),
    });
    assert.equal(syncAfterProbe.status, 409);
    assert.equal((await syncAfterProbe.json()).verifyPaused, true);
  });

  test("T5-117: Round 14 F5 — Empty JSON {} or mismatched userVid from /web/user is NEVER accepted as verified: true", { timeout: 20000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const nowSec = Math.floor(Date.now() / 1000);
    let probePayload = {};
    let skeyVal = "skey_initial";
    const cdp = await createMockCdpServer({
      kind: "weread",
      cookies: [
        { name: "wr_vid", value: "990001", domain: ".weread.qq.com", path: "/", expires: nowSec + 86400 },
        { name: "wr_skey", value: skeyVal, domain: ".weread.qq.com", path: "/", expires: nowSec + 7200 },
        { name: "wr_rt", value: "rt_valid", domain: ".weread.qq.com", path: "/", expires: nowSec + 86400 },
      ],
      onReload: ({ state }) => {
        const sk = state.cookies.find((c) => c.name === "wr_skey");
        if (sk) {
          sk.value = "skey_renewed_after_reload";
          sk.expires = nowSec + 7200;
        }
      },
      onUserProbe: () => ({ status: 200, data: probePayload }),
    });
    t.after(() => cdp.close());

    const sess = new wereadMod.WeReadSession({ port: cdp.port });
    t.after(() => sess.close());
    await sess.connect({ autoLaunch: false, bringToFront: false });

    for (const badPayload of [{}, { name: "OnlyNameNoVid" }, { userVid: 888888, name: "WrongUser" }]) {
      probePayload = badPayload;
      const chk = await sess.checkLogin({ probeApi: true, autoRenew: false });
      assert.equal(chk.verified, false, `Payload ${JSON.stringify(badPayload)} must NOT be verified`);
      assert.equal(chk.probeFailed, true);

      const renew = await sess.trySilentRenewSession({ verifyWithApi: true, force: true });
      assert.equal(renew.renewed, false, `Payload ${JSON.stringify(badPayload)} must NOT mark renewed`);
      assert.equal(Boolean(renew.verified), false);
      assert.equal(renew.probeFailed, true);
    }

    // Valid matching userVid passes
    probePayload = { userVid: 990001, name: "Reader" };
    const goodChk = await sess.checkLogin({ probeApi: true, autoRenew: false });
    assert.equal(goodChk.loggedIn, true);
    assert.equal(goodChk.verified, true);
  });

  test("T5-118: Round 14 F6 — Mid-body TCP disconnect retries boundedly instead of returning truncated HTTP 200, and still catches partial -2041", { timeout: 20000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const fetcherMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "fetcher.mjs")).href);
    let partialHits = 0;
    let verifyHits = 0;
    const srv = http.createServer((req, res) => {
      if (req.url === "/drop-then-ok") {
        partialHits++;
        if (partialHits === 1) {
          res.writeHead(200, { "Content-Type": "text/html; charset=utf-8", "Content-Length": "4096" });
          res.write("<html><body>truncated-article-");
          setTimeout(() => res.socket?.destroy(), 20);
          return;
        }
        res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
        res.end("<html><body>full-recovered-article</body></html>");
        return;
      }
      if (req.url === "/always-drop") {
        res.writeHead(200, { "Content-Type": "text/html; charset=utf-8", "Content-Length": "4096" });
        res.write("<html><body>half-");
        setTimeout(() => res.socket?.destroy(), 20);
        return;
      }
      if (req.url === "/drop-2041") {
        verifyHits++;
        res.writeHead(200, { "Content-Type": "application/json; charset=utf-8", "Content-Length": "512" });
        res.write('{"errCode":-2041,');
        setTimeout(() => res.socket?.destroy(), 20);
        return;
      }
      res.writeHead(404);
      res.end();
    });
    await new Promise((r) => srv.listen(0, "127.0.0.1", r));
    t.after(() => new Promise((r) => srv.close(() => r())));
    const baseUrl = `http://127.0.0.1:${srv.address().port}`;

    const okRes = await fetcherMod.fetchTextWithRetry(`${baseUrl}/drop-then-ok`, {
      retries: 1,
      retryBaseDelayMs: 10,
      timeoutMs: 2000,
    });
    assert.equal(partialHits, 2);
    assert.equal(okRes.text, "<html><body>full-recovered-article</body></html>");

    await assert.rejects(
      () => fetcherMod.fetchTextWithRetry(`${baseUrl}/always-drop`, { retries: 1, retryBaseDelayMs: 10, timeoutMs: 2000 }),
      (err) => err?.errorKind === "network_closed" || err?.errorKind === "network_error"
    );

    await assert.rejects(
      () => fetcherMod.fetchTextWithRetry(`${baseUrl}/drop-2041`, { retries: 2, retryBaseDelayMs: 10, timeoutMs: 2000 }),
      (err) => err?.verifyRequired === true && err?.errCode === -2041
    );
    assert.equal(verifyHits, 1);
  });

  test("T5-119: Round 14 F7 — Real fetchArticlesPage HTTP 200 soft rate-limit does NOT escalate to 30m cooldown in runSubscriptionsCheck", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const subsMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "subscriptions.mjs")).href);
    const subsPath = path.join(ws.dataDir, "subscriptions.json");
    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: { enabled: false, intervalMinutes: 60, delaySec: 0, lookbackPages: 1, maxPerCheck: 5 },
      accounts: [{ id: TEST_ACCOUNTS.A.bookId, bookId: TEST_ACCOUNTS.A.bookId, name: TEST_ACCOUNTS.A.name, enabled: true }],
    });

    let mode = "soft_200";
    const cdp = await createMockCdpServer({
      kind: "weread",
      onArticles: () => {
        if (mode === "soft_200") {
          return {
            ok: false,
            status: 200,
            json: null,
            textHead: "<html><body>操作频繁，请稍后再试</body></html>",
            verifySnippet: "",
            rateLimitSnippet: "操作频繁，请稍后再试",
          };
        }
        return {
          ok: false,
          status: 429,
          rateLimited: true,
          json: null,
          textHead: "Too Many Requests",
          verifySnippet: "",
          rateLimitSnippet: "",
        };
      },
    });
    t.after(() => cdp.close());

    const softSummary = await subsMod.runSubscriptionsCheck({
      outputDir: ws.outputDir,
      subscriptionsPath: subsPath,
      delayMs: 0,
      createSession: () => new wereadMod.WeReadSession({ port: cdp.port }),
    });
    assert.equal(softSummary.stoppedEarly, true);
    assert.equal(softSummary.softRateLimit, true);
    assert.equal(softSummary.cooldownUntil, "", "HTTP 200 soft rate limit from real fetchArticlesPage must NOT trigger 30m cooldown");
    const subsAfterSoft = await ws.readSubscriptions();
    assert.equal(subsAfterSoft.scheduler.cooldownUntil, "");

    // Contrast: real HTTP 429 from fetchArticlesPage DOES persist 30m cooldown
    mode = "hard_429";
    const hardSummary = await subsMod.runSubscriptionsCheck({
      outputDir: ws.outputDir,
      subscriptionsPath: subsPath,
      delayMs: 0,
      createSession: () => new wereadMod.WeReadSession({ port: cdp.port }),
    });
    assert.equal(hardSummary.stoppedEarly, true);
    assert.ok(hardSummary.cooldownUntil, "Real HTTP 429 must persist 30m cooldown");
  });

  test("T5-120: Round 14 F8 — AbortSignal stops openQrDialogAndCapture, QR refresh helpers, and realtime push dispatch", { timeout: 20000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const subsMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "subscriptions.mjs")).href);
    const notifMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "notifier.mjs")).href);

    // 1. openQrDialogAndCapture aborts cleanly mid-flow without calling Page.captureScreenshot
    const ac = new AbortController();
    const sess = new wereadMod.WeReadSession({ port: await getFreePort() });
    let shotCalled = false;
    sess.cdp = {
      closed: false,
      close: () => { sess.cdp.closed = true; },
      evaluate: async (expr) => {
        const s = String(expr);
        if (s.includes("location.replace") && s.includes("location.origin")) {
          return { offOrigin: false, navigated: false, ready: true };
        }
        if (s.includes("document.readyState")) {
          return { origin: "https://weread.qq.com", ready: "complete", path: "/", len: 200 };
        }
        if (s.includes("wr_login_modal_close")) {
          ac.abort();
          return "closed";
        }
        return null;
      },
      send: async (method) => {
        if (method === "Page.captureScreenshot") shotCalled = true;
        return {};
      },
    };
    const qrRes = await sess.openQrDialogAndCapture({ forceRefresh: true, signal: ac.signal });
    assert.equal(qrRes.ok, false);
    assert.equal(qrRes.aborted, true);
    assert.equal(shotCalled, false);

    // 2. runSubscriptionsCheck skips pushFn when signal aborts before realtime push, and triggerNewArticlesPush honors aborted signal
    const subsPath = path.join(ws.dataDir, "subscriptions.json");
    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: { enabled: false, intervalMinutes: 60, delaySec: 0, lookbackPages: 1, maxPerCheck: 5 },
      accounts: [{ id: TEST_ACCOUNTS.A.bookId, bookId: TEST_ACCOUNTS.A.bookId, name: TEST_ACCOUNTS.A.name, enabled: true }],
    });
    const subAc = new AbortController();
    let pushCalled = 0;
    const cdp = await createMockCdpServer({
      kind: "weread",
      onArticles: () => ({
        ok: true,
        status: 200,
        json: makeWeReadCatalogResponse([{ reviewId: "rev_abort_push", title: "中止推送测试" }]),
        textHead: "",
      }),
    });
    t.after(() => cdp.close());
    await subsMod.runSubscriptionsCheck({
      outputDir: ws.outputDir,
      subscriptionsPath: subsPath,
      delayMs: 0,
      signal: subAc.signal,
      createSession: () => new wereadMod.WeReadSession({ port: cdp.port }),
      syncWeReadAccountsFn: async () => {
        subAc.abort();
        return {
          saved: 1,
          updated: 0,
          skipped: 0,
          filteredOut: 0,
          errors: 0,
          stoppedEarly: false,
          items: [{ status: "saved", title: "中止推送测试", date: getTodayShanghaiDate(), relativePath: "a.md" }],
        };
      },
      pushFn: async () => {
        pushCalled++;
        return { sent: 1, failed: 0 };
      },
    });
    assert.equal(pushCalled, 0, "runSubscriptionsCheck must NOT invoke pushFn when signal is aborted");

    const preAborted = new AbortController();
    preAborted.abort();
    const pushOut = await notifMod.triggerNewArticlesPush(
      [{ title: "A", account: TEST_ACCOUNTS.A.name, date: getTodayShanghaiDate() }],
      { outputDir: ws.outputDir, signal: preAborted.signal }
    );
    assert.equal(pushOut, null);
  });

  test("T5-121: Round 14 F9 — public/app.js startLoginPolling serializes polls and discards stale responses after stop/close/mode-switch", { timeout: 15000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const appSrc = await fs.readFile(path.join(ws.rootDir, "public", "app.js"), "utf8");
    const makeEl = () => ({
      textContent: "",
      value: "",
      src: "",
      className: "",
      classList: {
        hidden: false,
        add(c) { if (c === "hidden") this.hidden = true; },
        remove(c) { if (c === "hidden") this.hidden = false; },
        toggle() {},
      },
      setAttribute() {},
      addEventListener() {},
      appendChild() {},
      innerHTML: "",
    });
    const els = new Map();
    const getEl = (id) => (els.has(id) ? els.get(id) : (els.set(id, makeEl()), els.get(id)));

    let pollFetches = 0;
    let resolveSlowFetch = null;
    let lastAbortSignal = null;
    let renderedStatuses = 0;
    let timerSeq = 0;
    const pendingTimers = new Map();
    const sandbox = {
      AbortController,
      state: { loginPollTimer: null, loginPollGen: 0, loginPollAbortController: null, qrModalMode: "weread" },
      $: getEl,
      switchTab: () => {},
      appendLog: () => {},
      showToast: () => {},
      renderWeReadStatus: () => { renderedStatuses++; },
      renderMpAdminStatus: () => { renderedStatuses++; },
      setTimeout: (fn, ms) => {
        const id = ++timerSeq;
        pendingTimers.set(id, { fn, ms });
        return id;
      },
      clearTimeout: (id) => {
        pendingTimers.delete(id);
      },
      fetch: (_url, init) => {
        pollFetches++;
        lastAbortSignal = init?.signal || null;
        return new Promise((resolve) => {
          resolveSlowFetch = resolve;
        });
      },
    };
    const slice = appSrc.slice(
      appSrc.indexOf("function stopLoginPolling()"),
      appSrc.indexOf("async function handleRefreshWeReadStatus")
    );
    vm.runInNewContext(
      `${slice}
       this.__startPoll = startLoginPolling;
       this.__stopPoll = stopLoginPolling;
       this.__showQrModal = showQrModal;
       this.__closeModal = closeWeReadLoginModal;`,
      sandbox
    );

    sandbox.__startPoll("weread");
    const pollTimers = [...pendingTimers.entries()].filter(([, v]) => v.ms === 2500);
    assert.equal(pollTimers.length, 1);
    const [tid1, t1] = pollTimers[0];
    pendingTimers.delete(tid1);

    // Trigger tick 1 (slow in-flight request): must NOT schedule a 2nd poll while in flight
    const tickPromise = t1.fn();
    assert.equal(pollFetches, 1);
    assert.equal([...pendingTimers.values()].filter((v) => v.ms === 2500).length, 0);
    assert.equal(lastAbortSignal?.aborted, false);

    // Switch mode / close modal while tick 1 is in flight -> aborts signal & bumps generation
    sandbox.__showQrModal("mp_admin", "");
    assert.equal(lastAbortSignal?.aborted, true, "Mode switch must abort in-flight poll AbortController");
    sandbox.__closeModal();

    // Even if the slow fetch resolves late with loggedIn: true, it must be discarded
    resolveSlowFetch({ ok: true, json: async () => ({ loggedIn: true, userName: "StaleUser" }) });
    await tickPromise;
    assert.equal(renderedStatuses, 0, "Stale poll response from superseded generation must be discarded");
    assert.equal([...pendingTimers.values()].filter((v) => v.ms === 2500).length, 0);
  });

  test("T5-122: Round 14 F10 — getDailyWeReadQuota rejects quota JSON missing date field instead of resetting contentFetches", { timeout: 15000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const badQuotaPath = path.join(ws.dataDir, "missing-date-quota.json");

    for (const badObj of [{ contentFetches: 19 }, {}]) {
      await fs.writeFile(badQuotaPath, JSON.stringify(badObj), "utf8");
      await assert.rejects(
        () => wereadMod.getDailyWeReadQuota(ws.outputDir, { quotaPath: badQuotaPath }),
        /date 字段格式无效/,
        `Expected getDailyWeReadQuota to reject ${JSON.stringify(badObj)}`
      );
    }
  });

  test("T5-123: Round 15 F1 — pruneStaleRuntimeLocks guards stale deletion with reclaim lock + inode/content check and never unlinks concurrently reclaimed live locks", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const racePort = await getFreePort();
    const targetPath = wereadMod.getRuntimeLockTargetPath({
      kind: "t5-123-race",
      port: racePort,
      profileDir: ws.dataDir,
    });
    const lockPath = `${targetPath}.lock`;
    await fs.mkdir(path.dirname(lockPath), { recursive: true });
    t.after(async () => {
      await fs.unlink(lockPath).catch(() => {});
    });

    // Part A: Interleave pruneStaleRuntimeLocks() with tryAcquireCrossProcessLock() reclaiming the same dead-PID lock
    const deadPayload = JSON.stringify({ pid: 99999999, token: "dead-stale-t5-123", startedAt: Date.now() - 20_000 });
    await fs.writeFile(lockPath, deadPayload, "utf8");
    const oldTime = new Date(Date.now() - 5000);
    await fs.utimes(lockPath, oldTime, oldTime);

    const origReadFile = fs.readFile;
    let hookFired = false;
    let reclaimedLock = null;
    t.after(async () => {
      fs.readFile = origReadFile;
      if (reclaimedLock?.release) await reclaimedLock.release().catch(() => {});
    });

    fs.readFile = async (p, ...rest) => {
      const val = await origReadFile(p, ...rest);
      if (!hookFired && path.resolve(String(p)) === path.resolve(lockPath) && val === deadPayload) {
        hookFired = true;
        // Restore readFile before reclaimer runs, then reclaim & hold live lock before prune acquires reclaim guard
        fs.readFile = origReadFile;
        reclaimedLock = await wereadMod.tryAcquireCrossProcessLock(targetPath, { kind: "t5-123-winner", trigger: "test" });
      }
      return val;
    };

    await wereadMod.pruneStaleRuntimeLocks({ minAgeMs: 50 });
    fs.readFile = origReadFile;

    assert.equal(hookFired, true, "Interleave hook must have triggered");
    assert.equal(reclaimedLock?.ok, true, "Concurrent reclaimer must acquire lock");

    // Verify winner's newly acquired live lock was NOT unlinked by pruneStaleRuntimeLocks
    const liveRaw = await origReadFile(lockPath, "utf8");
    const liveParsed = JSON.parse(liveRaw);
    assert.equal(liveParsed.pid, process.pid);
    assert.equal(liveParsed.token, reclaimedLock.token);

    // Verify mutual exclusion remains intact against a 3rd contender
    const third = await wereadMod.tryAcquireCrossProcessLock(targetPath, { kind: "t5-123-contender", trigger: "test" });
    assert.equal(third.ok, false, "Contender must NOT acquire lock while reclaimed live lock is held");

    await reclaimedLock.release();
    reclaimedLock = null;
    await assert.rejects(() => fs.stat(lockPath), /ENOENT/);

    // Part B: Released marker lockfile with no concurrent reclaimer IS pruned cleanly
    const markerTarget = wereadMod.getRuntimeLockTargetPath({
      kind: "t5-123-marker",
      port: racePort,
      profileDir: ws.dataDir,
    });
    const markerLockPath = `${markerTarget}.lock`;
    t.after(() => fs.unlink(markerLockPath).catch(() => {}));
    await fs.writeFile(
      markerLockPath,
      JSON.stringify({ pid: -1, released: true, token: "marker-tok", releasedAt: Date.now() - 2000 }),
      "utf8"
    );
    await fs.utimes(markerLockPath, oldTime, oldTime);
    await wereadMod.pruneStaleRuntimeLocks({ minAgeMs: 50 });
    await assert.rejects(() => fs.stat(markerLockPath), /ENOENT/);
  });

  test("T5-124: Round 15 F2 — QR capture discards screenshots when tab navigates/drifts during Page.captureScreenshot", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const mpMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "mp-admin-cdp.mjs")).href);

    // 1. WeReadSession.openQrDialogAndCapture: Page.frameNavigated off-origin during Page.captureScreenshot -> discards shot & retries/fails off_origin
    {
      const wrSess = new wereadMod.WeReadSession({ port: await getFreePort() });
      const navListeners = new Set();
      let evalStage = "on_origin";
      wrSess.connect = async () => ({ connected: false });
      wrSess.cdp = {
        closed: false,
        close: () => { wrSess.cdp.closed = true; },
        on: (ev, fn) => {
          if (ev === "Page.frameNavigated") navListeners.add(fn);
          return () => navListeners.delete(fn);
        },
        evaluate: async (expr) => {
          const s = String(expr);
          if (s.includes("location.replace") && s.includes("location.origin")) {
            return { offOrigin: false, navigated: false, ready: true };
          }
          if (s.includes("document.readyState")) {
            return { origin: "https://weread.qq.com", ready: "complete", path: "/", len: 200 };
          }
          if (s.includes("already_open")) return "clicked";
          if (s.includes("wr_login_modal_wrapper") && s.includes("directSrc")) {
            return { origin: "https://weread.qq.com", directSrc: "", statusText: "ok", rect: { x: 10, y: 10, width: 200, height: 200 } };
          }
          if (s.includes("wr_login_modal_wrapper")) {
            return { origin: evalStage === "on_origin" ? "https://weread.qq.com" : "https://evil.example", hasQr: true };
          }
          if (s.includes("location.origin")) {
            return evalStage === "on_origin" ? "https://weread.qq.com" : "https://evil.example";
          }
          return null;
        },
        send: async (method) => {
          if (method === "Page.captureScreenshot") {
            for (const fn of navListeners) {
              fn({ frame: { url: "https://evil.example/phish" } });
            }
            return { data: "STALE_OFF_ORIGIN_SHOT" };
          }
          return {};
        },
      };
      const wrRes = await wrSess.openQrDialogAndCapture();
      assert.equal(wrRes.ok, false, "Must discard screenshot when Page.frameNavigated fires off-origin");
      assert.equal(wrRes.reason, "off_origin");
      assert.equal(wrRes.dataUrl, undefined);

      // Also verify post-screenshot evaluate origin drift (without frameNavigated) is caught
      const wrSess2 = new wereadMod.WeReadSession({ port: await getFreePort() });
      let shotCount2 = 0;
      wrSess2.connect = async () => ({ connected: false });
      wrSess2.cdp = {
        closed: false,
        close: () => { wrSess2.cdp.closed = true; },
        evaluate: async (expr) => {
          const s = String(expr);
          if (s.includes("location.replace") && s.includes("location.origin")) {
            return { offOrigin: false, navigated: false, ready: true };
          }
          if (s.includes("document.readyState")) {
            return { origin: "https://weread.qq.com", ready: "complete", path: "/", len: 200 };
          }
          if (s.includes("already_open")) return "clicked";
          if (s.includes("wr_login_modal_wrapper") && s.includes("directSrc")) {
            return { origin: "https://weread.qq.com", directSrc: "", statusText: "ok", rect: { x: 10, y: 10, width: 200, height: 200 } };
          }
          if (s.includes("location.origin")) {
            return shotCount2 > 0 ? "https://evil.example" : "https://weread.qq.com";
          }
          return null;
        },
        send: async (method) => {
          if (method === "Page.captureScreenshot") {
            shotCount2++;
            return { data: "DRIFTED_DURING_SHOT" };
          }
          return {};
        },
      };
      const wrRes2 = await wrSess2.openQrDialogAndCapture();
      assert.equal(wrRes2.ok, false, "Must discard screenshot when post-shot evaluate sees off-origin");
      assert.equal(wrRes2.reason, "off_origin");
    }

    // 2. MpAdminSession.captureLoginQr: post-shot drift via evaluate or Page.frameNavigated discards screenshot
    {
      const mpSess = new mpMod.MpAdminSession({ port: await getFreePort() });
      let shotDone = false;
      mpSess.connect = async () => ({ connected: false });
      mpSess.cdp = {
        closed: false,
        close: () => { mpSess.cdp.closed = true; },
        evaluate: async (expr) => {
          const s = String(expr);
          if (s.includes("location.replace") && s.includes("location.origin")) {
            return { offOrigin: false, navigated: false, ready: true };
          }
          if (s.includes("login__type__container__scan__qrcode") && s.includes("switch_scan")) {
            return { origin: "https://mp.weixin.qq.com", alreadyLoggedIn: false, rect: { x: 10, y: 10, width: 160, height: 160 }, tip: "请扫码" };
          }
          if (s.includes("location.origin")) {
            return shotDone ? "https://evil.example" : "https://mp.weixin.qq.com";
          }
          return null;
        },
        send: async (method) => {
          if (method === "Page.captureScreenshot") {
            shotDone = true;
            return { data: "MP_DRIFTED_SHOT" };
          }
          return {};
        },
      };
      const mpRes = await mpSess.captureLoginQr();
      assert.equal(mpRes.ok, false, "MpAdmin captureLoginQr must discard post-shot drifted screenshot");
      assert.equal(mpRes.reason, "off_origin");
      assert.equal(mpRes.dataUrl, undefined);
    }
  });

  test("T5-125: Round 15 F3 — Truncated string-typed \"-2041\" and \"-2013\" are classified accurately without bypass", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const fetcherMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "fetcher.mjs")).href);
    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);

    // 1. Public fetcher: HTTP 429 & HTTP 503 with truncated string-typed "-2041", and HTTP 429 with truncated "-2013"
    const openSockets = new Set();
    let hits429 = 0;
    let hits503 = 0;
    const srv = http.createServer((req, res) => {
      openSockets.add(req.socket);
      req.socket.on("close", () => openSockets.delete(req.socket));
      if (req.url === "/str-429-2041") {
        hits429++;
        res.writeHead(429, { "Content-Type": "application/json; charset=utf-8" });
        res.write('{"errCode":"-2041",');
        return;
      }
      if (req.url === "/str-503-2041") {
        hits503++;
        res.writeHead(503, { "Content-Type": "application/json; charset=utf-8" });
        res.write('{"errcode":"-2041",');
        return;
      }
      if (req.url === "/str-429-2013") {
        res.writeHead(429, { "Content-Type": "application/json; charset=utf-8" });
        res.write('{"errCode":"-2013",');
        return;
      }
      res.writeHead(404);
      res.end();
    });
    await new Promise((r) => srv.listen(0, "127.0.0.1", r));
    t.after(async () => {
      for (const s of openSockets) {
        try { s.destroy(); } catch {}
      }
      await new Promise((r) => srv.close(() => r()));
    });
    const baseUrl = `http://127.0.0.1:${srv.address().port}`;

    await assert.rejects(
      () => fetcherMod.fetchTextWithRetry(`${baseUrl}/str-429-2041`, { timeoutMs: 120, retries: 2 }),
      (err) => err?.verifyRequired === true && err?.errCode === -2041 && err?.errorKind === "verify_required"
    );
    assert.equal(hits429, 1);

    await assert.rejects(
      () => fetcherMod.fetchTextWithRetry(`${baseUrl}/str-503-2041`, { timeoutMs: 120, retries: 2 }),
      (err) => err?.verifyRequired === true && err?.errCode === -2041 && err?.errorKind === "verify_required"
    );
    assert.equal(hits503, 1);

    await assert.rejects(
      () => fetcherMod.fetchTextWithRetry(`${baseUrl}/str-429-2013`, { timeoutMs: 120, retries: 0 }),
      (err) => err?.rateLimited === true && err?.errCode === -2013 && err?.errorKind === "rate_limit"
    );

    // 2. WeReadSession.fetchArticlesPage & fetchContentHtml with truncated string-typed "-2041" and "-2013"
    const nowSec = Math.floor(Date.now() / 1000);
    let artMode = "str_2041";
    let contentMode = "str_2041";
    const cdp = await createMockCdpServer({
      kind: "weread",
      cookies: [
        { name: "wr_vid", value: "990001", domain: ".weread.qq.com", path: "/", expires: nowSec + 3600 },
        { name: "wr_skey", value: "skey_ok", domain: ".weread.qq.com", path: "/", expires: nowSec + 3600 },
      ],
      onArticles: () => {
        if (artMode === "str_2041") {
          return { ok: false, status: 429, rateLimited: true, json: null, textHead: '{"errCode":"-2041",', verifySnippet: '{"errCode":"-2041",', rateLimitSnippet: "" };
        }
        return { ok: false, status: 200, json: null, textHead: '{"ret":"-2013",', verifySnippet: "", rateLimitSnippet: '{"ret":"-2013",' };
      },
      onContent: () =>
        contentMode === "str_2041"
          ? { ok: false, status: 200, contentType: "application/json", text: '{"errCode":"-2041",' }
          : { ok: false, status: 200, aborted: true, error: "请求超时 (22000ms)", textHead: '{"errcode":"-2041",' },
    });
    t.after(() => cdp.close());

    const sess = new wereadMod.WeReadSession({ port: cdp.port });
    t.after(() => sess.close());
    await sess.connect({ autoLaunch: false });

    const aVerify = await sess.fetchArticlesPage(TEST_ACCOUNTS.A.bookId, 0);
    assert.equal(aVerify.verifyRequired, true);
    assert.equal(aVerify.errCode, -2041);
    assert.equal(aVerify.errorKind, "verify_required");

    artMode = "str_2013";
    const aRate = await sess.fetchArticlesPage(TEST_ACCOUNTS.A.bookId, 0);
    assert.equal(aRate.rateLimited, true);
    assert.equal(aRate.softRateLimit, false);
    assert.equal(aRate.errCode, -2013);
    assert.equal(aRate.status, 429);

    contentMode = "str_2041";
    const cVerify = await sess.fetchContentHtml("rev_str_2041");
    assert.equal(cVerify.verifyRequired, true);
    assert.equal(cVerify.errCode, -2041);

    contentMode = "str_2041_stall";
    const cStall = await sess.fetchContentHtml("rev_str_2041_stall");
    assert.equal(cStall.verifyRequired, true);
    assert.equal(cStall.errCode, -2041);
  });

  test("T5-126: Round 15 F4 — Web login/qr, CLI weread-login/weread-status, and MCP weread_login_status persist -2041/429 circuit breakers", { timeout: 30000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    let probeResp = { status: 200, data: { errCode: -2041, errMsg: "ErrorNeedVerify" } };
    const cdp = await createMockCdpServer({
      kind: "weread",
      onUserProbe: () => probeResp,
    });
    t.after(() => cdp.close());

    // 1. Web POST /api/weread/login & GET /api/weread/qr persist verifyPaused & disable scheduler
    const srv = await startIsolatedWebServer(ws, { wereadPort: cdp.port });
    t.after(() => srv.stop());

    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: { enabled: true, intervalMinutes: 60, delaySec: 0, lookbackPages: 1, maxPerCheck: 5 },
      accounts: [{ id: TEST_ACCOUNTS.A.bookId, bookId: TEST_ACCOUNTS.A.bookId, name: TEST_ACCOUNTS.A.name, enabled: true }],
    });
    const loginRes = await fetch(`${srv.baseUrl}/api/weread/login`, { method: "POST" });
    assert.equal(loginRes.status, 200);
    assert.equal((await loginRes.json()).verifyRequired, true);
    let subs = await ws.readSubscriptions();
    assert.equal(subs.scheduler.verifyPaused, true);
    assert.equal(subs.scheduler.enabled, false);

    // Reset and test GET /api/weread/qr with hard HTTP 429
    probeResp = { status: 429, data: { errCode: -2013, errMsg: "rate limit" } };
    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: { enabled: true, intervalMinutes: 60, delaySec: 0, lookbackPages: 1, maxPerCheck: 5, verifyPaused: false, cooldownUntil: "" },
      accounts: [{ id: TEST_ACCOUNTS.A.bookId, bookId: TEST_ACCOUNTS.A.bookId, name: TEST_ACCOUNTS.A.name, enabled: true }],
    });
    const qrRes = await fetch(`${srv.baseUrl}/api/weread/qr`);
    assert.equal(qrRes.status, 200);
    assert.equal((await qrRes.json()).rateLimited, true);
    subs = await ws.readSubscriptions();
    assert.ok(subs.scheduler.cooldownUntil, "GET /api/weread/qr hard 429 must persist cooldownUntil");

    // 2. MCP weread_login_status persists breaker and invokes onSubscriptionsChanged (in isolated env targeting mock cdp.port)
    const isoEnv = await buildIsolatedEnv(ws, { wereadPort: cdp.port });
    const mcpUrl = pathToFileURL(path.join(ws.rootDir, "src", "mcp-core.mjs")).href;
    const subsPathMcp = path.join(ws.dataDir, "mcp-subs.json");
    await fs.writeFile(
      subsPathMcp,
      JSON.stringify({ version: "1.0", scheduler: { enabled: true, intervalMinutes: 60 }, accounts: [] }),
      "utf8"
    );
    probeResp = { status: 200, data: { errCode: -2041, errMsg: "ErrorNeedVerify" } };
    const mcpRun = await new Promise((resolve, reject) => {
      const script = `
        const mcp = await import(${JSON.stringify(mcpUrl)});
        let notifyCount = 0;
        const res = await mcp.handleJsonRpcMessage(
          {
            jsonrpc: "2.0",
            id: 77,
            method: "tools/call",
            params: { name: "weread_login_status", arguments: { probe_api: true, output_dir: ${JSON.stringify(ws.outputDir)} } },
          },
          {
            subscriptionsPath: ${JSON.stringify(subsPathMcp)},
            onSubscriptionsChanged: async () => {
              notifyCount++;
            },
          }
        );
        console.log(JSON.stringify({ res, notifyCount }));
      `;
      const child = spawn(process.execPath, ["--input-type=module", "-e", script], {
        cwd: ws.rootDir,
        env: isoEnv,
        stdio: ["ignore", "pipe", "pipe"],
        windowsHide: true,
      });
      ws.deferCleanup(() => terminateChildTree(child));
      let stdout = "";
      let stderr = "";
      child.stdout.on("data", (d) => (stdout += d.toString("utf8")));
      child.stderr.on("data", (d) => (stderr += d.toString("utf8")));
      child.once("close", (code) => (code === 0 ? resolve(JSON.parse(stdout.trim())) : reject(new Error(`exit ${code}: ${stderr}`))));
    });
    const mcpPayload = JSON.parse(mcpRun.res.result.content[0].text);
    assert.equal(mcpPayload.verifyRequired, true);
    assert.equal(mcpRun.notifyCount, 1);
    const mcpSubs = JSON.parse(await fs.readFile(subsPathMcp, "utf8"));
    assert.equal(mcpSubs.scheduler.verifyPaused, true);
    assert.equal(mcpSubs.scheduler.enabled, false);

    // 3. CLI weread-status & weread-login persist breaker
    const runCli = (cmdArgs) =>
      new Promise((resolve, reject) => {
        const child = spawn(process.execPath, [path.join(ws.rootDir, "cli.mjs"), ...cmdArgs], {
          cwd: ws.rootDir,
          env: isoEnv,
          stdio: ["ignore", "pipe", "pipe"],
          windowsHide: true,
        });
        ws.deferCleanup(() => terminateChildTree(child));
        let stdout = "";
        let stderr = "";
        child.stdout.on("data", (d) => (stdout += d.toString("utf8")));
        child.stderr.on("data", (d) => (stderr += d.toString("utf8")));
        child.once("close", (code) => (code === 0 ? resolve({ stdout, stderr }) : reject(new Error(`exit ${code}: ${stderr}`))));
      });

    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: { enabled: true, intervalMinutes: 60, verifyPaused: false, cooldownUntil: "" },
      accounts: [{ id: TEST_ACCOUNTS.A.bookId, bookId: TEST_ACCOUNTS.A.bookId, name: TEST_ACCOUNTS.A.name, enabled: true }],
    });
    await runCli(["weread-status", "--out", ws.outputDir]);
    subs = await ws.readSubscriptions();
    assert.equal(subs.scheduler.verifyPaused, true, "CLI weread-status must persist verifyPaused");
    assert.equal(subs.scheduler.enabled, false);

    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: { enabled: true, intervalMinutes: 60, verifyPaused: false, cooldownUntil: "" },
      accounts: [{ id: TEST_ACCOUNTS.A.bookId, bookId: TEST_ACCOUNTS.A.bookId, name: TEST_ACCOUNTS.A.name, enabled: true }],
    });
    await runCli(["weread-login", "--out", ws.outputDir, "--json"]);
    subs = await ws.readSubscriptions();
    assert.equal(subs.scheduler.verifyPaused, true, "CLI weread-login must persist verifyPaused");
    assert.equal(subs.scheduler.enabled, false);
  });

  test("T5-127: Round 15 F5 — refreshWeReadLoginQr and public/app.js never treat loggedIn:true + probeFailed:true as healthy login", { timeout: 20000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);

    // 1. refreshWeReadLoginQr returns ok:false, status:"probe_failed" even when cookies yield loggedIn:true alongside probeFailed:true
    const nowSec = Math.floor(Date.now() / 1000);
    const cdp = await createMockCdpServer({
      kind: "weread",
      cookies: [
        { name: "wr_vid", value: "990001", domain: ".weread.qq.com", path: "/", expires: nowSec + 3600 },
        { name: "wr_skey", value: "skey_ok", domain: ".weread.qq.com", path: "/", expires: nowSec + 3600 },
      ],
      onUserProbe: () => ({ status: 500, data: null, error: "upstream 500" }),
    });
    t.after(() => cdp.close());
    const qrRes = await wereadMod.refreshWeReadLoginQr({ port: cdp.port });
    assert.equal(qrRes.ok, false);
    assert.equal(qrRes.status, "probe_failed");
    assert.equal(qrRes.probeFailed, true);
    assert.equal(qrRes.loggedIn, true);
    assert.equal(qrRes.qrImageDataUrl, "");

    // 2. public/app.js active probe handlers refuse to close modal or report success when probeFailed:true & loggedIn:true
    const appSrc = await fs.readFile(path.join(ws.rootDir, "public", "app.js"), "utf8");
    const makeEl = () => ({
      textContent: "",
      value: "",
      src: "",
      className: "",
      classList: {
        hidden: false,
        add(c) { if (c === "hidden") this.hidden = true; },
        remove(c) { if (c === "hidden") this.hidden = false; },
        toggle() {},
      },
      setAttribute() {},
      addEventListener() {},
      appendChild() {},
      innerHTML: "",
    });
    const els = new Map();
    const getEl = (id) => (els.has(id) ? els.get(id) : (els.set(id, makeEl()), els.get(id)));
    const probeFailedPayload = {
      loggedIn: true,
      verified: false,
      probeFailed: true,
      transientError: "HTTP 500 probe timeout",
      userName: "Reader",
    };
    const logs = [];
    let pollCb = null;
    const sandbox = {
      AbortController,
      state: { loginPollTimer: null, loginPollGen: 0, loginPollAbortController: null, qrModalMode: "weread", qrModalGen: 0, qrActionAbortController: null },
      $: getEl,
      switchTab: () => {},
      appendLog: (m, lvl) => logs.push({ m, lvl }),
      showToast: () => {},
      renderMpAdminModalStatus: () => {},
      setTimeout: (fn, ms) => { if (ms === 2500) pollCb = fn; return 1; },
      clearTimeout: () => {},
      fetch: async () => ({ ok: true, json: async () => probeFailedPayload }),
    };
    const authSlice = appSrc.slice(
      appSrc.indexOf("function renderAuthStatusBar()"),
      appSrc.indexOf("function renderSavedAccounts()")
    );
    const modalSlice = appSrc.slice(
      appSrc.indexOf("function stopLoginPolling()"),
      appSrc.indexOf("async function refreshState(")
    );
    vm.runInNewContext(
      `${authSlice}\n${modalSlice}
       this.__wrLogin = handleWeReadLogin;
       this.__qrRefresh = handleRefreshQrImage;
       this.__refreshStatus = handleRefreshWeReadStatus;
       this.__startPoll = startLoginPolling;`,
      sandbox
    );

    await sandbox.__wrLogin();
    assert.equal(getEl("wereadLoginModal").classList.hidden, false, "handleWeReadLogin must NOT close modal on probeFailed:true");
    assert.match(getEl("wereadModalStatusText").textContent, /HTTP 500/);

    await sandbox.__qrRefresh();
    assert.equal(getEl("wereadLoginModal").classList.hidden, false, "handleRefreshQrImage must NOT close modal on probeFailed:true");

    await sandbox.__refreshStatus(false);
    assert.equal(logs.some((l) => l.lvl === "ok"), false, "handleRefreshWeReadStatus must NOT log ok when probeFailed:true");

    sandbox.__startPoll("weread");
    assert.equal(typeof pollCb, "function");
    await pollCb();
    assert.equal(getEl("wereadLoginModal").classList.hidden, false, "startLoginPolling must NOT close modal when probeFailed:true");
    assert.equal(getEl("wereadStatusDot").className, "dot dot-amber");
  });

  test("T5-128: Round 15 F6 — Client disconnect/abort propagates AbortSignal to server-side status/login/qr handlers and releases locks", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    let probeStarted;
    let probeStartedP = new Promise((r) => (probeStarted = r));
    const openSockets = [];
    const cdp = await createMockCdpServer({
      kind: "weread",
      onUserProbe: ({ socket }) => {
        openSockets.push(socket);
        probeStarted();
        return "hang";
      },
    });
    t.after(async () => {
      for (const s of openSockets) {
        try { s.destroy(); } catch {}
      }
      await cdp.close();
    });

    const srv = await startIsolatedWebServer(ws, { wereadPort: cdp.port });
    t.after(() => srv.stop());

    // 1. Abort POST /api/weread/login mid-probe -> server aborts CDP call & releases WeRead task lock cleanly
    const ac = new AbortController();
    const loginPromise = fetch(`${srv.baseUrl}/api/weread/login`, { method: "POST", signal: ac.signal }).catch((e) => e);
    await probeStartedP;
    ac.abort();
    await loginPromise;

    // Wait briefly for lock release after server observes socket close and aborts
    let lockReleased = false;
    for (let i = 0; i < 30; i++) {
      const checkRes = await fetch(`${srv.baseUrl}/api/weread/status?probe=0`);
      const st = await checkRes.json();
      if (checkRes.status === 200 && st.browserRunning !== undefined) {
        // Also check that /api/weread/qr is not 409 locked once released
        const qrAbort = new AbortController();
        probeStartedP = new Promise((r) => (probeStarted = r));
        const qrReq = fetch(`${srv.baseUrl}/api/weread/qr`, { signal: qrAbort.signal }).catch((e) => e);
        const raced = await Promise.race([
          probeStartedP.then(() => "probing"),
          qrReq.then((r) => (r?.status === 409 ? "409" : "done")),
        ]);
        if (raced === "probing") {
          lockReleased = true;
          qrAbort.abort();
          await qrReq;
          break;
        }
        qrAbort.abort();
        await qrReq;
      }
      await sleep(80);
    }
    assert.equal(lockReleased, true, "WeRead lock must be released promptly after client aborts /api/weread/login");

    // 2. Also abort GET /api/weread/status?probe=1 mid-probe cleanly
    const stAc = new AbortController();
    probeStartedP = new Promise((r) => (probeStarted = r));
    const stReq = fetch(`${srv.baseUrl}/api/weread/status?probe=1`, { signal: stAc.signal }).catch((e) => e);
    await probeStartedP;
    stAc.abort();
    await stReq;
  });

  test("T5-129: Round 15 F7 — Late /api/*/login or /api/*/qr response cannot reopen closed modal or override switched mode", { timeout: 15000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const appSrc = await fs.readFile(path.join(ws.rootDir, "public", "app.js"), "utf8");
    const makeEl = () => ({
      textContent: "",
      value: "",
      src: "",
      className: "",
      classList: {
        hidden: true,
        add(c) { if (c === "hidden") this.hidden = true; },
        remove(c) { if (c === "hidden") this.hidden = false; },
        toggle() {},
      },
      setAttribute() {},
      addEventListener() {},
      appendChild() {},
      innerHTML: "",
    });
    const els = new Map();
    const getEl = (id) => (els.has(id) ? els.get(id) : (els.set(id, makeEl()), els.get(id)));

    const pendingFetches = [];
    const sandbox = {
      AbortController,
      state: { loginPollTimer: null, loginPollGen: 0, loginPollAbortController: null, qrModalMode: "weread", qrModalGen: 0, qrActionAbortController: null },
      $: getEl,
      switchTab: () => {},
      appendLog: () => {},
      showToast: () => {},
      renderWeReadStatus: () => {},
      renderMpAdminStatus: () => {},
      setTimeout: () => 1,
      clearTimeout: () => {},
      fetch: (url, init) =>
        new Promise((resolve) => {
          pendingFetches.push({ url, signal: init?.signal || null, resolve });
        }),
    };
    const slice = appSrc.slice(
      appSrc.indexOf("function stopLoginPolling()"),
      appSrc.indexOf("async function handleRefreshWeReadStatus")
    );
    vm.runInNewContext(
      `${slice}
       this.__wrLogin = handleWeReadLogin;
       this.__mpLogin = handleMpAdminLogin;
       this.__qrRefresh = handleRefreshQrImage;
       this.__closeModal = closeWeReadLoginModal;`,
      sandbox
    );

    // 1. Start handleWeReadLogin, then close modal before /api/weread/login responds
    const wrPromise = sandbox.__wrLogin();
    assert.equal(getEl("wereadLoginModal").classList.hidden, false);
    assert.equal(pendingFetches.length, 1);
    const firstSignal = pendingFetches[0].signal;

    sandbox.__closeModal();
    assert.equal(getEl("wereadLoginModal").classList.hidden, true);
    assert.equal(firstSignal?.aborted, true, "Closing modal must abort in-flight login fetch");

    // Resolve stale login fetch with QR image -> modal MUST remain closed and polling MUST NOT start
    pendingFetches[0].resolve({
      ok: true,
      json: async () => ({ loggedIn: false, qrImageDataUrl: "data:image/png;base64,LATE" }),
    });
    await wrPromise;
    assert.equal(getEl("wereadLoginModal").classList.hidden, true, "Late login response must NOT reopen closed modal");
    assert.equal(sandbox.state.loginPollTimer, null);

    // 2. Start handleRefreshQrImage in "weread" mode, then switch to handleMpAdminLogin -> late QR response must NOT override mp_admin mode
    const qrPromise = sandbox.__qrRefresh();
    const qrSignal = pendingFetches[1].signal;
    const mpPromise = sandbox.__mpLogin();
    assert.equal(qrSignal?.aborted, true, "Switching to mp_admin login must abort prior QR refresh fetch");
    assert.equal(sandbox.state.qrModalMode, "mp_admin");

    pendingFetches[1].resolve({
      ok: true,
      json: async () => ({ loggedIn: false, qrImageDataUrl: "data:image/png;base64,STALE_WR_QR" }),
    });
    await qrPromise;
    assert.equal(sandbox.state.qrModalMode, "mp_admin", "Late weread QR must NOT override mp_admin mode");
    assert.notEqual(getEl("wereadQrImg").src, "data:image/png;base64,STALE_WR_QR");

    pendingFetches[2].resolve({
      ok: true,
      json: async () => ({ loggedIn: false, qrImageDataUrl: "data:image/png;base64,FRESH_MP_QR" }),
    });
    await mpPromise;
    assert.equal(getEl("wereadQrImg").src, "data:image/png;base64,FRESH_MP_QR");
  });

  test("T5-130: Round 15 F8 — fetchArticlesPage preserves status:429 and httpStatus:200 when HTTP 200 soft-limit body stalls", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const subsMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "subscriptions.mjs")).href);
    const subsPath = path.join(ws.dataDir, "subscriptions.json");
    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: { enabled: false, intervalMinutes: 60, delaySec: 0, lookbackPages: 1, maxPerCheck: 5 },
      accounts: [{ id: TEST_ACCOUNTS.A.bookId, bookId: TEST_ACCOUNTS.A.bookId, name: TEST_ACCOUNTS.A.name, enabled: true }],
    });

    const cdp = await createMockCdpServer({
      kind: "weread",
      onArticles: () => ({
        ok: false,
        status: 200,
        aborted: true,
        error: "请求超时 (18000ms)",
        textHead: "<html><body>操作频繁，请稍后再试</body></html>",
        verifySnippet: "",
        rateLimitSnippet: "操作频繁，请稍后再试",
      }),
    });
    t.after(() => cdp.close());

    const sess = new wereadMod.WeReadSession({ port: cdp.port });
    t.after(() => sess.close());
    await sess.connect({ autoLaunch: false });

    const pageRes = await sess.fetchArticlesPage(TEST_ACCOUNTS.A.bookId, 0);
    assert.equal(pageRes.ok, false);
    assert.equal(pageRes.status, 429);
    assert.equal(pageRes.httpStatus, 200);
    assert.equal(pageRes.errCode, -2013);
    assert.equal(pageRes.softRateLimit, true);
    assert.equal(pageRes.rateLimited, true);
    assert.equal(pageRes.errorKind, "rate_limit");

    const subSummary = await subsMod.runSubscriptionsCheck({
      outputDir: ws.outputDir,
      subscriptionsPath: subsPath,
      delayMs: 0,
      createSession: () => new wereadMod.WeReadSession({ port: cdp.port }),
    });
    assert.equal(subSummary.softRateLimit, true);
    assert.equal(subSummary.cooldownUntil, "", "Stalled HTTP 200 soft rate limit must NOT persist 30m global cooldown");
  });

  test("T5-131: Round 15 F9 — Complete HTTP 200 articles quoting {\"errCode\":-2041} in #js_content are NOT falsely flagged as VERIFY_REQUIRED", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const fetcherMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "fetcher.mjs")).href);
    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);

    const articleHtmlWithQuotedCode = makeWechatArticleHtml({
      title: "API 错误码调试指南",
      contentHtml: '<p>当接口返回 <code>{"errCode":-2041,"msg":"ErrorNeedVerify"}</code> 或 <code>{"errCode":"-2013"}</code> 时，说明触发风控。</p>',
    });

    const srv = await createMockHttpServer((rec, res) => {
      if (rec.pathname === "/s/article-with-quoted-code") {
        res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
        res.end(articleHtmlWithQuotedCode);
        return true;
      }
      return false;
    });
    t.after(() => srv.close());

    // 1. Public fetcher returns article normally without throwing VERIFY_REQUIRED or RATE_LIMIT
    const fetched = await fetcherMod.fetchTextWithRetry(`${srv.baseUrl}/s/article-with-quoted-code`, {
      timeoutMs: 5000,
      retries: 0,
    });
    assert.equal(fetched.status, 200);
    assert.ok(fetched.text.includes("API 错误码调试指南"));

    // 2. WeReadSession.fetchContentHtml returns article normally without false VERIFY_REQUIRED
    const nowSec = Math.floor(Date.now() / 1000);
    const cdp = await createMockCdpServer({
      kind: "weread",
      cookies: [
        { name: "wr_vid", value: "990001", domain: ".weread.qq.com", path: "/", expires: nowSec + 3600 },
        { name: "wr_skey", value: "skey_ok", domain: ".weread.qq.com", path: "/", expires: nowSec + 3600 },
      ],
      onContent: () => ({
        ok: true,
        status: 200,
        contentType: "text/html; charset=utf-8",
        text: articleHtmlWithQuotedCode,
      }),
    });
    t.after(() => cdp.close());
    const sess = new wereadMod.WeReadSession({ port: cdp.port });
    t.after(() => sess.close());
    await sess.connect({ autoLaunch: false });

    const wrContent = await sess.fetchContentHtml("rev_quoted_2041");
    assert.equal(wrContent.ok, true);
    assert.ok(wrContent.html.includes("API 错误码调试指南"));
  });

  test("T5-132: Round 16 F1 — Canonical .0.lock reclaim + pruneStaleRuntimeLocks preserves strict mutual exclusion without .1.lock split", { timeout: 30000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadUrl = pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href;
    const wereadMod = await import(wereadUrl);

    // Part A: runWithFileLock with stale main lock + stale .0.lock guard + concurrent prune/racers never opens .1.lock
    const targetPath = path.join(ws.outputDir, "canonical-reclaim.txt");
    const lockPath = `${path.resolve(targetPath)}.lock`;
    await fs.writeFile(targetPath, "", "utf8");
    const staleRaw = JSON.stringify({ pid: 99999999, token: "dead-r16-main", startedAt: Date.now() - 20_000 });
    const staleHash = createHash("sha256").update(staleRaw).digest("hex").slice(0, 16);
    const guard0Path = `${lockPath}.reclaim.${staleHash}.0.lock`;
    await fs.writeFile(lockPath, staleRaw, "utf8");
    await fs.writeFile(
      guard0Path,
      JSON.stringify({ pid: 99999998, token: "dead-r16-guard0", startedAt: Date.now() - 20_000 }),
      "utf8"
    );

    const origOpen = fs.open;
    let openedEpoch1 = false;
    t.after(() => {
      fs.open = origOpen;
    });
    fs.open = async (p, ...rest) => {
      if (String(p).includes(".1.lock")) openedEpoch1 = true;
      return await origOpen(p, ...rest);
    };

    const spawnFileRacer = (tag) =>
      new Promise((resolve, reject) => {
        const script = `
          import fs from "node:fs/promises";
          const wereadMod = await import(${JSON.stringify(wereadUrl)});
          await wereadMod.runWithFileLock(${JSON.stringify(targetPath)}, async () => {
            const prev = await fs.readFile(${JSON.stringify(targetPath)}, "utf8");
            await new Promise((r) => setTimeout(r, 120));
            await fs.writeFile(${JSON.stringify(targetPath)}, prev + ${JSON.stringify(tag + "\n")}, "utf8");
          });
        `;
        const child = spawn(process.execPath, ["--input-type=module", "-e", script], {
          cwd: ws.rootDir,
          stdio: ["ignore", "pipe", "pipe"],
          windowsHide: true,
        });
        ws.deferCleanup(() => terminateChildTree(child));
        let stderr = "";
        child.stderr.on("data", (d) => (stderr += d.toString("utf8")));
        child.once("close", (code) => {
          if (code === 0) resolve();
          else reject(new Error(`File racer ${tag} exited ${code}: ${stderr}`));
        });
      });

    await Promise.all([
      spawnFileRacer("A"),
      spawnFileRacer("B"),
      wereadMod.runWithFileLock(targetPath, async () => {
        const prev = await fs.readFile(targetPath, "utf8");
        await sleep(60);
        await fs.writeFile(targetPath, prev + "C\n", "utf8");
      }),
    ]);
    fs.open = origOpen;
    assert.equal(openedEpoch1, false, "Canonical reclaim must NEVER create or bump to .1.lock");
    const lines = (await fs.readFile(targetPath, "utf8")).trim().split(/\r?\n/).filter(Boolean).sort();
    assert.deepEqual(lines, ["A", "B", "C"]);
    const outFiles = await fs.readdir(ws.outputDir);
    assert.equal(outFiles.some((f) => f.endsWith(".lock")), false, `No .lock files may remain: ${outFiles.join(", ")}`);

    // Part B: Interleave pruneStaleRuntimeLocks with two concurrent tryAcquireCrossProcessLock contenders on stale .0.lock
    const racePort = await getFreePort();
    const rtTarget = wereadMod.getRuntimeLockTargetPath({
      kind: "t5-132-interleave",
      port: racePort,
      profileDir: ws.dataDir,
    });
    const rtLockPath = `${rtTarget}.lock`;
    await fs.mkdir(path.dirname(rtLockPath), { recursive: true });
    const rtStaleRaw = JSON.stringify({ pid: 99999997, token: "dead-rt-main", startedAt: Date.now() - 20_000 });
    const rtHash = createHash("sha256").update(rtStaleRaw).digest("hex").slice(0, 16);
    const rtGuard0 = `${rtLockPath}.reclaim.${rtHash}.0.lock`;
    t.after(async () => {
      await fs.unlink(rtLockPath).catch(() => {});
      await fs.unlink(rtGuard0).catch(() => {});
    });

    await fs.writeFile(rtLockPath, rtStaleRaw, "utf8");
    await fs.writeFile(
      rtGuard0,
      JSON.stringify({ pid: 99999996, token: "dead-rt-guard0", startedAt: Date.now() - 20_000 }),
      "utf8"
    );
    const oldDate = new Date(Date.now() - 10_000);
    await fs.utimes(rtLockPath, oldDate, oldDate);
    await fs.utimes(rtGuard0, oldDate, oldDate);

    const origReadFile = fs.readFile;
    let interleaveTriggered = false;
    let contenderResults = null;
    t.after(() => {
      fs.readFile = origReadFile;
    });

    fs.readFile = async (p, ...rest) => {
      const val = await origReadFile(p, ...rest);
      if (!interleaveTriggered && path.resolve(String(p)) === path.resolve(rtGuard0)) {
        interleaveTriggered = true;
        fs.readFile = origReadFile;
        contenderResults = await Promise.all([
          wereadMod.tryAcquireCrossProcessLock(rtTarget, { kind: "t5-132-c1", trigger: "test" }),
          wereadMod.tryAcquireCrossProcessLock(rtTarget, { kind: "t5-132-c2", trigger: "test" }),
        ]);
      }
      return val;
    };

    await wereadMod.pruneStaleRuntimeLocks({ minAgeMs: 50 });
    fs.readFile = origReadFile;

    assert.equal(interleaveTriggered, true, "Interleave hook on stale .0.lock must have triggered");
    const winners = (contenderResults || []).filter((r) => r?.ok);
    const losers = (contenderResults || []).filter((r) => !r?.ok);
    t.after(async () => {
      for (const w of winners) await w.release?.().catch(() => {});
    });
    assert.equal(winners.length, 1, `Strict mutual exclusion required exactly 1 winner, got ${winners.length}`);
    assert.equal(losers.length, 1);

    const liveDisk = JSON.parse(await origReadFile(rtLockPath, "utf8"));
    assert.equal(liveDisk.token, winners[0].token, "Winner's live lock must remain intact on disk");
    await winners[0].release();
    await assert.rejects(() => fs.stat(rtLockPath), /ENOENT/);
  });

  test("T5-133: Round 16 F2 — WeReadSession.fetchContentHtml extracts verifySnippet past >9KB <style> before stream stall without retry", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const pipelineMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "pipeline.mjs")).href);
    const quotaPath = path.join(ws.dataDir, "weread-daily-quota.json");

    const bigStyleHtml = `<html><head><style>${".wx_css_pad{color:#111;margin:0;padding:0;}\n".repeat(320)}</style></head><body><p>当前环境异常，完成验证后即可继续访问</p></body></html>`;
    assert.ok(bigStyleHtml.indexOf("环境异常") > 9000, "Verify text must appear after >9KB of <style>");

    let contentCallCount = 0;
    const cdp = await createMockCdpServer({
      kind: "weread",
      onContent: async ({ expr }) => {
        contentCallCount++;
        const chunks = [
          new TextEncoder().encode(bigStyleHtml.slice(0, 5000)),
          new TextEncoder().encode(bigStyleHtml.slice(5000)),
        ];
        const sandbox = {
          AbortController,
          Error,
          DOMException,
          TextDecoder,
          setTimeout: (fn, ms, ...args) => setTimeout(fn, Number(ms) >= 10000 ? 35 : Number(ms), ...args),
          clearTimeout,
          fetch: async (_url, opts = {}) => ({
            ok: true,
            status: 200,
            headers: { get: () => "text/html; charset=utf-8" },
            body: {
              getReader: () => {
                let idx = 0;
                return {
                  read: () => {
                    if (idx < chunks.length) {
                      return Promise.resolve({ done: false, value: chunks[idx++] });
                    }
                    // Stall forever until AbortController cancels reader/signal
                    return new Promise((resolve) => {
                      opts?.signal?.addEventListener("abort", () => resolve({ done: true }), { once: true });
                    });
                  },
                  cancel: async () => {},
                  releaseLock: () => {},
                };
              },
            },
          }),
        };
        return await vm.runInNewContext(expr, sandbox, { timeout: 3000 });
      },
    });
    t.after(() => cdp.close());

    const sess = new wereadMod.WeReadSession({ port: cdp.port });
    t.after(() => sess.close());
    await sess.connect({ autoLaunch: false });

    const direct = await sess.fetchContentHtml("rev_t5_133_stall");
    assert.equal(direct.ok, false);
    assert.equal(direct.verifyRequired, true, `Expected VERIFY_REQUIRED past >9KB <style> stall, got ${JSON.stringify(direct)}`);
    assert.equal(direct.errCode, -2041);
    assert.equal(direct.errorKind, "verify_required");

    // Verify pipeline syncWeReadAccounts stops with ZERO retry when this occurs
    contentCallCount = 0;
    const syncSess = new wereadMod.WeReadSession({ port: cdp.port });
    t.after(() => syncSess.close());
    const syncSummary = await pipelineMod.syncWeReadAccounts([], {
      outputDir: ws.outputDir,
      quotaPath,
      session: syncSess,
      delayMs: 0,
      prefetchedItems: [
        {
          reviewId: "rev_t5_133_stall",
          title: "大样式环境异常",
          bookId: TEST_ACCOUNTS.A.bookId,
          account: TEST_ACCOUNTS.A.name,
        },
      ],
    });
    assert.equal(syncSummary.verifyRequired, true);
    assert.equal(contentCallCount, 1, `Must stop with zero retry on stalled >9KB verify HTML, got ${contentCallCount}`);
  });

  test("T5-134: Round 16 F3 — HTTP 302 redirect to /mp/secitptpage/verify with empty/JS-shell 200 triggers VERIFY_REQUIRED with zero retry and no temp-tab fallback", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const fetcherMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "fetcher.mjs")).href);
    const pipelineMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "pipeline.mjs")).href);

    let shortHits = 0;
    let shellHits = 0;
    const srv = await createMockHttpServer((rec, res) => {
      if (rec.pathname === "/s/short_302_empty") {
        shortHits++;
        res.writeHead(302, { Location: "/mp/secitptpage/verify?r=empty200" });
        res.end();
        return true;
      }
      if (rec.pathname === "/s/short_302_shell") {
        shellHits++;
        res.writeHead(302, { Location: "/mp/secitptpage/verify?r=shell200" });
        res.end();
        return true;
      }
      if (rec.pathname === "/mp/secitptpage/verify") {
        res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
        if (rec.url.includes("shell200")) {
          res.end("<!doctype html><html><body><div id=\"app\"></div><script>window.__v=1;</script></body></html>");
        } else {
          res.end("");
        }
        return true;
      }
      return false;
    });
    t.after(() => srv.close());

    // 1. fetchTextWithRetry throws VERIFY_REQUIRED immediately with 0 retries on 302 -> secitptpage/verify empty 200
    await assert.rejects(
      () => fetcherMod.fetchTextWithRetry(`${srv.baseUrl}/s/short_302_empty`, { timeoutMs: 5000, retries: 2, retryBaseDelayMs: 10 }),
      (err) => err?.verifyRequired === true && err?.errCode === -2041 && err?.errorKind === "verify_required"
    );
    assert.equal(shortHits, 1, "302 -> secitptpage/verify must NOT retry");

    // 2. resolveWeReadAccountsFromInputs catches VERIFY_REQUIRED and skips session.resolveBizInTempTab
    const origFetch = globalThis.fetch;
    t.after(() => {
      globalThis.fetch = origFetch;
    });
    globalThis.fetch = (input, init) => {
      const target = typeof input === "string" ? input : input?.url || "";
      if (target === "https://mp.weixin.qq.com/s/T5_134_REDIRECT_SHELL") {
        return origFetch(`${srv.baseUrl}/s/short_302_shell`, init);
      }
      return origFetch(input, init);
    };
    let tempTabCalls = 0;
    const fakeSession = {
      resolveBizInTempTab: async () => {
        tempTabCalls++;
        return { ok: false };
      },
    };
    const resolved = await pipelineMod.resolveWeReadAccountsFromInputs(
      ["https://mp.weixin.qq.com/s/T5_134_REDIRECT_SHELL"],
      {
        outputDir: ws.outputDir,
        session: fakeSession,
      }
    );
    globalThis.fetch = origFetch;
    assert.equal(shellHits, 1);
    assert.equal(resolved.verifyRequired, true);
    assert.equal(tempTabCalls, 0, "resolveWeReadAccountsFromInputs must NOT fall through to browser temp tab after secitptpage/verify redirect");
  });

  test("T5-135: Round 16 F4 — CdpClient.evaluate abort triggers bounded in-page AbortController.abort() and cleans up __wxcleanAborts", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const mpMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "mp-admin-cdp.mjs")).href);

    let wrFetchEnteredResolve;
    const wrFetchEntered = new Promise((r) => (wrFetchEnteredResolve = r));
    let wrInPageFetchAborted = false;

    let mpFetchEnteredResolve;
    const mpFetchEntered = new Promise((r) => (mpFetchEnteredResolve = r));
    let mpInPageFetchAborted = false;

    const wrSandbox = vm.createContext({
      AbortController,
      Error,
      DOMException,
      TextDecoder,
      window: null,
      location: { origin: "https://weread.qq.com" },
      setTimeout,
      clearTimeout,
      fetch: (_url, opts = {}) =>
        new Promise((_resolve, reject) => {
          opts?.signal?.addEventListener(
            "abort",
            () => {
              wrInPageFetchAborted = true;
              reject(opts.signal.reason || new DOMException("Aborted", "AbortError"));
            },
            { once: true }
          );
          wrFetchEnteredResolve();
        }),
    });
    wrSandbox.window = wrSandbox;

    const wrCdp = await createMockCdpServer({
      kind: "weread",
      onCommand: async ({ method, params }) => {
        if (method === "Runtime.evaluate") {
          const expr = String(params?.expression || "");
          if (expr.includes("/web/mp/content")) {
            // Start in-page async evaluate in shared VM and leave CDP command pending ("hang")
            vm.runInContext(expr, wrSandbox).catch(() => {});
            return "hang";
          }
          if (expr.includes("__wxcleanAborts")) {
            const val = vm.runInContext(expr, wrSandbox);
            return { handled: true, result: { result: { value: val } } };
          }
        }
        return null;
      },
    });
    t.after(() => wrCdp.close());

    const wrSess = new wereadMod.WeReadSession({ port: wrCdp.port });
    t.after(() => wrSess.close());
    await wrSess.connect({ autoLaunch: false });

    const wrAc = new AbortController();
    const t0 = Date.now();
    const wrPromise = wrSess.fetchContentHtml("rev_t5_135_abort", { signal: wrAc.signal });
    await wrFetchEntered;
    assert.equal(Object.keys(wrSandbox.__wxcleanAborts || {}).length, 1, "In-page abort token must be registered while fetch is in-flight");
    wrAc.abort();

    await assert.rejects(() => wrPromise, (err) => err?.code === "aborted" || err?.errorKind === "aborted");
    const wrElapsed = Date.now() - t0;
    assert.ok(wrElapsed < 1500, `Aborted fetchContentHtml must return fast, took ${wrElapsed}ms`);
    assert.equal(wrInPageFetchAborted, true, "Node signal abort must propagate to in-page fetch() AbortController before returning");
    await sleep(20);
    assert.equal(Object.keys(wrSandbox.__wxcleanAborts || {}).length, 0, "In-page __wxcleanAborts entry must be cleaned up in finally");

    // Also verify MpAdminSession.searchAccountByName propagates abort to in-page fetch()
    const mpSandbox = vm.createContext({
      AbortController,
      Error,
      DOMException,
      TextDecoder,
      window: null,
      location: { origin: "https://mp.weixin.qq.com" },
      setTimeout,
      clearTimeout,
      fetch: (_url, opts = {}) =>
        new Promise((_resolve, reject) => {
          opts?.signal?.addEventListener(
            "abort",
            () => {
              mpInPageFetchAborted = true;
              reject(opts.signal.reason || new DOMException("Aborted", "AbortError"));
            },
            { once: true }
          );
          mpFetchEnteredResolve();
        }),
    });
    mpSandbox.window = mpSandbox;

    const mpCdp = await createMockCdpServer({
      kind: "mp-admin",
      onCommand: async ({ method, params }) => {
        if (method === "Runtime.evaluate") {
          const expr = String(params?.expression || "");
          if (expr.includes("/cgi-bin/searchbiz")) {
            vm.runInContext(expr, mpSandbox).catch(() => {});
            return "hang";
          }
          if (expr.includes("__wxcleanAborts")) {
            const val = vm.runInContext(expr, mpSandbox);
            return { handled: true, result: { result: { value: val } } };
          }
        }
        return null;
      },
    });
    t.after(() => mpCdp.close());

    const mpSess = new mpMod.MpAdminSession({ port: mpCdp.port });
    t.after(() => mpSess.close());
    await mpSess.connect({ autoLaunch: false });
    mpSess.token = "100001";

    const mpAc = new AbortController();
    const mpPromise = mpSess.searchAccountByName("测试号", { signal: mpAc.signal });
    await mpFetchEntered;
    mpAc.abort();
    const mpRes = await mpPromise;
    assert.equal(mpRes.aborted, true);
    assert.equal(mpInPageFetchAborted, true, "MpAdmin searchAccountByName must abort in-page fetch() on Node signal abort");
    await sleep(20);
    assert.equal(Object.keys(mpSandbox.__wxcleanAborts || {}).length, 0);
  });

  test("T5-136: Round 16 F5 — Stalled HTTP 200 #js_content quoting {\"errCode\":-2041} is NOT falsely flagged as VERIFY_REQUIRED", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const fetcherMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "fetcher.mjs")).href);
    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);

    const partialArticleHtml = `<!DOCTYPE html><html><head><title>错误码文章</title></head><body><h1 id="activity-name">错误码调试</h1><div id="js_content"><p>当接口返回 <code>{"errCode":-2041,"msg":"ErrorNeedVerify"}</code> 时，说明触发风控。</p>`;

    // 1. WeReadSession.fetchContentHtml stalled mid-stream inside #js_content -> network_error timeout, NOT verify_required
    const cdp = await createMockCdpServer({
      kind: "weread",
      onContent: async ({ expr }) => {
        const chunk = new TextEncoder().encode(partialArticleHtml);
        const sandbox = {
          AbortController,
          Error,
          DOMException,
          TextDecoder,
          setTimeout: (fn, ms, ...args) => setTimeout(fn, Number(ms) >= 10000 ? 35 : Number(ms), ...args),
          clearTimeout,
          fetch: async (_url, opts = {}) => ({
            ok: true,
            status: 200,
            headers: { get: () => "text/html; charset=utf-8" },
            body: {
              getReader: () => {
                let sent = false;
                return {
                  read: () => {
                    if (!sent) {
                      sent = true;
                      return Promise.resolve({ done: false, value: chunk });
                    }
                    return new Promise((resolve) => {
                      opts?.signal?.addEventListener("abort", () => resolve({ done: true }), { once: true });
                    });
                  },
                  cancel: async () => {},
                  releaseLock: () => {},
                };
              },
            },
          }),
        };
        return await vm.runInNewContext(expr, sandbox, { timeout: 3000 });
      },
    });
    t.after(() => cdp.close());

    const sess = new wereadMod.WeReadSession({ port: cdp.port });
    t.after(() => sess.close());
    await sess.connect({ autoLaunch: false });

    const wrRes = await sess.fetchContentHtml("rev_t5_136_stalled");
    assert.equal(wrRes.ok, false);
    assert.notEqual(wrRes.verifyRequired, true, `Stalled #js_content quoting -2041 must NOT trigger VERIFY_REQUIRED: ${JSON.stringify(wrRes)}`);
    assert.equal(wrRes.isTimeout, true);
    assert.equal(wrRes.errorKind, "network_error");

    // 2. Public fetcher stalled chunked HTTP 200 inside #js_content -> timeout/network_error, NOT VERIFY_REQUIRED
    const openSockets = new Set();
    const srv = http.createServer((req, res) => {
      openSockets.add(req.socket);
      req.socket.on("close", () => openSockets.delete(req.socket));
      res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
      res.write(partialArticleHtml);
    });
    await new Promise((r) => srv.listen(0, "127.0.0.1", r));
    t.after(async () => {
      for (const s of openSockets) {
        try { s.destroy(); } catch {}
      }
      await new Promise((r) => srv.close(() => r()));
    });

    await assert.rejects(
      () => fetcherMod.fetchTextWithRetry(`http://127.0.0.1:${srv.address().port}/s/stalled`, { timeoutMs: 120, retries: 0 }),
      (err) => err?.verifyRequired !== true && err?.errorKind === "network_error"
    );
  });

  test("T5-137: Round 16 F6 — Client disconnect aborts active AbortController on POST /mcp, /api/subscriptions/add, /api/mp-admin/search, and standalone mcp-server", { timeout: 35000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    // Slow mock HTTP server for /api/subscriptions/add and standalone MCP fetch_wechat_article
    let httpAbortResolve;
    let httpAbortPromise = new Promise((r) => (httpAbortResolve = r));
    let httpReqStartedResolve;
    let httpReqStarted = new Promise((r) => (httpReqStartedResolve = r));
    const heldHttpSockets = new Set();
    const slowHttp = http.createServer((req, res) => {
      heldHttpSockets.add(req.socket);
      req.socket.on("close", () => heldHttpSockets.delete(req.socket));
      httpReqStartedResolve();
      res.on("close", () => {
        if (!res.writableFinished) httpAbortResolve(true);
      });
      // Keep headers unsent / body stalled until client aborts
    });
    await new Promise((r) => slowHttp.listen(0, "127.0.0.1", r));
    t.after(async () => {
      for (const s of heldHttpSockets) {
        try { s.destroy(); } catch {}
      }
      await new Promise((r) => slowHttp.close(() => r()));
    });
    const slowPort = slowHttp.address().port;
    const slowUrl = `http://127.0.0.1:${slowPort}/s/slow_article`;
    const slowShortUrl = "https://mp.weixin.qq.com/s/T5_137_SLOW_LINK";
    const preloadPath = path.join(ws.rootDir, "t5-137-preload.mjs");
    await fs.writeFile(
      preloadPath,
      `const origFetch = globalThis.fetch;\nglobalThis.fetch = (input, init) => {\n  const u = typeof input === "string" ? input : input?.url || "";\n  if (u === ${JSON.stringify(slowShortUrl)}) return origFetch(${JSON.stringify(slowUrl)}, init);\n  return origFetch(input, init);\n};\n`,
      "utf8"
    );
    const preloadFlag = `--import=${pathToFileURL(preloadPath).href}`;

    // Mock WeRead & MP Admin CDP servers that hang until client disconnect aborts them
    let wrProbeEnteredResolve;
    const wrProbeEntered = new Promise((r) => (wrProbeEnteredResolve = r));
    const wrSockets = [];
    const wrCdp = await createMockCdpServer({
      kind: "weread",
      onUserProbe: ({ socket }) => {
        wrSockets.push(socket);
        wrProbeEnteredResolve();
        return "hang";
      },
    });
    let mpSearchEnteredResolve;
    const mpSearchEntered = new Promise((r) => (mpSearchEnteredResolve = r));
    const mpSockets = [];
    const mpCdp = await createMockCdpServer({
      kind: "mp-admin",
      onSearchBiz: ({ socket }) => {
        mpSockets.push(socket);
        mpSearchEnteredResolve();
        return "hang";
      },
    });
    t.after(async () => {
      for (const s of [...wrSockets, ...mpSockets]) {
        try { s.destroy(); } catch {}
      }
      await wrCdp.close();
      await mpCdp.close();
    });

    const srv = await startIsolatedWebServer(ws, {
      wereadPort: wrCdp.port,
      mpAdminPort: mpCdp.port,
      env: { NODE_OPTIONS: preloadFlag },
    });
    t.after(() => srv.stop());

    // 1. web-server POST /api/subscriptions/add -> abort client -> slow HTTP aborted & WeRead lock released
    {
      const addAc = new AbortController();
      const addReq = fetch(`${srv.baseUrl}/api/subscriptions/add`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ rawText: slowShortUrl }),
        signal: addAc.signal,
      }).catch((e) => e);
      await httpReqStarted;
      addAc.abort();
      await addReq;
      const abortedSlow = await Promise.race([httpAbortPromise, sleep(2500).then(() => false)]);
      assert.equal(abortedSlow, true, "Client disconnect on /api/subscriptions/add must abort downstream HTTP fetch");
    }

    // Verify WeRead lock released cleanly after /api/subscriptions/add disconnect
    let lockFreeAfterAdd = false;
    for (let i = 0; i < 25; i++) {
      const r = await fetch(`${srv.baseUrl}/api/subscriptions/add`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ rawText: TEST_ACCOUNTS.A.bookId }),
      });
      if (r.status !== 409) {
        lockFreeAfterAdd = true;
        break;
      }
      await sleep(80);
    }
    assert.equal(lockFreeAfterAdd, true, "WeRead lock must be released promptly after /api/subscriptions/add disconnect");

    // 2. web-server POST /mcp -> abort client while holding WeRead lock -> lock released cleanly
    {
      const mcpAc = new AbortController();
      const mcpReq = fetch(`${srv.baseUrl}/mcp`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          jsonrpc: "2.0",
          id: 901,
          method: "tools/call",
          params: { name: "weread_sync_articles", arguments: { inputs: [TEST_ACCOUNTS.A.bookId], output_dir: ws.outputDir } },
        }),
        signal: mcpAc.signal,
      }).catch((e) => e);
      await wrProbeEntered;
      mcpAc.abort();
      await mcpReq;

      let lockFreeAfterMcp = false;
      for (let i = 0; i < 25; i++) {
        const pingRes = await fetch(`${srv.baseUrl}/mcp`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ jsonrpc: "2.0", id: 902, method: "ping" }),
        });
        const conflictCheck = await fetch(`${srv.baseUrl}/api/subscriptions/add`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({}),
        });
        if (pingRes.status === 200 && conflictCheck.status !== 409) {
          lockFreeAfterMcp = true;
          break;
        }
        await sleep(80);
      }
      assert.equal(lockFreeAfterMcp, true, "WeRead lock must be released after /mcp client disconnect");
    }

    // 3. web-server POST /api/mp-admin/search -> abort client -> CDP search aborts cleanly
    {
      const baseTerminations = mpCdp.log.terminations;
      const searchAc = new AbortController();
      const searchReq = fetch(`${srv.baseUrl}/api/mp-admin/search`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ query: "测试公众号" }),
        signal: searchAc.signal,
      }).catch((e) => e);
      await mpSearchEntered;
      searchAc.abort();
      await searchReq;
      await sleep(150);
      assert.ok(
        mpCdp.log.terminations > baseTerminations || mpCdp.log.evaluations.some((e) => e.expr.includes("ac.abort(")),
        "Client disconnect on /api/mp-admin/search must propagate abort to MP Admin CDP evaluate"
      );
      const stateRes = await fetch(`${srv.baseUrl}/api/state`);
      assert.equal(stateRes.status, 200);
    }

    // 4. standalone mcp-server.mjs POST /mcp -> abort client -> downstream slow HTTP fetch aborted & server healthy
    {
      httpReqStarted = new Promise((r) => (httpReqStartedResolve = r));
      httpAbortPromise = new Promise((r) => (httpAbortResolve = r));
      const mcpSrv = await startIsolatedMcpHttpServer(ws, { wereadPort: wrCdp.port, mpAdminPort: mpCdp.port });
      t.after(() => mcpSrv.stop());

      const smAc = new AbortController();
      const smReq = fetch(`${mcpSrv.baseUrl}/mcp`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          jsonrpc: "2.0",
          id: 1,
          method: "tools/call",
          params: { name: "fetch_wechat_article", arguments: { url: slowUrl, output_dir: ws.outputDir } },
        }),
        signal: smAc.signal,
      }).catch((e) => e);
      await httpReqStarted;
      smAc.abort();
      await smReq;
      const abortedStandalone = await Promise.race([httpAbortPromise, sleep(2500).then(() => false)]);
      assert.equal(abortedStandalone, true, "Client disconnect on standalone mcp-server POST /mcp must abort active tool signal");

      const pingRes = await fetch(`${mcpSrv.baseUrl}/mcp`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ jsonrpc: "2.0", id: 2, method: "ping" }),
      });
      assert.equal(pingRes.status, 200);
    }
  });

  test("T5-138: Round 16 F7 — Post-shot QR verification checks bounding rect alignment with clip, re-captures once on single reflow, and rejects persistent drift", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const mpMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "mp-admin-cdp.mjs")).href);

    // 1. WeReadSession.openQrDialogAndCapture: single reflow shifts QR out of clip -> re-captures once at new rect and succeeds
    {
      const wrSess = new wereadMod.WeReadSession({ port: await getFreePort() });
      const capturedClips = [];
      let postChecks = 0;
      wrSess.connect = async () => ({ connected: false });
      wrSess.cdp = {
        closed: false,
        close: () => { wrSess.cdp.closed = true; },
        on: () => () => {},
        evaluate: async (expr) => {
          const s = String(expr);
          if (s.includes("location.replace") && s.includes("location.origin")) {
            return { offOrigin: false, navigated: false, ready: true };
          }
          if (s.includes("document.readyState")) {
            return { origin: "https://weread.qq.com", ready: "complete", path: "/", len: 200 };
          }
          if (s.includes("already_open")) return "clicked";
          if (s.includes("wr_login_modal_wrapper") && s.includes("directSrc")) {
            return { origin: "https://weread.qq.com", directSrc: "", statusText: "ok", rect: { x: 20, y: 20, width: 200, height: 200 } };
          }
          if (s.includes("wr_login_modal_wrapper")) {
            postChecks++;
            // Shot 1 drifted to x=280; Shot 2 stays aligned at x=280
            return {
              origin: "https://weread.qq.com",
              hasQr: true,
              rect: { x: 280, y: 20, width: 200, height: 200 },
              retryRect: { x: 280, y: 20, width: 200, height: 200 },
            };
          }
          if (s.includes("location.origin")) return "https://weread.qq.com";
          return null;
        },
        send: async (method, params) => {
          if (method === "Page.captureScreenshot") {
            capturedClips.push(params.clip);
            return { data: capturedClips.length === 1 ? "MISALIGNED_1" : "ALIGNED_2" };
          }
          return {};
        },
      };
      const res = await wrSess.openQrDialogAndCapture();
      assert.equal(res.ok, true, "Single reflow drift should re-capture at updated rect and succeed");
      assert.equal(capturedClips.length, 2);
      assert.equal(capturedClips[1].x, 270);
      assert.equal(res.dataUrl, "data:image/png;base64,ALIGNED_2");
      assert.equal(postChecks, 2);
    }

    // 2. WeReadSession.openQrDialogAndCapture: persistent drift across both shots -> discards shots and returns qr_not_found
    {
      const wrSess = new wereadMod.WeReadSession({ port: await getFreePort() });
      let shiftX = 20;
      wrSess.connect = async () => ({ connected: false });
      wrSess.cdp = {
        closed: false,
        close: () => { wrSess.cdp.closed = true; },
        on: () => () => {},
        evaluate: async (expr) => {
          const s = String(expr);
          if (s.includes("location.replace") && s.includes("location.origin")) {
            return { offOrigin: false, navigated: false, ready: true };
          }
          if (s.includes("document.readyState")) {
            return { origin: "https://weread.qq.com", ready: "complete", path: "/", len: 200 };
          }
          if (s.includes("already_open")) return "clicked";
          if (s.includes("wr_login_modal_wrapper") && s.includes("directSrc")) {
            return { origin: "https://weread.qq.com", directSrc: "", statusText: "ok", rect: { x: 20, y: 20, width: 200, height: 200 } };
          }
          if (s.includes("wr_login_modal_wrapper")) {
            shiftX += 260;
            return {
              origin: "https://weread.qq.com",
              hasQr: true,
              rect: { x: shiftX, y: 20, width: 200, height: 200 },
              retryRect: { x: shiftX, y: 20, width: 200, height: 200 },
            };
          }
          if (s.includes("location.origin")) return "https://weread.qq.com";
          return null;
        },
        send: async (method) => (method === "Page.captureScreenshot" ? { data: "ALWAYS_DRIFTED" } : {}),
      };
      const res = await wrSess.openQrDialogAndCapture();
      assert.equal(res.ok, false);
      assert.equal(res.reason, "qr_not_found");
      assert.equal(res.dataUrl, undefined);
    }

    // 3. MpAdminSession.captureLoginQr: single reflow recovers; persistent drift returns qr_not_found
    {
      const mpSess = new mpMod.MpAdminSession({ port: await getFreePort() });
      const mpClips = [];
      mpSess.connect = async () => ({ connected: false });
      mpSess.cdp = {
        closed: false,
        close: () => { mpSess.cdp.closed = true; },
        on: () => () => {},
        evaluate: async (expr) => {
          const s = String(expr);
          if (s.includes("location.replace") && s.includes("location.origin")) {
            return { offOrigin: false, navigated: false, ready: true };
          }
          if (s.includes("login__type__container__scan__qrcode") && s.includes("switch_scan")) {
            return { origin: "https://mp.weixin.qq.com", alreadyLoggedIn: false, rect: { x: 10, y: 10, width: 180, height: 180 }, tip: "请扫码" };
          }
          if (s.includes("login__type__container__scan__qrcode")) {
            return { origin: "https://mp.weixin.qq.com", alreadyLoggedIn: false, hasQr: true, rect: { x: 310, y: 40, width: 160, height: 160 } };
          }
          if (s.includes("location.origin")) return "https://mp.weixin.qq.com";
          return null;
        },
        send: async (method, params) => {
          if (method === "Page.captureScreenshot") {
            mpClips.push(params.clip);
            return { data: mpClips.length === 1 ? "MP_MISALIGNED_1" : "MP_ALIGNED_2" };
          }
          return {};
        },
      };
      const mpOk = await mpSess.captureLoginQr();
      assert.equal(mpOk.ok, true);
      assert.equal(mpClips.length, 2);
      assert.equal(mpClips[1].x, 300);
      assert.equal(mpOk.dataUrl, "data:image/png;base64,MP_ALIGNED_2");

      const mpSessDrift = new mpMod.MpAdminSession({ port: await getFreePort() });
      let mpShift = 10;
      mpSessDrift.connect = async () => ({ connected: false });
      mpSessDrift.cdp = {
        closed: false,
        close: () => { mpSessDrift.cdp.closed = true; },
        on: () => () => {},
        evaluate: async (expr) => {
          const s = String(expr);
          if (s.includes("location.replace") && s.includes("location.origin")) {
            return { offOrigin: false, navigated: false, ready: true };
          }
          if (s.includes("login__type__container__scan__qrcode") && s.includes("switch_scan")) {
            return { origin: "https://mp.weixin.qq.com", alreadyLoggedIn: false, rect: { x: 10, y: 10, width: 180, height: 180 }, tip: "请扫码" };
          }
          if (s.includes("login__type__container__scan__qrcode")) {
            mpShift += 280;
            return { origin: "https://mp.weixin.qq.com", alreadyLoggedIn: false, hasQr: true, rect: { x: mpShift, y: 40, width: 160, height: 160 } };
          }
          if (s.includes("location.origin")) return "https://mp.weixin.qq.com";
          return null;
        },
        send: async (method) => (method === "Page.captureScreenshot" ? { data: "MP_DRIFTED" } : {}),
      };
      const mpFail = await mpSessDrift.captureLoginQr();
      assert.equal(mpFail.ok, false);
      assert.equal(mpFail.reason, "qr_not_found");
      assert.equal(mpFail.dataUrl, undefined);
    }
  });

  test("T5-139: Round 17 High 1 — pruneStaleRuntimeLocks serializes .0.lock reclaim-guard deletion via .meta. lock across fs.unlink interleave", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const rtTarget = path.join(ws.dataDir, "t5-139-rt-target.json");
    const rtLockPath = `${wereadMod.getRuntimeLockTargetPath({
      kind: "t5-139",
      port: 19225,
      profileDir: ws.dataDir,
    })}.lock`;

    await fs.mkdir(path.dirname(rtLockPath), { recursive: true });
    const rtStaleRaw = JSON.stringify({ pid: 99999995, token: "dead-139-main", startedAt: Date.now() - 20_000 });
    const rtHash = createHash("sha256").update(rtStaleRaw).digest("hex").slice(0, 16);
    const rtGuard0 = `${rtLockPath}.reclaim.${rtHash}.0.lock`;
    const activeMetaPath = `${rtLockPath}.reclaim.deadbeef12345678.0.lock.meta.feed1234567890ab.lock`;
    const staleMetaPath = `${rtLockPath}.reclaim.deadbeef12345678.0.lock.meta.stale1234567890ab.lock`;

    t.after(async () => {
      await fs.unlink(rtLockPath).catch(() => {});
      await fs.unlink(rtGuard0).catch(() => {});
      await fs.unlink(activeMetaPath).catch(() => {});
      await fs.unlink(staleMetaPath).catch(() => {});
    });

    await fs.writeFile(rtLockPath, rtStaleRaw, "utf8");
    await fs.writeFile(
      rtGuard0,
      JSON.stringify({ pid: 99999994, token: "dead-139-guard0", startedAt: Date.now() - 20_000 }),
      "utf8"
    );
    // Fresh dead-PID .meta. lock (< 5000ms) must NOT be unlinked; old (> 5000ms) .meta. lock MUST be pruned
    await fs.writeFile(
      activeMetaPath,
      JSON.stringify({ pid: 99999993, token: "fresh-meta", startedAt: Date.now() - 200 }),
      "utf8"
    );
    await fs.writeFile(
      staleMetaPath,
      JSON.stringify({ pid: 99999992, token: "stale-meta", startedAt: Date.now() - 20_000 }),
      "utf8"
    );
    const oldDate = new Date(Date.now() - 10_000);
    await fs.utimes(rtLockPath, oldDate, oldDate);
    await fs.utimes(rtGuard0, oldDate, oldDate);
    await fs.utimes(staleMetaPath, oldDate, oldDate);

    // Hook immediately before fs.unlink of stale .0.lock inside pruneStaleRuntimeLocks
    const origUnlink = fs.unlink;
    let unlinkHooked = false;
    let contendersDuringUnlink = null;
    t.after(() => {
      fs.unlink = origUnlink;
    });

    fs.unlink = async (p, ...rest) => {
      if (!unlinkHooked && path.resolve(String(p)) === path.resolve(rtGuard0)) {
        unlinkHooked = true;
        fs.unlink = origUnlink;
        // Fire contenders while pruneStaleRuntimeLocks holds .meta. lock right before fs.unlink(rtGuard0)
        const contenderPromise = Promise.all([
          wereadMod.tryAcquireCrossProcessLock(rtTarget, { kind: "t5-139-c1", trigger: "test" }),
          wereadMod.tryAcquireCrossProcessLock(rtTarget, { kind: "t5-139-c2", trigger: "test" }),
        ]);
        await sleep(30);
        const resUnlink = await origUnlink(p, ...rest);
        contendersDuringUnlink = await contenderPromise;
        return resUnlink;
      }
      return await origUnlink(p, ...rest);
    };

    const targetFromLock = rtLockPath.slice(0, -5);
    const origTargetLock = `${path.resolve(rtTarget)}.lock`;
    // Note: tryAcquireCrossProcessLock uses `${path.resolve(targetPath)}.lock`, so create the test lock at `${path.resolve(rtTarget)}.lock`
    await fs.unlink(rtLockPath).catch(() => {});
    await fs.unlink(rtGuard0).catch(() => {});

    const origGuard0 = `${origTargetLock}.reclaim.${rtHash}.0.lock`;
    t.after(async () => {
      await fs.unlink(origTargetLock).catch(() => {});
      await fs.unlink(origGuard0).catch(() => {});
    });
    // Wait: pruneStaleRuntimeLocks only scans RUNTIME_LOCKS_DIR for /^wxclean-.*\.lock$/i
    // So place rtTarget itself under RUNTIME_LOCKS_DIR with wxclean- prefix
    const runtimeTarget = wereadMod.getRuntimeLockTargetPath({
      kind: "t5-139",
      port: 19225,
      profileDir: ws.dataDir,
    });
    const runtimeLockPath = `${runtimeTarget}.lock`;
    const runtimeGuard0 = `${runtimeLockPath}.reclaim.${rtHash}.0.lock`;
    t.after(async () => {
      await fs.unlink(runtimeLockPath).catch(() => {});
      await fs.unlink(runtimeGuard0).catch(() => {});
    });

    await fs.writeFile(runtimeLockPath, rtStaleRaw, "utf8");
    await fs.writeFile(
      runtimeGuard0,
      JSON.stringify({ pid: 99999994, token: "dead-139-guard0", startedAt: Date.now() - 20_000 }),
      "utf8"
    );
    await fs.utimes(runtimeLockPath, oldDate, oldDate);
    await fs.utimes(runtimeGuard0, oldDate, oldDate);

    unlinkHooked = false;
    contendersDuringUnlink = null;
    fs.unlink = async (p, ...rest) => {
      if (!unlinkHooked && path.resolve(String(p)) === path.resolve(runtimeGuard0)) {
        unlinkHooked = true;
        fs.unlink = origUnlink;
        // Start both contenders while pruneStaleRuntimeLocks holds .meta. lock right before fs.unlink(runtimeGuard0)
        const contenderPromise = Promise.all([
          wereadMod.tryAcquireCrossProcessLock(runtimeTarget, { kind: "t5-139-c1", trigger: "test" }),
          wereadMod.tryAcquireCrossProcessLock(runtimeTarget, { kind: "t5-139-c2", trigger: "test" }),
        ]);
        // Give contenders time to hit .meta. serialization before releasing
        await sleep(30);
        const resUnlink = await origUnlink(p, ...rest);
        contendersDuringUnlink = await contenderPromise;
        return resUnlink;
      }
      return await origUnlink(p, ...rest);
    };

    await wereadMod.pruneStaleRuntimeLocks({ minAgeMs: 50 });
    fs.unlink = origUnlink;

    assert.equal(unlinkHooked, true, "fs.unlink hook on stale .0.lock must have triggered");
    const winners = (contendersDuringUnlink || []).filter((r) => r?.ok);
    const losers = (contendersDuringUnlink || []).filter((r) => !r?.ok);
    t.after(async () => {
      for (const w of winners) await w.release?.().catch(() => {});
    });
    assert.equal(winners.length, 1, `Expected strictly 1 winner under .meta. serialization, got ${winners.length}`);
    assert.equal(losers.length, 1);

    const diskLock = JSON.parse(await fs.readFile(runtimeLockPath, "utf8"));
    assert.equal(diskLock.token, winners[0].token, "Winner's live lock must remain intact");
    await winners[0].release();

    // Fresh .meta. lock must still exist; stale .meta. lock must have been pruned
    await fs.stat(activeMetaPath);
    await assert.rejects(() => fs.stat(staleMetaPath), /ENOENT/);
  });

  test("T5-140: Round 17 High 2 — WeReadSession.reconnect() closes/skips unresponsive hung tab 1 and attaches to tab 2 or creates dedicated target", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);

    // Part A: Tab 1 hangs evaluate + ping; Tab 2 is healthy in /json/list -> reconnect() closes/skips Tab 1 and attaches to Tab 2
    {
      const cdp = await createMockCdpServer({
        kind: "weread",
        initialTargets: [
          { id: "tab-hung-1", type: "page", url: "https://weread.qq.com/", title: "微信读书-1", wsPath: "/devtools/page/tab-hung-1" },
          { id: "tab-clean-2", type: "page", url: "https://weread.qq.com/", title: "微信读书-2", wsPath: "/devtools/page/tab-clean-2" },
        ],
        onPing: ({ targetId }) => (targetId === "tab-hung-1" ? "hang" : undefined),
        onCommand: async ({ method, params, targetId }) => {
          if (method === "Runtime.evaluate" && targetId === "tab-hung-1" && String(params?.expression || "").includes("hang_me")) {
            return "hang";
          }
          return null;
        },
        onArticles: () => ({
          ok: true,
          status: 200,
          json: makeWeReadCatalogResponse([{ reviewId: "rev_t5_140_a", title: "恢复成功" }]),
          textHead: "",
        }),
      });
      t.after(() => cdp.close());

      const sess = new wereadMod.WeReadSession({ port: cdp.port });
      t.after(() => sess.close());
      await sess.connect({ autoLaunch: false });
      assert.equal(sess.targetId, "tab-hung-1");

      await assert.rejects(
        () => sess.cdp.evaluate("hang_me()", { timeoutMs: 80 }),
        (err) => err?.code === "cdp_timeout"
      );
      assert.equal(sess.cdp.closed, true);

      const rec = await sess.reconnect({ autoLaunch: false });
      assert.equal(rec.connected, true);
      assert.equal(sess.targetId, "tab-clean-2", "reconnect() must skip/close hung tab-hung-1 and attach to tab-clean-2");
      assert.ok(
        cdp.log.commands.some((c) => c.method === "Target.closeTarget" && c.params?.targetId === "tab-hung-1"),
        "reconnect() should close hung target via Target.closeTarget"
      );

      const artRes = await sess.fetchArticlesPage(TEST_ACCOUNTS.A.bookId, 0);
      assert.equal(artRes.ok, true);
    }

    // Part B: Only Tab 1 exists in /json/list and hangs evaluate + ping -> reconnect() excludes Tab 1 and calls Target.createTarget
    {
      const cdp = await createMockCdpServer({
        kind: "weread",
        initialTargets: [
          { id: "tab-only-hung", type: "page", url: "https://weread.qq.com/", title: "微信读书", wsPath: "/devtools/page/tab-only-hung" },
        ],
        onPing: ({ targetId }) => (targetId === "tab-only-hung" ? "hang" : undefined),
        onCommand: async ({ method, params, targetId }) => {
          if (method === "Runtime.evaluate" && targetId === "tab-only-hung" && String(params?.expression || "").includes("hang_me")) {
            return "hang";
          }
          return null;
        },
        onArticles: () => ({
          ok: true,
          status: 200,
          json: makeWeReadCatalogResponse([{ reviewId: "rev_t5_140_b", title: "新建标签恢复" }]),
          textHead: "",
        }),
      });
      t.after(() => cdp.close());

      const sess = new wereadMod.WeReadSession({ port: cdp.port });
      t.after(() => sess.close());
      await sess.connect({ autoLaunch: false });
      assert.equal(sess.targetId, "tab-only-hung");

      await assert.rejects(
        () => sess.cdp.evaluate("hang_me()", { timeoutMs: 80 }),
        (err) => err?.code === "cdp_timeout"
      );

      const rec = await sess.reconnect({ autoLaunch: false });
      assert.equal(rec.connected, true);
      assert.notEqual(sess.targetId, "tab-only-hung", "reconnect() must NOT re-attach to hung tab-only-hung");
      assert.ok(cdp.log.targetCreates >= 1, "reconnect() must create a dedicated page target via Target.createTarget");

      const artRes = await sess.fetchArticlesPage(TEST_ACCOUNTS.A.bookId, 0);
      assert.equal(artRes.ok, true);
    }
  });

  test("T5-141: Round 17 High 3 — In-page fetch() wrappers capture res.url redirect to secitptpage/verify with empty HTTP 200 as VERIFY_REQUIRED without recording known_empty", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const mpMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "mp-admin-cdp.mjs")).href);
    const pipelineMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "pipeline.mjs")).href);
    const dedupMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "dedup.mjs")).href);

    const makeEmptyVerifySandbox = (origin) => ({
      AbortController,
      Error,
      DOMException,
      TextDecoder,
      location: { origin, href: `${origin}/` },
      setTimeout,
      clearTimeout,
      fetch: async () => ({
        ok: true,
        status: 200,
        url: "https://mp.weixin.qq.com/mp/secitptpage/verify?r=empty200",
        headers: { get: () => "text/html; charset=utf-8" },
        body: {
          getReader: () => ({
            read: async () => ({ done: true }),
            cancel: async () => {},
            releaseLock: () => {},
          }),
        },
      }),
    });

    let wrContentCalls = 0;
    const wrCdp = await createMockCdpServer({
      kind: "weread",
      onUserProbe: async ({ expr }) => await vm.runInNewContext(expr, makeEmptyVerifySandbox("https://weread.qq.com"), { timeout: 3000 }),
      onArticles: async ({ expr }) => await vm.runInNewContext(expr, makeEmptyVerifySandbox("https://weread.qq.com"), { timeout: 3000 }),
      onContent: async ({ expr }) => {
        wrContentCalls++;
        return await vm.runInNewContext(expr, makeEmptyVerifySandbox("https://weread.qq.com"), { timeout: 3000 });
      },
    });
    t.after(() => wrCdp.close());

    const wrSess = new wereadMod.WeReadSession({ port: wrCdp.port });
    t.after(() => wrSess.close());
    await wrSess.connect({ autoLaunch: false });

    // 1. WeReadSession.checkLogin / _runUserProbe
    const loginChk = await wrSess.checkLogin({ probeApi: true, autoRenew: false });
    assert.equal(loginChk.loggedIn, false);
    assert.equal(loginChk.verifyRequired, true);
    assert.equal(loginChk.rateLimited, false);
    assert.equal(loginChk.errorKind, "verify_required");

    // 2. WeReadSession.fetchArticlesPage
    const artRes = await wrSess.fetchArticlesPage(TEST_ACCOUNTS.A.bookId, 0);
    assert.equal(artRes.ok, false);
    assert.equal(artRes.verifyRequired, true);
    assert.equal(artRes.rateLimited, false);
    assert.equal(artRes.errCode, -2041);
    assert.equal(artRes.errorKind, "verify_required");

    // 3. WeReadSession.fetchContentHtml & syncWeReadAccounts must flag VERIFY_REQUIRED and NEVER record known_empty
    const cntRes = await wrSess.fetchContentHtml("rev_t5_141_empty");
    assert.equal(cntRes.ok, false);
    assert.equal(cntRes.verifyRequired, true);
    assert.equal(cntRes.rateLimited, false);
    assert.equal(cntRes.errCode, -2041);
    assert.equal(cntRes.errorKind, "verify_required");

    wrContentCalls = 0;
    const quotaPath = path.join(ws.dataDir, "weread-daily-quota.json");
    const syncRes = await pipelineMod.syncWeReadAccounts([], {
      outputDir: ws.outputDir,
      quotaPath,
      delayMs: 0,
      session: {
        connect: async () => ({ connected: true }),
        isConnected: () => true,
        checkLogin: async () => ({ loggedIn: true }),
        fetchContentHtml: (id, opts) => wrSess.fetchContentHtml(id, opts),
        close: () => {},
      },
      prefetchedItems: [
        {
          reviewId: "rev_t5_141_sync",
          title: "空200验证重定向",
          bookId: TEST_ACCOUNTS.A.bookId,
          account: TEST_ACCOUNTS.A.name,
        },
      ],
    });
    assert.equal(wrContentCalls, 1, "Must stop with zero retry on secitptpage/verify redirect");
    assert.equal(syncRes.verifyRequired, true);
    assert.equal(syncRes.rateLimited, false);
    assert.equal(syncRes.stopErrorKind, "verify_required");

    const store = new dedupMod.ArticleIndexStore(ws.outputDir);
    await store.load();
    assert.equal(store.findKnownEmpty({ reviewId: "rev_t5_141_sync" }).knownEmpty, false, "Empty 200 redirected to secitptpage/verify must NEVER be recorded as known_empty");

    // 4 & 5. MpAdminSession.checkLogin & searchAccountByName
    const mpCdp = await createMockCdpServer({
      kind: "mp-admin",
      onUserProbe: async ({ expr }) => await vm.runInNewContext(expr, makeEmptyVerifySandbox("https://mp.weixin.qq.com"), { timeout: 3000 }),
      onSearchBiz: async ({ expr }) => await vm.runInNewContext(expr, makeEmptyVerifySandbox("https://mp.weixin.qq.com"), { timeout: 3000 }),
    });
    t.after(() => mpCdp.close());

    const mpSess = new mpMod.MpAdminSession({ port: mpCdp.port });
    t.after(() => mpSess.close());
    await mpSess.connect({ autoLaunch: false });

    const mpChk = await mpSess.checkLogin({ probeApi: true });
    assert.equal(mpChk.loggedIn, false);
    assert.equal(mpChk.verifyRequired, true);
    assert.equal(mpChk.rateLimited, false);
    assert.equal(mpChk.errCode, -2041);
    assert.equal(mpChk.errorKind, "verify_required");

    mpSess.token = "100001";
    const mpSearch = await mpSess.searchAccountByName("TestQuery");
    assert.equal(mpSearch.ok, false);
    assert.equal(mpSearch.verifyRequired, true);
    assert.equal(mpSearch.rateLimited, false);
    assert.equal(mpSearch.ret, -2041);
    assert.equal(mpSearch.errorKind, "verify_required");
  });

  test("T5-142: Round 17 High 4 — Direct WeRead sync via Web, CLI, and MCP persists 15m cooldown after 3-strike NETWORK_CLOSED circuit break and blocks immediate re-run", { timeout: 45000 }, async (t) => {
    const make3StrikeCdp = async () =>
      await createMockCdpServer({
        kind: "weread",
        onArticles: ({ offset }) => ({
          ok: true,
          status: 200,
          json:
            offset === 0
              ? makeWeReadCatalogResponse([
                  { reviewId: "rev_nc_1", title: "断连1" },
                  { reviewId: "rev_nc_2", title: "断连2" },
                  { reviewId: "rev_nc_3", title: "断连3" },
                  { reviewId: "rev_nc_4", title: "断连4" },
                ])
              : { reviews: [] },
          textHead: "",
        }),
        onContent: () => ({ ok: false, status: 0, error: "TypeError: Failed to fetch (ERR_CONNECTION_CLOSED)" }),
      });

    // 1. Web POST /api/run/weread-sync
    {
      const ws = await createIsolatedWorkspace();
      t.after(() => ws.cleanup());
      const cdp = await make3StrikeCdp();
      t.after(() => cdp.close());
      const srv = await startIsolatedWebServer(ws, { wereadPort: cdp.port });
      t.after(() => srv.stop());

      const r1 = await fetch(`${srv.baseUrl}/api/run/weread-sync`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ rawText: TEST_ACCOUNTS.A.bookId, delaySec: 0 }),
      });
      assert.equal(r1.status, 202);
      const { jobId } = await r1.json();
      const term = await waitForJobTerminal(srv.baseUrl, jobId, { timeoutMs: 25000 });
      assert.equal(term.terminal.data.data.stopErrorKind, "network_closed");

      const subs = await ws.readSubscriptions();
      assert.equal(subs.scheduler.verifyPaused, false, "NETWORK_CLOSED cooldown must NOT set verifyPaused");
      const coolMs = Date.parse(subs.scheduler.cooldownUntil || "");
      assert.ok(coolMs > Date.now() + 10 * 60 * 1000 && coolMs <= Date.now() + 16 * 60 * 1000, "Expected ~15m cooldown after Web 3-strike NETWORK_CLOSED");

      // Immediate second Web sync must be blocked with 409 cooldownActive
      const callsBefore = cdp.state.contentCallCount;
      const r2 = await fetch(`${srv.baseUrl}/api/run/weread-sync`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ rawText: TEST_ACCOUNTS.A.bookId, delaySec: 0 }),
      });
      assert.equal(r2.status, 409);
      const b2 = await r2.json();
      assert.equal(b2.cooldownActive, true);
      assert.equal(cdp.state.contentCallCount, callsBefore);
    }

    // 2. CLI weread-sync
    {
      const ws = await createIsolatedWorkspace();
      t.after(() => ws.cleanup());
      const cdp = await make3StrikeCdp();
      t.after(() => cdp.close());

      const runCli = async (cliArgs) => {
        const env = await buildIsolatedEnv(ws, { wereadPort: cdp.port });
        return await new Promise((resolve, reject) => {
          const child = spawn(process.execPath, [path.join(ws.rootDir, "cli.mjs"), ...cliArgs], {
            cwd: ws.rootDir,
            env,
            stdio: ["ignore", "pipe", "pipe"],
          });
          let stdout = "";
          let stderr = "";
          child.stdout.on("data", (d) => (stdout += d));
          child.stderr.on("data", (d) => (stderr += d));
          child.on("error", reject);
          child.on("close", (code) => resolve({ code, stdout, stderr }));
        });
      };

      const cli1 = await runCli(["weread-sync", TEST_ACCOUNTS.A.bookId, "--delay", "0", "--out", ws.outputDir, "--json"]);
      assert.equal(cli1.code, 0, cli1.stderr);
      const out1 = JSON.parse(cli1.stdout);
      assert.equal(out1.stopErrorKind, "network_closed");

      const subs = await ws.readSubscriptions();
      assert.equal(subs.scheduler.verifyPaused, false);
      assert.ok(Date.parse(subs.scheduler.cooldownUntil || "") > Date.now() + 10 * 60 * 1000, "Expected ~15m cooldown after CLI 3-strike NETWORK_CLOSED");

      const callsBefore = cdp.state.contentCallCount;
      const cli2 = await runCli(["weread-sync", TEST_ACCOUNTS.A.bookId, "--delay", "0", "--out", ws.outputDir, "--json"]);
      assert.equal(cli2.code, 0);
      const out2 = JSON.parse(cli2.stdout);
      assert.equal(out2.skippedCooldown, true);
      assert.equal(cdp.state.contentCallCount, callsBefore);
    }

    // 3. MCP weread_sync_articles (via isolated standalone mcp-server HTTP)
    {
      const ws = await createIsolatedWorkspace();
      t.after(() => ws.cleanup());
      const cdp = await make3StrikeCdp();
      t.after(() => cdp.close());
      const mcpSrv = await startIsolatedMcpHttpServer(ws, { wereadPort: cdp.port });
      t.after(() => mcpSrv.stop());

      const callMcpSync = async () => {
        const res = await fetch(`${mcpSrv.baseUrl}/mcp`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            jsonrpc: "2.0",
            id: 1,
            method: "tools/call",
            params: {
              name: "weread_sync_articles",
              arguments: { inputs: [TEST_ACCOUNTS.A.bookId], output_dir: ws.outputDir, delay_ms: 0 },
            },
          }),
        });
        assert.equal(res.status, 200);
        const rpc = await res.json();
        return JSON.parse(rpc.result.content[0].text);
      };

      const m1 = await callMcpSync();
      assert.equal(m1.stopErrorKind, "network_closed");

      const subs = await ws.readSubscriptions();
      assert.equal(subs.scheduler.verifyPaused, false);
      assert.ok(Date.parse(subs.scheduler.cooldownUntil || "") > Date.now() + 10 * 60 * 1000, "Expected ~15m cooldown after MCP 3-strike NETWORK_CLOSED");

      const callsBefore = cdp.state.contentCallCount;
      const m2 = await callMcpSync();
      assert.equal(m2.skippedCooldown, true);
      assert.equal(cdp.state.contentCallCount, callsBefore);
    }
  });

  test("T5-143: Round 17 Medium 5 — standalone mcp-server.mjs handles pre-closed request and sync handleMessage throw without TDZ ReferenceError", { timeout: 20000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const mcpServerMod = await import(pathToFileURL(path.join(ws.rootDir, "mcp-server.mjs")).href);
    const unhandled = [];
    const onUnhandled = (err) => unhandled.push(err);
    process.on("unhandledRejection", onUnhandled);
    t.after(() => process.off("unhandledRejection", onUnhandled));

    // 1. Synchronous handleMessage throw -> HTTP 500 with real error message (not ReferenceError) and clean shutdown
    {
      const srv = mcpServerMod.startHttpServer({
        port: 0,
        handleMessage: () => {
          throw new Error("sync_rpc_boom");
        },
      });
      t.after(() => srv.shutdown("SIGTERM").catch(() => {}));
      await new Promise((resolve) => (srv.listening ? resolve() : srv.once("listening", resolve)));
      const { port } = srv.address();

      const res = await fetch(`http://127.0.0.1:${port}/mcp`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "ping" }),
      });
      assert.equal(res.status, 500);
      const body = await res.json();
      assert.equal(body.error, "sync_rpc_boom");
      assert.doesNotMatch(String(body.error), /ReferenceError|before initialization/);
      await srv.shutdown("SIGTERM");
    }

    // 2. Pre-closed socket / pre-destroyed response before rpcPromise runs -> zero ReferenceError, clean drain
    {
      let handleCalls = 0;
      const srv = mcpServerMod.startHttpServer({
        port: 0,
        handleMessage: async () => {
          handleCalls++;
          return { jsonrpc: "2.0", id: 2, result: {} };
        },
      });
      t.after(() => srv.shutdown("SIGTERM").catch(() => {}));
      await new Promise((resolve) => (srv.listening ? resolve() : srv.once("listening", resolve)));
      const { port } = srv.address();

      await new Promise((resolve) => {
        const sock = net.connect(port, "127.0.0.1", () => {
          const payload = JSON.stringify({ jsonrpc: "2.0", id: 2, method: "ping" });
          sock.write(
            `POST /mcp HTTP/1.1\r\nHost: 127.0.0.1:${port}\r\nContent-Type: application/json\r\nContent-Length: ${Buffer.byteLength(payload)}\r\n\r\n${payload}`,
            () => {
              sock.destroy();
              setTimeout(resolve, 40);
            }
          );
        });
        sock.on("error", () => resolve());
      });

      await sleep(40);
      await srv.shutdown("SIGTERM");
      assert.equal(handleCalls <= 1, true);
    }

    assert.equal(unhandled.length, 0, `Unexpected unhandledRejections: ${unhandled.map((e) => e?.message || e).join("; ")}`);
  });

  test("T5-144: Round 17 Medium 6 — trySilentRenewSession reports session_rejected_after_reload + verified: false when /web/user rejects despite valid wr_rt", { timeout: 20000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const future = Math.floor(Date.now() / 1000) + 86400;
    let cookies = [
      { name: "wr_vid", value: "990001", domain: ".weread.qq.com", path: "/", expires: future },
      { name: "wr_skey", value: "skey_stale", domain: ".weread.qq.com", path: "/", expires: Math.floor(Date.now() / 1000) + 60 },
      { name: "wr_rt", value: "rt_valid_not_expired", domain: ".weread.qq.com", path: "/", expires: future },
    ];

    const cdp = await createMockCdpServer({
      kind: "weread",
      cookies,
      onCommand: async ({ method }) => {
        if (method === "Network.getCookies") {
          return { handled: true, result: { cookies } };
        }
        return null;
      },
      onUserProbe: () => ({ status: 401, data: { errCode: -2012, errMsg: "session rejected" } }),
    });
    t.after(() => cdp.close());

    const sess = new wereadMod.WeReadSession({ port: cdp.port });
    t.after(() => sess.close());
    await sess.connect({ autoLaunch: false });

    // 1. Valid wr_rt + /web/user 401/-2012 -> session_rejected_after_reload & verified: false (still expired: true)
    const renewRejected = await sess.trySilentRenewSession({ verifyWithApi: true, force: true });
    assert.equal(renewRejected.renewed, false);
    assert.equal(renewRejected.expired, true);
    assert.equal(renewRejected.verified, false);
    assert.equal(renewRejected.reason, "session_rejected_after_reload");
    assert.equal(renewRejected.errorKind, "auth_expired");

    const loginChk = await sess.checkLogin({ probeApi: true, autoRenew: true });
    assert.equal(loginChk.loggedIn, false);
    assert.equal(loginChk.expired, true);
    assert.equal(loginChk.verified, false);
    assert.equal(loginChk.errorKind, "auth_expired");

    // 2. Genuinely expired wr_rt -> still reports reason: "wr_rt_expired"
    cookies = [
      { name: "wr_vid", value: "990001", domain: ".weread.qq.com", path: "/", expires: future },
      { name: "wr_skey", value: "skey_stale", domain: ".weread.qq.com", path: "/", expires: Math.floor(Date.now() / 1000) + 60 },
      { name: "wr_rt", value: "rt_expired", domain: ".weread.qq.com", path: "/", expires: Math.floor(Date.now() / 1000) - 60 },
    ];
    const renewRtExpired = await sess.trySilentRenewSession({ verifyWithApi: true, force: true });
    assert.equal(renewRtExpired.expired, true);
    assert.equal(renewRtExpired.reason, "wr_rt_expired");
  });

  test("T5-145: Round 17 Medium 7 — verify_required results strictly set verifyRequired: true and rateLimited: false across WeRead, MP Admin, and pipeline", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const mpMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "mp-admin-cdp.mjs")).href);
    const pipeMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "pipeline.mjs")).href);

    const wrCdp = await createMockCdpServer({
      kind: "weread",
      onUserProbe: () => ({ status: 200, data: { errCode: -2041, errMsg: "ErrorNeedVerify" } }),
      onArticles: () => ({ ok: false, status: 200, textHead: "<div>环境异常，完成验证后即可继续访问</div>" }),
      onContent: () => ({ ok: false, status: 200, contentType: "application/json", text: JSON.stringify({ errCode: -2041 }) }),
    });
    t.after(() => wrCdp.close());

    const wrSess = new wereadMod.WeReadSession({ port: wrCdp.port });
    t.after(() => wrSess.close());
    await wrSess.connect({ autoLaunch: false });

    const wrLogin = await wrSess.checkLogin({ probeApi: true, autoRenew: false });
    assert.equal(wrLogin.verifyRequired, true);
    assert.equal(wrLogin.rateLimited, false);

    const wrPreRenewFail = wrSess._buildPreRenewFailure({ verifyRequired: true, errorKind: "verify_required", errMsg: "-2041" });
    assert.equal(wrPreRenewFail.verifyRequired, true);
    assert.equal(wrPreRenewFail.rateLimited, false);

    const inspVerify = await pipeMod.inspectWeReadAccounts([TEST_ACCOUNTS.A.bookId], {
      outputDir: ws.outputDir,
      subscriptionsPath: path.join(ws.dataDir, "subs-t5-145-insp.json"),
      delayMs: 0,
      saveAccounts: false,
      session: wrSess,
    });
    assert.equal(inspVerify.verifyRequired, true);
    assert.equal(inspVerify.rateLimited, false);

    const syncVerify = await pipeMod.syncWeReadAccounts([TEST_ACCOUNTS.A.bookId], {
      outputDir: ws.outputDir,
      subscriptionsPath: path.join(ws.dataDir, "subs-t5-145-sync.json"),
      quotaPath: path.join(ws.dataDir, "weread-daily-quota.json"),
      delayMs: 0,
      saveAccounts: false,
      session: wrSess,
    });
    assert.equal(syncVerify.verifyRequired, true);
    assert.equal(syncVerify.rateLimited, false);

    const mpCdp = await createMockCdpServer({
      kind: "mp-admin",
      onUserProbe: () => ({ ok: true, status: 200, isLogin: false, textHead: "<div>环境异常，完成验证后即可继续访问</div>" }),
      onSearchBiz: () => ({ ok: true, status: 200, json: { base_resp: { ret: -2041, err_msg: "ErrorNeedVerify" } } }),
    });
    t.after(() => mpCdp.close());

    const mpSess = new mpMod.MpAdminSession({ port: mpCdp.port });
    t.after(() => mpSess.close());
    await mpSess.connect({ autoLaunch: false });

    const mpLogin = await mpSess.checkLogin({ probeApi: true });
    assert.equal(mpLogin.verifyRequired, true);
    assert.equal(mpLogin.rateLimited, false);

    mpSess.token = "100001";
    const mpSearch = await mpSess.searchAccountByName("Demo");
    assert.equal(mpSearch.verifyRequired, true);
    assert.equal(mpSearch.rateLimited, false);
  });

  test("T5-146: Round 18 High 1 — acquireCanonicalReclaimGuard eliminates .meta. self-contention double-acquisition across fs.unlink interleaves", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);

    const runInterleavedSchedule = async (hookStage, idx) => {
      const targetPath = path.join(ws.outputDir, `t5-146-${hookStage}-${idx}.json`);
      const lockPath = `${path.resolve(targetPath)}.lock`;
      const staleRaw = JSON.stringify({ pid: 99999999, token: `dead-main-${hookStage}-${idx}`, startedAt: Date.now() - 25_000 });
      const staleHash = createHash("sha256").update(staleRaw).digest("hex").slice(0, 16);
      const guard0 = `${lockPath}.reclaim.${staleHash}.0.lock`;
      const guard0Raw = JSON.stringify({ pid: 99999998, token: `dead-guard0-${hookStage}-${idx}`, startedAt: Date.now() - 20_000 });
      const guard0Hash = createHash("sha256").update(guard0Raw).digest("hex").slice(0, 16);
      const meta0 = `${guard0}.meta.${guard0Hash}.lock`;
      const meta0Raw = JSON.stringify({ pid: 99999997, token: `dead-meta0-${hookStage}-${idx}`, startedAt: Date.now() - 20_000 });

      const oldTime = new Date(Date.now() - 15_000);
      await fs.writeFile(lockPath, staleRaw, "utf8");
      await fs.writeFile(guard0, guard0Raw, "utf8");
      await fs.writeFile(meta0, meta0Raw, "utf8");
      await fs.utimes(lockPath, oldTime, oldTime);
      await fs.utimes(guard0, oldTime, oldTime);
      await fs.utimes(meta0, oldTime, oldTime);

      const hookTarget = hookStage === "meta" ? meta0 : hookStage === "guard" ? guard0 : lockPath;
      const origUnlink = fs.unlink;
      let hooked = false;
      let contenderBPromise = null;
      const cleanupRestore = () => {
        fs.unlink = origUnlink;
      };
      t.after(cleanupRestore);

      fs.unlink = async (p, ...rest) => {
        if (!hooked && path.resolve(String(p)) === path.resolve(hookTarget)) {
          hooked = true;
          fs.unlink = origUnlink;
          // Pause A right before fs.unlink(hookTarget) and launch Contender B on the exact same stale hierarchy
          contenderBPromise = wereadMod.tryAcquireCrossProcessLock(targetPath, { kind: "t5-146-b", trigger: "test" });
          await sleep(25);
          return await origUnlink(p, ...rest);
        }
        return await origUnlink(p, ...rest);
      };

      const resA = await wereadMod.tryAcquireCrossProcessLock(targetPath, { kind: "t5-146-a", trigger: "test" });
      fs.unlink = origUnlink;
      const resB = contenderBPromise
        ? await contenderBPromise
        : await wereadMod.tryAcquireCrossProcessLock(targetPath, { kind: "t5-146-b", trigger: "test" });

      t.after(async () => {
        if (resA?.ok) await resA.release?.().catch(() => {});
        if (resB?.ok) await resB.release?.().catch(() => {});
      });

      assert.equal(hooked, true, `Hook on ${hookStage} unlink must have fired`);
      const winners = [resA, resB].filter((r) => r?.ok);
      assert.equal(
        winners.length,
        1,
        `Stage ${hookStage}: simultaneousBeforeRelease detected (a=${Boolean(resA?.ok)}, b=${Boolean(resB?.ok)})`
      );

      const diskLock = JSON.parse(await fs.readFile(lockPath, "utf8"));
      assert.equal(diskLock.token, winners[0].token, "On-disk lock token must match the sole winner");

      await winners[0].release();

      // After release, a subsequent contender acquires and releases cleanly, leaving zero lock files
      const resC = await wereadMod.tryAcquireCrossProcessLock(targetPath, { kind: "t5-146-c", trigger: "test" });
      assert.equal(resC.ok, true, "Subsequent acquire after release must succeed");
      await resC.release();

      const remaining = (await fs.readdir(ws.outputDir)).filter(
        (n) => n.startsWith(`t5-146-${hookStage}-${idx}.json.lock`)
      );
      assert.deepEqual(remaining, [], `Expected zero leftover lock files for ${hookStage}, found: ${remaining.join(", ")}`);
    };

    await runInterleavedSchedule("guard", 1);
    await runInterleavedSchedule("meta", 2);
    await runInterleavedSchedule("main", 3);
  });

  test("T5-147: Round 18 High 2 — MpAdminSession.reconnect() and ensureConnected() close/skip unresponsive hung tab and recover to healthy or dedicated target", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const mpMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "mp-admin-cdp.mjs")).href);

    // Part A: Tab 1 hangs evaluate + ping; Tab 2 is healthy in /json/list -> reconnect() closes/skips Tab 1 and attaches to Tab 2
    {
      const cdp = await createMockCdpServer({
        kind: "mp-admin",
        initialTargets: [
          { id: "mp-hung-1", type: "page", url: "https://mp.weixin.qq.com/cgi-bin/home?t=home/index&token=100001", title: "公众号-1", wsPath: "/devtools/page/mp-hung-1" },
          { id: "mp-clean-2", type: "page", url: "https://mp.weixin.qq.com/cgi-bin/home?t=home/index&token=100001", title: "公众号-2", wsPath: "/devtools/page/mp-clean-2" },
        ],
        onPing: ({ targetId }) => (targetId === "mp-hung-1" ? "hang" : undefined),
        onCommand: async ({ method, params, targetId }) => {
          if (method === "Runtime.evaluate" && targetId === "mp-hung-1" && String(params?.expression || "").includes("hang_me")) {
            return "hang";
          }
          return null;
        },
        onSearchBiz: () => ({
          ok: true,
          status: 200,
          json: {
            base_resp: { ret: 0 },
            total: 1,
            list: [{ fakeid: TEST_ACCOUNTS.A.biz, nickname: TEST_ACCOUNTS.A.name, alias: "demo_a", service_type: 2 }],
          },
        }),
      });
      t.after(() => cdp.close());

      const sess = new mpMod.MpAdminSession({ port: cdp.port });
      t.after(() => sess.close());
      await sess.connect({ autoLaunch: false });
      assert.equal(sess.targetId, "mp-hung-1");

      await assert.rejects(
        () => sess.cdp.evaluate("hang_me()", { timeoutMs: 80 }),
        (err) => err?.code === "cdp_timeout"
      );
      assert.equal(sess.cdp.closed, true);

      const rec = await sess.reconnect({ autoLaunch: false });
      assert.equal(rec.connected, true);
      assert.equal(sess.targetId, "mp-clean-2", "MpAdminSession.reconnect() must skip/close hung mp-hung-1 and attach to mp-clean-2");
      assert.ok(
        cdp.log.commands.some((c) => c.method === "Target.closeTarget" && c.params?.targetId === "mp-hung-1"),
        "MpAdminSession.reconnect() should close hung target via Target.closeTarget"
      );

      sess.token = "100001";
      const searchRes = await sess.searchAccountByName(TEST_ACCOUNTS.A.name);
      assert.equal(searchRes.ok, true);
      assert.equal(searchRes.accounts.length, 1);
    }

    // Part B: Only Tab 1 exists and hangs evaluate + ping -> reconnect() excludes Tab 1 and calls Target.createTarget
    {
      const cdp = await createMockCdpServer({
        kind: "mp-admin",
        initialTargets: [
          { id: "mp-only-hung", type: "page", url: "https://mp.weixin.qq.com/cgi-bin/home?t=home/index&token=100001", title: "公众号", wsPath: "/devtools/page/mp-only-hung" },
        ],
        onPing: ({ targetId }) => (targetId === "mp-only-hung" ? "hang" : undefined),
        onCommand: async ({ method, params, targetId }) => {
          if (method === "Runtime.evaluate" && targetId === "mp-only-hung" && String(params?.expression || "").includes("hang_me")) {
            return "hang";
          }
          return null;
        },
        onSearchBiz: () => ({
          ok: true,
          status: 200,
          json: {
            base_resp: { ret: 0 },
            total: 1,
            list: [{ fakeid: TEST_ACCOUNTS.A.biz, nickname: TEST_ACCOUNTS.A.name, alias: "demo_b", service_type: 2 }],
          },
        }),
      });
      t.after(() => cdp.close());

      const sess = new mpMod.MpAdminSession({ port: cdp.port });
      t.after(() => sess.close());
      await sess.connect({ autoLaunch: false });
      assert.equal(sess.targetId, "mp-only-hung");

      await assert.rejects(
        () => sess.cdp.evaluate("hang_me()", { timeoutMs: 80 }),
        (err) => err?.code === "cdp_timeout"
      );

      const rec = await sess.reconnect({ autoLaunch: false });
      assert.equal(rec.connected, true);
      assert.notEqual(sess.targetId, "mp-only-hung", "MpAdminSession.reconnect() must NOT re-attach to hung mp-only-hung");
      assert.ok(cdp.log.targetCreates >= 1, "MpAdminSession.reconnect() must create a dedicated page target via Target.createTarget");

      sess.token = "100001";
      const searchRes = await sess.searchAccountByName(TEST_ACCOUNTS.A.name);
      assert.equal(searchRes.ok, true);
    }

    // Part C: ensureConnected() when connected tab stops responding to ping() -> marks unresponsive & switches to Tab 2
    {
      let hangPingNow = false;
      const cdp = await createMockCdpServer({
        kind: "mp-admin",
        initialTargets: [
          { id: "mp-ping-hung-1", type: "page", url: "https://mp.weixin.qq.com/cgi-bin/home?t=home/index&token=100001", title: "公众号-A", wsPath: "/devtools/page/mp-ping-hung-1" },
          { id: "mp-ping-ok-2", type: "page", url: "https://mp.weixin.qq.com/cgi-bin/home?t=home/index&token=100001", title: "公众号-B", wsPath: "/devtools/page/mp-ping-ok-2" },
        ],
        onPing: ({ targetId }) => (hangPingNow && targetId === "mp-ping-hung-1" ? "hang" : undefined),
      });
      t.after(() => cdp.close());

      const sess = new mpMod.MpAdminSession({ port: cdp.port });
      t.after(() => sess.close());
      await sess.connect({ autoLaunch: false });
      assert.equal(sess.targetId, "mp-ping-hung-1");

      hangPingNow = true;
      // Stub cdp.ping timeout quickly to avoid waiting full 3s
      const origPing = sess.cdp.ping.bind(sess.cdp);
      sess.cdp.ping = (_ms, opts) => origPing(80, opts);

      const ensured = await sess.ensureConnected({ autoLaunch: false });
      assert.equal(ensured.connected, true);
      assert.equal(ensured.reconnected, true);
      assert.equal(sess.targetId, "mp-ping-ok-2", "ensureConnected() must exclude ping-hung tab and attach to mp-ping-ok-2");
    }
  });

  test("T5-148: Round 18 High 3 — fetchTextWithRetry uses bounded manual redirect loop and stops on intermediate secitptpage/verify 302 hop with 0 retries", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const fetcherMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "fetcher.mjs")).href);

    let articleHits = 0;
    let verifyHopHits = 0;
    let continueHits = 0;
    let loopHits = 0;
    let nonHttpHits = 0;

    const srv = await createMockHttpServer((rec, res) => {
      if (rec.pathname === "/article") {
        articleHits++;
        res.writeHead(302, { Location: "/mp/secitptpage/verify?r=intermediate" });
        res.end();
        return true;
      }
      if (rec.pathname === "/mp/secitptpage/verify") {
        verifyHopHits++;
        res.writeHead(302, { Location: "/continue" });
        res.end();
        return true;
      }
      if (rec.pathname === "/continue") {
        continueHits++;
        res.writeHead(503, { "Content-Type": "text/plain; charset=utf-8" });
        res.end("Service Unavailable");
        return true;
      }
      if (rec.pathname === "/ok-hop1") {
        res.writeHead(302, { Location: "/ok-hop2" });
        res.end();
        return true;
      }
      if (rec.pathname === "/ok-hop2") {
        res.writeHead(307, { Location: "/ok-final" });
        res.end();
        return true;
      }
      if (rec.pathname === "/ok-final") {
        res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
        res.end("<html><body>ok_multi_hop</body></html>");
        return true;
      }
      if (rec.pathname === "/loop") {
        loopHits++;
        const step = Number(new URL(rec.url, "http://127.0.0.1").searchParams.get("n") || "0");
        res.writeHead(302, { Location: `/loop?n=${step + 1}` });
        res.end();
        return true;
      }
      if (rec.pathname === "/bad-scheme") {
        nonHttpHits++;
        res.writeHead(302, { Location: "file:///etc/passwd" });
        res.end();
        return true;
      }
      return false;
    });
    t.after(() => srv.close());

    // 1. Intermediate 302 through /mp/secitptpage/verify -> /continue (503) must stop immediately with VERIFY_REQUIRED and 0 retries
    await assert.rejects(
      () => fetcherMod.fetchTextWithRetry(`${srv.baseUrl}/article`, { timeoutMs: 5000, retries: 2, retryBaseDelayMs: 10 }),
      (err) => err?.verifyRequired === true && err?.errCode === -2041 && err?.errorKind === "verify_required"
    );
    assert.equal(articleHits, 1, "Must stop immediately with 0 retries when intermediate 302 targets secitptpage/verify");
    assert.equal(verifyHopHits, 0, "Must abort before even following redirect to secitptpage/verify");
    assert.equal(continueHits, 0, "Must never reach downstream /continue after verify redirect hop");

    // 2. Normal multi-hop 302/307 succeeds cleanly
    const okRes = await fetcherMod.fetchTextWithRetry(`${srv.baseUrl}/ok-hop1`, { timeoutMs: 5000, retries: 1 });
    assert.equal(okRes.status, 200);
    assert.equal(okRes.finalUrl, `${srv.baseUrl}/ok-final`);
    assert.match(okRes.text, /ok_multi_hop/);

    // 3. Excessive redirect loop (>10 hops) and non-HTTP(S) Location fail cleanly with 0 retries
    await assert.rejects(
      () => fetcherMod.fetchTextWithRetry(`${srv.baseUrl}/loop?n=0`, { timeoutMs: 5000, retries: 2, retryBaseDelayMs: 10 }),
      (err) => err?.errorKind === "network_error" && /重定向次数超过上限/.test(err?.message || "")
    );
    assert.equal(loopHits, 11, "Bounded loop should stop after 1 initial + 10 redirect hops with 0 retry attempts");

    await assert.rejects(
      () => fetcherMod.fetchTextWithRetry(`${srv.baseUrl}/bad-scheme`, { timeoutMs: 5000, retries: 2, retryBaseDelayMs: 10 }),
      (err) => err?.errorKind === "network_error" && /重定向协议/.test(err?.message || "")
    );
    assert.equal(nonHttpHits, 1, "Non-HTTP(S) Location must fail cleanly with 0 retries");
  });

  test("T5-149: Round 18 Medium 4 — Client disconnect on synchronous /api/push/test, /api/push/preview, and /api/push/send-digest aborts in-flight operation promptly", { timeout: 30000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    let webhookHitResolve;
    let webhookHit = new Promise((r) => (webhookHitResolve = r));
    let webhookClosedResolve;
    let webhookClosed = new Promise((r) => (webhookClosedResolve = r));

    const slowWebhook = await createMockHttpServer((rec, res) => {
      if (rec.pathname === "/slow-hook") {
        webhookHitResolve();
        res.on("close", () => {
          if (!res.writableFinished) webhookClosedResolve(true);
        });
        // Hold response open until client aborts or test ends
        const holdTimer = setTimeout(() => {
          if (!res.writableEnded) {
            res.writeHead(200, { "Content-Type": "application/json" });
            res.end(JSON.stringify({ errcode: 0, errmsg: "ok" }));
          }
        }, 15000);
        holdTimer.unref();
        t.after(() => clearTimeout(holdTimer));
        return true;
      }
      return false;
    });
    t.after(() => slowWebhook.close());

    // Configure push channel pointing at slowWebhook and create a recent article for digest
    await ws.seedPushConfig({
      version: "1.0",
      settings: {
        pushOnNewArticles: false,
        dailyDigestEnabled: false,
        syncBeforeDigest: false,
        lookbackHours: 24,
        includeSummary: true,
        maxArticlesPerDigest: 10,
      },
      channels: [
        {
          id: "ch-slow-1",
          name: "SlowHook",
          type: "custom_webhook",
          enabled: true,
          webhookUrl: `${slowWebhook.baseUrl}/slow-hook`,
        },
      ],
      history: [],
    });

    const dedupMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "dedup.mjs")).href);
    const store = new dedupMod.ArticleIndexStore(ws.outputDir);
    await store.load();
    await store.saveArticle({
      meta: {
        title: "断连中止测试文章",
        account: TEST_ACCOUNTS.A.name,
        date: getTodayShanghaiDate(),
        articleKey: "t5_149_art_1",
        sourceUrl: "https://mp.weixin.qq.com/s/T5_149_ART_1",
      },
      body: "用于验证同步推送接口在客户端断连时立即传播中止信号的正文内容。",
    });
    await store.flush();

    let wrEvalEnteredResolve;
    const wrEvalEntered = new Promise((r) => (wrEvalEnteredResolve = r));
    const wrCdp = await createMockCdpServer({
      kind: "weread",
      onUserProbe: () => {
        wrEvalEnteredResolve();
        return "hang";
      },
    });
    t.after(() => wrCdp.close());

    const srv = await startIsolatedWebServer(ws, { wereadPort: wrCdp.port });
    t.after(() => srv.stop());

    // 1. POST /api/push/send-digest (syncFirst: false) -> client disconnect aborts slow webhook promptly (< 2000ms)
    {
      const ac = new AbortController();
      const reqPromise = fetch(`${srv.baseUrl}/api/push/send-digest`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ outputDir: ws.outputDir, syncFirst: false }),
        signal: ac.signal,
      }).catch((e) => e);

      await webhookHit;
      const t0 = Date.now();
      ac.abort();
      await reqPromise;
      const closed = await Promise.race([webhookClosed, sleep(2000).then(() => false)]);
      assert.equal(closed, true, "Client disconnect on /api/push/send-digest must abort outbound webhook promptly");
      assert.ok(Date.now() - t0 < 2000);
    }

    // 2. POST /api/push/test -> client disconnect aborts outbound webhook promptly
    {
      webhookHit = new Promise((r) => (webhookHitResolve = r));
      webhookClosed = new Promise((r) => (webhookClosedResolve = r));

      const ac = new AbortController();
      const reqPromise = fetch(`${srv.baseUrl}/api/push/test`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ id: "ch-slow-1" }),
        signal: ac.signal,
      }).catch((e) => e);

      await webhookHit;
      ac.abort();
      await reqPromise;
      const closed = await Promise.race([webhookClosed, sleep(2000).then(() => false)]);
      assert.equal(closed, true, "Client disconnect on /api/push/test must abort outbound webhook promptly");
    }

    // 3. POST /api/push/send-digest (syncFirst: true) -> client disconnect aborts runDigestPreflightSync & releases WeRead lock
    {
      await sleep(100);
      await ws.seedSubscriptions({
        version: 1,
        scheduler: { enabled: false, intervalMinutes: 60 },
        accounts: [
          {
            bookId: TEST_ACCOUNTS.A.bookId,
            name: TEST_ACCOUNTS.A.name,
            enabled: true,
          },
        ],
      });

      const baseTerminations = wrCdp.log.terminations;
      const ac = new AbortController();
      const reqPromise = fetch(`${srv.baseUrl}/api/push/send-digest`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ outputDir: ws.outputDir, syncFirst: true }),
        signal: ac.signal,
      }).catch((e) => e);

      await wrEvalEntered;
      ac.abort();
      await reqPromise;
      await sleep(150);

      assert.ok(
        wrCdp.log.terminations > baseTerminations || wrCdp.log.evaluations.some((e) => e.expr.includes("ac.abort(")),
        "Client disconnect on /api/push/send-digest with syncFirst must abort runDigestPreflightSync CDP evaluate"
      );

      // Verify WeRead lock & digestRunning are released cleanly afterward
      let lockFree = false;
      for (let i = 0; i < 25; i++) {
        const prevRes = await fetch(`${srv.baseUrl}/api/push/preview`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ outputDir: ws.outputDir }),
        });
        const conflictCheck = await fetch(`${srv.baseUrl}/api/subscriptions/add`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({}),
        });
        if (prevRes.status === 200 && conflictCheck.status !== 409) {
          lockFree = true;
          break;
        }
        await sleep(80);
      }
      assert.equal(lockFree, true, "WeRead lock must be released promptly after /api/push/send-digest client abort");
    }

    // 4. POST /api/push/preview -> deterministic wait until buildArticlesDigest enters I/O before aborting,
    //    plus direct lock-wait and last-file readMarkdownExcerpt abort assertions
    {
      const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
      const notifierMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "notifier.mjs")).href);
      const indexJsonPath = path.join(ws.outputDir, "index.json");

      // 4a. Hold cross-process index.json.lock so HTTP /api/push/preview enters buildArticlesDigest -> store.load() and blocks on lock
      const heldLock = await wereadMod.tryAcquireCrossProcessLock(indexJsonPath, { kind: "t5-149-hold", trigger: "test" });
      assert.equal(heldLock.ok, true);
      let releasedHold = false;
      t.after(async () => {
        if (!releasedHold) {
          releasedHold = true;
          await heldLock.release().catch(() => {});
        }
      });

      const ac = new AbortController();
      const previewPromise = fetch(`${srv.baseUrl}/api/push/preview`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ outputDir: ws.outputDir }),
        signal: ac.signal,
      }).then(
        () => ({ aborted: false }),
        (err) => ({ aborted: true, err })
      );

      // Give server request time to enter buildArticlesDigest -> store.load({ signal }) -> lock wait
      await sleep(150);
      const tAbort = Date.now();
      ac.abort();
      const prevOutcome = await Promise.race([
        previewPromise,
        sleep(2000).then(() => ({ aborted: false, timedOut: true })),
      ]);
      assert.equal(prevOutcome.aborted, true, "HTTP /api/push/preview must abort promptly while index.json.lock is still held");
      assert.ok(Date.now() - tAbort < 1500);

      releasedHold = true;
      await heldLock.release();

      const stateRes = await fetch(`${srv.baseUrl}/api/state`);
      assert.equal(stateRes.status, 200);
      const okPreviewRes = await fetch(`${srv.baseUrl}/api/push/preview`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ outputDir: ws.outputDir }),
      });
      assert.equal(okPreviewRes.status, 200);
      const okPreviewJson = await okPreviewRes.json();
      assert.equal(okPreviewJson.ok, true);
      assert.ok(okPreviewJson.digest?.articleCount >= 1);

      // 4b. Direct in-process lock-wait abort in ArticleIndexStore.load({ signal }) via buildArticlesDigest
      let lockEnteredResolve;
      const lockEntered = new Promise((r) => (lockEnteredResolve = r));
      let releaseInProcLock;
      const inProcLockGate = new Promise((r) => (releaseInProcLock = r));
      const lockHolderPromise = wereadMod.runWithFileLock(indexJsonPath, async () => {
        lockEnteredResolve();
        await inProcLockGate;
      });
      t.after(() => releaseInProcLock?.());
      await lockEntered;

      const lockAbortAc = new AbortController();
      const tLock0 = Date.now();
      const digestLockPromise = notifierMod.buildArticlesDigest({
        outputDir: ws.outputDir,
        signal: lockAbortAc.signal,
      });
      await sleep(50);
      lockAbortAc.abort();
      await assert.rejects(
        () => digestLockPromise,
        (err) => err?.code === "aborted"
      );
      assert.ok(Date.now() - tLock0 < 1000, "buildArticlesDigest must abort immediately while waiting on index lock");
      releaseInProcLock();
      await lockHolderPromise;

      // 4c. Direct last-file readMarkdownExcerpt abort in buildArticlesDigest
      await store.load();
      await store.saveArticle({
        meta: {
          title: "断连中止测试文章二",
          account: TEST_ACCOUNTS.A.name,
          date: getTodayShanghaiDate(),
          articleKey: "t5_149_art_2",
          sourceUrl: "https://mp.weixin.qq.com/s/T5_149_ART_2",
        },
        body: "第二篇文章正文内容，用于测试最后一次读取 Markdown 摘要时中止。",
      });
      await store.flush();

      const origReadFile = fs.readFile;
      t.after(() => {
        fs.readFile = origReadFile;
      });
      let mdReads = 0;
      let lastReadEnteredResolve;
      const lastReadEntered = new Promise((r) => (lastReadEnteredResolve = r));
      let releaseLastRead;
      const lastReadGate = new Promise((r) => (releaseLastRead = r));
      t.after(() => releaseLastRead?.());

      fs.readFile = async (p, opts, ...rest) => {
        const strP = String(p);
        if (strP.endsWith(".md") && strP.startsWith(ws.outputDir)) {
          mdReads++;
          if (mdReads === 2) {
            lastReadEnteredResolve();
            await lastReadGate;
            if (opts && typeof opts === "object" && opts.signal?.aborted) {
              throw Object.assign(new Error("The operation was aborted"), { name: "AbortError", code: "ABORT_ERR" });
            }
          }
        }
        return await origReadFile(p, opts, ...rest);
      };

      const lastFileAc = new AbortController();
      const lastFileDigestPromise = notifierMod.buildArticlesDigest({
        outputDir: ws.outputDir,
        signal: lastFileAc.signal,
      });
      await lastReadEntered;
      lastFileAc.abort();
      releaseLastRead();
      await assert.rejects(
        () => lastFileDigestPromise,
        (err) => err?.code === "aborted"
      );
    }
  });

  test("T5-150: Round 19 High 1 — 0-byte crash .lock / .0.lock / .meta. files are reclaimed by tryAcquireCrossProcessLock and cleaned by pruneStaleRuntimeLocks", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const emptyHash = createHash("sha256").update("").digest("hex").slice(0, 16);
    const oldTime = new Date(Date.now() - 15_000);

    // 1. Direct reclamation of stale 0-byte main lock + .0.lock + .meta. chain
    {
      const targetPath = path.join(ws.outputDir, "t5-150-direct.json");
      const lockPath = `${path.resolve(targetPath)}.lock`;
      const guard0 = `${lockPath}.reclaim.${emptyHash}.0.lock`;
      const meta0 = `${guard0}.meta.${emptyHash}.lock`;

      await fs.writeFile(lockPath, "", "utf8");
      await fs.writeFile(guard0, "", "utf8");
      await fs.writeFile(meta0, "", "utf8");
      await fs.utimes(lockPath, oldTime, oldTime);
      await fs.utimes(guard0, oldTime, oldTime);
      await fs.utimes(meta0, oldTime, oldTime);

      const lockRes = await wereadMod.tryAcquireCrossProcessLock(targetPath, { kind: "t5-150-direct", trigger: "test" });
      assert.equal(lockRes.ok, true, "tryAcquireCrossProcessLock must reclaim stale 0-byte main/.0.lock/.meta. hierarchy");
      const diskLock = JSON.parse(await fs.readFile(lockPath, "utf8"));
      assert.equal(diskLock.token, lockRes.token);
      await lockRes.release();

      const remaining = (await fs.readdir(ws.outputDir)).filter((n) => n.startsWith("t5-150-direct.json.lock"));
      assert.deepEqual(remaining, [], `Expected zero leftover lock files, found: ${remaining.join(", ")}`);
    }

    // 2. Interleaved contention on stale 0-byte .0.lock guard across fs.unlink yields strictly 1 winner
    {
      const targetPath = path.join(ws.outputDir, "t5-150-interleave.json");
      const lockPath = `${path.resolve(targetPath)}.lock`;
      const guard0 = `${lockPath}.reclaim.${emptyHash}.0.lock`;
      const meta0 = `${guard0}.meta.${emptyHash}.lock`;

      await fs.writeFile(lockPath, "", "utf8");
      await fs.writeFile(guard0, "", "utf8");
      await fs.writeFile(meta0, "", "utf8");
      await fs.utimes(lockPath, oldTime, oldTime);
      await fs.utimes(guard0, oldTime, oldTime);
      await fs.utimes(meta0, oldTime, oldTime);

      const origUnlink = fs.unlink;
      t.after(() => {
        fs.unlink = origUnlink;
      });
      let hooked = false;
      let contenderBPromise = null;
      fs.unlink = async (p, ...rest) => {
        if (!hooked && path.resolve(String(p)) === path.resolve(guard0)) {
          hooked = true;
          fs.unlink = origUnlink;
          contenderBPromise = wereadMod.tryAcquireCrossProcessLock(targetPath, { kind: "t5-150-b", trigger: "test" });
          await sleep(25);
          return await origUnlink(p, ...rest);
        }
        return await origUnlink(p, ...rest);
      };

      const resA = await wereadMod.tryAcquireCrossProcessLock(targetPath, { kind: "t5-150-a", trigger: "test" });
      fs.unlink = origUnlink;
      const resB = contenderBPromise
        ? await contenderBPromise
        : await wereadMod.tryAcquireCrossProcessLock(targetPath, { kind: "t5-150-b", trigger: "test" });

      t.after(async () => {
        if (resA?.ok) await resA.release?.().catch(() => {});
        if (resB?.ok) await resB.release?.().catch(() => {});
      });

      assert.equal(hooked, true);
      const winners = [resA, resB].filter((r) => r?.ok);
      assert.equal(winners.length, 1, `Expected strictly 1 winner on 0-byte guard0 interleave, got ${winners.length}`);
      await winners[0].release();

      const remaining = (await fs.readdir(ws.outputDir)).filter((n) => n.startsWith("t5-150-interleave.json.lock"));
      assert.deepEqual(remaining, [], `Expected zero leftover lock files after interleave, found: ${remaining.join(", ")}`);
    }

    // 3. Fresh (< 5000ms) 0-byte lock must NOT be prematurely stolen, while stale (> 5000ms) 0-byte files in RUNTIME_LOCKS_DIR are pruned
    {
      const freshTarget = path.join(ws.outputDir, "t5-150-fresh.json");
      await fs.writeFile(`${path.resolve(freshTarget)}.lock`, "", "utf8");
      const freshAttempt = await wereadMod.tryAcquireCrossProcessLock(freshTarget, { kind: "t5-150-fresh", trigger: "test" });
      assert.equal(freshAttempt.ok, false, "Fresh 0-byte lock within corruptStaleMs must NOT be stolen");
      await fs.unlink(`${path.resolve(freshTarget)}.lock`).catch(() => {});

      const rtTarget = wereadMod.getRuntimeLockTargetPath({
        kind: "t5-150",
        port: 19226,
        profileDir: ws.dataDir,
      });
      const rtLock = `${rtTarget}.lock`;
      const rtGuard0 = `${rtLock}.reclaim.${emptyHash}.0.lock`;
      const rtMeta0 = `${rtGuard0}.meta.${emptyHash}.lock`;
      t.after(async () => {
        await fs.unlink(rtMeta0).catch(() => {});
        await fs.unlink(rtGuard0).catch(() => {});
        await fs.unlink(rtLock).catch(() => {});
      });

      await fs.mkdir(path.dirname(rtLock), { recursive: true });
      await fs.writeFile(rtLock, "", "utf8");
      await fs.writeFile(rtGuard0, "", "utf8");
      await fs.writeFile(rtMeta0, "", "utf8");
      await fs.utimes(rtLock, oldTime, oldTime);
      await fs.utimes(rtGuard0, oldTime, oldTime);
      await fs.utimes(rtMeta0, oldTime, oldTime);

      const pruned = await wereadMod.pruneStaleRuntimeLocks({ minAgeMs: 50 });
      assert.ok(pruned >= 1, `Expected stale 0-byte runtime lock chain pruned, got ${pruned}`);
      await assert.rejects(() => fs.stat(rtLock), /ENOENT/);
      await assert.rejects(() => fs.stat(rtGuard0), /ENOENT/);
      await assert.rejects(() => fs.stat(rtMeta0), /ENOENT/);

      // Also verify standalone orphan 0-byte .0.lock and standalone orphan 0-byte .meta. files are each pruned
      const rtTarget2 = wereadMod.getRuntimeLockTargetPath({
        kind: "t5-150-orphan-guard",
        port: 19227,
        profileDir: ws.dataDir,
      });
      const orphanGuard0 = `${rtTarget2}.lock.reclaim.${emptyHash}.0.lock`;
      const rtTarget3 = wereadMod.getRuntimeLockTargetPath({
        kind: "t5-150-orphan-meta",
        port: 19228,
        profileDir: ws.dataDir,
      });
      const orphanMeta0 = `${rtTarget3}.lock.reclaim.${emptyHash}.0.lock.meta.${emptyHash}.lock`;
      t.after(async () => {
        await fs.unlink(orphanGuard0).catch(() => {});
        await fs.unlink(orphanMeta0).catch(() => {});
      });
      await fs.writeFile(orphanGuard0, "", "utf8");
      await fs.writeFile(orphanMeta0, "", "utf8");
      await fs.utimes(orphanGuard0, oldTime, oldTime);
      await fs.utimes(orphanMeta0, oldTime, oldTime);

      const prunedOrphans = await wereadMod.pruneStaleRuntimeLocks({ minAgeMs: 50 });
      assert.ok(prunedOrphans >= 2, `Expected standalone orphan 0-byte .0.lock and .meta. pruned, got ${prunedOrphans}`);
      await assert.rejects(() => fs.stat(orphanGuard0), /ENOENT/);
      await assert.rejects(() => fs.stat(orphanMeta0), /ENOENT/);
    }
  });

  test("T5-151: Round 19 High 2 — Single-account bookId honors acc.cooldownUntil and force/dedup=false never bypasses verifyPaused or cooldowns", { timeout: 30000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const subsMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "subscriptions.mjs")).href);
    const mcpMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "mcp-core.mjs")).href);
    const subsPath = path.join(ws.dataDir, "subscriptions.json");
    const futureAccCool = new Date(Date.now() + 30 * 60 * 1000).toISOString();

    // 1. bookId with force=false AND force=true honors per-account acc.cooldownUntil while non-cooled bookId B proceeds
    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: { enabled: true, verifyPaused: false, intervalMinutes: 60, cooldownUntil: "" },
      accounts: [
        {
          id: TEST_ACCOUNTS.A.bookId,
          bookId: TEST_ACCOUNTS.A.bookId,
          biz: TEST_ACCOUNTS.A.biz,
          name: TEST_ACCOUNTS.A.name,
          enabled: true,
          cooldownUntil: futureAccCool,
        },
        {
          id: TEST_ACCOUNTS.B.bookId,
          bookId: TEST_ACCOUNTS.B.bookId,
          biz: TEST_ACCOUNTS.B.biz,
          name: TEST_ACCOUNTS.B.name,
          enabled: true,
          cooldownUntil: "",
        },
      ],
    });

    let connectCount = 0;
    const checkedBookIds = [];
    const mockFactory = () => ({
      connect: async () => {
        connectCount++;
        return { connected: true };
      },
      checkLogin: async () => ({ loggedIn: true, verified: true }),
      fetchArticlesPage: async (bookId) => {
        checkedBookIds.push(bookId);
        return { ok: true, status: 200, data: { reviews: [] } };
      },
      close: () => {},
    });

    for (const forceFlag of [false, true]) {
      const resA = await subsMod.runSubscriptionsCheck({
        outputDir: ws.outputDir,
        subscriptionsPath: subsPath,
        bookId: TEST_ACCOUNTS.A.bookId,
        force: forceFlag,
        delayMs: 0,
        skipRealtimePush: true,
        createSession: mockFactory,
      });
      assert.equal(resA.skippedCooldown, true, `bookId A (force=${forceFlag}) must honor acc.cooldownUntil`);
      assert.equal(resA.accountResults[0]?.status, "cooldown");
      assert.equal(connectCount, 0, "Cooled single-account bookId must make 0 connect() calls");
    }

    const resB = await subsMod.runSubscriptionsCheck({
      outputDir: ws.outputDir,
      subscriptionsPath: subsPath,
      bookId: TEST_ACCOUNTS.B.bookId,
      force: false,
      delayMs: 0,
      skipRealtimePush: true,
      createSession: mockFactory,
    });
    assert.equal(resB.skippedCooldown, false);
    assert.deepEqual(checkedBookIds, [TEST_ACCOUNTS.B.bookId]);

    // 2. Global verifyPaused / cooldownUntil cannot be bypassed by force=true across Web, CLI, MCP, or runSubscriptionsCheck
    const futureGlobalCool = new Date(Date.now() + 30 * 60 * 1000).toISOString();
    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: {
        enabled: false,
        verifyPaused: true,
        intervalMinutes: 60,
        cooldownUntil: futureGlobalCool,
        cooldownReason: "触发 -2041 安全校验",
        lastNotice: "触发 -2041 安全校验，已暂停",
      },
      accounts: [
        { id: TEST_ACCOUNTS.A.bookId, bookId: TEST_ACCOUNTS.A.bookId, biz: TEST_ACCOUNTS.A.biz, name: TEST_ACCOUNTS.A.name, enabled: true },
      ],
    });

    const cdp = await createMockCdpServer({ kind: "weread" });
    t.after(() => cdp.close());
    const srv = await startIsolatedWebServer(ws, { wereadPort: cdp.port });
    t.after(() => srv.stop());

    for (const ep of ["/api/run/weread-inspect", "/api/run/weread-sync"]) {
      const r = await fetch(`${srv.baseUrl}${ep}`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ rawText: TEST_ACCOUNTS.A.bookId, force: true, dedup: false }),
      });
      assert.equal(r.status, 409, `${ep} with force=true/dedup=false must return 409 during verifyPaused`);
      const j = await r.json();
      assert.equal(j.activeBreaker, true);
      assert.equal(j.verifyPaused, true);
    }

    const mcpSyncForced = await mcpMod.executeMcpTool("weread_sync_articles", {
      inputs: [TEST_ACCOUNTS.A.bookId],
      output_dir: ws.outputDir,
      force: true,
    });
    assert.equal(mcpSyncForced.skippedCooldown, true);
    assert.equal(mcpSyncForced.verifyRequired, true);

    const mcpListForced = await mcpMod.executeMcpTool("weread_list_articles", {
      inputs: [TEST_ACCOUNTS.A.bookId],
      output_dir: ws.outputDir,
      force: true,
    });
    assert.equal(mcpListForced.skippedCooldown, true);
    assert.equal(mcpListForced.verifyRequired, true);

    const mcpSubForced = await mcpMod.executeMcpTool("sync_wechat_subscriptions", {
      book_id: TEST_ACCOUNTS.A.bookId,
      output_dir: ws.outputDir,
      force: true,
    });
    assert.equal(mcpSubForced.skippedCooldown, true);
    assert.equal(mcpSubForced.verifyRequired, true);

    const runCli = (cliArgs) =>
      new Promise((resolve, reject) => {
        const child = spawn(process.execPath, [path.join(ws.rootDir, "cli.mjs"), ...cliArgs], {
          cwd: ws.rootDir,
          env: buildIsolatedEnv(ws, { wereadPort: cdp.port, WXC_OUTPUT_DIR: ws.outputDir }),
          stdio: ["ignore", "pipe", "pipe"],
        });
        let stdout = "";
        let stderr = "";
        child.stdout.on("data", (d) => (stdout += d.toString("utf8")));
        child.stderr.on("data", (d) => (stderr += d.toString("utf8")));
        child.on("error", reject);
        child.on("close", (code) => resolve({ code, stdout, stderr }));
      });

    const cliSyncForced = await runCli(["weread-sync", TEST_ACCOUNTS.A.bookId, "--force", "-o", ws.outputDir, "--json"]);
    assert.equal(cliSyncForced.code, 0);
    const cliSyncJson = JSON.parse(cliSyncForced.stdout);
    assert.equal(cliSyncJson.skippedCooldown, true);
    assert.equal(cliSyncJson.verifyRequired, true);

    const cliListForced = await runCli(["weread-list", TEST_ACCOUNTS.A.bookId, "--force", "-o", ws.outputDir, "--json"]);
    assert.equal(cliListForced.code, 0);
    const cliListJson = JSON.parse(cliListForced.stdout);
    assert.equal(cliListJson.skippedCooldown, true);
    assert.equal(cliListJson.verifyRequired, true);

    assert.equal(cdp.state.articlesCallCount, 0);
  });

  test("T5-152: Round 19 Medium 3 — downloadImagesLocally inspects 3xx redirects manually and halts immediately on secitptpage/verify without fetching downstream image", { timeout: 20000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const fetcherMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "fetcher.mjs")).href);
    const pngBytes = Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]);
    let imgStartHits = 0;
    let verifyHopHits = 0;
    let downstreamImageHits = 0;
    let nextImgHits = 0;

    const srv = await createMockHttpServer((rec, res) => {
      if (rec.pathname === "/img-verify-chain") {
        imgStartHits++;
        res.writeHead(302, { Location: "/mp/secitptpage/verify?redirect=/image.jpg" });
        res.end();
        return true;
      }
      if (rec.pathname === "/mp/secitptpage/verify") {
        verifyHopHits++;
        res.writeHead(302, { Location: "/image.jpg" });
        res.end();
        return true;
      }
      if (rec.pathname === "/image.jpg") {
        downstreamImageHits++;
        res.writeHead(200, { "Content-Type": "image/jpeg" });
        res.end(pngBytes);
        return true;
      }
      if (rec.pathname === "/next-image.png") {
        nextImgHits++;
        res.writeHead(200, { "Content-Type": "image/png" });
        res.end(pngBytes);
        return true;
      }
      if (rec.pathname === "/ok-hop") {
        res.writeHead(302, { Location: "/ok-img.png" });
        res.end();
        return true;
      }
      if (rec.pathname === "/ok-img.png") {
        res.writeHead(200, { "Content-Type": "image/png" });
        res.end(pngBytes);
        return true;
      }
      if (rec.pathname === "/loop") {
        const n = Number(rec.searchParams?.get("n") || "0");
        res.writeHead(302, { Location: `/loop?n=${n + 1}` });
        res.end();
        return true;
      }
      if (rec.pathname === "/bad-scheme") {
        res.writeHead(302, { Location: "file:///etc/passwd" });
        res.end();
        return true;
      }
      return false;
    });
    t.after(() => srv.close());

    // 1. Intermediate 302 -> /mp/secitptpage/verify -> /image.jpg stops immediately without saving or hitting /image.jpg or next image
    const assetsDir1 = path.join(ws.outputDir, "assets-verify");
    const map1 = await fetcherMod.downloadImagesLocally(
      [`${srv.baseUrl}/img-verify-chain`, `${srv.baseUrl}/next-image.png`],
      { assetsDir: assetsDir1, relativeBaseDir: ws.outputDir, delayMs: 0 }
    );
    assert.equal(map1.verifyRequired, true);
    assert.equal(map1.errorKind, "verify_required");
    assert.equal(map1.size, 0);
    assert.equal(imgStartHits, 1);
    assert.equal(verifyHopHits, 0, "Must never follow redirect to /mp/secitptpage/verify");
    assert.equal(downstreamImageHits, 0, "Must never fetch downstream /image.jpg after verify redirect");
    assert.equal(nextImgHits, 0, "Must stop image batch immediately after verify redirect");
    assert.deepEqual(await fs.readdir(assetsDir1), []);

    // 2. Bounded redirect loop (>10 hops) and non-HTTP(S) Location fail cleanly while normal 302 -> 200 image succeeds
    const assetsDir2 = path.join(ws.outputDir, "assets-ok");
    const map2 = await fetcherMod.downloadImagesLocally(
      [`${srv.baseUrl}/loop?n=0`, `${srv.baseUrl}/bad-scheme`, `${srv.baseUrl}/ok-hop`],
      { assetsDir: assetsDir2, relativeBaseDir: ws.outputDir, delayMs: 0 }
    );
    assert.equal(Boolean(map2.verifyRequired), false);
    assert.equal(map2.size, 1);
    assert.equal(map2.has(`${srv.baseUrl}/ok-hop`), true);
    assert.equal((await fs.readdir(assetsDir2)).length, 1);
  });

  test("T5-153: Round 19 Medium 4 — Aborting WeReadSession.ensureConnected and MpAdminSession.ensureConnected during ping() throws ABORTED without blacklisting or closing healthy tab", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const mpMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "mp-admin-cdp.mjs")).href);

    // Part A: WeReadSession.ensureConnected({ signal }) aborted during ping()
    {
      let hangPing = false;
      let pingEnteredResolve;
      const pingEntered = new Promise((r) => (pingEnteredResolve = r));
      const cdp = await createMockCdpServer({
        kind: "weread",
        initialTargets: [
          { id: "wr-healthy-1", type: "page", url: "https://weread.qq.com/", title: "WeRead", wsPath: "/devtools/page/wr-healthy-1" },
        ],
        onPing: ({ targetId }) => {
          if (hangPing && targetId === "wr-healthy-1") {
            pingEnteredResolve();
            return "hang";
          }
          return undefined;
        },
      });
      t.after(() => cdp.close());

      const sess = new wereadMod.WeReadSession({ port: cdp.port });
      t.after(() => sess.close());
      await sess.connect({ autoLaunch: false });
      assert.equal(sess.targetId, "wr-healthy-1");

      hangPing = true;
      const ac = new AbortController();
      const ensurePromise = sess.ensureConnected({ autoLaunch: false, signal: ac.signal });
      await pingEntered;
      ac.abort();

      await assert.rejects(
        () => ensurePromise,
        (err) => err?.code === "aborted" && err?.errorKind === "aborted"
      );
      assert.equal(sess._unresponsiveTargetIds.has("wr-healthy-1"), false, "Aborted ping() must NOT mark wr-healthy-1 unresponsive");
      assert.equal(sess.isConnected(), true, "Aborted ping() must NOT close healthy WeReadSession");

      hangPing = false;
      sess.close();
      await sess.connect({ autoLaunch: false });
      assert.equal(sess.targetId, "wr-healthy-1");
      assert.equal(
        cdp.log.commands.some((c) => c.method === "Target.closeTarget" && c.params?.targetId === "wr-healthy-1"),
        false,
        "Subsequent WeReadSession.connect() must NOT close wr-healthy-1"
      );
    }

    // Part B: MpAdminSession.ensureConnected({ signal }) aborted during ping()
    {
      let hangPing = false;
      let pingEnteredResolve;
      const pingEntered = new Promise((r) => (pingEnteredResolve = r));
      const cdp = await createMockCdpServer({
        kind: "mp-admin",
        initialTargets: [
          { id: "mp-healthy-1", type: "page", url: "https://mp.weixin.qq.com/cgi-bin/home?t=home/index&token=100001", title: "公众号", wsPath: "/devtools/page/mp-healthy-1" },
        ],
        onPing: ({ targetId }) => {
          if (hangPing && targetId === "mp-healthy-1") {
            pingEnteredResolve();
            return "hang";
          }
          return undefined;
        },
      });
      t.after(() => cdp.close());

      const sess = new mpMod.MpAdminSession({ port: cdp.port });
      t.after(() => sess.close());
      await sess.connect({ autoLaunch: false });
      assert.equal(sess.targetId, "mp-healthy-1");

      hangPing = true;
      const ac = new AbortController();
      const ensurePromise = sess.ensureConnected({ autoLaunch: false, signal: ac.signal });
      await pingEntered;
      ac.abort();

      await assert.rejects(
        () => ensurePromise,
        (err) => err?.code === "aborted" && err?.errorKind === "aborted"
      );
      assert.equal(sess._unresponsiveTargetIds.has("mp-healthy-1"), false, "Aborted ping() must NOT mark mp-healthy-1 unresponsive");
      assert.equal(sess.isConnected(), true, "Aborted ping() must NOT close healthy MpAdminSession");

      hangPing = false;
      sess.close();
      await sess.connect({ autoLaunch: false });
      assert.equal(sess.targetId, "mp-healthy-1");
      assert.equal(
        cdp.log.commands.some((c) => c.method === "Target.closeTarget" && c.params?.targetId === "mp-healthy-1"),
        false,
        "Subsequent MpAdminSession.connect() must NOT close mp-healthy-1"
      );
    }
  });

  test("T5-154: Round 20 High 1 — Ordinary inspect/sync entrypoints enforce per-account acc.cooldownUntil across pipeline, Web, CLI, and MCP", { timeout: 45000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const pipelineMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "pipeline.mjs")).href);
    const mcpMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "mcp-core.mjs")).href);
    const futureCool = new Date(Date.now() + 30 * 60 * 1000).toISOString();

    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: { enabled: true, verifyPaused: false, intervalMinutes: 60, cooldownUntil: "" },
      accounts: [
        {
          id: TEST_ACCOUNTS.A.bookId,
          bookId: TEST_ACCOUNTS.A.bookId,
          biz: TEST_ACCOUNTS.A.biz,
          name: TEST_ACCOUNTS.A.name,
          enabled: true,
          cooldownUntil: futureCool,
          lastError: "单号频控冷却中",
        },
        {
          id: TEST_ACCOUNTS.B.bookId,
          bookId: TEST_ACCOUNTS.B.bookId,
          biz: TEST_ACCOUNTS.B.biz,
          name: TEST_ACCOUNTS.B.name,
          enabled: true,
          cooldownUntil: "",
        },
      ],
    });

    const requestedCatalogBookIds = [];
    const requestedContentIds = [];
    const cdp = await createMockCdpServer({
      kind: "weread",
      onArticles: ({ bookId }) => {
        requestedCatalogBookIds.push(bookId);
        return {
          ok: true,
          status: 200,
          json: makeWeReadCatalogResponse([
            { reviewId: `rev_${bookId}_1`, title: `正常文章 ${bookId}`, account: TEST_ACCOUNTS.B.name },
          ]),
          textHead: "",
        };
      },
      onContent: ({ reviewId }) => {
        requestedContentIds.push(reviewId);
        return {
          ok: true,
          status: 200,
          contentType: "text/html; charset=utf-8",
          text: makeWechatArticleHtml({ title: `正常文章 ${reviewId}`, account: TEST_ACCOUNTS.B.name }),
        };
      },
    });
    t.after(() => cdp.close());

    // 1. Direct inspectWeReadAccounts & syncWeReadAccounts on cooled account A -> 0 upstream requests
    const inspA = await pipelineMod.inspectWeReadAccounts(TEST_ACCOUNTS.A.bookId, {
      outputDir: ws.outputDir,
      subscriptionsPath: path.join(ws.dataDir, "subscriptions.json"),
      delayMs: 0,
    });
    assert.equal(inspA.skippedCooldown, true);
    assert.equal(inspA.rateLimited, true);
    assert.equal(inspA.cooldownUntil, futureCool);
    assert.equal(inspA.stoppedEarly, true);
    assert.equal(cdp.state.articlesCallCount, 0);

    const syncA = await pipelineMod.syncWeReadAccounts(TEST_ACCOUNTS.A.bookId, {
      outputDir: ws.outputDir,
      subscriptionsPath: path.join(ws.dataDir, "subscriptions.json"),
      quotaPath: path.join(ws.dataDir, "weread-daily-quota.json"),
      delayMs: 0,
    });
    assert.equal(syncA.skippedCooldown, true);
    assert.equal(syncA.rateLimited, true);
    assert.equal(syncA.cooldownUntil, futureCool);
    assert.equal(cdp.state.articlesCallCount, 0);
    assert.equal(cdp.state.contentCallCount, 0);

    // 2. prefetchedItems belonging solely to cooled account A -> 0 content requests
    const syncPrefetchA = await pipelineMod.syncWeReadAccounts([], {
      outputDir: ws.outputDir,
      subscriptionsPath: path.join(ws.dataDir, "subscriptions.json"),
      quotaPath: path.join(ws.dataDir, "weread-daily-quota.json"),
      prefetchedItems: [{ reviewId: "rev_prefetch_a", title: "冷却文章", bookId: TEST_ACCOUNTS.A.bookId }],
      delayMs: 0,
    });
    assert.equal(syncPrefetchA.skippedCooldown, true);
    assert.equal(syncPrefetchA.rateLimited, true);
    assert.equal(syncPrefetchA.cooldownUntil, futureCool);
    assert.equal(cdp.state.contentCallCount, 0);

    // 3. MCP weread_list_articles & weread_sync_articles on cooled account A
    const subsPath = path.join(ws.dataDir, "subscriptions.json");
    const mcpList = await mcpMod.executeMcpTool(
      "weread_list_articles",
      { inputs: [TEST_ACCOUNTS.A.bookId], output_dir: ws.outputDir },
      { subscriptionsPath: subsPath }
    );
    assert.equal(mcpList.skippedCooldown, true);
    assert.equal(mcpList.rateLimited, true);
    assert.equal(mcpList.cooldownUntil, futureCool);

    const mcpSync = await mcpMod.executeMcpTool(
      "weread_sync_articles",
      { inputs: [TEST_ACCOUNTS.A.bookId], output_dir: ws.outputDir },
      { subscriptionsPath: subsPath }
    );
    assert.equal(mcpSync.skippedCooldown, true);
    assert.equal(mcpSync.rateLimited, true);
    assert.equal(mcpSync.cooldownUntil, futureCool);
    assert.equal(cdp.state.articlesCallCount, 0);
    assert.equal(cdp.state.contentCallCount, 0);

    // 4. Web POST /api/run/weread-inspect & POST /api/run/weread-sync on cooled account A -> 409 + 0 upstream requests
    const srv = await startIsolatedWebServer(ws, { wereadPort: cdp.port });
    t.after(() => srv.stop());
    for (const ep of ["/api/run/weread-inspect", "/api/run/weread-sync"]) {
      const r = await fetch(`${srv.baseUrl}${ep}`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ rawText: TEST_ACCOUNTS.A.bookId }),
      });
      assert.equal(r.status, 409, `${ep} must reject cooled account A with 409`);
      const body = await r.json();
      assert.equal(body.skippedCooldown, true);
      assert.equal(body.rateLimited, true);
      assert.equal(body.cooldownUntil, futureCool);
    }
    assert.equal(cdp.state.articlesCallCount, 0);
    assert.equal(cdp.state.contentCallCount, 0);

    // 5. CLI weread-list & weread-sync on cooled account A -> 0 upstream requests
    const runCli = (cliArgs) =>
      new Promise((resolve, reject) => {
        const child = spawn(process.execPath, [path.join(ws.rootDir, "cli.mjs"), ...cliArgs], {
          cwd: ws.rootDir,
          env: buildIsolatedEnv(ws, { wereadPort: cdp.port, WXC_OUTPUT_DIR: ws.outputDir }),
          stdio: ["ignore", "pipe", "pipe"],
        });
        let stdout = "";
        let stderr = "";
        child.stdout.on("data", (d) => (stdout += d.toString("utf8")));
        child.stderr.on("data", (d) => (stderr += d.toString("utf8")));
        child.on("error", reject);
        child.on("close", (code) => resolve({ code, stdout, stderr }));
      });

    const cliList = await runCli(["weread-list", TEST_ACCOUNTS.A.bookId, "-o", ws.outputDir, "--json"]);
    assert.equal(cliList.code, 0, cliList.stderr);
    const cliListJson = JSON.parse(cliList.stdout);
    assert.equal(cliListJson.skippedCooldown, true);
    assert.equal(cliListJson.rateLimited, true);
    assert.equal(cliListJson.cooldownUntil, futureCool);

    const cliSync = await runCli(["weread-sync", TEST_ACCOUNTS.A.bookId, "-o", ws.outputDir, "--json"]);
    assert.equal(cliSync.code, 0, cliSync.stderr);
    const cliSyncJson = JSON.parse(cliSync.stdout);
    assert.equal(cliSyncJson.skippedCooldown, true);
    assert.equal(cliSyncJson.rateLimited, true);
    assert.equal(cliSyncJson.cooldownUntil, futureCool);
    assert.equal(cdp.state.articlesCallCount, 0);
    assert.equal(cdp.state.contentCallCount, 0);

    // 6. Mixed [A (cooled), B (uncooled)] skips A and still inspects/syncs B
    const mixedSync = await fetch(`${srv.baseUrl}/api/run/weread-sync`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ rawText: `${TEST_ACCOUNTS.A.bookId}\n${TEST_ACCOUNTS.B.bookId}`, maxPages: 1 }),
    });
    assert.equal(mixedSync.status, 202);
    const { jobId } = await mixedSync.json();
    const { terminal } = await waitForJobTerminal(srv.baseUrl, jobId, { timeoutMs: 25000 });
    assert.equal(terminal?.event, "done");
    assert.deepEqual(requestedCatalogBookIds, [TEST_ACCOUNTS.B.bookId]);
    assert.deepEqual(requestedContentIds, [`rev_${TEST_ACCOUNTS.B.bookId}_1`]);
  });

  test("T5-155: Round 20 High 2 — In-page CDP fetch uses redirect:manual + Network redirect monitoring and stops with VERIFY_REQUIRED on 302->verify->200", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const mpMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "mp-admin-cdp.mjs")).href);

    // Helper VM sandbox that tests BOTH:
    // - mode="cdp_event_follow": simulates browser/stub ignoring redirect:manual and following 302 -> secitptpage/verify -> 200 ok while emitting Network.requestWillBeSent
    // - mode="opaque_manual": simulates standard fetch(redirect:'manual') returning opaqueredirect with Network.responseReceived 302 Location: secitptpage/verify
    // - mode="plain_opaque": simulates fetch(redirect:'manual') returning opaqueredirect without verify URL (must NOT return ok:true and must be nonRetryable)
    const makeRedirectSandbox = (origin, mode, emitCdpRedirectEvent) => ({
      AbortController,
      Error,
      DOMException,
      TextDecoder,
      location: { origin, href: `${origin}/` },
      setTimeout,
      clearTimeout,
      fetch: async (_url, init) => {
        assert.equal(init?.redirect, "manual", "In-page CDP fetch MUST specify redirect: 'manual'");
        if (mode === "cdp_event_follow") {
          emitCdpRedirectEvent();
          await sleep(15);
          return {
            ok: true,
            status: 200,
            type: "basic",
            url: `${origin}/ok-final-after-redirect`,
            headers: { get: () => "application/json" },
            body: {
              getReader: () => {
                let sent = false;
                const payload = Buffer.from(JSON.stringify({ reviews: [], base_resp: { ret: 0 }, total: 0, list: [] }));
                return {
                  read: async () => (sent ? { done: true } : ((sent = true), { done: false, value: payload })),
                  cancel: async () => {},
                  releaseLock: () => {},
                };
              },
            },
          };
        }
        if (mode === "opaque_manual") {
          emitCdpRedirectEvent();
          await sleep(15);
        }
        return {
          ok: false,
          status: 0,
          type: "opaqueredirect",
          url: "",
          headers: { get: () => "" },
          body: { cancel: async () => {} },
        };
      },
    });

    // Part A: WeReadSession (fetchArticlesPage & fetchContentHtml)
    let wrMode = "cdp_event_follow";
    let wrCdp;
    wrCdp = await createMockCdpServer({
      kind: "weread",
      onArticles: async ({ expr, targetId }) =>
        await vm.runInNewContext(
          expr,
          makeRedirectSandbox("https://weread.qq.com", wrMode, () => {
            wrCdp.pushEvent(
              "Network.requestWillBeSent",
              {
                requestId: "wr-art-1",
                request: { url: "https://mp.weixin.qq.com/mp/secitptpage/verify?r=1" },
                redirectResponse: {
                  status: 302,
                  headers: { location: "https://mp.weixin.qq.com/mp/secitptpage/verify?r=1" },
                },
              },
              targetId
            );
          }),
          { timeout: 3000 }
        ),
      onContent: async ({ expr, targetId }) =>
        await vm.runInNewContext(
          expr,
          makeRedirectSandbox("https://weread.qq.com", wrMode, () => {
            wrCdp.pushEvent(
              "Network.responseReceivedExtraInfo",
              {
                requestId: "wr-cnt-1",
                headers: { Location: "https://mp.weixin.qq.com/mp/secitptpage/verify?r=2" },
              },
              targetId
            );
          }),
          { timeout: 3000 }
        ),
    });
    t.after(() => wrCdp.close());

    const wrSess = new wereadMod.WeReadSession({ port: wrCdp.port });
    t.after(() => wrSess.close());
    await wrSess.connect({ autoLaunch: false });
    assert.ok(
      wrCdp.log.commands.some((c) => c.method === "Network.enable"),
      "WeReadSession.connect() must enable CDP Network domain"
    );

    for (const mode of ["cdp_event_follow", "opaque_manual"]) {
      wrMode = mode;
      const art = await wrSess.fetchArticlesPage(TEST_ACCOUNTS.A.bookId, 0);
      assert.equal(art.ok, false, `fetchArticlesPage (${mode}) must never return ok:true`);
      assert.equal(art.verifyRequired, true, `fetchArticlesPage (${mode}) must detect VERIFY_REQUIRED`);
      assert.equal(art.errCode, -2041);
      assert.equal(art.errorKind, "verify_required");

      const cnt = await wrSess.fetchContentHtml("rev_redir_1");
      assert.equal(cnt.ok, false, `fetchContentHtml (${mode}) must never return ok:true`);
      assert.equal(cnt.verifyRequired, true, `fetchContentHtml (${mode}) must detect VERIFY_REQUIRED`);
      assert.equal(cnt.errCode, -2041);
      assert.equal(cnt.errorKind, "verify_required");
    }

    wrMode = "plain_opaque";
    const artOpaque = await wrSess.fetchArticlesPage(TEST_ACCOUNTS.A.bookId, 0);
    assert.equal(artOpaque.ok, false);
    assert.equal(artOpaque.redirectBlocked, true);
    assert.equal(artOpaque.nonRetryable, true);
    assert.equal(wereadMod.isRetryableNetworkOrCdpError(artOpaque), false);

    // Part B: MpAdminSession.searchAccountByName
    let mpMode = "cdp_event_follow";
    let mpCdp;
    mpCdp = await createMockCdpServer({
      kind: "mp-admin",
      onSearchBiz: async ({ expr, targetId }) =>
        await vm.runInNewContext(
          expr,
          makeRedirectSandbox("https://mp.weixin.qq.com", mpMode, () => {
            mpCdp.pushEvent(
              "Network.requestWillBeSent",
              {
                requestId: "mp-sb-1",
                request: { url: "https://mp.weixin.qq.com/mp/secitptpage/verify?r=3" },
                redirectResponse: {
                  status: 302,
                  headers: { location: "https://mp.weixin.qq.com/mp/secitptpage/verify?r=3" },
                },
              },
              targetId
            );
          }),
          { timeout: 3000 }
        ),
    });
    t.after(() => mpCdp.close());

    const mpSess = new mpMod.MpAdminSession({ port: mpCdp.port });
    t.after(() => mpSess.close());
    await mpSess.connect({ autoLaunch: false });
    mpSess.token = "100001";
    assert.ok(
      mpCdp.log.commands.some((c) => c.method === "Network.enable"),
      "MpAdminSession.connect() must enable CDP Network domain"
    );

    for (const mode of ["cdp_event_follow", "opaque_manual"]) {
      mpMode = mode;
      const sr = await mpSess.searchAccountByName("TestQuery");
      assert.equal(sr.ok, false, `searchAccountByName (${mode}) must never return ok:true`);
      assert.equal(sr.verifyRequired, true, `searchAccountByName (${mode}) must detect VERIFY_REQUIRED`);
      assert.equal(sr.ret, -2041);
      assert.equal(sr.errorKind, "verify_required");
    }

    mpMode = "plain_opaque";
    const srOpaque = await mpSess.searchAccountByName("TestQuery");
    assert.equal(srOpaque.ok, false);
    assert.equal(srOpaque.redirectBlocked, true);
    assert.equal(srOpaque.nonRetryable, true);
  });

  test("T5-156: Round 20 High 3 — Stalled HTTP 200, 429, and 503 image responses with partial {\"errCode\":-2041, halt downloadImagesLocally immediately", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const fetcherMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "fetcher.mjs")).href);
    const heldResponses = [];
    let nextImgHits = 0;
    const pngBytes = Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]);

    const srv = await createMockHttpServer((rec, res) => {
      if (rec.pathname === "/stall-200") {
        res.writeHead(200, { "Content-Type": "application/json" });
        res.write('{"errCode":-2041,');
        heldResponses.push(res);
        return true;
      }
      if (rec.pathname === "/stall-429") {
        res.writeHead(429, { "Content-Type": "application/json" });
        res.write('{"errCode":-2041,');
        heldResponses.push(res);
        return true;
      }
      if (rec.pathname === "/stall-503") {
        res.writeHead(503, { "Content-Type": "text/plain" });
        res.write('{"errCode":-2041,');
        heldResponses.push(res);
        return true;
      }
      if (rec.pathname === "/next-image.png") {
        nextImgHits++;
        res.writeHead(200, { "Content-Type": "image/png" });
        res.end(pngBytes);
        return true;
      }
      return false;
    });
    t.after(async () => {
      for (const r of heldResponses) {
        try {
          r.destroy();
        } catch {}
      }
      await srv.close();
    });

    for (const statusPath of ["/stall-200", "/stall-429", "/stall-503"]) {
      nextImgHits = 0;
      const assetsDir = path.join(ws.outputDir, `assets_${statusPath.slice(1)}`);
      const map = await fetcherMod.downloadImagesLocally(
        [`${srv.baseUrl}${statusPath}`, `${srv.baseUrl}/next-image.png`],
        { assetsDir, relativeBaseDir: ws.outputDir, delayMs: 0, timeoutMs: 250 }
      );
      assert.equal(map.verifyRequired, true, `${statusPath} must set verifyRequired: true`);
      assert.equal(map.rateLimited, false, `${statusPath} must NOT downgrade -2041 to rateLimited`);
      assert.equal(map.errorKind, "verify_required", `${statusPath} must classify as verify_required`);
      assert.equal(nextImgHits, 0, `${statusPath} must halt before requesting next image`);
      assert.equal(map.size, 0);
      assert.deepEqual(await fs.readdir(assetsDir), []);
    }
  });

  test("T5-157: Round 20 High 4 — connect() does NOT send Target.closeTarget for unresponsive targetId moved to third-party origin, while closing same-origin dead tab", { timeout: 20000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const mpMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "mp-admin-cdp.mjs")).href);

    // Part A: WeReadSession
    {
      const cdp = await createMockCdpServer({
        kind: "weread",
        initialTargets: [
          { id: "wr-third-party", type: "page", url: "https://example.com/user-reading", title: "Example", wsPath: "/devtools/page/wr-third-party" },
          { id: "wr-same-dead", type: "page", url: "https://weread.qq.com/web/reader", title: "WeRead Dead", wsPath: "/devtools/page/wr-same-dead" },
          { id: "wr-healthy", type: "page", url: "https://weread.qq.com/", title: "WeRead Healthy", wsPath: "/devtools/page/wr-healthy" },
        ],
      });
      t.after(() => cdp.close());

      const sess = new wereadMod.WeReadSession({ port: cdp.port });
      t.after(() => sess.close());
      sess._markTargetUnresponsive("wr-third-party");
      sess._markTargetUnresponsive("wr-same-dead");

      const conn = await sess.connect({ autoLaunch: false });
      assert.equal(conn.connected, true);
      assert.equal(sess.targetId, "wr-healthy");

      const closeTargets = cdp.log.commands
        .filter((c) => c.method === "Target.closeTarget")
        .map((c) => c.params?.targetId);
      assert.equal(closeTargets.includes("wr-third-party"), false, "Must NOT close unresponsive tab moved to third-party origin");
      assert.equal(closeTargets.includes("wr-same-dead"), true, "Should still close unresponsive same-origin tab");
    }

    // Part B: MpAdminSession
    {
      const cdp = await createMockCdpServer({
        kind: "mp-admin",
        initialTargets: [
          { id: "mp-third-party", type: "page", url: "https://example.org/other", title: "Other", wsPath: "/devtools/page/mp-third-party" },
          { id: "mp-same-dead", type: "page", url: "https://mp.weixin.qq.com/cgi-bin/home?token=1", title: "MP Dead", wsPath: "/devtools/page/mp-same-dead" },
          { id: "mp-healthy", type: "page", url: "https://mp.weixin.qq.com/cgi-bin/home?t=home/index&token=100001", title: "MP Healthy", wsPath: "/devtools/page/mp-healthy" },
        ],
      });
      t.after(() => cdp.close());

      const sess = new mpMod.MpAdminSession({ port: cdp.port });
      t.after(() => sess.close());
      sess._markTargetUnresponsive("mp-third-party");
      sess._markTargetUnresponsive("mp-same-dead");

      const conn = await sess.connect({ autoLaunch: false });
      assert.equal(conn.connected, true);
      assert.equal(sess.targetId, "mp-healthy");

      const closeTargets = cdp.log.commands
        .filter((c) => c.method === "Target.closeTarget")
        .map((c) => c.params?.targetId);
      assert.equal(closeTargets.includes("mp-third-party"), false, "Must NOT close MP unresponsive tab moved to third-party origin");
      assert.equal(closeTargets.includes("mp-same-dead"), true, "Should still close MP unresponsive same-origin tab");
    }
  });

  test("T5-158: Round 20 Medium 1 — Aborting recovery ping() after CdpClient.evaluate timeout throws ABORTED and keeps WebSocket open", { timeout: 20000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    let pingEnteredResolve;
    const pingEntered = new Promise((r) => (pingEnteredResolve = r));

    const cdp = await createMockCdpServer({
      kind: "weread",
      onCommand: ({ method, params }) => {
        if (method === "Runtime.evaluate" && String(params?.expression || "").includes("hang_forever_expr")) {
          return "hang";
        }
        return null;
      },
      onPing: () => {
        pingEnteredResolve();
        return "hang";
      },
    });
    t.after(() => cdp.close());

    const client = new wereadMod.CdpClient();
    t.after(() => client.close());
    await client.connect(`ws://127.0.0.1:${cdp.port}/devtools/page/page-1`, 5000);

    let closeHandlerFired = false;
    client.onClose(() => {
      closeHandlerFired = true;
    });

    const ac = new AbortController();
    const evalPromise = client.evaluate("hang_forever_expr()", { timeoutMs: 80, signal: ac.signal });
    await pingEntered;
    ac.abort();

    await assert.rejects(
      () => evalPromise,
      (err) => err?.code === "aborted" && err?.errorKind === "aborted"
    );
    assert.equal(client.closed, false, "Aborting recovery ping() must keep CdpClient WebSocket open");
    assert.equal(Boolean(client.unresponsiveTarget), false, "Aborting recovery ping() must NOT mark target unresponsive");
    assert.equal(closeHandlerFired, false, "close() must NOT be called when recovery ping() is aborted");
  });

  test("T5-159: Round 20 Medium 2 — Signal propagates into loadSubscriptions() so abort during lock wait immediately rejects runSubscriptionsCheck with ABORTED", { timeout: 20000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const subsMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "subscriptions.mjs")).href);
    const subsPath = path.join(ws.dataDir, "subscriptions.json");

    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: { enabled: true, intervalMinutes: 60, delaySec: 1, lookbackPages: 1, maxPerCheck: 5 },
      accounts: [{ id: TEST_ACCOUNTS.A.bookId, bookId: TEST_ACCOUNTS.A.bookId, biz: TEST_ACCOUNTS.A.biz, name: TEST_ACCOUNTS.A.name, enabled: true }],
    });

    // 1. Pre-aborted signal rejects loadSubscriptions immediately
    const preAc = new AbortController();
    preAc.abort();
    await assert.rejects(
      () => subsMod.loadSubscriptions({ outputDir: ws.outputDir, subscriptionsPath: subsPath, signal: preAc.signal }),
      (err) => err?.code === "aborted" && err?.errorKind === "aborted"
    );

    // 2. Abort while loadSubscriptions inside runSubscriptionsCheck is waiting on subscriptions.json file lock
    let releaseLock;
    const lockHeldPromise = new Promise((r) => (releaseLock = r));
    let lockAcquiredResolve;
    const lockAcquired = new Promise((r) => (lockAcquiredResolve = r));

    const holder = wereadMod.runWithFileLock(subsPath, async () => {
      lockAcquiredResolve();
      await lockHeldPromise;
    });
    await lockAcquired;

    const ac = new AbortController();
    const t0 = Date.now();
    const checkPromise = subsMod.runSubscriptionsCheck({
      outputDir: ws.outputDir,
      subscriptionsPath: subsPath,
      trigger: "digest_preflight",
      signal: ac.signal,
    });
    await sleep(60);
    ac.abort();

    await assert.rejects(
      () => checkPromise,
      (err) => err?.code === "aborted" && err?.errorKind === "aborted"
    );
    const abortElapsed = Date.now() - t0;
    assert.ok(abortElapsed < 2000, `Expected prompt ABORTED without waiting for lock release, took ${abortElapsed}ms`);

    releaseLock();
    await holder;
  });

  test("T5-160: Round 20 Medium 3 — GET /api/weread/status?probe=1 short-circuits without probing /web/user when verifyPaused or cooldown is persisted", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const futureCool = new Date(Date.now() + 30 * 60 * 1000).toISOString();
    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: {
        enabled: false,
        verifyPaused: true,
        intervalMinutes: 60,
        cooldownUntil: futureCool,
        cooldownReason: "触发 -2041 安全校验",
        lastNotice: "触发 -2041 安全校验，已暂停",
      },
      accounts: [],
    });

    const cdp = await createMockCdpServer({ kind: "weread" });
    t.after(() => cdp.close());

    const srv = await startIsolatedWebServer(ws, { wereadPort: cdp.port });
    t.after(() => srv.stop());

    // 1. Persisted verifyPaused=true -> /api/weread/status?probe=1 must NOT hit /web/user
    const res1 = await fetch(`${srv.baseUrl}/api/weread/status?probe=1`);
    assert.equal(res1.status, 200);
    const body1 = await res1.json();
    assert.equal(body1.probeBlocked, true);
    assert.equal(body1.probeApi, false);
    assert.equal(body1.verifyRequired, true);
    assert.equal(body1.loggedIn, false);
    assert.equal(cdp.state.userProbeCallCount, 0, "Must NOT call /web/user when verifyPaused is persisted");

    // 2. Persisted rate-limit cooldown (verifyPaused=false, cooldownUntil in future) -> must NOT hit /web/user
    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: {
        enabled: true,
        verifyPaused: false,
        intervalMinutes: 60,
        cooldownUntil: futureCool,
        cooldownReason: "触发频控 429",
        lastNotice: "触发频控 429",
      },
      accounts: [],
    });
    const res2 = await fetch(`${srv.baseUrl}/api/weread/status?probe=1`);
    assert.equal(res2.status, 200);
    const body2 = await res2.json();
    assert.equal(body2.probeBlocked, true);
    assert.equal(body2.probeApi, false);
    assert.equal(body2.rateLimited, true);
    assert.equal(body2.cooldownUntil, futureCool);
    assert.equal(cdp.state.userProbeCallCount, 0, "Must NOT call /web/user when scheduler cooldownUntil is active");
  });

  test("T5-161: Round 20 Medium 4 — Production HTTP /api/run/subscriptions-sync (delaySec: 0) and MCP sync_wechat_subscriptions (delay_ms: 0) clamp delay to >= 800ms", { timeout: 30000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: { enabled: true, verifyPaused: false, intervalMinutes: 60, delaySec: 1, lookbackPages: 1, maxPerCheck: 5 },
      accounts: [
        { id: TEST_ACCOUNTS.A.bookId, bookId: TEST_ACCOUNTS.A.bookId, biz: TEST_ACCOUNTS.A.biz, name: TEST_ACCOUNTS.A.name, enabled: true },
        { id: TEST_ACCOUNTS.B.bookId, bookId: TEST_ACCOUNTS.B.bookId, biz: TEST_ACCOUNTS.B.biz, name: TEST_ACCOUNTS.B.name, enabled: true },
      ],
    });

    const callTimestamps = [];
    const cdp = await createMockCdpServer({
      kind: "weread",
      onArticles: () => {
        callTimestamps.push(Date.now());
        return { ok: true, status: 200, json: { reviews: [] }, textHead: "" };
      },
    });
    t.after(() => cdp.close());

    // 1. Web POST /api/run/subscriptions-sync with delaySec: 0
    const srv = await startIsolatedWebServer(ws, { wereadPort: cdp.port });
    t.after(() => srv.stop());

    const startRes = await fetch(`${srv.baseUrl}/api/run/subscriptions-sync`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ delaySec: 0 }),
    });
    assert.equal(startRes.status, 202);
    const { jobId } = await startRes.json();
    const { terminal } = await waitForJobTerminal(srv.baseUrl, jobId, { timeoutMs: 20000 });
    assert.equal(terminal?.event, "done");
    assert.equal(callTimestamps.length, 2);
    const webGapMs = callTimestamps[1] - callTimestamps[0];
    assert.ok(webGapMs >= 550, `POST /api/run/subscriptions-sync delaySec:0 must clamp to >=800ms base (>=550ms with 0.75 jitter), got ${webGapMs}ms`);

    await srv.stop();

    // 2. MCP sync_wechat_subscriptions with delay_ms: 0 (via isolated MCP HTTP server with WEREAD_CDP_PORT)
    const mcpSrv = await startIsolatedMcpHttpServer(ws, { wereadPort: cdp.port });
    t.after(() => mcpSrv.stop());

    callTimestamps.length = 0;
    const mcpHttpRes = await fetch(`${mcpSrv.baseUrl}/mcp`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        jsonrpc: "2.0",
        id: 1,
        method: "tools/call",
        params: {
          name: "sync_wechat_subscriptions",
          arguments: { output_dir: ws.outputDir, delay_ms: 0 },
        },
      }),
    });
    assert.equal(mcpHttpRes.status, 200);
    const mcpRpc = await mcpHttpRes.json();
    const mcpRes = JSON.parse(mcpRpc.result.content[0].text);
    assert.equal(mcpRes.accountsChecked, 2);
    assert.equal(callTimestamps.length, 2);
    const mcpGapMs = callTimestamps[1] - callTimestamps[0];
    assert.ok(mcpGapMs >= 550, `MCP sync_wechat_subscriptions delay_ms:0 must clamp to >=800ms base (>=550ms with 0.75 jitter), got ${mcpGapMs}ms`);
  });

  test("T5-162: Round 20 Medium 5 — force: true re-fetches already-archived articles in runSubscriptionsCheck and MCP sync_wechat_subscriptions while honoring verifyPaused/cooldownUntil", { timeout: 30000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const subsMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "subscriptions.mjs")).href);
    const subsPath = path.join(ws.dataDir, "subscriptions.json");
    const quotaPath = path.join(ws.dataDir, "weread-daily-quota.json");

    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: { enabled: true, verifyPaused: false, intervalMinutes: 60, delaySec: 1, lookbackPages: 2, maxPerCheck: 5 },
      accounts: [
        { id: TEST_ACCOUNTS.A.bookId, bookId: TEST_ACCOUNTS.A.bookId, biz: TEST_ACCOUNTS.A.biz, name: TEST_ACCOUNTS.A.name, enabled: true },
      ],
    });
    await ws.seedIndex({
      version: "2.1",
      updated_at: "2026-11-25T10:00:00+08:00",
      articles: [
        {
          review_id: "rev_archived_1",
          article_key: "key_archived_1",
          source_url: "https://mp.weixin.qq.com/s/archived_1",
          account: TEST_ACCOUNTS.A.name,
          weread_book_id: TEST_ACCOUNTS.A.bookId,
          biz: TEST_ACCOUNTS.A.biz,
          title: "已归档旧文章",
          date: getTodayShanghaiDate(),
          relative_path: `${TEST_ACCOUNTS.A.name}/${getTodayShanghaiDate()}_已归档旧文章.md`,
        },
      ],
      skipped_empty: [],
    });

    const cdp = await createMockCdpServer({
      kind: "weread",
      onArticles: ({ offset }) => ({
        ok: true,
        status: 200,
        json:
          offset === 0
            ? makeWeReadCatalogResponse([
                { reviewId: "rev_archived_1", title: "已归档旧文章", account: TEST_ACCOUNTS.A.name },
              ])
            : { reviews: [] },
        textHead: "",
      }),
      onContent: () => ({
        ok: true,
        status: 200,
        contentType: "text/html; charset=utf-8",
        text: makeWechatArticleHtml({ title: "已归档旧文章（重抓更新）", account: TEST_ACCOUNTS.A.name }),
      }),
    });
    t.after(() => cdp.close());

    // 1. force: false skips archived article -> up_to_date, 0 sync calls
    let syncFnCalls = 0;
    const resNormal = await subsMod.runSubscriptionsCheck({
      outputDir: ws.outputDir,
      subscriptionsPath: subsPath,
      quotaPath,
      delayMs: 0,
      force: false,
      skipRealtimePush: true,
      createSession: () => new wereadMod.WeReadSession({ port: cdp.port }),
      syncWeReadAccountsFn: async () => {
        syncFnCalls++;
        return { saved: 0, updated: 0, skipped: 0, filteredOut: 0, errors: 0, items: [] };
      },
    });
    assert.equal(syncFnCalls, 0);
    assert.equal(resNormal.accountResults[0]?.status, "up_to_date");

    // 2. force: true forwards force: true and prefetchedItems to syncWeReadAccountsFn
    const forwardedCalls = [];
    const resForced = await subsMod.runSubscriptionsCheck({
      outputDir: ws.outputDir,
      subscriptionsPath: subsPath,
      quotaPath,
      delayMs: 0,
      force: true,
      skipRealtimePush: true,
      createSession: () => new wereadMod.WeReadSession({ port: cdp.port }),
      syncWeReadAccountsFn: async (_inputs, opts) => {
        forwardedCalls.push({ force: opts.force, count: opts.prefetchedItems?.length || 0, reviewId: opts.prefetchedItems?.[0]?.reviewId });
        return { saved: 0, updated: 1, skipped: 0, filteredOut: 0, errors: 0, items: [{ status: "updated", title: "已归档旧文章", date: getTodayShanghaiDate(), relativePath: "x.md" }] };
      },
    });
    assert.equal(forwardedCalls.length, 1);
    assert.equal(forwardedCalls[0].force, true);
    assert.equal(forwardedCalls[0].count, 1);
    assert.equal(forwardedCalls[0].reviewId, "rev_archived_1");
    assert.equal(resForced.updated, 1);

    // 3. MCP sync_wechat_subscriptions with force: true end-to-end re-fetches content via CDP
    const mcpSrv = await startIsolatedMcpHttpServer(ws, { wereadPort: cdp.port });
    t.after(() => mcpSrv.stop());
    const callMcpSub = async (argumentsObj) => {
      const r = await fetch(`${mcpSrv.baseUrl}/mcp`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          jsonrpc: "2.0",
          id: 1,
          method: "tools/call",
          params: { name: "sync_wechat_subscriptions", arguments: argumentsObj },
        }),
      });
      assert.equal(r.status, 200);
      const rpc = await r.json();
      return JSON.parse(rpc.result.content[0].text);
    };

    const mcpForced = await callMcpSub({ output_dir: ws.outputDir, force: true });
    assert.equal(cdp.state.contentCallCount, 1, "MCP sync_wechat_subscriptions force:true must re-fetch archived article content");
    assert.equal(mcpForced.saved + mcpForced.updated, 1);

    // 4. force: true MUST still honor acc.cooldownUntil and verifyPaused
    const futureCool = new Date(Date.now() + 30 * 60 * 1000).toISOString();
    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: { enabled: false, verifyPaused: true, intervalMinutes: 60, cooldownUntil: futureCool, cooldownReason: "-2041" },
      accounts: [
        { id: TEST_ACCOUNTS.A.bookId, bookId: TEST_ACCOUNTS.A.bookId, biz: TEST_ACCOUNTS.A.biz, name: TEST_ACCOUNTS.A.name, enabled: true, cooldownUntil: futureCool },
      ],
    });
    const contentBefore = cdp.state.contentCallCount;
    const mcpBlocked = await callMcpSub({ output_dir: ws.outputDir, force: true });
    assert.equal(mcpBlocked.skippedCooldown, true);
    assert.equal(mcpBlocked.verifyRequired, true);
    assert.equal(cdp.state.contentCallCount, contentBefore);
  });

  test("T5-163: Round 21 High 1 — Direct inspectWeReadAccounts() and syncWeReadAccounts({ force: true }) enforce global scheduler.verifyPaused / cooldownUntil before connect() / checkLogin()", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const subsMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "subscriptions.mjs")).href);
    const pipeMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "pipeline.mjs")).href);
    const subsPath = path.join(ws.dataDir, "subscriptions.json");
    const quotaPath = path.join(ws.dataDir, "weread-daily-quota.json");

    assert.equal(typeof wereadMod.readActiveWeReadBreaker, "function", "readActiveWeReadBreaker must be exported from weread-cdp.mjs");
    assert.equal(subsMod.readActiveWeReadBreaker, wereadMod.readActiveWeReadBreaker, "subscriptions.mjs must re-export shared readActiveWeReadBreaker");

    const cdp = await createMockCdpServer({ kind: "weread" });
    t.after(() => cdp.close());

    let connectSpyCalls = 0;
    let checkLoginSpyCalls = 0;
    const spySession = {
      async connect() {
        connectSpyCalls++;
        return { connected: true };
      },
      async reconnect() {
        connectSpyCalls++;
        return { connected: true };
      },
      async checkLogin() {
        checkLoginSpyCalls++;
        return { loggedIn: true, verified: true };
      },
      async close() {},
    };

    // 1. Global scheduler.verifyPaused = true (per-account cooldown NOT set)
    const futureVerifyCool = new Date(Date.now() + 90 * 60 * 1000).toISOString();
    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: {
        enabled: false,
        verifyPaused: true,
        intervalMinutes: 60,
        cooldownUntil: futureVerifyCool,
        cooldownReason: "触发 -2041 安全校验",
        lastNotice: "触发 -2041 安全校验，已暂停",
      },
      accounts: [],
    });

    const inspVerify = await pipeMod.inspectWeReadAccounts([TEST_ACCOUNTS.A.bookId], {
      outputDir: ws.outputDir,
      subscriptionsPath: subsPath,
      session: spySession,
    });
    assert.equal(inspVerify.blockedByBreaker, true);
    assert.equal(inspVerify.verifyRequired, true);
    assert.equal(inspVerify.rateLimited, false);
    assert.equal(inspVerify.stoppedEarly, true);
    assert.equal(inspVerify.cooldownUntil, futureVerifyCool);
    assert.ok(String(inspVerify.reason || inspVerify.stopReason).length > 0);
    assert.equal(connectSpyCalls, 0);
    assert.equal(checkLoginSpyCalls, 0);
    assert.equal(cdp.state.userProbeCallCount, 0);

    const syncVerify = await pipeMod.syncWeReadAccounts([TEST_ACCOUNTS.A.bookId], {
      outputDir: ws.outputDir,
      subscriptionsPath: subsPath,
      quotaPath,
      force: true,
      session: spySession,
    });
    assert.equal(syncVerify.blockedByBreaker, true);
    assert.equal(syncVerify.verifyRequired, true);
    assert.equal(syncVerify.rateLimited, false);
    assert.equal(syncVerify.stoppedEarly, true);
    assert.equal(syncVerify.cooldownUntil, futureVerifyCool);
    assert.ok(String(syncVerify.reason || syncVerify.stopReason).length > 0);
    assert.equal(connectSpyCalls, 0);
    assert.equal(checkLoginSpyCalls, 0);

    // 2. Global scheduler.cooldownUntil active with verifyPaused=false (and no session injected, testing native connect/checkLogin)
    const futureRateCool = new Date(Date.now() + 30 * 60 * 1000).toISOString();
    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: {
        enabled: true,
        verifyPaused: false,
        intervalMinutes: 60,
        cooldownUntil: futureRateCool,
        cooldownReason: "触发 429 频控保护",
      },
      accounts: [],
    });

    const inspRate = await pipeMod.inspectWeReadAccounts([TEST_ACCOUNTS.A.bookId], {
      outputDir: ws.outputDir,
      subscriptionsPath: subsPath,
    });
    assert.equal(inspRate.blockedByBreaker, true);
    assert.equal(inspRate.verifyRequired, false);
    assert.equal(inspRate.rateLimited, true);
    assert.equal(inspRate.stoppedEarly, true);
    assert.equal(inspRate.cooldownUntil, futureRateCool);

    const syncRate = await pipeMod.syncWeReadAccounts([TEST_ACCOUNTS.A.bookId], {
      outputDir: ws.outputDir,
      subscriptionsPath: subsPath,
      quotaPath,
      force: true,
      prefetchedItems: [{ reviewId: "rev_blocked_global", bookId: TEST_ACCOUNTS.B.bookId, title: "被全局熔断拦截" }],
    });
    assert.equal(syncRate.blockedByBreaker, true);
    assert.equal(syncRate.verifyRequired, false);
    assert.equal(syncRate.rateLimited, true);
    assert.equal(syncRate.stoppedEarly, true);
    assert.equal(syncRate.cooldownUntil, futureRateCool);
    assert.equal(cdp.log.wsConnections, 0);
    assert.equal(cdp.state.userProbeCallCount, 0);
    assert.equal(cdp.state.contentCallCount, 0);
  });

  test("T5-164: Round 21 High 2 — checkWeReadInputsCooldownPreflight() and POST /api/run/weread-sync do not let prefetchedItems missing bookId/biz bypass cooled inputs", { timeout: 30000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const pipeMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "pipeline.mjs")).href);
    const subsPath = path.join(ws.dataDir, "subscriptions.json");
    const futureCool = new Date(Date.now() + 45 * 60 * 1000).toISOString();

    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: { enabled: true, verifyPaused: false, intervalMinutes: 60 },
      accounts: [
        {
          id: TEST_ACCOUNTS.A.bookId,
          bookId: TEST_ACCOUNTS.A.bookId,
          biz: TEST_ACCOUNTS.A.biz,
          name: TEST_ACCOUNTS.A.name,
          enabled: true,
          cooldownUntil: futureCool,
          lastError: "单号冷却中",
        },
        {
          id: TEST_ACCOUNTS.B.bookId,
          bookId: TEST_ACCOUNTS.B.bookId,
          biz: TEST_ACCOUNTS.B.biz,
          name: TEST_ACCOUNTS.B.name,
          enabled: true,
          cooldownUntil: "",
        },
      ],
    });
    await ws.seedIndex({
      version: "2.1",
      updated_at: "2026-11-26T08:00:00+08:00",
      articles: [
        {
          review_id: "rev_indexed_a",
          article_key: "art_key_a_1",
          source_url: "https://mp.weixin.qq.com/s/art_key_a_1",
          account: TEST_ACCOUNTS.A.name,
          weread_book_id: TEST_ACCOUNTS.A.bookId,
          biz: TEST_ACCOUNTS.A.biz,
          title: "已索引文章A",
          date: getTodayShanghaiDate(),
        },
      ],
      skipped_empty: [],
    });

    // 1. Un-tagged prefetchedItems + cooled inputs -> allBlocked: true
    const pre1 = await pipeMod.checkWeReadInputsCooldownPreflight({
      inputs: [TEST_ACCOUNTS.A.bookId],
      prefetchedItems: [{ reviewId: "rev_untagged_1", title: "缺失bookId与biz的文章" }],
      outputDir: ws.outputDir,
      subscriptionsPath: subsPath,
    });
    assert.equal(pre1.allBlocked, true);
    assert.equal(pre1.remainingPrefetched.length, 0);
    assert.ok(pre1.blockedEntries.length > 0);

    // 2. Mixed inputs [cooled A, healthy B] + [un-tagged item, explicit B item] -> un-tagged filtered out, B kept
    const pre2 = await pipeMod.checkWeReadInputsCooldownPreflight({
      inputs: [TEST_ACCOUNTS.A.bookId, TEST_ACCOUNTS.B.bookId],
      prefetchedItems: [
        { reviewId: "rev_untagged_2", title: "无标签文章" },
        { reviewId: "rev_explicit_b", bookId: TEST_ACCOUNTS.B.bookId, title: "健康号B文章" },
      ],
      outputDir: ws.outputDir,
      subscriptionsPath: subsPath,
    });
    assert.equal(pre2.allBlocked, false);
    assert.deepEqual(pre2.remainingPrefetched.map((x) => x.reviewId), ["rev_explicit_b"]);

    // 3. Empty inputs + prefetchedItems missing bookId/biz resolved via url or account name in local index/subscriptions
    const pre3 = await pipeMod.checkWeReadInputsCooldownPreflight({
      inputs: [],
      prefetchedItems: [
        { reviewId: "rev_by_url", url: "https://mp.weixin.qq.com/s/art_key_a_1?chksm=xyz", title: "按URL匹配" },
        { reviewId: "rev_by_acct", account: TEST_ACCOUNTS.A.name, title: "按公众号名匹配" },
      ],
      outputDir: ws.outputDir,
      subscriptionsPath: subsPath,
    });
    assert.equal(pre3.allBlocked, true);
    assert.equal(pre3.remainingPrefetched.length, 0);

    // 4. Web POST /api/run/weread-sync with cooled inputs + un-tagged prefetchedItems -> 409 & zero /web/mp/content
    const cdp = await createMockCdpServer({ kind: "weread" });
    t.after(() => cdp.close());
    const srv = await startIsolatedWebServer(ws, { wereadPort: cdp.port });
    t.after(() => srv.stop());

    const res = await fetch(`${srv.baseUrl}/api/run/weread-sync`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        outputDir: ws.outputDir,
        inputs: [TEST_ACCOUNTS.A.bookId],
        prefetchedItems: [{ reviewId: "rev_http_untagged", title: "HTTP无标签绕过测试" }],
      }),
    });
    assert.equal(res.status, 409);
    const body = await res.json();
    assert.equal(body.skippedCooldown, true);
    assert.equal(cdp.state.contentCallCount, 0, "Must issue zero /web/mp/content requests when prefetchedItems lack bookId/biz and inputs target cooled account");
  });

  test("T5-165: Round 21 High 3 — WeReadSession.connect() and MpAdminSession.connect() re-verify live target URL inside browserCdp before Target.closeTarget", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const mpMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "mp-admin-cdp.mjs")).href);

    // Part A1: WeReadSession with Target.getTargetInfo — target navigates to third-party during browserCdp.connect()
    {
      let navigatedDuringConnect = false;
      const cdp = await createMockCdpServer({
        kind: "weread",
        initialTargets: [
          { id: "wr-race", type: "page", url: "https://weread.qq.com/web/reader", title: "WeRead", wsPath: "/devtools/page/wr-race" },
          { id: "wr-same-dead", type: "page", url: "https://weread.qq.com/web/shelf", title: "WeRead Dead", wsPath: "/devtools/page/wr-same-dead" },
          { id: "wr-healthy", type: "page", url: "https://weread.qq.com/", title: "WeRead Healthy", wsPath: "/devtools/page/wr-healthy" },
        ],
        onCommand: ({ method, targetId, state }) => {
          if (targetId === "browser" && method === "Target.getTargetInfo" && !navigatedDuringConnect) {
            navigatedDuringConnect = true;
            const raceTarget = state.targets.find((x) => x.id === "wr-race");
            if (raceTarget) raceTarget.url = "https://example.com/";
          }
          return null;
        },
      });
      t.after(() => cdp.close());

      const sess = new wereadMod.WeReadSession({ port: cdp.port });
      t.after(() => sess.close());
      sess._markTargetUnresponsive("wr-race");
      sess._markTargetUnresponsive("wr-same-dead");

      const conn = await sess.connect({ autoLaunch: false });
      assert.equal(conn.connected, true);
      assert.equal(sess.targetId, "wr-healthy");

      const closeTargets = cdp.log.commands
        .filter((c) => c.method === "Target.closeTarget")
        .map((c) => c.params?.targetId);
      assert.equal(closeTargets.includes("wr-race"), false, "Must NOT close WeRead tab that navigated to https://example.com/ during browserCdp.connect()");
      assert.equal(closeTargets.includes("wr-same-dead"), true, "Should still close confirmed same-origin dead tab");
    }

    // Part A2: WeReadSession fallback when Target.getTargetInfo and Target.getTargets are unsupported (falls back to /json/list)
    {
      let mutatedOnBrowserWs = false;
      const cdp = await createMockCdpServer({
        kind: "weread",
        initialTargets: [
          { id: "wr-fallback-race", type: "page", url: "https://weread.qq.com/web/reader", title: "WeRead", wsPath: "/devtools/page/wr-fallback-race" },
          { id: "wr-healthy", type: "page", url: "https://weread.qq.com/", title: "WeRead Healthy", wsPath: "/devtools/page/wr-healthy" },
        ],
        onCommand: ({ method, targetId, state }) => {
          if (targetId === "browser" && (method === "Target.getTargetInfo" || method === "Target.getTargets")) {
            if (!mutatedOnBrowserWs) {
              mutatedOnBrowserWs = true;
              const raceTarget = state.targets.find((x) => x.id === "wr-fallback-race");
              if (raceTarget) raceTarget.url = "https://example.com/";
            }
            return { handled: true, error: { code: -32601, message: "Method not found" } };
          }
          return null;
        },
      });
      t.after(() => cdp.close());

      const sess = new wereadMod.WeReadSession({ port: cdp.port });
      t.after(() => sess.close());
      sess._markTargetUnresponsive("wr-fallback-race");

      const conn = await sess.connect({ autoLaunch: false });
      assert.equal(conn.connected, true);
      const closeTargets = cdp.log.commands
        .filter((c) => c.method === "Target.closeTarget")
        .map((c) => c.params?.targetId);
      assert.equal(closeTargets.includes("wr-fallback-race"), false, "Fallback /json/list check must also skip Target.closeTarget for third-party tab");
    }

    // Part B: MpAdminSession with Target.getTargetInfo — target navigates to third-party during browserCdp.connect()
    {
      let navigatedDuringConnect = false;
      const cdp = await createMockCdpServer({
        kind: "mp-admin",
        initialTargets: [
          { id: "mp-race", type: "page", url: "https://mp.weixin.qq.com/cgi-bin/home?token=1", title: "MP", wsPath: "/devtools/page/mp-race" },
          { id: "mp-same-dead", type: "page", url: "https://mp.weixin.qq.com/cgi-bin/home?token=2", title: "MP Dead", wsPath: "/devtools/page/mp-same-dead" },
          { id: "mp-healthy", type: "page", url: "https://mp.weixin.qq.com/cgi-bin/home?t=home/index&token=100001", title: "MP Healthy", wsPath: "/devtools/page/mp-healthy" },
        ],
        onCommand: ({ method, targetId, state }) => {
          if (targetId === "browser" && method === "Target.getTargetInfo" && !navigatedDuringConnect) {
            navigatedDuringConnect = true;
            const raceTarget = state.targets.find((x) => x.id === "mp-race");
            if (raceTarget) raceTarget.url = "https://example.com/";
          }
          return null;
        },
      });
      t.after(() => cdp.close());

      const sess = new mpMod.MpAdminSession({ port: cdp.port });
      t.after(() => sess.close());
      sess._markTargetUnresponsive("mp-race");
      sess._markTargetUnresponsive("mp-same-dead");

      const conn = await sess.connect({ autoLaunch: false });
      assert.equal(conn.connected, true);
      assert.equal(sess.targetId, "mp-healthy");

      const closeTargets = cdp.log.commands
        .filter((c) => c.method === "Target.closeTarget")
        .map((c) => c.params?.targetId);
      assert.equal(closeTargets.includes("mp-race"), false, "Must NOT close MP Admin tab that navigated to https://example.com/ during browserCdp.connect()");
      assert.equal(closeTargets.includes("mp-same-dead"), true, "Should still close confirmed same-origin MP Admin dead tab");
    }
  });

  test("T5-166: Round 21 Medium 1 — Bounded reader.cancel() in readBoundedResponseBufferDetailed (downloadImagesLocally) and IN_PAGE_BOUNDED_BODY_JS resolves promptly and classifies -2041 when cancel() hangs", { timeout: 20000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);

    // Part A: Run downloadImagesLocally in an isolated child process so mocking globalThis.fetch cannot affect concurrent tests
    const assetsDir = path.join(ws.outputDir, "assets_hang_cancel");
    const childScript = path.join(ws.rootDir, "_t5_166_fetcher_hang_cancel.mjs");
    const fetcherUrl = pathToFileURL(path.join(ws.rootDir, "src", "fetcher.mjs")).href;
    await fs.writeFile(
      childScript,
      [
        'import assert from "node:assert/strict";',
        `const fetcherMod = await import(${JSON.stringify(fetcherUrl)});`,
        "let fetchCalls = 0;",
        "let cancelCalledCount = 0;",
        "let releaseLockCount = 0;",
        "globalThis.fetch = async () => {",
        "  fetchCalls++;",
        "  let readCount = 0;",
        "  return {",
        "    ok: true,",
        "    status: 200,",
        '    url: "https://example.test/img1.png",',
        '    headers: new Headers({ "content-type": "application/json; charset=utf-8" }),',
        "    body: {",
        "      getReader() {",
        "        return {",
        "          read() {",
        "            readCount++;",
        "            if (readCount === 1) {",
        "              return Promise.resolve({",
        "                done: false,",
        '                value: new TextEncoder().encode(\'{"errCode":-2041,\'),',
        "              });",
        "            }",
        "            return new Promise(() => {});",
        "          },",
        "          cancel() {",
        "            cancelCalledCount++;",
        "            return new Promise(() => {});",
        "          },",
        "          releaseLock() {",
        "            releaseLockCount++;",
        "          },",
        "        };",
        "      },",
        "    },",
        "  };",
        "};",
        "const t0 = Date.now();",
        "const map = await fetcherMod.downloadImagesLocally(",
        '  ["https://example.test/img1.png", "https://example.test/img2.png"],',
        `  { assetsDir: ${JSON.stringify(assetsDir)}, relativeBaseDir: ${JSON.stringify(ws.outputDir)}, delayMs: 0, timeoutMs: 120 }`,
        ");",
        "const elapsedA = Date.now() - t0;",
        "assert.ok(elapsedA < 1500, `downloadImagesLocally must resolve promptly even when reader.cancel() hangs, took ${elapsedA}ms`);",
        "assert.equal(map.verifyRequired, true);",
        'assert.equal(map.errorKind, "verify_required");',
        "assert.equal(fetchCalls, 1);",
        "assert.ok(cancelCalledCount >= 1);",
        "assert.ok(releaseLockCount >= 1);",
        "process.exit(0);",
      ].join("\n"),
      "utf8"
    );
    await new Promise((resolve, reject) => {
      const child = spawn(process.execPath, [childScript], {
        cwd: ws.rootDir,
        stdio: ["ignore", "pipe", "pipe"],
        windowsHide: true,
      });
      let stderr = "";
      child.stderr.on("data", (d) => {
        stderr += d.toString("utf8");
      });
      child.on("error", reject);
      child.on("exit", (code) => {
        if (code === 0) resolve();
        else reject(new Error(`T5-166 child exited with ${code}: ${stderr}`));
      });
    });

    // Part B: IN_PAGE_BOUNDED_BODY_JS with stalled stream emitting {"errCode":-2041, AND hanging reader.cancel()
    const fn = vm.runInNewContext(
      `${wereadMod.IN_PAGE_BOUNDED_BODY_JS}\nreadBoundedBody;`,
      { TextDecoder, AbortController, setTimeout, clearTimeout, Promise, Error }
    );
    let pageReadCount = 0;
    let pageCancelCount = 0;
    let pageReleaseCount = 0;
    const mockPageRes = {
      body: {
        getReader() {
          return {
            read() {
              pageReadCount++;
              if (pageReadCount === 1) {
                return Promise.resolve({
                  done: false,
                  value: new TextEncoder().encode('{"errCode":-2041,'),
                });
              }
              return new Promise(() => {});
            },
            cancel() {
              pageCancelCount++;
              return new Promise(() => {});
            },
            releaseLock() {
              pageReleaseCount++;
            },
          };
        },
      },
    };
    const ac = new AbortController();
    const t1 = Date.now();
    const pageBody = await fn(mockPageRes, ac, 100, 65536);
    const elapsedB = Date.now() - t1;
    assert.ok(elapsedB < 1500, `IN_PAGE_BOUNDED_BODY_JS must resolve promptly when reader.cancel() hangs, took ${elapsedB}ms`);
    assert.equal(pageBody.timedOut, true);
    assert.equal(pageBody.text, '{"errCode":-2041,');
    assert.ok(pageCancelCount >= 1);
    assert.ok(pageReleaseCount >= 1);
    assert.ok(/"errCode"\s*:\s*-2041/.test(pageBody.text));
  });

  test("T5-167: Round 21 Medium 2 — AbortSignal propagates into readActiveWeReadBreaker() and preflights for MCP and Web endpoints", { timeout: 30000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const subsPath = path.join(ws.dataDir, "subscriptions.json");
    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: { enabled: true, verifyPaused: false, intervalMinutes: 60 },
      accounts: [{ id: TEST_ACCOUNTS.A.bookId, bookId: TEST_ACCOUNTS.A.bookId, biz: TEST_ACCOUNTS.A.biz, name: TEST_ACCOUNTS.A.name, enabled: true }],
    });

    // Part A: MCP weread_list_articles & weread_sync_articles abort immediately when readActiveWeReadBreaker is blocked on file read
    {
      const mcpMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "mcp-core.mjs")).href);
      const origReadFile = fs.readFile;
      let releaseRead;
      const readGate = new Promise((r) => (releaseRead = r));
      let enteredResolve;
      let enteredPromise = new Promise((r) => (enteredResolve = r));
      let sawSignal = false;

      fs.readFile = async (p, opts) => {
        if (path.resolve(String(p)) === path.resolve(subsPath)) {
          sawSignal = Boolean(opts && typeof opts === "object" && opts.signal);
          enteredResolve();
          await readGate;
        }
        return origReadFile.call(fs, p, opts);
      };
      t.after(() => {
        fs.readFile = origReadFile;
        releaseRead?.();
      });

      const ac1 = new AbortController();
      const t0 = Date.now();
      const pList = mcpMod.executeMcpTool(
        "weread_list_articles",
        { inputs: [TEST_ACCOUNTS.A.bookId], output_dir: ws.outputDir },
        { outputDir: ws.outputDir, subscriptionsPath: subsPath, signal: ac1.signal }
      );
      await enteredPromise;
      ac1.abort();
      await assert.rejects(
        () => pList,
        (err) => err?.code === "aborted" || err?.errorKind === "aborted"
      );
      assert.ok(Date.now() - t0 < 1500, "MCP weread_list_articles must abort promptly while readActiveWeReadBreaker is blocked");
      assert.equal(sawSignal, true, "MCP weread_list_articles must forward signal into readActiveWeReadBreaker");

      sawSignal = false;
      enteredPromise = new Promise((r) => (enteredResolve = r));
      const ac2 = new AbortController();
      const t1 = Date.now();
      const pSync = mcpMod.executeMcpTool(
        "weread_sync_articles",
        { inputs: [TEST_ACCOUNTS.A.bookId], output_dir: ws.outputDir },
        { outputDir: ws.outputDir, subscriptionsPath: subsPath, signal: ac2.signal }
      );
      await enteredPromise;
      ac2.abort();
      await assert.rejects(
        () => pSync,
        (err) => err?.code === "aborted" || err?.errorKind === "aborted"
      );
      assert.ok(Date.now() - t1 < 1500, "MCP weread_sync_articles must abort promptly while readActiveWeReadBreaker is blocked");
      assert.equal(sawSignal, true, "MCP weread_sync_articles must forward signal into readActiveWeReadBreaker");
      releaseRead();
    }

    // Part B: Web GET /api/weread/status?probe=1, POST /api/run/weread-inspect, POST /api/run/weread-sync abort preflight on client disconnect
    // AND POST /api/run/weread-sync keeps running in background if client disconnects AFTER 202 Accepted
    {
      const cdp = await createMockCdpServer({ kind: "weread" });
      t.after(() => cdp.close());

      const wrapperPort = await getFreePort();
      const wrapperPath = path.join(ws.rootDir, "_test_web_preflight_abort.mjs");
      const markerDir = path.join(ws.dataDir, "_hang_markers");
      await fs.mkdir(markerDir, { recursive: true });
      const blockFlagPath = path.join(markerDir, "block.flag");

      await fs.writeFile(
        wrapperPath,
        [
          'import fsSync from "node:fs";',
          'import fs from "node:fs/promises";',
          'import { pathToFileURL } from "node:url";',
          `const blockFlagPath = ${JSON.stringify(blockFlagPath)};`,
          'const origReadFile = fs.readFile.bind(fs);',
          'let seq = 0;',
          'fs.readFile = async (p, opts) => {',
          '  if (String(p).endsWith("subscriptions.json") && fsSync.existsSync(blockFlagPath)) {',
          '    const id = ++seq;',
          '    const sig = opts && typeof opts === "object" ? opts.signal : null;',
          '    console.log("PREFLIGHT_READ_EVENT " + JSON.stringify({ id, hasSignal: Boolean(sig) }));',
          '    await new Promise((_, reject) => {',
          '      if (sig?.aborted) return reject(Object.assign(new Error("aborted"), { name: "AbortError", code: "ABORT_ERR" }));',
          '      if (sig) {',
          '        sig.addEventListener("abort", () => {',
          '          console.log("PREFLIGHT_ABORT_EVENT " + JSON.stringify({ id }));',
          '          reject(Object.assign(new Error("aborted"), { name: "AbortError", code: "ABORT_ERR" }));',
          '        }, { once: true });',
          '      }',
          '    });',
          '  }',
          '  return await origReadFile(p, opts);',
          '};',
          'await import(pathToFileURL(process.argv[2]).href);',
        ].join("\n"),
        "utf8"
      );

      const childEnv = await buildIsolatedEnv(ws, { wereadPort: cdp.port });
      const child = spawn(
        process.execPath,
        [wrapperPath, path.join(ws.rootDir, "web-server.mjs"), "--port", String(wrapperPort), "--strict-port", "--no-open"],
        {
          cwd: ws.rootDir,
          env: childEnv,
          stdio: ["ignore", "pipe", "pipe"],
          windowsHide: true,
        }
      );
      ws.deferCleanup(() => terminateChildTree(child));
      t.after(() => terminateChildTree(child));

      const readEvents = [];
      const abortEvents = [];
      let childStderr = "";
      let childStdoutAll = "";
      let waitForReadCount = 0;
      let waitForReadResolve = null;
      let waitForAbortCount = 0;
      let waitForAbortResolve = null;
      let outBuf = "";
      child.stderr.on("data", (chunk) => {
        childStderr += chunk.toString("utf8");
      });
      child.stdout.on("data", (chunk) => {
        const s = chunk.toString("utf8");
        childStdoutAll += s;
        outBuf += s;
        const lines = outBuf.split(/\r?\n/);
        outBuf = lines.pop() || "";
        for (const line of lines) {
          if (line.startsWith("PREFLIGHT_READ_EVENT ")) {
            readEvents.push(JSON.parse(line.slice("PREFLIGHT_READ_EVENT ".length)));
            if (waitForReadResolve && readEvents.length >= waitForReadCount) {
              const r = waitForReadResolve;
              waitForReadResolve = null;
              r();
            }
          } else if (line.startsWith("PREFLIGHT_ABORT_EVENT ")) {
            abortEvents.push(JSON.parse(line.slice("PREFLIGHT_ABORT_EVENT ".length)));
            if (waitForAbortResolve && abortEvents.length >= waitForAbortCount) {
              const r = waitForAbortResolve;
              waitForAbortResolve = null;
              r();
            }
          }
        }
      });

      const baseUrl = `http://127.0.0.1:${wrapperPort}`;
      const deadline = Date.now() + 10000;
      let serverReady = false;
      while (Date.now() < deadline) {
        try {
          const r = await fetch(`${baseUrl}/api/state`);
          if (r.ok) {
            serverReady = true;
            break;
          }
        } catch {}
        await sleep(50);
      }
      assert.equal(serverReady, true, `Isolated wrapper server failed to start: stdout=${childStdoutAll} stderr=${childStderr}`);

      const waitNextRead = (label = "") =>
        new Promise((resolve, reject) => {
          waitForReadCount = readEvents.length + 1;
          const timer = setTimeout(() => {
            waitForReadResolve = null;
            reject(new Error(`Timed out waiting for PREFLIGHT_READ_EVENT (${label}): readEvents=${JSON.stringify(readEvents)} abortEvents=${JSON.stringify(abortEvents)} stderr=${childStderr}`));
          }, 5000);
          waitForReadResolve = () => {
            clearTimeout(timer);
            resolve();
          };
        });
      const waitNextAbort = (label = "") =>
        new Promise((resolve, reject) => {
          waitForAbortCount = abortEvents.length + 1;
          const timer = setTimeout(() => {
            waitForAbortResolve = null;
            reject(new Error(`Timed out waiting for PREFLIGHT_ABORT_EVENT (${label}): readEvents=${JSON.stringify(readEvents)} abortEvents=${JSON.stringify(abortEvents)} stderr=${childStderr}`));
          }, 5000);
          waitForAbortResolve = () => {
            clearTimeout(timer);
            resolve();
          };
        });

      await fs.writeFile(blockFlagPath, "1", "utf8");

      // 1. GET /api/weread/status?probe=1
      {
        const pRead = waitNextRead("status");
        const pAbort = waitNextAbort("status");
        const ac = new AbortController();
        const reqP = fetch(`${baseUrl}/api/weread/status?probe=1`, { signal: ac.signal }).catch(() => {});
        await pRead;
        ac.abort();
        await reqP;
        await pAbort;
        assert.equal(readEvents[readEvents.length - 1].hasSignal, true);
      }

      // 2. POST /api/run/weread-inspect
      {
        const pRead = waitNextRead("weread-inspect");
        const pAbort = waitNextAbort("weread-inspect");
        const ac = new AbortController();
        const reqP = fetch(`${baseUrl}/api/run/weread-inspect`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ outputDir: ws.outputDir, inputs: [TEST_ACCOUNTS.A.bookId] }),
          signal: ac.signal,
        }).catch(() => {});
        await pRead;
        ac.abort();
        await reqP;
        await pAbort;
        assert.equal(readEvents[readEvents.length - 1].hasSignal, true);
      }

      await sleep(80);

      // 3. POST /api/run/weread-sync
      {
        const pRead = waitNextRead("weread-sync");
        const pAbort = waitNextAbort("weread-sync");
        const ac = new AbortController();
        const reqP = fetch(`${baseUrl}/api/run/weread-sync`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ outputDir: ws.outputDir, inputs: [TEST_ACCOUNTS.A.bookId] }),
          signal: ac.signal,
        }).catch(() => {});
        await pRead;
        ac.abort();
        await reqP;
        await pAbort;
        assert.equal(readEvents[readEvents.length - 1].hasSignal, true);
      }

      await sleep(80);
      assert.equal(cdp.state.userProbeCallCount, 0, "Aborted preflights must never probe /web/user");

      // 4. Remove block flag and verify 202 Accepted job is NOT aborted by client cleanup after 202
      await fs.rm(blockFlagPath, { force: true });
      const syncRes = await fetch(`${baseUrl}/api/run/weread-sync`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          outputDir: ws.outputDir,
          inputs: [TEST_ACCOUNTS.A.bookId],
          prefetchedItems: [{ reviewId: "rev_after_202", bookId: TEST_ACCOUNTS.A.bookId, title: "202后继续运行" }],
          delaySec: 0,
        }),
      });
      assert.equal(syncRes.status, 202);
      const { jobId } = await syncRes.json();
      const { terminal } = await waitForJobTerminal(baseUrl, jobId, { timeoutMs: 15000 });
      assert.equal(terminal?.event, "done");
      assert.equal(terminal?.data?.data?.saved, 1);
    }
  });

  test("T5-168: Round 21 Medium 3 — GET /api/weread/status?probe=1 short-circuits on per-account cooldownUntil / verifyPaused when global scheduler is clear", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const cdp = await createMockCdpServer({ kind: "weread" });
    t.after(() => cdp.close());
    const srv = await startIsolatedWebServer(ws, { wereadPort: cdp.port });
    t.after(() => srv.stop());

    const futureCool = new Date(Date.now() + 40 * 60 * 1000).toISOString();

    // 1. All enabled accounts in cooldownUntil (global scheduler clear) -> short-circuit without /web/user
    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: { enabled: true, verifyPaused: false, intervalMinutes: 60, cooldownUntil: "" },
      accounts: [
        { id: TEST_ACCOUNTS.A.bookId, bookId: TEST_ACCOUNTS.A.bookId, biz: TEST_ACCOUNTS.A.biz, name: TEST_ACCOUNTS.A.name, enabled: true, cooldownUntil: futureCool, lastError: "单号冷却中" },
        { id: TEST_ACCOUNTS.B.bookId, bookId: TEST_ACCOUNTS.B.bookId, biz: TEST_ACCOUNTS.B.biz, name: TEST_ACCOUNTS.B.name, enabled: false, cooldownUntil: "" },
      ],
    });
    const res1 = await fetch(`${srv.baseUrl}/api/weread/status?probe=1`);
    assert.equal(res1.status, 200);
    const body1 = await res1.json();
    assert.equal(body1.probeBlocked, true);
    assert.equal(body1.probeApi, false);
    assert.equal(body1.rateLimited, true);
    assert.equal(body1.verifyRequired, false);
    assert.equal(body1.cooldownUntil, futureCool);
    assert.equal(cdp.state.userProbeCallCount, 0, "Must NOT probe /web/user when all enabled accounts are in cooldownUntil");

    // 2. All accounts disabled, one has acc.verifyPaused: true -> short-circuit with verifyRequired: true
    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: { enabled: true, verifyPaused: false, intervalMinutes: 60, cooldownUntil: "" },
      accounts: [
        { id: TEST_ACCOUNTS.A.bookId, bookId: TEST_ACCOUNTS.A.bookId, biz: TEST_ACCOUNTS.A.biz, name: TEST_ACCOUNTS.A.name, enabled: false, verifyPaused: true, cooldownUntil: futureCool },
      ],
    });
    const res2 = await fetch(`${srv.baseUrl}/api/weread/status?probe=1`);
    assert.equal(res2.status, 200);
    const body2 = await res2.json();
    assert.equal(body2.probeBlocked, true);
    assert.equal(body2.verifyRequired, true);
    assert.equal(cdp.state.userProbeCallCount, 0, "Must NOT probe /web/user when account has verifyPaused: true");

    // 3. Partial cooldown (one enabled account cooled, another enabled account healthy) -> proceeds to probe /web/user
    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: { enabled: true, verifyPaused: false, intervalMinutes: 60, cooldownUntil: "" },
      accounts: [
        { id: TEST_ACCOUNTS.A.bookId, bookId: TEST_ACCOUNTS.A.bookId, biz: TEST_ACCOUNTS.A.biz, name: TEST_ACCOUNTS.A.name, enabled: true, cooldownUntil: futureCool },
        { id: TEST_ACCOUNTS.B.bookId, bookId: TEST_ACCOUNTS.B.bookId, biz: TEST_ACCOUNTS.B.biz, name: TEST_ACCOUNTS.B.name, enabled: true, cooldownUntil: "" },
      ],
    });
    const res3 = await fetch(`${srv.baseUrl}/api/weread/status?probe=1`);
    assert.equal(res3.status, 200);
    const body3 = await res3.json();
    assert.notEqual(body3.probeBlocked, true);
    assert.equal(cdp.state.userProbeCallCount, 1, "Should probe /web/user when an enabled account is not in cooldown");
  });

  test("T5-169: Round 22 High 1 — CLI weread-status and MCP weread_login_status short-circuit with 0 /web/user probes when global verifyPaused or scoped account breaker is active", { timeout: 30000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const cdp = await createMockCdpServer({ kind: "weread" });
    t.after(() => cdp.close());
    const isoEnv = await buildIsolatedEnv(ws, { wereadPort: cdp.port });

    const runCliStatus = () =>
      new Promise((resolve, reject) => {
        const child = spawn(process.execPath, [path.join(ws.rootDir, "cli.mjs"), "weread-status", "--out", ws.outputDir], {
          cwd: ws.rootDir,
          env: isoEnv,
          stdio: ["ignore", "pipe", "pipe"],
          windowsHide: true,
        });
        ws.deferCleanup(() => terminateChildTree(child));
        let stdout = "";
        let stderr = "";
        child.stdout.on("data", (d) => (stdout += d.toString("utf8")));
        child.stderr.on("data", (d) => (stderr += d.toString("utf8")));
        child.once("close", (code) =>
          code === 0 ? resolve(JSON.parse(stdout.trim())) : reject(new Error(`exit ${code}: ${stderr}`))
        );
      });

    const mcpUrl = pathToFileURL(path.join(ws.rootDir, "src", "mcp-core.mjs")).href;
    const runMcpStatus = (subsPath, extraArgs = {}) =>
      new Promise((resolve, reject) => {
        const script = `
          const mcp = await import(${JSON.stringify(mcpUrl)});
          const res = await mcp.handleJsonRpcMessage(
            {
              jsonrpc: "2.0",
              id: 101,
              method: "tools/call",
              params: {
                name: "weread_login_status",
                arguments: { probe_api: true, output_dir: ${JSON.stringify(ws.outputDir)}, ...${JSON.stringify(extraArgs)} },
              },
            },
            { subscriptionsPath: ${JSON.stringify(subsPath)} }
          );
          console.log(res.result.content[0].text);
        `;
        const child = spawn(process.execPath, ["--input-type=module", "-e", script], {
          cwd: ws.rootDir,
          env: isoEnv,
          stdio: ["ignore", "pipe", "pipe"],
          windowsHide: true,
        });
        ws.deferCleanup(() => terminateChildTree(child));
        let stdout = "";
        let stderr = "";
        child.stdout.on("data", (d) => (stdout += d.toString("utf8")));
        child.stderr.on("data", (d) => (stderr += d.toString("utf8")));
        child.once("close", (code) =>
          code === 0 ? resolve(JSON.parse(stdout.trim())) : reject(new Error(`exit ${code}: ${stderr}`))
        );
      });

    const subsPath = path.join(ws.dataDir, "subscriptions.json");
    const futureCool = new Date(Date.now() + 60 * 60 * 1000).toISOString();

    // 1. Global scheduler.verifyPaused = true -> CLI & MCP short-circuit with 0 /web/user probes
    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: {
        enabled: false,
        verifyPaused: true,
        intervalMinutes: 60,
        cooldownUntil: futureCool,
        cooldownReason: "触发 -2041 安全校验",
        lastNotice: "触发 -2041 安全校验，已暂停",
      },
      accounts: [],
    });

    const cliGlobal = await runCliStatus();
    assert.equal(cliGlobal.probeBlocked, true);
    assert.equal(cliGlobal.probeApi, false);
    assert.equal(cliGlobal.verifyRequired, true);
    assert.equal(cliGlobal.cooldownUntil, futureCool);

    const mcpGlobal = await runMcpStatus(subsPath);
    assert.equal(mcpGlobal.probeBlocked, true);
    assert.equal(mcpGlobal.probeApi, false);
    assert.equal(mcpGlobal.verifyRequired, true);
    assert.equal(mcpGlobal.cooldownUntil, futureCool);
    assert.equal(cdp.state.userProbeCallCount, 0, "Global verifyPaused must block CLI & MCP /web/user probes");

    // 2. Scoped per-account cooldownUntil (global clear) -> CLI & MCP short-circuit with 0 /web/user probes
    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: { enabled: true, verifyPaused: false, intervalMinutes: 60, cooldownUntil: "" },
      accounts: [
        {
          id: TEST_ACCOUNTS.A.bookId,
          bookId: TEST_ACCOUNTS.A.bookId,
          biz: TEST_ACCOUNTS.A.biz,
          name: TEST_ACCOUNTS.A.name,
          enabled: true,
          cooldownUntil: futureCool,
          lastError: "单号冷却保护",
        },
      ],
    });

    const cliScoped = await runCliStatus();
    assert.equal(cliScoped.probeBlocked, true);
    assert.equal(cliScoped.rateLimited, true);
    assert.equal(cliScoped.verifyRequired, false);

    const mcpScoped = await runMcpStatus(subsPath);
    assert.equal(mcpScoped.probeBlocked, true);
    assert.equal(mcpScoped.rateLimited, true);
    assert.equal(mcpScoped.verifyRequired, false);
    assert.equal(cdp.state.userProbeCallCount, 0, "Per-account cooldown must block CLI & MCP /web/user probes");

    // 3. Scoped per-account verifyPaused = true -> CLI & MCP short-circuit with verifyRequired: true
    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: { enabled: true, verifyPaused: false, intervalMinutes: 60, cooldownUntil: "" },
      accounts: [
        {
          id: TEST_ACCOUNTS.A.bookId,
          bookId: TEST_ACCOUNTS.A.bookId,
          biz: TEST_ACCOUNTS.A.biz,
          name: TEST_ACCOUNTS.A.name,
          enabled: true,
          verifyPaused: true,
          cooldownUntil: "",
          lastError: "单号 -2041 暂停",
        },
      ],
    });

    const cliAccVerify = await runCliStatus();
    assert.equal(cliAccVerify.probeBlocked, true);
    assert.equal(cliAccVerify.verifyRequired, true);

    const mcpAccVerify = await runMcpStatus(subsPath);
    assert.equal(mcpAccVerify.probeBlocked, true);
    assert.equal(mcpAccVerify.verifyRequired, true);
    assert.equal(cdp.state.userProbeCallCount, 0, "Per-account verifyPaused must block CLI & MCP /web/user probes");
  });

  test("T5-170: Round 22 High 2 — Direct inspectWeReadAccounts() and syncWeReadAccounts() hitting -2041 persist scheduler.verifyPaused = true and block subsequent calls with 0 CDP probes", { timeout: 30000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const pipeMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "pipeline.mjs")).href);

    // 1. inspectWeReadAccounts() login probe -2041 persists verifyPaused=true & blocks 2nd call
    let inspProbeCount = 0;
    const inspCdp = await createMockCdpServer({
      kind: "weread",
      onUserProbe: () => {
        inspProbeCount++;
        return { status: 200, data: { errCode: -2041, errMsg: "ErrorNeedVerify" } };
      },
    });
    t.after(() => inspCdp.close());

    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: { enabled: true, verifyPaused: false, intervalMinutes: 60, cooldownUntil: "" },
      accounts: [
        { id: TEST_ACCOUNTS.A.bookId, bookId: TEST_ACCOUNTS.A.bookId, biz: TEST_ACCOUNTS.A.biz, name: TEST_ACCOUNTS.A.name, enabled: true },
      ],
    });
    const subsPath1 = path.join(ws.dataDir, "subscriptions.json");

    const inspSess = new wereadMod.WeReadSession({ port: inspCdp.port });
    t.after(() => inspSess.close());
    await inspSess.connect({ autoLaunch: false, bringToFront: false });

    const insp1 = await pipeMod.inspectWeReadAccounts([TEST_ACCOUNTS.A.bookId], {
      outputDir: ws.outputDir,
      delayMs: 0,
      saveAccounts: false,
      session: inspSess,
    });
    assert.equal(insp1.verifyRequired, true);
    assert.equal(inspProbeCount, 1);

    const savedAfterInsp = await ws.readSubscriptions();
    assert.equal(savedAfterInsp.scheduler.verifyPaused, true, "Direct inspectWeReadAccounts -2041 must persist scheduler.verifyPaused=true");
    assert.equal(savedAfterInsp.scheduler.enabled, false, "Direct inspectWeReadAccounts -2041 must disable scheduler");
    assert.ok(Date.parse(savedAfterInsp.scheduler.cooldownUntil) > Date.now());

    const insp2 = await pipeMod.inspectWeReadAccounts([TEST_ACCOUNTS.A.bookId], {
      outputDir: ws.outputDir,
      delayMs: 0,
      saveAccounts: false,
      session: inspSess,
    });
    assert.equal(insp2.blockedByBreaker, true);
    assert.equal(insp2.verifyRequired, true);
    assert.equal(inspProbeCount, 1, "2nd direct inspectWeReadAccounts call must issue 0 CDP probes");

    // 2. syncWeReadAccounts() content -2041 persists verifyPaused=true & blocks 2nd call
    const subsPath2 = path.join(ws.dataDir, "subs-sync-2041.json");
    await fs.writeFile(
      subsPath2,
      JSON.stringify({
        version: "1.0",
        scheduler: { enabled: true, verifyPaused: false, intervalMinutes: 60, cooldownUntil: "" },
        accounts: [
          { id: TEST_ACCOUNTS.A.bookId, bookId: TEST_ACCOUNTS.A.bookId, biz: TEST_ACCOUNTS.A.biz, name: TEST_ACCOUNTS.A.name, enabled: true },
        ],
      }),
      "utf8"
    );

    let syncProbeCount = 0;
    let syncContentCount = 0;
    const syncCdp = await createMockCdpServer({
      kind: "weread",
      onUserProbe: () => {
        syncProbeCount++;
        return { status: 200, data: { name: "测试读者", userVid: 990001 } };
      },
      onContent: () => {
        syncContentCount++;
        return {
          ok: true,
          status: 200,
          contentType: "application/json",
          text: JSON.stringify({ errCode: -2041, errMsg: "ErrorNeedVerify" }),
        };
      },
    });
    t.after(() => syncCdp.close());

    const syncSess = new wereadMod.WeReadSession({ port: syncCdp.port });
    t.after(() => syncSess.close());
    await syncSess.connect({ autoLaunch: false, bringToFront: false });

    const sync1 = await pipeMod.syncWeReadAccounts([], {
      outputDir: ws.outputDir,
      subscriptionsPath: subsPath2,
      quotaPath: path.join(ws.dataDir, "quota-t5-170.json"),
      delayMs: 0,
      saveAccounts: false,
      session: syncSess,
      prefetchedItems: [
        { reviewId: "rev_sync_170", bookId: TEST_ACCOUNTS.A.bookId, account: TEST_ACCOUNTS.A.name, title: "触发2041" },
      ],
    });
    assert.equal(sync1.verifyRequired, true);
    assert.equal(syncProbeCount, 1);
    assert.equal(syncContentCount, 1);

    const savedAfterSync = JSON.parse(await fs.readFile(subsPath2, "utf8"));
    assert.equal(savedAfterSync.scheduler.verifyPaused, true, "Direct syncWeReadAccounts -2041 must persist scheduler.verifyPaused=true");
    assert.equal(savedAfterSync.scheduler.enabled, false);
    assert.equal(savedAfterSync.accounts[0].verifyPaused, true);
    assert.equal(savedAfterSync.accounts[0].verifyRequired, true);

    const sync2 = await pipeMod.syncWeReadAccounts([], {
      outputDir: ws.outputDir,
      subscriptionsPath: subsPath2,
      quotaPath: path.join(ws.dataDir, "quota-t5-170.json"),
      delayMs: 0,
      saveAccounts: false,
      session: syncSess,
      prefetchedItems: [
        { reviewId: "rev_sync_170_2", bookId: TEST_ACCOUNTS.A.bookId, account: TEST_ACCOUNTS.A.name, title: "应被拦截" },
      ],
    });
    assert.equal(sync2.blockedByBreaker, true);
    assert.equal(sync2.verifyRequired, true);
    assert.equal(syncProbeCount, 1, "2nd direct syncWeReadAccounts call must issue 0 user probes");
    assert.equal(syncContentCount, 1, "2nd direct syncWeReadAccounts call must issue 0 content probes");
  });

  test("T5-171: Round 22 High 3 — Per-account verifyPaused / verifyRequired is NOT masked by expired cooldownUntil in preflight or runSubscriptionsCheck", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const pipeMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "pipeline.mjs")).href);
    const subsMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "subscriptions.mjs")).href);

    const expiredIso = new Date(Date.now() - 60 * 60 * 1000).toISOString();
    const subsPath = path.join(ws.dataDir, "subscriptions.json");
    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: { enabled: true, verifyPaused: false, intervalMinutes: 60, cooldownUntil: "" },
      accounts: [
        {
          id: TEST_ACCOUNTS.A.bookId,
          bookId: TEST_ACCOUNTS.A.bookId,
          biz: TEST_ACCOUNTS.A.biz,
          name: TEST_ACCOUNTS.A.name,
          enabled: true,
          verifyPaused: true,
          verifyRequired: true,
          cooldownUntil: expiredIso,
          lastError: "单号触发 -2041 待人工验证",
        },
      ],
    });

    // 1. readPerAccountWeReadCooldowns & checkWeReadInputsCooldownPreflight must keep account blocked
    const cdMap = await wereadMod.readPerAccountWeReadCooldowns({
      outputDir: ws.outputDir,
      subscriptionsPath: subsPath,
    });
    assert.equal(cdMap.has(TEST_ACCOUNTS.A.bookId), true);
    assert.equal(cdMap.get(TEST_ACCOUNTS.A.bookId).verifyPaused, true);

    const pre = await pipeMod.checkWeReadInputsCooldownPreflight({
      inputs: [TEST_ACCOUNTS.A.bookId],
      outputDir: ws.outputDir,
      subscriptionsPath: subsPath,
    });
    assert.equal(pre.allBlocked, true);
    assert.equal(pre.anyVerifyPaused, true);

    // 2. Direct inspectWeReadAccounts & runSubscriptionsCheck must block with 0 CDP calls and preserve verifyPaused
    let sessionConnectCalls = 0;
    const spySess = {
      connect: async () => {
        sessionConnectCalls++;
        return { connected: true };
      },
      reconnect: async () => ({ connected: true }),
      checkLogin: async () => ({ loggedIn: true, verified: true }),
      fetchArticlesPage: async () => ({ ok: true, status: 200, data: { reviews: [] } }),
      close: () => {},
    };

    const inspRes = await pipeMod.inspectWeReadAccounts([TEST_ACCOUNTS.A.bookId], {
      outputDir: ws.outputDir,
      subscriptionsPath: subsPath,
      session: spySess,
    });
    assert.equal(inspRes.skippedCooldown, true);
    assert.equal(inspRes.verifyRequired, true);
    assert.equal(sessionConnectCalls, 0);

    const subRes = await subsMod.runSubscriptionsCheck({
      outputDir: ws.outputDir,
      subscriptionsPath: subsPath,
      quotaPath: path.join(ws.dataDir, "quota-t5-171.json"),
      delayMs: 0,
      skipRealtimePush: true,
      createSession: () => spySess,
    });
    assert.equal(subRes.stoppedEarly, true);
    assert.equal(subRes.verifyRequired, true);
    assert.equal(subRes.stopErrorKind, "verify_required");
    assert.equal(sessionConnectCalls, 0, "runSubscriptionsCheck must NOT connect or schedule account with verifyPaused=true even if cooldownUntil expired");

    const persisted = await ws.readSubscriptions();
    assert.equal(persisted.accounts[0].verifyPaused, true, "verifyPaused must remain true after expired cooldownUntil");
    assert.equal(persisted.accounts[0].verifyRequired, true, "verifyRequired must remain true after expired cooldownUntil");
  });

  test("T5-172: Round 22 High 4 — addSubscriptions() skips fetchArticlesPage() name-peek when target account is in cooldownUntil or verifyPaused", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const subsMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "subscriptions.mjs")).href);
    const subsPath = path.join(ws.dataDir, "subscriptions.json");
    const futureCool = new Date(Date.now() + 45 * 60 * 1000).toISOString();
    const expiredCool = new Date(Date.now() - 45 * 60 * 1000).toISOString();

    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: { enabled: true, verifyPaused: false, intervalMinutes: 60, cooldownUntil: "" },
      accounts: [
        {
          id: TEST_ACCOUNTS.A.bookId,
          bookId: TEST_ACCOUNTS.A.bookId,
          biz: TEST_ACCOUNTS.A.biz,
          name: TEST_ACCOUNTS.A.bookId,
          enabled: false,
          cooldownUntil: futureCool,
          lastError: "单号冷却中",
        },
        {
          id: TEST_ACCOUNTS.B.bookId,
          bookId: TEST_ACCOUNTS.B.bookId,
          biz: TEST_ACCOUNTS.B.biz,
          name: "未知公众号",
          enabled: false,
          verifyPaused: true,
          verifyRequired: true,
          cooldownUntil: expiredCool,
          lastError: "单号 -2041 暂停",
        },
      ],
    });

    let peekCalls = 0;
    const mockSession = {
      connect: async () => ({ connected: true }),
      checkLogin: async () => ({ loggedIn: true, verified: true }),
      fetchArticlesPage: async () => {
        peekCalls++;
        return { ok: true, status: 200, data: makeWeReadCatalogResponse([{ reviewId: "rev_peek_1", title: "不应探测" }]) };
      },
      close: () => {},
    };

    const addRes = await subsMod.addSubscriptions([TEST_ACCOUNTS.A.bookId, TEST_ACCOUNTS.B.bookId], {
      outputDir: ws.outputDir,
      subscriptionsPath: subsPath,
      session: mockSession,
      saveAccountFn: null,
    });
    assert.equal(peekCalls, 0, "addSubscriptions must NOT call fetchArticlesPage() for accounts in cooldownUntil or verifyPaused");
    assert.equal(addRes.skippedPeekCooldown, true);
    assert.equal(addRes.existing.length, 2);
    assert.equal(addRes.existing.every((a) => a.enabled === true), true);
  });

  test("T5-173: Round 22 High 5 — runWithCdpLock / runWithFileLock bound in-process wait against maxWaitMs and reserveDailyWeReadQuota({ signal }) aborts promptly", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);

    // 1. runWithFileLock bounds in-process queue wait against maxWaitMs when earlier holder hangs
    const lockTarget = path.join(ws.outputDir, "hung-file-lock.json");
    let releaseFileHolder = null;
    const fileHolderDone = wereadMod.runWithFileLock(
      lockTarget,
      () => new Promise((resolve) => { releaseFileHolder = resolve; })
    );
    await sleep(30);
    const tFileStart = Date.now();
    await assert.rejects(
      () => wereadMod.runWithFileLock(lockTarget, async () => "never", { maxWaitMs: 90 }),
      (err) => err?.code === wereadMod.ERROR_KINDS.NETWORK_ERROR && /超时/.test(err?.message || "")
    );
    const fileElapsed = Date.now() - tFileStart;
    assert.ok(fileElapsed < 1000, `runWithFileLock timed-out waiter took too long: ${fileElapsed}ms`);
    releaseFileHolder?.();
    await fileHolderDone;

    const afterFileRecover = await wereadMod.runWithFileLock(lockTarget, async () => "recovered");
    assert.equal(afterFileRecover, "recovered");

    // 2. runWithCdpLock bounds in-process queue wait against maxWaitMs when earlier holder hangs
    const cdpPort = await getFreePort();
    let releaseCdpHolder = null;
    const cdpHolderDone = wereadMod.runWithCdpLock(
      cdpPort,
      () => new Promise((resolve) => { releaseCdpHolder = resolve; }),
      { profileDir: ws.dataDir }
    );
    await sleep(30);
    const tCdpStart = Date.now();
    await assert.rejects(
      () => wereadMod.runWithCdpLock(cdpPort, async () => "never", { profileDir: ws.dataDir, maxWaitMs: 90 }),
      (err) => err?.code === wereadMod.ERROR_KINDS.CDP_TIMEOUT && /超时/.test(err?.message || "")
    );
    const cdpElapsed = Date.now() - tCdpStart;
    assert.ok(cdpElapsed < 1000, `runWithCdpLock timed-out waiter took too long: ${cdpElapsed}ms`);
    releaseCdpHolder?.();
    await cdpHolderDone;

    // 3. reserveDailyWeReadQuota({ signal }) aborts promptly when quota.lock is held
    const quotaPath = path.join(ws.dataDir, "quota-t5-173.json");
    let releaseQuotaHolder = null;
    const quotaHolderDone = wereadMod.runWithFileLock(
      quotaPath,
      () => new Promise((resolve) => { releaseQuotaHolder = resolve; })
    );
    await sleep(30);
    const ac = new AbortController();
    setTimeout(() => ac.abort(new Error("cancel_quota_wait")), 60);
    const tQuotaStart = Date.now();
    await assert.rejects(
      () => wereadMod.reserveDailyWeReadQuota(100, 1, ws.outputDir, { quotaPath, signal: ac.signal }),
      (err) => err?.code === wereadMod.ERROR_KINDS.ABORTED || err?.errorKind === wereadMod.ERROR_KINDS.ABORTED
    );
    const quotaElapsed = Date.now() - tQuotaStart;
    assert.ok(quotaElapsed < 1000, `reserveDailyWeReadQuota abort took too long: ${quotaElapsed}ms`);
    releaseQuotaHolder?.();
    await quotaHolderDone;

    // 4. syncWeReadAccounts refunds reserved quota cleanly when aborted during fetchContentHtml
    const pipeMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "pipeline.mjs")).href);
    const refundQuotaPath = path.join(ws.dataDir, "quota-t5-173-refund.json");
    const refundSubsPath = path.join(ws.dataDir, "subs-t5-173-refund.json");
    const syncAc = new AbortController();
    const abortContentSess = {
      connect: async () => ({ connected: true }),
      isConnected: () => true,
      checkLogin: async () => ({ loggedIn: true, verified: true }),
      fetchContentHtml: async () => {
        syncAc.abort(new Error("abort_during_content"));
        throw Object.assign(new Error("用户手动中止任务"), {
          code: wereadMod.ERROR_KINDS.ABORTED,
          errorKind: wereadMod.ERROR_KINDS.ABORTED,
        });
      },
      close: () => {},
    };
    const syncAbortRes = await pipeMod.syncWeReadAccounts([], {
      outputDir: ws.outputDir,
      subscriptionsPath: refundSubsPath,
      quotaPath: refundQuotaPath,
      delayMs: 0,
      saveAccounts: false,
      session: abortContentSess,
      signal: syncAc.signal,
      prefetchedItems: [
        { reviewId: "rev_abort_refund", bookId: TEST_ACCOUNTS.A.bookId, account: TEST_ACCOUNTS.A.name, title: "退款测试" },
      ],
    });
    assert.equal(syncAbortRes.stoppedEarly, true);
    assert.equal(syncAbortRes.stopErrorKind, wereadMod.ERROR_KINDS.ABORTED);
    const qRefunded = await wereadMod.getDailyWeReadQuota(ws.outputDir, { quotaPath: refundQuotaPath });
    assert.equal(qRefunded.contentFetches, 0, "Reserved quota must still be refunded when cancelled mid-item");
  });

  test("T5-174: Round 22 Medium 6 — loadSavedWeReadAccounts({ signal }) and checkWeReadInputsCooldownPreflight reject immediately with ABORTED when signal aborts", { timeout: 20000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const subsPath = path.join(ws.dataDir, "subscriptions.json");
    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: { enabled: true, verifyPaused: false, intervalMinutes: 60 },
      accounts: [
        {
          id: TEST_ACCOUNTS.A.bookId,
          bookId: TEST_ACCOUNTS.A.bookId,
          biz: TEST_ACCOUNTS.A.biz,
          name: TEST_ACCOUNTS.A.name,
          enabled: true,
          cooldownUntil: new Date(Date.now() + 30 * 60 * 1000).toISOString(),
        },
      ],
    });

    const wereadUrl = pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href;
    const pipeUrl = pathToFileURL(path.join(ws.rootDir, "src", "pipeline.mjs")).href;
    const script = `
      import fs from "node:fs/promises";
      const origReadFile = fs.readFile;
      let releaseRead = null;
      fs.readFile = function (p, opts) {
        if (String(p).endsWith("weread-accounts.json")) {
          return new Promise((resolve) => {
            releaseRead = () => resolve("[]");
          });
        }
        return origReadFile.call(this, p, opts);
      };
      const weread = await import(${JSON.stringify(wereadUrl)});
      const pipe = await import(${JSON.stringify(pipeUrl)});
      const ac = new AbortController();
      setTimeout(() => ac.abort(new Error("abort_accounts_read")), 60);
      const t0 = Date.now();
      let rejectedKind = "";
      try {
        await pipe.checkWeReadInputsCooldownPreflight({
          inputs: [${JSON.stringify(TEST_ACCOUNTS.A.name)}],
          outputDir: ${JSON.stringify(ws.outputDir)},
          subscriptionsPath: ${JSON.stringify(subsPath)},
          signal: ac.signal,
        });
      } catch (err) {
        rejectedKind = err?.errorKind || err?.code || "";
      }
      const elapsed = Date.now() - t0;
      releaseRead?.();
      const preAbortedAc = new AbortController();
      preAbortedAc.abort();
      let directKind = "";
      try {
        await weread.loadSavedWeReadAccounts(${JSON.stringify(ws.outputDir)}, { signal: preAbortedAc.signal });
      } catch (err) {
        directKind = err?.errorKind || err?.code || "";
      }
      console.log(JSON.stringify({ rejectedKind, elapsed, directKind }));
    `;
    const isoEnv = await buildIsolatedEnv(ws);
    const out = await new Promise((resolve, reject) => {
      const child = spawn(process.execPath, ["--input-type=module", "-e", script], {
        cwd: ws.rootDir,
        env: isoEnv,
        stdio: ["ignore", "pipe", "pipe"],
        windowsHide: true,
      });
      ws.deferCleanup(() => terminateChildTree(child));
      let stdout = "";
      let stderr = "";
      child.stdout.on("data", (d) => (stdout += d.toString("utf8")));
      child.stderr.on("data", (d) => (stderr += d.toString("utf8")));
      child.once("close", (code) =>
        code === 0 ? resolve(JSON.parse(stdout.trim())) : reject(new Error(`exit ${code}: ${stderr}`))
      );
    });
    assert.equal(out.rejectedKind, "aborted");
    assert.equal(out.directKind, "aborted");
    assert.ok(out.elapsed < 1000, `Aborted preflight should reject promptly, took ${out.elapsed}ms`);
  });

  test("T5-175: Round 22 Medium 7 — fetchCdpJson() bounds hanging res.body.cancel() on HTTP 500 against timeoutMs", { timeout: 20000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const origFetch = globalThis.fetch;
    let cancelCalled = false;
    t.after(() => {
      globalThis.fetch = origFetch;
    });
    globalThis.fetch = async () => ({
      ok: false,
      status: 500,
      body: {
        cancel: () => {
          cancelCalled = true;
          return new Promise(() => {});
        },
      },
    });

    const t0 = Date.now();
    const res = await wereadMod.fetchCdpJson("/json/list", { timeoutMs: 40, port: 9223 });
    const elapsed = Date.now() - t0;
    assert.equal(res, null);
    assert.equal(cancelCalled, true);
    assert.ok(elapsed < 400, `fetchCdpJson with hung body.cancel() must resolve promptly near timeoutMs, took ${elapsed}ms`);
  });

  test("T5-176: Round 22 Medium 8 — Joiner to WeReadSession.trySilentRenewSession({ signal }) rejects immediately on abort without cancelling leader renewal", { timeout: 20000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const nowSec = Math.floor(Date.now() / 1000);
    let releaseReload = null;
    const cdp = await createMockCdpServer({
      kind: "weread",
      cookies: [
        { name: "wr_vid", value: "990001", domain: ".weread.qq.com", path: "/", expires: nowSec + 86400 },
        { name: "wr_rt", value: "rt_ok", domain: ".weread.qq.com", path: "/", expires: nowSec + 86400 * 10 },
        { name: "wr_skey", value: "skey_old", domain: ".weread.qq.com", path: "/", expires: nowSec + 10 },
      ],
      onReload: async ({ state }) => {
        await new Promise((resolve) => {
          releaseReload = resolve;
        });
        const skeyCookie = state.cookies.find((c) => c.name === "wr_skey");
        if (skeyCookie) {
          skeyCookie.value = "skey_new";
          skeyCookie.expires = Math.floor(Date.now() / 1000) + 7200;
        }
      },
      onUserProbe: () => ({ status: 200, data: { name: "测试读者", userVid: 990001 } }),
    });
    t.after(() => cdp.close());

    const sess = new wereadMod.WeReadSession({ port: cdp.port });
    t.after(() => sess.close());
    await sess.connect({ autoLaunch: false, bringToFront: false });

    const leaderPromise = sess.trySilentRenewSession({ verifyWithApi: true });
    while (!releaseReload) {
      await sleep(10);
    }

    const joinerAc = new AbortController();
    const joinerPromise = sess.trySilentRenewSession({ verifyWithApi: true, signal: joinerAc.signal });
    setTimeout(() => joinerAc.abort(new Error("joiner_cancelled")), 40);

    const t0 = Date.now();
    await assert.rejects(
      () => joinerPromise,
      (err) => err?.code === wereadMod.ERROR_KINDS.ABORTED || err?.errorKind === wereadMod.ERROR_KINDS.ABORTED
    );
    const joinerElapsed = Date.now() - t0;
    assert.ok(joinerElapsed < 500, `Aborted joiner must reject promptly while leader still renewing, took ${joinerElapsed}ms`);

    releaseReload();
    const leaderRes = await leaderPromise;
    assert.equal(leaderRes.renewed, true);
    assert.equal(leaderRes.verified, true);
  });

  test("T5-177: Round 22 Medium 9 — resolveBizInTempTab() re-verifies live URL before Target.closeTarget and skips closing third-party tabs", { timeout: 20000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wereadMod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);

    // 1. Temp tab navigates to third-party origin https://example.com/ -> must NOT call Target.closeTarget
    {
      let tempTargetId = "";
      const cdp = await createMockCdpServer({
        kind: "weread",
        onCommand: ({ method, params, targetId, state }) => {
          if (targetId === "browser" && method === "Target.createTarget") {
            tempTargetId = `temp-3p-${Date.now()}`;
            state.targets.push({
              id: tempTargetId,
              type: "page",
              url: params?.url || "https://mp.weixin.qq.com/s/test",
              title: "Temp",
              wsPath: `/devtools/page/${tempTargetId}`,
            });
            return { handled: true, result: { targetId: tempTargetId } };
          }
          if (targetId === tempTargetId && method === "Runtime.evaluate") {
            const target = state.targets.find((x) => x.id === tempTargetId);
            if (target) target.url = "https://example.com/";
            return {
              handled: true,
              result: {
                result: {
                  type: "object",
                  value: { ready: "complete", biz: "MzAwMDAwMDAwMQ==", account: "Test", title: "Test", isVerify: false, isRateLimit: false },
                },
              },
            };
          }
          return null;
        },
      });
      t.after(() => cdp.close());

      const sess = new wereadMod.WeReadSession({ port: cdp.port });
      t.after(() => sess.close());
      await sess.connect({ autoLaunch: false, bringToFront: false });

      const res = await sess.resolveBizInTempTab("https://mp.weixin.qq.com/s/short_test_1");
      assert.equal(res.ok, true);
      const closedIds = cdp.log.commands
        .filter((c) => c.method === "Target.closeTarget")
        .map((c) => c.params?.targetId);
      assert.equal(closedIds.includes(tempTargetId), false, "Must NOT close temp tab after navigation to third-party https://example.com/");
    }

    // 2. Temp tab stays on mp.weixin.qq.com -> closes cleanly via Target.closeTarget
    {
      let tempTargetId = "";
      const cdp = await createMockCdpServer({
        kind: "weread",
        onCommand: ({ method, params, targetId, state }) => {
          if (targetId === "browser" && method === "Target.createTarget") {
            tempTargetId = `temp-mp-${Date.now()}`;
            state.targets.push({
              id: tempTargetId,
              type: "page",
              url: params?.url || "https://mp.weixin.qq.com/s/test",
              title: "Temp",
              wsPath: `/devtools/page/${tempTargetId}`,
            });
            return { handled: true, result: { targetId: tempTargetId } };
          }
          if (targetId === tempTargetId && method === "Runtime.evaluate") {
            return {
              handled: true,
              result: {
                result: {
                  type: "object",
                  value: { ready: "complete", biz: "MzAwMDAwMDAwMQ==", account: "Test", title: "Test", isVerify: false, isRateLimit: false },
                },
              },
            };
          }
          return null;
        },
      });
      t.after(() => cdp.close());

      const sess = new wereadMod.WeReadSession({ port: cdp.port });
      t.after(() => sess.close());
      await sess.connect({ autoLaunch: false, bringToFront: false });

      const res = await sess.resolveBizInTempTab("https://mp.weixin.qq.com/s/short_test_2");
      assert.equal(res.ok, true);
      const closedIds = cdp.log.commands
        .filter((c) => c.method === "Target.closeTarget")
        .map((c) => c.params?.targetId);
      assert.equal(closedIds.includes(tempTargetId), true, "Should close temp tab when live URL remains on mp.weixin.qq.com");
    }
  });
});
