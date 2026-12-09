import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import net from "node:net";
import path from "node:path";
import { describe, test } from "node:test";
import { pathToFileURL } from "node:url";
import {
  TEST_ACCOUNTS,
  buildIsolatedEnv,
  createIsolatedWorkspace,
  createMockCdpServer,
  createMockHttpServer,
  getFreePort,
  getTodayShanghaiDate,
  makeWeReadCatalogResponse,
  makeWechatArticleHtml,
  runIsolatedCli,
  sleep,
  startIsolatedMcpHttpServer,
  startIsolatedWebServer,
  terminateChildTree,
  waitForJobTerminal,
} from "./helpers.mjs";

describe("Tier 2: Boundary & Corner Cases (R1-R4)", { concurrency: 4 }, () => {
  // --- R1 Boundaries ---

  test("T2-R1-01: CdpClient.evaluate exact timeout boundary (3.5s resolves vs 4.5s rejects under 4.0s timeout)", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    let mode = "fast";
    const cdp = await createMockCdpServer({
      kind: "weread",
      onCommand: async ({ method, id }) => {
        if (method === "Runtime.evaluate") {
          if (mode === "fast") {
            await sleep(3400);
            return { handled: true, result: { result: { value: "within_boundary" } } };
          }
          if (mode === "slow") {
            await sleep(4600);
            return { handled: true, result: { result: { value: "too_late" } } };
          }
        }
        return null;
      },
    });
    t.after(() => cdp.close());

    const mod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const client = new mod.CdpClient();
    t.after(() => client.close());

    await client.connect(`ws://127.0.0.1:${cdp.port}/devtools/page/page-1`, 5000);

    mode = "fast";
    const okVal = await client.evaluate("window.__probe_fast", { awaitPromise: false, timeoutMs: 4000 });
    assert.equal(okVal, "within_boundary");

    mode = "slow";
    await assert.rejects(
      () => client.evaluate("window.__probe_slow", { awaitPromise: false, timeoutMs: 4000 }),
      (err) => err?.code === "cdp_timeout"
    );
    assert.ok(cdp.log.terminations >= 1, "Expected Runtime.terminateExecution after 4.0s timeout");
  });

  test("T2-R1-02: digestRunning >60s re-entrancy guard prevents overlapping scheduled digest ticks", { timeout: 210000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const today = getTodayShanghaiDate();
    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: { enabled: false, intervalMinutes: 60, delaySec: 27, lookbackPages: 1, maxPerCheck: 5 },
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
        { id: "ch_guard", name: "GuardWebhook", type: "custom_webhook", enabled: true, webhookUrl: `${mockHttp.baseUrl}/custom` },
      ],
      history: [],
    });

    const cdp = await createMockCdpServer({
      kind: "weread",
      onArticles: ({ offset }) => ({
        ok: true,
        status: 200,
        json: offset === 0
          ? makeWeReadCatalogResponse([
              { reviewId: "rev_dg_1", title: "日报重入1" },
              { reviewId: "rev_dg_2", title: "日报重入2" },
              { reviewId: "rev_dg_3", title: "日报重入3" },
              { reviewId: "rev_dg_4", title: "日报重入4" },
            ])
          : { reviews: [] },
        textHead: "",
      }),
      onContent: ({ reviewId }) => ({
        ok: true,
        status: 200,
        contentType: "text/html; charset=utf-8",
        text: makeWechatArticleHtml({ title: `日报重入 ${reviewId}` }),
      }),
    });
    t.after(() => cdp.close());

    const srv = await startIsolatedWebServer(ws, { wereadPort: cdp.port });
    t.after(() => srv.stop());

    // Wait so tick 1 fires at ~60s (sync takes >=60.75s, max ~133s), spanning tick 2 at ~120s
    const deadline = Date.now() + 195000;
    while (mockHttp.requests.filter((r) => r.pathname === "/custom").length === 0 && Date.now() < deadline) {
      await sleep(1000);
    }
    // Wait past tick 2 window if tick 1 finished just after 120s
    await sleep(5000);

    const digestPosts = mockHttp.requests.filter((r) => r.pathname === "/custom");
    assert.equal(digestPosts.length, 1, `Expected exactly 1 digest push despite overlapping 60s tick, got ${digestPosts.length}`);
  });

  test("T2-R1-03: hasRunningJob() active when 60s daily digest timer fires defers/skips digest preflight", { timeout: 185000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: { enabled: false, intervalMinutes: 60, delaySec: 1, lookbackPages: 1, maxPerCheck: 5 },
      accounts: [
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
        dailyDigestEnabled: true,
        syncBeforeDigest: true,
        dailyDigestTime: "00:00",
        lookbackHours: 24,
        lastDigestDate: "",
      },
      channels: [
        { id: "ch_jobguard", name: "JobGuardWebhook", type: "custom_webhook", enabled: true, webhookUrl: `${mockHttp.baseUrl}/custom` },
      ],
      history: [],
    });

    const seenBookIds = [];
    const cdp = await createMockCdpServer({
      kind: "weread",
      onArticles: ({ bookId, offset }) => {
        seenBookIds.push(bookId);
        return {
          ok: true,
          status: 200,
          json: offset === 0
            ? makeWeReadCatalogResponse([
                { reviewId: "rev_jg_1", title: "锁保护1" },
                { reviewId: "rev_jg_2", title: "锁保护2" },
                { reviewId: "rev_jg_3", title: "锁保护3" },
                { reviewId: "rev_jg_4", title: "锁保护4" },
              ])
            : { reviews: [] },
          textHead: "",
        };
      },
      onContent: ({ reviewId }) => ({
        ok: true,
        status: 200,
        contentType: "text/html; charset=utf-8",
        text: makeWechatArticleHtml({ title: `锁保护 ${reviewId}` }),
      }),
    });
    t.after(() => cdp.close());

    const srv = await startIsolatedWebServer(ws, { wereadPort: cdp.port });
    t.after(() => srv.stop());

    // Start a long-running job (5 politeDelayAbortable waits: 1 catalog page + 4 articles; min 5*18*0.75=67.5s > 60s, mean ~104s, max ~152s) so it spans across t=60s digest tick
    const startRes = await fetch(`${srv.baseUrl}/api/run/weread-sync`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ rawText: TEST_ACCOUNTS.A.bookId, delaySec: 18 }),
    });
    assert.equal(startRes.status, 202);
    const { jobId } = await startRes.json();

    const { terminal } = await waitForJobTerminal(srv.baseUrl, jobId, { timeoutMs: 165000 });
    assert.equal(terminal?.event, "done");
    await sleep(1000);

    assert.ok(
      !seenBookIds.includes(TEST_ACCOUNTS.B.bookId),
      `Digest preflight must defer/skip while weread-sync job is running, but saw bookIds: ${JSON.stringify(seenBookIds)}`
    );
  });

  test("T2-R1-04: Mock HTTP 200 returns headers + partial chunk then stalls mid-body without hanging", { timeout: 90000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const mockHttp = await createMockHttpServer((rec, res) => {
      if (rec.pathname === "/mid-body-stall") {
        res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
        res.write("<html><body><div id='js_content'><p>部分正文已发送但连接突然卡死");
        // Never ends body
        return true;
      }
      return false;
    });
    t.after(() => mockHttp.close());

    const cli = await runIsolatedCli(
      ws,
      ["fetch", `${mockHttp.baseUrl}/mid-body-stall`, "--json"],
      { timeoutMs: 80000 }
    );
    assert.equal(cli.timedOut, false, "CLI fetch must abort mid-body stall instead of hanging");
    assert.notEqual(cli.code, 0);
    assert.ok(mockHttp.requests.length >= 1);
  });

  test("T2-R1-05: web-server.mjs exits cleanly with code 0 on SIGTERM while idle with active timers", { timeout: 20000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    await ws.seedSubscriptions({
      version: "1.0",
      scheduler: { enabled: true, intervalMinutes: 30, delaySec: 2, lookbackPages: 1, maxPerCheck: 5 },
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

    if (process.platform !== "win32") {
      const srv = await startIsolatedWebServer(ws);
      const exit = await srv.stop("SIGTERM");
      assert.equal(exit.code, 0, `Expected clean exit code 0 on SIGTERM, got code=${exit.code}, signal=${exit.signal}`);
      return;
    }

    // On Windows, child.kill("SIGTERM") invokes TerminateProcess without running JS signal handlers.
    // Run an isolated child wrapper importing web-server.mjs and emit SIGTERM in-process after /api/state 200.
    const chosenPort = await getFreePort();
    const entryPath = path.join(ws.rootDir, "web-server.mjs");
    const entryUrl = pathToFileURL(entryPath).href;
    const wrapperCode = `
      process.argv = [process.execPath, ${JSON.stringify(entryPath)}, "--port", ${JSON.stringify(String(chosenPort))}, "--strict-port"];
      await import(${JSON.stringify(entryUrl)});
      process.stdin.resume();
      process.stdin.setEncoding("utf8");
      let buf = "";
      process.stdin.on("data", (chunk) => {
        buf += chunk;
        if (!buf.includes("EMIT_SIGTERM")) return;
        process.stdin.pause();
        if (process.listenerCount("SIGTERM") === 0) {
          console.error("Missing SIGTERM listener in web-server.mjs");
          process.exit(2);
        }
        process.emit("SIGTERM");
        setTimeout(() => {
          console.error("SIGTERM handler did not close HTTP server and timers within 3500ms");
          process.exit(3);
        }, 3500).unref();
      });
    `;

    const child = spawn(process.execPath, ["--input-type=module", "-e", wrapperCode], {
      cwd: ws.rootDir,
      env: await buildIsolatedEnv(ws),
      stdio: ["pipe", "pipe", "pipe"],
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

    const closePromise = new Promise((resolve) => {
      child.once("close", (code, signal) => resolve({ code, signal }));
    });

    const baseUrl = `http://127.0.0.1:${chosenPort}`;
    const deadline = Date.now() + 12000;
    let ready = false;
    while (Date.now() < deadline) {
      if (child.exitCode !== null) {
        throw new Error(`web-server wrapper exited early (code=${child.exitCode}):\nSTDOUT:\n${stdout}\nSTDERR:\n${stderr}`);
      }
      try {
        const res = await fetch(`${baseUrl}/api/state`, { signal: AbortSignal.timeout(1000) });
        if (res.ok) {
          ready = true;
          break;
        }
      } catch {}
      await sleep(100);
    }
    assert.ok(ready, `Timed out waiting for isolated web-server wrapper on ${baseUrl}`);

    child.stdin.write("EMIT_SIGTERM\n");
    const exit = await Promise.race([
      closePromise,
      sleep(6000).then(() => null),
    ]);
    assert.ok(exit, `web-server did not exit within 6000ms after SIGTERM:\nSTDOUT:\n${stdout}\nSTDERR:\n${stderr}`);
    assert.equal(
      exit.code,
      0,
      `Expected clean exit code 0 on SIGTERM, got code=${exit.code}, signal=${exit.signal}\nSTDERR:\n${stderr}`
    );
  });

  test("T2-R1-06: GET /api/jobs/:id and POST /api/jobs/:id/cancel return 404 for nonexistent job", { timeout: 15000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const srv = await startIsolatedWebServer(ws);
    t.after(() => srv.stop());

    const getRes = await fetch(`${srv.baseUrl}/api/jobs/nonexistent-id`);
    assert.equal(getRes.status, 404);
    const getBody = await getRes.json();
    assert.ok(getBody.error);

    const cancelRes = await fetch(`${srv.baseUrl}/api/jobs/nonexistent-id/cancel`, { method: "POST" });
    assert.equal(cancelRes.status, 404);
    const cancelBody = await cancelRes.json();
    assert.ok(cancelBody.error);
  });

  // --- R2 Boundaries ---

  test("T2-R2-01: Unchanged wr_skey across Page.reload with valid /web/user verifies api_verified (no false expiry)", { timeout: 20000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const pastSoon = Math.floor(Date.now() / 1000) + 60; // within 300s minTtl -> triggers checkLogin autoRenew
    const rtFuture = Math.floor(Date.now() / 1000) + 86400 * 10;
    const cdp = await createMockCdpServer({
      kind: "weread",
      cookies: [
        { name: "wr_vid", value: "990001", domain: ".weread.qq.com", path: "/", expires: rtFuture },
        { name: "wr_skey", value: "skey_unchanged", domain: ".weread.qq.com", path: "/", expires: pastSoon },
        { name: "wr_rt", value: "rt_valid", domain: ".weread.qq.com", path: "/", expires: rtFuture },
      ],
      // onReload does NOT change wr_skey, but /web/user succeeds
      onUserProbe: () => ({ status: 200, data: { name: "测试读者", userVid: 990001 } }),
    });
    t.after(() => cdp.close());

    const srv = await startIsolatedWebServer(ws, { wereadPort: cdp.port });
    t.after(() => srv.stop());

    const res = await fetch(`${srv.baseUrl}/api/weread/status?probe=1`);
    assert.equal(res.status, 200);
    const body = await res.json();
    assert.equal(body.loggedIn, true);
    assert.equal(body.verified, true);
    assert.equal(body.expired, false);
  });

  test("T2-R2-02: Unchanged wr_skey across Page.reload with /web/user -2012 marks auth_expired", { timeout: 20000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const future = Math.floor(Date.now() / 1000) + 7200;
    const cdp = await createMockCdpServer({
      kind: "weread",
      cookies: [
        { name: "wr_vid", value: "990001", domain: ".weread.qq.com", path: "/", expires: future },
        { name: "wr_skey", value: "skey_bad", domain: ".weread.qq.com", path: "/", expires: future },
        { name: "wr_rt", value: "rt_revoked", domain: ".weread.qq.com", path: "/", expires: future },
      ],
      onUserProbe: () => ({ status: 200, data: { errCode: -2012, errMsg: "expired" } }),
    });
    t.after(() => cdp.close());

    const srv = await startIsolatedWebServer(ws, { wereadPort: cdp.port });
    t.after(() => srv.stop());

    const res = await fetch(`${srv.baseUrl}/api/weread/status?probe=1`);
    assert.equal(res.status, 200);
    const body = await res.json();
    assert.ok(cdp.log.reloads >= 1, "Expected Page.reload during wr_rt renewal probe before concluding auth_expired");
    assert.equal(body.loggedIn, false);
    assert.equal(body.expired, true);
    assert.equal(body.errorKind, "auth_expired");
  });

  test("T2-R2-03: WeRead /web/user HTTP 500 & MP Admin /cgi-bin/home HTTP 500 report honest probeFailed", { timeout: 20000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const wrCdp = await createMockCdpServer({
      kind: "weread",
      onUserProbe: () => ({ status: 500, data: null }),
    });
    t.after(() => wrCdp.close());

    const mpCdp = await createMockCdpServer({
      kind: "mp-admin",
      onUserProbe: () => ({ ok: false, status: 502, isLogin: false }),
    });
    t.after(() => mpCdp.close());

    const srv = await startIsolatedWebServer(ws, { wereadPort: wrCdp.port, mpAdminPort: mpCdp.port });
    t.after(() => srv.stop());

    const wrRes = await fetch(`${srv.baseUrl}/api/weread/status?probe=1`);
    assert.equal(wrRes.status, 200);
    const wrBody = await wrRes.json();
    assert.equal(wrBody.probeFailed, true);
    assert.equal(wrBody.verified, false);
    assert.ok(wrBody.transientError);

    const mpRes = await fetch(`${srv.baseUrl}/api/mp-admin/status?probe=1`);
    assert.equal(mpRes.status, 200);
    const mpBody = await mpRes.json();
    assert.equal(mpBody.probeFailed, true);
    assert.equal(mpBody.loggedIn, false);
    assert.ok(mpBody.transientError);
  });

  test("T2-R2-04: Unrelated https://example.com target is never hijacked when weread.qq.com target is missing", { timeout: 20000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const cdp = await createMockCdpServer({
      kind: "weread",
      initialTargets: [
        { id: "unrelated-tab", type: "page", url: "https://example.com/news", title: "Example", wsPath: "/devtools/page/unrelated-tab" },
      ],
    });
    t.after(() => cdp.close());

    const srv = await startIsolatedWebServer(ws, { wereadPort: cdp.port });
    t.after(() => srv.stop());

    const res = await fetch(`${srv.baseUrl}/api/weread/status`);
    assert.equal(res.status, 200);
    const body = await res.json();
    assert.equal(body.loggedIn, true);
    assert.ok(cdp.log.targetCreates >= 1, "Expected Target.createTarget for weread.qq.com");
    assert.equal(
      cdp.log.commands.filter((c) => c.targetId === "unrelated-tab").length,
      0,
      "Must NEVER send commands to unrelated https://example.com tab"
    );
  });

  test("T2-R2-05: Concurrent trySilentRenewSession calls share single-flight _renewPromise mutex (1 Page.reload)", { timeout: 20000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const cdp = await createMockCdpServer({
      kind: "weread",
      onReload: async ({ state }) => {
        await sleep(300);
        const skey = state.cookies.find((c) => c.name === "wr_skey");
        if (skey) {
          skey.value = "skey_mutex_new";
          skey.expires = Math.floor(Date.now() / 1000) + 7200;
        }
      },
    });
    t.after(() => cdp.close());

    const mod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const session = new mod.WeReadSession({ port: cdp.port });
    t.after(() => session.close());

    await session.connect({ autoLaunch: false, bringToFront: false });
    const [r1, r2] = await Promise.all([
      session.trySilentRenewSession({ verifyWithApi: true }),
      session.trySilentRenewSession({ verifyWithApi: true }),
    ]);
    assert.equal(r1.renewed, true);
    assert.equal(r2.renewed, true);
    assert.equal(cdp.log.reloads, 1, "Concurrent callers must share single Page.reload via _renewPromise");
  });

  test("T2-R2-06: MP Admin 200003 with missing slave_sid/slave_user cookies skips reload-retry and returns needsLogin", { timeout: 20000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const mpCdp = await createMockCdpServer({
      kind: "mp-admin",
      cookies: [], // logged out cookies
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
    assert.equal(body.needsLogin, true);
    assert.equal(mpCdp.log.reloads, 0);
  });

  // --- R3 Boundaries ---

  test("T2-R3-01: Non-JSON HTTP 200 HTML verification shell (环境异常) in catalog classifies as -2041/verify_required", { timeout: 25000 }, async (t) => {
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
      ],
    });

    const cdp = await createMockCdpServer({
      kind: "weread",
      onArticles: () => ({
        ok: true,
        status: 200,
        json: null,
        textHead: "<html><body><div>环境异常，请完成验证后即可继续访问</div><a href='https://mp.weixin.qq.com/secitptpage/verify'>去验证</a></body></html>",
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

    const { terminal } = await waitForJobTerminal(srv.baseUrl, jobId, { timeoutMs: 20000 });
    assert.equal(terminal?.event, "done");
    assert.equal(terminal.data.data.stoppedEarly, true);
    assert.match(terminal.data.data.stopReason, /安全验证|环境异常|-2041/);

    const subs = await ws.readSubscriptions();
    assert.equal(subs.scheduler.enabled, false);
  });

  test("T2-R3-02: Non-JSON HTTP 200 HTML rate-limit shell (操作频繁，请稍后再试) in catalog vs content", { timeout: 35000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    let contentCalls = 0;
    const cdp = await createMockCdpServer({
      kind: "weread",
      onArticles: ({ callIndex, offset }) => {
        if (callIndex === 1) {
          return {
            ok: true,
            status: 200,
            json: null,
            textHead: "<html><body><p>操作频繁，请稍后再试。</p></body></html>",
          };
        }
        return {
          ok: true,
          status: 200,
          json: offset === 0 ? makeWeReadCatalogResponse([{ reviewId: "rev_rl_2", title: "正文软限速恢复" }]) : { reviews: [] },
          textHead: "",
        };
      },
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
          text: makeWechatArticleHtml({ title: "正文软限速恢复" }),
        };
      },
    });
    t.after(() => cdp.close());

    const srv = await startIsolatedWebServer(ws, { wereadPort: cdp.port });
    t.after(() => srv.stop());

    // 1. Catalog soft rate-limit stops inspect cleanly with rate-limit message
    const insRes = await fetch(`${srv.baseUrl}/api/run/weread-inspect`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ rawText: TEST_ACCOUNTS.A.bookId, delaySec: 0 }),
    });
    const insJob = (await insRes.json()).jobId;
    const insDone = await waitForJobTerminal(srv.baseUrl, insJob, { timeoutMs: 20000 });
    assert.equal(insDone.terminal.data.data.stoppedEarly, true);
    assert.match(insDone.terminal.data.data.stopReason, /频控|操作频繁/);

    // 2. Content soft rate-limit cools down, retries once, and saves
    const syncRes = await fetch(`${srv.baseUrl}/api/run/weread-sync`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ rawText: TEST_ACCOUNTS.A.bookId, delaySec: 0 }),
    });
    const syncJob = (await syncRes.json()).jobId;
    const syncDone = await waitForJobTerminal(srv.baseUrl, syncJob, { timeoutMs: 30000 });
    assert.equal(syncDone.terminal.data.data.saved, 1);
    assert.equal(contentCalls, 2);
  });

  test("T2-R3-03: Single transient ERR_CONNECTION_CLOSED drop recovers on retry and resets strike counter", { timeout: 30000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    let art1Calls = 0;
    const cdp = await createMockCdpServer({
      kind: "weread",
      onArticles: ({ offset }) => ({
        ok: true,
        status: 200,
        json: offset === 0
          ? makeWeReadCatalogResponse([
              { reviewId: "rev_drop_1", title: "单次断连测试一" },
              { reviewId: "rev_drop_2", title: "单次断连测试二" },
            ])
          : { reviews: [] },
        textHead: "",
      }),
      onContent: ({ reviewId }) => {
        if (reviewId === "rev_drop_1") {
          art1Calls++;
          if (art1Calls === 1) {
            return { ok: false, status: 0, error: "TypeError: Failed to fetch (ERR_CONNECTION_CLOSED)" };
          }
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

    const res = await fetch(`${srv.baseUrl}/api/run/weread-sync`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ rawText: TEST_ACCOUNTS.A.bookId, delaySec: 0 }),
    });
    const { jobId } = await res.json();
    const { terminal } = await waitForJobTerminal(srv.baseUrl, jobId, { timeoutMs: 25000 });
    assert.equal(terminal.data.data.saved, 2);
    assert.equal(terminal.data.data.errors, 0);
  });

  test("T2-R3-04: 3 consecutive ERR_CONNECTION_CLOSED drops trigger 3-strike circuit breaker before article 4 & 5", { timeout: 55000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const cdp = await createMockCdpServer({
      kind: "weread",
      onArticles: ({ offset }) => ({
        ok: true,
        status: 200,
        json: offset === 0
          ? makeWeReadCatalogResponse([
              { reviewId: "rev_cb_1", title: "熔断1" },
              { reviewId: "rev_cb_2", title: "熔断2" },
              { reviewId: "rev_cb_3", title: "熔断3" },
              { reviewId: "rev_cb_4", title: "熔断4" },
              { reviewId: "rev_cb_5", title: "熔断5" },
            ])
          : { reviews: [] },
        textHead: "",
      }),
      onContent: () => ({
        ok: false,
        status: 0,
        error: "TypeError: Failed to fetch (ERR_CONNECTION_CLOSED)",
      }),
    });
    t.after(() => cdp.close());

    const srv = await startIsolatedWebServer(ws, { wereadPort: cdp.port });
    t.after(() => srv.stop());

    const res = await fetch(`${srv.baseUrl}/api/run/weread-sync`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ rawText: TEST_ACCOUNTS.A.bookId, delaySec: 0 }),
    });
    const { jobId } = await res.json();
    const { terminal } = await waitForJobTerminal(srv.baseUrl, jobId, { timeoutMs: 50000 });
    const summary = terminal.data.data;
    assert.equal(summary.stoppedEarly, true);
    assert.equal(summary.errors, 3, `Expected 3 consecutive errors before 3-strike circuit break, got ${summary.errors}`);
    assert.ok(
      cdp.state.contentCallCount >= 3 && cdp.state.contentCallCount <= 6,
      `Expected 3..6 content calls (3 articles with <=1 retry each, stopping before articles 4 & 5), got ${cdp.state.contentCallCount}`
    );
    assert.ok(summary.items.some((it) => it.reason === "weread_connection_closed"));
  });

  test("T2-R3-05: Confirmed deleted article (-3) enters skipped_empty while transient -2013 never enters skipped_empty", { timeout: 45000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const cdp = await createMockCdpServer({
      kind: "weread",
      onArticles: ({ offset }) => ({
        ok: true,
        status: 200,
        json: offset === 0
          ? makeWeReadCatalogResponse([
              { reviewId: "rev_deleted_3", title: "已删除文章" },
              { reviewId: "rev_transient_2013", title: "瞬时限速文章" },
            ])
          : { reviews: [] },
        textHead: "",
      }),
      onContent: ({ reviewId }) => {
        if (reviewId === "rev_deleted_3") {
          return {
            ok: true,
            status: 200,
            contentType: "text/html; charset=utf-8",
            text: "<html><body><p>该内容已被发布者删除</p></body></html>",
          };
        }
        return {
          ok: true,
          status: 200,
          contentType: "text/html; charset=utf-8",
          text: "<html><body><p>操作频繁，请稍后再试。</p></body></html>",
        };
      },
    });
    t.after(() => cdp.close());

    const srv = await startIsolatedWebServer(ws, { wereadPort: cdp.port });
    t.after(() => srv.stop());

    const res = await fetch(`${srv.baseUrl}/api/run/weread-sync`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ rawText: TEST_ACCOUNTS.A.bookId, delaySec: 0 }),
    });
    const { jobId } = await res.json();
    await waitForJobTerminal(srv.baseUrl, jobId, { timeoutMs: 35000 });

    const idx = await ws.readIndex();
    assert.ok(idx && Array.isArray(idx.skipped_empty));
    assert.ok(idx.skipped_empty.some((x) => x.review_id === "rev_deleted_3" && x.reason === "article_deleted"));
    assert.ok(!idx.skipped_empty.some((x) => x.review_id === "rev_transient_2013"), "Transient -2013 must NEVER enter skipped_empty");
  });

  test("T2-R3-06: Full #js_content >160 chars quoting '操作频繁' in article prose is saved normally", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const cdp = await createMockCdpServer({
      kind: "weread",
      onArticles: ({ offset }) => ({
        ok: true,
        status: 200,
        json: offset === 0 ? makeWeReadCatalogResponse([{ reviewId: "rev_prose_quote", title: "正文引用频控术语" }]) : { reviews: [] },
        textHead: "",
      }),
      onContent: () => ({
        ok: true,
        status: 200,
        contentType: "text/html; charset=utf-8",
        text: makeWechatArticleHtml({
          title: "正文引用频控术语",
          paragraphs: [
            "很多开发者在分析接口限流机制时，经常会在日志中看到诸如“操作频繁，请稍后再试”或“环境异常”的提示语，但这仅仅是技术讨论文本，并非真正的错误响应页面。",
            "本文进一步对比指数退避、令牌桶与滑动窗口在高并发数据采集链路中的应用，并通过充足的正文字数确保全文超过一百六十字阈值，验证软错误检测器不会产生误判。",
          ],
        }),
      }),
    });
    t.after(() => cdp.close());

    const srv = await startIsolatedWebServer(ws, { wereadPort: cdp.port });
    t.after(() => srv.stop());

    const res = await fetch(`${srv.baseUrl}/api/run/weread-sync`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ rawText: TEST_ACCOUNTS.A.bookId, delaySec: 0 }),
    });
    const { jobId } = await res.json();
    const { terminal } = await waitForJobTerminal(srv.baseUrl, jobId, { timeoutMs: 20000 });
    assert.equal(terminal.data.data.saved, 1);
    assert.equal(terminal.data.data.errors, 0);
  });

  // --- R4 Boundaries ---

  test("T2-R4-01: MCP HTTP POST /mcp >5MB payload returns HTTP 413 without OOM", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const mcpHttp = await startIsolatedMcpHttpServer(ws);
    t.after(() => mcpHttp.stop());

    const oversized = JSON.stringify({
      jsonrpc: "2.0",
      id: 1,
      method: "ping",
      params: { pad: "x".repeat(5 * 1024 * 1024 + 2048) },
    });

    const res = await fetch(`${mcpHttp.baseUrl}/mcp`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: oversized,
    });
    assert.equal(res.status, 413, `Expected HTTP 413 on >5MB MCP POST, got ${res.status}`);

    const health = await fetch(`${mcpHttp.baseUrl}/health`);
    assert.equal(health.status, 200);
  });

  test("T2-R4-02: web-server.mjs POST /api/parse-inputs >5MB payload rejects cleanly and stays alive", { timeout: 25000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const srv = await startIsolatedWebServer(ws);
    t.after(() => srv.stop());

    const oversized = JSON.stringify({ rawText: "a".repeat(5 * 1024 * 1024 + 2048) });
    const res = await fetch(`${srv.baseUrl}/api/parse-inputs`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: oversized,
    });
    assert.ok([400, 413, 500].includes(res.status), `Expected 400/413/500 rejection, got ${res.status}`);
    const body = await res.json();
    assert.ok(body.error);

    const state = await fetch(`${srv.baseUrl}/api/state`);
    assert.equal(state.status, 200);
  });

  test("T2-R4-03: GET /api/article-content path traversal outside outputDir returns 403", { timeout: 15000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const srv = await startIsolatedWebServer(ws);
    t.after(() => srv.stop());

    const res = await fetch(`${srv.baseUrl}/api/article-content?path=${encodeURIComponent("../../package.json")}`);
    assert.equal(res.status, 403);
    const body = await res.json();
    assert.ok(body.error);
  });

  test("T2-R4-04: 10 concurrent incrementDailyWeReadQuota calls produce exact sum and valid JSON", { timeout: 20000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const mod = await import(pathToFileURL(path.join(ws.rootDir, "src", "weread-cdp.mjs")).href);
    const quotaPath = path.join(ws.dataDir, "weread-daily-quota.json");

    await Promise.all(
      Array.from({ length: 10 }, () => mod.incrementDailyWeReadQuota(1, ws.outputDir, { quotaPath }))
    );

    const saved = await ws.readDailyQuota();
    assert.equal(saved.contentFetches, 10);
    assert.equal(saved.date, getTodayShanghaiDate());
  });

  test("T2-R4-05: POST /api/subscriptions/config clamps out-of-range scheduler bounds atomically", { timeout: 15000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const srv = await startIsolatedWebServer(ws);
    t.after(() => srv.stop());

    const res = await fetch(`${srv.baseUrl}/api/subscriptions/config`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ enabled: true, intervalMinutes: 1, delaySec: 0.2, lookbackPages: -1, maxPerCheck: 9999 }),
    });
    assert.equal(res.status, 200);
    const body = await res.json();
    assert.equal(body.scheduler.intervalMinutes, 5);
    assert.equal(body.scheduler.delaySec, 1);
    assert.equal(body.scheduler.lookbackPages, 1);
    assert.equal(body.scheduler.maxPerCheck, 200);

    const disk = await ws.readSubscriptions();
    assert.equal(disk.scheduler.intervalMinutes, 5);
    assert.equal(disk.scheduler.delaySec, 1);
  });

  test("T2-R4-06: web-server.mjs --strict-port fails startup with non-zero exit code when port is occupied", { timeout: 15000 }, async (t) => {
    const ws = await createIsolatedWorkspace();
    t.after(() => ws.cleanup());

    const occupiedPort = await getFreePort();
    const blocker = net.createServer((sock) => sock.destroy());
    await new Promise((resolve) => blocker.listen(occupiedPort, "127.0.0.1", resolve));
    t.after(() => new Promise((resolve) => blocker.close(() => resolve())));

    const child = spawn(
      process.execPath,
      [path.join(ws.rootDir, "web-server.mjs"), "--port", String(occupiedPort), "--strict-port"],
      {
        cwd: ws.rootDir,
        env: await buildIsolatedEnv(ws),
        stdio: ["ignore", "pipe", "pipe"],
        windowsHide: true,
      }
    );
    ws.deferCleanup(() => terminateChildTree(child));

    let stderr = "";
    child.stderr.on("data", (d) => {
      stderr += d.toString("utf8");
    });

    const exit = await new Promise((resolve) => {
      child.once("close", (code, signal) => resolve({ code, signal }));
    });
    assert.notEqual(exit.code, 0, "web-server --strict-port must exit non-zero on EADDRINUSE");
    assert.match(stderr, /EADDRINUSE|端口.*占用|启动服务失败/);
  });
});
