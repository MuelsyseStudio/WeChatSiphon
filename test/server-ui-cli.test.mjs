import { after, describe, it } from "node:test";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import fs from "node:fs/promises";
import http from "node:http";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import vm from "node:vm";
import { fileURLToPath, pathToFileURL } from "node:url";

import { computeWatchDelayMs, runSubWatchLoop } from "../cli.mjs";
import { MAX_MCP_BODY_BYTES, startHttpServer } from "../mcp-server.mjs";
import { handleJsonRpcMessage, requiresWereadCdpLock } from "../src/mcp-core.mjs";
import { createMockCdpServer, makeWeReadCatalogResponse, makeWechatArticleHtml } from "./e2e/helpers.mjs";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const PROJECT_ROOT = path.resolve(__dirname, "..");

const tempDirs = [];

async function makeTempDir(prefix = "wx-m3-test-") {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), prefix));
  tempDirs.push(dir);
  return dir;
}

after(async () => {
  for (const dir of tempDirs) {
    await fs.rm(dir, { recursive: true, force: true }).catch(() => {});
  }
});

async function createIsolatedSrcCopy() {
  const root = await makeTempDir("wx-m3-iso-");
  await fs.cp(path.join(PROJECT_ROOT, "src"), path.join(root, "src"), { recursive: true });
  await fs.cp(path.join(PROJECT_ROOT, "public"), path.join(root, "public"), { recursive: true });
  for (const f of ["web-server.mjs", "cli.mjs", "mcp-server.mjs", "package.json"]) {
    await fs.copyFile(path.join(PROJECT_ROOT, f), path.join(root, f));
  }
  await fs.mkdir(path.join(root, "data"), { recursive: true });
  await fs.mkdir(path.join(root, "公众号清洗归档"), { recursive: true });
  return root;
}

function createDomSandbox({ fetchImpl, EventSourceClass } = {}) {
  const elements = new Map();
  const makeEl = (id = "") => {
    const classes = new Set();
    const attrs = new Map();
    const children = [];
    const el = {
      id,
      tagName: "DIV",
      value: "",
      checked: false,
      disabled: false,
      title: "",
      style: {},
      children,
      _textContent: "",
      _innerHTML: "",
      get textContent() {
        if (children.length > 0 && !this._textContent) {
          return children.map((c) => c.textContent).join("");
        }
        return this._textContent;
      },
      set textContent(v) {
        this._textContent = String(v ?? "");
      },
      get innerHTML() {
        return this._innerHTML;
      },
      set innerHTML(v) {
        this._innerHTML = String(v ?? "");
        if (v === "") children.length = 0;
      },
      className: "",
      classList: {
        add: (...names) => {
          for (const n of names) {
            classes.add(n);
            if (!el.className.split(/\s+/).includes(n)) {
              el.className = [el.className, n].filter(Boolean).join(" ");
            }
          }
        },
        remove: (...names) => {
          for (const n of names) classes.delete(n);
          el.className = el.className
            .split(/\s+/)
            .filter((n) => n && !names.includes(n))
            .join(" ");
        },
        toggle: (name, force) => {
          const shouldAdd = force !== undefined ? Boolean(force) : !classes.has(name);
          if (shouldAdd) el.classList.add(name);
          else el.classList.remove(name);
          return shouldAdd;
        },
        contains: (name) => classes.has(name) || el.className.split(/\s+/).includes(name),
      },
      setAttribute: (k, v) => attrs.set(k, String(v)),
      getAttribute: (k) => attrs.get(k) ?? null,
      addEventListener: () => {},
      removeEventListener: () => {},
      appendChild: (c) => {
        children.push(c);
        return c;
      },
      append: (...nodes) => {
        for (const n of nodes) children.push(n);
      },
      focus: () => {},
      select: () => {},
    };
    return el;
  };

  const getEl = (id) => {
    if (!elements.has(id)) elements.set(id, makeEl(id));
    return elements.get(id);
  };

  // Pre-seed known IDs referenced during init
  for (const id of [
    "toastContainer",
    "logConsole",
    "urlInput",
    "urlCounter",
    "optDateFrom",
    "optDateTo",
    "optSaveMd",
    "optIncludeYaml",
    "optSaveHtml",
    "optSaveJson",
    "optSaveJsonl",
    "optDatePrefix",
    "optDedup",
    "optDownloadImages",
    "optDiscoverRelated",
    "optOnlyOriginal",
    "optDelaySec",
    "optDailyLimit",
    "optMinReads",
    "optStartPage",
    "optMinWords",
    "optMaxArticles",
    "btnPrimaryLeft",
    "btnPrimaryLeftLabel",
    "btnPrimaryLeftIcon",
    "btnParseInputs",
    "btnParseInputsLabel",
    "btnBatchDownload",
    "btnCleanLocalDir",
    "btnSyncAllSubs",
    "btnCancelJob",
    "progressWrap",
    "progressFill",
    "progressText",
    "dailyQuotaBadge",
    "subCountTab",
    "subStatusDot",
    "subStatusText",
    "subNextRunInfo",
    "subNoticeBanner",
    "subNoticeText",
    "mcpStatusDot",
    "mcpStatusText",
    "optEnableMcp",
    "mpModalStatusDot",
    "mpModalStatusText",
    "wereadStatusDot",
    "wereadStatusText",
    "wereadHintText",
    "dotChannelWeRead",
    "savedAccountsRow",
    "savedAccountChips",
    "btnChannelWeRead",
    "btnChannelPublic",
    "wereadChannelMeta",
    "pillDiscoverRelated",
    "inputSectionLabel",
    "inputFooterTip",
    "outputDirLabel",
    "archivedCountTop",
    "archivedCountTab",
    "pushCountTab",
    "filterAccount",
    "localDirSuggestions",
    "cleanDirPathInput",
    "optDarkMode",
    "optSubAutoEnabled",
    "optSubInterval",
    "subsTableBody",
    "subHistoryBar",
    "panelArchive",
    "panelLog",
    "panelSubs",
    "panelPush",
    "tabLog",
    "tabSubs",
    "tabPush",
    "tabArchive",
    "btnClearLog",
    "btnSyncParsedWeRead",
    "btnFillParsedUrls",
    "btnExportParsedCsv",
  ]) {
    getEl(id);
  }
  getEl("panelArchive").classList.add("hidden");
  getEl("optSaveMd").checked = true;
  getEl("optIncludeYaml").checked = true;
  getEl("optDatePrefix").checked = true;
  getEl("optDedup").checked = true;

  const timers = new Set();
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
      getElementById: (id) => getEl(id),
      createElement: () => makeEl(),
      createTextNode: (txt) => ({ textContent: String(txt ?? "") }),
      querySelector: () => null,
      querySelectorAll: () => [],
      documentElement: makeEl("html"),
      hidden: false,
      hasFocus: () => false,
    },
    window: {
      addEventListener: () => {},
      removeEventListener: () => {},
      location: { href: "" },
    },
    localStorage: {
      _map: new Map(),
      getItem(k) {
        return this._map.get(k) ?? null;
      },
      setItem(k, v) {
        this._map.set(k, String(v));
      },
    },
    navigator: { clipboard: { readText: async () => "", writeText: async () => {} } },
    requestAnimationFrame: (fn) => fn(),
    setTimeout: (fn, ms) => {
      const t = setTimeout(fn, ms);
      if (typeof t.unref === "function") t.unref();
      timers.add(t);
      return t;
    },
    clearTimeout: (t) => {
      timers.delete(t);
      clearTimeout(t);
    },
    setInterval: (fn, ms) => {
      const t = setInterval(fn, ms);
      if (typeof t.unref === "function") t.unref();
      timers.add(t);
      return t;
    },
    clearInterval: (t) => {
      timers.delete(t);
      clearInterval(t);
    },
    fetch: fetchImpl || (async () => ({ ok: true, status: 200, json: async () => ({}) })),
    EventSource: EventSourceClass,
  };
  sandbox.globalThis = sandbox;
  return {
    sandbox,
    getEl,
    cleanup() {
      for (const t of timers) {
        clearTimeout(t);
        clearInterval(t);
      }
      timers.clear();
    },
  };
}

async function loadAppJsInVm(options = {}) {
  const rawCode = await fs.readFile(path.join(PROJECT_ROOT, "public", "app.js"), "utf8");
  const code = rawCode.replace(/\r?\nexport\s*\{[\s\S]*?\};\s*$/, "\n");
  const ctx = createDomSandbox(options);
  const vmCtx = vm.createContext(ctx.sandbox);
  vm.runInContext(code, vmCtx, { filename: "public/app.js" });
  ctx.state = vm.runInContext("state", vmCtx);
  // Let initial boot refreshState settle
  await new Promise((r) => setTimeout(r, 15));
  return ctx;
}

describe("F10: Notifier, MCP Core & Server Contracts", () => {
  it("notifier.mjs savePushConfig uses atomicWriteJson and checkAndRunScheduledDailyDigest guards concurrent re-entry", async (t) => {
    const isoRoot = await createIsolatedSrcCopy();
    const notifier = await import(`${pathToFileURL(path.join(isoRoot, "src", "notifier.mjs")).href}?v=${Date.now()}`);

    const now = new Date(Date.now() + 8 * 3600 * 1000);
    const pad = (n) => String(n).padStart(2, "0");
    const today = `${now.getUTCFullYear()}-${pad(now.getUTCMonth() + 1)}-${pad(now.getUTCDate())}`;

    // Mock webhook HTTP server
    const received = [];
    const srv = http.createServer((req, res) => {
      const chunks = [];
      req.on("data", (c) => chunks.push(c));
      req.on("end", () => {
        received.push(Buffer.concat(chunks).toString("utf8"));
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ ok: true }));
      });
    });
    await new Promise((resolve) => srv.listen(0, "127.0.0.1", resolve));
    t.after(() => new Promise((resolve) => srv.close(resolve)));
    const port = srv.address().port;

    const cfg = {
      version: "1.0",
      settings: {
        pushOnNewArticles: false,
        dailyDigestEnabled: true,
        syncBeforeDigest: true,
        dailyDigestTime: "00:00",
        lookbackHours: 24,
        maxArticlesPerDigest: 10,
        excerptChars: 80,
        includeSummary: true,
        onlyAccounts: [],
        lastDigestDate: "",
        lastDigestAt: "",
      },
      channels: [
        {
          id: "ch_test_1",
          name: "TestWebhook",
          type: "custom_webhook",
          enabled: true,
          webhookUrl: `http://127.0.0.1:${port}/hook`,
        },
      ],
      history: [],
    };
    await notifier.savePushConfig(cfg);
    const saved = await notifier.loadPushConfig();
    assert.equal(saved.channels.length, 1);
    assert.ok(saved.updated_at);

    // Seed one article in index so digest is non-empty
    const { ArticleIndexStore } = await import(pathToFileURL(path.join(isoRoot, "src", "dedup.mjs")).href);
    const outDir = path.join(isoRoot, "公众号清洗归档");
    const store = new ArticleIndexStore(outDir);
    await store.load();
    await store.saveArticle({
      meta: {
        title: "日报测试文章",
        account: "TestAcc",
        date: today,
        publishedAt: `${today} 08:00`,
        sourceUrl: "https://mp.weixin.qq.com/s/TEST_DIGEST_1",
        sourceChannel: "weread",
      },
      body: "这是用于测试定时日报并发互斥锁的正文内容。",
    });
    await store.flush();

    let syncCalls = 0;
    let runningFlagDuringCall = false;
    const onSyncFirst = async () => {
      syncCalls++;
      runningFlagDuringCall = notifier.isDailyDigestRunning();
      await new Promise((r) => setTimeout(r, 80));
      return { stoppedEarly: false };
    };

    const [r1, r2] = await Promise.all([
      notifier.checkAndRunScheduledDailyDigest({ outputDir: outDir, onSyncFirst }),
      notifier.checkAndRunScheduledDailyDigest({ outputDir: outDir, onSyncFirst }),
    ]);

    assert.equal(syncCalls, 1, "Overlapping digest ticks must be blocked by digestRunning");
    assert.equal(runningFlagDuringCall, true);
    assert.equal(notifier.isDailyDigestRunning(), false);
    assert.ok(r1 !== null && r2 === null, "Second overlapping invocation must return null");
    assert.equal(received.length, 1);

    // Also verify unexpected error in onSyncFirst is captured in syncResult without dropping archive digest
    const cfg2 = await notifier.loadPushConfig();
    cfg2.settings.lastDigestDate = "";
    await notifier.savePushConfig(cfg2);
    const rErr = await notifier.runDailyDigestPush({
      outputDir: outDir,
      trigger: "manual",
      syncFirst: true,
      onSyncFirst: async () => {
        throw new Error("preflight_boom");
      },
    });
    assert.equal(rErr.ok, true);
    assert.equal(rErr.syncResult?.stoppedEarly, true);
    assert.match(rErr.syncResult?.error || "", /preflight_boom/);
  });

  it("src/mcp-core.mjs classifies CDP tools, returns structured task_conflict, and notifies onSubscriptionsChanged", async () => {
    assert.equal(requiresWereadCdpLock("weread_sync_articles", {}), true);
    assert.equal(requiresWereadCdpLock("weread_list_articles", {}), true);
    assert.equal(requiresWereadCdpLock("sync_wechat_subscriptions", {}), true);
    assert.equal(requiresWereadCdpLock("mp_admin_search_account", {}), true);
    assert.equal(requiresWereadCdpLock("manage_wechat_subscriptions", { action: "add" }), true);
    assert.equal(requiresWereadCdpLock("manage_wechat_subscriptions", { action: "list" }), false);
    assert.equal(requiresWereadCdpLock("weread_login_status", { open_browser: false, probe_api: false }), false);
    assert.equal(requiresWereadCdpLock("weread_login_status", { open_browser: false, probe_api: true }), true);
    assert.equal(requiresWereadCdpLock("search_cleaned_articles", {}), false);

    const activeTask = { kind: "weread-sync", jobId: "abc12345", trigger: "manual", startedAt: "2026-11-25T10:00:00Z" };
    const conflictResp = await handleJsonRpcMessage(
      {
        jsonrpc: "2.0",
        id: 42,
        method: "tools/call",
        params: { name: "weread_sync_articles", arguments: { inputs: ["MP_WXS_0000000001"] } },
      },
      {
        withWereadLock: async () => {
          throw Object.assign(new Error("busy"), { code: "task_conflict", activeTask });
        },
      }
    );
    assert.equal(conflictResp.result.isError, true);
    const parsed = JSON.parse(conflictResp.result.content[0].text);
    assert.equal(parsed.code, "task_conflict");
    assert.deepEqual(parsed.activeTask, activeTask);

    // Test onSubscriptionsChanged callback on non-CDP configure mutation in fully isolated temp copy
    const isoRoot = await createIsolatedSrcCopy();
    const isoMcpCore = await import(`${pathToFileURL(path.join(isoRoot, "src", "mcp-core.mjs")).href}?v=${Date.now()}`);
    const tmpOut = path.join(isoRoot, "公众号清洗归档");
    let changedCalls = 0;
    const cfgResp = await isoMcpCore.handleJsonRpcMessage(
      {
        jsonrpc: "2.0",
        id: 43,
        method: "tools/call",
        params: {
          name: "manage_wechat_subscriptions",
          arguments: { action: "configure", enabled: false, interval_minutes: 30, output_dir: tmpOut },
        },
      },
      {
        onSubscriptionsChanged: async () => {
          changedCalls++;
        },
      }
    );
    assert.equal(cfgResp.result.isError, false);
    assert.equal(changedCalls, 1);
    const isoSubs = JSON.parse(await fs.readFile(path.join(isoRoot, "data", "subscriptions.json"), "utf8"));
    assert.equal(isoSubs.scheduler.enabled, false);
    assert.equal(isoSubs.scheduler.intervalMinutes, 30);
  });

  it("web-server.mjs persists nextGlobalCheckAt with ±10% jitter, surfaces cooldown/lastNotice, and rejects >5MB with 413", async (t) => {
    const isoRoot = await createIsolatedSrcCopy();
    const port = await new Promise((resolve, reject) => {
      const s = net.createServer();
      s.unref();
      s.on("error", reject);
      s.listen(0, "127.0.0.1", () => {
        const p = s.address().port;
        s.close((e) => (e ? reject(e) : resolve(p)));
      });
    });

    const futureCooldown = new Date(Date.now() + 2 * 3600 * 1000).toISOString();
    await fs.writeFile(
      path.join(isoRoot, "data", "subscriptions.json"),
      JSON.stringify(
        {
          version: "1.0",
          updated_at: new Date().toISOString(),
          scheduler: {
            enabled: true,
            intervalMinutes: 30,
            delaySec: 1,
            lookbackPages: 1,
            maxPerCheck: 5,
            cooldownUntil: futureCooldown,
            cooldownReason: "测试冷却保护",
            lastNotice: "上次检查提示",
          },
          accounts: [
            {
              id: "MP_WXS_0000000001",
              bookId: "MP_WXS_0000000001",
              name: "TestAcc",
              enabled: true,
            },
          ],
          recentRuns: [],
        },
        null,
        2
      ),
      "utf8"
    );

    const child = spawn(
      process.execPath,
      [path.join(isoRoot, "web-server.mjs"), "--port", String(port), "--strict-port"],
      {
        cwd: isoRoot,
        env: { ...process.env, WEREAD_CDP_PORT: "0", MP_ADMIN_CDP_PORT: "0" },
        stdio: ["ignore", "pipe", "pipe"],
        windowsHide: true,
      }
    );
    t.after(() => {
      try {
        child.kill("SIGKILL");
      } catch {}
    });

    const baseUrl = `http://127.0.0.1:${port}`;
    const deadline = Date.now() + 10000;
    let ready = false;
    while (Date.now() < deadline) {
      try {
        const r = await fetch(`${baseUrl}/api/state`, { signal: AbortSignal.timeout(800) });
        if (r.ok) {
          ready = true;
          break;
        }
      } catch {}
      await new Promise((r) => setTimeout(r, 80));
    }
    assert.ok(ready, "Isolated web-server did not become ready");

    // 1. Check /api/state & /api/subscriptions surface cooldownUntil, lastNotice, nextGlobalCheckAt (>= cooldown)
    const stateRes = await fetch(`${baseUrl}/api/state`);
    assert.equal(stateRes.status, 200);
    const st = await stateRes.json();
    assert.equal(st.subscriptionSummary.cooldownUntil, futureCooldown);
    assert.equal(st.subscriptionSummary.cooldownReason, "测试冷却保护");
    assert.equal(st.subscriptionSummary.lastNotice, "上次检查提示");
    assert.ok(Date.parse(st.subscriptionSummary.nextGlobalCheckAt) >= Date.parse(futureCooldown));

    const subsRes = await fetch(`${baseUrl}/api/subscriptions`);
    assert.equal(subsRes.status, 200);
    const subs = await subsRes.json();
    assert.equal(subs.schedulerState.cooldownUntil, futureCooldown);
    assert.equal(subs.schedulerState.lastNotice, "上次检查提示");

    // 2a. Saving ordinary settings while already enabled preserves active cooldown/lastNotice
    const saveCfgRes = await fetch(`${baseUrl}/api/subscriptions/config`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ enabled: true, intervalMinutes: 20 }),
    });
    assert.equal(saveCfgRes.status, 200);
    const saveCfgBody = await saveCfgRes.json();
    assert.equal(saveCfgBody.schedulerState.cooldownUntil, futureCooldown);
    assert.equal(saveCfgBody.schedulerState.lastNotice, "上次检查提示");

    // 2b. Explicit clearCooldown clears cooldown/lastNotice and schedules nextGlobalCheckAt within ±10% jitter of 15 min
    const beforeEnable = Date.now();
    const cfgRes = await fetch(`${baseUrl}/api/subscriptions/config`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ enabled: true, intervalMinutes: 15, clearCooldown: true }),
    });
    assert.equal(cfgRes.status, 200);
    const cfgBody = await cfgRes.json();
    assert.equal(cfgBody.schedulerState.lastNotice, "");
    const nextMs = Date.parse(cfgBody.schedulerState.nextGlobalCheckAt);
    assert.ok(Number.isFinite(nextMs));
    const delta = nextMs - beforeEnable;
    assert.ok(delta >= 15 * 60 * 1000 * 0.89 && delta <= 15 * 60 * 1000 * 1.12, `Unexpected jittered delta=${delta}`);

    // 3. Disabling clears nextGlobalCheckAt
    const disRes = await fetch(`${baseUrl}/api/subscriptions/config`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ enabled: false }),
    });
    assert.equal(disRes.status, 200);
    const disBody = await disRes.json();
    assert.equal(disBody.schedulerState.nextGlobalCheckAt, "");

    // 4. >5MB POST returns 413 JSON { error }
    const oversized = JSON.stringify({ rawText: "x".repeat(5 * 1024 * 1024 + 2048) });
    const bigRes = await fetch(`${baseUrl}/api/parse-inputs`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: oversized,
    });
    assert.equal(bigRes.status, 413);
    const bigJson = await bigRes.json();
    assert.ok(bigJson.error);
  });

  it("web-server.mjs locks /api/weread/login and /api/weread/qr while weread-sync holds lock, keeps /api/mp-admin/search independent, and validates JSON/413 symmetry", async (t) => {
    const isoRoot = await createIsolatedSrcCopy();

    let notifyArticlesEntered;
    const articlesEntered = new Promise((r) => {
      notifyArticlesEntered = r;
    });
    let releaseSync;
    const syncGate = new Promise((r) => {
      releaseSync = r;
    });

    const wereadCdp = await createMockCdpServer({
      kind: "weread",
      onArticles: async ({ offset }) => {
        if (offset === 0) {
          notifyArticlesEntered();
          await Promise.race([syncGate, new Promise((r) => setTimeout(r, 8000))]);
          return {
            ok: true,
            status: 200,
            json: makeWeReadCatalogResponse([{ reviewId: "rev_lock_1", title: "锁测试文章" }]),
            textHead: "",
          };
        }
        return { ok: true, status: 200, json: { reviews: [] }, textHead: "" };
      },
      onContent: async ({ reviewId }) => ({
        ok: true,
        status: 200,
        contentType: "text/html; charset=utf-8",
        text: makeWechatArticleHtml({ title: `锁测试 ${reviewId}` }),
      }),
    });
    t.after(() => wereadCdp.close());

    const mpAdminCdp = await createMockCdpServer({
      kind: "mp-admin",
      onUserProbe: () => ({ ok: true, status: 200, isLogin: false }),
      onSearchBiz: ({ query }) => ({
        ok: true,
        status: 200,
        json: {
          base_resp: { ret: 0, err_msg: "ok" },
          list: [
            {
              fakeid: Buffer.from("0000000001", "utf8").toString("base64"),
              nickname: query || "测试公众号",
              alias: "test_alias",
              round_head_img: "",
              service_type: 1,
            },
          ],
        },
      }),
    });
    t.after(() => mpAdminCdp.close());

    const port = await new Promise((resolve, reject) => {
      const s = net.createServer();
      s.unref();
      s.on("error", reject);
      s.listen(0, "127.0.0.1", () => {
        const p = s.address().port;
        s.close((e) => (e ? reject(e) : resolve(p)));
      });
    });

    const child = spawn(
      process.execPath,
      [path.join(isoRoot, "web-server.mjs"), "--port", String(port), "--strict-port"],
      {
        cwd: isoRoot,
        env: {
          ...process.env,
          WEREAD_CDP_PORT: String(wereadCdp.port),
          MP_ADMIN_CDP_PORT: String(mpAdminCdp.port),
          WEREAD_BROWSER_PATH: process.execPath,
        },
        stdio: ["ignore", "pipe", "pipe"],
        windowsHide: true,
      }
    );
    t.after(() => {
      try {
        releaseSync?.();
        child.kill("SIGKILL");
      } catch {}
    });

    const baseUrl = `http://127.0.0.1:${port}`;
    const deadline = Date.now() + 10000;
    let ready = false;
    while (Date.now() < deadline) {
      try {
        const r = await fetch(`${baseUrl}/api/state`, { signal: AbortSignal.timeout(800) });
        if (r.ok) {
          ready = true;
          break;
        }
      } catch {}
      await new Promise((r) => setTimeout(r, 80));
    }
    assert.ok(ready, "Isolated web-server did not become ready");

    // 1. Start slow weread-sync holding activeWereadTask
    const startRes = await fetch(`${baseUrl}/api/run/weread-sync`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ rawText: "MP_WXS_0000000001", maxPages: 1, delaySec: 0 }),
    });
    assert.equal(startRes.status, 202);
    const { jobId } = await startRes.json();

    await Promise.race([
      articlesEntered,
      new Promise((_, rej) => setTimeout(() => rej(new Error("weread-sync did not reach onArticles")), 8000)),
    ]);

    // 2. While activeWereadTask is held: /api/weread/login, /api/weread/qr, and /api/subscriptions/add return 409; /api/mp-admin/search succeeds on 9224
    const loginLocked = await fetch(`${baseUrl}/api/weread/login`, { method: "POST" });
    assert.equal(loginLocked.status, 409);
    const loginLockedBody = await loginLocked.json();
    assert.equal(loginLockedBody.activeTask?.kind, "weread-sync");

    const qrLocked = await fetch(`${baseUrl}/api/weread/qr`);
    assert.equal(qrLocked.status, 409);
    const qrLockedBody = await qrLocked.json();
    assert.equal(qrLockedBody.activeTask?.kind, "weread-sync");

    const subAddLocked = await fetch(`${baseUrl}/api/subscriptions/add`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ rawText: "MP_WXS_0000000001" }),
    });
    assert.equal(subAddLocked.status, 409);
    const subAddLockedBody = await subAddLocked.json();
    assert.equal(subAddLockedBody.activeTask?.kind, "weread-sync");

    const mpSearchRes = await fetch(`${baseUrl}/api/mp-admin/search`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ query: "独立测试公众号" }),
    });
    assert.equal(mpSearchRes.status, 200);
    const mpSearchBody = await mpSearchRes.json();
    assert.equal(mpSearchBody.ok, true);
    assert.equal(mpSearchBody.accounts?.[0]?.bookId, "MP_WXS_0000000001");

    // 3. Release weread-sync and wait for job completion
    releaseSync();
    let finalSnap = null;
    const jobDeadline = Date.now() + 10000;
    while (Date.now() < jobDeadline) {
      const snapRes = await fetch(`${baseUrl}/api/jobs/${jobId}`);
      finalSnap = await snapRes.json();
      if (finalSnap.status !== "running") break;
      await new Promise((r) => setTimeout(r, 50));
    }
    assert.equal(finalSnap?.status, "done");

    // 4. After release, /api/subscriptions/add (including 400 validation), /api/weread/login, and /api/weread/qr succeed and release their lock cleanly
    const subAddEmpty = await fetch(`${baseUrl}/api/subscriptions/add`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({}),
    });
    assert.equal(subAddEmpty.status, 400);

    const subAddFree = await fetch(`${baseUrl}/api/subscriptions/add`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ rawText: "MP_WXS_0000000002" }),
    });
    assert.equal(subAddFree.status, 200);
    const subAddFreeBody = await subAddFree.json();
    assert.equal(subAddFreeBody.added?.length, 1);
    assert.equal(subAddFreeBody.added?.[0]?.bookId, "MP_WXS_0000000002");

    const loginFree = await fetch(`${baseUrl}/api/weread/login`, { method: "POST" });
    assert.equal(loginFree.status, 200);
    const loginFreeBody = await loginFree.json();
    assert.equal(loginFreeBody.loggedIn, true);

    const qrFree = await fetch(`${baseUrl}/api/weread/qr`);
    assert.equal(qrFree.status, 200);
    const qrFreeBody = await qrFree.json();
    assert.equal(qrFreeBody.loggedIn, true);

    const statusFree = await fetch(`${baseUrl}/api/weread/status?probe=1`);
    assert.equal(statusFree.status, 200);
    const statusFreeBody = await statusFree.json();
    assert.equal(statusFreeBody.loggedIn, true);

    // 5. Malformed JSON returns 400 (JSON-RPC -32700 on /mcp; 400 { error } on REST)
    const mcpBad = await fetch(`${baseUrl}/mcp`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: "{bad_json",
    });
    assert.equal(mcpBad.status, 400);
    assert.deepEqual(await mcpBad.json(), {
      jsonrpc: "2.0",
      id: null,
      error: { code: -32700, message: "Parse error" },
    });

    const restBad = await fetch(`${baseUrl}/api/parse-inputs`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: "{bad_json",
    });
    assert.equal(restBad.status, 400);
    const restBadBody = await restBad.json();
    assert.ok(restBadBody.error);

    // 6. >5MB POST returns 413 with Connection: close header
    const oversizedPayload = JSON.stringify({ rawText: "x".repeat(5 * 1024 * 1024 + 2048) });
    const raw413 = await new Promise((resolve, reject) => {
      const req = http.request(
        `${baseUrl}/mcp`,
        {
          method: "POST",
          headers: {
            "Content-Type": "application/json",
            "Content-Length": Buffer.byteLength(oversizedPayload),
          },
        },
        (res) => {
          const chunks = [];
          res.on("data", (c) => chunks.push(c));
          res.on("end", () => {
            resolve({
              statusCode: res.statusCode,
              headers: res.headers,
              body: JSON.parse(Buffer.concat(chunks).toString("utf8")),
            });
          });
        }
      );
      req.on("error", reject);
      req.end(oversizedPayload);
    });
    assert.equal(raw413.statusCode, 413);
    assert.equal(String(raw413.headers.connection || "").toLowerCase(), "close");
    assert.ok(raw413.body.error);
  });
});

describe("F11: CLI sub-watch & MCP HTTP Server Hardening", () => {
  it("computeWatchDelayMs applies ±10% jitter and enforces >= 5 minute floor", () => {
    assert.equal(computeWatchDelayMs(1, () => 0), 5 * 60 * 1000 * 0.9);
    assert.equal(computeWatchDelayMs(60, () => 0), 54 * 60 * 1000);
    assert.equal(computeWatchDelayMs(60, () => 0.5), 60 * 60 * 1000);
    assert.equal(computeWatchDelayMs(60, () => 1), 66 * 60 * 1000);
  });

  it("runSubWatchLoop preserves existing -2041 cooldown on startup without --force", async () => {
    const logs = [];
    let updateCalled = false;
    let checkCalled = false;
    const futureIso = new Date(Date.now() + 30 * 60 * 1000).toISOString();

    const out = await runSubWatchLoop({
      intervalMinutes: 30,
      force: false,
      loadSubscriptionsFn: async () => ({
        scheduler: {
          enabled: false,
          cooldownUntil: futureIso,
          cooldownReason: "触发 -2041 安全校验",
        },
      }),
      updateSubscriptionConfigFn: async () => {
        updateCalled = true;
      },
      runSubscriptionsCheckFn: async () => {
        checkCalled = true;
        return {};
      },
      logFn: (m) => logs.push(m),
    });

    assert.equal(out.stoppedReason, "cooldown_paused");
    assert.equal(updateCalled, false);
    assert.equal(checkCalled, false);
    assert.ok(logs.some((l) => l.includes("暂停状态")));
  });

  it("runSubWatchLoop catches exceptions with exponential backoff, stops cleanly on verifyRequired, and handles needsLogin/cooldown", async () => {
    const logs = [];
    const errs = [];
    const sleeps = [];
    let step = 0;

    const out = await runSubWatchLoop({
      intervalMinutes: 10,
      maxIterations: 10,
      randomFn: () => 0.5, // neutral jitter = 1.0x
      loadSubscriptionsFn: async () => ({ scheduler: { enabled: true, cooldownUntil: "" } }),
      updateSubscriptionConfigFn: async () => ({}),
      runSubscriptionsCheckFn: async () => {
        step++;
        if (step === 1) throw new Error("transient_cdp_fault");
        if (step === 2) return { needsLogin: true, accountsChecked: 0, totalNewArticles: 0 };
        if (step === 3) {
          return {
            skippedCooldown: true,
            cooldownUntil: new Date(Date.now() + 5000).toISOString(),
            stopReason: "冷却中",
          };
        }
        return {
          verifyRequired: true,
          schedulerPaused: true,
          stopErrorKind: "verify_required",
          stopReason: "-2041 安全校验",
        };
      },
      sleepFn: async (ms) => {
        sleeps.push(ms);
      },
      logFn: (m) => logs.push(m),
      errFn: (m) => errs.push(m),
    });

    assert.equal(step, 4);
    assert.equal(out.stoppedReason, "verify_required");
    assert.equal(errs.length, 1);
    assert.match(errs[0], /transient_cdp_fault/);
    assert.equal(sleeps[0], 30000);
    assert.equal(sleeps[1], 15 * 60 * 1000);
    assert.ok(sleeps[2] >= 10 * 60 * 1000);
    assert.ok(logs.some((l) => /-2041|安全校验|暂停/.test(l)));
  });

  it("runSubWatchLoop aborts cleanly when AbortSignal fires", async () => {
    const ac = new AbortController();
    let checkCalls = 0;
    const out = await runSubWatchLoop({
      intervalMinutes: 15,
      signal: ac.signal,
      loadSubscriptionsFn: async () => ({ scheduler: { enabled: true, cooldownUntil: "" } }),
      updateSubscriptionConfigFn: async () => ({}),
      runSubscriptionsCheckFn: async () => {
        checkCalls++;
        return { accountsChecked: 1, totalNewArticles: 0 };
      },
      sleepFn: async (_ms, sig) => {
        ac.abort();
        if (sig?.aborted) return;
      },
      logFn: () => {},
    });
    assert.equal(checkCalls, 1);
    assert.equal(out.stoppedReason, "aborted");
  });

  it("mcp-server.mjs enforces 5MB POST body limit (413), returns 400 on invalid JSON, and stays healthy", async (t) => {
    const server = startHttpServer({ host: "127.0.0.1", port: 0 });
    t.after(() => {
      try {
        server.closeAllConnections?.();
      } catch {}
      return new Promise((resolve) => server.close(resolve));
    });
    await new Promise((resolve) => {
      if (server.listening) resolve();
      else server.once("listening", resolve);
    });
    const baseUrl = `http://127.0.0.1:${server.address().port}`;

    const health1 = await fetch(`${baseUrl}/health`);
    assert.equal(health1.status, 200);

    const badJson = await fetch(`${baseUrl}/mcp`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: "{not-json",
    });
    assert.equal(badJson.status, 400);

    const initRes = await fetch(`${baseUrl}/mcp`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "initialize", params: {} }),
    });
    assert.equal(initRes.status, 200);
    assert.ok(initRes.headers.get("mcp-session-id"));

    const oversized = JSON.stringify({
      jsonrpc: "2.0",
      id: 2,
      method: "ping",
      params: { pad: "a".repeat(MAX_MCP_BODY_BYTES + 1024) },
    });
    const tooLargeRes = await fetch(`${baseUrl}/mcp`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: oversized,
    });
    assert.equal(tooLargeRes.status, 413);
    const errBody = await tooLargeRes.json();
    assert.ok(errBody.error);

    const health2 = await fetch(`${baseUrl}/health`);
    assert.equal(health2.status, 200);
  });
});

describe("F12: Web UI SSE Resilience, Re-Attach, Notice Banner, Status Badges & package.json", () => {
  it("watchJob survives transient SSE drop while job is running, deduplicates replayed events, and finishes via snapshot", async (t) => {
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
      emit(type, payload) {
        for (const fn of this.listeners.get(type) || []) {
          fn({ data: JSON.stringify(payload) });
        }
      }
      close() {
        this.closed = true;
      }
    }

    let jobStatusCalls = 0;
    let currentSnapshot = { id: "job123", kind: "weread-sync", status: "running", progress: { index: 1, total: 2 } };
    const ctx = await loadAppJsInVm({
      EventSourceClass: MockEventSource,
      fetchImpl: async (url) => {
        if (url === "/api/state") {
          return {
            ok: true,
            status: 200,
            json: async () => ({
              outputDir: "out",
              archivedCount: 0,
              accounts: [],
              mcpEnabled: true,
              mcpUrl: "http://127.0.0.1:4546/mcp",
              localDirSuggestions: [],
              savedWeReadAccounts: [],
              subscriptionSummary: { total: 0, enabledCount: 0, autoEnabled: false, intervalMinutes: 60 },
            }),
          };
        }
        if (url === "/api/jobs/job123") {
          jobStatusCalls++;
          return { ok: true, status: 200, json: async () => currentSnapshot };
        }
        return { ok: true, status: 200, json: async () => ({}) };
      },
    });
    t.after(() => ctx.cleanup());

    ctx.sandbox.watchJob("job123");
    assert.equal(instances.length, 1);
    assert.equal(ctx.state.activeJobId, "job123");

    // Emit initial log frame
    instances[0].emit("log", { data: { message: "第一条日志", level: "info" } });
    const countAfterFirst = ctx.getEl("logConsole").children.length;

    // Simulate transient SSE drop while backend job is still running
    instances[0].onerror();
    await new Promise((r) => setTimeout(r, 20));

    assert.equal(jobStatusCalls, 1);
    assert.equal(ctx.state.activeJobId, "job123", "Running UI must stay active while job status is running");
    assert.equal(ctx.getEl("progressText").textContent, "1/2");

    // Wait for 1500ms reconnect timer to attach second EventSource
    await new Promise((r) => setTimeout(r, 1600));
    assert.equal(instances.length, 2);

    // Replay frame #1 (must be deduplicated) and send frame #2
    instances[1].emit("log", { data: { message: "第一条日志", level: "info" } });
    assert.equal(ctx.getEl("logConsole").children.length, countAfterFirst, "Replayed SSE log must be deduplicated");
    instances[1].emit("log", { data: { message: "第二条日志", level: "ok" } });
    assert.equal(ctx.getEl("logConsole").children.length, countAfterFirst + 1);

    // Now simulate SSE drop after backend already transitioned to done
    currentSnapshot = {
      id: "job123",
      kind: "weread-sync",
      status: "done",
      result: { totalInputs: 2, saved: 2, updated: 0, skipped: 0, filteredOut: 0, errors: 0 },
    };
    instances[1].onerror();
    await new Promise((r) => setTimeout(r, 30));

    assert.equal(ctx.state.activeJobId, null, "Snapshot done must finalize running UI");
    assert.equal(ctx.state.terminalHandledJobId, "job123");
  });

  it("watchJob handles 404 snapshot, error_event table refresh, and refreshState activeJobId auto-reattach", async (t) => {
    const instances = [];
    class MockEventSource {
      constructor(url) {
        this.url = url;
        this.listeners = new Map();
        this.onerror = null;
        instances.push(this);
      }
      addEventListener(type, fn) {
        if (!this.listeners.has(type)) this.listeners.set(type, []);
        this.listeners.get(type).push(fn);
      }
      emit(type, payload) {
        for (const fn of this.listeners.get(type) || []) {
          fn({ data: JSON.stringify(payload) });
        }
      }
      close() {}
    }

    let stateActiveJobId = "auto_job_1";
    let subsLoads = 0;
    const ctx = await loadAppJsInVm({
      EventSourceClass: MockEventSource,
      fetchImpl: async (url) => {
        if (url === "/api/state") {
          return {
            ok: true,
            status: 200,
            json: async () => ({
              outputDir: "out",
              archivedCount: 0,
              accounts: [],
              mcpEnabled: false,
              activeJobId: stateActiveJobId,
              subscriptionSummary: { total: 1, enabledCount: 1, autoEnabled: true, intervalMinutes: 60 },
            }),
          };
        }
        if (url === "/api/subscriptions") {
          subsLoads++;
          return {
            ok: true,
            status: 200,
            json: async () => ({
              scheduler: { enabled: true, intervalMinutes: 60, lastNotice: "调度警告测试" },
              schedulerState: { running: false, nextRunAt: "" },
              accounts: [
                {
                  bookId: "MP_WXS_0000000001",
                  name: "AccountA",
                  enabled: true,
                  lastStatus: "error",
                  lastError: "CDP 指令超时：Runtime.evaluate",
                  totalSynced: 2,
                },
                {
                  bookId: "MP_WXS_0000000002",
                  name: "AccountB",
                  enabled: true,
                  lastStatus: "cooldown",
                  lastError: "",
                  totalSynced: 1,
                },
              ],
            }),
          };
        }
        if (url === "/api/jobs/auto_job_1") {
          return { ok: false, status: 404, json: async () => ({ error: "not found" }) };
        }
        return { ok: true, status: 200, json: async () => ({}) };
      },
    });
    t.after(() => ctx.cleanup());

    // Initial refreshState auto-attached watchJob("auto_job_1")
    assert.equal(ctx.state.activeJobId, "auto_job_1");
    assert.equal(instances.length, 1);

    // 404 snapshot cleanup
    stateActiveJobId = null;
    instances[0].onerror();
    await new Promise((r) => setTimeout(r, 30));
    assert.equal(ctx.state.activeJobId, null);

    // error_event refreshes state and subscriptions table when on subs tab
    ctx.state.activeTab = "subs";
    ctx.sandbox.watchJob("err_job_2");
    const subsBefore = subsLoads;
    instances[1].emit("error_event", { data: { message: "模拟失败" } });
    await new Promise((r) => setTimeout(r, 30));
    assert.equal(ctx.state.activeJobId, null);
    assert.ok(subsLoads > subsBefore, "error_event must reload subscriptions table on subs tab");

    // Verify status badges & inline lastError & notice banner
    const pErr = ctx.sandbox.renderStatusBadge("error", 0);
    assert.equal(pErr.className, "sub-status-pill sub-st-err");
    assert.equal(pErr.textContent, "检查出错");

    const pCool = ctx.sandbox.renderStatusBadge("cooldown", 0);
    assert.equal(pCool.className, "sub-status-pill sub-st-cool");
    assert.equal(pCool.textContent, "冷却跳过中");

    const pRate = ctx.sandbox.renderStatusBadge("rate_limited", 0);
    assert.equal(pRate.className, "sub-status-pill sub-st-warn");
    assert.equal(pRate.textContent, "频控冷却中");

    assert.equal(ctx.getEl("subNoticeText").textContent, "调度警告测试");
    assert.equal(ctx.getEl("subNoticeBanner").classList.contains("hidden"), false);

    // Verify inline .sub-last-error was rendered for AccountA
    const tbody = ctx.getEl("subsTableBody");
    const row0 = tbody.children[0];
    const tdStatus = row0.children[4];
    const inlineErr = tdStatus.children.find((c) => c.className === "sub-last-error");
    assert.ok(inlineErr, "Expected inline .sub-last-error element for AccountA");
    assert.equal(inlineErr.textContent, "CDP 指令超时：Runtime.evaluate");
    assert.equal(inlineErr.title, "CDP 指令超时：Runtime.evaluate");

    // Verify notice banner clears when lastNotice is empty
    ctx.sandbox.renderSubscriptionSummary({
      total: 1,
      enabledCount: 1,
      autoEnabled: true,
      intervalMinutes: 60,
      lastNotice: "",
      cooldownUntil: new Date(Date.now() + 600000).toISOString(),
      cooldownReason: "测试冷却",
    });
    assert.equal(ctx.getEl("subNoticeBanner").classList.contains("hidden"), true);
    assert.match(ctx.getEl("subNextRunInfo").textContent, /冷却保护至/);
  });

  it("package.json has zero dependencies and defines node --test script", async () => {
    const pkg = JSON.parse(await fs.readFile(path.join(PROJECT_ROOT, "package.json"), "utf8"));
    assert.equal(pkg.dependencies, undefined);
    assert.equal(pkg.devDependencies, undefined);
    assert.ok(typeof pkg.scripts?.test === "string" && pkg.scripts.test.includes("node --test"));
  });

  it("watchJob deduplicates rapid triple es.onerror into a single snapshot fetch and single open EventSource", async (t) => {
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

    let jobSnapCalls = 0;
    const ctx = await loadAppJsInVm({
      EventSourceClass: MockEventSource,
      fetchImpl: async (url) => {
        if (url === "/api/state") {
          return {
            ok: true,
            status: 200,
            json: async () => ({
              outputDir: "out",
              archivedCount: 0,
              accounts: [],
              mcpEnabled: true,
              subscriptionSummary: { total: 0, enabledCount: 0, autoEnabled: false, intervalMinutes: 60 },
            }),
          };
        }
        if (url === "/api/jobs/race_job") {
          jobSnapCalls++;
          await new Promise((r) => setTimeout(r, 40));
          return {
            ok: true,
            status: 200,
            json: async () => ({
              id: "race_job",
              kind: "weread-sync",
              status: "running",
              progress: { index: 1, total: 3 },
            }),
          };
        }
        return { ok: true, status: 200, json: async () => ({}) };
      },
    });
    t.after(() => ctx.cleanup());

    ctx.sandbox.watchJob("race_job");
    assert.equal(instances.length, 1);

    // Fire 3 synchronous onerror bursts on the same EventSource
    instances[0].onerror();
    instances[0].onerror();
    instances[0].onerror();

    await new Promise((r) => setTimeout(r, 60));
    assert.equal(jobSnapCalls, 1, "Rapid triple es.onerror must trigger only 1 snapshot fetch");
    assert.equal(instances[0].closed, true);

    await new Promise((r) => setTimeout(r, 1650));
    assert.equal(instances.length, 2, "Exactly 1 reconnect EventSource must be created");
    assert.equal(instances.filter((es) => !es.closed).length, 1, "Only 1 EventSource must remain open");
    assert.equal(ctx.state.activeJobId, "race_job");
  });

  it("watchJob isolates stale watch responses and closed EventSource events when switching jobs", async (t) => {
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
      emit(type, payload) {
        for (const fn of this.listeners.get(type) || []) {
          fn({ data: JSON.stringify(payload) });
        }
      }
      close() {
        this.closed = true;
      }
    }

    const ctx = await loadAppJsInVm({
      EventSourceClass: MockEventSource,
      fetchImpl: async (url) => {
        if (url === "/api/state") {
          return {
            ok: true,
            status: 200,
            json: async () => ({
              outputDir: "out",
              archivedCount: 0,
              accounts: [],
              mcpEnabled: true,
              subscriptionSummary: { total: 0, enabledCount: 0, autoEnabled: false, intervalMinutes: 60 },
            }),
          };
        }
        if (url === "/api/jobs/job_old") {
          await new Promise((r) => setTimeout(r, 60));
          return { ok: false, status: 404, json: async () => ({ error: "not found" }) };
        }
        return { ok: true, status: 200, json: async () => ({}) };
      },
    });
    t.after(() => ctx.cleanup());

    ctx.sandbox.watchJob("job_old");
    assert.equal(instances.length, 1);
    instances[0].onerror();

    await new Promise((r) => setTimeout(r, 10));
    ctx.sandbox.watchJob("job_new");
    assert.equal(instances.length, 2);
    assert.equal(instances[0].closed, true);

    const logCountBefore = ctx.getEl("logConsole").children.length;
    instances[0].emit("log", { data: { message: "陈旧事件不应写入", level: "info" } });
    instances[0].emit("done", { data: { kind: "inspect", urls: [], articleCount: 0 } });

    await new Promise((r) => setTimeout(r, 80));
    assert.equal(ctx.state.activeJobId, "job_new", "Stale 404 from job_old must not clobber job_new");
    assert.equal(ctx.state.activeEventSource, instances[1]);
    assert.equal(instances[1].closed, false);
    assert.equal(ctx.getEl("logConsole").children.length, logCountBefore);
  });

  it("table error fallbacks escape XSS payloads via textContent across archive, subscriptions, and push config", async (t) => {
    const xssPayload = "<img src=x onerror=alert(1)><script>window.__xss=1</script>";
    const ctx = await loadAppJsInVm({
      fetchImpl: async (url) => {
        if (url === "/api/state") {
          return {
            ok: true,
            status: 200,
            json: async () => ({
              outputDir: "out",
              archivedCount: 0,
              accounts: [],
              mcpEnabled: true,
              subscriptionSummary: { total: 0, enabledCount: 0, autoEnabled: false, intervalMinutes: 60 },
            }),
          };
        }
        if (url.startsWith("/api/articles") || url === "/api/subscriptions" || url === "/api/push/config") {
          throw new Error(xssPayload);
        }
        return { ok: true, status: 200, json: async () => ({}) };
      },
    });
    t.after(() => ctx.cleanup());

    await ctx.sandbox.loadArchiveTable();
    await ctx.sandbox.loadSubscriptionsTable();
    await ctx.sandbox.loadPushConfigTable();

    for (const [id, expectedColspan] of [
      ["archiveTableBody", "6"],
      ["subsTableBody", "6"],
      ["pushTableBody", "5"],
    ]) {
      const tbody = ctx.getEl(id);
      assert.equal(tbody.innerHTML, "", `${id} must not use unsafe innerHTML interpolation`);
      assert.equal(tbody.children.length, 1);
      const td = tbody.children[0].children[0];
      assert.equal(td.getAttribute("colspan"), expectedColspan);
      assert.ok(td.textContent.includes(xssPayload), `${id} error cell must safely preserve textContent`);
    }
  });
});
