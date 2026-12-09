#!/usr/bin/env node
/**
 * Local Web UI + SSE Progress Stream + Live Toggleable MCP Server
 * Zero external dependencies. Binds strictly to 127.0.0.1.
 */
import crypto from "node:crypto";
import { spawn } from "node:child_process";
import fs from "node:fs/promises";
import http from "node:http";
import path from "node:path";
import { fileURLToPath } from "node:url";
import {
  DEFAULT_OUTPUT_DIR,
  batchFetchInputs,
  checkWeReadInputsCooldownPreflight,
  cleanLocalDirectory,
  exportArticlesCsv,
  exportArticlesJsonl,
  inspectInputs,
  inspectWeReadAccounts,
  searchCleanedIndex,
  syncWeReadAccounts,
} from "./src/pipeline.mjs";
import { SERVER_INFO, handleJsonRpcMessage } from "./src/mcp-core.mjs";
import {
  DEFAULT_DAILY_WEREAD_LIMIT,
  ERROR_KINDS,
  WEREAD_CDP_PORT,
  WEREAD_PROFILE_DIR,
  getDailyWeReadQuota,
  getRuntimeLockTargetPath,
  getWeReadStatus,
  inspectCrossProcessLock,
  loadSavedWeReadAccounts,
  openWeReadLoginWindow,
  refreshWeReadLoginQr,
  saveWeReadAccount,
  tryAcquireCrossProcessLock,
} from "./src/weread-cdp.mjs";
import {
  getMpAdminStatus,
  openMpAdminLoginWindow,
  refreshMpAdminLoginQr,
  searchMpAdminAccountsByName,
} from "./src/mp-admin-cdp.mjs";
import {
  addSubscriptions,
  isExternalWeReadCircuitBreak,
  loadSubscriptions,
  readActiveWeReadBreaker,
  readWeReadAccountProbeBreaker,
  recordExternalWeReadCircuitBreak,
  removeSubscriptionAccount,
  runSubscriptionsCheck,
  updateSubscriptionAccount,
  updateSubscriptionConfig,
} from "./src/subscriptions.mjs";
import {
  CHANNEL_TYPES,
  checkAndRunScheduledDailyDigest,
  getPushSummary,
  loadPushConfig,
  maskTargetHint,
  removePushChannel,
  runDailyDigestPush,
  sendTestPush,
  togglePushChannel,
  updatePushSettings,
  upsertPushChannel,
} from "./src/notifier.mjs";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const PUBLIC_DIR = path.join(__dirname, "public");
const DEFAULT_LOCAL_DOWNLOAD_DIR = path.resolve(__dirname, "..", "下载");

const MIME_TYPES = {
  ".html": "text/html; charset=utf-8",
  ".css": "text/css; charset=utf-8",
  ".js": "application/javascript; charset=utf-8",
  ".mjs": "application/javascript; charset=utf-8",
  ".json": "application/json; charset=utf-8",
  ".svg": "image/svg+xml",
  ".png": "image/png",
  ".ico": "image/x-icon",
};

const args = process.argv.slice(2);
const portIdx = args.indexOf("--port");
const REQUESTED_PORT = portIdx >= 0 && args[portIdx + 1] ? Number(args[portIdx + 1]) : 4546;
const AUTO_OPEN = args.includes("--open");
const STRICT_PORT = args.includes("--strict-port");
let PORT = REQUESTED_PORT;
const HOST = "127.0.0.1";

function openUrlInDefaultBrowser(targetUrl) {
  try {
    if (process.platform === "win32") {
      const child = spawn("cmd.exe", ["/c", "start", "", targetUrl], { detached: true, stdio: "ignore" });
      child.unref();
    } else if (process.platform === "darwin") {
      const child = spawn("open", [targetUrl], { detached: true, stdio: "ignore" });
      child.unref();
    } else {
      const child = spawn("xdg-open", [targetUrl], { detached: true, stdio: "ignore" });
      child.unref();
    }
  } catch {}
}

let mcpEnabled = true;
const mcpSessions = new Set();
const jobs = new Map();
let activeWereadTask = null; // { kind, jobId, trigger, startedAt }
const activeAbortControllers = new Set();
const activePushAbortControllers = new Set();
const activeJobPromises = new Set();
const activeMcpPromises = new Set();
const mcpInflightBySession = new Map();
let dailyDigestTimer = null;
let autoOpenTimer = null;
let shuttingDown = false;
let schedulerTimerGen = 0;

function trackJobPromise(promise) {
  activeJobPromises.add(promise);
  promise
    .finally(() => {
      activeJobPromises.delete(promise);
    })
    .catch(() => {});
  return promise;
}

function trackMcpPromise(promise) {
  activeMcpPromises.add(promise);
  promise
    .finally(() => {
      activeMcpPromises.delete(promise);
    })
    .catch(() => {});
  return promise;
}

// Background multi-account subscription auto-sync scheduler state
const schedulerRuntime = {
  timer: null,
  running: false,
  activeJobId: null,
  nextRunAt: "",
  lastScheduledNotice: "",
};

function isWereadTaskActive() {
  return Boolean(activeWereadTask);
}

function getRunningJob() {
  for (const j of jobs.values()) {
    if (j.status === "running") return j;
  }
  return null;
}

function hasRunningJob() {
  return Boolean(getRunningJob());
}

const WEREAD_TASK_LOCK_TARGET = getRuntimeLockTargetPath({
  kind: "weread-task",
  port: WEREAD_CDP_PORT,
  profileDir: WEREAD_PROFILE_DIR,
});

async function tryAcquireWereadLock({ kind, jobId = null, trigger = "manual" }) {
  if (activeWereadTask) {
    return { ok: false, activeTask: { ...activeWereadTask } };
  }
  const token = {
    kind: kind || "weread",
    jobId,
    trigger,
    pid: process.pid,
    startedAt: new Date().toISOString(),
  };
  activeWereadTask = token;
  try {
    const osLock = await tryAcquireCrossProcessLock(WEREAD_TASK_LOCK_TARGET, {
      kind: token.kind,
      jobId: token.jobId,
      trigger: token.trigger,
      startedAt: token.startedAt,
    });
    if (!osLock.ok) {
      if (activeWereadTask === token) {
        activeWereadTask = null;
      }
      return { ok: false, activeTask: osLock.activeTask };
    }
    token._osRelease = osLock.release;
    return { ok: true, token };
  } catch (err) {
    if (activeWereadTask === token) {
      activeWereadTask = null;
    }
    throw err;
  }
}

async function releaseWereadLock(token) {
  if (!token) return;
  try {
    if (typeof token._osRelease === "function") {
      await token._osRelease();
    }
  } finally {
    if (activeWereadTask === token) {
      activeWereadTask = null;
    }
  }
}

function sendTaskConflict(res, activeTask) {
  sendJson(res, 409, {
    error: `已有微信读书/CDP 任务正在执行（${activeTask?.kind || "unknown"}），请稍候完成或中止后再试`,
    activeTask,
  });
}

// The workbench needs login state and QR feedback, but session identifiers stay in CDP.
function loginStatusForWeb(status) {
  const { profileDir, accountName, token, vid, userName, ...visible } = status;
  return visible;
}

function attachClientAbortController(res, { trackInActiveAbortControllers = true } = {}) {
  const ac = new AbortController();
  if (trackInActiveAbortControllers) {
    activeAbortControllers.add(ac);
  }
  const onResClose = () => {
    if (!res.writableFinished && !ac.signal.aborted) {
      ac.abort(new Error("client_closed"));
    }
  };
  res.on("close", onResClose);
  if ((res.destroyed || res.closed) && !res.writableFinished && !ac.signal.aborted) {
    ac.abort(new Error("client_closed"));
  }
  const cleanup = () => {
    res.off("close", onResClose);
    if (trackInActiveAbortControllers) {
      activeAbortControllers.delete(ac);
    }
  };
  return { ac, cleanup };
}

async function persistWeReadProbeBreakerIfNeeded(probeResult) {
  if (
    !probeResult ||
    !(probeResult.verifyRequired || (probeResult.rateLimited && !probeResult.softRateLimit))
  ) {
    return null;
  }
  const paused = await recordExternalWeReadCircuitBreak(
    {
      verifyRequired: Boolean(probeResult.verifyRequired),
      rateLimited: Boolean(probeResult.rateLimited),
      softRateLimit: Boolean(probeResult.softRateLimit),
      stopErrorKind:
        probeResult.errorKind ||
        (probeResult.verifyRequired ? ERROR_KINDS.VERIFY_REQUIRED : ERROR_KINDS.RATE_LIMIT),
      stopReason: probeResult.errMsg || probeResult.transientError || "",
    },
    { outputDir: DEFAULT_OUTPUT_DIR }
  ).catch(() => null);
  if (paused?.scheduler?.lastNotice) {
    schedulerRuntime.lastScheduledNotice = paused.scheduler.lastNotice;
  }
  if (!shuttingDown) {
    await rescheduleSubscriptionTimer({ preserveExisting: false });
  }
  return paused;
}

async function rescheduleSubscriptionTimer({ preserveExisting = true } = {}) {
  const gen = ++schedulerTimerGen;
  if (schedulerRuntime.timer) {
    clearTimeout(schedulerRuntime.timer);
    schedulerRuntime.timer = null;
  }
  schedulerRuntime.nextRunAt = "";
  if (shuttingDown) return;

  try {
    const data = await loadSubscriptions({ outputDir: DEFAULT_OUTPUT_DIR });
    if (gen !== schedulerTimerGen || shuttingDown) return;
    const enabledAccounts = data.accounts.filter((a) => a.enabled);
    if (!data.scheduler.enabled || enabledAccounts.length === 0) {
      if (data.scheduler.nextGlobalCheckAt) {
        await updateSubscriptionConfig({ nextGlobalCheckAt: "" }, { outputDir: DEFAULT_OUTPUT_DIR }).catch(() => {});
      }
      return;
    }

    const now = Date.now();
    const baseMs = Math.max(5, Number(data.scheduler.intervalMinutes) || 60) * 60 * 1000;
    const jitterFactor = 0.9 + Math.random() * 0.2;
    const jitteredMs = Math.round(baseMs * jitterFactor);

    const lastMs = Date.parse(data.scheduler.lastGlobalCheckAt || "");
    const existingNextMs = Date.parse(data.scheduler.nextGlobalCheckAt || "");
    const cooldownMs = Date.parse(data.scheduler.cooldownUntil || "");

    let targetMs;
    if (
      preserveExisting &&
      Number.isFinite(existingNextMs) &&
      existingNextMs > now &&
      existingNextMs <= (Number.isFinite(lastMs) ? lastMs : now) + baseMs * 1.15
    ) {
      targetMs = existingNextMs;
    } else if (Number.isFinite(lastMs)) {
      const candidate = lastMs + jitteredMs;
      targetMs = candidate > now ? candidate : now + 10000 + Math.floor(Math.random() * 10000);
    } else {
      targetMs = now + jitteredMs;
    }

    if (Number.isFinite(cooldownMs) && cooldownMs > targetMs) {
      targetMs = cooldownMs + Math.floor(Math.random() * 15000);
    }

    if (gen !== schedulerTimerGen || shuttingDown) return;

    const nextIso = new Date(targetMs).toISOString();
    schedulerRuntime.nextRunAt = nextIso;
    if (data.scheduler.nextGlobalCheckAt !== nextIso) {
      await updateSubscriptionConfig({ nextGlobalCheckAt: nextIso }, { outputDir: DEFAULT_OUTPUT_DIR }).catch(() => {});
    }

    if (gen !== schedulerTimerGen || shuttingDown) return;

    const delayMs = Math.min(2147483647, Math.max(1000, targetMs - Date.now()));
    schedulerRuntime.timer = setTimeout(async () => {
      schedulerRuntime.timer = null;
      if (gen !== schedulerTimerGen || shuttingDown) return;
      try {
        const latest = await loadSubscriptions({ outputDir: DEFAULT_OUTPUT_DIR });
        const latestEnabled = latest.accounts.filter((a) => a.enabled);
        if (!latest?.scheduler?.enabled || latestEnabled.length === 0) {
          schedulerRuntime.nextRunAt = "";
          return;
        }
      } catch {
        return;
      }
      if (gen !== schedulerTimerGen || shuttingDown) return;
      await trackJobPromise(runScheduledSubscriptionCheck(gen));
    }, delayMs);
    if (typeof schedulerRuntime.timer.unref === "function") {
      schedulerRuntime.timer.unref();
    }
  } catch (err) {
    console.error("[订阅调度器] 初始化定时任务失败:", err?.message || err);
  }
}

async function runScheduledSubscriptionCheck(expectedGen = schedulerTimerGen) {
  if (shuttingDown || expectedGen !== schedulerTimerGen) return;
  try {
    const latest = await loadSubscriptions({ outputDir: DEFAULT_OUTPUT_DIR });
    if (shuttingDown || expectedGen !== schedulerTimerGen) return;
    if (!latest?.scheduler?.enabled || latest.accounts.filter((a) => a.enabled).length === 0) {
      schedulerRuntime.nextRunAt = "";
      return;
    }
  } catch {
    return;
  }
  if (shuttingDown || expectedGen !== schedulerTimerGen) return;
  if (isWereadTaskActive() || schedulerRuntime.running || hasRunningJob()) {
    schedulerRuntime.lastScheduledNotice = "检测到已有任务正在执行，本次定时检查已顺延至下一周期";
    await rescheduleSubscriptionTimer({ preserveExisting: false });
    return;
  }

  const lock = await tryAcquireWereadLock({ kind: "subscriptions-scheduled", trigger: "scheduled" });
  if (!lock.ok) {
    schedulerRuntime.lastScheduledNotice = "检测到已有任务正在执行，本次定时检查已顺延至下一周期";
    await rescheduleSubscriptionTimer({ preserveExisting: false });
    return;
  }

  schedulerRuntime.running = true;
  const job = createJob("subscriptions-scheduled");
  lock.token.jobId = job.id;
  schedulerRuntime.activeJobId = job.id;

  let summary = null;
  let caughtErr = null;
  try {
    console.log(`[订阅调度器] ${new Date().toLocaleTimeString()} 开始定时检查所有已启用公众号更新...`);
    summary = await runSubscriptionsCheck({
      outputDir: DEFAULT_OUTPUT_DIR,
      trigger: "scheduled",
      signal: job.controller.signal,
      onProgress: (evt) => job.emit("progress", evt),
    });
    schedulerRuntime.lastScheduledNotice =
      summary.lastNotice ||
      (summary.stoppedEarly
        ? `定时检查提前结束：${summary.stopReason}`
        : `定时检查完成（检查 ${summary.accountsChecked} 个公众号，新增 ${summary.totalNewArticles} 篇）`);
    console.log(`[订阅调度器] ${schedulerRuntime.lastScheduledNotice}`);
  } catch (err) {
    caughtErr = err;
    schedulerRuntime.lastScheduledNotice = `定时检查出错：${err?.message || err}`;
    console.error(`[订阅调度器] ${schedulerRuntime.lastScheduledNotice}`);
  } finally {
    schedulerRuntime.running = false;
    schedulerRuntime.activeJobId = null;
    await releaseWereadLock(lock.token);
    if (caughtErr) {
      job.fail(caughtErr);
    } else {
      job.finish(summary);
    }
    if (!shuttingDown) {
      await rescheduleSubscriptionTimer({ preserveExisting: false });
    }
  }
}

async function runDigestPreflightSync(outputDir = DEFAULT_OUTPUT_DIR, { signal = null } = {}) {
  if (shuttingDown || signal?.aborted || isWereadTaskActive() || hasRunningJob() || schedulerRuntime.running) {
    return null;
  }
  const lock = await tryAcquireWereadLock({ kind: "digest-preflight", trigger: "digest_preflight" });
  if (!lock.ok) {
    return null;
  }
  const job = createJob("digest-preflight");
  lock.token.jobId = job.id;
  schedulerRuntime.running = true;
  schedulerRuntime.activeJobId = job.id;

  const onExtAbort = () => {
    try {
      job.controller.abort(signal?.reason || new Error("digest_preflight_aborted"));
    } catch {}
  };
  if (signal) {
    if (signal.aborted) {
      onExtAbort();
    } else {
      signal.addEventListener("abort", onExtAbort, { once: true });
    }
  }

  let summary = null;
  let caughtErr = null;
  try {
    job.emit("log", {
      level: "info",
      message: `任务 ${job.id} 已启动：日报推送前增量拉取订阅公众号新文章...`,
    });
    summary = await runSubscriptionsCheck({
      outputDir,
      trigger: "digest_preflight",
      skipRealtimePush: true,
      signal: job.controller.signal,
      onProgress: (evt) => job.emit("progress", evt),
    });
    if (summary.lastNotice || summary.stoppedEarly) {
      schedulerRuntime.lastScheduledNotice = summary.lastNotice || `日报预检提前结束：${summary.stopReason}`;
    }
    return summary;
  } catch (err) {
    caughtErr = err;
    schedulerRuntime.lastScheduledNotice = `日报预检出错：${err?.message || err}`;
    throw err;
  } finally {
    if (signal) {
      signal.removeEventListener("abort", onExtAbort);
    }
    schedulerRuntime.running = false;
    schedulerRuntime.activeJobId = null;
    await releaseWereadLock(lock.token);
    if (caughtErr) {
      job.fail(caughtErr);
    } else {
      job.finish(summary);
    }
    if (!shuttingDown) {
      await rescheduleSubscriptionTimer({ preserveExisting: false });
    }
  }
}

function sendJson(res, statusCode, payload, extraHeaders = {}) {
  if (res.writableEnded || res.destroyed) return;
  try {
    res.writeHead(statusCode, {
      "Content-Type": "application/json; charset=utf-8",
      "Cache-Control": "no-store",
      ...extraHeaders,
    });
    res.end(JSON.stringify(payload));
  } catch {}
}

async function readJsonBody(req, maxBytes = 5 * 1024 * 1024) {
  const drainTooLarge = async () => {
    await new Promise((resolve) => {
      let done = false;
      const finish = () => {
        if (done) return;
        done = true;
        clearTimeout(timer);
        resolve();
      };
      const timer = setTimeout(finish, 1000);
      timer.unref();
      if (req.complete) {
        finish();
        return;
      }
      req.once("end", finish);
      req.once("close", finish);
      req.once("error", finish);
      req.resume();
    });
    throw Object.assign(new Error("请求体过大（超过 5MB）"), { statusCode: 413 });
  };

  const cl = Number(req.headers["content-length"] || 0);
  if (Number.isFinite(cl) && cl > maxBytes) {
    await drainTooLarge();
  }
  const raw = await new Promise((resolve, reject) => {
    const chunks = [];
    let total = 0;
    let exceeded = false;
    req.on("data", (c) => {
      if (exceeded) return;
      total += c.length;
      if (total > maxBytes) {
        exceeded = true;
        chunks.length = 0;
        drainTooLarge().then(resolve, reject);
        return;
      }
      chunks.push(c);
    });
    req.on("end", () => {
      if (exceeded) return;
      resolve(Buffer.concat(chunks).toString("utf8").trim());
    });
    req.on("error", (err) => {
      if (exceeded) return;
      reject(err);
    });
  });
  if (!raw) return {};
  try {
    return JSON.parse(raw);
  } catch (err) {
    throw Object.assign(new Error(`请求体 JSON 格式错误: ${err?.message || "Parse error"}`), {
      statusCode: 400,
      isJsonParseError: true,
    });
  }
}

function pruneCompletedJobs(maxSize = 30) {
  if (jobs.size <= maxSize) return;
  for (const [k, v] of jobs.entries()) {
    if (jobs.size <= maxSize) break;
    if (v.status !== "running") {
      jobs.delete(k);
    }
  }
}

function createJob(kind) {
  const id = crypto.randomUUID().slice(0, 8);
  const controller = new AbortController();
  activeAbortControllers.add(controller);
  const job = {
    id,
    kind,
    status: "running",
    startedAt: new Date().toISOString(),
    finishedAt: null,
    progress: null,
    controller,
    events: [],
    listeners: new Set(),
    keepaliveTimers: new Set(),
    result: null,
    error: null,
  };
  jobs.set(id, job);

  const emit = (type, data) => {
    if (type === "progress") {
      job.progress = data;
    }
    const evt = { type, data, ts: new Date().toISOString() };
    job.events.push(evt);
    const frame = `event: ${type}\ndata: ${JSON.stringify(evt)}\n\n`;
    for (const res of job.listeners) {
      try {
        res.write(frame);
      } catch {
        job.listeners.delete(res);
      }
    }
  };

  const cleanupJobStream = () => {
    job.finishedAt = new Date().toISOString();
    activeAbortControllers.delete(controller);
    for (const timer of job.keepaliveTimers) {
      clearInterval(timer);
    }
    job.keepaliveTimers.clear();
    for (const res of job.listeners) {
      try {
        res.end();
      } catch {}
    }
    job.listeners.clear();
  };

  job.emit = emit;
  job.finish = (result) => {
    job.status = "done";
    job.result = result;
    emit("done", result);
    cleanupJobStream();
    pruneCompletedJobs(30);
  };
  job.fail = (err) => {
    job.status = "error";
    job.error = String(err?.message || err);
    emit("error_event", { message: job.error });
    cleanupJobStream();
    pruneCompletedJobs(30);
  };

  // Keep memory bounded without ever evicting actively running jobs
  pruneCompletedJobs(30);
  return job;
}

function openDirectoryInOS(dirPath) {
  const resolved = path.resolve(dirPath);
  if (process.platform === "win32") {
    const child = spawn("explorer.exe", [resolved], { detached: true, stdio: "ignore" });
    child.unref();
  } else if (process.platform === "darwin") {
    const child = spawn("open", [resolved], { detached: true, stdio: "ignore" });
    child.unref();
  } else {
    const child = spawn("xdg-open", [resolved], { detached: true, stdio: "ignore" });
    child.unref();
  }
}

async function listCandidateLocalDirs() {
  const candidates = [];
  try {
    const stat = await fs.stat(DEFAULT_LOCAL_DOWNLOAD_DIR);
    if (stat.isDirectory()) {
      candidates.push(DEFAULT_LOCAL_DOWNLOAD_DIR);
      const subs = await fs.readdir(DEFAULT_LOCAL_DOWNLOAD_DIR, { withFileTypes: true });
      for (const s of subs) {
        if (s.isDirectory()) candidates.push(path.join(DEFAULT_LOCAL_DOWNLOAD_DIR, s.name));
      }
    }
  } catch {}
  return candidates;
}

function buildMcpConfig() {
  return {
    streamableHttp: {
      mcpServers: {
        wechatArticleCleaner: {
          type: "streamableHttp",
          url: `http://${HOST}:${PORT}/mcp`,
        },
      },
    },
    stdio: {
      mcpServers: {
        wechatArticleCleaner: {
          command: "node",
          args: [path.join(__dirname, "mcp-server.mjs").replace(/\\/g, "/")],
        },
      },
    },
  };
}

const server = http.createServer(async (req, res) => {
  try {
    const url = new URL(req.url || "/", `http://${HOST}:${PORT}`);
    const pathname = url.pathname;

    // 1. Live toggleable Streamable HTTP MCP Endpoint
    if (pathname === "/mcp") {
      if (!mcpEnabled) {
        sendJson(res, 503, {
          jsonrpc: "2.0",
          id: null,
          error: { code: -32000, message: "MCP 服务当前已在界面中关闭，请勾选「启动MCP」后重试" },
        });
        return;
      }
      if (shuttingDown) {
        sendJson(res, 503, {
          jsonrpc: "2.0",
          id: null,
          error: { code: -32000, message: "服务正在关闭，暂不接受新 MCP 请求" },
        });
        return;
      }
      if (req.method === "DELETE") {
        const sid = req.headers["mcp-session-id"];
        if (sid) {
          const sidStr = String(sid);
          mcpSessions.delete(sidStr);
          const sessMap = mcpInflightBySession.get(sidStr);
          if (sessMap) {
            for (const target of sessMap.values()) {
              if (!target.signal.aborted) {
                target.abort(new Error("mcp_session_closed"));
              }
            }
            mcpInflightBySession.delete(sidStr);
          }
        }
        res.writeHead(204);
        res.end();
        return;
      }
      if (req.method !== "POST") {
        sendJson(res, 405, { error: "Method Not Allowed. Send JSON-RPC POST to /mcp" });
        return;
      }
      let msg;
      try {
        msg = await trackMcpPromise(readJsonBody(req));
      } catch (err) {
        if (err?.isJsonParseError || err?.statusCode === 400) {
          sendJson(res, 400, {
            jsonrpc: "2.0",
            id: null,
            error: { code: -32700, message: "Parse error" },
          });
          return;
        }
        throw err;
      }
      if (shuttingDown) {
        sendJson(res, 503, {
          jsonrpc: "2.0",
          id: msg?.id ?? null,
          error: { code: -32000, message: "服务正在关闭，暂不接受新 MCP 请求" },
        });
        return;
      }
      let sessionId = req.headers["mcp-session-id"] ? String(req.headers["mcp-session-id"]) : "";
      if (msg.method === "initialize" && !sessionId) {
        sessionId = crypto.randomUUID();
        mcpSessions.add(sessionId);
      }
      const sessionKey = sessionId || "";
      const { ac: mcpAc, cleanup: cleanupMcpAc } = attachClientAbortController(res);
      const hasMcpId = msg?.id !== undefined && msg?.id !== null;
      if (hasMcpId) {
        let sessMap = mcpInflightBySession.get(sessionKey);
        if (!sessMap) {
          sessMap = new Map();
          mcpInflightBySession.set(sessionKey, sessMap);
        }
        sessMap.set(msg.id, mcpAc);
      }
      const mcpPromise = trackMcpPromise(
        (async () => {
          try {
            if (mcpAc.signal.aborted || res.destroyed) {
              throw Object.assign(new Error("client_closed"), {
                code: ERROR_KINDS.ABORTED,
                errorKind: ERROR_KINDS.ABORTED,
              });
            }
            return await handleJsonRpcMessage(msg, {
              signal: mcpAc.signal,
              onCancelRequest: (reqId, reason) => {
                const target = mcpInflightBySession.get(sessionKey)?.get(reqId);
                if (target && !target.signal.aborted) {
                  target.abort(new Error(reason ? String(reason) : "mcp_cancelled"));
                }
              },
              withWereadLock: async (meta, fn) => {
                const lock = await tryAcquireWereadLock({
                  kind: meta?.kind || "mcp",
                  jobId: meta?.jobId || null,
                  trigger: meta?.trigger || "mcp",
                });
                if (!lock.ok) {
                  throw Object.assign(
                    new Error(`已有微信读书/CDP 任务正在执行（${lock.activeTask?.kind || "unknown"}），请稍候完成或中止后再试`),
                    { code: "task_conflict", activeTask: lock.activeTask }
                  );
                }
                const ac = new AbortController();
                activeAbortControllers.add(ac);
                const sigList = [mcpAc.signal, ac.signal];
                if (meta?.signal) sigList.push(meta.signal);
                const sig = AbortSignal.any(sigList);
                const lockOpPromise = trackMcpPromise(fn({ signal: sig }));
                try {
                  return await lockOpPromise;
                } finally {
                  activeAbortControllers.delete(ac);
                  await releaseWereadLock(lock.token);
                }
              },
              isWereadBusy: () => isWereadTaskActive() || hasRunningJob(),
              onSubscriptionsChanged: () => rescheduleSubscriptionTimer({ preserveExisting: true }),
            });
          } finally {
            if (hasMcpId) {
              const sessMap = mcpInflightBySession.get(sessionKey);
              if (sessMap?.get(msg.id) === mcpAc) {
                sessMap.delete(msg.id);
                if (sessMap.size === 0) mcpInflightBySession.delete(sessionKey);
              }
            }
            cleanupMcpAc();
          }
        })()
      );
      let resp;
      try {
        resp = await mcpPromise;
      } catch (err) {
        if (mcpAc.signal.aborted || err?.code === ERROR_KINDS.ABORTED || err?.errorKind === ERROR_KINDS.ABORTED) {
          if (!res.writableEnded && !res.destroyed) {
            sendJson(res, shuttingDown ? 503 : 499, {
              jsonrpc: "2.0",
              id: msg?.id ?? null,
              error: { code: -32000, message: "请求已中止" },
            });
          }
          return;
        }
        throw err;
      }
      if (res.writableEnded || res.destroyed) return;
      if (resp === null) {
        const headers = sessionId ? { "Mcp-Session-Id": sessionId } : {};
        res.writeHead(202, headers);
        res.end();
        return;
      }
      const extra = sessionId ? { "Mcp-Session-Id": sessionId } : {};
      sendJson(res, 200, resp, extra);
      return;
    }

    // 2. REST API Endpoints
    if (pathname === "/api/state" && req.method === "GET") {
      const outputDir = url.searchParams.get("outputDir") || DEFAULT_OUTPUT_DIR;
      const idx = await searchCleanedIndex({ outputDir, limit: 1 });
      const localDirs = await listCandidateLocalDirs();
      const wereadStatus = await getWeReadStatus({ probeApi: false, autoRenew: false });
      const mpAdminStatus = await getMpAdminStatus({ probeApi: false });
      const savedWeReadAccounts = await loadSavedWeReadAccounts(idx.outputDir);
      const subsData = await loadSubscriptions({ outputDir: idx.outputDir });
      const dailyQuota = await getDailyWeReadQuota(idx.outputDir);
      const pushSummary = await getPushSummary();
      const runningJob = getRunningJob();
      sendJson(res, 200, {
        server: SERVER_INFO,
        port: PORT,
        outputDir: idx.outputDir,
        indexFile: idx.indexFile,
        archivedCount: idx.total,
        accounts: idx.accounts || [],
        mcpEnabled,
        mcpUrl: `http://${HOST}:${PORT}/mcp`,
        mcpConfig: buildMcpConfig(),
        localDirSuggestions: localDirs,
        wereadStatus: loginStatusForWeb(wereadStatus),
        mpAdminStatus: loginStatusForWeb(mpAdminStatus),
        savedWeReadAccounts,
        dailyQuota,
        pushSummary,
        activeJobId: runningJob?.id || null,
        activeTask: activeWereadTask ? { ...activeWereadTask } : null,
        subscriptionSummary: {
          total: subsData.accounts.length,
          enabledCount: subsData.accounts.filter((a) => a.enabled).length,
          autoEnabled: Boolean(subsData.scheduler.enabled),
          verifyPaused: Boolean(subsData.scheduler.verifyPaused),
          intervalMinutes: subsData.scheduler.intervalMinutes,
          nextRunAt: schedulerRuntime.nextRunAt || subsData.scheduler.nextGlobalCheckAt || "",
          nextGlobalCheckAt: subsData.scheduler.nextGlobalCheckAt || schedulerRuntime.nextRunAt || "",
          running: schedulerRuntime.running,
          activeJobId: schedulerRuntime.activeJobId || runningJob?.id || null,
          lastGlobalCheckAt: subsData.scheduler.lastGlobalCheckAt || "",
          cooldownUntil: subsData.scheduler.cooldownUntil || "",
          cooldownReason: subsData.scheduler.cooldownReason || "",
          lastNotice: subsData.scheduler.lastNotice || schedulerRuntime.lastScheduledNotice || "",
          activeTask: activeWereadTask ? { ...activeWereadTask } : null,
        },
      });
      return;
    }

    // Multi-Channel Bot Push & Scheduled Daily Digest REST APIs
    if (pathname === "/api/push/config" && req.method === "GET") {
      const cfg = await loadPushConfig();
      sendJson(res, 200, {
        ...cfg,
        channelTypes: CHANNEL_TYPES,
        channels: cfg.channels.map((c) => ({ ...c, targetHint: maskTargetHint(c) })),
      });
      return;
    }

    if (pathname === "/api/push/settings" && req.method === "POST") {
      if (shuttingDown) {
        sendJson(res, 503, { error: "服务正在关闭，暂不接受新请求" });
        return;
      }
      await trackJobPromise(
        (async () => {
          const body = await readJsonBody(req);
          if (shuttingDown) {
            sendJson(res, 503, { error: "服务正在关闭，暂不接受新请求" });
            return;
          }
          const cfg = await updatePushSettings(body);
          sendJson(res, 200, {
            ...cfg,
            channels: cfg.channels.map((c) => ({ ...c, targetHint: maskTargetHint(c) })),
          });
        })()
      );
      return;
    }

    if (pathname === "/api/push/channels/save" && req.method === "POST") {
      if (shuttingDown) {
        sendJson(res, 503, { error: "服务正在关闭，暂不接受新请求" });
        return;
      }
      await trackJobPromise(
        (async () => {
          const body = await readJsonBody(req);
          if (shuttingDown) {
            sendJson(res, 503, { error: "服务正在关闭，暂不接受新请求" });
            return;
          }
          const { channel, config } = await upsertPushChannel(body);
          sendJson(res, 200, {
            channel: { ...channel, targetHint: maskTargetHint(channel) },
            config: {
              ...config,
              channels: config.channels.map((c) => ({ ...c, targetHint: maskTargetHint(c) })),
            },
          });
        })()
      );
      return;
    }

    if (pathname === "/api/push/channels/toggle" && req.method === "POST") {
      if (shuttingDown) {
        sendJson(res, 503, { error: "服务正在关闭，暂不接受新请求" });
        return;
      }
      await trackJobPromise(
        (async () => {
          const body = await readJsonBody(req);
          if (shuttingDown) {
            sendJson(res, 503, { error: "服务正在关闭，暂不接受新请求" });
            return;
          }
          if (!body.id) {
            sendJson(res, 400, { error: "缺少通道 id" });
            return;
          }
          const { channel, config } = await togglePushChannel(body.id, body.enabled);
          sendJson(res, 200, {
            channel: { ...channel, targetHint: maskTargetHint(channel) },
            config: {
              ...config,
              channels: config.channels.map((c) => ({ ...c, targetHint: maskTargetHint(c) })),
            },
          });
        })()
      );
      return;
    }

    if (pathname === "/api/push/channels/remove" && req.method === "POST") {
      if (shuttingDown) {
        sendJson(res, 503, { error: "服务正在关闭，暂不接受新请求" });
        return;
      }
      await trackJobPromise(
        (async () => {
          const body = await readJsonBody(req);
          if (shuttingDown) {
            sendJson(res, 503, { error: "服务正在关闭，暂不接受新请求" });
            return;
          }
          if (!body.id) {
            sendJson(res, 400, { error: "缺少通道 id" });
            return;
          }
          const resDel = await removePushChannel(body.id);
          sendJson(res, 200, resDel);
        })()
      );
      return;
    }

    if (pathname === "/api/push/test" && req.method === "POST") {
      if (shuttingDown) {
        sendJson(res, 503, { error: "服务正在关闭，暂不接受新请求" });
        return;
      }
      await trackJobPromise(
        (async () => {
          const body = await readJsonBody(req);
          if (shuttingDown) {
            sendJson(res, 503, { error: "服务正在关闭，暂不接受新请求" });
            return;
          }
          const { ac, cleanup: cleanupPushAc } = attachClientAbortController(res, {
            trackInActiveAbortControllers: false,
          });
          activePushAbortControllers.add(ac);
          try {
            if (ac.signal.aborted || res.destroyed) {
              if (!res.writableEnded && !res.destroyed) {
                sendJson(res, shuttingDown ? 503 : 499, { ok: false, aborted: true, error: "请求已中止" });
              }
              return;
            }
            const target = body.id ? String(body.id) : body;
            const result = await sendTestPush(target, { signal: ac.signal });
            if (ac.signal.aborted || res.writableEnded || res.destroyed) {
              if (!res.writableEnded && !res.destroyed) {
                sendJson(res, shuttingDown ? 503 : 499, { ...result, aborted: true });
              }
              return;
            }
            sendJson(res, result.ok ? 200 : 400, result);
          } finally {
            cleanupPushAc();
            activePushAbortControllers.delete(ac);
          }
        })()
      );
      return;
    }

    if (pathname === "/api/push/preview" && req.method === "POST") {
      if (shuttingDown) {
        sendJson(res, 503, { error: "服务正在关闭，暂不接受新请求" });
        return;
      }
      await trackJobPromise(
        (async () => {
          const body = await readJsonBody(req);
          if (shuttingDown) {
            sendJson(res, 503, { error: "服务正在关闭，暂不接受新请求" });
            return;
          }
          const { ac: previewAc, cleanup: cleanupPreviewAc } = attachClientAbortController(res, {
            trackInActiveAbortControllers: false,
          });
          activePushAbortControllers.add(previewAc);
          try {
            if (previewAc.signal.aborted || res.destroyed) {
              if (!res.writableEnded && !res.destroyed) {
                sendJson(res, shuttingDown ? 503 : 499, { ok: false, aborted: true, error: "请求已中止" });
              }
              return;
            }
            const resPrev = await runDailyDigestPush({
              outputDir: body.outputDir || DEFAULT_OUTPUT_DIR,
              hours: body.hours !== undefined ? Number(body.hours) : null,
              accounts: Array.isArray(body.accounts) ? body.accounts : null,
              maxArticles: body.maxArticles !== undefined ? Number(body.maxArticles) : null,
              previewOnly: true,
              signal: previewAc.signal,
            });
            if (previewAc.signal.aborted || resPrev?.aborted || res.writableEnded || res.destroyed) {
              if (!res.writableEnded && !res.destroyed) {
                sendJson(res, shuttingDown ? 503 : 499, { ...resPrev, aborted: true });
              }
              return;
            }
            sendJson(res, 200, resPrev);
          } finally {
            cleanupPreviewAc();
            activePushAbortControllers.delete(previewAc);
          }
        })()
      );
      return;
    }

    if (pathname === "/api/push/send-digest" && req.method === "POST") {
      if (shuttingDown) {
        sendJson(res, 503, { error: "服务正在关闭，暂不接受新日报推送任务" });
        return;
      }
      await trackJobPromise(
        (async () => {
          const body = await readJsonBody(req);
          if (shuttingDown) {
            sendJson(res, 503, { error: "服务正在关闭，暂不接受新日报推送任务" });
            return;
          }
          const { ac: digestAc, cleanup: cleanupDigestAc } = attachClientAbortController(res, {
            trackInActiveAbortControllers: false,
          });
          activePushAbortControllers.add(digestAc);
          try {
            if (digestAc.signal.aborted || res.destroyed) {
              if (!res.writableEnded && !res.destroyed) {
                sendJson(res, shuttingDown ? 503 : 499, { ok: false, aborted: true, error: "请求已中止" });
              }
              return;
            }
            const outputDir = body.outputDir || DEFAULT_OUTPUT_DIR;
            const resSend = await runDailyDigestPush({
              outputDir,
              trigger: "manual",
              hours: body.hours !== undefined ? Number(body.hours) : null,
              accounts: Array.isArray(body.accounts) ? body.accounts : null,
              maxArticles: body.maxArticles !== undefined ? Number(body.maxArticles) : null,
              channelIds: Array.isArray(body.channelIds) ? body.channelIds : [],
              previewOnly: false,
              skipIfEmpty: false,
              syncFirst: typeof body.syncFirst === "boolean" ? body.syncFirst : null,
              signal: digestAc.signal,
              onSyncFirst: () => trackJobPromise(runDigestPreflightSync(outputDir, { signal: digestAc.signal })),
            });
            if (digestAc.signal.aborted || resSend?.aborted || res.writableEnded || res.destroyed) {
              if (!res.writableEnded && !res.destroyed) {
                sendJson(res, shuttingDown ? 503 : 499, { ...resSend, aborted: true });
              }
              return;
            }
            const statusCode = resSend.ok ? 200 : resSend.reason === "already_running" ? 409 : 400;
            sendJson(res, statusCode, resSend);
          } finally {
            cleanupDigestAc();
            activePushAbortControllers.delete(digestAc);
          }
        })()
      );
      return;
    }

    // Subscriptions REST APIs
    if (pathname === "/api/subscriptions" && req.method === "GET") {
      const outputDir = url.searchParams.get("outputDir") || DEFAULT_OUTPUT_DIR;
      const data = await loadSubscriptions({ outputDir });
      sendJson(res, 200, {
        ...data,
        schedulerState: {
          running: schedulerRuntime.running,
          activeJobId: schedulerRuntime.activeJobId,
          verifyPaused: Boolean(data.scheduler.verifyPaused),
          nextRunAt: schedulerRuntime.nextRunAt || data.scheduler.nextGlobalCheckAt || "",
          nextGlobalCheckAt: data.scheduler.nextGlobalCheckAt || schedulerRuntime.nextRunAt || "",
          lastGlobalCheckAt: data.scheduler.lastGlobalCheckAt || "",
          cooldownUntil: data.scheduler.cooldownUntil || "",
          cooldownReason: data.scheduler.cooldownReason || "",
          lastNotice: data.scheduler.lastNotice || schedulerRuntime.lastScheduledNotice || "",
          activeTask: activeWereadTask ? { ...activeWereadTask } : null,
        },
      });
      return;
    }

    if (pathname === "/api/subscriptions/add" && req.method === "POST") {
      if (shuttingDown) {
        sendJson(res, 503, { error: "服务正在关闭，暂不接受新订阅请求" });
        return;
      }
      if (isWereadTaskActive()) {
        sendTaskConflict(res, activeWereadTask);
        return;
      }
      await trackJobPromise(
        (async () => {
          const body = await readJsonBody(req);
          if (shuttingDown) {
            sendJson(res, 503, { error: "服务正在关闭，暂不接受新订阅请求" });
            return;
          }
          const inputs = [];
          if (body.rawText) inputs.push(String(body.rawText));
          if (Array.isArray(body.inputs)) inputs.push(...body.inputs);
          if (inputs.length === 0) {
            sendJson(res, 400, { error: "请粘贴至少一个公众号文章链接、含 __biz 的合集链接或 MP_WXS_<数字>" });
            return;
          }
          const lock = await tryAcquireWereadLock({ kind: "subscriptions-add", trigger: "manual" });
          if (!lock.ok) {
            sendTaskConflict(res, lock.activeTask);
            return;
          }
          const { ac: addAc, cleanup: cleanupAddAc } = attachClientAbortController(res);
          let resAdd;
          try {
            if (addAc.signal.aborted || res.destroyed) return;
            const subOutDir = body.outputDir || DEFAULT_OUTPUT_DIR;
            resAdd = await addSubscriptions(inputs, {
              outputDir: subOutDir,
              nameHint: body.nameHint || "",
              category: body.category || "默认订阅",
              since: body.since || "",
              tags: Array.isArray(body.tags) ? body.tags : [],
              force: Boolean(body.force),
              signal: addAc.signal,
            });
            if (isExternalWeReadCircuitBreak(resAdd)) {
              await recordExternalWeReadCircuitBreak(resAdd, { outputDir: subOutDir }).catch(() => {});
              if (!shuttingDown) {
                await rescheduleSubscriptionTimer({ preserveExisting: false });
              }
            } else if (!shuttingDown) {
              await rescheduleSubscriptionTimer();
            }
          } catch (err) {
            if (addAc.signal.aborted || err?.code === ERROR_KINDS.ABORTED || err?.errorKind === ERROR_KINDS.ABORTED) {
              if (!res.writableEnded && !res.destroyed) {
                sendJson(res, shuttingDown ? 503 : 499, { error: "请求已中止", aborted: true });
              }
              return;
            }
            throw err;
          } finally {
            cleanupAddAc();
            await releaseWereadLock(lock.token);
          }
          if (addAc.signal.aborted || res.writableEnded || res.destroyed) return;
          if (resAdd.error && resAdd.added.length === 0 && resAdd.existing.length === 0) {
            sendJson(res, 400, { error: resAdd.error, warnings: resAdd.warnings });
            return;
          }
          sendJson(res, 200, {
            ...resAdd,
            schedulerState: {
              running: schedulerRuntime.running,
              nextRunAt: schedulerRuntime.nextRunAt,
            },
          });
        })()
      );
      return;
    }

    if (pathname === "/api/subscriptions/update" && req.method === "POST") {
      if (shuttingDown) {
        sendJson(res, 503, { error: "服务正在关闭，暂不接受新请求" });
        return;
      }
      await trackJobPromise(
        (async () => {
          const body = await readJsonBody(req);
          if (shuttingDown) {
            sendJson(res, 503, { error: "服务正在关闭，暂不接受新请求" });
            return;
          }
          if (!body.bookId) {
            sendJson(res, 400, { error: "缺少 bookId 参数" });
            return;
          }
          const updated = await updateSubscriptionAccount(body.bookId, body, {
            outputDir: body.outputDir || DEFAULT_OUTPUT_DIR,
          });
          if (!shuttingDown) {
            await rescheduleSubscriptionTimer();
          }
          sendJson(res, 200, {
            ...updated,
            schedulerState: {
              running: schedulerRuntime.running,
              nextRunAt: schedulerRuntime.nextRunAt,
            },
          });
        })()
      );
      return;
    }

    if (pathname === "/api/subscriptions/remove" && req.method === "POST") {
      if (shuttingDown) {
        sendJson(res, 503, { error: "服务正在关闭，暂不接受新请求" });
        return;
      }
      await trackJobPromise(
        (async () => {
          const body = await readJsonBody(req);
          if (shuttingDown) {
            sendJson(res, 503, { error: "服务正在关闭，暂不接受新请求" });
            return;
          }
          if (!body.bookId) {
            sendJson(res, 400, { error: "缺少 bookId 参数" });
            return;
          }
          const removed = await removeSubscriptionAccount(body.bookId, {
            outputDir: body.outputDir || DEFAULT_OUTPUT_DIR,
          });
          if (!shuttingDown) {
            await rescheduleSubscriptionTimer();
          }
          sendJson(res, 200, {
            ...removed,
            schedulerState: {
              running: schedulerRuntime.running,
              nextRunAt: schedulerRuntime.nextRunAt,
            },
          });
        })()
      );
      return;
    }

    if (pathname === "/api/subscriptions/config" && req.method === "POST") {
      if (shuttingDown) {
        sendJson(res, 503, { error: "服务正在关闭，暂不接受新请求" });
        return;
      }
      await trackJobPromise(
        (async () => {
          const body = await readJsonBody(req);
          if (shuttingDown) {
            sendJson(res, 503, { error: "服务正在关闭，暂不接受新请求" });
            return;
          }
          const updated = await updateSubscriptionConfig(
            {
              ...(typeof body.enabled === "boolean" ? { enabled: body.enabled } : {}),
              ...(typeof body.clearCooldown === "boolean" ? { clearCooldown: body.clearCooldown } : {}),
              ...(body.intervalMinutes !== undefined ? { intervalMinutes: Number(body.intervalMinutes) } : {}),
              ...(body.delaySec !== undefined ? { delaySec: Number(body.delaySec) } : {}),
              ...(body.lookbackPages !== undefined ? { lookbackPages: Number(body.lookbackPages) } : {}),
              ...(body.maxPerCheck !== undefined ? { maxPerCheck: Number(body.maxPerCheck) } : {}),
              ...(typeof body.downloadImages === "boolean" ? { downloadImages: body.downloadImages } : {}),
              ...(typeof body.saveJsonl === "boolean" ? { saveJsonl: body.saveJsonl } : {}),
            },
            {
              outputDir: body.outputDir || DEFAULT_OUTPUT_DIR,
              requireTransitionOrExplicitClear: true,
            }
          );
          if (updated?.scheduler && !updated.scheduler.cooldownUntil && !updated.scheduler.verifyPaused) {
            schedulerRuntime.lastScheduledNotice = "";
          }
          if (!shuttingDown) {
            await rescheduleSubscriptionTimer({ preserveExisting: false });
          }
          if (updated?.scheduler) {
            updated.scheduler.nextGlobalCheckAt = schedulerRuntime.nextRunAt || "";
          }
          sendJson(res, 200, {
            ...updated,
            schedulerState: {
              running: schedulerRuntime.running,
              activeJobId: schedulerRuntime.activeJobId,
              verifyPaused: Boolean(updated.scheduler?.verifyPaused),
              nextRunAt: schedulerRuntime.nextRunAt || "",
              nextGlobalCheckAt: schedulerRuntime.nextRunAt || "",
              lastGlobalCheckAt: updated.scheduler?.lastGlobalCheckAt || "",
              cooldownUntil: updated.scheduler?.cooldownUntil || "",
              cooldownReason: updated.scheduler?.cooldownReason || "",
              lastNotice: updated.scheduler?.lastNotice || schedulerRuntime.lastScheduledNotice || "",
              activeTask: activeWereadTask ? { ...activeWereadTask } : null,
            },
          });
        })()
      );
      return;
    }

    if (pathname === "/api/run/subscriptions-sync" && req.method === "POST") {
      if (shuttingDown) {
        sendJson(res, 503, { error: "服务正在关闭，暂不接受新订阅同步任务" });
        return;
      }
      if (isWereadTaskActive()) {
        sendTaskConflict(res, activeWereadTask);
        return;
      }
      await trackJobPromise(
        (async () => {
          const body = await readJsonBody(req);
          if (shuttingDown) {
            sendJson(res, 503, { error: "服务正在关闭，暂不接受新订阅同步任务" });
            return;
          }
          const lock = await tryAcquireWereadLock({ kind: "subscriptions-sync", trigger: "manual" });
          if (!lock.ok) {
            sendTaskConflict(res, lock.activeTask);
            return;
          }
          const job = createJob("subscriptions-sync");
          lock.token.jobId = job.id;
          schedulerRuntime.running = true;
          schedulerRuntime.activeJobId = job.id;

          trackJobPromise(
            (async () => {
              let summary = null;
              let caughtErr = null;
              try {
                job.emit("log", {
                  level: "info",
                  message: `任务 ${job.id} 已启动：检查订阅公众号最新文章并自动下载清洗...`,
                });
                summary = await runSubscriptionsCheck({
                  outputDir: body.outputDir || DEFAULT_OUTPUT_DIR,
                  bookId: body.bookId || "",
                  trigger: "manual",
                  delayMs:
                    body.delaySec !== undefined &&
                    body.delaySec !== null &&
                    String(body.delaySec).trim() !== "" &&
                    Number.isFinite(Number(body.delaySec))
                      ? Math.max(800, Number(body.delaySec) * 1000)
                      : null,
                  downloadImages: typeof body.downloadImages === "boolean" ? body.downloadImages : null,
                  saveJsonl: typeof body.saveJsonl === "boolean" ? body.saveJsonl : null,
                  force: Boolean(body.force),
                  signal: job.controller.signal,
                  onProgress: (evt) => job.emit("progress", evt),
                });
                if (summary.lastNotice || summary.stoppedEarly) {
                  schedulerRuntime.lastScheduledNotice = summary.lastNotice || summary.stopReason || "";
                }
              } catch (err) {
                caughtErr = err;
              } finally {
                schedulerRuntime.running = false;
                schedulerRuntime.activeJobId = null;
                await releaseWereadLock(lock.token);
                if (caughtErr) {
                  job.fail(caughtErr);
                } else {
                  job.finish(summary);
                }
                if (!shuttingDown) {
                  await rescheduleSubscriptionTimer({ preserveExisting: false });
                }
              }
            })()
          );
          sendJson(res, 202, { jobId: job.id, status: "running" });
        })()
      );
      return;
    }

    if (pathname === "/api/weread/status" && req.method === "GET") {
      const probeApi = url.searchParams.get("probe") === "1";
      const passiveOnly = url.searchParams.get("passive") === "1";
      const busy = isWereadTaskActive() || hasRunningJob();
      const { ac, cleanup } = attachClientAbortController(res);
      try {
        if (ac.signal.aborted || res.destroyed) return;
        const breaker = probeApi
          ? await readActiveWeReadBreaker({ outputDir: DEFAULT_OUTPUT_DIR, signal: ac.signal })
          : null;
        if (ac.signal.aborted || res.destroyed) return;
        const effectiveBreaker =
          probeApi && !breaker?.active
            ? await readWeReadAccountProbeBreaker({ outputDir: DEFAULT_OUTPUT_DIR, signal: ac.signal })
            : breaker;
        if (ac.signal.aborted || res.destroyed) return;
        let status;
        if (probeApi && effectiveBreaker?.active) {
          const passive = await getWeReadStatus({
            probeApi: false,
            autoRenew: false,
            createTargetIfMissing: false,
            signal: ac.signal,
          });
          status = {
            ...passive,
            loggedIn: false,
            verified: false,
            probeFailed: true,
            probeApi: false,
            probeBlocked: true,
            verifyRequired: Boolean(effectiveBreaker.verifyPaused),
            rateLimited: Boolean(!effectiveBreaker.verifyPaused && effectiveBreaker.cooldownActive),
            cooldownUntil: effectiveBreaker.cooldownUntil || "",
            cooldownReason: effectiveBreaker.cooldownReason || "",
            errorKind: effectiveBreaker.stopErrorKind || ERROR_KINDS.RATE_LIMIT,
            errMsg: effectiveBreaker.message,
            transientError: effectiveBreaker.message,
          };
        } else {
          const crossBusy = probeApi ? (await inspectCrossProcessLock(WEREAD_TASK_LOCK_TARGET)).active : false;
          if (ac.signal.aborted || res.destroyed) return;
          status = await getWeReadStatus({
            probeApi,
            autoRenew: probeApi && !busy && !crossBusy,
            createTargetIfMissing: probeApi || !passiveOnly,
            signal: ac.signal,
          });
          if (probeApi) {
            await persistWeReadProbeBreakerIfNeeded(status);
          }
        }
        if (!ac.signal.aborted && !res.writableEnded && !res.destroyed) {
          sendJson(res, 200, loginStatusForWeb(status));
        }
      } catch (err) {
        if (ac.signal.aborted || err?.code === ERROR_KINDS.ABORTED || err?.errorKind === ERROR_KINDS.ABORTED) {
          if (!res.writableEnded && !res.destroyed) {
            sendJson(res, shuttingDown ? 503 : 499, { error: "请求已中止", aborted: true });
          }
          return;
        }
        throw err;
      } finally {
        cleanup();
      }
      return;
    }

    if (pathname === "/api/weread/login" && req.method === "POST") {
      if (shuttingDown) {
        sendJson(res, 503, { error: "服务正在关闭，暂不接受新请求" });
        return;
      }
      const lock = await tryAcquireWereadLock({ kind: "weread-login", trigger: "manual" });
      if (!lock.ok) {
        sendTaskConflict(res, lock.activeTask);
        return;
      }
      const { ac, cleanup } = attachClientAbortController(res);
      await trackJobPromise(
        (async () => {
          let status = null;
          let caughtErr = null;
          try {
            if (!ac.signal.aborted && !res.destroyed) {
              status = await openWeReadLoginWindow({ includeQr: true, signal: ac.signal });
            }
          } catch (err) {
            caughtErr = err;
          } finally {
            cleanup();
            await releaseWereadLock(lock.token);
          }
          if (status) {
            await persistWeReadProbeBreakerIfNeeded(status);
          }
          if (caughtErr) {
            if (ac.signal.aborted || caughtErr?.code === ERROR_KINDS.ABORTED || caughtErr?.errorKind === ERROR_KINDS.ABORTED) {
              if (!res.writableEnded && !res.destroyed) {
                sendJson(res, shuttingDown ? 503 : 499, { error: "请求已中止", aborted: true });
              }
              return;
            }
            throw caughtErr;
          }
          if (status && !ac.signal.aborted && !res.writableEnded && !res.destroyed) {
            sendJson(res, 200, loginStatusForWeb(status));
          }
        })()
      );
      return;
    }

    if (pathname === "/api/weread/qr" && req.method === "GET") {
      const lock = await tryAcquireWereadLock({ kind: "weread-qr", trigger: "manual" });
      if (!lock.ok) {
        sendTaskConflict(res, lock.activeTask);
        return;
      }
      const { ac, cleanup } = attachClientAbortController(res);
      await trackJobPromise(
        (async () => {
          let resQr = null;
          let caughtErr = null;
          try {
            if (!ac.signal.aborted && !res.destroyed) {
              resQr = await refreshWeReadLoginQr({ signal: ac.signal });
            }
          } catch (err) {
            caughtErr = err;
          } finally {
            cleanup();
            await releaseWereadLock(lock.token);
          }
          if (resQr) {
            await persistWeReadProbeBreakerIfNeeded(resQr);
          }
          if (caughtErr) {
            if (ac.signal.aborted || caughtErr?.code === ERROR_KINDS.ABORTED || caughtErr?.errorKind === ERROR_KINDS.ABORTED) {
              if (!res.writableEnded && !res.destroyed) {
                sendJson(res, shuttingDown ? 503 : 499, { error: "请求已中止", aborted: true });
              }
              return;
            }
            throw caughtErr;
          }
          if (resQr && !ac.signal.aborted && !res.writableEnded && !res.destroyed) {
            sendJson(res, 200, loginStatusForWeb(resQr));
          }
        })()
      );
      return;
    }

    // MP Admin Account Name Search Helper (mp.weixin.qq.com /cgi-bin/searchbiz -> MP_WXS_<digits>)
    if (pathname === "/api/mp-admin/status" && req.method === "GET") {
      const probeApi = url.searchParams.get("probe") === "1";
      const { ac, cleanup } = attachClientAbortController(res);
      try {
        if (ac.signal.aborted || res.destroyed) return;
        const status = await getMpAdminStatus({ probeApi, signal: ac.signal });
        if (!ac.signal.aborted && !res.writableEnded && !res.destroyed) {
          sendJson(res, 200, loginStatusForWeb(status));
        }
      } catch (err) {
        if (ac.signal.aborted || err?.code === ERROR_KINDS.ABORTED || err?.errorKind === ERROR_KINDS.ABORTED) {
          if (!res.writableEnded && !res.destroyed) {
            sendJson(res, shuttingDown ? 503 : 499, { error: "请求已中止", aborted: true });
          }
          return;
        }
        throw err;
      } finally {
        cleanup();
      }
      return;
    }

    if (pathname === "/api/mp-admin/login" && req.method === "POST") {
      if (shuttingDown) {
        sendJson(res, 503, { error: "服务正在关闭，暂不接受新请求" });
        return;
      }
      const { ac, cleanup } = attachClientAbortController(res);
      await trackJobPromise(
        (async () => {
          try {
            if (ac.signal.aborted || res.destroyed) return;
            const status = await openMpAdminLoginWindow({ includeQr: true, signal: ac.signal });
            if (!ac.signal.aborted && !res.writableEnded && !res.destroyed) {
              sendJson(res, 200, loginStatusForWeb(status));
            }
          } catch (err) {
            if (ac.signal.aborted || err?.code === ERROR_KINDS.ABORTED || err?.errorKind === ERROR_KINDS.ABORTED) {
              if (!res.writableEnded && !res.destroyed) {
                sendJson(res, shuttingDown ? 503 : 499, { error: "请求已中止", aborted: true });
              }
              return;
            }
            throw err;
          } finally {
            cleanup();
          }
        })()
      );
      return;
    }

    if (pathname === "/api/mp-admin/qr" && req.method === "GET") {
      const { ac, cleanup } = attachClientAbortController(res);
      await trackJobPromise(
        (async () => {
          try {
            if (ac.signal.aborted || res.destroyed) return;
            const resQr = await refreshMpAdminLoginQr({ signal: ac.signal });
            if (!ac.signal.aborted && !res.writableEnded && !res.destroyed) {
              sendJson(res, 200, loginStatusForWeb(resQr));
            }
          } catch (err) {
            if (ac.signal.aborted || err?.code === ERROR_KINDS.ABORTED || err?.errorKind === ERROR_KINDS.ABORTED) {
              if (!res.writableEnded && !res.destroyed) {
                sendJson(res, shuttingDown ? 503 : 499, { error: "请求已中止", aborted: true });
              }
              return;
            }
            throw err;
          } finally {
            cleanup();
          }
        })()
      );
      return;
    }

    if (pathname === "/api/mp-admin/search" && req.method === "POST") {
      if (shuttingDown) {
        sendJson(res, 503, { error: "服务正在关闭，暂不接受新请求" });
        return;
      }
      await trackJobPromise(
        (async () => {
          const body = await readJsonBody(req);
          if (shuttingDown) {
            sendJson(res, 503, { error: "服务正在关闭，暂不接受新请求" });
            return;
          }
          const query = String(body.query || "").trim();
          const count = Math.max(1, Math.min(10, Number(body.count) || 8));
          if (!query) {
            sendJson(res, 400, { error: "请输入要搜索的公众号名称" });
            return;
          }
          const { ac, cleanup } = attachClientAbortController(res);
          try {
            if (ac.signal.aborted || res.destroyed) return;
            const result = await searchMpAdminAccountsByName(query, { count, autoLaunch: true, signal: ac.signal });
            if (!ac.signal.aborted && !res.writableEnded && !res.destroyed) {
              sendJson(res, 200, result);
            }
          } catch (err) {
            if (ac.signal.aborted || err?.code === ERROR_KINDS.ABORTED || err?.errorKind === ERROR_KINDS.ABORTED) {
              if (!res.writableEnded && !res.destroyed) {
                sendJson(res, shuttingDown ? 503 : 499, { error: "请求已中止", aborted: true });
              }
              return;
            }
            throw err;
          } finally {
            cleanup();
          }
        })()
      );
      return;
    }

    if (pathname === "/api/mp-admin/save-account" && req.method === "POST") {
      if (shuttingDown) {
        sendJson(res, 503, { error: "服务正在关闭，暂不接受新请求" });
        return;
      }
      await trackJobPromise(
        (async () => {
          const body = await readJsonBody(req);
          if (shuttingDown) {
            sendJson(res, 503, { error: "服务正在关闭，暂不接受新请求" });
            return;
          }
          const bookId = String(body.bookId || "").trim();
          if (!bookId) {
            sendJson(res, 400, { error: "缺少 bookId 参数" });
            return;
          }
          await saveWeReadAccount({
            bookId,
            biz: String(body.biz || body.fakeid || "").trim(),
            numericId: String(body.numericId || "").trim(),
            accountName: String(body.accountName || body.nickname || "").trim(),
          });
          sendJson(res, 200, { ok: true, bookId });
        })()
      );
      return;
    }

    if (pathname === "/api/run/weread-inspect" && req.method === "POST") {
      if (shuttingDown) {
        sendJson(res, 503, { error: "服务正在关闭，暂不接受新微信读书目录解析任务" });
        return;
      }
      if (isWereadTaskActive()) {
        sendTaskConflict(res, activeWereadTask);
        return;
      }
      await trackJobPromise(
        (async () => {
          const body = await readJsonBody(req);
          if (shuttingDown) {
            sendJson(res, 503, { error: "服务正在关闭，暂不接受新微信读书目录解析任务" });
            return;
          }
          const inputs = [];
          if (body.rawText) inputs.push(String(body.rawText));
          if (Array.isArray(body.inputs)) inputs.push(...body.inputs);
          if (inputs.length === 0) {
            sendJson(res, 400, {
              error: "请先粘贴公众号任意文章链接、含 __biz 的合集链接，或直接输入 MP_WXS_<数字>（也可点击下方快捷公众号标签）",
            });
            return;
          }

          const inspectOutDir = body.outputDir || DEFAULT_OUTPUT_DIR;
          const lock = await tryAcquireWereadLock({ kind: "weread-inspect", trigger: "manual" });
          if (!lock.ok) {
            sendTaskConflict(res, lock.activeTask);
            return;
          }
          const { ac: preflightAc, cleanup: cleanupPreflightAc } = attachClientAbortController(res);
          let handedOffToJob = false;
          let blockedByBreaker = null;
          try {
            if (preflightAc.signal.aborted || res.destroyed) return;
            const breaker = await readActiveWeReadBreaker({
              outputDir: inspectOutDir,
              signal: preflightAc.signal,
            });
            if (preflightAc.signal.aborted || res.destroyed) return;
            if (breaker.active) {
              blockedByBreaker = breaker;
            } else {
              const preCooldown = await checkWeReadInputsCooldownPreflight({
                inputs,
                outputDir: inspectOutDir,
                signal: preflightAc.signal,
              });
              if (preCooldown.allBlocked) {
                blockedByBreaker = {
                  active: true,
                  verifyPaused: Boolean(preCooldown.anyVerifyPaused),
                  cooldownActive: true,
                  cooldownUntil: preCooldown.maxCooldownUntil,
                  cooldownReason: preCooldown.reason,
                  stopErrorKind: preCooldown.anyVerifyPaused
                    ? ERROR_KINDS.VERIFY_REQUIRED
                    : ERROR_KINDS.RATE_LIMIT,
                  message: preCooldown.reason,
                };
              }
            }
            if (preflightAc.signal.aborted || res.destroyed) return;
            if (!blockedByBreaker) {
              cleanupPreflightAc();
              const job = createJob("weread-inspect");
              lock.token.jobId = job.id;
              handedOffToJob = true;
              trackJobPromise(
                (async () => {
                  let info = null;
                  let caughtErr = null;
                  try {
                    job.emit("log", {
                      level: "info",
                      message: `任务 ${job.id} 已启动：通过微信读书接口解析公众号全量历史目录...`,
                    });
                    info = await inspectWeReadAccounts(inputs, {
                      outputDir: inspectOutDir,
                      dateFrom: body.dateFrom || "",
                      dateTo: body.dateTo || "",
                      minReads: Math.max(0, Number(body.minReads) || 0),
                      onlyOriginal: Boolean(body.onlyOriginal),
                      maxArticles: Math.max(1, Number(body.maxArticles) || 200),
                      maxPages: Math.max(1, Number(body.maxPages) || 50),
                      startPage: Math.max(1, Number(body.startPage) || 1),
                      delayMs: Math.max(800, Number(body.delaySec ?? 2) * 1000),
                      signal: job.controller.signal,
                      onProgress: (evt) => job.emit("progress", evt),
                    });
                    if (isExternalWeReadCircuitBreak(info)) {
                      const paused = await recordExternalWeReadCircuitBreak(info, { outputDir: inspectOutDir }).catch(() => null);
                      if (paused?.scheduler?.lastNotice) {
                        schedulerRuntime.lastScheduledNotice = paused.scheduler.lastNotice;
                      }
                      if (!shuttingDown) {
                        await rescheduleSubscriptionTimer({ preserveExisting: false });
                      }
                    }
                  } catch (err) {
                    caughtErr = err;
                  } finally {
                    await releaseWereadLock(lock.token);
                    if (caughtErr) {
                      job.fail(caughtErr);
                    } else {
                      job.finish(info);
                    }
                  }
                })()
              );
              sendJson(res, 202, { jobId: job.id, status: "running" });
            }
          } catch (err) {
            if (
              preflightAc.signal.aborted ||
              err?.code === ERROR_KINDS.ABORTED ||
              err?.errorKind === ERROR_KINDS.ABORTED
            ) {
              if (!res.writableEnded && !res.destroyed) {
                sendJson(res, shuttingDown ? 503 : 499, { error: "请求已中止", aborted: true });
              }
              return;
            }
            throw err;
          } finally {
            cleanupPreflightAc();
            if (!handedOffToJob) {
              await releaseWereadLock(lock.token);
            }
          }
          if (blockedByBreaker) {
            sendJson(res, 409, {
              error: blockedByBreaker.message,
              activeBreaker: true,
              skippedCooldown: true,
              rateLimited: Boolean(!blockedByBreaker.verifyPaused && blockedByBreaker.cooldownActive),
              verifyPaused: blockedByBreaker.verifyPaused,
              cooldownActive: blockedByBreaker.cooldownActive,
              cooldownUntil: blockedByBreaker.cooldownUntil,
              cooldownReason: blockedByBreaker.cooldownReason,
              stopErrorKind: blockedByBreaker.stopErrorKind,
            });
            return;
          }
        })()
      );
      return;
    }

    if (pathname === "/api/run/weread-sync" && req.method === "POST") {
      if (shuttingDown) {
        sendJson(res, 503, { error: "服务正在关闭，暂不接受新微信读书同步任务" });
        return;
      }
      if (isWereadTaskActive()) {
        sendTaskConflict(res, activeWereadTask);
        return;
      }
      await trackJobPromise(
        (async () => {
          const body = await readJsonBody(req);
          if (shuttingDown) {
            sendJson(res, 503, { error: "服务正在关闭，暂不接受新微信读书同步任务" });
            return;
          }
          const inputs = [];
          if (body.rawText) inputs.push(String(body.rawText));
          if (Array.isArray(body.inputs)) inputs.push(...body.inputs);
          const prefetchedItems = Array.isArray(body.prefetchedItems) ? body.prefetchedItems : null;

          if (inputs.length === 0 && (!prefetchedItems || prefetchedItems.length === 0)) {
            sendJson(res, 400, {
              error: "请先输入公众号链接 / MP_WXS_...，或先点击「1.获取公众号ID/目录」",
            });
            return;
          }

          const syncOutDir = body.outputDir || DEFAULT_OUTPUT_DIR;
          const lock = await tryAcquireWereadLock({ kind: "weread-sync", trigger: "manual" });
          if (!lock.ok) {
            sendTaskConflict(res, lock.activeTask);
            return;
          }
          const { ac: preflightAc, cleanup: cleanupPreflightAc } = attachClientAbortController(res);
          let handedOffToJob = false;
          let blockedByBreaker = null;
          try {
            if (preflightAc.signal.aborted || res.destroyed) return;
            const breaker = await readActiveWeReadBreaker({
              outputDir: syncOutDir,
              signal: preflightAc.signal,
            });
            if (preflightAc.signal.aborted || res.destroyed) return;
            if (breaker.active) {
              blockedByBreaker = breaker;
            } else {
              const preCooldown = await checkWeReadInputsCooldownPreflight({
                inputs,
                prefetchedItems,
                outputDir: syncOutDir,
                signal: preflightAc.signal,
              });
              if (preCooldown.allBlocked) {
                blockedByBreaker = {
                  active: true,
                  verifyPaused: Boolean(preCooldown.anyVerifyPaused),
                  cooldownActive: true,
                  cooldownUntil: preCooldown.maxCooldownUntil,
                  cooldownReason: preCooldown.reason,
                  stopErrorKind: preCooldown.anyVerifyPaused
                    ? ERROR_KINDS.VERIFY_REQUIRED
                    : ERROR_KINDS.RATE_LIMIT,
                  message: preCooldown.reason,
                };
              }
            }
            if (preflightAc.signal.aborted || res.destroyed) return;
            if (!blockedByBreaker) {
              cleanupPreflightAc();
              const job = createJob("weread-sync");
              lock.token.jobId = job.id;
              const options = {
                outputDir: syncOutDir,
                dateFrom: body.dateFrom || "",
                dateTo: body.dateTo || "",
                minReads: Math.max(0, Number(body.minReads) || 0),
                minWords: Math.max(0, Number(body.minWords) || 0),
                dailyLimit: (() => {
                  if (body.dailyLimit === undefined || body.dailyLimit === null || String(body.dailyLimit).trim() === "") {
                    return DEFAULT_DAILY_WEREAD_LIMIT;
                  }
                  const n = Number(body.dailyLimit);
                  return Number.isFinite(n) ? Math.max(0, Math.floor(n)) : DEFAULT_DAILY_WEREAD_LIMIT;
                })(),
                onlyOriginal: Boolean(body.onlyOriginal),
                maxArticles: Math.max(1, Number(body.maxArticles) || 200),
                maxPages: Math.max(1, Number(body.maxPages) || 50),
                startPage: Math.max(1, Number(body.startPage) || 1),
                delayMs: Math.max(800, Number(body.delaySec ?? 3) * 1000),
                downloadImages: Boolean(body.downloadImages),
                force: body.dedup === false ? true : Boolean(body.force),
                includeDatePrefix: body.includeDatePrefix !== false,
                includeYaml: body.includeYaml !== false,
                saveMd: body.saveMd !== false,
                saveHtml: Boolean(body.saveHtml),
                saveJson: Boolean(body.saveJson),
                saveJsonl: Boolean(body.saveJsonl),
                extraTags: Array.isArray(body.tags) ? body.tags : [],
                prefetchedItems,
                signal: job.controller.signal,
                onProgress: (evt) => job.emit("progress", evt),
              };

              handedOffToJob = true;
              trackJobPromise(
                (async () => {
                  let summary = null;
                  let caughtErr = null;
                  try {
                    job.emit("log", {
                      level: "info",
                      message: `任务 ${job.id} 已启动：通过微信读书通道批量抓取正文并深度清洗（自动断点续传去重）...`,
                    });
                    summary = await syncWeReadAccounts(inputs, options);
                    if (isExternalWeReadCircuitBreak(summary)) {
                      const paused = await recordExternalWeReadCircuitBreak(summary, {
                        outputDir: options.outputDir,
                      }).catch(() => null);
                      if (paused?.scheduler?.lastNotice) {
                        schedulerRuntime.lastScheduledNotice = paused.scheduler.lastNotice;
                      }
                      if (!shuttingDown) {
                        await rescheduleSubscriptionTimer({ preserveExisting: false });
                      }
                    }
                  } catch (err) {
                    caughtErr = err;
                  } finally {
                    await releaseWereadLock(lock.token);
                    if (caughtErr) {
                      job.fail(caughtErr);
                    } else {
                      job.finish(summary);
                    }
                  }
                })()
              );
              sendJson(res, 202, { jobId: job.id, status: "running" });
            }
          } catch (err) {
            if (
              preflightAc.signal.aborted ||
              err?.code === ERROR_KINDS.ABORTED ||
              err?.errorKind === ERROR_KINDS.ABORTED
            ) {
              if (!res.writableEnded && !res.destroyed) {
                sendJson(res, shuttingDown ? 503 : 499, { error: "请求已中止", aborted: true });
              }
              return;
            }
            throw err;
          } finally {
            cleanupPreflightAc();
            if (!handedOffToJob) {
              await releaseWereadLock(lock.token);
            }
          }
          if (blockedByBreaker) {
            sendJson(res, 409, {
              error: blockedByBreaker.message,
              activeBreaker: true,
              skippedCooldown: true,
              rateLimited: Boolean(!blockedByBreaker.verifyPaused && blockedByBreaker.cooldownActive),
              verifyPaused: blockedByBreaker.verifyPaused,
              cooldownActive: blockedByBreaker.cooldownActive,
              cooldownUntil: blockedByBreaker.cooldownUntil,
              cooldownReason: blockedByBreaker.cooldownReason,
              stopErrorKind: blockedByBreaker.stopErrorKind,
            });
            return;
          }
        })()
      );
      return;
    }

    if (pathname === "/api/mcp-toggle" && req.method === "POST") {
      if (shuttingDown) {
        sendJson(res, 503, { error: "服务正在关闭，暂不接受新请求" });
        return;
      }
      await trackJobPromise(
        (async () => {
          const body = await readJsonBody(req);
          if (shuttingDown) {
            sendJson(res, 503, { error: "服务正在关闭，暂不接受新请求" });
            return;
          }
          mcpEnabled = Boolean(body.enabled);
          sendJson(res, 200, {
            mcpEnabled,
            mcpUrl: `http://${HOST}:${PORT}/mcp`,
            mcpConfig: buildMcpConfig(),
          });
        })()
      );
      return;
    }

    if (pathname === "/api/open-dir" && req.method === "POST") {
      const body = await readJsonBody(req);
      const target = body.dir ? path.resolve(body.dir) : DEFAULT_OUTPUT_DIR;
      await fs.mkdir(target, { recursive: true });
      openDirectoryInOS(target);
      sendJson(res, 200, { status: "opened", dir: target });
      return;
    }

    if (pathname === "/api/parse-inputs" && req.method === "POST") {
      const body = await readJsonBody(req);
      const inputs = [];
      if (body.rawText) inputs.push(String(body.rawText));
      if (Array.isArray(body.inputs)) inputs.push(...body.inputs);
      const info = await inspectInputs(inputs, {
        maxArticles: Number(body.maxArticles) || 200,
        dateFrom: body.dateFrom || "",
        dateTo: body.dateTo || "",
        delayMs: Math.max(0, Number(body.delaySec ?? 2) * 1000),
        discoverRelated: body.discoverRelated !== false,
      });
      sendJson(res, 200, info);
      return;
    }

    if (pathname === "/api/run/inspect" && req.method === "POST") {
      if (shuttingDown) {
        sendJson(res, 503, { error: "服务正在关闭，暂不接受新解析任务" });
        return;
      }
      await trackJobPromise(
        (async () => {
          const body = await readJsonBody(req);
          if (shuttingDown) {
            sendJson(res, 503, { error: "服务正在关闭，暂不接受新解析任务" });
            return;
          }
          const inputs = [];
          if (body.rawText) inputs.push(String(body.rawText));
          if (Array.isArray(body.inputs)) inputs.push(...body.inputs);
          if (inputs.length === 0) {
            sendJson(res, 400, { error: "请先输入至少一条文章链接、合集链接或导入清单文件" });
            return;
          }
          const job = createJob("inspect");
          trackJobPromise(
            (async () => {
              try {
                job.emit("log", {
                  level: "info",
                  message: `开始解析链接${body.discoverRelated !== false ? "（已启用：自动探测单篇公开合集标签与文内往期推荐）" : ""}...`,
                });
                const info = await inspectInputs(inputs, {
                  maxArticles: Number(body.maxArticles) || 200,
                  dateFrom: body.dateFrom || "",
                  dateTo: body.dateTo || "",
                  delayMs: Math.max(0, Number(body.delaySec ?? 2) * 1000),
                  discoverRelated: body.discoverRelated !== false,
                  signal: job.controller.signal,
                  onProgress: (evt) => job.emit("progress", evt),
                });
                job.finish({ kind: "inspect", ...info });
              } catch (err) {
                job.fail(err);
              }
            })()
          );
          sendJson(res, 202, { jobId: job.id, status: "running" });
        })()
      );
      return;
    }

    if (pathname === "/api/export-parsed-csv" && req.method === "POST") {
      const body = await readJsonBody(req);
      const articles = Array.isArray(body.articles) ? body.articles : [];
      const outputDir = path.resolve(body.outputDir || DEFAULT_OUTPUT_DIR);
      await fs.mkdir(outputDir, { recursive: true });
      const csvEsc = (v) => {
        const s = String(v ?? "").replace(/\r?\n/g, " ");
        return /[",\r\n]/.test(s) ? `"${s.replace(/"/g, '""')}"` : s;
      };
      const hasWeReadCols = articles.some((a) => a.reviewId || typeof a.readNum === "number");
      const rows = [
        hasWeReadCols
          ? "发布日期,发布时间,公众号,标题,阅读数,点赞数,归档状态,review_id,来源,原文链接"
          : "发布日期,标题,来源,链接",
      ];
      for (const a of articles) {
        if (hasWeReadCols) {
          rows.push(
            [
              a.date || "",
              a.publishedAt || "",
              a.account || "",
              a.title || "",
              a.readNum ?? "",
              a.likeNum ?? "",
              a.alreadyArchived ? "已归档" : "待下载",
              a.reviewId || "",
              a.source || "",
              a.url || "",
            ]
              .map(csvEsc)
              .join(",")
          );
        } else {
          rows.push([a.date || "", a.title || "", a.source || "", a.url || ""].map(csvEsc).join(","));
        }
      }
      const csvText = "\uFEFF" + rows.join("\r\n") + "\r\n";
      const csvPath = path.join(outputDir, "00_解析链接清单.csv");
      await fs.writeFile(csvPath, csvText, "utf8");
      sendJson(res, 200, { status: "exported", csvPath, count: articles.length, csvContent: csvText });
      return;
    }

    if (pathname === "/api/export-jsonl" && req.method === "GET") {
      const outputDir = url.searchParams.get("outputDir") || DEFAULT_OUTPUT_DIR;
      const { jsonlPath, count } = await exportArticlesJsonl({ outputDir });
      sendJson(res, 200, { status: "exported", jsonlPath, count });
      return;
    }

    if ((pathname === "/api/run/fetch" || pathname === "/api/run/batch") && req.method === "POST") {
      if (shuttingDown) {
        sendJson(res, 503, { error: "服务正在关闭，暂不接受新抓取任务" });
        return;
      }
      await trackJobPromise(
        (async () => {
          const body = await readJsonBody(req);
          if (shuttingDown) {
            sendJson(res, 503, { error: "服务正在关闭，暂不接受新抓取任务" });
            return;
          }
          const inputs = [];
          if (body.rawText) inputs.push(String(body.rawText));
          if (Array.isArray(body.inputs)) inputs.push(...body.inputs);
          if (inputs.length === 0) {
            sendJson(res, 400, { error: "请先输入至少一条微信公开文章链接、合集链接，或导入链接文件" });
            return;
          }

          const job = createJob(pathname === "/api/run/fetch" ? "fetch" : "batch");
          const options = {
            outputDir: body.outputDir || DEFAULT_OUTPUT_DIR,
            delayMs: Math.max(0, Number(body.delaySec ?? 2) * 1000),
            dateFrom: body.dateFrom || "",
            dateTo: body.dateTo || "",
            maxArticles: Math.max(1, Number(body.maxArticles) || 200),
            downloadImages: Boolean(body.downloadImages),
            force: body.dedup === false ? true : Boolean(body.force),
            includeDatePrefix: body.includeDatePrefix !== false,
            includeYaml: body.includeYaml !== false,
            saveMd: body.saveMd !== false,
            saveHtml: Boolean(body.saveHtml),
            saveJson: Boolean(body.saveJson),
            onlyOriginal: Boolean(body.onlyOriginal),
            minWords: Math.max(0, Number(body.minWords) || 0),
            discoverRelated: Boolean(body.discoverRelated),
            extraTags: Array.isArray(body.tags) ? body.tags : [],
            signal: job.controller.signal,
            onProgress: (evt) => job.emit("progress", evt),
          };

          // Run asynchronously
          trackJobPromise(
            (async () => {
              try {
                job.emit("log", { level: "info", message: `任务 ${job.id} 已启动，正在解析输入链接...` });
                const summary = await batchFetchInputs(inputs, options);
                job.finish(summary);
              } catch (err) {
                job.fail(err);
              }
            })()
          );

          sendJson(res, 202, { jobId: job.id, status: "running" });
        })()
      );
      return;
    }

    if (pathname === "/api/run/clean-dir" && req.method === "POST") {
      if (shuttingDown) {
        sendJson(res, 503, { error: "服务正在关闭，暂不接受新清洗任务" });
        return;
      }
      await trackJobPromise(
        (async () => {
          const body = await readJsonBody(req);
          if (shuttingDown) {
            sendJson(res, 503, { error: "服务正在关闭，暂不接受新清洗任务" });
            return;
          }
          const inputDir = String(body.inputDir || "").trim();
          if (!inputDir) {
            sendJson(res, 400, { error: "请提供待清洗的本地目录路径" });
            return;
          }
          try {
            const st = await fs.stat(inputDir);
            if (!st.isDirectory()) throw new Error("路径不是文件夹");
          } catch {
            sendJson(res, 400, { error: `目录不存在或无法访问：${inputDir}` });
            return;
          }
          if (shuttingDown) {
            sendJson(res, 503, { error: "服务正在关闭，暂不接受新清洗任务" });
            return;
          }

          const job = createJob("clean-dir");
          const options = {
            outputDir: body.outputDir || DEFAULT_OUTPUT_DIR,
            dateFrom: body.dateFrom || "",
            dateTo: body.dateTo || "",
            force: body.dedup === false ? true : Boolean(body.force),
            accountHint: body.accountHint || "",
            includeDatePrefix: body.includeDatePrefix !== false,
            includeYaml: body.includeYaml !== false,
            saveMd: body.saveMd !== false,
            saveHtml: Boolean(body.saveHtml),
            saveJson: Boolean(body.saveJson),
            onlyOriginal: Boolean(body.onlyOriginal),
            minWords: Math.max(0, Number(body.minWords) || 0),
            signal: job.controller.signal,
            onProgress: (evt) => job.emit("progress", evt),
          };

          trackJobPromise(
            (async () => {
              try {
                job.emit("log", { level: "info", message: `开始深度清洗本地目录：${inputDir}` });
                const summary = await cleanLocalDirectory(inputDir, options);
                job.finish(summary);
              } catch (err) {
                job.fail(err);
              }
            })()
          );

          sendJson(res, 202, { jobId: job.id, status: "running" });
        })()
      );
      return;
    }

    const cancelMatch = pathname.match(/^\/api\/jobs\/([a-zA-Z0-9-]+)\/cancel$/);
    if (cancelMatch && req.method === "POST") {
      const job = jobs.get(cancelMatch[1]);
      if (!job) {
        sendJson(res, 404, { error: "任务不存在" });
        return;
      }
      job.controller.abort();
      job.emit("log", { level: "warn", message: "正在中止任务，等待当前请求收尾并保存已完成归档..." });
      sendJson(res, 200, { status: "cancelling", jobId: job.id });
      return;
    }

    const jobMatch = pathname.match(/^\/api\/jobs\/([a-zA-Z0-9-]+)$/);
    if (jobMatch && req.method === "GET") {
      const job = jobs.get(jobMatch[1]);
      if (!job) {
        sendJson(res, 404, { error: "任务不存在" });
        return;
      }
      sendJson(res, 200, {
        id: job.id,
        kind: job.kind,
        status: job.status,
        startedAt: job.startedAt,
        finishedAt: job.finishedAt,
        progress: job.progress,
        result: job.result,
        error: job.error,
      });
      return;
    }

    const eventsMatch = pathname.match(/^\/api\/jobs\/([a-zA-Z0-9-]+)\/events$/);
    if (eventsMatch && req.method === "GET") {
      const job = jobs.get(eventsMatch[1]);
      if (!job) {
        sendJson(res, 404, { error: "任务不存在" });
        return;
      }
      res.writeHead(200, {
        "Content-Type": "text/event-stream; charset=utf-8",
        "Cache-Control": "no-cache",
        Connection: "keep-alive",
      });
      for (const evt of job.events) {
        res.write(`event: ${evt.type}\ndata: ${JSON.stringify(evt)}\n\n`);
      }
      if (job.status !== "running") {
        res.end();
        return;
      }
      job.listeners.add(res);
      const keepalive = setInterval(() => {
        if (job.status !== "running" || res.writableEnded || res.destroyed) {
          clearInterval(keepalive);
          job.keepaliveTimers.delete(keepalive);
          job.listeners.delete(res);
          return;
        }
        try {
          res.write(": keepalive\n\n");
        } catch {
          clearInterval(keepalive);
          job.keepaliveTimers.delete(keepalive);
          job.listeners.delete(res);
        }
      }, 10000);
      if (typeof keepalive.unref === "function") keepalive.unref();
      job.keepaliveTimers.add(keepalive);
      req.on("close", () => {
        clearInterval(keepalive);
        job.keepaliveTimers.delete(keepalive);
        job.listeners.delete(res);
      });
      return;
    }

    if (pathname === "/api/articles" && req.method === "GET") {
      const outputDir = url.searchParams.get("outputDir") || DEFAULT_OUTPUT_DIR;
      const account = url.searchParams.get("account") || "";
      const keyword = url.searchParams.get("keyword") || "";
      const dateFrom = url.searchParams.get("dateFrom") || "";
      const dateTo = url.searchParams.get("dateTo") || "";
      const limit = Number(url.searchParams.get("limit") || 200);
      const data = await searchCleanedIndex({ outputDir, account, keyword, dateFrom, dateTo, limit });
      sendJson(res, 200, data);
      return;
    }

    if (pathname === "/api/article-content" && req.method === "GET") {
      const outputDir = path.resolve(url.searchParams.get("outputDir") || DEFAULT_OUTPUT_DIR);
      const rel = url.searchParams.get("path") || "";
      if (!rel) {
        sendJson(res, 400, { error: "缺少 path 参数" });
        return;
      }
      const target = path.resolve(outputDir, rel);
      // Strict path traversal guard
      if (!target.startsWith(outputDir + path.sep) && target !== outputDir) {
        sendJson(res, 403, { error: "禁止访问归档目录外的文件" });
        return;
      }
      const content = await fs.readFile(target, "utf8");
      sendJson(res, 200, { path: rel, fullPath: target, content });
      return;
    }

    if (pathname === "/api/export-csv" && req.method === "GET") {
      const outputDir = url.searchParams.get("outputDir") || DEFAULT_OUTPUT_DIR;
      const { csvPath, csvContent, count } = await exportArticlesCsv({ outputDir });
      if (url.searchParams.get("download") === "1") {
        res.writeHead(200, {
          "Content-Type": "text/csv; charset=utf-8",
          "Content-Disposition": `attachment; filename*=UTF-8''${encodeURIComponent("公众号文章清洗归档数据.csv")}`,
        });
        res.end(csvContent);
        return;
      }
      sendJson(res, 200, { status: "exported", csvPath, count });
      return;
    }

    // 3. Static Frontend Assets
    let relStatic = pathname === "/" ? "index.html" : pathname.replace(/^\/+/, "");
    const staticFile = path.resolve(PUBLIC_DIR, relStatic);
    if (!staticFile.startsWith(PUBLIC_DIR)) {
      res.writeHead(403);
      res.end("Forbidden");
      return;
    }
    try {
      const data = await fs.readFile(staticFile);
      const ext = path.extname(staticFile).toLowerCase();
      res.writeHead(200, { "Content-Type": MIME_TYPES[ext] || "application/octet-stream" });
      res.end(data);
    } catch {
      res.writeHead(404, { "Content-Type": "text/plain; charset=utf-8" });
      res.end("Not Found");
    }
  } catch (err) {
    const status = err?.statusCode || 500;
    if (status === 413) {
      if (!res.headersSent) {
        sendJson(res, 413, { error: String(err?.message || err) }, { Connection: "close" });
      }
      if (!req.complete && !req.destroyed) {
        const cleanupTimer = setTimeout(() => {
          if (!req.destroyed) req.destroy();
        }, 5000);
        cleanupTimer.unref();
        req.once("end", () => clearTimeout(cleanupTimer));
        req.once("close", () => clearTimeout(cleanupTimer));
      }
      return;
    }
    if (!res.headersSent) {
      sendJson(res, status, { error: String(err?.message || err) });
    } else if (!res.writableEnded) {
      try {
        res.end();
      } catch {}
    }
  }
});

let portAttempts = 0;
server.on("error", (err) => {
  if (err?.code === "EADDRINUSE" && !STRICT_PORT && portAttempts < 10) {
    portAttempts++;
    const nextPort = PORT + 1;
    console.warn(`[提示] 端口 ${PORT} 已被占用，自动尝试切换到端口 ${nextPort} ...`);
    PORT = nextPort;
    server.listen(PORT, HOST);
    return;
  }
  console.error(`启动服务失败 (${err?.code || "ERROR"}):`, err?.message || err);
  process.exit(1);
});

server.listen(PORT, HOST, () => {
  const webUrl = `http://${HOST}:${PORT}`;
  console.log(`========================================================`);
  console.log(`  微信公众号文章采集、订阅与清洗工作台 v2.4 (Web + CLI + 群聊日报推送 + MCP)`);
  console.log(`  Web 界面: ${webUrl}`);
  console.log(`  MCP 端点: ${webUrl}/mcp`);
  console.log(`  默认归档: ${DEFAULT_OUTPUT_DIR}`);
  console.log(`========================================================`);
  console.log(`  提示：保持此窗口开启即可维持定时自动订阅与每日群聊日报，按 Ctrl+C 停止服务。`);
  rescheduleSubscriptionTimer().catch(() => {});
  // Check scheduled daily digest once per minute
  dailyDigestTimer = setInterval(() => {
    if (shuttingDown) return;
    const digestAc = new AbortController();
    activePushAbortControllers.add(digestAc);
    trackJobPromise(
      checkAndRunScheduledDailyDigest({
        outputDir: DEFAULT_OUTPUT_DIR,
        logger: (msg) => console.log(msg),
        signal: digestAc.signal,
        onSyncFirst: () => trackJobPromise(runDigestPreflightSync(DEFAULT_OUTPUT_DIR, { signal: digestAc.signal })),
      }).finally(() => {
        activePushAbortControllers.delete(digestAc);
      })
    ).catch((err) => console.error("[每日日报调度异常]", err?.message || err));
  }, 60 * 1000);
  if (typeof dailyDigestTimer.unref === "function") {
    dailyDigestTimer.unref();
  }
  if (AUTO_OPEN) {
    autoOpenTimer = setTimeout(() => openUrlInDefaultBrowser(webUrl), 350);
    if (typeof autoOpenTimer.unref === "function") {
      autoOpenTimer.unref();
    }
  }
});

async function gracefulShutdown(sig) {
  if (shuttingDown) return;
  shuttingDown = true;
  schedulerTimerGen++;
  if (schedulerRuntime.timer) {
    clearTimeout(schedulerRuntime.timer);
    schedulerRuntime.timer = null;
  }
  if (dailyDigestTimer) {
    clearInterval(dailyDigestTimer);
    dailyDigestTimer = null;
  }
  if (autoOpenTimer) {
    clearTimeout(autoOpenTimer);
    autoOpenTimer = null;
  }
  for (const ac of activeAbortControllers) {
    try {
      ac.abort(new Error(`server_shutdown_${sig}`));
    } catch {}
  }
  const pushGraceTimer =
    activePushAbortControllers.size === 0
      ? null
      : setTimeout(() => {
          for (const ac of activePushAbortControllers) {
            try {
              ac.abort(new Error(`server_shutdown_${sig}`));
            } catch {}
          }
        }, 1500);
  if (pushGraceTimer && typeof pushGraceTimer.unref === "function") {
    pushGraceTimer.unref();
  }
  for (const job of jobs.values()) {
    if (job.status === "running") {
      try {
        job.controller.abort(new Error(`server_shutdown_${sig}`));
      } catch {}
    }
    for (const t of job.keepaliveTimers || []) {
      clearInterval(t);
    }
    job.keepaliveTimers?.clear();
    for (const listenerRes of job.listeners) {
      try {
        listenerRes.end();
      } catch {}
    }
    job.listeners.clear();
  }
  try {
    server.closeIdleConnections?.();
  } catch {}
  const serverClosedPromise = new Promise((resolve) => {
    server.close(() => resolve());
  });
  const pendingDrainPromises = [...activeJobPromises, ...activeMcpPromises];
  const hasActiveTasks = pendingDrainPromises.length > 0;
  const jobsSettledPromise = !hasActiveTasks
    ? Promise.resolve()
    : Promise.race([
        Promise.allSettled(pendingDrainPromises),
        new Promise((resolve) => {
          const t = setTimeout(resolve, 50_000);
          if (typeof t.unref === "function") t.unref();
        }),
      ]);
  const forceExitTimer = setTimeout(() => {
    try {
      server.closeAllConnections?.();
    } catch {}
    process.exit(0);
  }, hasActiveTasks ? 51_000 : 2500);
  if (typeof forceExitTimer.unref === "function") {
    forceExitTimer.unref();
  }
  await Promise.all([
    jobsSettledPromise,
    Promise.race([
      serverClosedPromise,
      new Promise((resolve) => {
        const t = setTimeout(() => {
          try {
            server.closeAllConnections?.();
          } catch {}
          resolve();
        }, 1500);
        if (typeof t.unref === "function") t.unref();
      }),
    ]),
  ]);
  if (pushGraceTimer) clearTimeout(pushGraceTimer);
  clearTimeout(forceExitTimer);
  process.exit(0);
}

process.on("SIGTERM", () => gracefulShutdown("SIGTERM"));
process.on("SIGINT", () => gracefulShutdown("SIGINT"));
