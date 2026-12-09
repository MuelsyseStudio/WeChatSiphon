/**
 * Zero-dependency Chromium / Microsoft Edge CDP Adapter for WeRead (weread.qq.com)
 *
 * Uses the user's own visibly logged-in WeRead browser session (persistent profile under data/weread-profile/)
 * and invokes WeRead's same-origin endpoints inside the page context via Node's native WebSocket CDP client.
 * Never bypasses login, CAPTCHA, or rate-limit controls: stops cleanly on any errCode / auth expiry.
 */
import { AsyncLocalStorage } from "node:async_hooks";
import { execFile, spawn } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import fsSync from "node:fs";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import {
  detectWeReadSoftError,
  extractBalancedElementById,
  extractJsonErrorSignals,
  formatShanghaiDateTime,
  isWechatVerifyUrl,
} from "./html-to-md.mjs";

const execFileAsync = promisify(execFile);

const __dirname = path.dirname(fileURLToPath(import.meta.url));
export const DATA_DIR = path.resolve(__dirname, "..", "data");
const DEFAULT_ARCHIVE_DIR = path.resolve(__dirname, "..", "公众号清洗归档");
export const WEREAD_PROFILE_DIR = path.join(DATA_DIR, "weread-profile");
export const WEREAD_ACCOUNTS_PATH = path.join(DATA_DIR, "weread-accounts.json");
export const WEREAD_QUOTA_PATH = path.join(DATA_DIR, "weread-daily-quota.json");
export const DEFAULT_SUBSCRIPTIONS_PATH = path.join(DATA_DIR, "subscriptions.json");
export const DEFAULT_DAILY_WEREAD_LIMIT = 1200;
export const WEREAD_CDP_PORT = Number(process.env.WEREAD_CDP_PORT || 9223);
export const WEREAD_ORIGIN = "https://weread.qq.com";
export const RUNTIME_LOCKS_DIR = path.join(os.tmpdir(), "wxclean-runtime-locks");

export function getRuntimeLockTargetPath({
  kind = "cdp",
  port = WEREAD_CDP_PORT,
  profileDir = DATA_DIR,
} = {}) {
  const safeKind = String(kind || "cdp").replace(/[^a-zA-Z0-9_-]/g, "_");
  const resolvedDir = path.resolve(String(profileDir || DATA_DIR));
  const normalizedDir = process.platform === "win32" ? resolvedDir.toLowerCase() : resolvedDir;
  const digest = createHash("sha256")
    .update(JSON.stringify({ kind: safeKind, port: Number(port ?? WEREAD_CDP_PORT), dir: normalizedDir }))
    .digest("hex")
    .slice(0, 24);
  return path.join(RUNTIME_LOCKS_DIR, `wxclean-${safeKind}-${digest}`);
}

export const ERROR_KINDS = Object.freeze({
  CDP_TIMEOUT: "cdp_timeout",
  CDP_DISCONNECTED: "cdp_disconnected",
  NETWORK_CLOSED: "network_closed",
  NETWORK_ERROR: "network_error",
  AUTH_EXPIRED: "auth_expired",
  VERIFY_REQUIRED: "verify_required",
  RATE_LIMIT: "rate_limit",
  QUOTA_EXCEEDED: "quota_exceeded",
  ABORTED: "aborted",
});

const KNOWN_ERROR_KINDS = new Set(Object.values(ERROR_KINDS));

function makeCodedError(message, code, extra = {}) {
  return Object.assign(new Error(message), { code, errorKind: code, ...extra });
}

export function classifyCdpOrNetworkError(errOrMessage) {
  if (!errOrMessage) return null;
  if (typeof errOrMessage === "object") {
    if (KNOWN_ERROR_KINDS.has(errOrMessage.errorKind)) return errOrMessage.errorKind;
    if (KNOWN_ERROR_KINDS.has(errOrMessage.code)) return errOrMessage.code;
    if (errOrMessage.verifyRequired || Number(errOrMessage.errCode) === -2041) {
      return ERROR_KINDS.VERIFY_REQUIRED;
    }
    const numCode = Number(errOrMessage.errCode ?? errOrMessage.status ?? 0);
    if (numCode === -2012 || numCode === -2010 || numCode === 401 || errOrMessage.sessionExpired) {
      return ERROR_KINDS.AUTH_EXPIRED;
    }
    if (numCode === -2013 || numCode === 429 || errOrMessage.softRateLimit || errOrMessage.rateLimited) {
      return ERROR_KINDS.RATE_LIMIT;
    }
  }
  const msg =
    typeof errOrMessage === "string"
      ? errOrMessage
      : String(errOrMessage.errMsg || errOrMessage.error || errOrMessage.message || "");
  if (!msg) return null;
  if (/环境异常|-2041|ErrorNeedVerify|verify_required|secitptpage\/verify/i.test(msg)) {
    return ERROR_KINDS.VERIFY_REQUIRED;
  }
  if (/-2012|-2010|\b401\b|auth_expired|登录已过期|会话已过期/i.test(msg)) {
    return ERROR_KINDS.AUTH_EXPIRED;
  }
  if (/-2013|\b429\b|freq|限速|操作频繁|rate_limit/i.test(msg)) {
    return ERROR_KINDS.RATE_LIMIT;
  }
  if (/quota_exceeded/i.test(msg)) {
    return ERROR_KINDS.QUOTA_EXCEEDED;
  }
  if (/CDP 指令超时|连接浏览器 CDP 超时/i.test(msg)) return ERROR_KINDS.CDP_TIMEOUT;
  if (/CDP 连接|CDP WebSocket|浏览器 CDP.*(断开|关闭)|目标已断开|目标无响应|标签页连接异常|连接已断开/i.test(msg)) {
    return ERROR_KINDS.CDP_DISCONNECTED;
  }
  if (/Failed to fetch|ERR_CONNECTION_CLOSED|ERR_CONNECTION_RESET|ECONNRESET|EPIPE|连接被.*断开/i.test(msg)) {
    return ERROR_KINDS.NETWORK_CLOSED;
  }
  if (/ERR_TIMED_OUT|ETIMEDOUT|timeout|timed out|请求超时|fetch failed|network/i.test(msg)) {
    return ERROR_KINDS.NETWORK_ERROR;
  }
  if (/aborted|用户取消|已取消/i.test(msg)) return ERROR_KINDS.ABORTED;
  return null;
}

export function isSameOriginUrl(rawUrl, expectedOrigin) {
  try {
    return new URL(String(rawUrl || "")).origin === expectedOrigin;
  } catch {
    return false;
  }
}

export function isBlankOrNewTabUrl(rawUrl) {
  const s = String(rawUrl || "").trim();
  return !s || /^(about:blank|edge:\/\/newtab\/?|chrome:\/\/newtab\/?)/i.test(s);
}

export function isRetryableNetworkOrCdpError(errOrResult) {
  if (!errOrResult || errOrResult.ok === true) return false;
  if (errOrResult.nonRetryable || errOrResult.redirectBlocked) return false;
  const kind = errOrResult.errorKind || errOrResult.code || "";
  const numCode = Number(errOrResult.errCode ?? errOrResult.status ?? 0);
  if (
    kind === ERROR_KINDS.AUTH_EXPIRED ||
    kind === ERROR_KINDS.VERIFY_REQUIRED ||
    kind === ERROR_KINDS.RATE_LIMIT ||
    kind === ERROR_KINDS.QUOTA_EXCEEDED ||
    kind === ERROR_KINDS.ABORTED ||
    errOrResult.verifyRequired ||
    errOrResult.deleted ||
    errOrResult.softRateLimit ||
    errOrResult.sessionExpired ||
    [-2041, -2012, -2010, -2013, -2, -3, 401, 403, 429].includes(numCode)
  ) {
    return false;
  }
  if (
    kind === ERROR_KINDS.CDP_TIMEOUT ||
    kind === ERROR_KINDS.CDP_DISCONNECTED ||
    kind === ERROR_KINDS.NETWORK_CLOSED ||
    kind === ERROR_KINDS.NETWORK_ERROR
  ) {
    return true;
  }
  if (errOrResult.name === "AbortError" && /用户|manual|signal|取消/i.test(String(errOrResult.message || ""))) {
    return false;
  }
  const inferred = classifyCdpOrNetworkError(errOrResult);
  return (
    inferred === ERROR_KINDS.CDP_TIMEOUT ||
    inferred === ERROR_KINDS.CDP_DISCONNECTED ||
    inferred === ERROR_KINDS.NETWORK_CLOSED ||
    inferred === ERROR_KINDS.NETWORK_ERROR
  );
}

export function abortableSleep(ms, signal = null) {
  const wait = Math.max(0, Number(ms) || 0);
  if (wait <= 0) return Promise.resolve();
  return new Promise((resolve) => {
    if (signal?.aborted) {
      resolve();
      return;
    }
    const timer = setTimeout(() => {
      if (signal) signal.removeEventListener("abort", onAbort);
      resolve();
    }, wait);
    const onAbort = () => {
      clearTimeout(timer);
      resolve();
    };
    if (signal) signal.addEventListener("abort", onAbort, { once: true });
  });
}

export async function politeDelayAbortable(delayMs = 2000, signal = null) {
  const base = Math.max(0, Number(delayMs) || 0);
  if (base <= 0) return;
  const tri = (Math.random() + Math.random()) / 2;
  const factor = 0.75 + tri * 0.8;
  const microPause = Math.random() < 0.08 ? Math.floor(Math.random() * Math.min(2500, base * 0.6)) : 0;
  await abortableSleep(Math.round(base * factor) + microPause, signal);
}

const cdpPortQueues = new Map();
const cdpLockAls = new AsyncLocalStorage();
const DEFAULT_LOCK_MAX_WAIT_MS = 45_000;

async function awaitQueueTurn(
  prev,
  {
    deadlineAt,
    signal = null,
    timeoutMessage = "等待锁超时",
    timeoutCode = ERROR_KINDS.NETWORK_ERROR,
  } = {}
) {
  if (signal?.aborted) {
    throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
  }
  const remaining = Math.max(0, deadlineAt - Date.now());
  await new Promise((resolve, reject) => {
    let settled = false;
    let timer = null;
    const cleanup = () => {
      if (timer) {
        clearTimeout(timer);
        timer = null;
      }
      if (signal) {
        try {
          signal.removeEventListener("abort", onAbort);
        } catch {}
      }
    };
    const onAbort = () => {
      if (settled) return;
      settled = true;
      cleanup();
      reject(makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED));
    };
    const onTimeout = () => {
      if (settled) return;
      settled = true;
      cleanup();
      reject(makeCodedError(timeoutMessage, timeoutCode));
    };
    if (signal) {
      signal.addEventListener("abort", onAbort, { once: true });
    }
    timer = setTimeout(onTimeout, remaining);
    prev
      .catch(() => {})
      .then(() => {
        if (settled) return;
        settled = true;
        cleanup();
        resolve();
      });
  });
}

export async function runWithCdpLock(port, fn, opts = {}) {
  const signal = opts && typeof opts === "object" && "aborted" in opts ? opts : opts?.signal || null;
  if (signal?.aborted) {
    throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
  }
  const maxWaitMs =
    opts && typeof opts === "object" && !("aborted" in opts) && Number.isFinite(Number(opts.maxWaitMs))
      ? Math.max(1, Number(opts.maxWaitMs))
      : DEFAULT_LOCK_MAX_WAIT_MS;
  const deadlineAt = Date.now() + maxWaitMs;
  const key = String(port ?? WEREAD_CDP_PORT);
  const held = cdpLockAls.getStore();
  if (held && held.has(key)) {
    return await fn();
  }
  const prev = cdpPortQueues.get(key) || Promise.resolve();
  let release;
  const current = new Promise((resolve) => {
    release = resolve;
  });
  const tail = prev.catch(() => {}).then(() => current);
  cdpPortQueues.set(key, tail);

  let acquired = false;
  try {
    await awaitQueueTurn(prev, {
      deadlineAt,
      signal,
      timeoutMessage: `等待 CDP 锁超时 (port=${key})`,
      timeoutCode: ERROR_KINDS.CDP_TIMEOUT,
    });
    if (signal?.aborted) {
      throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
    }
    acquired = true;
    const nextHeld = new Set(held || []);
    nextHeld.add(key);
    const osLockTarget = getRuntimeLockTargetPath({
      kind: "cdp",
      port: Number(port ?? WEREAD_CDP_PORT),
      profileDir: opts?.profileDir || DATA_DIR,
    });
    try {
      return await runWithFileLock(osLockTarget, () => cdpLockAls.run(nextHeld, fn), {
        signal,
        deadlineAt,
      });
    } finally {
      await pruneStaleRuntimeLocks().catch(() => {});
    }
  } finally {
    if (acquired) {
      release();
      if (cdpPortQueues.get(key) === tail) {
        cdpPortQueues.delete(key);
      }
    } else {
      prev.catch(() => {}).then(() => {
        release();
        if (cdpPortQueues.get(key) === tail) {
          cdpPortQueues.delete(key);
        }
      });
    }
  }
}

const fileWriteQueues = new Map();
const fileLockAls = new AsyncLocalStorage();

function isPidAlive(pid) {
  if (!Number.isInteger(pid) || pid <= 0) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch (e) {
    return e?.code === "EPERM";
  }
}

const isTransientLockFsError = (err) =>
  err?.code === "EPERM" || err?.code === "EBUSY" || err?.code === "EACCES";

async function isLockEntryStaleOrDead(targetPath, corruptStaleMs = 5_000) {
  try {
    const raw = await fs.readFile(targetPath, "utf8");
    let parsed = null;
    let validJson = false;
    try {
      parsed = JSON.parse(raw);
      validJson = Boolean(parsed && typeof parsed === "object");
    } catch {}
    if (validJson && (parsed.released === true || parsed.pid !== undefined)) {
      if (parsed.released === true || !isPidAlive(parsed.pid)) {
        const st = await fs.stat(targetPath).catch(() => null);
        return {
          stale: true,
          disappeared: false,
          raw,
          parsed,
          isCorruptOrEmpty: false,
          ino: st?.ino || 0,
          dev: st?.dev || 0,
          mtimeMs: st?.mtimeMs ?? null,
          size: st?.size ?? null,
        };
      }
      return {
        stale: false,
        disappeared: false,
        raw,
        parsed,
        isCorruptOrEmpty: false,
        ino: 0,
        dev: 0,
        mtimeMs: null,
        size: null,
      };
    }
    try {
      const st = await fs.stat(targetPath);
      if (Date.now() - st.mtimeMs > corruptStaleMs) {
        return {
          stale: true,
          disappeared: false,
          raw,
          parsed: null,
          isCorruptOrEmpty: true,
          ino: st.ino || 0,
          dev: st.dev || 0,
          mtimeMs: st.mtimeMs,
          size: st.size,
        };
      }
      return {
        stale: false,
        disappeared: false,
        raw,
        parsed: null,
        isCorruptOrEmpty: true,
        ino: st.ino || 0,
        dev: st.dev || 0,
        mtimeMs: st.mtimeMs,
        size: st.size,
      };
    } catch (stErr) {
      if (stErr?.code === "ENOENT") {
        return {
          stale: false,
          disappeared: true,
          raw: null,
          parsed: null,
          isCorruptOrEmpty: false,
          ino: 0,
          dev: 0,
          mtimeMs: null,
          size: null,
        };
      }
    }
    return {
      stale: false,
      disappeared: false,
      raw,
      parsed: null,
      isCorruptOrEmpty: true,
      ino: 0,
      dev: 0,
      mtimeMs: null,
      size: null,
    };
  } catch (readErr) {
    if (readErr?.code === "ENOENT") {
      return {
        stale: false,
        disappeared: true,
        raw: null,
        parsed: null,
        isCorruptOrEmpty: false,
        ino: 0,
        dev: 0,
        mtimeMs: null,
        size: null,
      };
    }
    return {
      stale: false,
      disappeared: false,
      raw: null,
      parsed: null,
      isCorruptOrEmpty: false,
      ino: 0,
      dev: 0,
      mtimeMs: null,
      size: null,
    };
  }
}

async function unlinkVerifiedStaleLock(targetPath, expectedState, corruptStaleMs = 5_000) {
  let curStat = null;
  try {
    curStat = await fs.stat(targetPath);
  } catch (err) {
    if (err?.code === "ENOENT") {
      return { removed: true, changed: false, disappeared: true };
    }
    return { removed: false, changed: false, err };
  }
  let curRaw = null;
  try {
    curRaw = await fs.readFile(targetPath, "utf8");
  } catch (err) {
    if (err?.code === "ENOENT") {
      return { removed: true, changed: false, disappeared: true };
    }
    return { removed: false, changed: false, err };
  }
  if (expectedState?.ino && curStat?.ino && curStat.ino !== expectedState.ino) {
    return { removed: false, changed: true };
  }
  if (expectedState?.dev && curStat?.dev && curStat.dev !== expectedState.dev) {
    return { removed: false, changed: true };
  }
  if (curRaw !== expectedState?.raw) {
    return { removed: false, changed: true };
  }
  if (expectedState?.isCorruptOrEmpty) {
    if (
      !curStat ||
      Date.now() - curStat.mtimeMs <= corruptStaleMs ||
      curStat.size !== Buffer.byteLength(curRaw, "utf8")
    ) {
      return { removed: false, changed: true };
    }
  }
  try {
    await fs.unlink(targetPath);
    return { removed: true, changed: false };
  } catch (err) {
    if (err?.code === "ENOENT") {
      return { removed: true, changed: false, disappeared: true };
    }
    return { removed: false, changed: false, err };
  }
}

async function verifyLockTokenOwnership(targetPath, expectedToken) {
  try {
    const raw = await fs.readFile(targetPath, "utf8");
    const parsed = JSON.parse(raw);
    return Boolean(parsed && typeof parsed === "object" && parsed.token === expectedToken && parsed.released !== true);
  } catch {
    return false;
  }
}

async function isLockEntryUnchanged(targetPath, expectedState) {
  if (typeof expectedState?.raw !== "string") return false;
  try {
    const st = await fs.stat(targetPath);
    if (expectedState.ino && st?.ino && st.ino !== expectedState.ino) return false;
    if (expectedState.dev && st?.dev && st.dev !== expectedState.dev) return false;
    if (typeof expectedState.size === "number" && st?.size !== expectedState.size) return false;
    if (typeof expectedState.mtimeMs === "number" && Number.isFinite(st?.mtimeMs) && st.mtimeMs !== expectedState.mtimeMs) {
      return false;
    }
    const raw = await fs.readFile(targetPath, "utf8");
    if (raw !== expectedState.raw) return false;
    if (st.size !== Buffer.byteLength(raw, "utf8")) return false;
    return true;
  } catch {
    return false;
  }
}

async function acquireCanonicalMetaGuard(
  guardPath,
  guardState,
  { corruptStaleMs = 5_000, signal = null, deadline = 0 } = {}
) {
  let chainHash = createHash("sha256").update(String(guardState?.raw ?? "")).digest("hex").slice(0, 16);
  const stalePredecessors = [];
  const maxChainDepth = 12;
  let disappearedRetries = 0;

  for (let depth = 0; depth < maxChainDepth; depth++) {
    if (signal?.aborted) {
      throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
    }
    if (deadline && Date.now() >= deadline) {
      throw makeCodedError(`等待文件锁超时: ${guardPath}`, ERROR_KINDS.NETWORK_ERROR);
    }

    const metaPath = `${guardPath}.meta.${chainHash}.lock`;
    const metaToken = randomUUID();
    try {
      await writeExclusiveLockFile(metaPath, metaToken);
      for (const pred of stalePredecessors) {
        if (!(await isLockEntryUnchanged(pred.path, pred.state))) {
          await releaseLockFile(metaPath, metaToken).catch(() => {});
          return { held: false, metaPath: "", metaToken: "", stalePredecessors: [], retry: true };
        }
      }
      if (!(await isLockEntryUnchanged(guardPath, guardState))) {
        await releaseLockFile(metaPath, metaToken).catch(() => {});
        return { held: false, metaPath: "", metaToken: "", stalePredecessors: [], retry: true, changed: true };
      }
      return { held: true, metaPath, metaToken, stalePredecessors, retry: false };
    } catch (metaErr) {
      if (metaErr?.code === "ENOENT") {
        return { held: false, metaPath: "", metaToken: "", stalePredecessors: [], retry: true, err: metaErr };
      }
      if (isTransientLockFsError(metaErr)) {
        if (deadline && Date.now() >= deadline) {
          throw metaErr;
        }
        return { held: false, metaPath: "", metaToken: "", stalePredecessors: [], retry: true, err: metaErr };
      }
      if (metaErr?.code !== "EEXIST") {
        throw metaErr;
      }

      const metaState = await isLockEntryStaleOrDead(metaPath, corruptStaleMs);
      if (metaState.disappeared) {
        if (!deadline && disappearedRetries >= 2) {
          return { held: false, metaPath: "", metaToken: "", stalePredecessors: [], retry: true, err: metaErr };
        }
        disappearedRetries++;
        depth--;
        continue;
      }
      if (!metaState.stale) {
        return { held: false, metaPath: "", metaToken: "", stalePredecessors: [], retry: true, err: metaErr };
      }
      // Never unlink stale metaPath and recreate at the same path; advance deterministically to a non-colliding chained meta-guard
      stalePredecessors.push({ path: metaPath, state: metaState });
      chainHash = createHash("sha256")
        .update(`${chainHash}:${String(metaState.raw ?? "")}`)
        .digest("hex")
        .slice(0, 16);
    }
  }

  return { held: false, metaPath: "", metaToken: "", stalePredecessors: [], retry: true };
}

async function cleanupMetaGuardChain(metaGuard, guardPath, guardState, corruptStaleMs = 5_000) {
  if (!metaGuard?.held) return;
  try {
    const guardStillSame = await isLockEntryUnchanged(guardPath, guardState);
    if (!guardStillSame) {
      for (let i = metaGuard.stalePredecessors.length - 1; i >= 0; i--) {
        const pred = metaGuard.stalePredecessors[i];
        await unlinkVerifiedStaleLock(pred.path, pred.state, corruptStaleMs).catch(() => {});
      }
    }
  } finally {
    await releaseLockFile(metaGuard.metaPath, metaGuard.metaToken).catch(() => {});
  }
}

async function acquireCanonicalReclaimGuard(
  lockPath,
  staleRaw,
  { corruptStaleMs = 5_000, signal = null, deadline = 0 } = {}
) {
  const staleHash = createHash("sha256").update(String(staleRaw ?? "")).digest("hex").slice(0, 16);
  const guardPath = `${lockPath}.reclaim.${staleHash}.0.lock`;
  const reclaimToken = randomUUID();
  let metaRetries = 0;

  while (true) {
    if (signal?.aborted) {
      throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
    }
    try {
      await writeExclusiveLockFile(guardPath, reclaimToken);
      return { held: true, guardPath, reclaimToken, retry: false };
    } catch (reclaimErr) {
      if (reclaimErr?.code === "ENOENT") {
        if (deadline && Date.now() >= deadline) {
          throw makeCodedError(`等待文件锁超时: ${lockPath}`, ERROR_KINDS.NETWORK_ERROR);
        }
        await fs.mkdir(path.dirname(guardPath), { recursive: true }).catch(() => {});
        return { held: false, guardPath, reclaimToken: "", retry: true };
      }
      if (isTransientLockFsError(reclaimErr)) {
        if (deadline && Date.now() >= deadline) {
          throw reclaimErr;
        }
        return { held: false, guardPath, reclaimToken: "", retry: true, err: reclaimErr };
      }
      if (reclaimErr?.code !== "EEXIST") {
        throw reclaimErr;
      }

      const guardState = await isLockEntryStaleOrDead(guardPath, corruptStaleMs);
      if (guardState.disappeared) {
        if (!deadline && metaRetries >= 2) {
          return { held: false, guardPath, reclaimToken: "", retry: true, err: reclaimErr };
        }
        metaRetries++;
        continue;
      }
      if (!guardState.stale) {
        return { held: false, guardPath, reclaimToken: "", retry: true, err: reclaimErr };
      }
      if (deadline && Date.now() >= deadline) {
        throw makeCodedError(`等待文件锁超时: ${lockPath}`, ERROR_KINDS.NETWORK_ERROR);
      }
      if (!deadline && metaRetries >= 3) {
        return { held: false, guardPath, reclaimToken: "", retry: true, err: reclaimErr };
      }
      metaRetries++;

      // Reclaim stale canonical .0.lock guard and recreate it atomically while holding the fenced meta-guard chain
      let metaGuard = null;
      let acquiredUnderMeta = false;
      let lastMetaErr = reclaimErr;
      try {
        metaGuard = await acquireCanonicalMetaGuard(guardPath, guardState, {
          corruptStaleMs,
          signal,
          deadline,
        });
        if (metaGuard?.held) {
          const unlinkRes = await unlinkVerifiedStaleLock(guardPath, guardState, corruptStaleMs);
          if (unlinkRes.removed) {
            try {
              await writeExclusiveLockFile(guardPath, reclaimToken);
              if (await verifyLockTokenOwnership(guardPath, reclaimToken)) {
                acquiredUnderMeta = true;
              }
            } catch (openGuardErr) {
              if (openGuardErr?.code !== "EEXIST" && !isTransientLockFsError(openGuardErr)) {
                throw openGuardErr;
              }
            }
          }
        } else if (metaGuard?.err && !deadline) {
          lastMetaErr = metaGuard.err;
        }
      } finally {
        if (metaGuard?.held) {
          await cleanupMetaGuardChain(metaGuard, guardPath, guardState, corruptStaleMs);
        }
      }
      if (acquiredUnderMeta) {
        return { held: true, guardPath, reclaimToken, retry: false };
      }
      await abortableSleep(12 + Math.floor(Math.random() * 10), signal);
    }
  }
}

async function statWithRetry(targetPath, attempts = 4) {
  let lastErr = null;
  for (let i = 1; i <= attempts; i++) {
    try {
      return { stat: await fs.stat(targetPath), err: null };
    } catch (err) {
      lastErr = err;
      if (!isTransientLockFsError(err) || i >= attempts) {
        return { stat: null, err: lastErr };
      }
      await abortableSleep(10 + Math.floor(Math.random() * 16));
    }
  }
  return { stat: null, err: lastErr };
}

async function readFileWithRetry(targetPath, attempts = 4) {
  let lastErr = null;
  for (let i = 1; i <= attempts; i++) {
    try {
      return { raw: await fs.readFile(targetPath, "utf8"), err: null };
    } catch (err) {
      lastErr = err;
      if (!isTransientLockFsError(err) || i >= attempts) {
        return { raw: "", err: lastErr };
      }
      await abortableSleep(10 + Math.floor(Math.random() * 16));
    }
  }
  return { raw: "", err: lastErr };
}

async function releaseLockFile(
  targetLockPath,
  ownerToken,
  { allowEmptyOwned = false, expectedIno = 0, requireOwnershipOnReadFail = Boolean(expectedIno) } = {}
) {
  const markerPayload = JSON.stringify({
    pid: -1,
    released: true,
    token: ownerToken,
    releasedAt: Date.now(),
  });

  if (expectedIno || allowEmptyOwned || requireOwnershipOnReadFail) {
    if (!expectedIno) return;
    for (let attempt = 1; attempt <= 5; attempt++) {
      let fh = null;
      try {
        fh = await fs.open(targetLockPath, "r+");
        const fhStat = await fh.stat();
        if (!fhStat?.ino || fhStat.ino !== expectedIno) {
          return;
        }
        await fh.truncate(0);
        await fh.writeFile(markerPayload, "utf8");
        return;
      } catch (err) {
        if (err?.code === "ENOENT") {
          return;
        }
        if (isTransientLockFsError(err) && attempt < 5) {
          await abortableSleep(10 + Math.floor(Math.random() * 16));
          continue;
        }
        return;
      } finally {
        if (fh) await fh.close().catch(() => {});
      }
    }
    return;
  }

  let shouldUnlink = false;
  for (let attempt = 1; attempt <= 5; attempt++) {
    try {
      const curRaw = await fs.readFile(targetLockPath, "utf8");
      let curParsed = null;
      try {
        curParsed = JSON.parse(curRaw);
      } catch {}
      if (curParsed?.token) {
        if (curParsed.token !== ownerToken) {
          return;
        }
        shouldUnlink = true;
        break;
      }
      if (attempt < 5) {
        await abortableSleep(10 + Math.floor(Math.random() * 16));
      } else {
        return;
      }
    } catch (err) {
      if (err?.code === "ENOENT") {
        return;
      }
      if (attempt < 5) {
        await abortableSleep(10 + Math.floor(Math.random() * 16));
      } else {
        shouldUnlink = true;
      }
    }
  }
  if (!shouldUnlink) return;
  let lastUnlinkErr = null;
  for (let attempt = 1; attempt <= 6; attempt++) {
    try {
      await fs.unlink(targetLockPath);
      return;
    } catch (err) {
      if (err?.code === "ENOENT") {
        return;
      }
      lastUnlinkErr = err;
      if (attempt < 6) {
        await abortableSleep(10 + Math.floor(Math.random() * 16));
      }
    }
  }
  let markerWritten = false;
  for (let wAttempt = 1; wAttempt <= 5; wAttempt++) {
    try {
      await fs.writeFile(targetLockPath, markerPayload, "utf8");
      markerWritten = true;
      break;
    } catch (writeErr) {
      if (writeErr?.code === "ENOENT") {
        return;
      }
      if (wAttempt < 5) {
        await abortableSleep(10 + Math.floor(Math.random() * 16));
      }
    }
  }
  if (!markerWritten) {
    await fs.truncate(targetLockPath, 0).catch(() => {});
  }
  throw lastUnlinkErr;
}

async function writeExclusiveLockFile(targetPath, token, { maxHoldBeforeCommitMs = 2_000, extraMeta = null } = {}) {
  const openStartedAt = Date.now();
  let fh = null;
  try {
    fh = await fs.open(targetPath, "wx");
    const openStat = await fh.stat().catch(() => null);
    if (Date.now() - openStartedAt >= maxHoldBeforeCommitMs) {
      await fh.close().catch(() => {});
      fh = null;
      if (openStat?.ino) {
        const { stat: curStat } = await statWithRetry(targetPath);
        if (curStat?.ino && openStat.ino === curStat.ino) {
          await releaseLockFile(targetPath, token, {
            allowEmptyOwned: true,
            expectedIno: openStat.ino,
            requireOwnershipOnReadFail: true,
          }).catch(() => {});
        }
      }
      throw Object.assign(new Error(`Lock creation stalled before write: ${targetPath}`), { code: "EEXIST" });
    }
    const payloadObj = {
      ...(extraMeta && typeof extraMeta === "object" ? extraMeta : {}),
      pid: process.pid,
      token,
      startedAt:
        typeof extraMeta?.startedAt === "string" && extraMeta.startedAt ? extraMeta.startedAt : Date.now(),
    };
    const payload = JSON.stringify(payloadObj);
    try {
      await fh.writeFile(payload, "utf8");
    } catch (writeErr) {
      await fh.close().catch(() => {});
      fh = null;
      const { stat: curStat } = await statWithRetry(targetPath);
      if (openStat?.ino && curStat?.ino && openStat.ino === curStat.ino) {
        await releaseLockFile(targetPath, token, {
          allowEmptyOwned: true,
          expectedIno: openStat.ino,
          requireOwnershipOnReadFail: true,
        }).catch(() => {});
      }
      throw writeErr;
    }
    const writtenStat = await fh.stat().catch(() => openStat);
    await fh.close();
    fh = null;

    if (Date.now() - openStartedAt >= maxHoldBeforeCommitMs) {
      const { stat: curStat } = await statWithRetry(targetPath);
      if (writtenStat?.ino && curStat?.ino && writtenStat.ino === curStat.ino) {
        await releaseLockFile(targetPath, token, {
          allowEmptyOwned: true,
          expectedIno: writtenStat.ino,
          requireOwnershipOnReadFail: true,
        }).catch(() => {});
      }
      throw Object.assign(new Error(`Lock creation stalled after write: ${targetPath}`), { code: "EEXIST" });
    }

    const { stat: postStat, err: postStatErr } = await statWithRetry(targetPath);
    if (!postStat) {
      if (postStatErr?.code !== "ENOENT") {
        const { raw: fallbackRaw } = await readFileWithRetry(targetPath, 2);
        let fallbackParsed = null;
        try {
          fallbackParsed = JSON.parse(fallbackRaw);
        } catch {}
        if (!fallbackParsed?.token || fallbackParsed.token === token) {
          await releaseLockFile(targetPath, token, {
            allowEmptyOwned: Boolean(writtenStat?.ino),
            expectedIno: writtenStat?.ino || 0,
            requireOwnershipOnReadFail: true,
          }).catch(() => {});
        }
      }
      throw Object.assign(new Error(`Lock inode replaced during creation: ${targetPath}`), { code: "EEXIST" });
    }
    if (
      (writtenStat?.ino && postStat.ino && writtenStat.ino !== postStat.ino) ||
      (writtenStat?.dev && postStat.dev && writtenStat.dev !== postStat.dev)
    ) {
      throw Object.assign(new Error(`Lock inode replaced during creation: ${targetPath}`), { code: "EEXIST" });
    }

    const { raw: diskRaw, err: diskReadErr } = await readFileWithRetry(targetPath);
    let diskParsed = null;
    try {
      diskParsed = JSON.parse(diskRaw);
    } catch {}
    if (!diskParsed || diskParsed.token !== token) {
      if ((!diskParsed?.token || diskParsed.token === token) && diskReadErr?.code !== "ENOENT") {
        await releaseLockFile(targetPath, token, {
          allowEmptyOwned: Boolean(writtenStat?.ino),
          expectedIno: writtenStat?.ino || 0,
          requireOwnershipOnReadFail: true,
        }).catch(() => {});
      }
      throw Object.assign(new Error(`Lock token mismatch after creation: ${targetPath}`), { code: "EEXIST" });
    }
  } finally {
    if (fh) await fh.close().catch(() => {});
  }
}

export async function pruneStaleRuntimeLocks({ minAgeMs = 400 } = {}) {
  let entries = [];
  try {
    entries = await fs.readdir(RUNTIME_LOCKS_DIR, { withFileTypes: true });
  } catch (err) {
    if (err?.code === "ENOENT") return 0;
    return 0;
  }
  let removed = 0;
  const now = Date.now();
  for (const ent of entries) {
    if (!ent.isFile() || !/^wxclean-.*\.lock$/i.test(ent.name)) continue;
    const fullPath = path.join(RUNTIME_LOCKS_DIR, ent.name);
    const isMetaGuard = /\.meta\./i.test(ent.name);
    const isReclaimGuard = !isMetaGuard && /\.reclaim\./i.test(ent.name);
    try {
      const st = await fs.stat(fullPath);
      if (now - st.mtimeMs < minAgeMs) continue;
      const raw = await fs.readFile(fullPath, "utf8");
      let parsed = null;
      try {
        parsed = JSON.parse(raw);
      } catch {}
      const isDeadOwner =
        parsed &&
        typeof parsed === "object" &&
        (parsed.released === true || (Number.isInteger(parsed.pid) && parsed.pid > 0 && !isPidAlive(parsed.pid)));
      const isOldCorrupt = !parsed && now - st.mtimeMs > 5_000;
      if (!isDeadOwner && !isOldCorrupt) continue;

      if (isMetaGuard) {
        const metaStaleMs = Math.max(minAgeMs, 5_000);
        if (parsed?.released !== true && now - st.mtimeMs < metaStaleMs) {
          continue;
        }
        const metaIdx = fullPath.lastIndexOf(".meta.");
        const parentGuardPath = metaIdx > 0 ? fullPath.slice(0, metaIdx) : "";
        if (parentGuardPath) {
          const parentState = await isLockEntryStaleOrDead(parentGuardPath, 5_000);
          if (!parentState.disappeared && parentState.stale) {
            continue;
          }
          const parentPrefix = `${path.basename(parentGuardPath)}.meta.`;
          let hasLiveSiblingMeta = false;
          for (const sib of entries) {
            if (!sib.isFile() || sib.name === ent.name || !sib.name.startsWith(parentPrefix)) continue;
            const sibState = await isLockEntryStaleOrDead(path.join(RUNTIME_LOCKS_DIR, sib.name), metaStaleMs);
            if (!sibState.disappeared && !sibState.stale) {
              hasLiveSiblingMeta = true;
              break;
            }
          }
          if (hasLiveSiblingMeta) {
            continue;
          }
        }
        const unlinkRes = await unlinkVerifiedStaleLock(
          fullPath,
          { raw, ino: st.ino || 0, dev: st.dev || 0, size: st.size, mtimeMs: st.mtimeMs, isCorruptOrEmpty: isOldCorrupt },
          metaStaleMs
        );
        if (unlinkRes.removed && !unlinkRes.disappeared) {
          removed++;
        }
        continue;
      }

      if (isReclaimGuard) {
        const guardState = {
          raw,
          ino: st.ino || 0,
          dev: st.dev || 0,
          size: st.size,
          mtimeMs: st.mtimeMs,
          isCorruptOrEmpty: isOldCorrupt,
        };
        let metaGuard = null;
        try {
          metaGuard = await acquireCanonicalMetaGuard(fullPath, guardState, { corruptStaleMs: 5_000 });
          if (!metaGuard?.held) continue;
          const unlinkRes = await unlinkVerifiedStaleLock(fullPath, guardState, 5_000);
          if (unlinkRes.removed && !unlinkRes.disappeared) {
            removed++;
          }
        } catch {
          // Another reclaimer owns the meta-guard or file already disappeared/changed; never force-unlink
        } finally {
          if (metaGuard?.held) {
            await cleanupMetaGuardChain(metaGuard, fullPath, guardState, 5_000);
          }
        }
        continue;
      }

      let guardHeld = false;
      let guardPath = "";
      let reclaimToken = "";
      try {
        const guard = await acquireCanonicalReclaimGuard(fullPath, raw, { corruptStaleMs: 5_000 });
        if (!guard.held) continue;
        guardHeld = true;
        guardPath = guard.guardPath;
        reclaimToken = guard.reclaimToken;
        const unlinkRes = await unlinkVerifiedStaleLock(
          fullPath,
          { raw, ino: st.ino || 0, dev: st.dev || 0, size: st.size, mtimeMs: st.mtimeMs, isCorruptOrEmpty: isOldCorrupt },
          5_000
        );
        if (unlinkRes.removed && !unlinkRes.disappeared) {
          removed++;
        }
      } catch {
        // Another reclaimer owns the guard or file already disappeared/changed; never force-unlink
      } finally {
        if (guardHeld) {
          await releaseLockFile(guardPath, reclaimToken).catch(() => {});
        }
      }
    } catch {}
  }
  return removed;
}

export async function inspectCrossProcessLock(targetPath) {
  const resolved = path.resolve(String(targetPath));
  const lockPath = `${resolved}.lock`;
  const inspected = await isLockEntryStaleOrDead(lockPath, 5_000);
  if (inspected.disappeared || inspected.stale) {
    return { active: false, activeTask: null };
  }
  const p = inspected.parsed;
  return {
    active: true,
    activeTask: p
      ? {
          kind: p.kind || "weread",
          jobId: p.jobId ?? null,
          trigger: p.trigger || "external",
          pid: p.pid,
          startedAt: p.startedAt || "",
        }
      : { kind: "weread", trigger: "external", startedAt: "" },
  };
}

export async function tryAcquireCrossProcessLock(targetPath, metadata = {}) {
  const resolved = path.resolve(String(targetPath));
  const lockPath = `${resolved}.lock`;
  const myToken = randomUUID();
  const corruptStaleMs = 5_000;
  await fs.mkdir(path.dirname(lockPath), { recursive: true });
  const extraMeta =
    metadata && typeof metadata === "object"
      ? Object.fromEntries(
          Object.entries(metadata).filter(([k]) => !["pid", "token", "_osRelease"].includes(k))
        )
      : {};
  if (typeof extraMeta.startedAt !== "string" || !extraMeta.startedAt) {
    extraMeta.startedAt = new Date().toISOString();
  }

  let acquired = false;
  let lastErr = null;
  try {
    await writeExclusiveLockFile(lockPath, myToken, { extraMeta });
    acquired = true;
  } catch (err) {
    lastErr = err;
    if (err?.code === "EEXIST") {
      const inspected = await isLockEntryStaleOrDead(lockPath, corruptStaleMs);
      if (inspected.disappeared) {
        try {
          await writeExclusiveLockFile(lockPath, myToken, { extraMeta });
          acquired = true;
        } catch (retryErr) {
          lastErr = retryErr;
        }
      } else if (inspected.stale) {
        let guardHeld = false;
        let guardPath = "";
        let reclaimToken = "";
        try {
          const guard = await acquireCanonicalReclaimGuard(lockPath, inspected.raw, { corruptStaleMs });
          if (guard.held) {
            guardHeld = true;
            guardPath = guard.guardPath;
            reclaimToken = guard.reclaimToken;
            if (await verifyLockTokenOwnership(guardPath, reclaimToken)) {
              const unlinkRes = await unlinkVerifiedStaleLock(lockPath, inspected, corruptStaleMs);
              if (unlinkRes.removed && (await verifyLockTokenOwnership(guardPath, reclaimToken))) {
                try {
                  await writeExclusiveLockFile(lockPath, myToken, { extraMeta });
                  acquired = true;
                } catch (reclaimOpenErr) {
                  lastErr = reclaimOpenErr;
                }
              }
            }
          } else if (guard.err) {
            lastErr = guard.err;
          }
        } catch (guardErr) {
          lastErr = guardErr;
        } finally {
          if (guardHeld) {
            await releaseLockFile(guardPath, reclaimToken).catch(() => {});
          }
        }
      }
    }
  }

  if (acquired) {
    let released = false;
    return {
      ok: true,
      token: myToken,
      lockPath,
      activeTask: { ...extraMeta, pid: process.pid },
      release: async () => {
        if (released) return;
        released = true;
        await releaseLockFile(lockPath, myToken).catch(() => {});
        await pruneStaleRuntimeLocks().catch(() => {});
      },
    };
  }

  const info = await inspectCrossProcessLock(resolved);
  return {
    ok: false,
    err: lastErr,
    activeTask: info.activeTask || { kind: "weread", trigger: "external", startedAt: "" },
  };
}

export async function withCrossProcessWereadLock(
  meta,
  fn,
  { port = WEREAD_CDP_PORT, profileDir = WEREAD_PROFILE_DIR, signal = null } = {}
) {
  if (signal?.aborted) {
    throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
  }
  const targetPath = getRuntimeLockTargetPath({
    kind: "weread-task",
    port: Number(port ?? WEREAD_CDP_PORT),
    profileDir,
  });
  const lock = await tryAcquireCrossProcessLock(targetPath, {
    kind: meta?.kind || "weread",
    jobId: meta?.jobId ?? null,
    trigger: meta?.trigger || "external",
  });
  if (!lock.ok) {
    throw Object.assign(
      new Error(`已有微信读书/CDP 任务正在执行（${lock.activeTask?.kind || "unknown"}），请稍候完成或中止后再试`),
      { code: "task_conflict", activeTask: lock.activeTask }
    );
  }
  try {
    return await fn({ signal });
  } finally {
    await lock.release();
  }
}

export async function runWithFileLock(filePath, fn, opts = {}) {
  const signal = opts?.signal || null;
  if (signal?.aborted) {
    throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
  }
  const explicitDeadline = Number(opts?.deadlineAt);
  const maxWaitMs = Number.isFinite(Number(opts?.maxWaitMs))
    ? Math.max(1, Number(opts.maxWaitMs))
    : DEFAULT_LOCK_MAX_WAIT_MS;
  const deadlineAt = Number.isFinite(explicitDeadline) ? explicitDeadline : Date.now() + maxWaitMs;
  const key = path.resolve(String(filePath));
  const held = fileLockAls.getStore();
  if (held && held.has(key)) {
    return await fn();
  }
  const prev = fileWriteQueues.get(key) || Promise.resolve();
  let release;
  const current = new Promise((resolve) => {
    release = resolve;
  });
  const tail = prev.catch(() => {}).then(() => current);
  fileWriteQueues.set(key, tail);

  const lockPath = `${key}.lock`;
  const legacyReclaimLockPath = `${lockPath}.reclaim.lock`;
  const myToken = randomUUID();

  const acquireOsLock = async () => {
    const corruptStaleMs = 5_000;
    const deadline = deadlineAt;
    await fs.mkdir(path.dirname(lockPath), { recursive: true });
    let attempt = 0;
    while (true) {
      if (signal?.aborted) {
        throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
      }
      if ((attempt > 0 && Date.now() >= deadline) || Date.now() > deadline) {
        throw makeCodedError(`等待文件锁超时: ${lockPath}`, ERROR_KINDS.NETWORK_ERROR);
      }
      attempt++;
      try {
        await writeExclusiveLockFile(lockPath, myToken);
        return;
      } catch (err) {
        if (err?.code === "ENOENT") {
          if (Date.now() >= deadline) {
            throw makeCodedError(`等待文件锁超时: ${lockPath}`, ERROR_KINDS.NETWORK_ERROR);
          }
          await fs.mkdir(path.dirname(lockPath), { recursive: true }).catch(() => {});
          continue;
        }
        if (err?.code === "EPERM" || err?.code === "EBUSY" || err?.code === "EACCES") {
          if (Date.now() >= deadline) {
            throw err;
          }
          const jitterDelay = 10 + Math.floor(Math.random() * 16);
          await abortableSleep(jitterDelay, signal);
          continue;
        }
        if (err?.code !== "EEXIST") {
          throw err;
        }
        const inspected = await isLockEntryStaleOrDead(lockPath, corruptStaleMs);
        if (inspected.disappeared) {
          if (Date.now() >= deadline) {
            throw makeCodedError(`等待文件锁超时: ${lockPath}`, ERROR_KINDS.NETWORK_ERROR);
          }
          continue;
        }
        const isStale = inspected.stale;
        const staleRaw = inspected.raw;
        if (isStale) {
          const guard = await acquireCanonicalReclaimGuard(lockPath, staleRaw, {
            corruptStaleMs,
            signal,
            deadline,
          });
          if (guard.held) {
            const heldGuardPath = guard.guardPath;
            const reclaimToken = guard.reclaimToken;
            let acquiredViaReclaim = false;
            let lockNoLongerStale = false;
            let guardReleaseErr = null;
            try {
              let canCreateLock = false;
              const unlinkRes = await unlinkVerifiedStaleLock(lockPath, inspected, corruptStaleMs);
              if (unlinkRes.removed) {
                canCreateLock = true;
              } else if (unlinkRes.changed) {
                lockNoLongerStale = true;
              }
              if (canCreateLock) {
                try {
                  await writeExclusiveLockFile(lockPath, myToken);
                  acquiredViaReclaim = true;
                  lockNoLongerStale = true;
                } catch (openErr) {
                  if (openErr?.code === "EEXIST") {
                    lockNoLongerStale = true;
                  } else if (
                    openErr?.code === "ENOENT" ||
                    openErr?.code === "EPERM" ||
                    openErr?.code === "EBUSY" ||
                    openErr?.code === "EACCES"
                  ) {
                    if (Date.now() >= deadline) {
                      throw openErr;
                    }
                  } else {
                    throw openErr;
                  }
                }
              }
            } finally {
              try {
                await releaseLockFile(heldGuardPath, reclaimToken);
              } catch (relErr) {
                guardReleaseErr = relErr;
                if (acquiredViaReclaim) {
                  await releaseLockFile(lockPath, myToken).catch(() => {});
                  acquiredViaReclaim = false;
                }
              }
              if (!lockNoLongerStale) {
                try {
                  const checkRaw = await fs.readFile(lockPath, "utf8");
                  if (checkRaw !== staleRaw) {
                    lockNoLongerStale = true;
                  }
                } catch (chkErr) {
                  if (chkErr?.code === "ENOENT") {
                    lockNoLongerStale = true;
                  }
                }
              }
              if (lockNoLongerStale) {
                const legacyState = await isLockEntryStaleOrDead(legacyReclaimLockPath, corruptStaleMs);
                if (legacyState.stale) {
                  await unlinkVerifiedStaleLock(legacyReclaimLockPath, legacyState, corruptStaleMs).catch(() => {});
                }
              }
            }
            if (guardReleaseErr) {
              throw guardReleaseErr;
            }
            if (acquiredViaReclaim) {
              return;
            }
            if (Date.now() >= deadline) {
              throw makeCodedError(`等待文件锁超时: ${lockPath}`, ERROR_KINDS.NETWORK_ERROR);
            }
            const postReclaimJitter = 10 + Math.floor(Math.random() * 16);
            await abortableSleep(postReclaimJitter, signal);
            continue;
          }
        }
        if (Date.now() >= deadline) {
          throw makeCodedError(`等待文件锁超时: ${lockPath}`, ERROR_KINDS.NETWORK_ERROR);
        }
        const jitterDelay = 10 + Math.floor(Math.random() * 16);
        await abortableSleep(jitterDelay, signal);
      }
    }
  };

  let acquiredQueue = false;
  try {
    await awaitQueueTurn(prev, {
      deadlineAt,
      signal,
      timeoutMessage: `等待文件锁超时: ${lockPath}`,
      timeoutCode: ERROR_KINDS.NETWORK_ERROR,
    });
    if (signal?.aborted) {
      throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
    }
    acquiredQueue = true;
    const nextHeld = new Set(held || []);
    nextHeld.add(key);
    await acquireOsLock();
    try {
      return await fileLockAls.run(nextHeld, fn);
    } finally {
      await releaseLockFile(lockPath, myToken);
    }
  } finally {
    if (acquiredQueue) {
      release();
      if (fileWriteQueues.get(key) === tail) {
        fileWriteQueues.delete(key);
      }
    } else {
      prev.catch(() => {}).then(() => {
        release();
        if (fileWriteQueues.get(key) === tail) {
          fileWriteQueues.delete(key);
        }
      });
    }
  }
}

export async function atomicWriteJson(filePath, data) {
  return await runWithFileLock(filePath, async () => {
    const resolved = path.resolve(String(filePath));
    const dir = path.dirname(resolved);
    const base = path.basename(resolved);
    await fs.mkdir(dir, { recursive: true });
    const rand = Math.random().toString(36).slice(2, 10);
    const tmpPath = path.join(dir, `.${base}.tmp.${process.pid}.${Date.now()}.${rand}`);
    const payload = JSON.stringify(data, null, 2) + "\n";
    try {
      await fs.writeFile(tmpPath, payload, "utf8");
      let lastErr = null;
      for (let attempt = 1; attempt <= 4; attempt++) {
        try {
          await fs.rename(tmpPath, resolved);
          lastErr = null;
          break;
        } catch (err) {
          lastErr = err;
          if (attempt < 4 && (err?.code === "EPERM" || err?.code === "EBUSY" || err?.code === "EACCES")) {
            await abortableSleep(35 * attempt);
            continue;
          }
          throw err;
        }
      }
      if (lastErr) throw lastErr;
    } finally {
      await fs.unlink(tmpPath).catch(() => {});
    }
  });
}

/**
 * Convert WeChat __biz (Base64) or MP_WXS_<digits> or URL containing __biz into WeRead bookId
 */
export function bizToWeReadBookId(rawInput) {
  const s = String(rawInput || "").trim();
  if (!s) return { bookId: "", biz: "", numericId: "" };

  // 1. Direct MP_WXS_<digits>
  const direct = s.match(/\bMP_WXS_(\d{5,20})\b/i);
  if (direct) {
    const numericId = direct[1];
    const biz = Buffer.from(numericId, "utf8").toString("base64");
    return { bookId: `MP_WXS_${numericId}`, biz, numericId };
  }

  // 2. Extract __biz=... from URL or query snippet
  let bizCandidate = "";
  const bizParam = s.match(/[?&]__biz=([^&#\s"'<>]+)/i);
  if (bizParam) {
    try {
      bizCandidate = decodeURIComponent(bizParam[1]).trim();
    } catch {
      bizCandidate = bizParam[1].trim();
    }
  } else if (/^[A-Za-z0-9+/=_-]{8,32}$/.test(s) && !/^https?:/i.test(s)) {
    bizCandidate = s;
  }

  if (bizCandidate) {
    try {
      let b64 = bizCandidate.replace(/-/g, "+").replace(/_/g, "/");
      while (b64.length % 4 !== 0) b64 += "=";
      const decoded = Buffer.from(b64, "base64").toString("utf8");
      const digits = decoded.replace(/[^0-9]/g, "");
      if (digits.length >= 6 && digits.length <= 20) {
        return {
          bookId: `MP_WXS_${digits}`,
          biz: b64,
          numericId: digits,
        };
      }
    } catch {}
  }

  return { bookId: "", biz: "", numericId: "" };
}

/**
 * Extract WeRead bookIds, __biz URLs, and short WeChat article URLs from arbitrary user input
 */
export function extractWeReadIdentifiersFromText(rawText) {
  const text = String(rawText || "");
  const bookIds = new Map(); // bookId -> { bookId, biz, numericId, source }
  const shortArticleUrls = [];
  const seenShort = new Set();

  // Direct MP_WXS_...
  const directRe = /\bMP_WXS_(\d{5,20})\b/gi;
  let m;
  while ((m = directRe.exec(text)) !== null) {
    const parsed = bizToWeReadBookId(m[0]);
    if (parsed.bookId && !bookIds.has(parsed.bookId)) {
      bookIds.set(parsed.bookId, { ...parsed, source: "book_id" });
    }
  }

  // Any URL or snippet with __biz=...
  const bizUrlRe = /(?:https?:\/\/mp\.weixin\.qq\.com\/[^\s"'<>|,\]]+|[?&]__biz=[A-Za-z0-9%+/=_-]+)/gi;
  while ((m = bizUrlRe.exec(text)) !== null) {
    const raw = m[0].replace(/&amp;/g, "&");
    const parsed = bizToWeReadBookId(raw);
    if (parsed.bookId && !bookIds.has(parsed.bookId)) {
      bookIds.set(parsed.bookId, { ...parsed, source: "biz_url", sampleUrl: /^https?:/i.test(raw) ? raw : "" });
    }
  }

  // Short article links (https://mp.weixin.qq.com/s/xxxxx)
  const shortRe = /https?:\/\/mp\.weixin\.qq\.com\/s\/[A-Za-z0-9_-]+/gi;
  while ((m = shortRe.exec(text)) !== null) {
    const u = m[0];
    if (!seenShort.has(u)) {
      seenShort.add(u);
      shortArticleUrls.push(u);
    }
  }

  return {
    bookIds: [...bookIds.values()],
    shortArticleUrls,
  };
}

/**
 * Locate Microsoft Edge or Google Chrome executable on the host OS
 */
export function findChromiumExecutable() {
  const envOverride = process.env.WEREAD_BROWSER_PATH || process.env.CHROME_PATH || "";
  if (envOverride && fsSync.existsSync(envOverride)) {
    return { executablePath: envOverride, browserName: path.basename(envOverride) };
  }

  const localAppData = process.env.LOCALAPPDATA || "";
  const candidates =
    process.platform === "win32"
      ? [
          { path: "C:\\Program Files (x86)\\Microsoft\\Edge\\Application\\msedge.exe", name: "Microsoft Edge" },
          { path: "C:\\Program Files\\Microsoft\\Edge\\Application\\msedge.exe", name: "Microsoft Edge" },
          ...(localAppData
            ? [{ path: path.join(localAppData, "Microsoft\\Edge\\Application\\msedge.exe"), name: "Microsoft Edge" }]
            : []),
          { path: "C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe", name: "Google Chrome" },
          { path: "C:\\Program Files (x86)\\Google\\Chrome\\Application\\chrome.exe", name: "Google Chrome" },
          ...(localAppData
            ? [{ path: path.join(localAppData, "Google\\Chrome\\Application\\chrome.exe"), name: "Google Chrome" }]
            : []),
        ]
      : process.platform === "darwin"
      ? [
          { path: "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome", name: "Google Chrome" },
          { path: "/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge", name: "Microsoft Edge" },
        ]
      : [
          { path: "/usr/bin/microsoft-edge", name: "Microsoft Edge" },
          { path: "/usr/bin/google-chrome", name: "Google Chrome" },
          { path: "/usr/bin/chromium", name: "Chromium" },
          { path: "/usr/bin/chromium-browser", name: "Chromium" },
        ];

  for (const c of candidates) {
    if (c.path && fsSync.existsSync(c.path)) {
      return { executablePath: c.path, browserName: c.name };
    }
  }
  return { executablePath: "", browserName: "" };
}

function buildInPageAbortTriggerExpr(abortToken) {
  const tokLit = JSON.stringify(String(abortToken || ""));
  return `(() => { try { const g = typeof window !== 'undefined' ? window : globalThis; const m = g && g.__wxcleanAborts; const ac = m && m[${tokLit}]; if (ac) { delete m[${tokLit}]; ac.abort(new Error('node_signal_aborted')); return true; } } catch {} return false; })()`;
}

export function buildInPageAbortRegisterJs(abortToken, controllerVar = "ac") {
  const tokLit = JSON.stringify(String(abortToken || ""));
  return `const __wxAbortKey = ${tokLit}; const __wxGlobal = typeof window !== 'undefined' ? window : globalThis; if (__wxAbortKey && __wxGlobal) { (__wxGlobal.__wxcleanAborts = __wxGlobal.__wxcleanAborts || {})[__wxAbortKey] = ${controllerVar}; }`;
}

export function buildInPageAbortCleanupJs(abortToken, controllerVar = "ac") {
  const tokLit = JSON.stringify(String(abortToken || ""));
  return `try { const __g = typeof window !== 'undefined' ? window : globalThis; if (__g && __g.__wxcleanAborts && __g.__wxcleanAborts[${tokLit}] === ${controllerVar}) delete __g.__wxcleanAborts[${tokLit}]; } catch {}`;
}

export function isQrRectAlignedWithClip(qrRect, clipRect, minCoverage = 0.85) {
  if (!qrRect || !clipRect) return false;
  const qx = Number(qrRect.x ?? qrRect.left);
  const qy = Number(qrRect.y ?? qrRect.top);
  const qw = Number(qrRect.width);
  const qh = Number(qrRect.height);
  const cx = Number(clipRect.x);
  const cy = Number(clipRect.y);
  const cw = Number(clipRect.width);
  const ch = Number(clipRect.height);
  if (![qx, qy, qw, qh, cx, cy, cw, ch].every(Number.isFinite) || qw <= 0 || qh <= 0 || cw <= 0 || ch <= 0) {
    return false;
  }
  const interW = Math.max(0, Math.min(cx + cw, qx + qw) - Math.max(cx, qx));
  const interH = Math.max(0, Math.min(cy + ch, qy + qh) - Math.max(cy, qy));
  if (interW < 60 || interH < 60) return false;
  const coverage = (interW * interH) / (qw * qh);
  return coverage >= minCoverage;
}

/**
 * Minimal CDP JSON-RPC client over Node's native WebSocket
 */
export class CdpClient {
  constructor() {
    this.ws = null;
    this.nextId = 1;
    this.pending = new Map();
    this.closed = true;
    this.lastError = null;
    this.disconnectReason = "";
    this.targetId = "";
    this._eventHandlers = new Map();
    this._closeHandlers = new Set();
    this._closeNotified = false;
  }

  on(eventMethod, fn) {
    if (!eventMethod || typeof fn !== "function") return () => {};
    let set = this._eventHandlers.get(eventMethod);
    if (!set) {
      set = new Set();
      this._eventHandlers.set(eventMethod, set);
    }
    set.add(fn);
    return () => this.off(eventMethod, fn);
  }

  off(eventMethod, fn) {
    const set = this._eventHandlers.get(eventMethod);
    if (set) {
      set.delete(fn);
      if (set.size === 0) this._eventHandlers.delete(eventMethod);
    }
  }

  onClose(fn) {
    if (typeof fn !== "function") return () => {};
    this._closeHandlers.add(fn);
    return () => this._closeHandlers.delete(fn);
  }

  _emitEvent(eventMethod, params) {
    const set = this._eventHandlers.get(eventMethod);
    if (!set || set.size === 0) return;
    for (const fn of [...set]) {
      try {
        fn(params);
      } catch {}
    }
  }

  _failAllPending(err) {
    if (this.pending.size === 0) return;
    const reasonErr = err || makeCodedError("浏览器 CDP 连接已关闭", ERROR_KINDS.CDP_DISCONNECTED);
    for (const [, entry] of this.pending) {
      clearTimeout(entry.timer);
      if (entry.cleanup) {
        try {
          entry.cleanup();
        } catch {}
      }
      entry.reject(reasonErr);
    }
    this.pending.clear();
  }

  _notifyClose(err) {
    if (this._closeNotified) return;
    this._closeNotified = true;
    for (const fn of [...this._closeHandlers]) {
      try {
        fn(err);
      } catch {}
    }
  }

  async connect(wsUrl, timeoutMs = 10000, { signal = null } = {}) {
    if (typeof WebSocket !== "function") {
      throw new Error("当前 Node.js 环境不支持原生 WebSocket（需 Node 22+）");
    }
    if (signal?.aborted) {
      throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
    }
    if (this.ws) {
      this.close();
    }
    this.lastError = null;
    this.disconnectReason = "";
    this._closeNotified = false;

    return new Promise((resolve, reject) => {
      let settled = false;
      const ws = new WebSocket(wsUrl);
      this.ws = ws;
      this.closed = false;

      let onAbort = null;
      const cleanupAbort = () => {
        if (signal && onAbort) {
          signal.removeEventListener("abort", onAbort);
          onAbort = null;
        }
      };

      const timer = setTimeout(() => {
        if (settled) return;
        settled = true;
        cleanupAbort();
        const err = makeCodedError(`连接浏览器 CDP 超时 (${timeoutMs}ms)`, ERROR_KINDS.CDP_TIMEOUT);
        if (this.ws === ws) {
          this.closed = true;
          this.lastError = err;
          this.disconnectReason = err.message;
          this.ws = null;
        }
        try {
          ws.close();
        } catch {}
        reject(err);
      }, timeoutMs);

      if (signal) {
        onAbort = () => {
          if (settled) return;
          settled = true;
          clearTimeout(timer);
          cleanupAbort();
          const err = makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
          if (this.ws === ws) {
            this.closed = true;
            this.lastError = err;
            this.disconnectReason = err.message;
            this.ws = null;
          }
          try {
            ws.close();
          } catch {}
          reject(err);
        };
        signal.addEventListener("abort", onAbort, { once: true });
      }

      ws.addEventListener("open", () => {
        if (this.ws !== ws) {
          if (!settled) {
            settled = true;
            clearTimeout(timer);
            cleanupAbort();
            reject(makeCodedError("CDP 连接已被新连接替代", ERROR_KINDS.CDP_DISCONNECTED));
          }
          try {
            ws.close();
          } catch {}
          return;
        }
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        cleanupAbort();
        this.closed = false;
        this.lastError = null;
        this.disconnectReason = "";
        resolve();
      });

      ws.addEventListener("error", (ev) => {
        if (this.ws !== ws) {
          if (!settled) {
            settled = true;
            clearTimeout(timer);
            cleanupAbort();
            reject(makeCodedError("CDP 连接已被新连接替代", ERROR_KINDS.CDP_DISCONNECTED));
          }
          return;
        }
        const err = makeCodedError(
          ev?.message || ev?.error?.message || "连接浏览器 CDP WebSocket 失败",
          ERROR_KINDS.CDP_DISCONNECTED
        );
        this.lastError = err;
        if (!settled) {
          settled = true;
          clearTimeout(timer);
          cleanupAbort();
          this.closed = true;
          this.disconnectReason = err.message;
          this.ws = null;
          try {
            ws.close();
          } catch {}
          reject(err);
          return;
        }
        this.closed = true;
        this.disconnectReason = err.message;
        this._failAllPending(err);
        this._notifyClose(err);
        try {
          ws.close();
        } catch {}
      });

      ws.addEventListener("message", (event) => {
        if (this.ws !== ws) return;
        try {
          const msg = JSON.parse(String(event.data));
          if (msg.id && this.pending.has(msg.id)) {
            const entry = this.pending.get(msg.id);
            this.pending.delete(msg.id);
            clearTimeout(entry.timer);
            if (entry.cleanup) {
              try {
                entry.cleanup();
              } catch {}
            }
            if (msg.error) {
              entry.reject(
                Object.assign(new Error(msg.error.message || JSON.stringify(msg.error)), {
                  cdpCode: msg.error.code,
                })
              );
            } else {
              entry.resolve(msg.result);
            }
          } else if (msg.method) {
            this._emitEvent(msg.method, msg.params);
            const isTargetDestroyed =
              msg.method === "Target.targetDestroyed" &&
              (!this.targetId || msg.params?.targetId === this.targetId);
            const isTargetCrashed =
              msg.method === "Target.targetCrashed" &&
              (!this.targetId || !msg.params?.targetId || msg.params.targetId === this.targetId);
            if (
              msg.method === "Inspector.detached" ||
              msg.method === "Inspector.targetCrashed" ||
              isTargetCrashed ||
              isTargetDestroyed
            ) {
              const reason = msg.method + (msg.params?.reason ? `: ${msg.params.reason}` : "");
              const err = makeCodedError(`浏览器 CDP 目标已断开 (${reason})`, ERROR_KINDS.CDP_DISCONNECTED);
              this.lastError = err;
              this.disconnectReason = reason;
              this.closed = true;
              this._failAllPending(err);
              this._notifyClose(err);
              try {
                ws.close();
              } catch {}
            }
          }
        } catch {}
      });

      ws.addEventListener("close", () => {
        if (this.ws !== ws) {
          if (!settled) {
            settled = true;
            clearTimeout(timer);
            cleanupAbort();
            reject(makeCodedError("CDP 连接已关闭", ERROR_KINDS.CDP_DISCONNECTED));
          }
          return;
        }
        this.closed = true;
        this.ws = null;
        const err = this.lastError || makeCodedError("浏览器 CDP 连接已关闭", ERROR_KINDS.CDP_DISCONNECTED);
        if (!this.disconnectReason) this.disconnectReason = err.message;
        if (!settled) {
          settled = true;
          clearTimeout(timer);
          cleanupAbort();
          reject(err);
        }
        this._failAllPending(err);
        this._notifyClose(err);
      });
    });
  }

  send(method, params = {}, timeoutMs = 30000, { signal = null } = {}) {
    if (signal?.aborted) {
      return Promise.reject(makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED));
    }
    const wsOpen = typeof WebSocket === "undefined" || this.ws?.readyState === WebSocket.OPEN;
    if (!this.ws || this.closed || !wsOpen) {
      return Promise.reject(makeCodedError("CDP 连接未建立或已关闭", ERROR_KINDS.CDP_DISCONNECTED));
    }
    const id = this.nextId++;
    return new Promise((resolve, reject) => {
      let onAbort = null;
      const cleanup = () => {
        if (signal && onAbort) {
          signal.removeEventListener("abort", onAbort);
          onAbort = null;
        }
      };
      const timer = setTimeout(() => {
        this.pending.delete(id);
        cleanup();
        reject(makeCodedError(`CDP 指令超时: ${method}`, ERROR_KINDS.CDP_TIMEOUT, { method }));
      }, timeoutMs);
      if (signal) {
        onAbort = () => {
          this.pending.delete(id);
          clearTimeout(timer);
          cleanup();
          reject(makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED));
        };
        signal.addEventListener("abort", onAbort, { once: true });
      }
      this.pending.set(id, { resolve, reject, timer, cleanup });
      try {
        this.ws.send(JSON.stringify({ id, method, params }));
      } catch (err) {
        clearTimeout(timer);
        this.pending.delete(id);
        cleanup();
        if (err && typeof err === "object" && !err.code) {
          err.code = ERROR_KINDS.CDP_DISCONNECTED;
          err.errorKind = ERROR_KINDS.CDP_DISCONNECTED;
        }
        reject(err);
      }
    });
  }

  async ping(timeoutMs = 3000, { signal = null } = {}) {
    if (signal?.aborted) {
      throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
    }
    if (!this.ws || this.closed) return false;
    try {
      const res = await this.send(
        "Runtime.evaluate",
        { expression: "1", awaitPromise: false, returnByValue: true },
        timeoutMs,
        { signal }
      );
      return res?.result?.value === 1;
    } catch (err) {
      if (signal?.aborted || err?.code === ERROR_KINDS.ABORTED || err?.errorKind === ERROR_KINDS.ABORTED) {
        throw err?.code === ERROR_KINDS.ABORTED ? err : makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
      }
      return false;
    }
  }

  async evaluate(
    expression,
    { awaitPromise = true, returnByValue = true, timeoutMs = 30000, signal = null, abortToken = "" } = {}
  ) {
    if (signal?.aborted) {
      throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
    }
    let res;
    try {
      res = await this.send(
        "Runtime.evaluate",
        {
          expression,
          awaitPromise,
          returnByValue,
        },
        timeoutMs,
        { signal }
      );
    } catch (err) {
      if (err?.code === ERROR_KINDS.ABORTED || signal?.aborted) {
        if (!this.closed) {
          let inPageAborted = false;
          if (abortToken) {
            inPageAborted = await this.send(
              "Runtime.evaluate",
              {
                expression: buildInPageAbortTriggerExpr(abortToken),
                awaitPromise: false,
                returnByValue: true,
              },
              350
            )
              .then((r) => Boolean(r?.result?.value))
              .catch(() => false);
          }
          if (!abortToken || !inPageAborted) {
            await this.send("Runtime.terminateExecution", {}, 350).catch(() => {});
          }
        }
        throw err?.code === ERROR_KINDS.ABORTED ? err : makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
      }
      if (err?.code === ERROR_KINDS.CDP_TIMEOUT && !this.closed) {
        await this.send("Runtime.terminateExecution", {}, 2500, { signal }).catch(() => {});
        if (signal?.aborted) {
          throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
        }
        let alive = false;
        try {
          alive = await this.ping(2500, { signal });
        } catch (pingErr) {
          if (signal?.aborted || pingErr?.code === ERROR_KINDS.ABORTED || pingErr?.errorKind === ERROR_KINDS.ABORTED) {
            throw pingErr?.code === ERROR_KINDS.ABORTED
              ? pingErr
              : makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
          }
        }
        if (signal?.aborted) {
          throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
        }
        if (!alive) {
          this.unresponsiveTarget = true;
          this.disconnectReason = "Runtime.evaluate 超时且目标无响应";
          this.lastError = err;
          this.close();
        }
      }
      throw err;
    }
    if (res?.exceptionDetails) {
      const desc =
        res.exceptionDetails.exception?.description ||
        res.exceptionDetails.text ||
        "页面脚本执行异常";
      throw new Error(desc);
    }
    return res?.result?.value;
  }

  close() {
    this.closed = true;
    const err = this.lastError || makeCodedError("浏览器 CDP 连接已关闭", ERROR_KINDS.CDP_DISCONNECTED);
    this._failAllPending(err);
    this._notifyClose(err);
    if (this.ws) {
      try {
        this.ws.close();
      } catch {}
      this.ws = null;
    }
    this._eventHandlers.clear();
    this._closeHandlers.clear();
  }
}

export async function fetchCdpJson(endpointPath, { timeoutMs = 1500, port = WEREAD_CDP_PORT, signal = null } = {}) {
  if (signal?.aborted) return null;
  const controller = new AbortController();
  const startedAt = Date.now();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  const reqSignal = signal ? AbortSignal.any([signal, controller.signal]) : controller.signal;
  try {
    const res = await fetch(`http://127.0.0.1:${port}${endpointPath}`, {
      signal: reqSignal,
    });
    if (!res.ok) {
      const cancelFn = res.body?.cancel;
      if (typeof cancelFn === "function") {
        const remainingMs = Math.max(0, timeoutMs - (Date.now() - startedAt));
        const capMs = Math.min(150, remainingMs);
        if (capMs > 0 && !reqSignal.aborted) {
          let cancelTimer = null;
          let onReqAbort = null;
          const cancelPromise = Promise.resolve()
            .then(() => cancelFn.call(res.body))
            .catch(() => {});
          await Promise.race([
            cancelPromise,
            new Promise((resolve) => {
              cancelTimer = setTimeout(resolve, capMs);
              onReqAbort = () => resolve();
              reqSignal.addEventListener("abort", onReqAbort, { once: true });
            }),
          ]);
          if (cancelTimer) clearTimeout(cancelTimer);
          if (onReqAbort) {
            try {
              reqSignal.removeEventListener("abort", onReqAbort);
            } catch {}
          }
        }
      }
      return null;
    }
    return await res.json();
  } catch {
    return null;
  } finally {
    clearTimeout(timer);
  }
}

function psSingleQuote(s) {
  return `'${String(s).replace(/'/g, "''")}'`;
}

/**
 * On Windows, background Node daemons inherit SW_HIDE, which causes direct spawn()
 * of msedge.exe to create an invisible window (MainWindowHandle == 0).
 * Using PowerShell Start-Process -WindowStyle Normal guarantees a real visible desktop window.
 */
export async function launchVisibleBrowserProcess(executablePath, launchArgs) {
  if (process.platform === "win32") {
    const quotedArgs = launchArgs
      .map((a) => {
        // Quote argument values containing spaces/non-ASCII safely for CreateProcess
        const needsInnerQuote = /[\s"]/.test(a);
        const val = needsInnerQuote ? `"${a.replace(/"/g, '\\"')}"` : a;
        return psSingleQuote(val);
      })
      .join(", ");
    const psScript = `$argList = @(${quotedArgs}); Start-Process -FilePath ${psSingleQuote(
      executablePath
    )} -ArgumentList $argList -WindowStyle Normal`;
    await execFileAsync(
      "powershell.exe",
      ["-NoProfile", "-NonInteractive", "-WindowStyle", "Hidden", "-Command", psScript],
      { timeout: 10000, windowsHide: true }
    );
    return;
  }

  const child = spawn(executablePath, launchArgs, {
    detached: true,
    stdio: "ignore",
  });
  child.unref();
}

/**
 * Check if the running CDP browser actually has a visible desktop HWND on Windows,
 * and restore/bring it to the foreground. Returns { visible, hwnd, pid }.
 */
export async function ensureWindowsWindowVisibleAndFront(port = WEREAD_CDP_PORT) {
  if (process.platform !== "win32") return { visible: true, hwnd: 0, pid: 0 };
  const psScript = `
$ErrorActionPreference = 'SilentlyContinue'
Add-Type @"
using System;
using System.Runtime.InteropServices;
public class Win32FocusHelper {
  [DllImport("user32.dll")] public static extern bool ShowWindowAsync(IntPtr hWnd, int nCmdShow);
  [DllImport("user32.dll")] public static extern bool SetForegroundWindow(IntPtr hWnd);
  [DllImport("user32.dll")] public static extern bool BringWindowToTop(IntPtr hWnd);
}
"@
$procs = Get-CimInstance Win32_Process | Where-Object {
  ($_.Name -eq 'msedge.exe' -or $_.Name -eq 'chrome.exe') -and
  $_.CommandLine -like '*--remote-debugging-port=${port}*' -and
  $_.CommandLine -notlike '*--type=*'
}
$found = $null
foreach ($p in $procs) {
  $gp = Get-Process -Id $p.ProcessId
  if ($gp) {
    $h = [int64]$gp.MainWindowHandle
    if ($h -ne 0) {
      [Win32FocusHelper]::ShowWindowAsync($gp.MainWindowHandle, 9) | Out-Null
      [Win32FocusHelper]::BringWindowToTop($gp.MainWindowHandle) | Out-Null
      [Win32FocusHelper]::SetForegroundWindow($gp.MainWindowHandle) | Out-Null
      $found = @{ visible = $true; hwnd = $h; pid = $gp.Id; title = $gp.MainWindowTitle }
      break
    } elseif (-not $found) {
      $found = @{ visible = $false; hwnd = 0; pid = $gp.Id; title = '' }
    }
  }
}
if ($found) { $found | ConvertTo-Json -Compress } else { '{"visible":false,"hwnd":0,"pid":0}' }
`;
  try {
    const { stdout } = await execFileAsync(
      "powershell.exe",
      ["-NoProfile", "-NonInteractive", "-WindowStyle", "Hidden", "-Command", psScript],
      { timeout: 6000, windowsHide: true }
    );
    return JSON.parse((stdout || "").trim() || '{"visible":false,"hwnd":0,"pid":0}');
  } catch {
    return { visible: true, hwnd: 0, pid: 0 };
  }
}

async function stopHiddenWeReadBrowserOnWindows(port = WEREAD_CDP_PORT) {
  if (process.platform !== "win32") return;
  const psScript = `
Get-CimInstance Win32_Process | Where-Object {
  ($_.Name -eq 'msedge.exe' -or $_.Name -eq 'chrome.exe') -and
  $_.CommandLine -like '*--remote-debugging-port=${port}*'
} | ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }
`;
  await execFileAsync(
    "powershell.exe",
    ["-NoProfile", "-NonInteractive", "-WindowStyle", "Hidden", "-Command", psScript],
    { timeout: 6000, windowsHide: true }
  ).catch(() => {});
  await abortableSleep(700);
}

export function buildCdpLaunchArgs({
  port = WEREAD_CDP_PORT,
  profileDir = WEREAD_PROFILE_DIR,
  originUrl = `${WEREAD_ORIGIN}/`,
  windowPosition = "120,80",
  windowSize = "1180,820",
} = {}) {
  const p = Number(port) || WEREAD_CDP_PORT;
  return [
    `--remote-debugging-port=${p}`,
    "--remote-debugging-address=127.0.0.1",
    `--remote-allow-origins=http://127.0.0.1:${p}`,
    `--user-data-dir=${profileDir}`,
    "--disable-extensions",
    "--no-first-run",
    "--no-default-browser-check",
    "--disable-background-timer-throttling",
    "--disable-backgrounding-occluded-windows",
    "--disable-renderer-backgrounding",
    "--disable-features=CalculateNativeWinOcclusion",
    "--new-window",
    `--window-position=${windowPosition}`,
    `--window-size=${windowSize}`,
    originUrl,
  ];
}

export const buildWeReadLaunchArgs = buildCdpLaunchArgs;

/**
 * Ensure our dedicated Edge/Chrome browser instance is running with remote debugging enabled.
 */
export async function ensureCdpBrowserRunning({
  autoLaunch = true,
  ensureVisible = false,
  port = WEREAD_CDP_PORT,
  signal = null,
} = {}) {
  if (signal?.aborted) {
    throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
  }
  const existing = await fetchCdpJson("/json/version", { timeoutMs: 900, port, signal });
  if (signal?.aborted) {
    throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
  }
  if (existing && existing.webSocketDebuggerUrl) {
    if (ensureVisible && process.platform === "win32") {
      await ensureWindowsWindowVisibleAndFront(port).catch(() => {});
    }
    return { running: true, launchedNow: false, version: existing };
  }

  if (!autoLaunch) {
    return { running: false, launchedNow: false, version: null };
  }

  const { executablePath, browserName } = findChromiumExecutable();
  if (!executablePath) {
    throw new Error(
      "未在本机找到 Microsoft Edge 或 Google Chrome，请安装 Edge/Chrome 或设置环境变量 WEREAD_BROWSER_PATH"
    );
  }

  await fs.mkdir(WEREAD_PROFILE_DIR, { recursive: true });
  if (signal?.aborted) {
    throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
  }

  const launchArgs = buildCdpLaunchArgs({
    port,
    profileDir: WEREAD_PROFILE_DIR,
    originUrl: `${WEREAD_ORIGIN}/`,
  });

  await launchVisibleBrowserProcess(executablePath, launchArgs);

  // Wait up to 15 seconds for CDP port to come alive
  const deadline = Date.now() + 15000;
  while (Date.now() < deadline) {
    if (signal?.aborted) {
      throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
    }
    await abortableSleep(300, signal);
    if (signal?.aborted) {
      throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
    }
    const ver = await fetchCdpJson("/json/version", { timeoutMs: 900, port, signal });
    if (signal?.aborted) {
      throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
    }
    if (ver && ver.webSocketDebuggerUrl) {
      if (ensureVisible && process.platform === "win32") {
        await abortableSleep(500, signal);
        await ensureWindowsWindowVisibleAndFront(port);
      }
      return { running: true, launchedNow: true, browserName, version: ver, windowVisible: true };
    }
  }

  throw new Error(
    `已尝试启动 ${browserName}，但在 15 秒内未能连上本地调试端口 127.0.0.1:${port}。请关闭可能残留的独立微信读书窗口后重试。`
  );
}

function classifyWeReadUserProbeResult(probe, { targetVid = "" } = {}) {
  if (!probe) {
    return {
      ok: false,
      kind: "probe_failed",
      errorKind: ERROR_KINDS.NETWORK_ERROR,
      verifyRequired: false,
      rateLimited: false,
      errCode: 0,
      errMsg: "HTTP 0",
    };
  }
  const status = Number(probe.status || 0);
  const textSample = String(probe.text || probe.textHead || "");
  const jsonSig = extractJsonErrorSignals(
    probe.data && typeof probe.data === "object" ? probe.data : textSample
  );
  const errCode = jsonSig.primaryCode;
  const rawMsg = jsonSig.primaryMsg || String(probe.error || "");
  const softFromText = textSample ? detectWeReadSoftError(textSample) : { isError: false, kind: null, message: "" };
  const softFromMsg = rawMsg ? detectWeReadSoftError(rawMsg) : { isError: false, kind: null, message: "" };

  const hasPartialVerifyCode = /"(?:errCode|errcode|ret)"\s*:\s*"?-2041"?(?=\s*[,}\s]|$)/.test(textSample);
  const hasPartialRateCode = /"(?:errCode|errcode|ret)"\s*:\s*"?(?:-2013|200013)"?(?=\s*[,}\s]|$)/.test(textSample);

  if (
    probe.verifyRequired ||
    isWechatVerifyUrl(probe.finalUrl) ||
    jsonSig.hasVerify ||
    hasPartialVerifyCode ||
    softFromText.kind === "verify_required" ||
    softFromMsg.kind === "verify_required" ||
    /环境异常|ErrorNeedVerify|secitptpage\/verify/i.test(`${rawMsg}\n${textSample}`)
  ) {
    return {
      ok: false,
      kind: "verify_required",
      errorKind: ERROR_KINDS.VERIFY_REQUIRED,
      verifyRequired: true,
      rateLimited: false,
      errCode: -2041,
      errMsg: formatWeReadErrMsg(-2041, jsonSig.verifyMessage || rawMsg || softFromText.message),
    };
  }

  if (
    status === 429 ||
    probe.rateLimited ||
    probe.softRateLimit ||
    jsonSig.hasRateLimit ||
    hasPartialRateCode ||
    softFromText.kind === "rate_limit" ||
    softFromMsg.kind === "rate_limit"
  ) {
    const code = jsonSig.rateCode ?? (hasPartialRateCode ? -2013 : 429);
    const isHardRate = status === 429 || jsonSig.rateCode !== null || hasPartialRateCode;
    const isSoftRateLimit =
      !isHardRate &&
      Boolean(probe.softRateLimit || softFromText.kind === "rate_limit" || softFromMsg.kind === "rate_limit");
    return {
      ok: false,
      kind: "rate_limit",
      errorKind: ERROR_KINDS.RATE_LIMIT,
      verifyRequired: false,
      rateLimited: true,
      softRateLimit: isSoftRateLimit,
      errCode: code,
      errMsg: formatWeReadErrMsg(code, jsonSig.rateMessage || rawMsg || softFromText.message),
    };
  }

  if (jsonSig.hasAuthExpired || status === 401) {
    const authCode = jsonSig.authCode;
    return {
      ok: false,
      kind: "auth_expired",
      errorKind: ERROR_KINDS.AUTH_EXPIRED,
      verifyRequired: false,
      rateLimited: false,
      errCode: authCode ?? 401,
      errMsg: formatWeReadErrMsg(authCode ?? -2012, rawMsg),
    };
  }

  if (status === 403) {
    return {
      ok: false,
      kind: "forbidden",
      errorKind: ERROR_KINDS.NETWORK_ERROR,
      verifyRequired: false,
      rateLimited: false,
      errCode: 403,
      errMsg: rawMsg ? `微信读书拒绝访问 (HTTP 403: ${rawMsg})` : "微信读书拒绝访问 (HTTP 403)",
    };
  }

  if (
    status === 0 ||
    probe.aborted ||
    status >= 500 ||
    !probe.data ||
    typeof probe.data !== "object" ||
    Array.isArray(probe.data) ||
    status >= 400
  ) {
    return {
      ok: false,
      kind: "probe_failed",
      errorKind: classifyCdpOrNetworkError(probe) || ERROR_KINDS.NETWORK_ERROR,
      verifyRequired: false,
      rateLimited: false,
      errCode: status || 0,
      errMsg: probe.error || `HTTP ${status || 0}`,
    };
  }

  if (errCode && errCode !== 0) {
    return {
      ok: false,
      kind: "probe_failed",
      errorKind: ERROR_KINDS.NETWORK_ERROR,
      verifyRequired: false,
      rateLimited: false,
      errCode,
      errMsg: formatWeReadErrMsg(errCode, rawMsg),
    };
  }

  const rawUserVid = probe.data.userVid ?? probe.data.vid ?? probe.data.user?.userVid ?? probe.data.user?.vid;
  const userVidStr = rawUserVid !== undefined && rawUserVid !== null ? String(rawUserVid).trim() : "";
  if (!userVidStr || userVidStr === "0") {
    return {
      ok: false,
      kind: "probe_failed",
      errorKind: ERROR_KINDS.NETWORK_ERROR,
      verifyRequired: false,
      rateLimited: false,
      errCode: 0,
      errMsg: "微信读书 /web/user 返回空或缺少用户身份字段",
    };
  }
  const expectedVidStr = targetVid ? String(targetVid).trim() : "";
  if (expectedVidStr && userVidStr !== expectedVidStr) {
    return {
      ok: false,
      kind: "probe_failed",
      errorKind: ERROR_KINDS.NETWORK_ERROR,
      verifyRequired: false,
      rateLimited: false,
      errCode: 0,
      errMsg: `微信读书 /web/user 返回账号 vid (${userVidStr}) 与当前会话 (${expectedVidStr}) 不一致`,
    };
  }

  return { ok: true, kind: "ok", errorKind: null };
}

export const IN_PAGE_BOUNDED_BODY_JS = `
const readBoundedBody = async (res, ac, waitMs = 3000, maxBytes = 65536) => {
  if (res && res.body && typeof res.body.getReader === 'function') {
    const reader = res.body.getReader();
    const parts = [];
    let total = 0;
    let timedOut = false;
    let bTimer = null;
    let onSignalAbort = null;
    const dec = typeof TextDecoder === 'function' ? new TextDecoder('utf-8', { fatal: false }) : null;
    const appendChunk = (u8) => {
      if (!u8 || !u8.byteLength) return;
      const take = u8.byteLength > (maxBytes - total) ? u8.subarray(0, maxBytes - total) : u8;
      total += take.byteLength;
      if (dec) {
        parts.push(dec.decode(take, { stream: true }));
      } else {
        let s = '';
        for (let idx = 0; idx < take.length; idx++) s += String.fromCharCode(take[idx]);
        parts.push(s);
      }
    };
    let cancelPromise = null;
    const triggerCancelReader = () => {
      if (!cancelPromise) {
        try {
          cancelPromise = Promise.resolve(reader.cancel()).catch(() => {});
        } catch {
          cancelPromise = Promise.resolve();
        }
      }
      return cancelPromise;
    };
    const boundedCancelReader = async () => {
      const p = triggerCancelReader();
      let cTimer = null;
      try {
        await Promise.race([
          p,
          new Promise((resolve) => {
            cTimer = setTimeout(resolve, 100);
          })
        ]);
      } finally {
        if (cTimer) clearTimeout(cTimer);
      }
    };
    const abortTimeoutPromise = new Promise((resolve) => {
      const triggerTimeout = () => {
        if (timedOut) return;
        timedOut = true;
        triggerCancelReader();
        try { ac && ac.abort(new Error('rate_limit_body_timeout')); } catch {}
        resolve({ timedOut: true });
      };
      onSignalAbort = triggerTimeout;
      if (ac && ac.signal) {
        if (ac.signal.aborted) {
          triggerTimeout();
          return;
        }
        ac.signal.addEventListener('abort', onSignalAbort, { once: true });
      }
      if (waitMs > 0) {
        bTimer = setTimeout(triggerTimeout, waitMs);
      }
    });
    try {
      while (total < maxBytes) {
        const step = await Promise.race([
          reader.read().then((r) => ({ read: r })),
          abortTimeoutPromise
        ]);
        if (step && step.timedOut) break;
        const r = step && step.read;
        if (!r || r.done) break;
        appendChunk(r.value);
      }
      if (dec) parts.push(dec.decode());
    } catch {
      timedOut = true;
    } finally {
      if (bTimer) clearTimeout(bTimer);
      if (ac && ac.signal && onSignalAbort) {
        try { ac.signal.removeEventListener('abort', onSignalAbort); } catch {}
      }
      await boundedCancelReader();
      try { reader.releaseLock && reader.releaseLock(); } catch {}
      if (timedOut) {
        try { ac && ac.abort(new Error('rate_limit_body_timeout')); } catch {}
      }
    }
    if (!timedOut && ac && ac.signal && ac.signal.aborted) {
      timedOut = true;
    }
    return { text: parts.join(''), timedOut };
  }
  let bTimer = null;
  let timedOut = false;
  let onSignalAbort = null;
  try {
    const txt = await Promise.race([
      res.text(),
      new Promise((_, rej) => {
        const triggerTimeout = () => {
          if (timedOut) return;
          timedOut = true;
          try { ac && ac.abort(new Error('rate_limit_body_timeout')); } catch {}
          try { res.body && typeof res.body.cancel === 'function' && res.body.cancel().catch(() => {}); } catch {}
          rej(new Error('rate_limit_body_timeout'));
        };
        onSignalAbort = triggerTimeout;
        if (ac && ac.signal) {
          if (ac.signal.aborted) {
            triggerTimeout();
            return;
          }
          ac.signal.addEventListener('abort', onSignalAbort, { once: true });
        }
        if (waitMs > 0) {
          bTimer = setTimeout(triggerTimeout, waitMs);
        }
      })
    ]);
    return { text: String(txt || '').slice(0, maxBytes), timedOut: false };
  } catch {
    try { res.body && typeof res.body.cancel === 'function' && res.body.cancel().catch(() => {}); } catch {}
    return { text: '', timedOut: true };
  } finally {
    if (bTimer) clearTimeout(bTimer);
    if (ac && ac.signal && onSignalAbort) {
      try { ac.signal.removeEventListener('abort', onSignalAbort); } catch {}
    }
  }
};
`;

export const IN_PAGE_SNIPPET_EXTRACT_JS = `
const extractRiskSnippets = (rawText) => {
  const s = String(rawText || '');
  const textNoStyle = s.replace(/<style\\b[^>]*>[\\s\\S]*?<\\/style>/gi, ' ');
  const verifyMatch = textNoStyle.match(/.{0,200}(?:secitptpage\\/verify|环境异常|完成验证后即可继续访问|去验证|ErrorNeedVerify|verify_required|"(?:errCode|errcode|ret)"\\s*:\\s*"?-2041"?(?=\\s*[,}\\s]|$)).{0,200}/is);
  const rateMatch = textNoStyle.match(/.{0,160}(?:操作频繁|操作过于频繁|请求过于频繁|访问过于频繁|系统繁忙，请稍后再试|请稍后再试|该内容已被发布者删除|此内容因违规无法查看|内容已被删除|该公众号已被屏蔽|"(?:errCode|errcode|ret)"\\s*:\\s*"?(?:-2013|200013)"?(?=\\s*[,}\\s]|$))[^<]{0,60}/is);
  const hasArticleDom = /\\bid\\s*=\\s*["'](?:js_content|activity-name)["']/i.test(s);
  return {
    verifySnippet: verifyMatch ? verifyMatch[0] : '',
    rateLimitSnippet: rateMatch ? rateMatch[0] : '',
    hasArticleDom,
  };
};
`;

function classifyInPageFetchError(result, label = "微信读书接口") {
  const rawHead = String(result?.textHead || result?.text || "");
  const rawFull = String(result?.text || result?.textHead || "");
  const trimmedHead = rawHead.trim();
  const statusNum = Number(result?.status || 0);
  const hasArticleDom =
    Boolean(result?.hasArticleDom) ||
    /\bid\s*=\s*["'](?:js_content|activity-name)["']/i.test(rawFull);
  const isArticleHtml200 =
    statusNum > 0 && statusNum < 400 && !trimmedHead.startsWith("{") && hasArticleDom;

  let verifySoftKind =
    isWechatVerifyUrl(result?.finalUrl) || isWechatVerifyUrl(result?.redirectLocation)
      ? "verify_required"
      : null;
  if (verifySoftKind) {
    // Redirected directly to WeChat verify URL (e.g. secitptpage/verify)
  } else if (isArticleHtml200) {
    const hasClosedJs = Boolean(extractBalancedElementById(rawFull, "js_content"));
    if (hasClosedJs) {
      verifySoftKind = detectWeReadSoftError(rawFull).kind;
    } else if (rawFull) {
      const jsIdx = rawFull.search(/<[a-zA-Z0-9-]+\b[^>]*\bid\s*=\s*["']js_content["']/i);
      const outerHead = jsIdx > 0 ? rawFull.slice(0, jsIdx) : "";
      if (outerHead) {
        verifySoftKind = detectWeReadSoftError(outerHead).kind;
      }
    }
  } else {
    const sample = String(result?.verifySnippet || rawHead);
    if (
      sample &&
      (detectWeReadSoftError(sample).kind === "verify_required" ||
        /secitptpage\/verify|ErrorNeedVerify|verify_required|环境异常|完成验证后即可继续访问/i.test(sample) ||
        /"(?:errCode|errcode|ret)"\s*:\s*"?-2041"?(?=\s*[,}\s]|$)/.test(sample))
    ) {
      verifySoftKind = "verify_required";
    }
  }

  if (verifySoftKind === "verify_required") {
    return {
      ok: false,
      status: result?.status || 429,
      httpStatus: result?.status || 429,
      errCode: -2041,
      verifyRequired: true,
      rateLimited: false,
      errorKind: ERROR_KINDS.VERIFY_REQUIRED,
      errMsg: formatWeReadErrMsg(-2041),
    };
  }
  const rateSample = isArticleHtml200
    ? ""
    : String(result?.rateLimitSnippet || rawHead);
  const rateSoft = rateSample ? detectWeReadSoftError(rateSample) : { isError: false, kind: null, message: "" };
  const rateCodeMatch =
    !isArticleHtml200 && rateSample
      ? rateSample.match(/"(?:errCode|errcode|ret)"\s*:\s*"?(-2013|200013)"?(?=\s*[,}\s]|$)/)
      : null;
  const hasPartialRateCode = Boolean(rateCodeMatch);
  if (
    result?.status === 429 ||
    result?.rateLimited ||
    hasPartialRateCode ||
    rateSoft.kind === "rate_limit" ||
    (!isArticleHtml200 && /操作频繁|操作过于频繁|请求过于频繁|访问过于频繁/.test(rateSample))
  ) {
    const actualHttpStatus = Number(result?.status || 0);
    const errCode = rateCodeMatch ? Number(rateCodeMatch[1]) : actualHttpStatus === 429 ? 429 : -2013;
    const isSoft = !hasPartialRateCode && actualHttpStatus !== 429 && !result?.rateLimited;
    return {
      ok: false,
      status: 429,
      httpStatus: actualHttpStatus || 429,
      errCode,
      softRateLimit: isSoft,
      rateLimited: true,
      errorKind: ERROR_KINDS.RATE_LIMIT,
      errMsg: hasPartialRateCode ? formatWeReadErrMsg(errCode) : rateSoft.message || formatWeReadErrMsg(errCode),
    };
  }
  const errStr = String(result?.error || "");
  if (result?.aborted) {
    return {
      ok: false,
      status: 0,
      errCode: -1,
      isTimeout: true,
      errorKind: ERROR_KINDS.NETWORK_ERROR,
      errMsg: `${label}请求超时`,
    };
  }
  if (/Failed to fetch|ERR_CONNECTION_CLOSED|ERR_CONNECTION_RESET|ECONNRESET/i.test(errStr)) {
    return {
      ok: false,
      status: result?.status || 0,
      errCode: -1,
      errorKind: ERROR_KINDS.NETWORK_CLOSED,
      errMsg:
        "连接被微信读书服务器断开（net::ERR_CONNECTION_CLOSED），通常为短时频控冷却，请等待 5~15 分钟后再继续（已归档篇目会自动跳过）",
    };
  }
  return {
    ok: false,
    status: result?.status || 0,
    errCode: -1,
    ...(result?.redirectBlocked ? { redirectBlocked: true, nonRetryable: true } : {}),
    errorKind: ERROR_KINDS.NETWORK_ERROR,
    errMsg: errStr || `${label}请求失败`,
  };
}

export function attachCdpVerifyRedirectGuard(cdp, abortToken = "") {
  if (!cdp || typeof cdp.on !== "function") {
    return {
      get verifyRedirected() {
        return false;
      },
      get verifyUrl() {
        return "";
      },
      dispose() {},
    };
  }
  let verifyRedirected = false;
  let verifyUrl = "";
  const trigger = (candidateUrl) => {
    const u = String(candidateUrl || "").trim();
    if (!u || !isWechatVerifyUrl(u)) return;
    verifyRedirected = true;
    if (!verifyUrl) verifyUrl = u;
    if (abortToken && !cdp.closed) {
      cdp
        .send(
          "Runtime.evaluate",
          {
            expression: buildInPageAbortTriggerExpr(abortToken),
            awaitPromise: false,
            returnByValue: true,
          },
          350
        )
        .catch(() => {});
    }
  };
  const getLoc = (headers) => {
    if (!headers || typeof headers !== "object") return "";
    return String(headers.location || headers.Location || "").trim();
  };
  const offReq = cdp.on("Network.requestWillBeSent", (params) => {
    const reqUrl = params?.request?.url;
    const redirLoc = getLoc(params?.redirectResponse?.headers);
    if (isWechatVerifyUrl(reqUrl)) trigger(reqUrl);
    else if (isWechatVerifyUrl(redirLoc)) trigger(redirLoc);
  });
  const offRes = cdp.on("Network.responseReceived", (params) => {
    const resUrl = params?.response?.url;
    const loc = getLoc(params?.response?.headers);
    if (isWechatVerifyUrl(resUrl)) trigger(resUrl);
    else if (isWechatVerifyUrl(loc)) trigger(loc);
  });
  const offExtra = cdp.on("Network.responseReceivedExtraInfo", (params) => {
    const loc = getLoc(params?.headers);
    if (isWechatVerifyUrl(loc)) trigger(loc);
  });
  return {
    get verifyRedirected() {
      return verifyRedirected;
    },
    get verifyUrl() {
      return verifyUrl;
    },
    dispose() {
      try {
        offReq();
      } catch {}
      try {
        offRes();
      } catch {}
      try {
        offExtra();
      } catch {}
    },
  };
}

async function readFileUtf8Abortable(filePath, signal = null) {
  if (signal?.aborted) {
    throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
  }
  const readPromise = fs.readFile(filePath, signal ? { encoding: "utf8", signal } : "utf8");
  if (!signal) {
    return await readPromise;
  }
  let onAbort = null;
  const abortPromise = new Promise((_, reject) => {
    onAbort = () => reject(makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED));
    signal.addEventListener("abort", onAbort, { once: true });
  });
  try {
    const raw = await Promise.race([readPromise, abortPromise]);
    if (signal.aborted) {
      throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
    }
    return raw;
  } finally {
    if (onAbort) {
      try {
        signal.removeEventListener("abort", onAbort);
      } catch {}
    }
    readPromise.catch(() => {});
  }
}

export function isFutureIso(isoStr) {
  if (!isoStr || typeof isoStr !== "string") return false;
  const ms = Date.parse(isoStr);
  return Number.isFinite(ms) && ms > Date.now();
}

export function maxFutureCooldownIso(existingIso, candidateIso) {
  const existingMs = Date.parse(existingIso || "");
  const candidateMs = Date.parse(candidateIso || "");
  if (Number.isFinite(existingMs) && existingMs > Date.now()) {
    if (!Number.isFinite(candidateMs) || existingMs > candidateMs) {
      return existingIso;
    }
  }
  return candidateIso || existingIso || "";
}

export function isSchedulerVerifyPaused(scheduler = {}) {
  if (!scheduler || typeof scheduler !== "object") return false;
  if (scheduler.verifyPaused) return true;
  if (scheduler.enabled) return false;
  return /-2041|verify_required|ErrorNeedVerify|安全校验|安全验证|环境异常|暂停.*定时/i.test(
    `${scheduler.cooldownReason || ""} ${scheduler.lastNotice || ""}`
  );
}

export function getActiveSchedulerBreakerState(scheduler = {}) {
  const s = scheduler && typeof scheduler === "object" ? scheduler : {};
  const verifyPaused = isSchedulerVerifyPaused(s);
  const cooldownActive = isFutureIso(s.cooldownUntil);
  const active = verifyPaused || cooldownActive;
  if (!active) {
    return {
      active: false,
      verifyPaused: false,
      cooldownActive: false,
      cooldownUntil: "",
      cooldownReason: "",
      lastNotice: "",
      stopErrorKind: null,
      message: "",
    };
  }
  const stopErrorKind = verifyPaused ? ERROR_KINDS.VERIFY_REQUIRED : ERROR_KINDS.RATE_LIMIT;
  const message = verifyPaused
    ? s.lastNotice ||
      `订阅调度因安全校验 (-2041 / 环境异常) 已暂停${s.cooldownUntil ? `（冷却至 ${s.cooldownUntil}）` : ""}，已拦截本次微信读书请求；请先完成人工验证并重新开启定时后再试`
    : `当前处于微信读书频控冷却保护期至 ${s.cooldownUntil}（${s.cooldownReason || "频控/异常保护"}），已拦截本次微信读书请求`;
  return {
    active: true,
    verifyPaused,
    cooldownActive,
    cooldownUntil: s.cooldownUntil || "",
    cooldownReason: s.cooldownReason || "",
    lastNotice: s.lastNotice || "",
    stopErrorKind,
    message,
  };
}

function buildSubscriptionCandidatePaths({
  outputDir = DEFAULT_ARCHIVE_DIR,
  subscriptionsPath = "",
  defaultOutputDir = DEFAULT_ARCHIVE_DIR,
} = {}) {
  const resolvedDefaultOut = path.resolve(defaultOutputDir || DEFAULT_ARCHIVE_DIR);
  const candidateSet = new Set();
  if (subscriptionsPath) {
    candidateSet.add(path.resolve(subscriptionsPath));
    if (outputDir && path.resolve(outputDir) !== resolvedDefaultOut) {
      candidateSet.add(path.join(path.resolve(outputDir), "subscriptions.json"));
    }
  } else {
    const outSubs = path.join(path.resolve(outputDir || resolvedDefaultOut), "subscriptions.json");
    candidateSet.add(outSubs);
    candidateSet.add(path.resolve(DEFAULT_SUBSCRIPTIONS_PATH));
  }
  return candidateSet;
}

export async function readActiveWeReadBreaker({
  outputDir = DEFAULT_ARCHIVE_DIR,
  subscriptionsPath = "",
  defaultOutputDir = DEFAULT_ARCHIVE_DIR,
  signal = null,
} = {}) {
  if (signal?.aborted) {
    throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
  }
  const candidateSet = buildSubscriptionCandidatePaths({ outputDir, subscriptionsPath, defaultOutputDir });

  const activeBreakers = [];
  for (const filePath of candidateSet) {
    if (signal?.aborted) {
      throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
    }
    try {
      const raw = await readFileUtf8Abortable(filePath, signal);
      const parsed = JSON.parse(raw);
      if (
        !parsed ||
        typeof parsed !== "object" ||
        Array.isArray(parsed) ||
        (parsed.scheduler !== undefined &&
          (!parsed.scheduler || typeof parsed.scheduler !== "object" || Array.isArray(parsed.scheduler)))
      ) {
        return {
          active: true,
          verifyPaused: false,
          cooldownActive: false,
          cooldownUntil: "",
          cooldownReason: "subscriptions.json 格式异常",
          lastNotice: "subscriptions.json 格式异常",
          stopErrorKind: ERROR_KINDS.NETWORK_ERROR,
          message: `subscriptions.json 格式异常 (${filePath})，已安全拦截微信读书请求`,
          readError: true,
        };
      }
      const state = getActiveSchedulerBreakerState(parsed.scheduler);
      if (state.active) {
        activeBreakers.push(state);
      }
    } catch (err) {
      if (
        signal?.aborted ||
        err?.name === "AbortError" ||
        err?.code === "ABORT_ERR" ||
        err?.code === ERROR_KINDS.ABORTED ||
        err?.errorKind === ERROR_KINDS.ABORTED
      ) {
        throw err?.code === ERROR_KINDS.ABORTED
          ? err
          : makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
      }
      if (err?.code === "ENOENT") continue;
      return {
        active: true,
        verifyPaused: false,
        cooldownActive: false,
        cooldownUntil: "",
        cooldownReason: String(err?.message || err),
        lastNotice: String(err?.message || err),
        stopErrorKind: ERROR_KINDS.NETWORK_ERROR,
        message: `无法读取订阅熔断状态文件 (${filePath})：${err?.message || err}`,
        readError: true,
      };
    }
  }

  if (activeBreakers.length === 0) {
    return getActiveSchedulerBreakerState({});
  }
  let best = activeBreakers[0];
  for (let i = 1; i < activeBreakers.length; i++) {
    const cur = activeBreakers[i];
    const bestMs = Date.parse(best.cooldownUntil || "");
    const curMs = Date.parse(cur.cooldownUntil || "");
    const pickCur =
      cur.verifyPaused !== best.verifyPaused
        ? cur.verifyPaused
        : Number.isFinite(curMs) && (!Number.isFinite(bestMs) || curMs > bestMs);
    const primary = pickCur ? cur : best;
    const secondary = pickCur ? best : cur;
    best = {
      ...primary,
      verifyPaused: Boolean(primary.verifyPaused || secondary.verifyPaused),
      cooldownActive: Boolean(primary.cooldownActive || secondary.cooldownActive),
      cooldownUntil: maxFutureCooldownIso(secondary.cooldownUntil, primary.cooldownUntil),
    };
  }
  return best;
}

export async function readWeReadAccountProbeBreaker({
  outputDir = DEFAULT_ARCHIVE_DIR,
  subscriptionsPath = "",
  defaultOutputDir = DEFAULT_ARCHIVE_DIR,
  signal = null,
} = {}) {
  if (signal?.aborted) {
    throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
  }
  const candidateSet = buildSubscriptionCandidatePaths({ outputDir, subscriptionsPath, defaultOutputDir });
  const activeBreakers = [];
  for (const filePath of candidateSet) {
    if (signal?.aborted) {
      throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
    }
    try {
      const raw = await readFileUtf8Abortable(filePath, signal);
      const parsed = JSON.parse(raw);
      if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) continue;
      const validAccounts = (Array.isArray(parsed.accounts) ? parsed.accounts : []).filter(
        (a) => a && typeof a === "object"
      );
      if (validAccounts.length === 0) continue;
      const enabledAccounts = validAccounts.filter((a) => Boolean(a.enabled));
      const scope = enabledAccounts.length > 0 ? enabledAccounts : validAccounts;
      const verifyAcc = scope.find((a) => Boolean(a.verifyPaused || a.verifyRequired));
      const allCooled = scope.every((a) => isFutureIso(a.cooldownUntil));
      if (!verifyAcc && !allCooled) continue;

      let maxCooldownUntil = "";
      for (const acc of scope) {
        if (isFutureIso(acc.cooldownUntil)) {
          maxCooldownUntil = maxFutureCooldownIso(maxCooldownUntil, acc.cooldownUntil);
        }
      }
      const isVerify = Boolean(verifyAcc);
      const cooldownActive = Boolean(maxCooldownUntil || allCooled);
      const stopErrorKind = isVerify ? ERROR_KINDS.VERIFY_REQUIRED : ERROR_KINDS.RATE_LIMIT;
      const accName = verifyAcc ? String(verifyAcc.name || verifyAcc.bookId || verifyAcc.id || "").trim() : "";
      const cooldownReason = isVerify
        ? String(verifyAcc.lastError || "").trim() ||
          `订阅公众号${accName ? ` ${accName}` : ""}因安全校验 (-2041 / 环境异常) 已暂停`
        : String(scope.find((a) => String(a.lastError || "").trim())?.lastError || "").trim() ||
          `全部目标公众号处于单号冷却保护期${maxCooldownUntil ? `（至 ${maxCooldownUntil}）` : ""}`;
      const message = isVerify
        ? `${cooldownReason}，已拦截本次微信读书主动探测`
        : `当前已配置公众号均处于单号冷却保护期${maxCooldownUntil ? `（至 ${maxCooldownUntil}）` : ""}，已拦截本次微信读书主动探测`;
      activeBreakers.push({
        active: true,
        verifyPaused: isVerify,
        cooldownActive,
        cooldownUntil: maxCooldownUntil,
        cooldownReason,
        lastNotice: message,
        stopErrorKind,
        message,
      });
    } catch (err) {
      if (
        signal?.aborted ||
        err?.name === "AbortError" ||
        err?.code === "ABORT_ERR" ||
        err?.code === ERROR_KINDS.ABORTED ||
        err?.errorKind === ERROR_KINDS.ABORTED
      ) {
        throw err?.code === ERROR_KINDS.ABORTED
          ? err
          : makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
      }
      if (err?.code === "ENOENT") continue;
    }
  }
  if (activeBreakers.length === 0) {
    return getActiveSchedulerBreakerState({});
  }
  let best = activeBreakers[0];
  for (let i = 1; i < activeBreakers.length; i++) {
    const cur = activeBreakers[i];
    const bestMs = Date.parse(best.cooldownUntil || "");
    const curMs = Date.parse(cur.cooldownUntil || "");
    const pickCur =
      cur.verifyPaused !== best.verifyPaused
        ? cur.verifyPaused
        : Number.isFinite(curMs) && (!Number.isFinite(bestMs) || curMs > bestMs);
    const primary = pickCur ? cur : best;
    const secondary = pickCur ? best : cur;
    best = {
      ...primary,
      verifyPaused: Boolean(primary.verifyPaused || secondary.verifyPaused),
      cooldownActive: Boolean(primary.cooldownActive || secondary.cooldownActive),
      cooldownUntil: maxFutureCooldownIso(secondary.cooldownUntil, primary.cooldownUntil),
    };
  }
  return best;
}

export async function resolveLiveTargetUrlBeforeClose(
  browserCdp,
  targetId,
  { port = WEREAD_CDP_PORT, signal = null } = {}
) {
  if (signal?.aborted) {
    throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
  }
  const id = String(targetId || "").trim();
  if (!id) return null;
  const isAbortErr = (err) =>
    Boolean(
      signal?.aborted ||
        err?.name === "AbortError" ||
        err?.code === "ABORT_ERR" ||
        err?.code === ERROR_KINDS.ABORTED ||
        err?.errorKind === ERROR_KINDS.ABORTED
    );

  if (browserCdp && !browserCdp.closed) {
    try {
      const infoRes = await browserCdp.send("Target.getTargetInfo", { targetId: id }, 1500, { signal });
      if (infoRes?.targetInfo && typeof infoRes.targetInfo.url === "string") {
        return infoRes.targetInfo.url;
      }
    } catch (err) {
      if (isAbortErr(err)) throw err;
    }

    try {
      const targetsRes = await browserCdp.send("Target.getTargets", {}, 1500, { signal });
      if (Array.isArray(targetsRes?.targetInfos)) {
        const match = targetsRes.targetInfos.find(
          (t) => String(t?.targetId || t?.id || "") === id
        );
        return typeof match?.url === "string" ? match.url : null;
      }
    } catch (err) {
      if (isAbortErr(err)) throw err;
    }
  }

  try {
    const freshTargets = await fetchCdpJson("/json/list", { timeoutMs: 2000, port, signal });
    if (Array.isArray(freshTargets)) {
      const match = freshTargets.find((t) => String(t?.id || t?.targetId || "") === id);
      return typeof match?.url === "string" ? match.url : null;
    }
  } catch (err) {
    if (isAbortErr(err)) throw err;
  }
  return null;
}

export async function readPerAccountWeReadCooldowns({
  outputDir = "",
  subscriptionsPath = "",
  defaultOutputDir = "",
  signal = null,
} = {}) {
  const candidateSet = new Set();
  if (subscriptionsPath) {
    candidateSet.add(path.resolve(subscriptionsPath));
    if (outputDir && (!defaultOutputDir || path.resolve(outputDir) !== path.resolve(defaultOutputDir))) {
      candidateSet.add(path.join(path.resolve(outputDir), "subscriptions.json"));
    }
  } else {
    if (outputDir) {
      candidateSet.add(path.join(path.resolve(outputDir), "subscriptions.json"));
    }
    candidateSet.add(path.resolve(DEFAULT_SUBSCRIPTIONS_PATH));
  }

  const cooldownMap = new Map();
  const now = Date.now();
  for (const filePath of candidateSet) {
    if (signal?.aborted) {
      throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
    }
    try {
      const raw = await readFileUtf8Abortable(filePath, signal);
      const parsed = JSON.parse(raw);
      const accounts = Array.isArray(parsed?.accounts) ? parsed.accounts : [];
      for (const acc of accounts) {
        const bookId = String(acc?.bookId || acc?.id || "").trim();
        if (!bookId) continue;
        const verifyPaused = Boolean(acc?.verifyPaused || acc?.verifyRequired);
        const coolStr = typeof acc?.cooldownUntil === "string" ? acc.cooldownUntil : "";
        const coolMs = Date.parse(coolStr);
        const hasActiveCooldown = Number.isFinite(coolMs) && coolMs > now;
        if (!verifyPaused && !hasActiveCooldown) continue;
        const effectiveCoolMs = hasActiveCooldown ? coolMs : 0;
        const effectiveCoolStr = hasActiveCooldown ? coolStr : "";
        const name = String(acc?.name || bookId);
        const reason =
          String(acc?.lastError || "").trim() ||
          (verifyPaused
            ? `公众号 ${name} 因安全校验 (-2041 / 环境异常) 已暂停，请完成人工验证后再试`
            : `公众号 ${name} 处于单号冷却期（至 ${effectiveCoolStr}），已跳过本次请求`);
        const prev = cooldownMap.get(bookId);
        if (!prev || effectiveCoolMs > prev.cooldownMs || (verifyPaused && !prev.verifyPaused)) {
          cooldownMap.set(bookId, {
            bookId,
            name,
            cooldownUntil: effectiveCoolStr || prev?.cooldownUntil || "",
            cooldownMs: Math.max(effectiveCoolMs, prev?.cooldownMs || 0),
            verifyPaused: Boolean(prev?.verifyPaused || verifyPaused),
            reason,
          });
        }
      }
    } catch (err) {
      if (
        signal?.aborted ||
        err?.name === "AbortError" ||
        err?.code === "ABORT_ERR" ||
        err?.code === ERROR_KINDS.ABORTED
      ) {
        throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
      }
      if (err?.code === "ENOENT") continue;
    }
  }
  return cooldownMap;
}

function formatLocalIsoAt(epochMs = Date.now()) {
  const d = new Date(Number(epochMs) + 8 * 3600 * 1000);
  const pad = (n) => String(n).padStart(2, "0");
  return `${d.getUTCFullYear()}-${pad(d.getUTCMonth() + 1)}-${pad(d.getUTCDate())}T${pad(
    d.getUTCHours()
  )}:${pad(d.getUTCMinutes())}:${pad(d.getUTCSeconds())}+08:00`;
}

export async function recordWeReadVerifyBreaker(
  summary,
  { outputDir = DEFAULT_ARCHIVE_DIR, subscriptionsPath = "" } = {}
) {
  if (!summary || typeof summary !== "object") return null;
  if (summary.skippedCooldown || summary.blockedByBreaker) return null;
  const isVerify = Boolean(summary.verifyRequired || summary.stopErrorKind === ERROR_KINDS.VERIFY_REQUIRED);
  if (!isVerify) return null;

  let targetSubsPath = subscriptionsPath ? path.resolve(subscriptionsPath) : "";
  if (!targetSubsPath) {
    const resolvedOut = outputDir ? path.resolve(outputDir) : "";
    const outSubsPath = resolvedOut ? path.join(resolvedOut, "subscriptions.json") : "";
    if (outSubsPath && resolvedOut !== path.resolve(DEFAULT_ARCHIVE_DIR) && fsSync.existsSync(outSubsPath)) {
      targetSubsPath = outSubsPath;
    } else {
      targetSubsPath = path.resolve(DEFAULT_SUBSCRIPTIONS_PATH);
    }
  }

  return await runWithFileLock(targetSubsPath, async () => {
    await fs.mkdir(path.dirname(targetSubsPath), { recursive: true });
    let data = {
      version: "1.0",
      updated_at: "",
      scheduler: {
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
      },
      accounts: [],
      recentRuns: [],
    };
    try {
      const raw = await fs.readFile(targetSubsPath, "utf8");
      const parsed = JSON.parse(raw);
      if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
        data = {
          ...data,
          ...parsed,
          scheduler: {
            ...data.scheduler,
            ...(parsed.scheduler && typeof parsed.scheduler === "object" && !Array.isArray(parsed.scheduler)
              ? parsed.scheduler
              : {}),
          },
          accounts: Array.isArray(parsed.accounts) ? parsed.accounts : [],
          recentRuns: Array.isArray(parsed.recentRuns) ? parsed.recentRuns.slice(0, 30) : [],
        };
      }
    } catch (err) {
      if (err?.code !== "ENOENT") {
        throw err;
      }
    }

    const rawReason = String(summary.stopReason || summary.reason || summary.errMsg || summary.message || "").trim();
    const cleanReason = rawReason || "触发安全校验 (-2041 / 环境异常)";
    const notice = `${cleanReason}（已自动暂停后台定时检查并进入 2 小时冷却保护，避免反复触碰延长冷却；解除验证后可重新开启定时）`;
    const candidateIso = formatLocalIsoAt(Date.now() + 2 * 60 * 60 * 1000);
    const nextCooldownUntil = maxFutureCooldownIso(data.scheduler.cooldownUntil, candidateIso);

    data.scheduler.enabled = false;
    data.scheduler.verifyPaused = true;
    data.scheduler.nextGlobalCheckAt = "";
    data.scheduler.cooldownUntil = nextCooldownUntil;
    data.scheduler.cooldownReason = cleanReason;
    data.scheduler.lastNotice = notice;

    const affectedIds = new Set();
    for (const a of summary.accounts || []) {
      if (a?.bookId) affectedIds.add(a.bookId);
    }
    for (const it of summary.items || []) {
      if (it?.bookId) affectedIds.add(it.bookId);
    }
    if (affectedIds.size > 0) {
      for (const acc of data.accounts) {
        if (affectedIds.has(acc.bookId)) {
          acc.lastStatus = "rate_limited";
          acc.verifyRequired = true;
          acc.verifyPaused = true;
          acc.lastError = notice;
          acc.cooldownUntil = maxFutureCooldownIso(acc.cooldownUntil, nextCooldownUntil);
        }
      }
    }

    data.updated_at = formatLocalIsoAt(Date.now());
    await atomicWriteJson(targetSubsPath, data);
    return data;
  });
}

/**
 * Persistent WeRead Browser Session over CDP
 */
export class WeReadSession {
  constructor({ port = WEREAD_CDP_PORT } = {}) {
    this.port = port;
    this.version = null;
    this.pageTarget = null;
    this.targetId = "";
    this.cdp = null;
    this._renewPromise = null;
    this._lastRenewAt = 0;
    this._lastRenewResult = null;
    this._unresponsiveTargetIds = new Set();
  }

  _markTargetUnresponsive(targetId) {
    const id = String(targetId || "").trim();
    if (!id) return;
    this._unresponsiveTargetIds.delete(id);
    this._unresponsiveTargetIds.add(id);
    while (this._unresponsiveTargetIds.size > 50) {
      const oldest = this._unresponsiveTargetIds.values().next().value;
      this._unresponsiveTargetIds.delete(oldest);
    }
  }

  isConnected() {
    return Boolean(this.cdp && !this.cdp.closed);
  }

  async connect({ autoLaunch = true, bringToFront = false, createTargetIfMissing = true, signal = null } = {}) {
    return await runWithCdpLock(
      this.port,
      async () => {
        if (signal?.aborted) {
          throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
        }
        if (this.cdp) {
          if (this.cdp.unresponsiveTarget && this.targetId) {
            this._markTargetUnresponsive(this.targetId);
          }
          this.cdp.close();
          this.cdp = null;
        }
        this.pageTarget = null;
        this.targetId = "";

        const boot = await ensureCdpBrowserRunning({ autoLaunch, ensureVisible: bringToFront, port: this.port, signal });
        if (!boot.running || !boot.version) {
          return { connected: false, launchedNow: false };
        }
        this.version = boot.version;

        let targets = (await fetchCdpJson("/json/list", { timeoutMs: 2500, port: this.port, signal })) || [];
        if (this._unresponsiveTargetIds.size > 0 && this.version?.webSocketDebuggerUrl) {
          const deadIdsInList = [];
          for (const id of this._unresponsiveTargetIds) {
            const match = targets.find((t) => String(t.id || t.targetId || "") === id);
            if (!match) continue;
            if (
              typeof match.url === "string" &&
              (isSameOriginUrl(match.url, WEREAD_ORIGIN) || isBlankOrNewTabUrl(match.url))
            ) {
              deadIdsInList.push(id);
            }
          }
          if (deadIdsInList.length > 0) {
            const browserCdp = new CdpClient();
            try {
              await browserCdp.connect(this.version.webSocketDebuggerUrl, 2500, { signal });
              for (const deadId of deadIdsInList) {
                const liveUrl = await resolveLiveTargetUrlBeforeClose(browserCdp, deadId, {
                  port: this.port,
                  signal,
                });
                if (
                  typeof liveUrl === "string" &&
                  (isSameOriginUrl(liveUrl, WEREAD_ORIGIN) || isBlankOrNewTabUrl(liveUrl))
                ) {
                  await browserCdp.send("Target.closeTarget", { targetId: deadId }, 2000, { signal }).catch(() => {});
                }
              }
            } catch (err) {
              if (signal?.aborted || err?.code === ERROR_KINDS.ABORTED || err?.errorKind === ERROR_KINDS.ABORTED) {
                throw err;
              }
              // Ignore browser closeTarget failures; deadIds remain excluded via _unresponsiveTargetIds
            } finally {
              browserCdp.close();
            }
          }
        }
        let page = targets.find(
          (t) =>
            t.type === "page" &&
            Boolean(t.webSocketDebuggerUrl) &&
            !this._unresponsiveTargetIds.has(String(t.id || t.targetId || "")) &&
            typeof t.url === "string" &&
            isSameOriginUrl(t.url, WEREAD_ORIGIN)
        );

        let createdDedicated = false;
        if (!page) {
          if (!createTargetIfMissing) {
            return { connected: false, launchedNow: false, noMatchingTarget: true, targets };
          }
          createdDedicated = true;
          page = await this._createDedicatedPageTarget({ signal, preExistingTargets: targets });
        }

        if (!page || !page.webSocketDebuggerUrl) {
          throw makeCodedError("未能定位微信读书浏览器标签页，请重新点击「登录微信读书」", ERROR_KINDS.CDP_DISCONNECTED);
        }

        const attachToTarget = async (targetPage) => {
          this.pageTarget = targetPage;
          this.targetId = String(targetPage.id || targetPage.targetId || "");
          const client = new CdpClient();
          client.targetId = this.targetId;
          this.cdp = client;
          await client.connect(targetPage.webSocketDebuggerUrl, 10000, { signal });
          const attachedTargetId = this.targetId;
          client.onClose(() => {
            this.pageTarget = null;
            if (client.unresponsiveTarget && attachedTargetId) {
              this._markTargetUnresponsive(attachedTargetId);
            }
          });
          await client.send("Page.enable", {}, 8000, { signal }).catch(() => {});
          await client.send("Network.enable", {}, 3000, { signal }).catch(() => {});
          await client.send("Target.setDiscoverTargets", { discover: true }, 3000, { signal }).catch(() => {});
        };

        await attachToTarget(page);

        let currentHref = String(
          (await this.cdp
            .evaluate("String(location.href || '')", { awaitPromise: false, timeoutMs: 4000, signal })
            .catch(() => "")) || ""
        );
        if (signal?.aborted) {
          throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
        }
        if (this.cdp.closed) {
          throw makeCodedError("微信读书标签页连接异常，请重试", ERROR_KINDS.CDP_DISCONNECTED);
        }
        if (!createdDedicated && !isSameOriginUrl(currentHref, WEREAD_ORIGIN)) {
          this.cdp.close();
          this.cdp = null;
          this.pageTarget = null;
          this.targetId = "";
          if (!createTargetIfMissing) {
            return { connected: false, launchedNow: false, noMatchingTarget: true, targets };
          }
          createdDedicated = true;
          const latestTargets = (await fetchCdpJson("/json/list", { timeoutMs: 2500, port: this.port })) || targets;
          page = await this._createDedicatedPageTarget({ signal, preExistingTargets: latestTargets });
          if (!page || !page.webSocketDebuggerUrl) {
            throw makeCodedError("未能定位微信读书浏览器标签页，请重新点击「登录微信读书」", ERROR_KINDS.CDP_DISCONNECTED);
          }
          await attachToTarget(page);
          currentHref = String(
            (await this.cdp
              .evaluate("String(location.href || '')", { awaitPromise: false, timeoutMs: 4000, signal })
              .catch(() => "")) || ""
          );
          if (signal?.aborted) {
            throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
          }
          if (this.cdp.closed) {
            throw makeCodedError("微信读书标签页连接异常，请重试", ERROR_KINDS.CDP_DISCONNECTED);
          }
        }
        if (createdDedicated && !isSameOriginUrl(currentHref, WEREAD_ORIGIN)) {
          await this.cdp.send("Page.navigate", { url: `${WEREAD_ORIGIN}/` }, 15000, { signal });
          const navDeadline = Date.now() + 15000;
          while (Date.now() < navDeadline) {
            if (signal?.aborted) {
              throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
            }
            if (this.cdp.closed) {
              throw makeCodedError("微信读书标签页在加载期间断开", ERROR_KINDS.CDP_DISCONNECTED);
            }
            await abortableSleep(350, signal);
            if (signal?.aborted) {
              throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
            }
            const state = await this.cdp
              .evaluate("({ href: location.href, ready: document.readyState })", {
                awaitPromise: false,
                timeoutMs: 4000,
                signal,
              })
              .catch(() => null);
            if (state && isSameOriginUrl(state.href, WEREAD_ORIGIN) && state.ready !== "loading") {
              break;
            }
          }
        }

        if (bringToFront && !this.cdp.closed) {
          await this.cdp.send("Page.bringToFront", {}, 5000, { signal }).catch(() => {});
        }

        return { connected: true, launchedNow: boot.launchedNow, browserName: boot.browserName || "" };
      },
      { signal }
    );
  }

  async _createDedicatedPageTarget({ signal = null, preExistingTargets = [] } = {}) {
    const preExistingIds = new Set(
      (Array.isArray(preExistingTargets) ? preExistingTargets : []).map((t) => String(t?.id || ""))
    );
    const browserCdp = new CdpClient();
    await browserCdp.connect(this.version.webSocketDebuggerUrl, 8000, { signal });
    try {
      const created = await browserCdp.send("Target.createTarget", { url: `${WEREAD_ORIGIN}/` }, 8000, { signal });
      const targetId = String(created?.targetId || "");
      let page = null;
      const deadline = Date.now() + 2000;
      while (Date.now() < deadline) {
        if (signal?.aborted) {
          throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
        }
        await abortableSleep(200, signal);
        if (signal?.aborted) {
          throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
        }
        const targets = (await fetchCdpJson("/json/list", { timeoutMs: 2500, port: this.port })) || [];
        if (targetId) {
          page = targets.find((t) => t.id === targetId && t.webSocketDebuggerUrl);
          if (page) break;
        } else {
          page = targets.find(
            (t) =>
              t.type === "page" &&
              Boolean(t.webSocketDebuggerUrl) &&
              !preExistingIds.has(String(t.id || "")) &&
              (isSameOriginUrl(t.url, WEREAD_ORIGIN) || isBlankOrNewTabUrl(t.url))
          );
          if (page) break;
        }
      }
      return page;
    } finally {
      browserCdp.close();
    }
  }

  async ensureConnected({ autoLaunch = true, bringToFront = false, signal = null } = {}) {
    return await runWithCdpLock(
      this.port,
      async () => {
        if (signal?.aborted) {
          throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
        }
        if (this.isConnected()) {
          const alive = await this.cdp.ping(3000, { signal });
          if (signal?.aborted) {
            throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
          }
          if (alive) {
            if (bringToFront) {
              await this.cdp.send("Page.bringToFront", {}, 5000, { signal }).catch((err) => {
                if (signal?.aborted || err?.code === ERROR_KINDS.ABORTED || err?.errorKind === ERROR_KINDS.ABORTED) {
                  throw err?.code === ERROR_KINDS.ABORTED
                    ? err
                    : makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
                }
              });
            }
            if (signal?.aborted) {
              throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
            }
            return { connected: true, launchedNow: false, reused: true };
          }
          if (this.targetId) {
            this._markTargetUnresponsive(this.targetId);
          }
          this.close();
        }
        return await this.connect({ autoLaunch, bringToFront, signal });
      },
      { signal }
    );
  }

  async reconnect({ autoLaunch = true, bringToFront = false, signal = null } = {}) {
    return await runWithCdpLock(
      this.port,
      async () => {
        if (this.cdp?.unresponsiveTarget && this.targetId) {
          this._markTargetUnresponsive(this.targetId);
        }
        this.close();
        this.version = null;
        return await this.connect({ autoLaunch, bringToFront, signal });
      },
      { signal }
    );
  }

  async readCookieSummary({ signal = null } = {}) {
    if (signal?.aborted) {
      return {
        vid: "",
        skey: "",
        skeyExpires: 0,
        rt: "",
        rtExpires: 0,
        userName: "",
        cookieFetchError: "用户手动中止任务",
        cookieErrorKind: ERROR_KINDS.ABORTED,
      };
    }
    if (!this.cdp || this.cdp.closed) {
      return {
        vid: "",
        skey: "",
        skeyExpires: 0,
        rt: "",
        rtExpires: 0,
        userName: "",
        cookieFetchError: this.cdp?.disconnectReason || "CDP 连接已断开",
        cookieErrorKind: ERROR_KINDS.CDP_DISCONNECTED,
      };
    }
    let cookieRes;
    try {
      cookieRes = await this.cdp.send("Network.getCookies", { urls: [WEREAD_ORIGIN] }, 8000, { signal });
    } catch (err) {
      const cookieErrorKind =
        err?.code === ERROR_KINDS.ABORTED || signal?.aborted
          ? ERROR_KINDS.ABORTED
          : !this.isConnected()
          ? ERROR_KINDS.CDP_DISCONNECTED
          : err?.code || classifyCdpOrNetworkError(err) || ERROR_KINDS.NETWORK_ERROR;
      return {
        vid: "",
        skey: "",
        skeyExpires: 0,
        rt: "",
        rtExpires: 0,
        userName: "",
        cookieFetchError: err?.message || "获取 Cookie 失败",
        cookieErrorKind,
      };
    }
    const cookies = Array.isArray(cookieRes?.cookies) ? cookieRes.cookies : [];
    const byName = new Map(cookies.map((c) => [c.name, c]));
    const vid = String(byName.get("wr_vid")?.value || "").trim();
    const skeyCookie = byName.get("wr_skey");
    const skey = String(skeyCookie?.value || "").trim();
    const skeyExpires = Number(skeyCookie?.expires || 0);
    const rtCookie = byName.get("wr_rt");
    const rt = String(rtCookie?.value || "").trim();
    const rtExpires = Number(rtCookie?.expires || 0);
    let userName = "";
    const rawName = byName.get("wr_name")?.value;
    if (rawName) {
      try {
        userName = decodeURIComponent(rawName);
      } catch {
        userName = String(rawName);
      }
    }
    return { vid, skey, skeyExpires, rt, rtExpires, userName };
  }

  async _runUserProbe(targetVid, { signal = null, _allowOffOriginRetry = true } = {}) {
    const abortToken = randomUUID();
    const verifyGuard = attachCdpVerifyRedirectGuard(this.cdp, abortToken);
    let res;
    try {
      res = await this.cdp.evaluate(
        `(async () => {
          if (typeof location === 'object' && location !== null && location.origin !== ${JSON.stringify(WEREAD_ORIGIN)}) {
            return { ok: false, offOrigin: true, status: 0, error: 'off_origin' };
          }
          const ac = new AbortController();
          ${buildInPageAbortRegisterJs(abortToken, "ac")}
          const timer = setTimeout(() => ac.abort(new Error('inpage_timeout')), 8000);
          let gotStatus = 0;
          let gotFinalUrl = '';
          ${IN_PAGE_BOUNDED_BODY_JS}
          try {
            const res = await fetch('/web/user?userVid=' + encodeURIComponent(${JSON.stringify(targetVid)}), {
              credentials: 'include',
              redirect: 'manual',
              signal: ac.signal
            });
            const gotType = String(res.type || '');
            gotStatus = Number(res.status || 0);
            gotFinalUrl = String(res.url || '');
            const gotLocation = (res.headers && typeof res.headers.get === 'function' ? res.headers.get('location') : '') || '';
            if (gotType === 'opaqueredirect' || (gotStatus >= 300 && gotStatus < 400)) {
              try { res.body && res.body.cancel && res.body.cancel().catch(() => {}); } catch {}
              return {
                status: gotStatus || 0,
                finalUrl: gotFinalUrl || String(gotLocation || ''),
                redirectBlocked: true,
                opaqueredirect: gotType === 'opaqueredirect',
                redirectLocation: String(gotLocation || ''),
                error: '请求触发非预期重定向 (' + (gotType === 'opaqueredirect' ? 'opaqueredirect' : ('HTTP ' + gotStatus)) + ')'
              };
            }
            const bRes = gotStatus === 429
              ? await readBoundedBody(res, ac, 3000, 65536)
              : await readBoundedBody(res, ac, 0, 1048576);
            const text = bRes.text || '';
            const bodyTimedOut = Boolean(bRes.timedOut);
            if (gotStatus !== 429 && bodyTimedOut) {
              return {
                status: gotStatus || 0,
                finalUrl: gotFinalUrl,
                aborted: true,
                error: '请求超时 (8000ms)',
                text: text.slice(0, 8192),
                textHead: text.slice(0, 8192)
              };
            }
            let data = null;
            try { data = JSON.parse(text); } catch {}
            return {
              status: gotStatus,
              finalUrl: gotFinalUrl,
              ...(gotStatus === 429 ? { rateLimited: true, bodyTimedOut } : {}),
              data,
              text: data ? '' : text.slice(0, 8192)
            };
          } catch (e) {
            if (gotStatus === 429) {
              return { status: 429, finalUrl: gotFinalUrl, rateLimited: true, bodyTimedOut: true, data: null, text: '' };
            }
            const aborted = ac.signal.aborted || (e && e.name === 'AbortError');
            return { status: gotStatus || 0, finalUrl: gotFinalUrl, aborted, error: aborted ? '请求超时 (8000ms)' : String(e && e.message || e) };
          } finally {
            clearTimeout(timer);
            ${buildInPageAbortCleanupJs(abortToken, "ac")}
          }
        })()`,
        { awaitPromise: true, timeoutMs: 12000, signal, abortToken }
      );
    } catch (evalErr) {
      if (verifyGuard.verifyRedirected && !signal?.aborted) {
        return {
          status: 200,
          finalUrl: verifyGuard.verifyUrl,
          verifyRequired: true,
          data: null,
          text: "",
        };
      }
      throw evalErr;
    } finally {
      verifyGuard.dispose();
    }
    if (
      verifyGuard.verifyRedirected ||
      isWechatVerifyUrl(res?.redirectLocation) ||
      isWechatVerifyUrl(res?.finalUrl)
    ) {
      return {
        status: res?.status || 200,
        finalUrl: verifyGuard.verifyUrl || res?.redirectLocation || res?.finalUrl,
        verifyRequired: true,
        data: null,
        text: "",
      };
    }
    if (res?.redirectBlocked) {
      return {
        status: res.status || 0,
        finalUrl: res.finalUrl || "",
        redirectBlocked: true,
        nonRetryable: true,
        error: res.error || "请求触发非预期重定向",
      };
    }
    if (res?.offOrigin) {
      this.close();
      if (_allowOffOriginRetry && !signal?.aborted) {
        const conn = await this.connect({
          autoLaunch: false,
          bringToFront: false,
          createTargetIfMissing: true,
          signal,
        }).catch(() => ({ connected: false }));
        if (conn?.connected && this.isConnected()) {
          return await this._runUserProbe(targetVid, { signal, _allowOffOriginRetry: false });
        }
      }
      return { ok: false, offOrigin: true, status: 0, error: "微信读书标签页已离开目标域名" };
    }
    return res;
  }

  /**
   * Silently refresh WeRead's short-lived wr_skey (~2h TTL) using the long-lived wr_rt refresh cookie
   * simply by reloading the weread.qq.com page (identical to pressing F5 in Edge).
   * Requires NO QR rescan whenever wr_rt is still valid.
   */
  async trySilentRenewSession({ verifyWithApi = true, force = false, signal = null } = {}) {
    if (signal?.aborted) {
      return {
        renewed: false,
        expired: false,
        aborted: true,
        reason: "aborted",
        probeFailed: false,
        errorKind: ERROR_KINDS.ABORTED,
        transientError: "用户手动中止任务",
      };
    }
    const lockKey = String(this.port ?? WEREAD_CDP_PORT);
    const holdsLock = Boolean(cdpLockAls.getStore()?.has(lockKey));

    const verifyExistingResult = async (existing) => {
      if (signal?.aborted) {
        return {
          ...existing,
          renewed: false,
          aborted: true,
          reason: "aborted",
          errorKind: ERROR_KINDS.ABORTED,
          transientError: "用户手动中止任务",
        };
      }
      if (verifyWithApi && existing.renewed && !existing.verified && this.isConnected()) {
        return await runWithCdpLock(
          this.port,
          async () => {
            try {
              const probe = await this._runUserProbe(existing.vid, { signal });
              const cls = classifyWeReadUserProbeResult(probe, { targetVid: existing.vid });
              if (cls.kind === "verify_required" || cls.kind === "rate_limit" || cls.kind === "forbidden") {
                this._lastRenewResult = null;
                this._lastRenewAt = 0;
                return {
                  ...existing,
                  renewed: false,
                  expired: false,
                  verified: false,
                  reason: cls.kind === "forbidden" ? "http_403" : cls.kind,
                  verifyRequired: Boolean(cls.verifyRequired),
                  rateLimited: Boolean(cls.rateLimited),
                  softRateLimit: Boolean(cls.softRateLimit),
                  probeFailed: true,
                  transientError: cls.errMsg,
                  errMsg: cls.errMsg,
                  errCode: cls.errCode,
                  errorKind: !this.isConnected() ? ERROR_KINDS.CDP_DISCONNECTED : cls.errorKind,
                };
              }
              if (cls.kind === "auth_expired") {
                this._lastRenewResult = null;
                this._lastRenewAt = 0;
                return {
                  ...existing,
                  renewed: false,
                  expired: true,
                  reason: "session_rejected_after_reload",
                  verified: false,
                  probeFailed: false,
                  errorKind: ERROR_KINDS.AUTH_EXPIRED,
                  errCode: cls.errCode,
                  errMsg: cls.errMsg,
                };
              }
              if (!cls.ok) {
                this._lastRenewResult = null;
                this._lastRenewAt = 0;
                return {
                  ...existing,
                  renewed: false,
                  expired: false,
                  reason: "probe_failed",
                  probeFailed: true,
                  transientError: cls.errMsg,
                  errorKind: !this.isConnected() ? ERROR_KINDS.CDP_DISCONNECTED : cls.errorKind || ERROR_KINDS.NETWORK_ERROR,
                };
              }
              const verifiedRes = { ...existing, verified: true, probeFailed: false };
              this._lastRenewAt = Date.now();
              this._lastRenewResult = verifiedRes;
              return verifiedRes;
            } catch (err) {
              if (signal?.aborted || err?.code === ERROR_KINDS.ABORTED) {
                return {
                  ...existing,
                  renewed: false,
                  expired: false,
                  aborted: true,
                  reason: "aborted",
                  probeFailed: false,
                  transientError: "用户手动中止任务",
                  errorKind: ERROR_KINDS.ABORTED,
                };
              }
              this._lastRenewResult = null;
              this._lastRenewAt = 0;
              return {
                ...existing,
                renewed: false,
                expired: false,
                reason: "probe_failed",
                probeFailed: true,
                transientError: err?.message || String(err),
                errorKind: err?.code || classifyCdpOrNetworkError(err) || ERROR_KINDS.NETWORK_ERROR,
              };
            }
          },
          { signal }
        );
      }
      return existing;
    };

    if (this._renewPromise && !holdsLock) {
      let existing;
      if (signal) {
        existing = await new Promise((resolve, reject) => {
          if (signal.aborted) {
            reject(makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED));
            return;
          }
          let settled = false;
          const onAbort = () => {
            if (settled) return;
            settled = true;
            reject(makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED));
          };
          signal.addEventListener("abort", onAbort, { once: true });
          Promise.resolve(this._renewPromise).then(
            (val) => {
              if (settled) return;
              settled = true;
              signal.removeEventListener("abort", onAbort);
              resolve(val);
            },
            (err) => {
              if (settled) return;
              settled = true;
              signal.removeEventListener("abort", onAbort);
              reject(err);
            }
          );
        });
      } else {
        existing = await this._renewPromise;
      }
      return await verifyExistingResult(existing);
    }

    const executeRenewInsideLock = async () => {
      this._renewSeq = (this._renewSeq || 0) + 1;
      if (signal?.aborted) {
        return {
          renewed: false,
          expired: false,
          aborted: true,
          reason: "aborted",
          probeFailed: false,
          errorKind: ERROR_KINDS.ABORTED,
          transientError: "用户手动中止任务",
        };
      }
      if (!this.cdp || this.cdp.closed) {
        const res = {
          renewed: false,
          expired: false,
          reason: "not_connected",
          vid: "",
          skey: "",
          skeyExpires: 0,
          rt: "",
          rtExpires: 0,
          userName: "",
          probeFailed: false,
        };
        this._lastRenewResult = null;
        this._lastRenewAt = 0;
        return res;
      }

      const before = await this.readCookieSummary({ signal });
      if (before.cookieErrorKind === ERROR_KINDS.ABORTED || signal?.aborted) {
        return {
          renewed: false,
          expired: false,
          aborted: true,
          reason: "aborted",
          probeFailed: false,
          errorKind: ERROR_KINDS.ABORTED,
          transientError: "用户手动中止任务",
        };
      }
      if (before.cookieFetchError) {
        this._lastRenewResult = null;
        this._lastRenewAt = 0;
        return {
          renewed: false,
          expired: false,
          reason: before.cookieErrorKind === ERROR_KINDS.CDP_DISCONNECTED ? "cdp_disconnected" : "cookie_fetch_failed",
          probeFailed: true,
          transientError: before.cookieFetchError,
          errorKind: before.cookieErrorKind || ERROR_KINDS.NETWORK_ERROR,
          ...before,
        };
      }
      if (!before.vid) {
        this._lastRenewResult = null;
        this._lastRenewAt = 0;
        return { renewed: false, expired: false, reason: "not_logged_in", probeFailed: false, ...before };
      }

      const nowSec0 = Date.now() / 1000;
      if (!before.rt || (before.rtExpires > 0 && before.rtExpires <= nowSec0)) {
        this._lastRenewResult = null;
        this._lastRenewAt = 0;
        return {
          renewed: false,
          expired: true,
          reason: !before.rt ? "wr_rt_missing" : "wr_rt_expired",
          probeFailed: false,
          ...before,
        };
      }

      if (
        !force &&
        !verifyWithApi &&
        this._lastRenewAt &&
        Date.now() - this._lastRenewAt < 4000 &&
        this._lastRenewResult?.renewed
      ) {
        const skeyStillFresh =
          Boolean(before.skey) && (before.skeyExpires <= 0 || before.skeyExpires > nowSec0 + 60);
        if (skeyStillFresh) {
          return { ...this._lastRenewResult, ...before };
        }
      }

      let offLoad = () => {};
      let offNav = () => {};
      let loadEventFired = false;
      let navCommitted = false;
      const bindReloadListeners = () => {
        offLoad();
        offNav();
        offLoad = this.cdp.on("Page.loadEventFired", () => {
          loadEventFired = true;
          navCommitted = true;
        });
        offNav = this.cdp.on("Page.frameNavigated", (params) => {
          if (!params?.frame?.parentId) {
            navCommitted = true;
          }
        });
      };
      try {
        loadEventFired = false;
        navCommitted = false;
        bindReloadListeners();

        const href = String(
          (await this.cdp
            .evaluate("String(location.href || '')", { awaitPromise: false, timeoutMs: 4000, signal })
            .catch(() => "")) || ""
        );
        if (signal?.aborted) {
          return {
            renewed: false,
            expired: false,
            aborted: true,
            reason: "aborted",
            probeFailed: false,
            errorKind: ERROR_KINDS.ABORTED,
            transientError: "用户手动中止任务",
            ...before,
          };
        }
        if (!this.isConnected()) {
          this._lastRenewResult = null;
          this._lastRenewAt = 0;
          return {
            renewed: false,
            expired: false,
            reason: "cdp_disconnected",
            probeFailed: true,
            transientError: this.cdp?.disconnectReason || "CDP 连接已断开",
            errorKind: ERROR_KINDS.CDP_DISCONNECTED,
            ...before,
          };
        }

        // H4: Never call Page.navigate on an attached tab that drifted off-origin or failed href confirmation.
        if (!isSameOriginUrl(href, WEREAD_ORIGIN)) {
          offLoad();
          offNav();
          this.close();
          try {
            const reattached = await this.connect({
              autoLaunch: false,
              bringToFront: false,
              createTargetIfMissing: true,
              signal,
            });
            if (!reattached?.connected || !this.isConnected()) {
              this._lastRenewResult = null;
              this._lastRenewAt = 0;
              return {
                renewed: false,
                expired: false,
                reason: "cdp_disconnected",
                probeFailed: true,
                transientError: "目标标签页已离开微信读书域，且未能切换至专用微信读书标签页",
                errorKind: ERROR_KINDS.CDP_DISCONNECTED,
                ...before,
              };
            }
          } catch (switchErr) {
            if (signal?.aborted || switchErr?.code === ERROR_KINDS.ABORTED) {
              return {
                renewed: false,
                expired: false,
                aborted: true,
                reason: "aborted",
                probeFailed: false,
                errorKind: ERROR_KINDS.ABORTED,
                transientError: "用户手动中止任务",
                ...before,
              };
            }
            this._lastRenewResult = null;
            this._lastRenewAt = 0;
            const errorKind = switchErr?.code || classifyCdpOrNetworkError(switchErr) || ERROR_KINDS.CDP_DISCONNECTED;
            return {
              renewed: false,
              expired: false,
              reason: errorKind === ERROR_KINDS.CDP_DISCONNECTED ? "cdp_disconnected" : errorKind,
              probeFailed: true,
              transientError: switchErr?.message || "切换至微信读书专用标签页失败",
              errorKind,
              ...before,
            };
          }
          loadEventFired = false;
          navCommitted = false;
          bindReloadListeners();
        }

        const preReloadReady = String(
          (await this.cdp
            .evaluate("String(document.readyState || '')", { awaitPromise: false, timeoutMs: 3000, signal })
            .catch(() => "")) || ""
        );
        const reloadMarker = `__wx_wr_reload_${Date.now()}_${Math.random().toString(36).slice(2, 8)}`;
        const markerArmed =
          (await this.cdp
            .evaluate(
              `(() => { try { window.__wxReloadMarker = ${JSON.stringify(reloadMarker)}; return window.__wxReloadMarker === ${JSON.stringify(reloadMarker)}; } catch { return false; } })()`,
              { awaitPromise: false, timeoutMs: 2500, signal }
            )
            .catch(() => false)) === true;

        if (signal?.aborted) {
          return {
            renewed: false,
            expired: false,
            aborted: true,
            reason: "aborted",
            probeFailed: false,
            errorKind: ERROR_KINDS.ABORTED,
            transientError: "用户手动中止任务",
            ...before,
          };
        }
        if (!this.isConnected()) {
          this._lastRenewResult = null;
          this._lastRenewAt = 0;
          return {
            renewed: false,
            expired: false,
            reason: "cdp_disconnected",
            probeFailed: true,
            transientError: this.cdp?.disconnectReason || "CDP 连接已断开",
            errorKind: ERROR_KINDS.CDP_DISCONNECTED,
            ...before,
          };
        }
        try {
          const navRes = await this.cdp.send("Page.reload", { ignoreCache: false }, 15000, { signal });
          if (navRes?.errorText && navRes.errorText !== "net::ERR_ABORTED") {
            throw Object.assign(new Error(navRes.errorText), {
              code: classifyCdpOrNetworkError(navRes.errorText) || ERROR_KINDS.NETWORK_ERROR,
            });
          }
        } catch (reloadErr) {
          if (signal?.aborted || reloadErr?.code === ERROR_KINDS.ABORTED) {
            return {
              renewed: false,
              expired: false,
              aborted: true,
              reason: "aborted",
              probeFailed: false,
              errorKind: ERROR_KINDS.ABORTED,
              transientError: "用户手动中止任务",
              ...before,
            };
          }
          const errorKind =
            !this.isConnected() || reloadErr?.code === ERROR_KINDS.CDP_DISCONNECTED
              ? ERROR_KINDS.CDP_DISCONNECTED
              : reloadErr?.code || classifyCdpOrNetworkError(reloadErr) || ERROR_KINDS.NETWORK_ERROR;
          this._lastRenewResult = null;
          this._lastRenewAt = 0;
          return {
            renewed: false,
            expired: false,
            reason: errorKind === ERROR_KINDS.CDP_DISCONNECTED ? "cdp_disconnected" : errorKind,
            probeFailed: true,
            transientError: reloadErr?.message || "页面重载失败",
            errorKind,
            ...before,
          };
        }

        const deadline = Date.now() + 9000;
        let latest = before;
        while (Date.now() < deadline) {
          if (signal?.aborted || !this.isConnected()) break;
          await abortableSleep(220, signal);
          if (signal?.aborted || !this.isConnected()) break;
          const ready = String(
            (await this.cdp
              .evaluate("String(document.readyState || '')", { awaitPromise: false, timeoutMs: 3000, signal })
              .catch(() => "")) || ""
          );
          if (
            (ready === "loading" && preReloadReady !== "loading") ||
            (ready === "interactive" && preReloadReady === "complete")
          ) {
            navCommitted = true;
          }
          if (markerArmed && !navCommitted) {
            const markerStillPresent = await this.cdp
              .evaluate(
                `(() => { try { return window.__wxReloadMarker === ${JSON.stringify(reloadMarker)}; } catch { return null; } })()`,
                { awaitPromise: false, timeoutMs: 2500, signal }
              )
              .catch(() => null);
            if (markerStillPresent === false) {
              navCommitted = true;
            }
          }
          latest = await this.readCookieSummary({ signal });
          if (signal?.aborted || !this.isConnected()) break;
          const nowSec = Date.now() / 1000;
          const cookieChangedLoop =
            !latest.cookieFetchError &&
            Boolean(latest.skey) &&
            (latest.skey !== before.skey || (latest.skeyExpires > 0 && latest.skeyExpires > before.skeyExpires));
          const skeyFreshLoop =
            !latest.cookieFetchError &&
            Boolean(latest.skey) &&
            (latest.skeyExpires <= 0 || latest.skeyExpires > nowSec + 60);
          const pageReloaded = loadEventFired || (navCommitted && ready === "complete");

          if (cookieChangedLoop || (pageReloaded && latest.vid && skeyFreshLoop && !before.skey)) {
            if (loadEventFired) {
              await abortableSleep(150, signal);
              latest = await this.readCookieSummary({ signal });
            }
            break;
          }
          if (pageReloaded) {
            await abortableSleep(150, signal);
            latest = await this.readCookieSummary({ signal });
            break;
          }
        }

        if (signal?.aborted) {
          return {
            renewed: false,
            expired: false,
            aborted: true,
            reason: "aborted",
            probeFailed: false,
            errorKind: ERROR_KINDS.ABORTED,
            transientError: "用户手动中止任务",
            ...before,
          };
        }

        if (!this.cdp || this.cdp.closed) {
          this._lastRenewResult = null;
          this._lastRenewAt = 0;
          return {
            renewed: false,
            expired: false,
            reason: "cdp_disconnected",
            probeFailed: true,
            transientError: this.cdp?.disconnectReason || "CDP 连接已断开",
            errorKind: ERROR_KINDS.CDP_DISCONNECTED,
            ...before,
          };
        }

        latest = await this.readCookieSummary({ signal });
        if (latest.cookieErrorKind === ERROR_KINDS.ABORTED || signal?.aborted) {
          return {
            renewed: false,
            expired: false,
            aborted: true,
            reason: "aborted",
            probeFailed: false,
            errorKind: ERROR_KINDS.ABORTED,
            transientError: "用户手动中止任务",
            ...before,
          };
        }
        if (latest.cookieFetchError) {
          this._lastRenewResult = null;
          this._lastRenewAt = 0;
          return {
            renewed: false,
            expired: false,
            reason: latest.cookieErrorKind === ERROR_KINDS.CDP_DISCONNECTED ? "cdp_disconnected" : "cookie_fetch_failed",
            probeFailed: true,
            transientError: latest.cookieFetchError,
            errorKind: latest.cookieErrorKind || ERROR_KINDS.NETWORK_ERROR,
            ...before,
          };
        }
        const nowSecEnd = Date.now() / 1000;
        if (!latest.vid || !latest.rt || (latest.rtExpires > 0 && latest.rtExpires <= nowSecEnd)) {
          this._lastRenewResult = null;
          this._lastRenewAt = 0;
          return {
            renewed: false,
            expired: true,
            reason: !latest.rt ? "wr_rt_missing" : "wr_rt_expired",
            probeFailed: false,
            ...latest,
          };
        }

        const cookieChanged =
          Boolean(latest.skey) &&
          (latest.skey !== before.skey || (latest.skeyExpires > 0 && latest.skeyExpires > before.skeyExpires));
        const skeyFresh =
          Boolean(latest.skey) && (latest.skeyExpires <= 0 || latest.skeyExpires > nowSecEnd + 60);

        if (verifyWithApi || !cookieChanged || !skeyFresh) {
          let probe;
          try {
            probe = await this._runUserProbe(latest.vid, { signal });
          } catch (err) {
            if (signal?.aborted || err?.code === ERROR_KINDS.ABORTED) {
              return {
                renewed: false,
                expired: false,
                aborted: true,
                reason: "aborted",
                probeFailed: false,
                errorKind: ERROR_KINDS.ABORTED,
                transientError: "用户手动中止任务",
                ...latest,
              };
            }
            this._lastRenewResult = null;
            this._lastRenewAt = 0;
            const errorKind =
              !this.isConnected()
                ? ERROR_KINDS.CDP_DISCONNECTED
                : err?.code || classifyCdpOrNetworkError(err) || ERROR_KINDS.NETWORK_ERROR;
            return {
              renewed: false,
              expired: false,
              reason: errorKind === ERROR_KINDS.CDP_DISCONNECTED ? "cdp_disconnected" : "probe_failed",
              probeFailed: true,
              transientError: err?.message || String(err),
              errorKind,
              ...latest,
            };
          }
          const cls = classifyWeReadUserProbeResult(probe, { targetVid: latest.vid || before.vid });
          if (cls.kind === "verify_required" || cls.kind === "rate_limit" || cls.kind === "forbidden") {
            this._lastRenewResult = null;
            this._lastRenewAt = 0;
            const errorKind = !this.isConnected() ? ERROR_KINDS.CDP_DISCONNECTED : cls.errorKind;
            return {
              renewed: false,
              expired: false,
              verified: false,
              reason:
                errorKind === ERROR_KINDS.CDP_DISCONNECTED
                  ? "cdp_disconnected"
                  : cls.kind === "forbidden"
                  ? "http_403"
                  : cls.kind,
              verifyRequired: Boolean(cls.verifyRequired),
              rateLimited: Boolean(cls.rateLimited),
              softRateLimit: Boolean(cls.softRateLimit),
              probeFailed: true,
              transientError: cls.errMsg,
              errMsg: cls.errMsg,
              errCode: cls.errCode,
              errorKind,
              ...latest,
            };
          }
          if (cls.kind === "auth_expired") {
            const expRes = {
              renewed: false,
              expired: true,
              reason: "session_rejected_after_reload",
              verified: false,
              probeFailed: false,
              errorKind: ERROR_KINDS.AUTH_EXPIRED,
              errCode: cls.errCode,
              errMsg: cls.errMsg,
              ...latest,
            };
            this._lastRenewAt = Date.now();
            this._lastRenewResult = expRes;
            return expRes;
          }
          if (!cls.ok) {
            this._lastRenewResult = null;
            this._lastRenewAt = 0;
            const errorKind = !this.isConnected()
              ? ERROR_KINDS.CDP_DISCONNECTED
              : cls.errorKind || ERROR_KINDS.NETWORK_ERROR;
            return {
              renewed: false,
              expired: false,
              reason: errorKind === ERROR_KINDS.CDP_DISCONNECTED ? "cdp_disconnected" : "probe_failed",
              probeFailed: true,
              transientError: cls.errMsg || `HTTP ${probe?.status || 0}`,
              errorKind,
              ...latest,
            };
          }
          if (!cookieChanged) {
            this._lastRenewResult = null;
            this._lastRenewAt = 0;
            return {
              renewed: false,
              sessionValid: true,
              expired: false,
              reason: "still_valid_unrenewed",
              verified: true,
              probeFailed: false,
              ...latest,
            };
          }
          const okRes = {
            renewed: true,
            sessionValid: true,
            expired: false,
            reason: "cookie_refreshed",
            verified: true,
            probeFailed: false,
            ...latest,
          };
          this._lastRenewAt = Date.now();
          this._lastRenewResult = okRes;
          return okRes;
        }

        const okRes = {
          renewed: true,
          expired: false,
          reason: "cookie_refreshed",
          verified: false,
          probeFailed: false,
          ...latest,
        };
        this._lastRenewAt = Date.now();
        this._lastRenewResult = okRes;
        return okRes;
      } catch (err) {
        if (signal?.aborted || err?.code === ERROR_KINDS.ABORTED) {
          return {
            renewed: false,
            expired: false,
            aborted: true,
            reason: "aborted",
            probeFailed: false,
            errorKind: ERROR_KINDS.ABORTED,
            transientError: "用户手动中止任务",
            ...before,
          };
        }
        this._lastRenewResult = null;
        this._lastRenewAt = 0;
        const errorKind =
          !this.isConnected()
            ? ERROR_KINDS.CDP_DISCONNECTED
            : err?.code || classifyCdpOrNetworkError(err) || ERROR_KINDS.CDP_DISCONNECTED;
        return {
          renewed: false,
          expired: false,
          reason: errorKind === ERROR_KINDS.CDP_DISCONNECTED ? "cdp_disconnected" : errorKind,
          probeFailed:
            errorKind === ERROR_KINDS.CDP_TIMEOUT ||
            errorKind === ERROR_KINDS.NETWORK_ERROR ||
            errorKind === ERROR_KINDS.CDP_DISCONNECTED,
          transientError: err?.message || String(err),
          errorKind,
          ...before,
        };
      } finally {
        offLoad();
        offNav();
      }
    };

    if (holdsLock) {
      return await executeRenewInsideLock();
    }

    const seqBeforeQueue = this._renewSeq || 0;
    const runner = runWithCdpLock(
      this.port,
      async () => {
        if (!force && (this._renewSeq || 0) !== seqBeforeQueue && this._lastRenewResult) {
          const prev = this._lastRenewResult;
          if (prev.renewed || prev.expired) {
            return await verifyExistingResult(prev);
          }
        }
        return await executeRenewInsideLock();
      },
      { signal }
    );

    this._renewPromise = runner;
    try {
      return await runner;
    } finally {
      if (this._renewPromise === runner) {
        this._renewPromise = null;
      }
    }
  }

  async ensureFreshSession({ minTtlSec = 300, signal = null } = {}) {
    return await runWithCdpLock(
      this.port,
      async () => {
        if (signal?.aborted) {
          return {
            fresh: false,
            renewed: false,
            expired: false,
            aborted: true,
            reason: "aborted",
            errorKind: ERROR_KINDS.ABORTED,
          };
        }
        if (!this.cdp || this.cdp.closed) {
          return {
            fresh: false,
            renewed: false,
            expired: false,
            reason: "not_connected",
            errorKind: ERROR_KINDS.CDP_DISCONNECTED,
          };
        }
        const c = await this.readCookieSummary({ signal });
        if (c.cookieErrorKind === ERROR_KINDS.ABORTED || signal?.aborted) {
          return {
            fresh: false,
            renewed: false,
            expired: false,
            aborted: true,
            reason: "aborted",
            errorKind: ERROR_KINDS.ABORTED,
          };
        }
        if (c.cookieFetchError) {
          return {
            fresh: false,
            renewed: false,
            expired: false,
            probeFailed: true,
            transientError: c.cookieFetchError,
            reason: c.cookieErrorKind === ERROR_KINDS.CDP_DISCONNECTED ? "cdp_disconnected" : "cookie_fetch_failed",
            errorKind: c.cookieErrorKind || ERROR_KINDS.NETWORK_ERROR,
          };
        }
        if (!c.vid) {
          return {
            fresh: false,
            renewed: false,
            expired: false,
            reason: "not_logged_in",
            errorKind: ERROR_KINDS.AUTH_EXPIRED,
            ...c,
          };
        }
        const nowSec = Date.now() / 1000;
        const ttl = c.skeyExpires > 0 ? c.skeyExpires - nowSec : Infinity;
        if (!c.skey || ttl < minTtlSec) {
          const res = await this.trySilentRenewSession({ verifyWithApi: true, signal });
          return { fresh: Boolean(res.renewed || res.sessionValid), ...res };
        }
        return {
          fresh: true,
          renewed: false,
          expired: false,
          reason: "still_fresh",
          probeFailed: false,
          ...c,
        };
      },
      { signal }
    );
  }

  async checkLogin({ probeApi = false, autoRenew = true, signal = null } = {}) {
    return await runWithCdpLock(
      this.port,
      async () => {
        if (signal?.aborted) {
          return {
            browserRunning: this.isConnected(),
            loggedIn: false,
            verified: false,
            probeFailed: false,
            aborted: true,
            errorKind: ERROR_KINDS.ABORTED,
            vid: "",
            userName: "",
            expired: false,
            errMsg: "用户手动中止任务",
          };
        }
        if (!this.cdp || this.cdp.closed) {
          return {
            browserRunning: false,
            loggedIn: false,
            verified: false,
            probeFailed: Boolean(probeApi),
            transientError: probeApi ? "CDP 连接已断开" : "",
            errorKind: ERROR_KINDS.CDP_DISCONNECTED,
            vid: "",
            userName: "",
            expired: false,
          };
        }

        let c = await this.readCookieSummary({ signal });
        if (c.cookieErrorKind === ERROR_KINDS.ABORTED || signal?.aborted) {
          return {
            browserRunning: this.isConnected(),
            loggedIn: false,
            verified: false,
            probeFailed: false,
            aborted: true,
            errorKind: ERROR_KINDS.ABORTED,
            vid: c.vid,
            userName: c.userName,
            expired: false,
            errMsg: "用户手动中止任务",
          };
        }
        if (!this.isConnected()) {
          return {
            browserRunning: false,
            loggedIn: false,
            verified: false,
            probeFailed: Boolean(probeApi),
            transientError: c.cookieFetchError || "CDP 连接已断开",
            errorKind: ERROR_KINDS.CDP_DISCONNECTED,
            vid: c.vid,
            userName: c.userName,
            expired: false,
          };
        }
        if (c.cookieFetchError) {
          return {
            browserRunning: true,
            loggedIn: false,
            verified: false,
            probeFailed: true,
            transientError: c.cookieFetchError,
            errorKind: c.cookieErrorKind || ERROR_KINDS.NETWORK_ERROR,
            vid: "",
            userName: "",
            expired: false,
          };
        }

        let didRenew = false;
        const nowSec = Date.now() / 1000;
        const skeyMissingOrExpiring = !c.skey || (c.skeyExpires > 0 && c.skeyExpires - nowSec < 300);

        if (autoRenew && c.vid && c.rt && skeyMissingOrExpiring) {
          const renewRes = await this.trySilentRenewSession({ verifyWithApi: true, signal });
          if (renewRes.aborted || renewRes.errorKind === ERROR_KINDS.ABORTED || signal?.aborted) {
            return {
              browserRunning: this.isConnected(),
              loggedIn: false,
              verified: false,
              probeFailed: false,
              aborted: true,
              errorKind: ERROR_KINDS.ABORTED,
              vid: c.vid || renewRes.vid || "",
              userName: c.userName || renewRes.userName || "",
              expired: false,
              errMsg: "用户手动中止任务",
            };
          }
          didRenew = Boolean(renewRes.renewed);
          c = await this.readCookieSummary({ signal });
          if (c.cookieErrorKind === ERROR_KINDS.ABORTED || signal?.aborted) {
            return {
              browserRunning: this.isConnected(),
              loggedIn: false,
              verified: false,
              probeFailed: false,
              aborted: true,
              errorKind: ERROR_KINDS.ABORTED,
              vid: c.vid || renewRes.vid || "",
              userName: c.userName || renewRes.userName || "",
              expired: false,
              errMsg: "用户手动中止任务",
            };
          }
          if (!this.isConnected() || renewRes.reason === "cdp_disconnected" || renewRes.errorKind === ERROR_KINDS.CDP_DISCONNECTED) {
            return {
              browserRunning: false,
              loggedIn: false,
              verified: false,
              probeFailed: Boolean(probeApi || renewRes.probeFailed),
              transientError: renewRes.transientError || c.cookieFetchError || "CDP 连接已断开",
              errorKind: ERROR_KINDS.CDP_DISCONNECTED,
              vid: c.vid || renewRes.vid || "",
              userName: c.userName || renewRes.userName || "",
              expired: false,
            };
          }
          if (c.cookieFetchError) {
            return {
              browserRunning: true,
              loggedIn: false,
              verified: false,
              probeFailed: true,
              transientError: c.cookieFetchError,
              errorKind: c.cookieErrorKind || ERROR_KINDS.NETWORK_ERROR,
              vid: c.vid || renewRes.vid || "",
              userName: c.userName || renewRes.userName || "",
              expired: false,
            };
          }
          if (renewRes.probeFailed) {
            const isExplicitReject = Boolean(
              renewRes.verifyRequired ||
                renewRes.rateLimited ||
                renewRes.errCode === 403 ||
                renewRes.reason === "http_403" ||
                renewRes.errorKind === ERROR_KINDS.VERIFY_REQUIRED ||
                renewRes.errorKind === ERROR_KINDS.RATE_LIMIT
            );
            const skeyValidNow =
              !isExplicitReject &&
              Boolean(c.vid && c.skey && !(c.skeyExpires > 0 && c.skeyExpires <= Date.now() / 1000));
            return {
              browserRunning: true,
              loggedIn: skeyValidNow,
              verified: false,
              probeFailed: true,
              verifyRequired: Boolean(renewRes.verifyRequired),
              rateLimited: Boolean(renewRes.rateLimited),
              ...(renewRes.errCode ? { errCode: renewRes.errCode } : {}),
              ...(renewRes.errMsg ? { errMsg: renewRes.errMsg } : {}),
              transientError: renewRes.transientError || renewRes.errMsg || "会话续期探测失败",
              errorKind: renewRes.errorKind || ERROR_KINDS.NETWORK_ERROR,
              renewed: false,
              vid: c.vid || renewRes.vid || "",
              userName: c.userName || renewRes.userName || "",
              expired: false,
            };
          }
          if (renewRes.expired) {
            return {
              browserRunning: true,
              loggedIn: false,
              verified: renewRes.verified ?? true,
              probeFailed: false,
              errorKind: ERROR_KINDS.AUTH_EXPIRED,
              vid: c.vid || renewRes.vid || "",
              userName: c.userName || renewRes.userName || "",
              expired: true,
              errMsg: renewRes.errMsg || "登录已过期，请重新扫码",
            };
          }
        }

        let { vid, skey, skeyExpires, rt, userName } = c;
        const skeyExpired = skeyExpires > 0 && skeyExpires <= Date.now() / 1000;
        if (!vid || !skey || skeyExpired) {
          return {
            browserRunning: true,
            loggedIn: false,
            verified: true,
            probeFailed: false,
            errorKind: vid ? ERROR_KINDS.AUTH_EXPIRED : null,
            vid,
            userName,
            expired: Boolean(vid),
          };
        }

        if (probeApi) {
          try {
            let probe = await this._runUserProbe(vid, { signal });
            let cls = classifyWeReadUserProbeResult(probe, { targetVid: vid });

            if (cls.kind === "auth_expired" && autoRenew && rt && !didRenew) {
              const renewed = await this.trySilentRenewSession({ verifyWithApi: true, signal });
              if (renewed.aborted || renewed.errorKind === ERROR_KINDS.ABORTED || signal?.aborted) {
                return {
                  browserRunning: this.isConnected(),
                  loggedIn: false,
                  verified: false,
                  probeFailed: false,
                  aborted: true,
                  errorKind: ERROR_KINDS.ABORTED,
                  vid: renewed.vid || vid,
                  userName: renewed.userName || userName,
                  expired: false,
                  errMsg: "用户手动中止任务",
                };
              }
              didRenew = Boolean(renewed.renewed);
              if (renewed.expired) {
                return {
                  browserRunning: true,
                  loggedIn: false,
                  verified: renewed.verified ?? true,
                  probeFailed: false,
                  errorKind: ERROR_KINDS.AUTH_EXPIRED,
                  vid: renewed.vid || vid,
                  userName: renewed.userName || userName,
                  expired: true,
                  errCode: cls.errCode ?? probe?.data?.errCode,
                  errMsg: cls.errMsg || probe?.data?.errMsg || "登录已过期，请重新扫码",
                };
              }
              if (renewed.probeFailed || !this.isConnected() || renewed.reason === "cdp_disconnected") {
                const disconnected = !this.isConnected() || renewed.reason === "cdp_disconnected";
                return {
                  browserRunning: !disconnected,
                  loggedIn: false,
                  verified: false,
                  probeFailed: true,
                  verifyRequired: Boolean(renewed.verifyRequired),
                  rateLimited: Boolean(renewed.rateLimited),
                  softRateLimit: Boolean(renewed.softRateLimit),
                  ...(renewed.errCode ? { errCode: renewed.errCode } : {}),
                  ...(renewed.errMsg ? { errMsg: renewed.errMsg } : {}),
                  transientError: renewed.transientError || renewed.errMsg || (disconnected ? "CDP 连接已断开" : "会话探测失败"),
                  errorKind: disconnected
                    ? ERROR_KINDS.CDP_DISCONNECTED
                    : renewed.errorKind || ERROR_KINDS.NETWORK_ERROR,
                  renewed: false,
                  vid: renewed.vid || vid,
                  userName: renewed.userName || userName,
                  expired: false,
                };
              }
              if (renewed.renewed && renewed.vid) {
                vid = renewed.vid;
                if (renewed.userName) userName = renewed.userName;
                probe = await this._runUserProbe(vid, { signal });
                cls = classifyWeReadUserProbeResult(probe, { targetVid: vid });
              }
            }

            if (cls.kind === "verify_required" || cls.kind === "rate_limit" || cls.kind === "forbidden") {
              return {
                browserRunning: this.isConnected(),
                loggedIn: false,
                verified: false,
                probeFailed: true,
                verifyRequired: Boolean(cls.verifyRequired),
                rateLimited: Boolean(cls.rateLimited),
                softRateLimit: Boolean(cls.softRateLimit),
                errCode: cls.errCode,
                errMsg: cls.errMsg,
                transientError: cls.errMsg,
                errorKind: !this.isConnected() ? ERROR_KINDS.CDP_DISCONNECTED : cls.errorKind,
                renewed: didRenew,
                vid,
                userName,
                expired: false,
              };
            }

            if (cls.kind === "auth_expired") {
              return {
                browserRunning: true,
                loggedIn: false,
                verified: true,
                probeFailed: false,
                errorKind: ERROR_KINDS.AUTH_EXPIRED,
                vid,
                userName,
                expired: true,
                errCode: cls.errCode ?? probe?.data?.errCode,
                errMsg: cls.errMsg || probe?.data?.errMsg || "登录已过期，请重新扫码",
              };
            }

            if (!cls.ok) {
              if (!this.isConnected()) {
                return {
                  browserRunning: false,
                  loggedIn: false,
                  verified: false,
                  probeFailed: true,
                  transientError: probe?.error || "CDP 连接已断开",
                  errorKind: ERROR_KINDS.CDP_DISCONNECTED,
                  vid,
                  userName,
                  expired: false,
                };
              }
              const errorKind = cls.errorKind || classifyCdpOrNetworkError(probe) || ERROR_KINDS.NETWORK_ERROR;
              return {
                browserRunning: true,
                loggedIn: true,
                verified: false,
                probeFailed: true,
                transientError: cls.errMsg || probe?.error || `HTTP ${probe?.status || 0}`,
                errorKind,
                renewed: didRenew,
                vid,
                userName,
                expired: false,
              };
            }

            if (probe?.data?.name) {
              userName = String(probe.data.name);
            }

            return {
              browserRunning: true,
              loggedIn: true,
              verified: true,
              probeFailed: false,
              transientError: "",
              errorKind: null,
              renewed: didRenew,
              vid,
              userName,
              expired: false,
            };
          } catch (err) {
            if (signal?.aborted || err?.code === ERROR_KINDS.ABORTED) {
              return {
                browserRunning: this.isConnected(),
                loggedIn: false,
                verified: false,
                probeFailed: false,
                aborted: true,
                errorKind: ERROR_KINDS.ABORTED,
                vid,
                userName,
                expired: false,
                errMsg: "用户手动中止任务",
              };
            }
            const errorKind =
              err?.code || (!this.isConnected() ? ERROR_KINDS.CDP_DISCONNECTED : classifyCdpOrNetworkError(err)) || ERROR_KINDS.NETWORK_ERROR;
            if (!this.isConnected() || errorKind === ERROR_KINDS.CDP_DISCONNECTED) {
              return {
                browserRunning: false,
                loggedIn: false,
                verified: false,
                probeFailed: true,
                transientError: err?.message || "CDP 连接已断开",
                errorKind: ERROR_KINDS.CDP_DISCONNECTED,
                vid,
                userName,
                expired: false,
              };
            }
            return {
              browserRunning: true,
              loggedIn: true,
              verified: false,
              probeFailed: true,
              transientError: err?.message || "登录探测超时或异常",
              errorKind,
              renewed: didRenew,
              vid,
              userName,
              expired: false,
            };
          }
        }

        return {
          browserRunning: true,
          loggedIn: true,
          verified: didRenew,
          probeFailed: false,
          transientError: "",
          errorKind: null,
          renewed: didRenew,
          vid,
          userName,
          expired: false,
        };
      },
      { signal }
    );
  }

  _buildPreRenewFailure(fresh) {
    if (!fresh) return null;
    if (fresh.aborted || fresh.errorKind === ERROR_KINDS.ABORTED) {
      throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
    }
    if (fresh.verifyRequired || fresh.errorKind === ERROR_KINDS.VERIFY_REQUIRED) {
      return {
        ok: false,
        status: fresh.errCode === 403 ? 403 : 200,
        errCode: -2041,
        verifyRequired: true,
        rateLimited: false,
        probeFailed: Boolean(fresh.probeFailed),
        errorKind: ERROR_KINDS.VERIFY_REQUIRED,
        errMsg: fresh.errMsg || fresh.transientError || formatWeReadErrMsg(-2041),
      };
    }
    if (fresh.rateLimited || fresh.errorKind === ERROR_KINDS.RATE_LIMIT) {
      return {
        ok: false,
        status: 429,
        errCode: fresh.errCode || -2013,
        rateLimited: true,
        softRateLimit: Boolean(fresh?.softRateLimit),
        probeFailed: Boolean(fresh.probeFailed),
        errorKind: ERROR_KINDS.RATE_LIMIT,
        errMsg: fresh.errMsg || fresh.transientError || formatWeReadErrMsg(fresh.errCode || -2013),
      };
    }
    if (fresh.expired || fresh.errorKind === ERROR_KINDS.AUTH_EXPIRED) {
      return {
        ok: false,
        status: 401,
        errCode: -2012,
        expired: true,
        sessionExpired: true,
        errorKind: ERROR_KINDS.AUTH_EXPIRED,
        errMsg: fresh.errMsg || formatWeReadErrMsg(-2012, fresh.reason || ""),
      };
    }
    if (
      fresh.probeFailed ||
      fresh.errorKind === ERROR_KINDS.CDP_DISCONNECTED ||
      fresh.reason === "cdp_disconnected" ||
      fresh.reason === "not_connected"
    ) {
      const errorKind =
        !this.isConnected() || fresh.reason === "cdp_disconnected" || fresh.reason === "not_connected"
          ? ERROR_KINDS.CDP_DISCONNECTED
          : fresh.errorKind || ERROR_KINDS.NETWORK_ERROR;
      return {
        ok: false,
        status: fresh.errCode === 403 ? 403 : 0,
        errCode: fresh.errCode || -1,
        probeFailed: true,
        errorKind,
        errMsg: fresh.errMsg || fresh.transientError || "会话续期探测失败",
      };
    }
    return null;
  }

  /**
   * Call GET https://weread.qq.com/web/mp/articles?bookId=...&offset=...
   * Automatically renews wr_skey via wr_rt once if -2012/-2010/401 occurs mid-session.
   */
  async fetchArticlesPage(bookId, offset = 0, { allowRenew = true, _allowOffOriginRetry = true, signal = null } = {}) {
    return await runWithCdpLock(
      this.port,
      async () => {
        if (signal?.aborted) {
          throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
        }
        if (!this.cdp || this.cdp.closed) {
          throw makeCodedError("微信读书浏览器连接已断开，请重新点击「登录微信读书」", ERROR_KINDS.CDP_DISCONNECTED);
        }

        const c = await this.readCookieSummary({ signal });
        if (c.cookieErrorKind === ERROR_KINDS.ABORTED || signal?.aborted) {
          throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
        }
        if (!this.isConnected()) {
          throw makeCodedError("微信读书浏览器连接已断开，请重新点击「登录微信读书」", ERROR_KINDS.CDP_DISCONNECTED);
        }
        if (c.vid && (!c.skey || (c.skeyExpires > 0 && c.skeyExpires - Date.now() / 1000 < 300))) {
          const fresh = await this.ensureFreshSession({ minTtlSec: 300, signal });
          const preFailure = this._buildPreRenewFailure(fresh);
          if (preFailure) return preFailure;
        }

        const endpoint = `/web/mp/articles?bookId=${encodeURIComponent(bookId)}&offset=${encodeURIComponent(String(offset))}`;
        const abortToken = randomUUID();
        const verifyGuard = attachCdpVerifyRedirectGuard(this.cdp, abortToken);
        let result;
        try {
          result = await this.cdp.evaluate(
            `(async () => {
              if (typeof location === 'object' && location !== null && location.origin !== ${JSON.stringify(WEREAD_ORIGIN)}) {
                return { ok: false, offOrigin: true, status: 0, error: 'off_origin' };
              }
              const ac = new AbortController();
              ${buildInPageAbortRegisterJs(abortToken, "ac")}
              const timer = setTimeout(() => ac.abort(new Error('inpage_timeout')), 18000);
              let gotStatus = 0;
              let gotOk = false;
              let gotFinalUrl = '';
              ${IN_PAGE_BOUNDED_BODY_JS}
              ${IN_PAGE_SNIPPET_EXTRACT_JS}
              try {
                const res = await fetch(${JSON.stringify(endpoint)}, {
                  method: 'GET',
                  credentials: 'include',
                  redirect: 'manual',
                  headers: { 'Accept': 'application/json, text/plain, */*' },
                  signal: ac.signal
                });
                const gotType = String(res.type || '');
                gotStatus = Number(res.status || 0);
                gotOk = Boolean(res.ok);
                gotFinalUrl = String(res.url || '');
                const gotLocation = (res.headers && typeof res.headers.get === 'function' ? res.headers.get('location') : '') || '';
                if (gotType === 'opaqueredirect' || (gotStatus >= 300 && gotStatus < 400)) {
                  try { res.body && res.body.cancel && res.body.cancel().catch(() => {}); } catch {}
                  return {
                    ok: false,
                    status: gotStatus || 0,
                    finalUrl: gotFinalUrl || String(gotLocation || ''),
                    redirectBlocked: true,
                    opaqueredirect: gotType === 'opaqueredirect',
                    redirectLocation: String(gotLocation || ''),
                    error: '请求触发非预期重定向 (' + (gotType === 'opaqueredirect' ? 'opaqueredirect' : ('HTTP ' + gotStatus)) + ')'
                  };
                }
                const bRes = gotStatus === 429
                  ? await readBoundedBody(res, ac, 3000, 65536)
                  : await readBoundedBody(res, ac, 0, 4194304);
                const text = bRes.text || '';
                const bodyTimedOut = Boolean(bRes.timedOut);
                let json = null;
                try { json = JSON.parse(text); } catch {}
                let verifySnippet = '';
                let rateLimitSnippet = '';
                if (!json) {
                  const snips = extractRiskSnippets(text);
                  verifySnippet = snips.verifySnippet;
                  rateLimitSnippet = snips.rateLimitSnippet;
                }
                if (gotStatus !== 429 && bodyTimedOut) {
                  return {
                    ok: false,
                    status: gotStatus || 0,
                    finalUrl: gotFinalUrl,
                    bodyTimedOut: true,
                    aborted: true,
                    error: '请求超时 (18000ms)',
                    textHead: text.slice(0, 8192),
                    verifySnippet,
                    rateLimitSnippet
                  };
                }
                return {
                  ok: gotStatus === 429 ? false : gotOk,
                  status: gotStatus,
                  finalUrl: gotFinalUrl,
                  ...(gotStatus === 429 ? { rateLimited: true, bodyTimedOut } : {}),
                  json,
                  textHead: json ? '' : text.slice(0, 8192),
                  verifySnippet,
                  rateLimitSnippet
                };
              } catch (err) {
                if (gotStatus === 429) {
                  return {
                    ok: false,
                    status: 429,
                    finalUrl: gotFinalUrl,
                    rateLimited: true,
                    bodyTimedOut: true,
                    json: null,
                    textHead: '',
                    verifySnippet: '',
                    rateLimitSnippet: ''
                  };
                }
                const aborted = ac.signal.aborted || (err && err.name === 'AbortError');
                return { ok: false, status: gotStatus || 0, finalUrl: gotFinalUrl, aborted, error: aborted ? '请求超时 (18000ms)' : String(err && err.message || err) };
              } finally {
                clearTimeout(timer);
                ${buildInPageAbortCleanupJs(abortToken, "ac")}
              }
            })()`,
            { awaitPromise: true, timeoutMs: 25000, signal, abortToken }
          );
        } catch (evalErr) {
          if (verifyGuard.verifyRedirected && !signal?.aborted) {
            return {
              ok: false,
              status: 200,
              httpStatus: 200,
              errCode: -2041,
              verifyRequired: true,
              rateLimited: false,
              errorKind: ERROR_KINDS.VERIFY_REQUIRED,
              errMsg: formatWeReadErrMsg(-2041),
            };
          }
          throw evalErr;
        } finally {
          verifyGuard.dispose();
        }

        if (
          verifyGuard.verifyRedirected ||
          isWechatVerifyUrl(result?.redirectLocation) ||
          isWechatVerifyUrl(result?.finalUrl)
        ) {
          return {
            ok: false,
            status: result?.status || 200,
            httpStatus: result?.status || 200,
            errCode: -2041,
            verifyRequired: true,
            rateLimited: false,
            errorKind: ERROR_KINDS.VERIFY_REQUIRED,
            errMsg: formatWeReadErrMsg(-2041),
          };
        }

        if (result?.offOrigin) {
          this.close();
          if (_allowOffOriginRetry && !signal?.aborted) {
            const conn = await this.connect({
              autoLaunch: false,
              bringToFront: false,
              createTargetIfMissing: true,
              signal,
            }).catch(() => ({ connected: false }));
            if (conn?.connected && this.isConnected()) {
              return await this.fetchArticlesPage(bookId, offset, {
                allowRenew,
                _allowOffOriginRetry: false,
                signal,
              });
            }
          }
          throw makeCodedError("微信读书标签页已离开目标域名，连接已断开", ERROR_KINDS.CDP_DISCONNECTED);
        }

        if (!result) {
          return { ok: false, status: 0, errCode: -1, errorKind: ERROR_KINDS.NETWORK_ERROR, errMsg: "接口返回为空" };
        }
        if (result.error) {
          return classifyInPageFetchError(result, "微信读书目录接口");
        }
        if (isWechatVerifyUrl(result.finalUrl)) {
          return {
            ok: false,
            status: result.status || 200,
            httpStatus: result.status || 200,
            errCode: -2041,
            verifyRequired: true,
            rateLimited: false,
            errorKind: ERROR_KINDS.VERIFY_REQUIRED,
            errMsg: formatWeReadErrMsg(-2041),
          };
        }
        const data = result.json;
        if (!data) {
          const sampleText = String(result.verifySnippet || result.textHead || "");
          const rateText = String(result.rateLimitSnippet || result.textHead || "");
          const hasPartialVerifyCode = /"(?:errCode|errcode|ret)"\s*:\s*"?-2041"?(?=\s*[,}\s]|$)/.test(sampleText);
          const hasPartialRateCode = /"(?:errCode|errcode|ret)"\s*:\s*"?(?:-2013|200013)"?(?=\s*[,}\s]|$)/.test(rateText);
          let softErr = result.verifySnippet
            ? detectWeReadSoftError(result.verifySnippet)
            : { isError: false, kind: null, message: "" };
          if (!softErr.isError || softErr.kind !== "verify_required") {
            const headErr = detectWeReadSoftError(result.textHead || "");
            if (headErr.isError) {
              softErr = headErr;
            } else if (result.rateLimitSnippet) {
              const rateErr = detectWeReadSoftError(result.rateLimitSnippet);
              if (rateErr.isError) {
                softErr = rateErr;
              }
            }
          }
          if (
            softErr.kind === "verify_required" ||
            hasPartialVerifyCode ||
            /secitptpage\/verify|环境异常|完成验证后即可继续访问|ErrorNeedVerify|verify_required/i.test(sampleText)
          ) {
            return {
              ok: false,
              status: result.status || 200,
              httpStatus: result.status || 200,
              errCode: -2041,
              verifyRequired: true,
              rateLimited: false,
              errorKind: ERROR_KINDS.VERIFY_REQUIRED,
              errMsg: softErr.kind === "verify_required" ? softErr.message : formatWeReadErrMsg(-2041),
            };
          }
          if (hasPartialRateCode) {
            const codeMatch = rateText.match(/"(?:errCode|errcode|ret)"\s*:\s*"?(-2013|200013)"?(?=\s*[,}\s]|$)/);
            const parsedCode = codeMatch ? Number(codeMatch[1]) : -2013;
            return {
              ok: false,
              status: 429,
              httpStatus: result.status || 429,
              errCode: parsedCode,
              softRateLimit: false,
              rateLimited: true,
              errorKind: ERROR_KINDS.RATE_LIMIT,
              errMsg: formatWeReadErrMsg(parsedCode),
            };
          }
          if (softErr.isError && softErr.kind === "rate_limit") {
            const actualHttpStatus = Number(result.status || 200);
            return {
              ok: false,
              status: 429,
              httpStatus: actualHttpStatus,
              errCode: -2013,
              softRateLimit: actualHttpStatus !== 429,
              rateLimited: true,
              errorKind: ERROR_KINDS.RATE_LIMIT,
              errMsg: softErr.message,
            };
          }
          if (result.status === 429 || result.rateLimited) {
            return {
              ok: false,
              status: 429,
              httpStatus: result.status || 429,
              errCode: 429,
              softRateLimit: false,
              rateLimited: true,
              errorKind: ERROR_KINDS.RATE_LIMIT,
              errMsg: formatWeReadErrMsg(429),
            };
          }
          if (result.status === 401) {
            if (allowRenew) {
              const renewed = await this.trySilentRenewSession({ verifyWithApi: true, signal });
              if (renewed.aborted || renewed.errorKind === ERROR_KINDS.ABORTED || signal?.aborted) {
                throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
              }
              if (renewed.renewed) {
                const retry = await this.fetchArticlesPage(bookId, offset, { allowRenew: false, signal });
                return { ...retry, sessionRenewed: true };
              }
              const preFail = this._buildPreRenewFailure(renewed);
              if (preFail && !preFail.expired) return preFail;
            }
            return {
              ok: false,
              status: 401,
              errCode: 401,
              errorKind: ERROR_KINDS.AUTH_EXPIRED,
              errMsg: formatWeReadErrMsg(-2012, "HTTP 401"),
            };
          }
          return {
            ok: false,
            status: result.status,
            errCode: -1,
            errorKind: result.status >= 500 ? ERROR_KINDS.NETWORK_ERROR : null,
            errMsg: `HTTP ${result.status} 返回非 JSON 内容`,
          };
        }
        const dataSig = extractJsonErrorSignals(data);
        const dataErrMsg = dataSig.primaryMsg || "";
        const dataSoftErr = dataErrMsg ? detectWeReadSoftError(dataErrMsg) : { isError: false, kind: null, message: "" };
        if (dataSig.hasVerify || dataSoftErr.kind === "verify_required") {
          return {
            ok: false,
            status: result.status || 200,
            errCode: -2041,
            verifyRequired: true,
            rateLimited: false,
            errorKind: ERROR_KINDS.VERIFY_REQUIRED,
            errMsg: formatWeReadErrMsg(-2041, dataSig.verifyMessage || dataErrMsg || dataSoftErr.message),
            raw: data,
          };
        }
        if (dataSig.rateCode !== null) {
          return {
            ok: false,
            status: result.status,
            errCode: dataSig.rateCode,
            verifyRequired: false,
            softRateLimit: false,
            rateLimited: true,
            errorKind: ERROR_KINDS.RATE_LIMIT,
            errMsg: formatWeReadErrMsg(dataSig.rateCode, dataSig.rateMessage || dataErrMsg),
            raw: data,
          };
        }
        if (result.status === 429) {
          return {
            ok: false,
            status: 429,
            errCode: 429,
            verifyRequired: false,
            softRateLimit: false,
            rateLimited: true,
            errorKind: ERROR_KINDS.RATE_LIMIT,
            errMsg: formatWeReadErrMsg(429, dataSig.rateMessage || dataErrMsg),
            raw: data,
          };
        }
        if (dataSig.hasAuthExpired) {
          const code = dataSig.authCode;
          if (allowRenew && (code === -2012 || code === -2010)) {
            const renewed = await this.trySilentRenewSession({ verifyWithApi: true, signal });
            if (renewed.aborted || renewed.errorKind === ERROR_KINDS.ABORTED || signal?.aborted) {
              throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
            }
            if (renewed.renewed) {
              const retry = await this.fetchArticlesPage(bookId, offset, { allowRenew: false, signal });
              return { ...retry, sessionRenewed: true };
            }
            const preFail = this._buildPreRenewFailure(renewed);
            if (preFail && !preFail.expired) return preFail;
          }
          return {
            ok: false,
            status: result.status,
            errCode: code,
            verifyRequired: false,
            errorKind: ERROR_KINDS.AUTH_EXPIRED,
            errMsg: formatWeReadErrMsg(code, dataErrMsg),
            raw: data,
          };
        }
        if (dataSig.firstNonZeroCode !== null) {
          const code = dataSig.firstNonZeroCode;
          return {
            ok: false,
            status: result.status,
            errCode: code,
            verifyRequired: false,
            errorKind: null,
            errMsg: formatWeReadErrMsg(code, dataErrMsg),
            raw: data,
          };
        }
        if (
          (dataSig.hasRateLimit || dataSoftErr.kind === "rate_limit") &&
          !(Array.isArray(data.reviews) && data.reviews.length > 0)
        ) {
          return {
            ok: false,
            status: 429,
            errCode: -2013,
            softRateLimit: result.status !== 429,
            errorKind: ERROR_KINDS.RATE_LIMIT,
            errMsg: dataSig.rateMessage || dataSoftErr.message,
            raw: data,
          };
        }
        if (!result.ok) {
          if (allowRenew && result.status === 401) {
            const renewed = await this.trySilentRenewSession({ verifyWithApi: true, signal });
            if (renewed.aborted || renewed.errorKind === ERROR_KINDS.ABORTED || signal?.aborted) {
              throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
            }
            if (renewed.renewed) {
              const retry = await this.fetchArticlesPage(bookId, offset, { allowRenew: false, signal });
              return { ...retry, sessionRenewed: true };
            }
            const preFail = this._buildPreRenewFailure(renewed);
            if (preFail && !preFail.expired) return preFail;
          }
          const errorKind =
            result.status === 401
              ? ERROR_KINDS.AUTH_EXPIRED
              : result.status === 429
              ? ERROR_KINDS.RATE_LIMIT
              : result.status >= 500
              ? ERROR_KINDS.NETWORK_ERROR
              : null;
          return {
            ok: false,
            status: result.status,
            errCode: result.status,
            errorKind,
            errMsg: `微信读书接口返回 HTTP ${result.status}`,
          };
        }
        return { ok: true, status: result.status, data };
      },
      { signal }
    );
  }

  /**
   * Call GET https://weread.qq.com/web/mp/content?reviewId=...
   * Automatically renews wr_skey via wr_rt once if -2012/-2010/401 occurs during a long batch.
   */
  async fetchContentHtml(reviewId, { allowRenew = true, onBeforeRetry = null, _allowOffOriginRetry = true, signal = null } = {}) {
    return await runWithCdpLock(
      this.port,
      async () => {
        if (signal?.aborted) {
          throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
        }
        if (!this.cdp || this.cdp.closed) {
          throw makeCodedError("微信读书浏览器连接已断开", ERROR_KINDS.CDP_DISCONNECTED);
        }

        const c = await this.readCookieSummary({ signal });
        if (c.cookieErrorKind === ERROR_KINDS.ABORTED || signal?.aborted) {
          throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
        }
        if (!this.isConnected()) {
          throw makeCodedError("微信读书浏览器连接已断开", ERROR_KINDS.CDP_DISCONNECTED);
        }
        if (c.vid && (!c.skey || (c.skeyExpires > 0 && c.skeyExpires - Date.now() / 1000 < 300))) {
          const fresh = await this.ensureFreshSession({ minTtlSec: 300, signal });
          const preFailure = this._buildPreRenewFailure(fresh);
          if (preFailure) return preFailure;
        }

        const endpoint = `/web/mp/content?reviewId=${encodeURIComponent(reviewId)}`;
        const abortToken = randomUUID();
        const verifyGuard = attachCdpVerifyRedirectGuard(this.cdp, abortToken);
        let result;
        try {
          result = await this.cdp.evaluate(
            `(async () => {
              if (typeof location === 'object' && location !== null && location.origin !== ${JSON.stringify(WEREAD_ORIGIN)}) {
                return { ok: false, offOrigin: true, status: 0, error: 'off_origin' };
              }
              const ac = new AbortController();
              ${buildInPageAbortRegisterJs(abortToken, "ac")}
              const timer = setTimeout(() => ac.abort(new Error('inpage_timeout')), 22000);
              let gotStatus = 0;
              let gotOk = false;
              let gotContentType = '';
              let gotFinalUrl = '';
              ${IN_PAGE_BOUNDED_BODY_JS}
              ${IN_PAGE_SNIPPET_EXTRACT_JS}
              try {
                const res = await fetch(${JSON.stringify(endpoint)}, {
                  method: 'GET',
                  credentials: 'include',
                  redirect: 'manual',
                  signal: ac.signal
                });
                const gotType = String(res.type || '');
                gotStatus = Number(res.status || 0);
                gotOk = Boolean(res.ok);
                gotContentType = (res.headers && typeof res.headers.get === 'function' ? res.headers.get('content-type') : '') || '';
                gotFinalUrl = String(res.url || '');
                const gotLocation = (res.headers && typeof res.headers.get === 'function' ? res.headers.get('location') : '') || '';
                if (gotType === 'opaqueredirect' || (gotStatus >= 300 && gotStatus < 400)) {
                  try { res.body && res.body.cancel && res.body.cancel().catch(() => {}); } catch {}
                  return {
                    ok: false,
                    status: gotStatus || 0,
                    finalUrl: gotFinalUrl || String(gotLocation || ''),
                    redirectBlocked: true,
                    opaqueredirect: gotType === 'opaqueredirect',
                    redirectLocation: String(gotLocation || ''),
                    error: '请求触发非预期重定向 (' + (gotType === 'opaqueredirect' ? 'opaqueredirect' : ('HTTP ' + gotStatus)) + ')'
                  };
                }
                const bRes = gotStatus === 429
                  ? await readBoundedBody(res, ac, 3000, 65536)
                  : await readBoundedBody(res, ac, 0, 16777216);
                const text = bRes.text || '';
                const bodyTimedOut = Boolean(bRes.timedOut);
                const snips = (bodyTimedOut || !gotOk || gotStatus === 429 || gotStatus >= 400)
                  ? extractRiskSnippets(text)
                  : { verifySnippet: '', rateLimitSnippet: '', hasArticleDom: false };
                if (gotStatus !== 429 && bodyTimedOut) {
                  return {
                    ok: false,
                    status: gotStatus || 0,
                    finalUrl: gotFinalUrl,
                    bodyTimedOut: true,
                    aborted: true,
                    error: '请求超时 (22000ms)',
                    contentType: gotContentType,
                    textHead: text.slice(0, 8192),
                    text: text.slice(0, 8192),
                    verifySnippet: snips.verifySnippet,
                    rateLimitSnippet: snips.rateLimitSnippet,
                    hasArticleDom: snips.hasArticleDom
                  };
                }
                return {
                  ok: gotStatus === 429 ? false : gotOk,
                  status: gotStatus,
                  finalUrl: gotFinalUrl,
                  ...(gotStatus === 429 ? { rateLimited: true, bodyTimedOut } : {}),
                  contentType: gotContentType,
                  text,
                  ...(snips.verifySnippet ? { verifySnippet: snips.verifySnippet } : {}),
                  ...(snips.rateLimitSnippet ? { rateLimitSnippet: snips.rateLimitSnippet } : {}),
                  ...(snips.hasArticleDom ? { hasArticleDom: true } : {})
                };
              } catch (err) {
                if (gotStatus === 429) {
                  return { ok: false, status: 429, finalUrl: gotFinalUrl, rateLimited: true, bodyTimedOut: true, contentType: gotContentType, text: '' };
                }
                const aborted = ac.signal.aborted || (err && err.name === 'AbortError');
                return { ok: false, status: gotStatus || 0, finalUrl: gotFinalUrl, aborted, error: aborted ? '请求超时 (22000ms)' : String(err && err.message || err) };
              } finally {
                clearTimeout(timer);
                ${buildInPageAbortCleanupJs(abortToken, "ac")}
              }
            })()`,
            { awaitPromise: true, timeoutMs: 30000, signal, abortToken }
          );
        } catch (evalErr) {
          if (verifyGuard.verifyRedirected && !signal?.aborted) {
            return {
              ok: false,
              status: 200,
              errCode: -2041,
              verifyRequired: true,
              rateLimited: false,
              errorKind: ERROR_KINDS.VERIFY_REQUIRED,
              errMsg: formatWeReadErrMsg(-2041),
            };
          }
          throw evalErr;
        } finally {
          verifyGuard.dispose();
        }

        if (
          verifyGuard.verifyRedirected ||
          isWechatVerifyUrl(result?.redirectLocation) ||
          isWechatVerifyUrl(result?.finalUrl)
        ) {
          return {
            ok: false,
            status: result?.status || 200,
            errCode: -2041,
            verifyRequired: true,
            rateLimited: false,
            errorKind: ERROR_KINDS.VERIFY_REQUIRED,
            errMsg: formatWeReadErrMsg(-2041),
          };
        }

        if (result?.offOrigin) {
          this.close();
          if (_allowOffOriginRetry && !signal?.aborted) {
            const conn = await this.connect({
              autoLaunch: false,
              bringToFront: false,
              createTargetIfMissing: true,
              signal,
            }).catch(() => ({ connected: false }));
            if (conn?.connected && this.isConnected()) {
              return await this.fetchContentHtml(reviewId, {
                allowRenew,
                onBeforeRetry,
                _allowOffOriginRetry: false,
                signal,
              });
            }
          }
          throw makeCodedError("微信读书标签页已离开目标域名，连接已断开", ERROR_KINDS.CDP_DISCONNECTED);
        }

        if (!result || result.error) {
          return classifyInPageFetchError(result, "微信读书正文接口");
        }
        if (isWechatVerifyUrl(result.finalUrl)) {
          return {
            ok: false,
            status: result.status || 200,
            errCode: -2041,
            verifyRequired: true,
            rateLimited: false,
            errorKind: ERROR_KINDS.VERIFY_REQUIRED,
            errMsg: formatWeReadErrMsg(-2041),
          };
        }

        const trimmed = String(result.text || "").trim();
        if (trimmed.startsWith("{") && trimmed.endsWith("}")) {
          try {
            const parsed = JSON.parse(trimmed);
            const jsonSig = extractJsonErrorSignals(parsed);
            const parsedMsg = jsonSig.primaryMsg || "";
            const softJsonMsg = parsedMsg ? detectWeReadSoftError(parsedMsg) : { isError: false, kind: null, message: "" };
            if (jsonSig.hasVerify || softJsonMsg.kind === "verify_required") {
              return {
                ok: false,
                status: result.status || 200,
                errCode: -2041,
                verifyRequired: true,
                rateLimited: false,
                errorKind: ERROR_KINDS.VERIFY_REQUIRED,
                errMsg: formatWeReadErrMsg(-2041, jsonSig.verifyMessage || parsedMsg || softJsonMsg.message),
              };
            }
            if (jsonSig.rateCode !== null) {
              return {
                ok: false,
                status: result.status,
                errCode: jsonSig.rateCode,
                verifyRequired: false,
                softRateLimit: false,
                rateLimited: true,
                errorKind: ERROR_KINDS.RATE_LIMIT,
                errMsg: formatWeReadErrMsg(jsonSig.rateCode, jsonSig.rateMessage || parsedMsg),
              };
            }
            if (result.status === 429) {
              return {
                ok: false,
                status: 429,
                errCode: 429,
                verifyRequired: false,
                softRateLimit: false,
                rateLimited: true,
                errorKind: ERROR_KINDS.RATE_LIMIT,
                errMsg: formatWeReadErrMsg(429, jsonSig.rateMessage || parsedMsg),
              };
            }
            if (jsonSig.hasAuthExpired) {
              const code = jsonSig.authCode;
              if (allowRenew && (code === -2012 || code === -2010)) {
                const renewed = await this.trySilentRenewSession({ verifyWithApi: true, signal });
                if (renewed.aborted || renewed.errorKind === ERROR_KINDS.ABORTED || signal?.aborted) {
                  throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
                }
                if (renewed.renewed) {
                  if (typeof onBeforeRetry === "function") {
                    const allowed = await onBeforeRetry({ reason: "auth_renewed", reviewId, errCode: code });
                    if (allowed === false) {
                      return {
                        ok: false,
                        status: result.status,
                        errCode: code,
                        quotaExceeded: true,
                        errorKind: ERROR_KINDS.QUOTA_EXCEEDED,
                        errMsg: "今日微信读书正文拉取已达单日安全上限，已停止续期重试",
                      };
                    }
                  }
                  const retry = await this.fetchContentHtml(reviewId, { allowRenew: false, onBeforeRetry, signal });
                  return { ...retry, sessionRenewed: true };
                }
                const preFail = this._buildPreRenewFailure(renewed);
                if (preFail && !preFail.expired) return preFail;
              }
              return {
                ok: false,
                status: result.status,
                errCode: code,
                verifyRequired: false,
                errorKind: ERROR_KINDS.AUTH_EXPIRED,
                errMsg: formatWeReadErrMsg(code, parsedMsg),
              };
            }
            if (jsonSig.firstNonZeroCode !== null) {
              const code = jsonSig.firstNonZeroCode;
              return {
                ok: false,
                status: result.status,
                errCode: code,
                verifyRequired: false,
                errorKind: null,
                errMsg: formatWeReadErrMsg(code, parsedMsg),
              };
            }
            if (jsonSig.hasRateLimit || softJsonMsg.kind === "rate_limit") {
              return {
                ok: false,
                status: result.status || 429,
                errCode: -2013,
                softRateLimit: result.status !== 429,
                rateLimited: true,
                errorKind: ERROR_KINDS.RATE_LIMIT,
                errMsg: jsonSig.rateMessage || softJsonMsg.message,
              };
            }
          } catch (jsonErr) {
            if (jsonErr?.code === ERROR_KINDS.ABORTED || jsonErr?.errorKind === ERROR_KINDS.ABORTED) {
              throw jsonErr;
            }
          }
        }

        const hasArticleDom = /\bid\s*=\s*["'](?:js_content|activity-name)["']/i.test(result.text || "");
        const allowPartialVerifyRegex =
          (Boolean(result.bodyTimedOut) ||
            Number(result.status || 0) === 429 ||
            Number(result.status || 0) >= 500 ||
            trimmed.startsWith("{")) &&
          !(Number(result.status || 200) < 400 && !trimmed.startsWith("{") && hasArticleDom);
        if (allowPartialVerifyRegex && /"(?:errCode|errcode|ret)"\s*:\s*"?-2041"?(?=\s*[,}\s]|$)/.test(trimmed)) {
          return {
            ok: false,
            status: result.status || 429,
            errCode: -2041,
            verifyRequired: true,
            rateLimited: false,
            errorKind: ERROR_KINDS.VERIFY_REQUIRED,
            errMsg: formatWeReadErrMsg(-2041),
          };
        }

        // Catch soft verify / rate-limit / deleted error HTML/text BEFORE !result.ok (e.g. HTTP 403 环境异常)
        // and BEFORE empty/short length check (e.g. HTTP 200 short "环境异常")
        const softErr = detectWeReadSoftError(result.text);
        if (softErr.isError) {
          if (softErr.kind === "verify_required") {
            return {
              ok: false,
              status: result.status || 200,
              errCode: -2041,
              verifyRequired: true,
              rateLimited: false,
              errorKind: ERROR_KINDS.VERIFY_REQUIRED,
              errMsg: softErr.message,
            };
          }
          if (softErr.kind === "rate_limit") {
            return {
              ok: false,
              status: result.status || 200,
              errCode: -2013,
              softRateLimit: result.status !== 429,
              rateLimited: true,
              errorKind: ERROR_KINDS.RATE_LIMIT,
              errMsg: softErr.message,
            };
          }
          if (softErr.kind === "deleted" && result.status !== 429) {
            return {
              ok: false,
              status: result.status || 200,
              errCode: -3,
              deleted: true,
              errorKind: null,
              errMsg: softErr.message,
            };
          }
        }

        if (!result.ok) {
          if (allowRenew && result.status === 401) {
            const renewed = await this.trySilentRenewSession({ verifyWithApi: true, signal });
            if (renewed.aborted || renewed.errorKind === ERROR_KINDS.ABORTED || signal?.aborted) {
              throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
            }
            if (renewed.renewed) {
              if (typeof onBeforeRetry === "function") {
                const allowed = await onBeforeRetry({ reason: "auth_renewed", reviewId, errCode: 401 });
                if (allowed === false) {
                  return {
                    ok: false,
                    status: result.status,
                    errCode: 401,
                    quotaExceeded: true,
                    errorKind: ERROR_KINDS.QUOTA_EXCEEDED,
                    errMsg: "今日微信读书正文拉取已达单日安全上限，已停止续期重试",
                  };
                }
              }
              const retry = await this.fetchContentHtml(reviewId, { allowRenew: false, onBeforeRetry, signal });
              return { ...retry, sessionRenewed: true };
            }
            const preFail = this._buildPreRenewFailure(renewed);
            if (preFail && !preFail.expired) return preFail;
          }
          const errorKind =
            result.status === 401
              ? ERROR_KINDS.AUTH_EXPIRED
              : result.status === 429
              ? ERROR_KINDS.RATE_LIMIT
              : result.status >= 500
              ? ERROR_KINDS.NETWORK_ERROR
              : null;
          return {
            ok: false,
            status: result.status,
            errCode: result.status,
            ...(result.status === 429 ? { softRateLimit: false, rateLimited: true } : {}),
            errorKind,
            errMsg: result.status === 429 ? "触发微信读书频控限速 (HTTP 429)，请稍后再试" : `正文接口返回 HTTP ${result.status}`,
          };
        }

        if (!trimmed || trimmed.length < 20) {
          return { ok: false, status: result.status, errCode: -2, errorKind: null, errMsg: "微信读书返回的正文为空" };
        }

        return { ok: true, status: result.status, html: result.text };
      },
      { signal }
    );
  }

  /**
   * Open a temporary tab in the running browser to read window.biz from a short article URL.
   * Never bypasses verification pages: if window.biz is empty, closes tab cleanly and reports.
   */
  async resolveBizInTempTab(articleUrl, { timeoutMs = 14000, signal = null } = {}) {
    return await runWithCdpLock(
      this.port,
      async () => {
        if (signal?.aborted) {
          return { ok: false, aborted: true, errorKind: ERROR_KINDS.ABORTED, reason: "aborted", message: "用户手动中止任务" };
        }
        if (!this.version?.webSocketDebuggerUrl) {
          return { ok: false, reason: "no_browser", message: "浏览器未运行" };
        }
        const browserCdp = new CdpClient();
        await browserCdp.connect(this.version.webSocketDebuggerUrl, 8000, { signal });
        let targetId = "";
        let tabCdp = null;
        try {
          const created = await browserCdp.send("Target.createTarget", { url: articleUrl }, 8000, { signal });
          targetId = created?.targetId || "";
          if (!targetId) {
            return { ok: false, reason: "create_tab_failed", message: "无法打开临时标签页" };
          }

          let targetInfo = null;
          const findDeadline = Date.now() + 5000;
          while (Date.now() < findDeadline) {
            if (signal?.aborted) break;
            const list = (await fetchCdpJson("/json/list", { timeoutMs: 1500, port: this.port })) || [];
            targetInfo = list.find((t) => t.id === targetId);
            if (targetInfo?.webSocketDebuggerUrl) break;
            await abortableSleep(250, signal);
          }
          if (signal?.aborted) {
            return { ok: false, aborted: true, errorKind: ERROR_KINDS.ABORTED, reason: "aborted", message: "用户手动中止任务" };
          }
          if (!targetInfo?.webSocketDebuggerUrl) {
            return { ok: false, reason: "tab_attach_failed", message: "未能附着到临时标签页" };
          }

          tabCdp = new CdpClient();
          tabCdp.targetId = targetId;
          await tabCdp.connect(targetInfo.webSocketDebuggerUrl, 8000, { signal });

          const loadDeadline = Date.now() + timeoutMs;
          let extracted = null;
          while (Date.now() < loadDeadline) {
            if (signal?.aborted || tabCdp.closed) break;
            await abortableSleep(450, signal);
            if (signal?.aborted || tabCdp.closed) break;
            extracted = await tabCdp
              .evaluate(
                `(() => {
                  const titleText = document.title || '';
                  const biz = (typeof window.biz === 'string' && window.biz)
                    || (document.documentElement.innerHTML.match(/var\\s+biz\\s*=\\s*["']([^"']+)["']/)?.[1] || '');
                  const account = document.querySelector('#js_name')?.textContent?.trim() || '';
                  const title = document.querySelector('#activity-name')?.textContent?.trim() || titleText;
                  const bodyTxt = document.body?.innerText || '';
                  const docHtml = document.documentElement?.innerHTML || '';
                  const isVerify = (/环境异常|完成验证后即可继续访问|去验证|微信公众平台/.test(bodyTxt) || /secitptpage\\/verify/i.test(String(location.href || '')) || /secitptpage\\/verify/i.test(docHtml)) && !biz;
                  const isRateLimit = !isVerify && /操作频繁|操作过于频繁|请求过于频繁|访问过于频繁|请稍后再试/.test(bodyTxt) && !biz;
                  return { ready: document.readyState, biz, account, title, isVerify, isRateLimit };
                })()`,
                { awaitPromise: false, timeoutMs: 5000, signal }
              )
              .catch(() => null);
            if (extracted && (extracted.biz || (extracted.ready === "complete" && (extracted.isVerify || extracted.isRateLimit)))) {
              break;
            }
          }

          if (signal?.aborted) {
            return { ok: false, aborted: true, errorKind: ERROR_KINDS.ABORTED, reason: "aborted", message: "用户手动中止任务" };
          }
          if (extracted?.biz) {
            const converted = bizToWeReadBookId(extracted.biz);
            return {
              ok: Boolean(converted.bookId),
              ...converted,
              accountName: extracted.account || "",
              title: extracted.title || "",
            };
          }
          const isVerify = Boolean(extracted?.isVerify);
          const isRateLimit = Boolean(extracted?.isRateLimit);
          return {
            ok: false,
            verifyRequired: isVerify,
            rateLimited: isRateLimit,
            errorKind: isVerify ? ERROR_KINDS.VERIFY_REQUIRED : isRateLimit ? ERROR_KINDS.RATE_LIMIT : null,
            reason: isVerify ? "verification_required" : isRateLimit ? "rate_limited" : "biz_not_found",
            message: isVerify
              ? "该短链页面触发微信验证，无法自动提取 __biz，请改贴含 __biz= 的合集/历史链接或直接输入 MP_WXS_..."
              : isRateLimit
              ? "该短链页面触发微信频控限流，已暂停解析，请稍后再试"
              : "未能在文章页面提取到 window.biz",
          };
        } finally {
          if (tabCdp) tabCdp.close();
          if (targetId) {
            try {
              const liveUrl = await resolveLiveTargetUrlBeforeClose(browserCdp, targetId, {
                port: this.port,
              });
              if (
                typeof liveUrl === "string" &&
                (isSameOriginUrl(liveUrl, "https://mp.weixin.qq.com") ||
                  isSameOriginUrl(liveUrl, WEREAD_ORIGIN) ||
                  isBlankOrNewTabUrl(liveUrl))
              ) {
                await browserCdp.send("Target.closeTarget", { targetId }, 4000).catch(() => {});
              }
            } catch {}
          }
          browserCdp.close();
        }
      },
      { signal }
    );
  }

  /**
   * Automatically click WeRead's top-right "登录" button so the WeChat QR dialog appears immediately,
   * and extract the exact native QR PNG (img.wr_login_modal_qr_img.src) for crisp in-workbench display.
   */
  async openQrDialogAndCapture({ forceRefresh = false, _allowOffOriginRetry = true, signal = null } = {}) {
    return await runWithCdpLock(
      this.port,
      async () => {
        if (signal?.aborted) return { ok: false, aborted: true, reason: "aborted" };
        if (!this.cdp || this.cdp.closed) return { ok: false, reason: "not_connected" };

        const handleMidFlowOffOrigin = async () => {
          this.close();
          if (_allowOffOriginRetry && !signal?.aborted) {
            const sw = await this.connect({
              autoLaunch: false,
              bringToFront: false,
              createTargetIfMissing: true,
              signal,
            }).catch(() => ({ connected: false }));
            if (signal?.aborted) return { ok: false, aborted: true, reason: "aborted" };
            if (sw?.connected && this.isConnected()) {
              return await this.openQrDialogAndCapture({
                forceRefresh,
                _allowOffOriginRetry: false,
                signal,
              });
            }
          }
          return { ok: false, reason: "off_origin" };
        };

        const atomicOriginAndRootNavExpr = `(() => {
          if (typeof location !== 'object' || !location || location.origin !== ${JSON.stringify(WEREAD_ORIGIN)}) {
            return { offOrigin: true, origin: typeof location === 'object' && location ? String(location.origin || '') : '' };
          }
          if (String(location.pathname || '/') !== '/') {
            location.replace(${JSON.stringify(`${WEREAD_ORIGIN}/`)});
            return { offOrigin: false, navigated: true };
          }
          return { offOrigin: false, navigated: false, ready: true };
        })()`;

        // Atomically verify origin and navigate to "/" inside a single V8 evaluation (zero TOCTOU window)
        let navState = await this.cdp
          .evaluate(atomicOriginAndRootNavExpr, { awaitPromise: false, timeoutMs: 4000, signal })
          .catch(() => null);
        if (signal?.aborted) return { ok: false, aborted: true, reason: "aborted" };
        if (!navState || typeof navState !== "object" || navState.offOrigin) {
          this.close();
          const sw = await this.connect({
            autoLaunch: false,
            bringToFront: false,
            createTargetIfMissing: true,
            signal,
          }).catch(() => ({ connected: false }));
          if (signal?.aborted) return { ok: false, aborted: true, reason: "aborted" };
          if (!sw?.connected || !this.isConnected()) {
            return { ok: false, reason: "not_connected" };
          }
          navState = await this.cdp
            .evaluate(atomicOriginAndRootNavExpr, { awaitPromise: false, timeoutMs: 4000, signal })
            .catch(() => null);
          if (signal?.aborted) return { ok: false, aborted: true, reason: "aborted" };
          if (!navState || typeof navState !== "object" || navState.offOrigin) {
            this.close();
            return { ok: false, reason: "off_origin" };
          }
        }

        const needRootPath = Boolean(navState.navigated);
        if (needRootPath) {
          await abortableSleep(600, signal);
          if (signal?.aborted) return { ok: false, aborted: true, reason: "aborted" };
        }

        // Ensure page finished initial hydration
        const readyDeadline = Date.now() + 8000;
        while (Date.now() < readyDeadline) {
          if (signal?.aborted) return { ok: false, aborted: true, reason: "aborted" };
          if (!this.cdp || this.cdp.closed) break;
          const state = await this.cdp
            .evaluate("({ origin: String(location.origin || ''), ready: document.readyState, path: String(location.pathname || '/'), len: (document.body?.innerText || '').length })", {
              awaitPromise: false,
              timeoutMs: 3000,
              signal,
            })
            .catch(() => null);
          if (signal?.aborted) return { ok: false, aborted: true, reason: "aborted" };
          if (state && state.origin !== undefined && state.origin !== WEREAD_ORIGIN) {
            return await handleMidFlowOffOrigin();
          }
          if (state && state.ready === "complete" && state.len > 20 && (!needRootPath || state.path === "/")) break;
          await abortableSleep(300, signal);
          if (signal?.aborted) return { ok: false, aborted: true, reason: "aborted" };
        }
        if (signal?.aborted) return { ok: false, aborted: true, reason: "aborted" };
        if (!this.cdp || this.cdp.closed) return { ok: false, reason: "not_connected" };

        // If forceRefresh is requested, close any existing QR modal so WeRead generates a brand-new QR token
        if (forceRefresh) {
          const closeRes = await this.cdp
            .evaluate(
              `(() => {
                if (typeof location !== 'object' || !location || location.origin !== ${JSON.stringify(WEREAD_ORIGIN)}) {
                  return 'off_origin';
                }
                const closeBtn = document.querySelector('.wr_login_modal_close');
                if (closeBtn) { closeBtn.click(); return 'closed'; }
                return 'none';
              })()`,
              { awaitPromise: false, timeoutMs: 4000, signal }
            )
            .catch(() => "error");
          if (signal?.aborted) return { ok: false, aborted: true, reason: "aborted" };
          if (closeRes === "off_origin") {
            return await handleMidFlowOffOrigin();
          }
          await abortableSleep(450, signal);
          if (signal?.aborted) return { ok: false, aborted: true, reason: "aborted" };
        }

        // Click WeRead login link if QR image is not already displayed
        const clickRes = await this.cdp
          .evaluate(
            `(() => {
              if (typeof location !== 'object' || !location || location.origin !== ${JSON.stringify(WEREAD_ORIGIN)}) {
                return 'off_origin';
              }
              const existingImg = document.querySelector('img.wr_login_modal_qr_img');
              if (existingImg && existingImg.src && existingImg.src.startsWith('data:image/') && existingImg.naturalWidth > 60) {
                return 'already_open';
              }
              const el =
                document.querySelector('.wr_index_page_top_section_header_action_link') ||
                document.querySelector('.navBar_link_Login') ||
                [...document.querySelectorAll('a,button,span,div')].find((node) => {
                  const t = (node.textContent || '').trim();
                  const r = node.getBoundingClientRect();
                  return (t === '登录' || t === '微信登录' || t === '扫码登录') && r.width > 10 && r.height > 10 && node.children.length <= 2;
                });
              if (el) {
                el.click();
                return 'clicked';
              }
              return 'not_found';
            })()`,
            { awaitPromise: false, timeoutMs: 5000, signal }
          )
          .catch(() => "error");
        if (signal?.aborted) return { ok: false, aborted: true, reason: "aborted" };
        if (clickRes === "off_origin") {
          return await handleMidFlowOffOrigin();
        }

        // Wait up to 6s for img.wr_login_modal_qr_img to render its base64 PNG src
        let qrData = null;
        const qrDeadline = Date.now() + 6000;
        while (Date.now() < qrDeadline) {
          if (signal?.aborted) return { ok: false, aborted: true, reason: "aborted" };
          if (!this.cdp || this.cdp.closed) break;
          await abortableSleep(350, signal);
          if (signal?.aborted) return { ok: false, aborted: true, reason: "aborted" };
          qrData = await this.cdp
            .evaluate(
              `(() => {
                if (typeof location !== 'object' || !location || location.origin !== ${JSON.stringify(WEREAD_ORIGIN)}) {
                  return { offOrigin: true };
                }
                const img = document.querySelector('img.wr_login_modal_qr_img');
                const wrapper = document.querySelector('.wr_login_modal_wrapper');
                const statusText = (wrapper?.innerText || '').replace(/\\s+/g, ' ').trim().slice(0, 120);
                if (img && img.src && img.complete && img.naturalWidth >= 80) {
                  const r = img.getBoundingClientRect();
                  return {
                    origin: location.origin,
                    directSrc: img.src,
                    statusText,
                    rect: { x: r.left, y: r.top, width: r.width, height: r.height }
                  };
                }
                if (wrapper) {
                  const r = wrapper.getBoundingClientRect();
                  if (r.width >= 180 && r.height >= 180) {
                    return {
                      origin: location.origin,
                      directSrc: '',
                      statusText,
                      rect: { x: r.left, y: r.top, width: r.width, height: r.height }
                    };
                  }
                }
                return null;
              })()`,
              { awaitPromise: false, timeoutMs: 4000, signal }
            )
            .catch(() => null);
          if (signal?.aborted) return { ok: false, aborted: true, reason: "aborted" };
          if (qrData?.offOrigin) {
            return await handleMidFlowOffOrigin();
          }
          if (qrData && qrData.directSrc && qrData.directSrc.startsWith("data:image/")) {
            return {
              ok: true,
              dataUrl: qrData.directSrc,
              statusText: qrData.statusText || "",
              direct: true,
            };
          }
        }
        if (signal?.aborted) return { ok: false, aborted: true, reason: "aborted" };

        // Fallback: screenshot ONLY when target origin is confirmed AND a valid QR/dialog clip rect (>= 120x120) exists
        const hasValidClip = Boolean(
          qrData &&
            !qrData.offOrigin &&
            qrData.rect &&
            Number.isFinite(Number(qrData.rect.width)) &&
            Number.isFinite(Number(qrData.rect.height)) &&
            Number(qrData.rect.width) >= 120 &&
            Number(qrData.rect.height) >= 120
        );
        if (!hasValidClip) {
          return { ok: false, reason: "qr_not_found" };
        }
        if (qrData.origin && qrData.origin !== WEREAD_ORIGIN) {
          return await handleMidFlowOffOrigin();
        }
        await this.cdp.send("Page.enable", {}, 3000, { signal }).catch(() => {});
        let navDrifted = false;
        const offNav =
          typeof this.cdp?.on === "function"
            ? this.cdp.on("Page.frameNavigated", (params) => {
                const isMainFrame = !params?.frame?.parentId;
                const navUrl = String(params?.frame?.url || params?.url || "");
                if (isMainFrame && (!navUrl || !isSameOriginUrl(navUrl, WEREAD_ORIGIN))) {
                  navDrifted = true;
                }
              })
            : null;
        try {
          const preShotOrigin = await this.cdp
            .evaluate(
              `typeof location === 'object' && location ? String(location.origin || '') : ''`,
              { awaitPromise: false, timeoutMs: 3000, signal }
            )
            .catch(() => "");
          if (signal?.aborted) return { ok: false, aborted: true, reason: "aborted" };
          if (navDrifted || preShotOrigin !== WEREAD_ORIGIN) {
            return await handleMidFlowOffOrigin();
          }

          let targetRect = qrData.rect;
          for (let shotAttempt = 0; shotAttempt < 2; shotAttempt++) {
            const shotParams = {
              format: "png",
              clip: {
                x: Math.max(0, Math.round(targetRect.x - 10)),
                y: Math.max(0, Math.round(targetRect.y - 10)),
                width: Math.round(Number(targetRect.width) + 20),
                height: Math.round(Number(targetRect.height) + 20),
                scale: 1,
              },
            };
            const shot = await this.cdp.send("Page.captureScreenshot", shotParams, 10000, { signal });
            if (signal?.aborted) return { ok: false, aborted: true, reason: "aborted" };
            if (navDrifted || !this.cdp || this.cdp.closed) {
              return await handleMidFlowOffOrigin();
            }
            const postShotOrigin = await this.cdp
              .evaluate(
                `typeof location === 'object' && location ? String(location.origin || '') : ''`,
                { awaitPromise: false, timeoutMs: 3000, signal }
              )
              .catch(() => "");
            if (signal?.aborted) return { ok: false, aborted: true, reason: "aborted" };
            if (navDrifted || postShotOrigin !== WEREAD_ORIGIN) {
              return await handleMidFlowOffOrigin();
            }
            const postShotQr = await this.cdp
              .evaluate(
                `(() => {
                  if (typeof location !== 'object' || !location || location.origin !== ${JSON.stringify(WEREAD_ORIGIN)}) {
                    return { offOrigin: true };
                  }
                  const img = document.querySelector('img.wr_login_modal_qr_img');
                  const wrapper = document.querySelector('.wr_login_modal_wrapper');
                  const wr = wrapper ? wrapper.getBoundingClientRect() : null;
                  const ir = img ? img.getBoundingClientRect() : null;
                  const activeRect =
                    img && ir && ir.width >= 60 && ir.height >= 60
                      ? ir
                      : wrapper && wr && wr.width >= 120 && wr.height >= 120
                      ? wr
                      : null;
                  const retryRect =
                    img && ir && ir.width >= 120 && ir.height >= 120
                      ? ir
                      : wrapper && wr && wr.width >= 120 && wr.height >= 120
                      ? wr
                      : null;
                  const hasQr = Boolean(activeRect);
                  return {
                    origin: location.origin,
                    hasQr,
                    rect: activeRect
                      ? { x: activeRect.left, y: activeRect.top, width: activeRect.width, height: activeRect.height }
                      : null,
                    retryRect: retryRect
                      ? { x: retryRect.left, y: retryRect.top, width: retryRect.width, height: retryRect.height }
                      : null
                  };
                })()`,
                { awaitPromise: false, timeoutMs: 3000, signal }
              )
              .catch(() => null);
            if (signal?.aborted) return { ok: false, aborted: true, reason: "aborted" };
            if (navDrifted || !postShotQr || postShotQr.offOrigin || (postShotQr.origin && postShotQr.origin !== WEREAD_ORIGIN)) {
              return await handleMidFlowOffOrigin();
            }
            const qrStillPresent =
              typeof postShotQr.hasQr === "boolean"
                ? postShotQr.hasQr
                : Boolean(
                    postShotQr.directSrc ||
                      (postShotQr.rect &&
                        Number(postShotQr.rect.width) >= 120 &&
                        Number(postShotQr.rect.height) >= 120)
                  );
            if (!qrStillPresent) {
              return { ok: false, reason: "qr_not_found" };
            }
            const postRect = postShotQr.rect;
            const rectAligned = postShotQr.directSrc
              ? true
              : isQrRectAlignedWithClip(postRect, shotParams.clip);
            if (!rectAligned) {
              const candidateRect = postShotQr.retryRect || postRect;
              if (
                shotAttempt === 0 &&
                candidateRect &&
                Number.isFinite(Number(candidateRect.x)) &&
                Number.isFinite(Number(candidateRect.y)) &&
                Number(candidateRect.width) >= 120 &&
                Number(candidateRect.height) >= 120
              ) {
                targetRect = candidateRect;
                continue;
              }
              return { ok: false, reason: "qr_not_found" };
            }
            if (shot?.data) {
              return {
                ok: true,
                dataUrl: `data:image/png;base64,${shot.data}`,
                statusText: qrData?.statusText || "",
                direct: false,
              };
            }
            break;
          }
        } catch (shotErr) {
          if (signal?.aborted || shotErr?.code === ERROR_KINDS.ABORTED || shotErr?.errorKind === ERROR_KINDS.ABORTED) {
            return { ok: false, aborted: true, reason: "aborted" };
          }
        } finally {
          if (offNav) offNav();
        }
        return { ok: false, reason: "qr_not_found" };
      },
      { signal }
    );
  }

  close() {
    if (this.cdp) {
      this.cdp.close();
      this.cdp = null;
    }
    this.pageTarget = null;
    this.targetId = "";
  }
}

export function formatWeReadErrMsg(errCode, rawMsg = "") {
  const code = Number(errCode);
  if (code === -2012 || code === -2010) {
    return `微信读书登录已过期 (${code}${rawMsg ? `: ${rawMsg}` : ""})，请点击「登录微信读书」重新微信扫码`;
  }
  if (code === -2041) {
    return "触发微信读书安全校验 / 频控保护 (-2041: ErrorNeedVerify)，已按合规策略立即停止。恢复步骤：① 先关闭定时订阅避免继续请求；② 在手机微信读书 App「我 → 设置 → 登录管理」退出旧网页端登录并在 App 内正常翻看几页（如有官方验证请本人完成）；③ 回工作台点「登录微信读书」重新扫码换新会话，后续保持等待 4~6 秒且每日 ≤ 1200 篇";
  }
  if (code === -2013 || code === 429 || /limit|freq|频繁|限速/i.test(String(rawMsg))) {
    return `触发微信读书接口限速 (${code}${rawMsg ? `: ${rawMsg}` : ""})，已安全停止，已保存的文章不会丢失，请稍后放慢间隔继续`;
  }
  return `微信读书接口返回错误 (${errCode}${rawMsg ? `: ${rawMsg}` : ""})`;
}

/**
 * Parse one WeRead /web/mp/articles response page into normalized article metadata entries
 */
export function parseWeReadArticlesResponse(data, { bookId = "", accountHint = "" } = {}) {
  const reviews = Array.isArray(data?.reviews) ? data.reviews : [];
  const items = [];
  const seen = new Set();

  const pushSubReview = (subReview, groupCreateTime = 0) => {
    if (!subReview || typeof subReview !== "object") return;
    const reviewId = String(subReview.reviewId || subReview.review?.reviewId || "").trim();
    const mpInfo = subReview.review?.mpInfo || subReview.mpInfo || null;
    if (!reviewId || !mpInfo) return;
    if (seen.has(reviewId)) return;
    seen.add(reviewId);

    const ts = Number(mpInfo.time || mpInfo.createTime || groupCreateTime || 0);
    const { date, publishedAt } = formatShanghaiDateTime(ts);
    const originalId = String(mpInfo.originalId || "").trim();
    const sourceUrl = originalId
      ? /^https?:\/\//i.test(originalId)
        ? originalId
        : `https://mp.weixin.qq.com/s/${originalId}`
      : "";

    items.push({
      reviewId,
      bookId,
      title: String(mpInfo.title || "").trim() || "未命名文章",
      account: String(mpInfo.mp_name || mpInfo.mpName || accountHint || "").trim() || "未知公众号",
      originalId,
      url: sourceUrl,
      timestamp: ts,
      date,
      publishedAt,
      summary: String(mpInfo.content || mpInfo.digest || "").trim(),
      readNum: Number(mpInfo.readNum ?? 0) || 0,
      likeNum: Number(mpInfo.likeNum ?? 0) || 0,
      isOriginal: mpInfo.copyrightStat === 11 || Boolean(mpInfo.isOriginal),
      source: `weread:${bookId}`,
    });
  };

  for (const group of reviews) {
    const groupTime = Number(group?.createTime || group?.review?.createTime || 0);
    if (Array.isArray(group?.subReviews) && group.subReviews.length > 0) {
      for (const sr of group.subReviews) {
        pushSubReview(sr, groupTime);
      }
    } else if (group?.review?.mpInfo) {
      pushSubReview(group, groupTime);
    }
  }

  return {
    rawGroupCount: reviews.length,
    items,
  };
}

function isWeReadCookieDomain(domain) {
  const d = String(domain || "").trim().toLowerCase().replace(/^\.+/, "");
  return d === "weread.qq.com" || d.endsWith(".weread.qq.com");
}

function summarizeWeReadCookies(rawCookies) {
  const cookies = (Array.isArray(rawCookies) ? rawCookies : []).filter((c) =>
    isWeReadCookieDomain(c?.domain)
  );
  const byName = new Map(cookies.map((c) => [c.name, c]));
  const vid = String(byName.get("wr_vid")?.value || "").trim();
  const skeyCookie = byName.get("wr_skey");
  const skey = String(skeyCookie?.value || "").trim();
  const skeyExpires = Number(skeyCookie?.expires || 0);
  const rtCookie = byName.get("wr_rt");
  const rt = String(rtCookie?.value || "").trim();
  const rtExpires = Number(rtCookie?.expires || 0);
  let userName = "";
  const rawName = byName.get("wr_name")?.value;
  if (rawName) {
    try {
      userName = decodeURIComponent(rawName);
    } catch {
      userName = String(rawName);
    }
  }
  return { vid, skey, skeyExpires, rt, rtExpires, userName };
}

/**
 * Non-intrusive live status check (never launches browser by itself)
 */
export async function getWeReadStatus({
  probeApi = false,
  autoRenew = true,
  createTargetIfMissing = Boolean(probeApi || autoRenew),
  port = WEREAD_CDP_PORT,
  signal = null,
} = {}) {
  const { executablePath, browserName } = findChromiumExecutable();
  const profileExists = fsSync.existsSync(WEREAD_PROFILE_DIR);
  return await runWithCdpLock(
    port,
    async () => {
      const boot = await ensureCdpBrowserRunning({ autoLaunch: false, port, signal });
      if (!boot.running) {
        return {
          browserAvailable: Boolean(executablePath),
          browserName,
          browserRunning: false,
          loggedIn: false,
          profileExists,
          profileDir: WEREAD_PROFILE_DIR,
          cdpPort: port,
          vid: "",
          userName: "",
          expired: false,
        };
      }

      const allowCreateTarget = Boolean(createTargetIfMissing);
      const session = new WeReadSession({ port });
      try {
        const conn = await session.connect({
          autoLaunch: false,
          bringToFront: false,
          createTargetIfMissing: allowCreateTarget,
          signal,
        });
        if (!conn.connected) {
          if (!allowCreateTarget && conn.noMatchingTarget) {
            let cookieRes = null;
            if (boot.version?.webSocketDebuggerUrl) {
              const browserCdp = new CdpClient();
              try {
                await browserCdp.connect(boot.version.webSocketDebuggerUrl, 4000, { signal });
                cookieRes = await browserCdp.send("Storage.getCookies", {}, 4000, { signal }).catch(() => null);
                if (!Array.isArray(cookieRes?.cookies)) {
                  cookieRes = await browserCdp
                    .send("Network.getCookies", { urls: [WEREAD_ORIGIN] }, 4000, { signal })
                    .catch(() => null);
                }
              } catch {
              } finally {
                browserCdp.close();
              }
            }
            if (!Array.isArray(cookieRes?.cookies)) {
              const fallbackPage = (conn.targets || []).find((t) => t.type === "page" && Boolean(t.webSocketDebuggerUrl));
              if (fallbackPage) {
                const pageCdp = new CdpClient();
                try {
                  await pageCdp.connect(fallbackPage.webSocketDebuggerUrl, 4000, { signal });
                  cookieRes = await pageCdp
                    .send("Network.getCookies", { urls: [WEREAD_ORIGIN] }, 4000, { signal })
                    .catch(() => null);
                } catch {
                } finally {
                  pageCdp.close();
                }
              }
            }
            if (signal?.aborted) {
              throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
            }
            if (Array.isArray(cookieRes?.cookies)) {
              const c = summarizeWeReadCookies(cookieRes.cookies);
              const skeyExpired = c.skeyExpires > 0 && c.skeyExpires <= Date.now() / 1000;
              const loggedIn = Boolean(c.vid && c.skey && !skeyExpired);
              return {
                browserAvailable: Boolean(executablePath),
                browserName,
                profileExists: true,
                profileDir: WEREAD_PROFILE_DIR,
                cdpPort: port,
                browserRunning: true,
                loggedIn,
                verified: false,
                probeFailed: false,
                transientError: "",
                errorKind: !loggedIn && c.vid ? ERROR_KINDS.AUTH_EXPIRED : null,
                renewed: false,
                vid: c.vid,
                userName: c.userName,
                expired: Boolean(c.vid && !loggedIn),
              };
            }
          }
          return {
            browserAvailable: Boolean(executablePath),
            browserName,
            browserRunning: true,
            loggedIn: false,
            profileExists,
            profileDir: WEREAD_PROFILE_DIR,
            cdpPort: port,
            vid: "",
            userName: "",
            expired: false,
          };
        }
        const login = await session.checkLogin({ probeApi, autoRenew, signal });
        return {
          browserAvailable: Boolean(executablePath),
          browserName,
          profileExists: true,
          profileDir: WEREAD_PROFILE_DIR,
          cdpPort: port,
          ...login,
        };
      } catch (err) {
        if (signal?.aborted || err?.code === ERROR_KINDS.ABORTED) {
          throw err;
        }
        return {
          browserAvailable: Boolean(executablePath),
          browserName,
          browserRunning: true,
          loggedIn: false,
          profileExists,
          profileDir: WEREAD_PROFILE_DIR,
          cdpPort: port,
          vid: "",
          userName: "",
          expired: false,
          errorKind: err?.code || classifyCdpOrNetworkError(err) || ERROR_KINDS.CDP_DISCONNECTED,
          error: String(err?.message || err),
        };
      } finally {
        session.close();
      }
    },
    { signal }
  );
}

/**
 * Open or focus the visible Edge/Chrome window at https://weread.qq.com/ for user QR login,
 * auto-trigger the WeRead login dialog, and capture a live QR image for inline fallback display.
 */
export async function openWeReadLoginWindow({ port = WEREAD_CDP_PORT, includeQr = true, signal = null } = {}) {
  return await runWithCdpLock(
    port,
    async () => {
      const session = new WeReadSession({ port });
      try {
        const conn = await session.connect({ autoLaunch: true, bringToFront: true, signal });
        const login = await session.checkLogin({ probeApi: true, autoRenew: true, signal });
      const { browserName } = findChromiumExecutable();

      let qrImageDataUrl = "";
      const skipQrCapture = Boolean(
        login.loggedIn || login.aborted || login.verifyRequired || login.rateLimited || login.probeFailed
      );
      if (!skipQrCapture && includeQr && !signal?.aborted) {
        const qr = await session.openQrDialogAndCapture({ signal }).catch(() => null);
        if (qr?.ok && qr.dataUrl) {
          qrImageDataUrl = qr.dataUrl;
        }
        if (process.platform === "win32") {
          await ensureWindowsWindowVisibleAndFront(port).catch(() => {});
        }
      }

      return {
        status: login.aborted
          ? "aborted"
          : login.verifyRequired
          ? "verify_required"
          : login.rateLimited
          ? "rate_limited"
          : login.probeFailed
          ? "probe_failed"
          : login.loggedIn
          ? "logged_in"
          : "waiting_login",
        launchedNow: conn.launchedNow,
        browserName: conn.browserName || browserName,
        profileDir: WEREAD_PROFILE_DIR,
        cdpPort: port,
        qrImageDataUrl,
        ...login,
      };
      } finally {
        session.close();
      }
    },
    { signal }
  );
}

/**
 * Refresh the live QR code screenshot from the already-open WeRead login window
 */
export async function refreshWeReadLoginQr({ port = WEREAD_CDP_PORT, signal = null } = {}) {
  if (signal?.aborted) {
    return {
      ok: false,
      loggedIn: false,
      aborted: true,
      errorKind: ERROR_KINDS.ABORTED,
      qrImageDataUrl: "",
      qrStatusText: "",
      errMsg: "用户手动中止任务",
    };
  }
  return await runWithCdpLock(
    port,
    async () => {
      if (signal?.aborted) {
        return {
          ok: false,
          loggedIn: false,
          aborted: true,
          errorKind: ERROR_KINDS.ABORTED,
          qrImageDataUrl: "",
          qrStatusText: "",
          errMsg: "用户手动中止任务",
        };
      }
      const session = new WeReadSession({ port });
      try {
        const conn = await session.connect({ autoLaunch: true, bringToFront: false, signal });
        if (signal?.aborted) {
          return { ok: false, loggedIn: false, aborted: true, errorKind: ERROR_KINDS.ABORTED, qrImageDataUrl: "", qrStatusText: "" };
        }
        if (!conn.connected) return { ok: false, loggedIn: false };
        const login = await session.checkLogin({ probeApi: true, signal });
        if (login.aborted || login.verifyRequired || login.rateLimited || login.probeFailed) {
          return {
            ...login,
            ok: false,
            status: login.aborted
              ? "aborted"
              : login.verifyRequired
              ? "verify_required"
              : login.rateLimited
              ? "rate_limited"
              : "probe_failed",
            qrImageDataUrl: "",
            qrStatusText: "",
          };
        }
        if (login.loggedIn) {
          return { ok: true, status: "logged_in", loggedIn: true, ...login };
        }
        const qr = await session.openQrDialogAndCapture({ forceRefresh: true, signal }).catch((qrErr) => {
          if (signal?.aborted || qrErr?.code === ERROR_KINDS.ABORTED || qrErr?.errorKind === ERROR_KINDS.ABORTED) {
            return { ok: false, aborted: true, reason: "aborted" };
          }
          return null;
        });
        if (qr?.aborted || signal?.aborted) {
          return {
            ok: false,
            loggedIn: false,
            aborted: true,
            errorKind: ERROR_KINDS.ABORTED,
            qrImageDataUrl: "",
            qrStatusText: "",
            ...login,
          };
        }
        return {
          ok: Boolean(qr?.ok),
          loggedIn: false,
          qrImageDataUrl: qr?.dataUrl || "",
          qrStatusText: qr?.statusText || "",
          ...login,
        };
      } finally {
        session.close();
      }
    },
    { signal }
  );
}

/**
 * Load known WeRead accounts (combining data/weread-accounts.json + existing archived index.json biz values)
 */
export async function loadSavedWeReadAccounts(outputDir = "", { signal = null } = {}) {
  if (signal?.aborted) {
    throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
  }
  const isAbortErr = (err) =>
    Boolean(
      signal?.aborted ||
        err?.name === "AbortError" ||
        err?.code === "ABORT_ERR" ||
        err?.code === ERROR_KINDS.ABORTED ||
        err?.errorKind === ERROR_KINDS.ABORTED
    );
  const byBookId = new Map();

  // 1. Read saved weread-accounts.json
  try {
    const raw = await readFileUtf8Abortable(WEREAD_ACCOUNTS_PATH, signal);
    const list = JSON.parse(raw);
    if (Array.isArray(list)) {
      for (const a of list) {
        if (a?.bookId) byBookId.set(a.bookId, a);
      }
    }
  } catch (err) {
    if (isAbortErr(err)) {
      throw err?.code === ERROR_KINDS.ABORTED
        ? err
        : makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
    }
  }

  // 2. Merge any accounts with `biz` already present in outputDir/index.json
  if (outputDir) {
    try {
      const idxRaw = await readFileUtf8Abortable(path.join(path.resolve(outputDir), "index.json"), signal);
      const idx = JSON.parse(idxRaw);
      for (const art of idx?.articles || []) {
        if (!art.biz) continue;
        const conv = bizToWeReadBookId(art.biz);
        if (!conv.bookId) continue;
        if (!byBookId.has(conv.bookId)) {
          byBookId.set(conv.bookId, {
            bookId: conv.bookId,
            biz: conv.biz,
            numericId: conv.numericId,
            accountName: art.account || "未知公众号",
            sampleUrl: art.source_url || "",
            updatedAt: art.fetched_at || "",
          });
        } else {
          const cur = byBookId.get(conv.bookId);
          if ((!cur.accountName || cur.accountName === "未知公众号") && art.account) {
            cur.accountName = art.account;
          }
        }
      }
    } catch (err) {
      if (isAbortErr(err)) {
        throw err?.code === ERROR_KINDS.ABORTED
          ? err
          : makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
      }
    }
  }

  return [...byBookId.values()];
}

export async function saveWeReadAccount(record) {
  if (!record?.bookId) return;
  await runWithFileLock(WEREAD_ACCOUNTS_PATH, async () => {
    await fs.mkdir(DATA_DIR, { recursive: true });
    const existing = await loadSavedWeReadAccounts();
    const map = new Map(existing.map((a) => [a.bookId, a]));
    const prev = map.get(record.bookId) || {};
    map.set(record.bookId, {
      bookId: record.bookId,
      biz: record.biz || prev.biz || "",
      numericId: record.numericId || prev.numericId || "",
      accountName:
        record.accountName && record.accountName !== "未知公众号"
          ? record.accountName
          : prev.accountName || record.accountName || "未知公众号",
      sampleUrl: record.sampleUrl || prev.sampleUrl || "",
      updatedAt: new Date().toISOString(),
    });
    await atomicWriteJson(WEREAD_ACCOUNTS_PATH, [...map.values()]);
  });
}

function getTodayShanghaiDate() {
  const d = new Date(Date.now() + 8 * 3600 * 1000);
  const pad = (n) => String(n).padStart(2, "0");
  return `${d.getUTCFullYear()}-${pad(d.getUTCMonth() + 1)}-${pad(d.getUTCDate())}`;
}

function isValidYyyyMmDd(dateStr) {
  if (typeof dateStr !== "string") return false;
  const m = dateStr.match(/^(\d{4})-(\d{2})-(\d{2})$/);
  if (!m) return false;
  const y = Number(m[1]);
  const mo = Number(m[2]);
  const d = Number(m[3]);
  const dt = new Date(Date.UTC(y, mo - 1, d));
  return dt.getUTCFullYear() === y && dt.getUTCMonth() === mo - 1 && dt.getUTCDate() === d;
}

/**
 * Read today's WeRead content fetch counter (auto-resets at 00:00 UTC+8).
 * On first check of a day, reconciles against today's WeRead-fetched count in index.json if higher.
 */
export async function getDailyWeReadQuota(
  outputDir = "",
  { quotaPath = WEREAD_QUOTA_PATH, signal = null } = {}
) {
  if (signal?.aborted) {
    throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
  }
  const today = getTodayShanghaiDate();
  const state = { date: today, contentFetches: 0, updatedAt: "" };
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
  let existed = false;
  for (let attempt = 1; attempt <= 4; attempt++) {
    try {
      raw = await readFileUtf8Abortable(quotaPath, signal);
      existed = true;
      break;
    } catch (err) {
      if (isAbortErr(err)) {
        throw err?.code === ERROR_KINDS.ABORTED
          ? err
          : makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
      }
      if (err?.code === "ENOENT") {
        existed = false;
        break;
      }
      if (isTransientReadErr(err) && attempt < 4) {
        await abortableSleep(15 + Math.floor(Math.random() * 16), signal);
        if (signal?.aborted) {
          throw makeCodedError("用户手动中止任务", ERROR_KINDS.ABORTED);
        }
        continue;
      }
      throw err;
    }
  }
  if (existed) {
    const parsed = JSON.parse(raw);
    if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
      throw new Error(`配额文件格式无效（必须是 JSON 对象）: ${quotaPath}`);
    }
    if (!isValidYyyyMmDd(parsed.date)) {
      throw new Error(`配额文件 date 字段格式无效（必须为有效 YYYY-MM-DD 日期）: ${quotaPath}`);
    }
    if (
      parsed.contentFetches !== undefined &&
      (typeof parsed.contentFetches !== "number" ||
        !Number.isFinite(parsed.contentFetches) ||
        parsed.contentFetches < 0)
    ) {
      throw new Error(`配额文件 contentFetches 字段无效: ${quotaPath}`);
    }
    if (parsed.date === today) {
      state.contentFetches = parsed.contentFetches ?? 0;
      state.updatedAt = typeof parsed.updatedAt === "string" ? parsed.updatedAt : "";
    }
  }

  if (outputDir) {
    try {
      const idxRaw = await fs.readFile(path.join(path.resolve(outputDir), "index.json"), "utf8");
      const idx = JSON.parse(idxRaw);
      let fetchedToday = 0;
      for (const a of idx?.articles || []) {
        if (a.source_channel === "weread" && String(a.fetched_at || "").startsWith(today)) {
          fetchedToday++;
        }
      }
      if (fetchedToday > state.contentFetches) {
        state.contentFetches = fetchedToday;
      }
    } catch (err) {
      if (err?.code && err.code !== "ENOENT") {
        // Ignore missing index.json, preserve error visibility only for quotaPath itself
      }
    }
  }

  return {
    date: today,
    contentFetches: state.contentFetches,
    defaultLimit: DEFAULT_DAILY_WEREAD_LIMIT,
    recommendedMax: 1500,
    updatedAt: state.updatedAt,
  };
}

export async function reserveDailyWeReadQuota(
  limit = DEFAULT_DAILY_WEREAD_LIMIT,
  count = 1,
  outputDir = "",
  { quotaPath = WEREAD_QUOTA_PATH, signal = null, maxWaitMs = DEFAULT_LOCK_MAX_WAIT_MS } = {}
) {
  return await runWithFileLock(
    quotaPath,
    async () => {
      const cur = await getDailyWeReadQuota(outputDir, { quotaPath, signal });
      const effectiveLimit = Math.max(0, Number(limit) || 0);
      const reqCount = Math.max(1, Math.floor(Number(count) || 1));
      if (effectiveLimit > 0 && cur.contentFetches + reqCount > effectiveLimit) {
        return {
          ...cur,
          reserved: false,
          exceeded: true,
        };
      }
      const next = {
        date: cur.date,
        contentFetches: cur.contentFetches + reqCount,
        updatedAt: new Date().toISOString(),
      };
      await atomicWriteJson(quotaPath, next);
      return {
        ...next,
        reserved: true,
        exceeded: false,
        defaultLimit: DEFAULT_DAILY_WEREAD_LIMIT,
        recommendedMax: 1500,
      };
    },
    { signal, maxWaitMs }
  );
}

export async function releaseDailyWeReadQuota(
  count = 1,
  outputDir = "",
  { quotaPath = WEREAD_QUOTA_PATH, expectedDate = "", signal = null, maxWaitMs = DEFAULT_LOCK_MAX_WAIT_MS } = {}
) {
  return await runWithFileLock(
    quotaPath,
    async () => {
      const cur = await getDailyWeReadQuota(outputDir, { quotaPath, signal });
      if (expectedDate && cur.date !== expectedDate) {
        return {
          ...cur,
          refunded: false,
          dateMismatch: true,
        };
      }
      const dec = Math.max(0, Math.floor(Number(count) || 0));
      const next = {
        date: cur.date,
        contentFetches: Math.max(0, cur.contentFetches - dec),
        updatedAt: new Date().toISOString(),
      };
      await atomicWriteJson(quotaPath, next);
      return {
        ...next,
        refunded: true,
        defaultLimit: DEFAULT_DAILY_WEREAD_LIMIT,
        recommendedMax: 1500,
      };
    },
    { signal, maxWaitMs }
  );
}

export async function incrementDailyWeReadQuota(
  delta = 1,
  outputDir = "",
  { quotaPath = WEREAD_QUOTA_PATH, signal = null, maxWaitMs = DEFAULT_LOCK_MAX_WAIT_MS } = {}
) {
  return await runWithFileLock(
    quotaPath,
    async () => {
      const cur = await getDailyWeReadQuota(outputDir, { quotaPath, signal });
      const next = {
        date: cur.date,
        contentFetches: cur.contentFetches + Math.max(0, Number(delta) || 0),
        updatedAt: new Date().toISOString(),
      };
      await atomicWriteJson(quotaPath, next);
      return {
        ...next,
        defaultLimit: DEFAULT_DAILY_WEREAD_LIMIT,
        recommendedMax: 1500,
      };
    },
    { signal, maxWaitMs }
  );
}
