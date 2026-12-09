/**
 * Polite Public Fetcher, Public Album Enumerator, and Multi-Format Input Extractor
 * Uses ONLY publicly accessible endpoints with rate limiting; never bypasses anti-bot/CAPTCHA gates.
 */
import fs from "node:fs/promises";
import path from "node:path";
import {
  decodeHtmlEntities,
  detectWechatBlockOrUnavailable,
  detectWeReadSoftError,
  extractJsonErrorSignals,
  formatShanghaiDateTime,
  isWechatVerifyUrl,
  parseWechatUrlIdentity,
  WECHAT_VERIFY_URL_RE,
} from "./html-to-md.mjs";
import { sanitizeFilename } from "./dedup.mjs";
import {
  ERROR_KINDS,
  abortableSleep,
  classifyCdpOrNetworkError,
  politeDelayAbortable,
} from "./weread-cdp.mjs";

const DEFAULT_HEADERS = {
  "User-Agent":
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/135.0.0.0 Safari/537.36",
  Accept: "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
  "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
};

export { abortableSleep, extractJsonErrorSignals, isWechatVerifyUrl, politeDelayAbortable, WECHAT_VERIFY_URL_RE };

export function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export async function politeDelay(delayMs = 1500, signal = null) {
  await politeDelayAbortable(delayMs, signal);
}

function makeAbortError(message = "请求已中止") {
  return Object.assign(new Error(message), {
    name: "AbortError",
    code: ERROR_KINDS.ABORTED,
    errorKind: ERROR_KINDS.ABORTED,
  });
}

function parseRetryAfterMs(headerVal) {
  if (!headerVal) return null;
  const trimmed = String(headerVal).trim();
  if (!trimmed) return null;
  if (/^\d+(?:\.\d+)?$/.test(trimmed)) {
    const sec = Number(trimmed);
    return Number.isFinite(sec) ? Math.max(0, Math.round(sec * 1000)) : null;
  }
  const ts = Date.parse(trimmed);
  if (Number.isFinite(ts)) {
    return Math.max(0, ts - Date.now());
  }
  return null;
}

function classifyFetchThrow(err, { timedOut = false, timeoutMs = 20000, signal = null } = {}) {
  if (signal?.aborted) {
    return makeAbortError();
  }
  if (timedOut) {
    return Object.assign(new Error(`请求超时 (${timeoutMs}ms)`), {
      name: "AbortError",
      code: "ETIMEDOUT",
      errorKind: ERROR_KINDS.NETWORK_ERROR,
      isTimeout: true,
    });
  }
  const rawCode = err?.code || err?.cause?.code || "";
  const msg = String(err?.cause?.message || err?.message || err || "");
  if (
    rawCode === "ERR_CONNECTION_CLOSED" ||
    rawCode === "ERR_CONNECTION_RESET" ||
    rawCode === "ECONNRESET" ||
    rawCode === "EPIPE" ||
    rawCode === "UND_ERR_SOCKET" ||
    /ERR_CONNECTION_CLOSED|ERR_CONNECTION_RESET|ECONNRESET|socket hang up/i.test(msg)
  ) {
    return Object.assign(new Error(msg || "网络连接被关闭"), {
      code: rawCode || "ERR_CONNECTION_CLOSED",
      errorKind: ERROR_KINDS.NETWORK_CLOSED,
      cause: err?.cause || err,
    });
  }
  if (
    rawCode === "ETIMEDOUT" ||
    rawCode === "UND_ERR_CONNECT_TIMEOUT" ||
    rawCode === "UND_ERR_HEADERS_TIMEOUT" ||
    rawCode === "UND_ERR_BODY_TIMEOUT" ||
    err?.name === "TimeoutError" ||
    /ETIMEDOUT|ERR_TIMED_OUT|timeout|timed out/i.test(msg)
  ) {
    return Object.assign(new Error(msg || "请求超时"), {
      code: rawCode || "ETIMEDOUT",
      errorKind: ERROR_KINDS.NETWORK_ERROR,
      isTimeout: true,
      cause: err?.cause || err,
    });
  }
  const inferred = classifyCdpOrNetworkError(err) || ERROR_KINDS.NETWORK_ERROR;
  return Object.assign(err instanceof Error ? err : new Error(msg || "网络请求失败"), {
    code: rawCode || inferred,
    errorKind: inferred,
  });
}

async function readBoundedResponseBufferDetailed(
  res,
  maxBytes = 65536,
  { rethrowOnAbort = false, reqSignal = null, timeoutSignal = null, returnPartialOnTimeout = false } = {}
) {
  const chunks = [];
  let total = 0;
  let reader = null;
  let abortedBySignal = false;
  let abortedByTimeout = false;

  const isExternalAbort = () =>
    Boolean(reqSignal?.aborted && !(timeoutSignal?.aborted && reqSignal === timeoutSignal));

  try {
    if (!res?.body || typeof res.body.getReader !== "function") {
      const readFullBuf = async () => {
        if (typeof res?.arrayBuffer === "function") {
          return Buffer.from(await res.arrayBuffer());
        }
        if (typeof res?.text === "function") {
          return Buffer.from(String((await res.text()) || ""), "utf8");
        }
        return Buffer.alloc(0);
      };
      if (!reqSignal && !timeoutSignal) {
        const full = await readFullBuf();
        return { buffer: full.subarray(0, maxBytes), timedOut: false, streamError: null };
      }
      const abortWatcher = new Promise((_, reject) => {
        const onSig = () => {
          abortedBySignal = true;
          try {
            res.body?.cancel?.().catch?.(() => {});
          } catch {}
          reject(makeAbortError());
        };
        const onTimeout = () => {
          abortedByTimeout = true;
          try {
            res.body?.cancel?.().catch?.(() => {});
          } catch {}
          reject(new Error("body_timeout"));
        };
        if (timeoutSignal) {
          if (timeoutSignal.aborted) onTimeout();
          else timeoutSignal.addEventListener("abort", onTimeout, { once: true });
        }
        if (reqSignal && reqSignal !== timeoutSignal) {
          if (reqSignal.aborted) onSig();
          else reqSignal.addEventListener("abort", onSig, { once: true });
        }
      });
      try {
        const full = await Promise.race([readFullBuf(), abortWatcher]);
        return { buffer: full.subarray(0, maxBytes), timedOut: false, streamError: null };
      } catch (fallbackErr) {
        const timedOutNow = Boolean(abortedByTimeout || (timeoutSignal?.aborted && !isExternalAbort()));
        if (abortedBySignal || isExternalAbort()) {
          throw fallbackErr?.name === "AbortError" || fallbackErr?.code === ERROR_KINDS.ABORTED
            ? fallbackErr
            : makeAbortError();
        }
        if (timedOutNow) {
          if (returnPartialOnTimeout && !reqSignal?.aborted) {
            return { buffer: Buffer.alloc(0), timedOut: true, streamError: null };
          }
          if (rethrowOnAbort) {
            throw fallbackErr;
          }
          return { buffer: Buffer.alloc(0), timedOut: true, streamError: null };
        }
        if (rethrowOnAbort && fallbackErr?.name === "AbortError") {
          throw fallbackErr;
        }
        if (returnPartialOnTimeout) {
          return { buffer: Buffer.alloc(0), timedOut: false, streamError: fallbackErr };
        }
        if (rethrowOnAbort) {
          throw fallbackErr;
        }
        return { buffer: Buffer.alloc(0), timedOut: false, streamError: fallbackErr };
      }
    }

    reader = res.body.getReader();
    let onReqAbort = null;
    let onTimeoutAbort = null;
    let cancelPromise = null;
    const cancelReader = () => {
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
      const p = cancelReader();
      let timer = null;
      try {
        await Promise.race([
          p,
          new Promise((resolve) => {
            timer = setTimeout(resolve, 100);
          }),
        ]);
      } finally {
        if (timer) clearTimeout(timer);
      }
    };
    const abortRacePromise = new Promise((_, reject) => {
      onTimeoutAbort = () => {
        abortedByTimeout = true;
        cancelReader();
        reject(new Error("body_timeout"));
      };
      onReqAbort = () => {
        abortedBySignal = true;
        cancelReader();
        reject(makeAbortError());
      };
      if (timeoutSignal) {
        if (timeoutSignal.aborted) {
          onTimeoutAbort();
          return;
        }
        timeoutSignal.addEventListener("abort", onTimeoutAbort, { once: true });
      }
      if (reqSignal && reqSignal !== timeoutSignal) {
        if (reqSignal.aborted) {
          onReqAbort();
          return;
        }
        reqSignal.addEventListener("abort", onReqAbort, { once: true });
      }
    });

    try {
      while (total < maxBytes) {
        const readResult = await Promise.race([reader.read(), abortRacePromise]);
        const { done, value } = readResult || { done: true };
        if (done) break;
        if (value && value.byteLength > 0) {
          const remaining = maxBytes - total;
          const slice = value.byteLength > remaining ? value.subarray(0, remaining) : value;
          chunks.push(Buffer.from(slice));
          total += slice.byteLength;
          if (total >= maxBytes) break;
        }
      }
      if (abortedBySignal || isExternalAbort()) {
        throw makeAbortError();
      }
      const timedOutNow = Boolean(abortedByTimeout || (timeoutSignal?.aborted && !isExternalAbort()));
      if (timedOutNow) {
        if (returnPartialOnTimeout && !reqSignal?.aborted) {
          return { buffer: Buffer.concat(chunks), timedOut: true, streamError: null };
        }
        if (rethrowOnAbort) {
          throw new Error("body_timeout");
        }
      }
      return { buffer: Buffer.concat(chunks), timedOut: timedOutNow, streamError: null };
    } finally {
      if (timeoutSignal && onTimeoutAbort) timeoutSignal.removeEventListener("abort", onTimeoutAbort);
      if (reqSignal && reqSignal !== timeoutSignal && onReqAbort) reqSignal.removeEventListener("abort", onReqAbort);
      await boundedCancelReader();
      try {
        reader.releaseLock?.();
      } catch {}
    }
  } catch (err) {
    const partialBuf = Buffer.concat(chunks);
    const timedOutNow = Boolean(abortedByTimeout || (timeoutSignal?.aborted && !isExternalAbort()));
    if (abortedBySignal || isExternalAbort()) {
      throw err?.name === "AbortError" || err?.code === ERROR_KINDS.ABORTED ? err : makeAbortError();
    }
    if (timedOutNow) {
      if (returnPartialOnTimeout && !reqSignal?.aborted) {
        return { buffer: partialBuf, timedOut: true, streamError: null };
      }
      if (rethrowOnAbort) {
        throw err;
      }
      return { buffer: partialBuf, timedOut: true, streamError: null };
    }
    if (rethrowOnAbort && err?.name === "AbortError") {
      throw err;
    }
    if (returnPartialOnTimeout) {
      return { buffer: partialBuf, timedOut: false, streamError: err };
    }
    if (rethrowOnAbort) {
      throw err;
    }
    return { buffer: partialBuf, timedOut: false, streamError: err };
  }
}

async function readBoundedResponseDetailed(res, maxBytes = 65536, opts = {}) {
  const { buffer, timedOut, streamError } = await readBoundedResponseBufferDetailed(res, maxBytes, opts);
  return {
    text: buffer ? buffer.toString("utf8") : "",
    timedOut: Boolean(timedOut),
    streamError: streamError ?? null,
  };
}

async function readBoundedResponseText(res, maxBytes = 65536, opts = {}) {
  const { text } = await readBoundedResponseDetailed(res, maxBytes, opts);
  return text;
}

const PARTIAL_VERIFY_CODE_RE = /"(?:errCode|errcode|ret)"\s*:\s*"?-2041"?(?=\s*[,}\s]|$)/;
const PARTIAL_RATE_CODE_RE = /"(?:errCode|errcode|ret)"\s*:\s*"?(?:-2013|200013)"?(?=\s*[,}\s]|$)/;

function throwIfWechatBlockResponse(text, status, { isPartial = false, checkRateLimit = true } = {}) {
  if (!text) return;
  const trimmed = String(text || "").trim();
  const jsonSig = extractJsonErrorSignals(text);
  const soft = detectWeReadSoftError(text);
  const blk = detectWechatBlockOrUnavailable(text);
  const hasArticleDom = /\bid\s*=\s*["'](?:js_content|activity-name)["']/i.test(text);
  const allowPartialCodeRegex =
    (isPartial || status === 429 || status >= 500 || trimmed.startsWith("{")) &&
    !(Number(status || 200) < 400 && !trimmed.startsWith("{") && hasArticleDom);
  const hasPartialVerifyCode = allowPartialCodeRegex && PARTIAL_VERIFY_CODE_RE.test(text);
  const hasPartialRateCode = allowPartialCodeRegex && PARTIAL_RATE_CODE_RE.test(text);
  if (
    jsonSig.hasVerify ||
    hasPartialVerifyCode ||
    soft.kind === "verify_required" ||
    (blk.blocked && blk.reason === "verification_required") ||
    ((status === 429 || status >= 500 || (isPartial && allowPartialCodeRegex)) &&
      /secitptpage\/verify|环境异常|完成验证后即可继续访问|ErrorNeedVerify|verify_required/i.test(text))
  ) {
    throw Object.assign(
      new Error(jsonSig.verifyMessage || soft.message || blk.message || `触发微信安全验证 (HTTP ${status})`),
      {
        status,
        ...(jsonSig.codes.includes(-2041) || hasPartialVerifyCode ? { errCode: -2041 } : {}),
        code: ERROR_KINDS.VERIFY_REQUIRED,
        errorKind: ERROR_KINDS.VERIFY_REQUIRED,
        verifyRequired: true,
      }
    );
  }
  if (
    checkRateLimit &&
    (jsonSig.hasRateLimit ||
      hasPartialRateCode ||
      soft.kind === "rate_limit" ||
      ((status >= 500 || isPartial) && /操作频繁|操作过于频繁|请求过于频繁|访问过于频繁/.test(text)))
  ) {
    const rateErrCode = jsonSig.rateCode ?? (hasPartialRateCode ? -2013 : null);
    throw Object.assign(
      new Error(jsonSig.rateMessage || soft.message || `触发请求限流 (HTTP ${status})`),
      {
        status,
        ...(rateErrCode !== null ? { errCode: rateErrCode } : {}),
        code: ERROR_KINDS.RATE_LIMIT,
        errorKind: ERROR_KINDS.RATE_LIMIT,
        rateLimited: true,
      }
    );
  }
}

const MAX_REDIRECT_HOPS = 10;
const REDIRECT_STATUS_CODES = new Set([301, 302, 303, 307, 308]);

function getResponseHeader(headersObj, headerName) {
  if (!headersObj) return "";
  if (typeof headersObj.get === "function") {
    return String(headersObj.get(headerName) || "");
  }
  const lower = String(headerName || "").toLowerCase();
  for (const [k, v] of Object.entries(headersObj)) {
    if (String(k).toLowerCase() === lower) {
      return String(v || "");
    }
  }
  return "";
}

function makeVerifyRedirectError(verifyUrl, status = 200) {
  return Object.assign(
    new Error(`触发微信安全验证（跳转至验证页: ${verifyUrl}），已按合规策略立即停止`),
    {
      status: Number(status) || 200,
      finalUrl: verifyUrl,
      errCode: -2041,
      code: ERROR_KINDS.VERIFY_REQUIRED,
      errorKind: ERROR_KINDS.VERIFY_REQUIRED,
      verifyRequired: true,
    }
  );
}

async function fetchWithBoundedManualRedirects(
  url,
  { headers = DEFAULT_HEADERS, signal = null, maxHops = MAX_REDIRECT_HOPS } = {}
) {
  let currentUrl = String(url || "");
  if (isWechatVerifyUrl(currentUrl)) {
    throw makeVerifyRedirectError(currentUrl, 200);
  }

  for (let hop = 0; hop <= maxHops; hop++) {
    const res = await fetch(currentUrl, {
      method: "GET",
      headers,
      redirect: "manual",
      signal,
    });
    const resUrl = String(res.url || currentUrl || "");
    const gotStatus = Number(res.status || 0);
    if (isWechatVerifyUrl(resUrl)) {
      try {
        res.body?.cancel?.().catch(() => {});
      } catch {}
      throw makeVerifyRedirectError(resUrl, gotStatus || 200);
    }

    const rawLocation = getResponseHeader(res.headers, "location").trim();
    const isRedirect =
      REDIRECT_STATUS_CODES.has(gotStatus) || (gotStatus === 300 && Boolean(rawLocation));
    if (!isRedirect) {
      return { res, finalResUrl: resUrl, gotStatus };
    }

    try {
      res.body?.cancel?.().catch(() => {});
    } catch {}

    if (!rawLocation) {
      throw Object.assign(new Error(`重定向响应缺少 Location (HTTP ${gotStatus})`), {
        status: gotStatus,
        code: ERROR_KINDS.NETWORK_ERROR,
        errorKind: ERROR_KINDS.NETWORK_ERROR,
        nonRetryable: true,
      });
    }

    let resolvedUrlObj;
    try {
      resolvedUrlObj = new URL(rawLocation, resUrl || currentUrl);
    } catch {
      throw Object.assign(new Error(`无效的重定向地址: ${rawLocation}`), {
        status: gotStatus,
        code: ERROR_KINDS.NETWORK_ERROR,
        errorKind: ERROR_KINDS.NETWORK_ERROR,
        nonRetryable: true,
      });
    }

    if (!/^https?:$/i.test(resolvedUrlObj.protocol)) {
      throw Object.assign(new Error(`不支持的重定向协议: ${resolvedUrlObj.protocol}`), {
        status: gotStatus,
        code: ERROR_KINDS.NETWORK_ERROR,
        errorKind: ERROR_KINDS.NETWORK_ERROR,
        nonRetryable: true,
      });
    }

    const nextUrl = resolvedUrlObj.href;
    if (isWechatVerifyUrl(nextUrl)) {
      throw makeVerifyRedirectError(nextUrl, gotStatus || 302);
    }

    if (hop >= maxHops) {
      throw Object.assign(new Error(`重定向次数超过上限 (${maxHops})`), {
        status: gotStatus,
        finalUrl: nextUrl,
        code: ERROR_KINDS.NETWORK_ERROR,
        errorKind: ERROR_KINDS.NETWORK_ERROR,
        nonRetryable: true,
      });
    }

    currentUrl = nextUrl;
  }

  throw Object.assign(new Error(`重定向次数超过上限 (${maxHops})`), {
    code: ERROR_KINDS.NETWORK_ERROR,
    errorKind: ERROR_KINDS.NETWORK_ERROR,
    nonRetryable: true,
  });
}

export async function fetchTextWithRetry(
  url,
  { timeoutMs = 20000, retries = 2, accept = "", signal = null, retryBaseDelayMs = 800 } = {}
) {
  let lastErr;
  for (let attempt = 0; attempt <= retries; attempt++) {
    if (signal?.aborted) {
      throw makeAbortError();
    }
    const timeoutController = new AbortController();
    let timedOut = false;
    const timer = setTimeout(() => {
      timedOut = true;
      timeoutController.abort(new Error(`请求超时 (${timeoutMs}ms)`));
    }, timeoutMs);
    const reqSignal = signal ? AbortSignal.any([signal, timeoutController.signal]) : timeoutController.signal;

    let shouldRetry5xx = false;
    try {
      const headers = { ...DEFAULT_HEADERS };
      if (accept) headers.Accept = accept;

      const { res, finalResUrl, gotStatus } = await fetchWithBoundedManualRedirects(url, {
        headers,
        signal: reqSignal,
      });

      if (gotStatus === 429) {
        let bodyText = "";
        const bodyWaitMs = Math.max(10, Math.min(Number(timeoutMs) || 20000, 3000));
        const bodyTimeoutAc = new AbortController();
        const bodyTimer = setTimeout(() => {
          bodyTimeoutAc.abort(new Error("429_body_timeout"));
        }, bodyWaitMs);
        try {
          const read429 = await readBoundedResponseDetailed(res, 65536, {
            rethrowOnAbort: true,
            reqSignal: signal || null,
            timeoutSignal: AbortSignal.any([timeoutController.signal, bodyTimeoutAc.signal]),
            returnPartialOnTimeout: true,
          });
          bodyText = read429.text || "";
        } catch (bodyErr) {
          if (signal?.aborted || bodyErr?.code === ERROR_KINDS.ABORTED) {
            throw makeAbortError();
          }
          bodyText = "";
        } finally {
          clearTimeout(bodyTimer);
          timeoutController.abort(new Error("429_done"));
        }
        throwIfWechatBlockResponse(bodyText, 429, { isPartial: true, checkRateLimit: false });
        const jsonSig429 = bodyText ? extractJsonErrorSignals(bodyText) : { rateCode: null };
        const hasPartialRate429 = bodyText ? PARTIAL_RATE_CODE_RE.test(bodyText) : false;
        const rateErrCode429 = jsonSig429.rateCode ?? (hasPartialRate429 ? -2013 : null);
        const retryAfterMs = parseRetryAfterMs(res.headers?.get?.("retry-after"));
        const cooldownMs = retryAfterMs ?? 60000;
        throw Object.assign(
          new Error(`触发请求限流 (HTTP 429)${retryAfterMs ? `，建议冷却 ${Math.ceil(retryAfterMs / 1000)} 秒` : ""}`),
          {
            status: 429,
            ...(rateErrCode429 !== null ? { errCode: rateErrCode429 } : {}),
            code: ERROR_KINDS.RATE_LIMIT,
            errorKind: ERROR_KINDS.RATE_LIMIT,
            rateLimited: true,
            retryAfterMs,
            cooldownMs,
          }
        );
      }
      if (gotStatus >= 500) {
        const {
          text: bodyText,
          timedOut: bodyTimedOut,
          streamError,
        } = await readBoundedResponseDetailed(res, 65536, {
          rethrowOnAbort: true,
          reqSignal: signal || null,
          timeoutSignal: timeoutController.signal,
          returnPartialOnTimeout: true,
        });
        throwIfWechatBlockResponse(bodyText, res.status, {
          isPartial: bodyTimedOut || Boolean(streamError),
          checkRateLimit: true,
        });
        if (bodyTimedOut) {
          timedOut = true;
          throw new Error("body_timeout");
        }
        if (streamError) {
          throw streamError;
        }
        if (attempt < retries) {
          shouldRetry5xx = true;
        } else {
          return {
            status: res.status,
            finalUrl: finalResUrl || url,
            text: bodyText,
            errorKind: ERROR_KINDS.NETWORK_ERROR,
          };
        }
      } else {
        const {
          text,
          timedOut: bodyTimedOut,
          streamError,
        } = await readBoundedResponseDetailed(res, 16 * 1024 * 1024, {
          rethrowOnAbort: true,
          reqSignal: signal || null,
          timeoutSignal: timeoutController.signal,
          returnPartialOnTimeout: true,
        });
        const isPartial = bodyTimedOut || Boolean(streamError);
        if (text) {
          let isValidAlbumJson = false;
          if (!isPartial && text.trim().startsWith("{")) {
            try {
              const maybeAlbum = JSON.parse(text);
              if (maybeAlbum && typeof maybeAlbum === "object" && maybeAlbum.getalbum_resp?.article_list !== undefined) {
                const albumSig = extractJsonErrorSignals(maybeAlbum);
                if (!albumSig.hasNonZeroCode) {
                  isValidAlbumJson = true;
                }
              }
            } catch {}
          }
          if (!isValidAlbumJson) {
            throwIfWechatBlockResponse(text, res.status, { isPartial, checkRateLimit: true });
          }
        }
        if (bodyTimedOut) {
          timedOut = true;
          throw new Error("body_timeout");
        }
        if (streamError) {
          throw streamError;
        }
        return {
          status: res.status,
          finalUrl: finalResUrl || url,
          text,
        };
      }
    } catch (err) {
      if (
        err?.status === 429 ||
        err?.rateLimited ||
        err?.verifyRequired ||
        err?.nonRetryable ||
        err?.errorKind === ERROR_KINDS.RATE_LIMIT ||
        err?.errorKind === ERROR_KINDS.VERIFY_REQUIRED
      ) {
        throw err;
      }
      if (signal?.aborted || err?.errorKind === ERROR_KINDS.ABORTED) {
        throw makeAbortError();
      }
      const classified = classifyFetchThrow(err, { timedOut, timeoutMs, signal });
      lastErr = classified;
      if (attempt < retries) {
        const exp = Math.max(1, Number(retryBaseDelayMs) || 800) * 2 ** attempt;
        const jitter = Math.floor(Math.random() * Math.max(1, Math.round(exp * 0.4)));
        await abortableSleep(exp + jitter, signal);
        if (signal?.aborted) throw makeAbortError();
        continue;
      }
      throw classified;
    } finally {
      clearTimeout(timer);
    }

    if (shouldRetry5xx) {
      const exp = Math.max(1, Number(retryBaseDelayMs) || 800) * 2 ** attempt;
      const jitter = Math.floor(Math.random() * Math.max(1, Math.round(exp * 0.4)));
      await abortableSleep(exp + jitter, signal);
      if (signal?.aborted) throw makeAbortError();
    }
  }
  throw lastErr;
}

export function isWechatArticleUrl(url) {
  return /^https?:\/\/mp\.weixin\.qq\.com\/s(\/|\?)/i.test(String(url || "").trim());
}

export function isWechatAlbumUrl(url) {
  return /^https?:\/\/mp\.weixin\.qq\.com\/mp\/appmsgalbum\?/i.test(String(url || "").trim());
}

/**
 * Enumerate all public articles inside a WeChat public album (合集/专栏 appmsgalbum)
 * No login or private key required.
 */
export async function fetchPublicAlbumArticles(
  albumUrl,
  { maxArticles = 200, delayMs = 2000, dateFrom = "", dateTo = "", signal = null, onPage = null } = {}
) {
  const cleanUrl = String(albumUrl || "").trim().replace(/&amp;/g, "&");
  const u = new URL(cleanUrl);
  const biz = u.searchParams.get("__biz") || "";
  const albumId = u.searchParams.get("album_id") || "";
  if (!biz || !albumId) {
    throw new Error("无效的公众号合集链接：缺少 __biz 或 album_id 参数");
  }

  const collected = [];
  const seenKeys = new Set();
  let beginMsgid = "";
  let beginItemidx = "";
  let page = 0;
  let albumTitle = "";
  const maxPages = Math.ceil(Math.max(1, maxArticles) / 10) + 10;

  let aborted = false;
  while (page < maxPages && collected.length < maxArticles) {
    if (signal?.aborted) {
      aborted = true;
      break;
    }
    if (page > 0) await politeDelayAbortable(delayMs, signal);
    if (signal?.aborted) {
      aborted = true;
      break;
    }
    page++;

    const params = new URLSearchParams({
      action: "getalbum",
      __biz: biz,
      album_id: albumId,
      count: "20",
      is_reverse: "0",
      f: "json",
    });
    if (beginMsgid) {
      params.set("begin_msgid", beginMsgid);
      params.set("begin_itemidx", beginItemidx || "1");
    }

    const apiUrl = `https://mp.weixin.qq.com/mp/appmsgalbum?${params.toString()}`;
    let status;
    let text;
    try {
      ({ status, text } = await fetchTextWithRetry(apiUrl, { accept: "application/json", signal }));
    } catch (err) {
      if (err?.errorKind === ERROR_KINDS.ABORTED || signal?.aborted) {
        aborted = true;
        break;
      }
      throw err;
    }
    if (status !== 200) {
      const jsonSig = extractJsonErrorSignals(text);
      const soft = detectWeReadSoftError(text);
      const block = detectWechatBlockOrUnavailable(text);
      if (
        jsonSig.hasVerify ||
        soft.kind === "verify_required" ||
        (block.blocked && block.reason === "verification_required") ||
        /secitptpage\/verify|环境异常|完成验证后即可继续访问|ErrorNeedVerify/i.test(text)
      ) {
        throw Object.assign(
          new Error(jsonSig.verifyMessage || soft.message || block.message || "触发微信安全验证（环境异常）"),
          {
            status,
            ...(jsonSig.codes.includes(-2041) ? { errCode: -2041 } : {}),
            code: ERROR_KINDS.VERIFY_REQUIRED,
            errorKind: ERROR_KINDS.VERIFY_REQUIRED,
            verifyRequired: true,
          }
        );
      }
      if (jsonSig.hasRateLimit || soft.kind === "rate_limit") {
        throw Object.assign(
          new Error(jsonSig.rateMessage || soft.message || `触发微信合集接口频控限流 (HTTP ${status})`),
          {
            status,
            ...(jsonSig.rateCode !== null ? { errCode: jsonSig.rateCode } : {}),
            code: ERROR_KINDS.RATE_LIMIT,
            errorKind: ERROR_KINDS.RATE_LIMIT,
            rateLimited: true,
          }
        );
      }
      throw Object.assign(new Error(`合集接口返回异常状态码 ${status}`), {
        status,
        code: status >= 500 ? ERROR_KINDS.NETWORK_ERROR : null,
        errorKind: status >= 500 ? ERROR_KINDS.NETWORK_ERROR : null,
      });
    }

    let parsed;
    try {
      parsed = JSON.parse(text);
    } catch {
      const soft = detectWeReadSoftError(text);
      const block = detectWechatBlockOrUnavailable(text);
      if (soft.kind === "verify_required" || (block.blocked && block.reason === "verification_required")) {
        throw Object.assign(new Error(soft.message || block.message || "触发微信安全验证（环境异常）"), {
          code: ERROR_KINDS.VERIFY_REQUIRED,
          errorKind: ERROR_KINDS.VERIFY_REQUIRED,
          verifyRequired: true,
        });
      }
      if (soft.kind === "rate_limit") {
        throw Object.assign(new Error(soft.message), {
          code: ERROR_KINDS.RATE_LIMIT,
          errorKind: ERROR_KINDS.RATE_LIMIT,
          rateLimited: true,
        });
      }
      if (page === 1) {
        const htmlItems = extractAlbumLinksFromHtml(text);
        return {
          albumId,
          biz,
          albumTitle: "",
          articles: htmlItems.slice(0, maxArticles),
        };
      }
      throw Object.assign(new Error("合集接口未返回有效 JSON（可能触发风控或合集不可公开访问）"), {
        code: ERROR_KINDS.NETWORK_ERROR,
        errorKind: ERROR_KINDS.NETWORK_ERROR,
      });
    }

    const jsonSig = extractJsonErrorSignals(parsed);
    const resp = parsed?.getalbum_resp || {};
    const hasArticles = Array.isArray(resp.article_list) ? resp.article_list.length > 0 : Boolean(resp.article_list);
    const softRaw =
      !hasArticles || jsonSig.hasNonZeroCode
        ? detectWeReadSoftError(text.slice(0, 8192))
        : { isError: false, kind: null, message: "" };

    if (jsonSig.hasVerify || softRaw.kind === "verify_required") {
      throw Object.assign(
        new Error(jsonSig.verifyMessage || softRaw.message || "触发微信安全验证（-2041 / 环境异常）"),
        {
          status,
          errCode: -2041,
          code: ERROR_KINDS.VERIFY_REQUIRED,
          errorKind: ERROR_KINDS.VERIFY_REQUIRED,
          verifyRequired: true,
        }
      );
    }

    if (jsonSig.hasRateLimit || softRaw.kind === "rate_limit") {
      throw Object.assign(
        new Error(jsonSig.rateMessage || softRaw.message || "触发微信合集接口频控限流"),
        {
          status: 429,
          errCode: jsonSig.rateCode ?? -2013,
          code: ERROR_KINDS.RATE_LIMIT,
          errorKind: ERROR_KINDS.RATE_LIMIT,
          rateLimited: true,
        }
      );
    }

    if (!albumTitle && resp.base_info?.title) {
      albumTitle = decodeHtmlEntities(resp.base_info.title);
    }
    let list = resp.article_list || [];
    if (!Array.isArray(list)) list = list ? [list] : [];
    if (list.length === 0) break;

    let hitOlderThanDateFrom = false;
    for (const item of list) {
      const rawLink = decodeHtmlEntities(item.url || "").replace(/&amp;/g, "&");
      if (!rawLink) continue;
      const id = parseWechatUrlIdentity(rawLink);
      const key = id.articleKey || id.fetchUrl;
      if (seenKeys.has(key)) continue;
      seenKeys.add(key);

      const { date, publishedAt } = formatShanghaiDateTime(item.create_time);
      if (dateFrom && date && date < dateFrom) {
        hitOlderThanDateFrom = true;
        continue;
      }
      if (dateTo && date && date > dateTo) continue;

      collected.push({
        // Preserve exact fetchUrl with chksm intact!
        url: id.fetchUrl || rawLink,
        title: decodeHtmlEntities(item.title || ""),
        date,
        publishedAt,
        msgid: String(item.msgid || ""),
        itemidx: String(item.itemidx || "1"),
      });
      if (collected.length >= maxArticles) break;
    }

    if (onPage) {
      onPage({ page, discovered: collected.length, albumTitle });
    }

    const last = list[list.length - 1];
    const continueFlag = String(resp.continue_flag ?? "0");
    if (hitOlderThanDateFrom || continueFlag !== "1" || !last?.msgid) break;
    if (String(last.msgid) === beginMsgid && String(last.itemidx || "1") === beginItemidx) break;
    beginMsgid = String(last.msgid);
    beginItemidx = String(last.itemidx || "1");
  }

  return {
    albumId,
    biz,
    albumTitle,
    articles: collected,
    ...(aborted ? { aborted: true } : {}),
  };
}

function extractAlbumLinksFromHtml(html) {
  const results = [];
  const seen = new Set();
  const re = /data-link\s*=\s*["'](https?:\/\/mp\.weixin\.qq\.com\/s[^"']+)["']/gi;
  let m;
  while ((m = re.exec(html)) !== null) {
    const raw = decodeHtmlEntities(m[1]).replace(/&amp;/g, "&");
    const id = parseWechatUrlIdentity(raw);
    if (!seen.has(id.canonicalUrl)) {
      seen.add(id.canonicalUrl);
      results.push({ url: id.canonicalUrl, title: "", date: "", publishedAt: "" });
    }
  }
  return results;
}

/**
 * Decode text file supporting UTF-8 (with/without BOM) and GB18030 (common for Chinese Excel CSV exports)
 */
async function readTextSmart(filePath) {
  const buf = await fs.readFile(filePath);
  // Check UTF-8 BOM
  if (buf.length >= 3 && buf[0] === 0xef && buf[1] === 0xbb && buf[2] === 0xbf) {
    return buf.subarray(3).toString("utf8");
  }
  // Try strict UTF-8 first
  try {
    return new TextDecoder("utf-8", { fatal: true }).decode(buf);
  } catch {
    try {
      return new TextDecoder("gb18030").decode(buf);
    } catch {
      return buf.toString("utf8");
    }
  }
}

/**
 * Extract WeChat article/album URLs from a string or a file (.txt, .md, .csv, .tsv, .json)
 */
export async function extractUrlsFromInput(input) {
  const trimmed = String(input || "").trim();
  if (!trimmed) return { articleUrls: [], albumUrls: [] };

  let textContent = trimmed;
  // Check if input is an existing file path
  let isFile = false;
  try {
    const stat = await fs.stat(trimmed);
    if (stat.isFile()) {
      isFile = true;
      textContent = await readTextSmart(trimmed);
    }
  } catch {
    // treat as raw text/URL
  }

  const articleUrls = [];
  const albumUrls = [];
  const seen = new Set();

  const pushUrl = (u) => {
    const clean = decodeHtmlEntities(String(u || "").trim())
      .replace(/&amp;/g, "&")
      .replace(/[)\]}>"'，。；、]+$/, "");
    if (!clean || seen.has(clean)) return;
    if (isWechatAlbumUrl(clean)) {
      seen.add(clean);
      albumUrls.push(clean);
    } else if (isWechatArticleUrl(clean)) {
      seen.add(clean);
      articleUrls.push(clean);
    }
  };

  if (isFile && trimmed.toLowerCase().endsWith(".json")) {
    try {
      const parsed = JSON.parse(textContent);
      const walk = (node) => {
        if (typeof node === "string") {
          pushUrl(node);
        } else if (Array.isArray(node)) {
          for (const item of node) walk(item);
        } else if (node && typeof node === "object") {
          for (const v of Object.values(node)) walk(v);
        }
      };
      walk(parsed);
      return { articleUrls, albumUrls };
    } catch {
      // fall through to regex extraction
    }
  }

  // Regex scan across TXT / MD / CSV / TSV / mixed strings
  const urlRe = /https?:\/\/mp\.weixin\.qq\.com\/(?:s\/[A-Za-z0-9_-]+|s\?[^\s"'<>|,\]]+|mp\/appmsgalbum\?[^\s"'<>|,\]]+)/gi;
  let m;
  while ((m = urlRe.exec(textContent)) !== null) {
    pushUrl(m[0]);
  }

  return { articleUrls, albumUrls };
}

function markImageMapBlocked(map, { verifyRequired = false, rateLimited = false, errorKind = null, stoppedReason = "" }) {
  Object.defineProperties(map, {
    verifyRequired: { value: Boolean(verifyRequired), configurable: true, writable: true, enumerable: false },
    rateLimited: { value: Boolean(rateLimited), configurable: true, writable: true, enumerable: false },
    errorKind: { value: errorKind || null, configurable: true, writable: true, enumerable: false },
    stoppedReason: { value: stoppedReason || "", configurable: true, writable: true, enumerable: false },
  });
}

function markImageMapAborted(map) {
  Object.defineProperty(map, "aborted", {
    value: true,
    configurable: true,
    writable: true,
    enumerable: false,
  });
}

function classifyBlockedImageText(text, { isPartial = false, status = 200 } = {}) {
  const raw = String(text || "");
  if (!raw) return null;
  const trimmed = raw.trimStart();
  const soft = detectWeReadSoftError(raw);
  const blk = detectWechatBlockOrUnavailable(raw);
  let jsonSig = null;
  if (trimmed.startsWith("{")) {
    try {
      jsonSig = extractJsonErrorSignals(JSON.parse(raw));
    } catch {}
  }
  const allowPartialCodeRegex = isPartial || status === 429 || status >= 500 || trimmed.startsWith("{");
  const hasPartialVerifyCode = allowPartialCodeRegex && PARTIAL_VERIFY_CODE_RE.test(raw);
  const hasPartialRateCode = allowPartialCodeRegex && PARTIAL_RATE_CODE_RE.test(raw);
  const hasVerifyText =
    (isPartial || status === 429 || status >= 500) &&
    /secitptpage\/verify|环境异常|完成验证后即可继续访问|ErrorNeedVerify|verify_required/i.test(raw);
  if (
    soft.kind === "verify_required" ||
    (blk.blocked && blk.reason === "verification_required") ||
    jsonSig?.hasVerify ||
    hasPartialVerifyCode ||
    hasVerifyText
  ) {
    return {
      verifyRequired: true,
      rateLimited: false,
      errorKind: ERROR_KINDS.VERIFY_REQUIRED,
      stoppedReason:
        soft.message ||
        blk.message ||
        jsonSig?.verifyMessage ||
        jsonSig?.primaryMsg ||
        "图片下载触发安全验证（-2041 / 环境异常 / secitptpage/verify），已立即停止",
    };
  }
  if (soft.kind === "rate_limit" || jsonSig?.hasRateLimit || hasPartialRateCode) {
    return {
      verifyRequired: false,
      rateLimited: true,
      errorKind: ERROR_KINDS.RATE_LIMIT,
      stoppedReason:
        soft.message ||
        jsonSig?.rateMessage ||
        jsonSig?.primaryMsg ||
        "图片下载触发请求限流，已立即停止",
    };
  }
  return null;
}

/**
 * Download article images into a local assets directory and return URL -> relative path map
 */
export async function downloadImagesLocally(
  imageUrls,
  { assetsDir, relativeBaseDir, delayMs = 300, signal = null, timeoutMs = 15000 } = {}
) {
  const map = new Map();
  if (signal?.aborted) {
    markImageMapAborted(map);
    return map;
  }
  if (!imageUrls || imageUrls.length === 0) return map;
  await fs.mkdir(assetsDir, { recursive: true });

  for (let i = 0; i < imageUrls.length; i++) {
    if (signal?.aborted) break;
    const imgUrl = imageUrls[i];
    if (i > 0 && delayMs > 0) {
      await abortableSleep(delayMs, signal);
      if (signal?.aborted) break;
    }
    try {
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(new Error(`图片下载超时 (${timeoutMs}ms)`)), timeoutMs);
      const reqSignal = signal ? AbortSignal.any([signal, controller.signal]) : controller.signal;
      let ext = "jpg";
      let buf = null;
      let stopNow = false;
      try {
        const { res, finalResUrl } = await fetchWithBoundedManualRedirects(imgUrl, {
          headers: {
            "User-Agent": DEFAULT_HEADERS["User-Agent"],
            Referer: "https://mp.weixin.qq.com/",
          },
          signal: reqSignal,
        });
        if (isWechatVerifyUrl(finalResUrl || res.url)) {
          try {
            res.body?.cancel?.().catch(() => {});
          } catch {}
          markImageMapBlocked(map, {
            verifyRequired: true,
            errorKind: ERROR_KINDS.VERIFY_REQUIRED,
            stoppedReason: "图片下载触发安全验证（跳转至 secitptpage/verify），已立即停止",
          });
          stopNow = true;
          break;
        }
        const contentType = (res.headers?.get?.("content-type") || "").toLowerCase();
        if (!res.ok) {
          let errDetail;
          if (res.status === 429) {
            const bodyWaitMs = Math.max(10, Math.min(Number(timeoutMs) || 15000, 3000));
            const bodyTimeoutAc = new AbortController();
            const bodyTimer = setTimeout(() => {
              bodyTimeoutAc.abort(new Error("429_img_body_timeout"));
            }, bodyWaitMs);
            try {
              errDetail = await readBoundedResponseDetailed(res, 65536, {
                reqSignal: signal || null,
                timeoutSignal: AbortSignal.any([controller.signal, bodyTimeoutAc.signal]),
                returnPartialOnTimeout: true,
              });
            } finally {
              clearTimeout(bodyTimer);
            }
          } else {
            errDetail = await readBoundedResponseDetailed(res, 65536, {
              reqSignal: signal || null,
              timeoutSignal: controller.signal,
              returnPartialOnTimeout: true,
            });
          }
          const blocked = classifyBlockedImageText(errDetail.text || "", {
            isPartial: Boolean(errDetail.timedOut || errDetail.streamError),
            status: res.status,
          });
          if (blocked) {
            markImageMapBlocked(map, blocked);
            stopNow = true;
          } else if (res.status === 429) {
            markImageMapBlocked(map, {
              rateLimited: true,
              errorKind: ERROR_KINDS.RATE_LIMIT,
              stoppedReason: "图片下载触发 HTTP 429 限流，已立即停止后续图片下载",
            });
            stopNow = true;
          }
          if (stopNow) break;
          continue;
        }
        if (contentType.includes("png")) ext = "png";
        else if (contentType.includes("webp")) ext = "webp";
        else if (contentType.includes("gif")) ext = "gif";
        else {
          const fmt = imgUrl.match(/wx_fmt=([a-z0-9]+)/i)?.[1];
          if (fmt && fmt !== "other") ext = sanitizeFilename(fmt, 8);
        }
        const imgDetail = await readBoundedResponseBufferDetailed(res, 20 * 1024 * 1024, {
          reqSignal: signal || null,
          timeoutSignal: controller.signal,
          returnPartialOnTimeout: true,
        });
        buf = imgDetail.buffer;
        const imgPartial = Boolean(imgDetail.timedOut || imgDetail.streamError);
        if (buf && buf.length > 0) {
          const headSample = buf.toString("utf8", 0, Math.min(buf.length, 512)).trimStart();
          const isSvg = contentType.includes("svg") && /<svg\b/i.test(headSample);
          const looksLikeMarkupOrJson =
            /^(?:<!doctype\s+html|<html\b|<head\b|<body\b|<script\b|<div\b|\{|\[)/i.test(headSample) ||
            (!isSvg && /^<\?xml\b/i.test(headSample));
          const isExplicitTextMime =
            contentType.includes("text/html") ||
            contentType.includes("application/xhtml") ||
            contentType.includes("application/json") ||
            contentType.includes("text/plain");
          const isSmallPlainTextBlock =
            buf.length <= 65536 &&
            !/[\x00-\x08\x0b\x0c\x0e-\x1f]/.test(headSample) &&
            /ErrorNeedVerify|verify_required|secitptpage\/verify|环境异常|完成验证后即可继续访问|操作频繁|操作过于频繁|请求过于频繁|"(?:errCode|errcode|ret)"\s*:\s*"?(?:-2041|-2013|200013)"?/i.test(
              headSample
            );
          const isNonImageText = isExplicitTextMime || looksLikeMarkupOrJson || isSmallPlainTextBlock;
          if (isNonImageText) {
            const sniff = buf.toString("utf8", 0, Math.min(buf.length, 65536));
            const blocked = classifyBlockedImageText(sniff, {
              isPartial: imgPartial,
              status: res.status,
            });
            if (blocked) {
              markImageMapBlocked(map, blocked);
              stopNow = true;
            }
            buf = null;
          }
        }
        if (imgPartial) {
          buf = null;
        }
      } finally {
        clearTimeout(timer);
      }
      if (stopNow) break;
      if (signal?.aborted) break;
      if (!buf || buf.length === 0) continue;
      const fileName = `img_${String(i + 1).padStart(2, "0")}.${ext}`;
      const fullPath = path.join(assetsDir, fileName);
      await fs.writeFile(fullPath, buf);
      const rel = path.relative(relativeBaseDir, fullPath).replace(/\\/g, "/");
      map.set(imgUrl, `./${rel}`);
    } catch (imgErr) {
      if (imgErr?.verifyRequired || imgErr?.errorKind === ERROR_KINDS.VERIFY_REQUIRED) {
        markImageMapBlocked(map, {
          verifyRequired: true,
          errorKind: ERROR_KINDS.VERIFY_REQUIRED,
          stoppedReason: imgErr.message || "图片下载触发安全验证（跳转至 secitptpage/verify），已立即停止",
        });
        break;
      }
      if (signal?.aborted) break;
      // Keep original URL on image failure
    }
  }
  if (signal?.aborted) {
    markImageMapAborted(map);
  }
  return map;
}
