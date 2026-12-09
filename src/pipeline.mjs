/**
 * Shared Pipeline Engine used by CLI, local MCP server, and Web UI server.
 */
import fs from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import {
  detectWeReadSoftError,
  detectWechatBlockOrUnavailable,
  extractImageUrlsFromHtml,
  extractOutboundLinksFromHtml,
  extractRelatedLinksAndAlbums,
  extractWeReadBodyHtml,
  extractWechatBodyHtml,
  extractWechatMetadata,
  htmlFragmentToMarkdown,
  parseDirtyMarkdownFile,
  parseWechatUrlIdentity,
} from "./html-to-md.mjs";
import { ArticleIndexStore, sanitizeFilename } from "./dedup.mjs";
import {
  downloadImagesLocally,
  extractUrlsFromInput,
  fetchPublicAlbumArticles,
  fetchTextWithRetry,
  isWechatVerifyUrl,
} from "./fetcher.mjs";
import {
  DEFAULT_DAILY_WEREAD_LIMIT,
  ERROR_KINDS,
  WeReadSession,
  abortableSleep,
  bizToWeReadBookId,
  classifyCdpOrNetworkError,
  extractWeReadIdentifiersFromText,
  getDailyWeReadQuota,
  isRetryableNetworkOrCdpError,
  loadSavedWeReadAccounts,
  parseWeReadArticlesResponse,
  politeDelayAbortable,
  readActiveWeReadBreaker,
  readPerAccountWeReadCooldowns,
  recordWeReadVerifyBreaker,
  releaseDailyWeReadQuota,
  reserveDailyWeReadQuota,
  saveWeReadAccount,
} from "./weread-cdp.mjs";
import { getMpAdminStatus, searchMpAdminAccountsByName } from "./mp-admin-cdp.mjs";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
export const DEFAULT_OUTPUT_DIR = path.resolve(__dirname, "..", "公众号清洗归档");

function classifyPublicHttpBlock(status, text, finalUrl = "") {
  if (isWechatVerifyUrl(finalUrl)) {
    return {
      blocked: true,
      kind: ERROR_KINDS.VERIFY_REQUIRED,
      reason: "verification_required",
      verifyRequired: true,
      rateLimited: false,
      message: "触发微信安全验证（跳转至验证页 secitptpage/verify），已按合规策略立即停止",
    };
  }
  const rawText = String(text || "");
  const trimmed = rawText.trim();
  const jsonCodes = [];
  const jsonMsgs = [];
  if (trimmed.startsWith("{")) {
    try {
      const parsed = JSON.parse(trimmed);
      const rawCodes = [
        parsed?.errCode,
        parsed?.errcode,
        parsed?.ret,
        parsed?.base_resp?.ret,
        parsed?.getalbum_resp?.base_resp?.ret,
        parsed?.data?.errCode,
        parsed?.data?.ret,
      ];
      for (const rawCode of rawCodes) {
        if (rawCode !== undefined && rawCode !== null && rawCode !== "" && Number.isFinite(Number(rawCode))) {
          jsonCodes.push(Number(rawCode));
        }
      }
      const rawMsgs = [
        parsed?.errMsg,
        parsed?.errmsg,
        parsed?.msg,
        parsed?.message,
        parsed?.base_resp?.err_msg,
        parsed?.base_resp?.errmsg,
        parsed?.getalbum_resp?.base_resp?.err_msg,
        parsed?.getalbum_resp?.base_resp?.errmsg,
      ];
      for (const m of rawMsgs) {
        if (typeof m === "string" && m.trim()) {
          jsonMsgs.push(m.trim());
        }
      }
    } catch {}
  }

  const soft = detectWeReadSoftError(rawText);
  const softJsonMsgs = jsonMsgs.map((m) => detectWeReadSoftError(m));
  const verifyJsonMsg = softJsonMsgs.find((s) => s.kind === "verify_required") || null;
  const rateJsonMsg = softJsonMsgs.find((s) => s.kind === "rate_limit") || null;
  const firstNonOkMsg = jsonMsgs.find((m) => !/^(ok|success)$/i.test(m)) || jsonMsgs[0] || "";
  const verifyMatchedText = jsonMsgs.find((m) => /verify|needverify|环境异常|完成验证|去验证/i.test(m)) || "";
  const rateMatchedText = jsonMsgs.find((m) => /操作频繁|请求过于频繁|访问过于频繁|freq|rate_limit/i.test(m)) || "";
  const blk = detectWechatBlockOrUnavailable(rawText);
  if (
    jsonCodes.includes(-2041) ||
    soft.kind === "verify_required" ||
    Boolean(verifyJsonMsg) ||
    Boolean(verifyMatchedText) ||
    (blk.blocked && blk.reason === "verification_required")
  ) {
    return {
      blocked: true,
      kind: ERROR_KINDS.VERIFY_REQUIRED,
      reason: "verification_required",
      verifyRequired: true,
      rateLimited: false,
      message:
        verifyJsonMsg?.message ||
        verifyMatchedText ||
        firstNonOkMsg ||
        soft.message ||
        blk.message ||
        "触发微信安全验证（环境异常/人机验证），已按合规策略立即停止",
    };
  }
  if (
    Number(status) === 429 ||
    jsonCodes.some((c) => c === -2013 || c === 200013 || c === 429) ||
    soft.kind === "rate_limit" ||
    Boolean(rateJsonMsg) ||
    Boolean(rateMatchedText)
  ) {
    return {
      blocked: true,
      kind: ERROR_KINDS.RATE_LIMIT,
      reason: "rate_limited",
      verifyRequired: false,
      rateLimited: true,
      message:
        rateJsonMsg?.message ||
        rateMatchedText ||
        firstNonOkMsg ||
        soft.message ||
        `触发请求限流 (HTTP ${status || 429})，已安全停止`,
    };
  }
  if (soft.kind === "deleted" || (blk.blocked && blk.reason === "article_deleted")) {
    return {
      blocked: true,
      kind: null,
      reason: "article_deleted",
      verifyRequired: false,
      rateLimited: false,
      message: soft.message || blk.message || "该文章已被删除或无法公开访问",
    };
  }
  return { blocked: false, kind: null, reason: "", verifyRequired: false, rateLimited: false, message: "" };
}

async function processHtmlString(
  html,
  {
    sourceUrl = "",
    fileName = "",
    accountHint = "",
    store,
    outputDir,
    downloadImages = false,
    force = false,
    extraTags = [],
    includeDatePrefix = true,
    includeYaml = true,
    saveMd = true,
    saveHtml = false,
    saveJson = false,
    onlyOriginal = false,
    minWords = 0,
    dateFrom = "",
    dateTo = "",
    signal = null,
  }
) {
  const pubBlock = classifyPublicHttpBlock(200, html, sourceUrl);
  if (pubBlock.blocked) {
    return {
      status: "blocked",
      reason: pubBlock.reason,
      ...(pubBlock.verifyRequired ? { verifyRequired: true } : {}),
      ...(pubBlock.rateLimited ? { rateLimited: true } : {}),
      ...(pubBlock.kind ? { errorKind: pubBlock.kind } : {}),
      message: pubBlock.message,
      sourceUrl,
    };
  }
  const check = detectWechatBlockOrUnavailable(html);
  if (check.blocked) {
    return {
      status: "blocked",
      reason: check.reason,
      ...(check.reason === "verification_required"
        ? { verifyRequired: true, errorKind: ERROR_KINDS.VERIFY_REQUIRED }
        : {}),
      message: check.message,
      sourceUrl,
    };
  }

  const meta = extractWechatMetadata(html, { sourceUrl, fileName });
  if (!meta.account && accountHint) meta.account = accountHint;

  if (dateFrom && meta.date && meta.date < dateFrom) {
    return { status: "filtered_out", reason: `date_before_${dateFrom}`, meta, sourceUrl: meta.sourceUrl || sourceUrl };
  }
  if (dateTo && meta.date && meta.date > dateTo) {
    return { status: "filtered_out", reason: `date_after_${dateTo}`, meta, sourceUrl: meta.sourceUrl || sourceUrl };
  }
  if (onlyOriginal && !meta.isOriginal) {
    return { status: "filtered_out", reason: "not_original", meta, sourceUrl: meta.sourceUrl || sourceUrl };
  }

  const bodyHtml = extractWechatBodyHtml(html);

  let imageUrlMap = null;
  if (downloadImages) {
    const imgUrls = extractImageUrlsFromHtml(bodyHtml);
    if (imgUrls.length > 0) {
      const accountDir = path.join(outputDir, sanitizeFilename(meta.account || "未知公众号", 50));
      const slug = `${meta.date || "0000-00-00"}_${sanitizeFilename(meta.title || "article", 50)}`;
      const assetsDir = path.join(accountDir, "assets", slug);
      imageUrlMap = await downloadImagesLocally(imgUrls, {
        assetsDir,
        relativeBaseDir: accountDir,
        signal,
      });
      if (signal?.aborted || imageUrlMap?.aborted) {
        return {
          status: "aborted",
          reason: "aborted",
          aborted: true,
          errorKind: ERROR_KINDS.ABORTED,
          message: "用户手动中止任务",
          sourceUrl: meta.sourceUrl || sourceUrl,
        };
      }
      if (imageUrlMap?.verifyRequired || imageUrlMap?.rateLimited) {
        return {
          status: "blocked",
          reason: imageUrlMap.verifyRequired ? "verification_required" : "rate_limited",
          ...(imageUrlMap.verifyRequired ? { verifyRequired: true } : {}),
          ...(imageUrlMap.rateLimited ? { rateLimited: true } : {}),
          errorKind:
            imageUrlMap.errorKind || (imageUrlMap.verifyRequired ? ERROR_KINDS.VERIFY_REQUIRED : ERROR_KINDS.RATE_LIMIT),
          message:
            imageUrlMap.stoppedReason ||
            (imageUrlMap.verifyRequired ? "图片下载触发安全验证（环境异常）" : "图片下载触发请求限流 (429)"),
          sourceUrl: meta.sourceUrl || sourceUrl,
        };
      }
    }
  }

  const body = htmlFragmentToMarkdown(bodyHtml, { imageUrlMap });
  if (!body || body.trim().length === 0) {
    return {
      status: "error",
      reason: "empty_body",
      message: "正文提取为空",
      sourceUrl: meta.sourceUrl || sourceUrl,
    };
  }

  const wordCount = body.replace(/\s+/g, "").length;
  if (minWords > 0 && wordCount < minWords) {
    return {
      status: "filtered_out",
      reason: `word_count_${wordCount}_lt_${minWords}`,
      meta,
      wordCount,
      sourceUrl: meta.sourceUrl || sourceUrl,
    };
  }

  const saved = await store.saveArticle({
    meta,
    body,
    bodyHtml,
    force,
    extraTags,
    includeDatePrefix,
    includeYaml,
    saveMd,
    saveHtml,
    saveJson,
  });
  return {
    ...saved,
    meta,
    wordCount,
  };
}

export async function fetchSingleArticle(
  url,
  {
    outputDir = DEFAULT_OUTPUT_DIR,
    downloadImages = false,
    force = false,
    extraTags = [],
    dateFrom = "",
    dateTo = "",
    includeDatePrefix = true,
    includeYaml = true,
    saveMd = true,
    saveHtml = false,
    saveJson = false,
    onlyOriginal = false,
    minWords = 0,
    store = null,
    autoFlush = true,
    signal = null,
  } = {}
) {
  const activeStore = store || new ArticleIndexStore(outputDir);
  if (!store) await activeStore.load();

  let fetched;
  try {
    fetched = await fetchTextWithRetry(url, { signal });
  } catch (err) {
    if (err?.verifyRequired || err?.errorKind === ERROR_KINDS.VERIFY_REQUIRED) {
      return {
        status: "blocked",
        reason: "verification_required",
        verifyRequired: true,
        errorKind: ERROR_KINDS.VERIFY_REQUIRED,
        httpStatus: err?.status || 0,
        message: err?.message || "触发微信安全验证（环境异常）",
        sourceUrl: url,
      };
    }
    if (err?.status === 429 || err?.rateLimited || err?.errorKind === ERROR_KINDS.RATE_LIMIT) {
      return {
        status: "blocked",
        reason: "rate_limited",
        rateLimited: true,
        errorKind: ERROR_KINDS.RATE_LIMIT,
        httpStatus: 429,
        message: err?.message || "触发请求限流 (HTTP 429)",
        sourceUrl: url,
      };
    }
    throw err;
  }
  const { status, finalUrl, text } = fetched;
  const urlPubBlock = classifyPublicHttpBlock(status, text, finalUrl || url);
  if (urlPubBlock.blocked && (urlPubBlock.verifyRequired || urlPubBlock.rateLimited)) {
    return {
      status: "blocked",
      reason: urlPubBlock.reason,
      verifyRequired: urlPubBlock.verifyRequired,
      rateLimited: urlPubBlock.rateLimited,
      errorKind: urlPubBlock.kind,
      httpStatus: status,
      message: urlPubBlock.message,
      sourceUrl: finalUrl || url,
    };
  }
  if (status !== 200) {
    return { status: "error", reason: `http_${status}`, message: `HTTP 状态码 ${status}`, sourceUrl: url };
  }

  const result = await processHtmlString(text, {
    sourceUrl: finalUrl || url,
    store: activeStore,
    outputDir: activeStore.outputDir,
    downloadImages,
    force,
    extraTags,
    includeDatePrefix,
    includeYaml,
    saveMd,
    saveHtml,
    saveJson,
    onlyOriginal,
    minWords,
    dateFrom,
    dateTo,
    signal,
  });

  if (autoFlush && (result.status === "saved" || result.status === "updated")) {
    await activeStore.flush();
  }
  return result;
}

export async function fetchAlbum(
  albumUrl,
  {
    outputDir = DEFAULT_OUTPUT_DIR,
    maxArticles = 200,
    delayMs = 1500,
    dateFrom = "",
    dateTo = "",
    downloadImages = false,
    force = false,
    extraTags = [],
    includeDatePrefix = true,
    includeYaml = true,
    saveMd = true,
    saveHtml = false,
    saveJson = false,
    onlyOriginal = false,
    minWords = 0,
    signal = null,
    onProgress = null,
  } = {}
) {
  const album = await fetchPublicAlbumArticles(albumUrl, {
    maxArticles,
    delayMs: Math.min(delayMs, 1500),
    dateFrom,
    dateTo,
    signal,
    onPage: ({ page, discovered, albumTitle }) => {
      if (onProgress) {
        onProgress({
          phase: "album",
          page,
          discovered,
          albumTitle,
          message: `合集${albumTitle ? `「${albumTitle}」` : ""}第 ${page} 页解析完成，已发现 ${discovered} 篇`,
        });
      }
    },
  });

  const urls = album.articles.map((a) => a.url);
  const batchResult = await batchFetchInputs(urls, {
    outputDir,
    delayMs,
    dateFrom,
    dateTo,
    maxArticles,
    downloadImages,
    force,
    extraTags,
    includeDatePrefix,
    includeYaml,
    saveMd,
    saveHtml,
    saveJson,
    onlyOriginal,
    minWords,
    signal,
    onProgress,
  });

  return {
    albumId: album.albumId,
    biz: album.biz,
    discovered: album.articles.length,
    ...batchResult,
  };
}

export async function inspectInputs(
  inputs,
  {
    maxArticles = 200,
    dateFrom = "",
    dateTo = "",
    delayMs = 2000,
    discoverRelated = true,
    signal = null,
    onProgress = null,
  } = {}
) {
  const list = Array.isArray(inputs) ? inputs : [inputs];
  const seedArticleUrls = [];
  const albumQueue = [];
  const seenArticleKeys = new Set();
  const seenAlbumIds = new Set();

  const discoveredItems = [];
  const discoveredAlbums = [];
  const discoveredRelatedLinks = [];
  let stoppedEarly = false;
  let stopReason = "";

  const addArticleItem = (rawUrl, { title = "", date = "", source = "input" } = {}) => {
    const id = parseWechatUrlIdentity(rawUrl);
    if (!id.fetchUrl) return false;
    const key = id.articleKey || id.fetchUrl;
    if (seenArticleKeys.has(key) || seenArticleKeys.has(id.fetchUrl)) return false;
    seenArticleKeys.add(key);
    seenArticleKeys.add(id.fetchUrl);
    discoveredItems.push({ url: id.fetchUrl, title, date, source });
    return true;
  };

  const addAlbumUrl = (rawUrl, title = "") => {
    try {
      const u = new URL(String(rawUrl).replace(/&amp;/g, "&"));
      const aid = u.searchParams.get("album_id");
      if (aid && seenAlbumIds.has(aid)) return false;
      if (aid) seenAlbumIds.add(aid);
    } catch {}
    albumQueue.push({ url: rawUrl, title });
    return true;
  };

  for (const item of list) {
    const extracted = await extractUrlsFromInput(item);
    for (const u of extracted.articleUrls) {
      if (addArticleItem(u, { source: "input" })) {
        seedArticleUrls.push(u);
      }
    }
    for (const au of extracted.albumUrls) {
      addAlbumUrl(au);
    }
  }

  // Auto-discover public album tags & in-article recommended links from seed single articles
  if (discoverRelated && seedArticleUrls.length > 0 && seedArticleUrls.length <= 20) {
    for (let i = 0; i < seedArticleUrls.length; i++) {
      if (signal?.aborted) {
        stoppedEarly = true;
        stopReason = "用户手动中止解析";
        break;
      }
      if (i > 0) {
        await politeDelayAbortable(delayMs, signal);
        if (signal?.aborted) {
          stoppedEarly = true;
          stopReason = "用户手动中止解析";
          break;
        }
      }
      const url = seedArticleUrls[i];
      if (onProgress) {
        onProgress({ phase: "discover", message: `正在检测单篇文章的公开合集标签与文内推荐链接 (${i + 1}/${seedArticleUrls.length})...` });
      }
      try {
        const { status, finalUrl, text } = await fetchTextWithRetry(url, { signal });
        const pubBlock = classifyPublicHttpBlock(status, text, finalUrl || url);
        if (pubBlock.blocked) {
          if (pubBlock.verifyRequired || pubBlock.rateLimited) {
            stoppedEarly = true;
            stopReason = pubBlock.message;
            break;
          }
          continue;
        }
        if (status !== 200) continue;
        const check = detectWechatBlockOrUnavailable(text);
        if (check.blocked) {
          if (check.reason === "verification_required") {
            stoppedEarly = true;
            stopReason = check.message;
            break;
          }
          continue;
        }
        const meta = extractWechatMetadata(text, { sourceUrl: finalUrl || url });
        // Backfill title/date on the seed item
        const seedItem = discoveredItems.find((x) => x.url === parseWechatUrlIdentity(url).fetchUrl);
        if (seedItem) {
          if (meta.title) seedItem.title = meta.title;
          if (meta.date) seedItem.date = meta.date;
        }

        const rel = extractRelatedLinksAndAlbums(text, { currentUrl: finalUrl || url, biz: meta.biz });
        for (const alb of rel.albums) {
          if (addAlbumUrl(alb.url, alb.title)) {
            if (onProgress) {
              onProgress({ phase: "discover", message: `发现公开合集标签：#${alb.title} (${alb.albumId})` });
            }
          }
        }
        for (const link of rel.relatedArticles) {
          if (addArticleItem(link.url, { title: link.title, source: "in_article_related" })) {
            discoveredRelatedLinks.push(link);
          }
        }
        if (onProgress && (rel.albums.length > 0 || rel.relatedArticles.length > 0)) {
          onProgress({
            phase: "discover",
            message: `《${meta.title || "当前文章"}》探测到 ${rel.albums.length} 个公开合集、${rel.relatedArticles.length} 条文内关联推荐链接`,
          });
        }
      } catch (err) {
        if (signal?.aborted || err?.errorKind === ERROR_KINDS.ABORTED) {
          stoppedEarly = true;
          stopReason = "用户手动中止解析";
          break;
        }
        if (
          err?.errorKind === ERROR_KINDS.RATE_LIMIT ||
          err?.errorKind === ERROR_KINDS.VERIFY_REQUIRED ||
          err?.status === 429 ||
          err?.verifyRequired ||
          err?.rateLimited
        ) {
          stoppedEarly = true;
          stopReason = err?.message || "触发请求限流或安全校验";
          break;
        }
        if (onProgress) onProgress({ phase: "discover", message: `探测单篇链接失败：${err?.message || err}` });
      }
    }
  }

  // Expand all direct + auto-discovered public albums respecting user's delayMs
  for (let i = 0; i < albumQueue.length; i++) {
    if (signal?.aborted || stoppedEarly) break;
    if (i > 0 || (discoverRelated && seedArticleUrls.length > 0)) {
      await politeDelayAbortable(delayMs, signal);
      if (signal?.aborted) {
        stoppedEarly = true;
        stopReason = "用户手动中止解析";
        break;
      }
    }
    const { url: au, title: hintTitle } = albumQueue[i];
    if (onProgress) onProgress({ phase: "album", message: `正在按 ${Math.round(delayMs / 1000)} 秒间隔解析公开合集：${hintTitle || au}` });
    try {
      const album = await fetchPublicAlbumArticles(au, {
        maxArticles,
        delayMs,
        dateFrom,
        dateTo,
        signal,
        onPage: ({ page, discovered, albumTitle }) => {
          if (onProgress) {
            onProgress({
              phase: "album",
              message: `合集${albumTitle ? `「${albumTitle}」` : ""}第 ${page} 页解析完成，累计发现 ${discovered} 篇`,
            });
          }
        },
      });
      discoveredAlbums.push({
        albumUrl: au,
        albumId: album.albumId,
        biz: album.biz,
        title: album.albumTitle || hintTitle || `合集 ${album.albumId}`,
        count: album.articles.length,
      });
      for (const a of album.articles) {
        addArticleItem(a.url, { title: a.title, date: a.date, source: `album:${album.albumId}` });
      }
      if (album.aborted || signal?.aborted) {
        stoppedEarly = true;
        stopReason = "用户手动中止解析";
        break;
      }
    } catch (err) {
      stoppedEarly = true;
      stopReason = signal?.aborted || err?.errorKind === ERROR_KINDS.ABORTED
        ? "用户手动中止解析"
        : err?.message || "公开合集解析中断";
      if (onProgress) onProgress({ phase: "album", message: `⚠️ ${stopReason}` });
      break;
    }
  }

  const sliced = discoveredItems.slice(0, Math.max(1, maxArticles));
  return {
    articleCount: sliced.length,
    albumCount: discoveredAlbums.length,
    relatedLinkCount: discoveredRelatedLinks.length,
    albums: discoveredAlbums,
    relatedLinks: discoveredRelatedLinks,
    articles: sliced,
    urls: sliced.map((x) => x.url),
    stoppedEarly,
    stopReason,
  };
}

export async function batchFetchInputs(
  inputs,
  {
    outputDir = DEFAULT_OUTPUT_DIR,
    delayMs = 2000,
    dateFrom = "",
    dateTo = "",
    maxArticles = 200,
    downloadImages = false,
    force = false,
    extraTags = [],
    includeDatePrefix = true,
    includeYaml = true,
    saveMd = true,
    saveHtml = false,
    saveJson = false,
    onlyOriginal = false,
    minWords = 0,
    discoverRelated = false,
    signal = null,
    onProgress = null,
  } = {}
) {
  const list = Array.isArray(inputs) ? inputs : [inputs];
  const queue = [];
  const albumUrls = [];
  const seenKeys = new Set();
  const seenAlbums = new Set();

  const enqueueArticle = (rawUrl, { isSeed = false } = {}) => {
    const id = parseWechatUrlIdentity(rawUrl);
    if (!id.fetchUrl) return false;
    const key = id.articleKey || id.fetchUrl;
    if (seenKeys.has(key) || seenKeys.has(id.fetchUrl)) return false;
    if (queue.length >= Math.max(1, maxArticles)) return false;
    seenKeys.add(key);
    seenKeys.add(id.fetchUrl);
    queue.push({ url: id.fetchUrl, isSeed });
    return true;
  };

  const enqueueAlbum = (rawUrl) => {
    try {
      const u = new URL(String(rawUrl).replace(/&amp;/g, "&"));
      const aid = u.searchParams.get("album_id");
      if (aid && seenAlbums.has(aid)) return false;
      if (aid) seenAlbums.add(aid);
    } catch {}
    albumUrls.push(rawUrl);
    return true;
  };

  for (const item of list) {
    const extracted = await extractUrlsFromInput(item);
    for (const u of extracted.articleUrls) enqueueArticle(u, { isSeed: true });
    for (const au of extracted.albumUrls) enqueueAlbum(au);
  }

  let didAlbumFetch = false;
  let preStoppedEarly = false;
  let preStopReason = "";
  let preVerifyRequired = false;
  let preRateLimited = false;
  let preStopErrorKind = null;
  for (const au of albumUrls) {
    if (signal?.aborted) {
      preStoppedEarly = true;
      preStopReason = "用户手动中止任务";
      preStopErrorKind = ERROR_KINDS.ABORTED;
      break;
    }
    didAlbumFetch = true;
    if (onProgress) onProgress({ phase: "album", message: `正在按 ${Math.max(0, delayMs / 1000)} 秒间隔解析公开合集：${au}` });
    try {
      const album = await fetchPublicAlbumArticles(au, {
        maxArticles,
        delayMs,
        dateFrom,
        dateTo,
        signal,
        onPage: ({ page, discovered, albumTitle }) => {
          if (onProgress) {
            onProgress({
              phase: "album",
              message: `合集${albumTitle ? `「${albumTitle}」` : ""}第 ${page} 页，已发现 ${discovered} 篇`,
            });
          }
        },
      });
      if (onProgress) onProgress({ phase: "album", message: `合集解析完成，发现 ${album.articles.length} 篇公开文章` });
      for (const a of album.articles) {
        enqueueArticle(a.url, { isSeed: false });
      }
      if (album.aborted || signal?.aborted) {
        preStoppedEarly = true;
        preStopReason = "用户手动中止任务";
        preStopErrorKind = ERROR_KINDS.ABORTED;
        break;
      }
    } catch (err) {
      preStoppedEarly = true;
      if (err?.verifyRequired || err?.errorKind === ERROR_KINDS.VERIFY_REQUIRED) {
        preVerifyRequired = true;
        preStopErrorKind = ERROR_KINDS.VERIFY_REQUIRED;
      } else if (err?.rateLimited || err?.status === 429 || err?.errorKind === ERROR_KINDS.RATE_LIMIT) {
        preRateLimited = true;
        preStopErrorKind = ERROR_KINDS.RATE_LIMIT;
      } else if (signal?.aborted || err?.errorKind === ERROR_KINDS.ABORTED) {
        preStopErrorKind = ERROR_KINDS.ABORTED;
      }
      preStopReason = signal?.aborted || err?.errorKind === ERROR_KINDS.ABORTED
        ? "用户手动中止任务"
        : err?.message || "公开合集解析中断";
      if (onProgress) onProgress({ phase: "album", message: `⚠️ ${preStopReason}` });
      break;
    }
  }

  const store = new ArticleIndexStore(outputDir);
  await store.load();

  const summary = {
    outputDir: store.outputDir,
    indexFile: store.indexMdPath,
    totalInputs: queue.length,
    discoveredAlbums: [],
    discoveredRelatedCount: 0,
    saved: 0,
    updated: 0,
    skipped: 0,
    filteredOut: 0,
    errors: 0,
    verifyRequired: preVerifyRequired,
    rateLimited: preRateLimited,
    stopErrorKind: preStopErrorKind,
    stoppedEarly: preStoppedEarly,
    stopReason: preStopReason,
    items: [],
  };

  let fetchedNetworkCount = 0;

  try {
    for (let i = 0; i < queue.length; i++) {
      if (summary.stoppedEarly) break;
      if (signal?.aborted) {
        summary.stoppedEarly = true;
        summary.stopReason = "用户手动中止任务";
        break;
      }

      const { url, isSeed } = queue[i];
      if (!force && !(discoverRelated && isSeed)) {
        const uid = parseWechatUrlIdentity(url);
        const preDup = store.findDuplicate({
          meta: {
            sourceUrl: uid.fetchUrl || url,
            articleKey: uid.articleKey || "",
            account: "",
            date: "",
            title: "",
          },
          contentHash: "",
        });
        if (preDup.duplicate) {
          summary.skipped++;
          summary.items.push({
            url,
            status: "skipped",
            title: preDup.existing.title,
            date: preDup.existing.date,
            reason: `duplicate:${preDup.reason}`,
            relativePath: preDup.existing.relative_path,
          });
          if (onProgress) {
            onProgress({
              index: i + 1,
              total: queue.length,
              url,
              status: "skipped",
              title: preDup.existing.title,
              reason: `duplicate:${preDup.reason}`,
            });
          }
          continue;
        }

        const knownEmpty = store.findKnownEmpty({
          sourceUrl: uid.fetchUrl || url,
          articleKey: uid.articleKey || "",
        });
        if (knownEmpty.knownEmpty) {
          summary.skipped++;
          summary.items.push({
            url,
            status: "skipped",
            title: knownEmpty.entry?.title || "",
            date: knownEmpty.entry?.date || "",
            reason: `known_empty:${knownEmpty.reason}`,
          });
          if (onProgress) {
            onProgress({
              index: i + 1,
              total: queue.length,
              url,
              status: "skipped",
              title: knownEmpty.entry?.title || url,
              reason: `known_empty:${knownEmpty.reason}`,
            });
          }
          continue;
        }
      }

      // Always wait full polite delay after album pagination OR between network fetches
      if (fetchedNetworkCount > 0 || didAlbumFetch) {
        await politeDelayAbortable(delayMs, signal);
      }
      if (signal?.aborted) {
        summary.stoppedEarly = true;
        summary.stopReason = "用户手动中止任务";
        break;
      }

      fetchedNetworkCount++;
      try {
        const { status, finalUrl, text } = await fetchTextWithRetry(url, { signal });
        const urlPubBlock = classifyPublicHttpBlock(status, text, finalUrl || url);
        if (urlPubBlock.blocked && (urlPubBlock.verifyRequired || urlPubBlock.rateLimited)) {
          summary.stoppedEarly = true;
          summary.stopReason = urlPubBlock.message;
          summary.stopErrorKind = urlPubBlock.kind;
          if (urlPubBlock.verifyRequired) summary.verifyRequired = true;
          if (urlPubBlock.rateLimited) summary.rateLimited = true;
          summary.errors++;
          summary.items.push({ url, status: "blocked", reason: urlPubBlock.reason, message: urlPubBlock.message });
          if (onProgress) {
            onProgress({ index: i + 1, total: queue.length, url, status: "blocked", message: urlPubBlock.message });
          }
          break;
        }
        if (status !== 200) {
          summary.errors++;
          summary.items.push({ url, status: "error", reason: `http_${status}` });
          if (onProgress) onProgress({ index: i + 1, total: queue.length, url, status: "error", reason: `http_${status}` });
          continue;
        }

        const res = await processHtmlString(text, {
          sourceUrl: finalUrl || url,
          store,
          outputDir: store.outputDir,
          downloadImages,
          force,
          extraTags,
          includeDatePrefix,
          includeYaml,
          saveMd,
          saveHtml,
          saveJson,
          onlyOriginal,
          minWords,
          dateFrom,
          dateTo,
          signal,
        });

        if (res.status === "aborted" || res.aborted || signal?.aborted) {
          summary.stoppedEarly = true;
          summary.stopErrorKind = ERROR_KINDS.ABORTED;
          summary.stopReason = res.message || "用户手动中止任务";
          summary.items.push({ url, status: "aborted", reason: "aborted", message: summary.stopReason });
          if (onProgress) onProgress({ index: i + 1, total: queue.length, url, status: "aborted", message: summary.stopReason });
          break;
        }

        if (res.status === "blocked" && (res.reason === "verification_required" || res.reason === "rate_limited")) {
          summary.stoppedEarly = true;
          summary.stopReason = res.message;
          if (res.verifyRequired || res.reason === "verification_required") {
            summary.verifyRequired = true;
            summary.stopErrorKind = ERROR_KINDS.VERIFY_REQUIRED;
          } else {
            summary.rateLimited = true;
            summary.stopErrorKind = ERROR_KINDS.RATE_LIMIT;
          }
          summary.errors++;
          summary.items.push({ url, status: "blocked", reason: res.reason, message: res.message });
          if (onProgress) onProgress({ index: i + 1, total: queue.length, url, status: "blocked", message: res.message });
          break;
        }

        if (
          (res.status === "blocked" && res.reason === "article_deleted") ||
          (res.status === "error" && res.reason === "empty_body")
        ) {
          const uid = parseWechatUrlIdentity(url);
          store.recordKnownEmpty({
            sourceUrl: uid.fetchUrl || url,
            articleKey: uid.articleKey || "",
            account: res.meta?.account || "",
            date: res.meta?.date || "",
            title: res.meta?.title || "",
            reason: res.reason,
            message: res.message || "",
          });
        }

        if (res.status === "saved") summary.saved++;
        else if (res.status === "updated") summary.updated++;
        else if (res.status === "skipped") summary.skipped++;
        else if (res.status === "filtered_out") summary.filteredOut++;
        else summary.errors++;

        summary.items.push({
          url,
          status: res.status,
          title: res.meta?.title || "",
          account: res.meta?.account || "",
          date: res.meta?.date || "",
          relativePath: res.relativePath || "",
          reason: res.reason || "",
          message: res.message || "",
        });
        if (onProgress) {
          onProgress({
            index: i + 1,
            total: queue.length,
            url,
            status: res.status,
            title: res.meta?.title || "",
            date: res.meta?.date || "",
            reason: res.reason || "",
            message: res.message || "",
          });
        }

        if ((summary.saved + summary.updated) > 0 && (summary.saved + summary.updated) % 10 === 0) {
          await store.flush();
        }

        // If discoverRelated is enabled on a seed article, auto-extract its public albums & in-article links!
        if (discoverRelated && isSeed && res.status !== "blocked" && res.status !== "error") {
          const rel = extractRelatedLinksAndAlbums(text, {
            currentUrl: finalUrl || url,
            biz: res.meta?.biz || "",
          });

          let newlyQueued = 0;
          for (const link of rel.relatedArticles) {
            if (enqueueArticle(link.url, { isSeed: false })) {
              newlyQueued++;
              summary.discoveredRelatedCount++;
            }
          }
          if (newlyQueued > 0 && onProgress) {
            onProgress({
              phase: "discover",
              message: `从《${res.meta?.title || "当前文章"}》文内提取到 ${newlyQueued} 条「往期推荐/关联文章」链接，已自动加入队列`,
            });
          }

          for (const alb of rel.albums) {
            if (!enqueueAlbum(alb.url)) continue;
            summary.discoveredAlbums.push(alb);
            if (onProgress) {
              onProgress({
                phase: "discover",
                message: `发现公开合集标签「#${alb.title}」，正在按间隔展开合集文章...`,
              });
            }
            await politeDelayAbortable(delayMs, signal);
            if (signal?.aborted) {
              summary.stoppedEarly = true;
              summary.stopReason = "用户手动中止任务";
              break;
            }
            const expanded = await fetchPublicAlbumArticles(alb.url, {
              maxArticles: Math.max(1, maxArticles - queue.length),
              delayMs,
              dateFrom,
              dateTo,
              signal,
            });
            let addedFromAlbum = 0;
            for (const a of expanded.articles) {
              if (enqueueArticle(a.url, { isSeed: false })) addedFromAlbum++;
            }
            if (onProgress) {
              onProgress({
                phase: "discover",
                message: `合集「#${alb.title}」展开完成，新增 ${addedFromAlbum} 篇待抓取文章（当前总队列 ${queue.length} 篇）`,
              });
            }
            if (expanded.aborted || signal?.aborted) {
              summary.stoppedEarly = true;
              summary.stopReason = "用户手动中止任务";
              break;
            }
          }
          summary.totalInputs = queue.length;
          if (summary.stoppedEarly) break;
        }
      } catch (err) {
        if (signal?.aborted || err?.errorKind === ERROR_KINDS.ABORTED) {
          summary.stoppedEarly = true;
          summary.stopReason = "用户手动中止任务";
          break;
        }
        const msg = String(err?.message || err);
        if (
          err?.errorKind === ERROR_KINDS.RATE_LIMIT ||
          err?.errorKind === ERROR_KINDS.VERIFY_REQUIRED ||
          err?.status === 429 ||
          err?.verifyRequired ||
          err?.rateLimited
        ) {
          summary.errors++;
          const isVerify = Boolean(err?.verifyRequired || err?.errorKind === ERROR_KINDS.VERIFY_REQUIRED);
          const reason = isVerify ? "verification_required" : "rate_limited";
          if (isVerify) {
            summary.verifyRequired = true;
            summary.stopErrorKind = ERROR_KINDS.VERIFY_REQUIRED;
          } else {
            summary.rateLimited = true;
            summary.stopErrorKind = ERROR_KINDS.RATE_LIMIT;
          }
          summary.stoppedEarly = true;
          summary.stopReason = msg;
          summary.items.push({ url, status: "blocked", reason, message: msg });
          if (onProgress) onProgress({ index: i + 1, total: queue.length, url, status: "blocked", message: msg });
          break;
        }
        summary.errors++;
        summary.items.push({ url, status: "error", message: msg });
        if (onProgress) onProgress({ index: i + 1, total: queue.length, url, status: "error", message: msg });
      }
    }
  } finally {
    summary.totalInputs = queue.length;
    await store.flush();
  }
  return summary;
}

async function walkFiles(dir) {
  const out = [];
  const entries = await fs.readdir(dir, { withFileTypes: true });
  for (const e of entries) {
    const full = path.join(dir, e.name);
    if (e.isDirectory()) {
      if (e.name === "assets" || e.name === "图片" || e.name === "封面" || e.name === "node_modules") continue;
      out.push(...(await walkFiles(full)));
    } else if (e.isFile()) {
      out.push(full);
    }
  }
  return out;
}

export async function cleanLocalDirectory(
  inputDir,
  {
    outputDir = DEFAULT_OUTPUT_DIR,
    dateFrom = "",
    dateTo = "",
    force = false,
    extraTags = [],
    accountHint = "",
    includeDatePrefix = true,
    includeYaml = true,
    saveMd = true,
    saveHtml = false,
    saveJson = false,
    onlyOriginal = false,
    minWords = 0,
    signal = null,
    onProgress = null,
  } = {}
) {
  const absInput = path.resolve(inputDir);
  const allFiles = await walkFiles(absInput);

  const stemMap = new Map();
  for (const f of allFiles) {
    const ext = path.extname(f).toLowerCase();
    if (![".html", ".htm", ".md"].includes(ext)) continue;
    if (path.basename(f) === "00_文章索引.md") continue;
    const key = path.join(path.dirname(f), path.basename(f, ext));
    const existing = stemMap.get(key);
    if (!existing) {
      stemMap.set(key, { file: f, kind: ext === ".md" ? "md" : "html" });
    } else if (existing.kind === "md" && ext !== ".md") {
      stemMap.set(key, { file: f, kind: "html" });
    }
  }

  const store = new ArticleIndexStore(outputDir);
  await store.load();

  const entries = [...stemMap.values()];
  const summary = {
    inputDir: absInput,
    outputDir: store.outputDir,
    indexFile: store.indexMdPath,
    scanned: entries.length,
    saved: 0,
    updated: 0,
    skipped: 0,
    filteredOut: 0,
    errors: 0,
    stoppedEarly: false,
    stopReason: "",
    items: [],
  };

  for (let i = 0; i < entries.length; i++) {
    if (signal?.aborted) {
      summary.stoppedEarly = true;
      summary.stopReason = "用户手动中止任务";
      break;
    }

    const { file, kind } = entries[i];
    const parentName = path.basename(path.dirname(file));
    const genericNames = new Set(["下载", "download", "downloads", "export", "exports", "html", "md"]);
    const inferredAccount = accountHint || (genericNames.has(parentName.toLowerCase()) ? "" : parentName);
    const fileName = path.basename(file);

    try {
      const raw = await fs.readFile(file, "utf8");
      let meta;
      let body;
      let bodyHtml = "";

      if (kind === "html") {
        meta = extractWechatMetadata(raw, { fileName });
        if (!meta.account && inferredAccount) meta.account = inferredAccount;
        bodyHtml = extractWechatBodyHtml(raw);
        body = htmlFragmentToMarkdown(bodyHtml);
      } else {
        const parsed = parseDirtyMarkdownFile(raw, { fileName, accountHint: inferredAccount });
        meta = parsed.meta;
        body = parsed.body;
      }

      if ((dateFrom && meta.date && meta.date < dateFrom) || (dateTo && meta.date && meta.date > dateTo)) {
        summary.filteredOut++;
        if (onProgress) onProgress({ index: i + 1, total: entries.length, status: "filtered_out", title: meta.title, reason: "date_filter" });
        continue;
      }
      if (onlyOriginal && !meta.isOriginal) {
        summary.filteredOut++;
        if (onProgress) onProgress({ index: i + 1, total: entries.length, status: "filtered_out", title: meta.title, reason: "not_original" });
        continue;
      }

      if (!body || body.trim().length === 0) {
        summary.errors++;
        summary.items.push({ sourceFile: file, status: "error", reason: "empty_body" });
        continue;
      }

      const wordCount = body.replace(/\s+/g, "").length;
      if (minWords > 0 && wordCount < minWords) {
        summary.filteredOut++;
        if (onProgress) onProgress({ index: i + 1, total: entries.length, status: "filtered_out", title: meta.title, reason: `min_words` });
        continue;
      }

      const res = await store.saveArticle({
        meta,
        body,
        bodyHtml,
        force,
        extraTags,
        includeDatePrefix,
        includeYaml,
        saveMd,
        saveHtml,
        saveJson,
      });

      if (res.status === "saved") summary.saved++;
      else if (res.status === "updated") summary.updated++;
      else if (res.status === "skipped") summary.skipped++;

      summary.items.push({
        sourceFile: file,
        sourceKind: kind,
        status: res.status,
        title: meta.title,
        account: meta.account,
        date: meta.date,
        relativePath: res.relativePath,
        reason: res.reason || "",
      });
      if (onProgress) {
        onProgress({
          index: i + 1,
          total: entries.length,
          status: res.status,
          title: meta.title,
          date: meta.date,
          reason: res.reason || "",
        });
      }
    } catch (err) {
      summary.errors++;
      const msg = String(err?.message || err);
      summary.items.push({ sourceFile: file, status: "error", message: msg });
      if (onProgress) onProgress({ index: i + 1, total: entries.length, status: "error", title: fileName, message: msg });
    }
  }

  await store.flush();
  return summary;
}

export async function exportArticlesCsv({ outputDir = DEFAULT_OUTPUT_DIR } = {}) {
  const store = new ArticleIndexStore(outputDir);
  await store.load();
  await store.flush();
  return await store.exportCsv();
}

export async function exportArticlesJsonl({ outputDir = DEFAULT_OUTPUT_DIR } = {}) {
  const store = new ArticleIndexStore(outputDir);
  await store.load();
  return await store.exportJsonl();
}

export async function searchCleanedIndex({
  outputDir = DEFAULT_OUTPUT_DIR,
  account = "",
  keyword = "",
  dateFrom = "",
  dateTo = "",
  limit = 100,
} = {}) {
  const store = new ArticleIndexStore(outputDir);
  await store.load();
  const res = store.query({ account, keyword, dateFrom, dateTo, limit });
  return {
    outputDir: store.outputDir,
    indexFile: store.indexMdPath,
    ...res,
  };
}

/**
 * Resolve one or more WeRead bookIds (MP_WXS_<digits>) from user inputs:
 * - Direct MP_WXS_<digits>
 * - Any URL containing __biz=... (album, long article link, profile_ext)
 * - Short article link https://mp.weixin.qq.com/s/xxx (checks local index cache -> HTTP fetch -> temp browser tab)
 */
export async function resolveWeReadAccountsFromInputs(
  inputs,
  { outputDir = DEFAULT_OUTPUT_DIR, session = null, store = null, signal = null, saveAccounts = true, onProgress = null } = {}
) {
  const list = Array.isArray(inputs) ? inputs : [inputs];
  const combinedParts = [];
  for (const item of list) {
    const s = String(item || "").trim();
    if (!s) continue;
    if (!/^https?:\/\//i.test(s) && !/^MP_WXS_/i.test(s)) {
      try {
        const st = await fs.stat(s);
        if (st.isFile()) {
          combinedParts.push(await fs.readFile(s, "utf8"));
          continue;
        }
      } catch {}
    }
    combinedParts.push(s);
  }
  const combinedText = combinedParts.join("\n");
  const { bookIds, shortArticleUrls } = extractWeReadIdentifiersFromText(combinedText);

  const activeStore = store || new ArticleIndexStore(outputDir);
  if (!store) await activeStore.load();
  const savedAccounts = await loadSavedWeReadAccounts(activeStore.outputDir);

  const resolvedMap = new Map();
  const warnings = [];
  let verifyRequired = false;
  let rateLimited = false;
  let stopReason = "";

  for (const b of bookIds) {
    const known = savedAccounts.find((a) => a.bookId === b.bookId);
    resolvedMap.set(b.bookId, {
      bookId: b.bookId,
      biz: b.biz,
      numericId: b.numericId,
      accountName: known?.accountName || "",
      sampleUrl: b.sampleUrl || known?.sampleUrl || "",
      source: b.source,
    });
  }

  for (const shortUrl of shortArticleUrls) {
    if (signal?.aborted) break;
    const uid = parseWechatUrlIdentity(shortUrl);
    // 1. Check archived index.json cache first (0 network requests!)
    const cachedArt = activeStore.data.articles.find(
      (a) =>
        a.biz &&
        ((uid.articleKey && a.article_key === uid.articleKey) ||
          (uid.canonicalUrl && a.source_url === uid.canonicalUrl) ||
          a.source_url === shortUrl)
    );
    if (cachedArt) {
      const conv = bizToWeReadBookId(cachedArt.biz);
      if (conv.bookId) {
        if (!resolvedMap.has(conv.bookId)) {
          resolvedMap.set(conv.bookId, {
            ...conv,
            accountName: cachedArt.account || "",
            sampleUrl: shortUrl,
            source: "local_index_cache",
          });
          if (onProgress) {
            onProgress({
              phase: "weread_resolve",
              message: `从本地知识库缓存秒解公众号 ID：${cachedArt.account || ""} -> ${conv.bookId}`,
            });
          }
        }
        continue;
      }
    }

    // 2. Check saved weread-accounts.json sampleUrl match
    const savedMatch = savedAccounts.find((a) => a.sampleUrl === shortUrl);
    if (savedMatch) {
      if (!resolvedMap.has(savedMatch.bookId)) {
        resolvedMap.set(savedMatch.bookId, { ...savedMatch, source: "saved_accounts_cache" });
      }
      continue;
    }

    // 3. Try lightweight HTTP fetch for single article to extract window.biz
    if (onProgress) {
      onProgress({ phase: "weread_resolve", message: `正在从短链解析公众号 __biz：${shortUrl}` });
    }
    let found = false;
    let skipBrowserFallback = false;
    try {
      const { status, finalUrl, text } = await fetchTextWithRetry(shortUrl, { retries: 1, signal });
      const pubBlock = classifyPublicHttpBlock(status, text, finalUrl || shortUrl);
      if (pubBlock.blocked && (pubBlock.verifyRequired || pubBlock.rateLimited)) {
        skipBrowserFallback = true;
        if (pubBlock.verifyRequired) verifyRequired = true;
        if (pubBlock.rateLimited) rateLimited = true;
        stopReason = pubBlock.message;
        warnings.push(`${shortUrl}: ${pubBlock.message}`);
        if (onProgress) {
          onProgress({ phase: "weread_warn", message: `⛔ ${shortUrl}: ${pubBlock.message}` });
        }
        break;
      }
      if (status === 200) {
        const meta = extractWechatMetadata(text, { sourceUrl: shortUrl });
        if (meta.biz) {
          const conv = bizToWeReadBookId(meta.biz);
          if (conv.bookId) {
            resolvedMap.set(conv.bookId, {
              ...conv,
              accountName: meta.account || "",
              sampleUrl: shortUrl,
              source: "http_biz_extract",
            });
            found = true;
            if (onProgress) {
              onProgress({
                phase: "weread_resolve",
                message: `成功解析公众号：${meta.account || "未知公众号"} -> ${conv.bookId} (__biz=${conv.biz})`,
              });
            }
          }
        }
      }
    } catch (err) {
      if (signal?.aborted || err?.errorKind === ERROR_KINDS.ABORTED) break;
      if (
        err?.status === 429 ||
        err?.rateLimited ||
        err?.verifyRequired ||
        err?.errorKind === ERROR_KINDS.RATE_LIMIT ||
        err?.errorKind === ERROR_KINDS.VERIFY_REQUIRED
      ) {
        skipBrowserFallback = true;
        if (err?.verifyRequired || err?.errorKind === ERROR_KINDS.VERIFY_REQUIRED) {
          verifyRequired = true;
        } else {
          rateLimited = true;
        }
        stopReason = err?.message || "短链解析触发请求限流或安全校验";
        warnings.push(`${shortUrl}: ${stopReason}`);
        if (onProgress) {
          onProgress({ phase: "weread_warn", message: `⛔ ${shortUrl}: ${stopReason}` });
        }
        break;
      }
    }

    // 4. Fallback: try reading window.biz via temporary tab in the running Edge browser
    if (!found && !skipBrowserFallback && session) {
      if (onProgress) {
        onProgress({ phase: "weread_resolve", message: `尝试在本地浏览器临时标签页提取 window.biz...` });
      }
      const tabRes = await session.resolveBizInTempTab(shortUrl, { signal }).catch(() => null);
      if (tabRes?.ok && tabRes.bookId) {
        resolvedMap.set(tabRes.bookId, {
          bookId: tabRes.bookId,
          biz: tabRes.biz,
          numericId: tabRes.numericId,
          accountName: tabRes.accountName || "",
          sampleUrl: shortUrl,
          source: "browser_tab_biz",
        });
        found = true;
        if (onProgress) {
          onProgress({
            phase: "weread_resolve",
            message: `浏览器解析成功：${tabRes.accountName || "未知公众号"} -> ${tabRes.bookId}`,
          });
        }
      } else if (
        tabRes?.verifyRequired ||
        tabRes?.reason === "verification_required" ||
        tabRes?.errorKind === ERROR_KINDS.VERIFY_REQUIRED ||
        tabRes?.rateLimited ||
        tabRes?.reason === "rate_limited" ||
        tabRes?.errorKind === ERROR_KINDS.RATE_LIMIT
      ) {
        const isVerify = Boolean(
          tabRes?.verifyRequired ||
            tabRes?.reason === "verification_required" ||
            tabRes?.errorKind === ERROR_KINDS.VERIFY_REQUIRED
        );
        if (isVerify) verifyRequired = true;
        else rateLimited = true;
        stopReason =
          tabRes?.message || (isVerify ? "短链临时标签页触发安全校验" : "短链临时标签页触发请求限流");
        warnings.push(`${shortUrl}: ${stopReason}`);
        if (onProgress) {
          onProgress({ phase: "weread_warn", message: `⛔ ${shortUrl}: ${stopReason}` });
        }
        break;
      } else if (tabRes?.aborted || tabRes?.errorKind === ERROR_KINDS.ABORTED || signal?.aborted) {
        break;
      } else if (tabRes?.message) {
        warnings.push(`${shortUrl}: ${tabRes.message}`);
      }
    }

    if (!found && warnings.length === 0) {
      warnings.push(
        `无法从短链 ${shortUrl} 提取 __biz，请改贴含 __biz= 的合集/历史链接，或直接输入 MP_WXS_<纯数字>`
      );
    }
  }

  // 5. Support plain-text official account nicknames (local saved cache first -> optional MP Admin searchbiz)
  const nameQueries = combinedText
    .split(/\r?\n/)
    .map((s) => s.trim())
    .filter(
      (s) =>
        s.length > 0 &&
        s.length <= 40 &&
        !/^https?:\/\//i.test(s) &&
        !/\bMP_WXS_\d+/i.test(s) &&
        !/[?&]__biz=/i.test(s) &&
        !/^[A-Za-z]:\\/.test(s) &&
        !s.startsWith("/")
    );

  if (nameQueries.length > 0 && !signal?.aborted && !verifyRequired && !rateLimited) {
    let mpChecked = false;
    let mpReady = false;
    let mpSearchCalls = 0;
    for (const q of nameQueries) {
      if (signal?.aborted) break;
      const cached = savedAccounts.find(
        (a) => a.accountName && a.accountName.toLowerCase() === q.toLowerCase() && a.bookId
      );
      if (cached) {
        if (!resolvedMap.has(cached.bookId)) {
          resolvedMap.set(cached.bookId, { ...cached, source: "local_name_cache" });
          if (onProgress) {
            onProgress({
              phase: "weread_resolve",
              message: `从本地缓存秒解公众号名「${cached.accountName}」-> ${cached.bookId}`,
            });
          }
        }
        continue;
      }

      if (!mpChecked) {
        if (signal?.aborted) break;
        mpChecked = true;
        const st = await getMpAdminStatus({ probeApi: false, signal }).catch(() => null);
        if (signal?.aborted) break;
        mpReady = Boolean(st?.loggedIn || st?.profileExists);
      }

      if (mpReady) {
        if (mpSearchCalls > 0) {
          await politeDelayAbortable(1800, signal);
          if (signal?.aborted) break;
        }
        mpSearchCalls++;
        if (onProgress) {
          onProgress({ phase: "weread_resolve", message: `正在通过公众号后台 searchbiz 换算「${q}」-> MP_WXS_...` });
        }
        const sr = await searchMpAdminAccountsByName(q, { count: 5, autoLaunch: true, signal }).catch(() => null);
        if (sr?.aborted || sr?.errorKind === ERROR_KINDS.ABORTED || signal?.aborted) {
          break;
        }
        if (sr?.ok && sr.accounts?.length > 0) {
          const exact =
            sr.accounts.find((a) => a.nickname.toLowerCase() === q.toLowerCase()) || sr.accounts[0];
          if (exact?.bookId) {
            if (!resolvedMap.has(exact.bookId)) {
              resolvedMap.set(exact.bookId, {
                bookId: exact.bookId,
                biz: exact.biz,
                numericId: exact.numericId,
                accountName: exact.nickname || q,
                sampleUrl: "",
                source: "mp_admin_searchbiz",
              });
              if (onProgress) {
                onProgress({
                  phase: "weread_resolve",
                  message: `搜号换算成功：「${exact.nickname}」-> ${exact.bookId} (__biz=${exact.biz})`,
                });
              }
            }
            continue;
          }
        } else if (sr?.verifyRequired || sr?.errorKind === ERROR_KINDS.VERIFY_REQUIRED) {
          mpReady = false;
          verifyRequired = true;
          stopReason = sr.errMsg || `公众号后台搜号触发安全验证（${q}）`;
          warnings.push(stopReason);
          if (onProgress) {
            onProgress({ phase: "weread_warn", message: `⛔ ${stopReason}` });
          }
          break;
        } else if (sr?.rateLimited || sr?.errorKind === ERROR_KINDS.RATE_LIMIT) {
          mpReady = false;
          rateLimited = true;
          stopReason = sr.errMsg || `公众号后台搜号触发限流，已暂停搜号（${q}）`;
          warnings.push(stopReason);
          if (onProgress) {
            onProgress({ phase: "weread_warn", message: `⛔ ${stopReason}` });
          }
          break;
        } else if (sr?.transientError) {
          warnings.push(sr.errMsg || `公众号后台搜号暂时异常（${q}）`);
          continue;
        } else if (sr?.needsLogin) {
          mpReady = false;
        }
      }

      warnings.push(
        `未在本地缓存识别公众号名「${q}」；请点击「搜公众号名」扫码个人公众号后台直接搜号换算，或粘贴该号任意一篇文章链接`
      );
    }
  }

  const accounts = [...resolvedMap.values()];
  if (saveAccounts) {
    for (const acc of accounts) {
      await saveWeReadAccount(acc);
    }
  }
  return { accounts, warnings, verifyRequired, rateLimited, stopReason };
}

async function resolveLocalBookIdsOnly(
  inputs,
  { outputDir = DEFAULT_OUTPUT_DIR, store = null, cooldownMap = null, signal = null } = {}
) {
  if (signal?.aborted) {
    throw Object.assign(new Error("用户手动中止任务"), {
      code: ERROR_KINDS.ABORTED,
      errorKind: ERROR_KINDS.ABORTED,
    });
  }
  const list = Array.isArray(inputs) ? inputs : [inputs];
  const combinedParts = [];
  for (const item of list) {
    if (signal?.aborted) {
      throw Object.assign(new Error("用户手动中止任务"), {
        code: ERROR_KINDS.ABORTED,
        errorKind: ERROR_KINDS.ABORTED,
      });
    }
    const s = String(item || "").trim();
    if (!s) continue;
    if (!/^https?:\/\//i.test(s) && !/^MP_WXS_/i.test(s)) {
      try {
        const st = await fs.stat(s);
        if (st.isFile()) {
          combinedParts.push(await fs.readFile(s, signal ? { encoding: "utf8", signal } : "utf8"));
          continue;
        }
      } catch (err) {
        if (signal?.aborted || err?.name === "AbortError" || err?.code === "ABORT_ERR") {
          throw Object.assign(new Error("用户手动中止任务"), {
            code: ERROR_KINDS.ABORTED,
            errorKind: ERROR_KINDS.ABORTED,
          });
        }
      }
    }
    combinedParts.push(s);
  }
  const combinedText = combinedParts.join("\n");
  const { bookIds, shortArticleUrls } = extractWeReadIdentifiersFromText(combinedText);
  const activeStore = store || new ArticleIndexStore(outputDir);
  if (!store) await activeStore.load({ signal }).catch((err) => {
    if (signal?.aborted || err?.code === ERROR_KINDS.ABORTED || err?.errorKind === ERROR_KINDS.ABORTED) throw err;
  });
  const savedAccounts = await loadSavedWeReadAccounts(activeStore.outputDir, { signal }).catch((err) => {
    if (
      signal?.aborted ||
      err?.name === "AbortError" ||
      err?.code === "ABORT_ERR" ||
      err?.code === ERROR_KINDS.ABORTED ||
      err?.errorKind === ERROR_KINDS.ABORTED
    ) {
      throw err?.code === ERROR_KINDS.ABORTED
        ? err
        : Object.assign(new Error("用户手动中止任务"), {
            code: ERROR_KINDS.ABORTED,
            errorKind: ERROR_KINDS.ABORTED,
          });
    }
    return [];
  });
  const localIds = new Set(bookIds.map((b) => b.bookId).filter(Boolean));
  let hasUnresolved = false;

  for (const shortUrl of shortArticleUrls) {
    const uid = parseWechatUrlIdentity(shortUrl);
    const cachedArt = activeStore.data.articles.find(
      (a) =>
        a.biz &&
        ((uid.articleKey && a.article_key === uid.articleKey) ||
          (uid.canonicalUrl && a.source_url === uid.canonicalUrl) ||
          a.source_url === shortUrl)
    );
    if (cachedArt) {
      const conv = bizToWeReadBookId(cachedArt.biz);
      if (conv.bookId) {
        localIds.add(conv.bookId);
        continue;
      }
    }
    const savedMatch = savedAccounts.find(
      (a) => a.sampleUrl === shortUrl || (uid.canonicalUrl && a.sampleUrl === uid.canonicalUrl)
    );
    if (savedMatch?.bookId) {
      localIds.add(savedMatch.bookId);
      continue;
    }
    hasUnresolved = true;
  }

  const nameQueries = combinedText
    .split(/\r?\n/)
    .map((s) => s.trim())
    .filter(
      (s) =>
        s.length > 0 &&
        s.length <= 40 &&
        !/^https?:\/\//i.test(s) &&
        !/\bMP_WXS_\d+/i.test(s) &&
        !/[?&]__biz=/i.test(s) &&
        !/^[A-Za-z]:\\/.test(s) &&
        !s.startsWith("/")
    );
  for (const q of nameQueries) {
    const qLower = q.toLowerCase();
    const cached = savedAccounts.find(
      (a) => a.accountName && a.accountName.toLowerCase() === qLower && a.bookId
    );
    if (cached?.bookId) {
      localIds.add(cached.bookId);
      continue;
    }
    let cooldownMatchId = "";
    if (cooldownMap && cooldownMap.size > 0) {
      for (const cd of cooldownMap.values()) {
        if (cd?.name && cd.name.toLowerCase() === qLower && cd.bookId) {
          cooldownMatchId = cd.bookId;
          break;
        }
      }
    }
    if (cooldownMatchId) {
      localIds.add(cooldownMatchId);
    } else {
      hasUnresolved = true;
    }
  }
  return { localIds: [...localIds], hasUnresolved, store: activeStore, savedAccounts };
}

function summarizeCooldownEntries(entries = []) {
  let maxMs = 0;
  let maxCooldownUntil = "";
  let anyVerifyPaused = false;
  const warnings = [];
  for (const entry of entries) {
    if (!entry) continue;
    if (entry.verifyPaused) anyVerifyPaused = true;
    if (entry.cooldownMs > maxMs) {
      maxMs = entry.cooldownMs;
      maxCooldownUntil = entry.cooldownUntil;
    }
    if (entry.reason && !warnings.includes(entry.reason)) {
      warnings.push(entry.reason);
    }
  }
  const reason =
    warnings.length === 1
      ? warnings[0]
      : maxCooldownUntil
      ? `目标公众号均处于单号冷却期（至 ${maxCooldownUntil}），已跳过本次请求`
      : "目标公众号均处于单号冷却期，已跳过本次请求";
  return { maxCooldownUntil, anyVerifyPaused, warnings, reason };
}

export async function checkWeReadInputsCooldownPreflight({
  inputs = [],
  prefetchedItems = null,
  outputDir = DEFAULT_OUTPUT_DIR,
  subscriptionsPath = "",
  store = null,
  signal = null,
} = {}) {
  const cooldownMap = await readPerAccountWeReadCooldowns({
    outputDir,
    subscriptionsPath,
    defaultOutputDir: DEFAULT_OUTPUT_DIR,
    signal,
  });
  if (cooldownMap.size === 0) {
    return {
      allBlocked: false,
      cooldownMap,
      blockedEntries: [],
      remainingPrefetched: Array.isArray(prefetchedItems) ? prefetchedItems : null,
      maxCooldownUntil: "",
      anyVerifyPaused: false,
      warnings: [],
      reason: "",
    };
  }
  const hasInputs = Array.isArray(inputs)
    ? inputs.some((x) => String(x || "").trim().length > 0)
    : Boolean(String(inputs || "").trim());
  const {
    localIds,
    hasUnresolved,
    store: activeStore,
    savedAccounts,
  } = hasInputs
    ? await resolveLocalBookIdsOnly(inputs, { outputDir, store, cooldownMap, signal })
    : { localIds: [], hasUnresolved: false, store: null, savedAccounts: [] };
  const cooledInputEntries = localIds.map((id) => cooldownMap.get(id)).filter(Boolean);

  if (Array.isArray(prefetchedItems) && prefetchedItems.length > 0) {
    let resolvedStore = activeStore || store;
    let resolvedAccounts = savedAccounts;
    const ensureLocalLookupLoaded = async () => {
      if (!resolvedStore) {
        resolvedStore = new ArticleIndexStore(outputDir);
        await resolvedStore.load({ signal }).catch((err) => {
          if (signal?.aborted || err?.code === ERROR_KINDS.ABORTED || err?.errorKind === ERROR_KINDS.ABORTED) throw err;
        });
      }
      if (!Array.isArray(resolvedAccounts) || resolvedAccounts.length === 0) {
        resolvedAccounts = await loadSavedWeReadAccounts(resolvedStore.outputDir, { signal }).catch((err) => {
          if (
            signal?.aborted ||
            err?.name === "AbortError" ||
            err?.code === "ABORT_ERR" ||
            err?.code === ERROR_KINDS.ABORTED ||
            err?.errorKind === ERROR_KINDS.ABORTED
          ) {
            throw err?.code === ERROR_KINDS.ABORTED
              ? err
              : Object.assign(new Error("用户手动中止任务"), {
                  code: ERROR_KINDS.ABORTED,
                  errorKind: ERROR_KINDS.ABORTED,
                });
          }
          return [];
        });
      }
    };
    const needsLookup = prefetchedItems.some(
      (item) => !String(item?.bookId || item?.weread_book_id || "").trim() && !item?.biz
    );
    if (needsLookup) {
      await ensureLocalLookupLoaded();
    }

    const resolvePrefetchedItemBookId = (item) => {
      const explicitBookId = String(item?.bookId || item?.weread_book_id || "").trim();
      if (explicitBookId) return explicitBookId;
      if (item?.biz) {
        const conv = bizToWeReadBookId(item.biz);
        if (conv.bookId) return conv.bookId;
      }
      const itemUrl = String(item?.url || "").trim();
      if (itemUrl) {
        const extracted = extractWeReadIdentifiersFromText(itemUrl);
        if (extracted.bookIds[0]?.bookId) return extracted.bookIds[0].bookId;
        const uid = parseWechatUrlIdentity(itemUrl);
        const articles = resolvedStore?.data?.articles || [];
        const artMatch = articles.find(
          (a) =>
            (a.weread_book_id || a.biz) &&
            ((uid.articleKey && a.article_key === uid.articleKey) ||
              (uid.canonicalUrl && a.source_url === uid.canonicalUrl) ||
              a.source_url === itemUrl)
        );
        if (artMatch) {
          if (artMatch.weread_book_id) return artMatch.weread_book_id;
          if (artMatch.biz) {
            const conv = bizToWeReadBookId(artMatch.biz);
            if (conv.bookId) return conv.bookId;
          }
        }
        const savedUrlMatch = (resolvedAccounts || []).find(
          (a) => a.bookId && (a.sampleUrl === itemUrl || (uid.canonicalUrl && a.sampleUrl === uid.canonicalUrl))
        );
        if (savedUrlMatch?.bookId) return savedUrlMatch.bookId;
      }
      const reviewId = String(item?.reviewId || "").trim();
      if (reviewId) {
        const articles = resolvedStore?.data?.articles || [];
        const revMatch = articles.find((a) => a.review_id === reviewId && (a.weread_book_id || a.biz));
        if (revMatch) {
          if (revMatch.weread_book_id) return revMatch.weread_book_id;
          if (revMatch.biz) {
            const conv = bizToWeReadBookId(revMatch.biz);
            if (conv.bookId) return conv.bookId;
          }
        }
      }
      const acctName = String(item?.account || item?.accountName || "").trim().toLowerCase();
      if (acctName) {
        const savedAcctMatch = (resolvedAccounts || []).find(
          (a) => a.bookId && a.accountName && a.accountName.toLowerCase() === acctName
        );
        if (savedAcctMatch?.bookId) return savedAcctMatch.bookId;
        const articles = resolvedStore?.data?.articles || [];
        const artAcctMatch = articles.find(
          (a) => a.account && a.account.toLowerCase() === acctName && (a.weread_book_id || a.biz)
        );
        if (artAcctMatch) {
          if (artAcctMatch.weread_book_id) return artAcctMatch.weread_book_id;
          if (artAcctMatch.biz) {
            const conv = bizToWeReadBookId(artAcctMatch.biz);
            if (conv.bookId) return conv.bookId;
          }
        }
        for (const cd of cooldownMap.values()) {
          if (cd?.name && cd.name.toLowerCase() === acctName && cd.bookId) {
            return cd.bookId;
          }
        }
      }
      return "";
    };

    const blockedEntries = [];
    const remainingPrefetched = [];
    for (const item of prefetchedItems) {
      const itemBookId = resolvePrefetchedItemBookId(item);
      if (itemBookId) {
        const cd = cooldownMap.get(itemBookId);
        if (cd) {
          blockedEntries.push(cd);
        } else {
          remainingPrefetched.push(item);
        }
      } else if (cooledInputEntries.length > 0) {
        blockedEntries.push(...cooledInputEntries);
      } else {
        remainingPrefetched.push(item);
      }
    }
    const allBlocked = remainingPrefetched.length === 0 && blockedEntries.length > 0;
    const summary = summarizeCooldownEntries(blockedEntries);
    return {
      allBlocked,
      cooldownMap,
      blockedEntries,
      remainingPrefetched,
      ...summary,
    };
  }

  if (!hasUnresolved && localIds.length > 0 && localIds.every((id) => cooldownMap.has(id))) {
    const blockedEntries = localIds.map((id) => cooldownMap.get(id)).filter(Boolean);
    const summary = summarizeCooldownEntries(blockedEntries);
    return {
      allBlocked: true,
      cooldownMap,
      blockedEntries,
      remainingPrefetched: null,
      ...summary,
    };
  }

  return {
    allBlocked: false,
    cooldownMap,
    blockedEntries: [],
    remainingPrefetched: null,
    maxCooldownUntil: "",
    anyVerifyPaused: false,
    warnings: [],
    reason: "",
  };
}

/**
 * Paginate full historical article catalog from WeRead (/web/mp/articles)
 */
export async function inspectWeReadAccounts(inputs, options = {}) {
  const result = await _inspectWeReadAccountsImpl(inputs, options);
  if (
    result &&
    !result.skippedCooldown &&
    !result.blockedByBreaker &&
    (result.verifyRequired || result.stopErrorKind === ERROR_KINDS.VERIFY_REQUIRED)
  ) {
    await recordWeReadVerifyBreaker(result, {
      outputDir: path.resolve(options?.store?.outputDir || options?.outputDir || DEFAULT_OUTPUT_DIR),
      subscriptionsPath: options?.subscriptionsPath || "",
    }).catch(() => {});
  }
  return result;
}

async function _inspectWeReadAccountsImpl(
  inputs,
  {
    outputDir = DEFAULT_OUTPUT_DIR,
    subscriptionsPath = "",
    dateFrom = "",
    dateTo = "",
    minReads = 0,
    onlyOriginal = false,
    maxArticles = 200,
    maxPages = 50,
    startPage = 1,
    delayMs = 2000,
    session = null,
    store = null,
    saveAccounts = true,
    signal = null,
    onProgress = null,
  } = {}
) {
  const resolvedOutDir = path.resolve(store?.outputDir || outputDir || DEFAULT_OUTPUT_DIR);
  const breaker = await readActiveWeReadBreaker({
    outputDir: resolvedOutDir,
    subscriptionsPath,
    signal,
  });
  if (breaker.active) {
    if (onProgress) {
      onProgress({ phase: "weread_warn", message: `⏳ ${breaker.message}` });
    }
    const errKind =
      breaker.stopErrorKind ||
      (breaker.verifyPaused ? ERROR_KINDS.VERIFY_REQUIRED : ERROR_KINDS.RATE_LIMIT);
    return {
      kind: "weread_inspect",
      needsLogin: false,
      verifyRequired: Boolean(breaker.verifyPaused),
      rateLimited: Boolean(!breaker.verifyPaused && breaker.cooldownActive),
      blockedByBreaker: true,
      skippedCooldown: true,
      probeFailed: false,
      cooldownUntil: breaker.cooldownUntil || "",
      cooldownReason: breaker.cooldownReason || "",
      reason: breaker.message,
      errorKind: errKind,
      stopErrorKind: errKind,
      accounts: [],
      articleCount: 0,
      newCount: 0,
      archivedCount: 0,
      emptyCount: 0,
      articles: [],
      urls: [],
      warnings: breaker.message ? [breaker.message] : [],
      stoppedEarly: true,
      stopReason: breaker.message,
    };
  }

  const activeStore = store || new ArticleIndexStore(outputDir);
  if (!store) await activeStore.load({ signal });

  const preCooldown = await checkWeReadInputsCooldownPreflight({
    inputs,
    outputDir: activeStore.outputDir,
    subscriptionsPath,
    store: activeStore,
    signal,
  });
  if (preCooldown.allBlocked) {
    if (onProgress) {
      onProgress({ phase: "weread_warn", message: `⏳ ${preCooldown.reason}` });
    }
    const errKind = preCooldown.anyVerifyPaused ? ERROR_KINDS.VERIFY_REQUIRED : ERROR_KINDS.RATE_LIMIT;
    return {
      kind: "weread_inspect",
      needsLogin: false,
      verifyRequired: Boolean(preCooldown.anyVerifyPaused),
      rateLimited: !preCooldown.anyVerifyPaused,
      skippedCooldown: true,
      probeFailed: false,
      cooldownUntil: preCooldown.maxCooldownUntil,
      cooldownReason: preCooldown.reason,
      errorKind: errKind,
      stopErrorKind: errKind,
      accounts: [],
      articleCount: 0,
      newCount: 0,
      archivedCount: 0,
      emptyCount: 0,
      articles: [],
      urls: [],
      warnings: preCooldown.warnings,
      stoppedEarly: true,
      stopReason: preCooldown.reason,
    };
  }

  const ownSession = !session;
  const activeSession = session || new WeReadSession();

  const probeWeReadLogin = async () => {
    try {
      return await activeSession.checkLogin({ probeApi: true, signal });
    } catch (err) {
      if (signal?.aborted || err?.errorKind === ERROR_KINDS.ABORTED || err?.code === ERROR_KINDS.ABORTED) {
        return {
          loggedIn: false,
          verified: false,
          probeFailed: false,
          aborted: true,
          errorKind: ERROR_KINDS.ABORTED,
          errMsg: "用户手动中止任务",
        };
      }
      return {
        loggedIn: false,
        verified: false,
        probeFailed: true,
        transientError: String(err?.message || err),
        errorKind: classifyCdpOrNetworkError(err) || ERROR_KINDS.CDP_DISCONNECTED,
      };
    }
  };

  try {
    if (ownSession) {
      if (onProgress) onProgress({ phase: "weread_list", message: "正在连接本地微信读书浏览器会话..." });
      let conn = null;
      try {
        conn = await activeSession.connect({ autoLaunch: true, bringToFront: false, signal });
      } catch {
        conn = { connected: false };
      }
      if (!conn?.connected && !signal?.aborted) {
        try {
          conn = await activeSession.reconnect({ autoLaunch: true, bringToFront: false, signal });
        } catch {
          conn = { connected: false };
        }
      }
      if (!conn?.connected) {
        const wasAborted = Boolean(signal?.aborted);
        return {
          kind: "weread_inspect",
          needsLogin: false,
          probeFailed: !wasAborted,
          errorKind: wasAborted ? ERROR_KINDS.ABORTED : ERROR_KINDS.CDP_DISCONNECTED,
          stopErrorKind: wasAborted ? ERROR_KINDS.ABORTED : ERROR_KINDS.CDP_DISCONNECTED,
          accounts: [],
          articleCount: 0,
          newCount: 0,
          archivedCount: 0,
          emptyCount: 0,
          articles: [],
          urls: [],
          warnings: [],
          stoppedEarly: true,
          stopReason: wasAborted ? "用户手动中止任务" : "连接本地微信读书浏览器 CDP 会话失败",
        };
      }
    }

    let login = await probeWeReadLogin();
    if (signal?.aborted || login.aborted || login.errorKind === ERROR_KINDS.ABORTED) {
      return {
        kind: "weread_inspect",
        needsLogin: false,
        probeFailed: false,
        errorKind: ERROR_KINDS.ABORTED,
        stopErrorKind: ERROR_KINDS.ABORTED,
        accounts: [],
        articleCount: 0,
        newCount: 0,
        archivedCount: 0,
        emptyCount: 0,
        articles: [],
        urls: [],
        warnings: [],
        stoppedEarly: true,
        stopReason: "用户手动中止任务",
      };
    }
    if (login.verifyRequired || login.errorKind === ERROR_KINDS.VERIFY_REQUIRED) {
      return {
        kind: "weread_inspect",
        needsLogin: false,
        verifyRequired: true,
        rateLimited: false,
        probeFailed: true,
        errorKind: ERROR_KINDS.VERIFY_REQUIRED,
        stopErrorKind: ERROR_KINDS.VERIFY_REQUIRED,
        accounts: [],
        articleCount: 0,
        newCount: 0,
        archivedCount: 0,
        emptyCount: 0,
        articles: [],
        urls: [],
        warnings: [],
        stoppedEarly: true,
        stopReason: login.errMsg || login.transientError || "触发安全校验 (-2041 / 环境异常)",
      };
    }
    if (login.rateLimited || login.errorKind === ERROR_KINDS.RATE_LIMIT) {
      return {
        kind: "weread_inspect",
        needsLogin: false,
        verifyRequired: false,
        rateLimited: true,
        probeFailed: true,
        errorKind: ERROR_KINDS.RATE_LIMIT,
        stopErrorKind: ERROR_KINDS.RATE_LIMIT,
        accounts: [],
        articleCount: 0,
        newCount: 0,
        archivedCount: 0,
        emptyCount: 0,
        articles: [],
        urls: [],
        warnings: [],
        stoppedEarly: true,
        stopReason: login.errMsg || login.transientError || "触发微信读书接口限速 (429 / -2013)",
      };
    }
    if (!login.loggedIn && login.probeFailed && login.errCode !== 403 && !signal?.aborted) {
      if (onProgress) {
        onProgress({
          phase: "weread_warn",
          message: `⚠️ 微信读书连接探测受网络/CDP 波动影响（${login.transientError || "探测异常"}），正在尝试恢复连接后重试...`,
        });
      }
        try {
          if (
            typeof activeSession.reconnect === "function" &&
            (ownSession ||
              !activeSession.isConnected?.() ||
              login.errorKind === ERROR_KINDS.CDP_DISCONNECTED ||
              login.errorKind === ERROR_KINDS.CDP_TIMEOUT)
          ) {
            await activeSession.reconnect({ autoLaunch: true, bringToFront: false, signal });
          } else if (typeof activeSession.ensureConnected === "function") {
            await activeSession.ensureConnected({ autoLaunch: true, bringToFront: false, signal });
          }
        } catch {}
        login = await probeWeReadLogin();
        if (signal?.aborted || login.aborted || login.errorKind === ERROR_KINDS.ABORTED) {
          return {
            kind: "weread_inspect",
            needsLogin: false,
            probeFailed: false,
            errorKind: ERROR_KINDS.ABORTED,
            stopErrorKind: ERROR_KINDS.ABORTED,
            accounts: [],
            articleCount: 0,
            newCount: 0,
            archivedCount: 0,
            emptyCount: 0,
            articles: [],
            urls: [],
            warnings: [],
            stoppedEarly: true,
            stopReason: "用户手动中止任务",
          };
        }
    }

    if (login.verifyRequired || login.errorKind === ERROR_KINDS.VERIFY_REQUIRED) {
      return {
        kind: "weread_inspect",
        needsLogin: false,
        verifyRequired: true,
        rateLimited: false,
        probeFailed: true,
        errorKind: ERROR_KINDS.VERIFY_REQUIRED,
        stopErrorKind: ERROR_KINDS.VERIFY_REQUIRED,
        accounts: [],
        articleCount: 0,
        newCount: 0,
        archivedCount: 0,
        emptyCount: 0,
        articles: [],
        urls: [],
        warnings: [],
        stoppedEarly: true,
        stopReason: login.errMsg || login.transientError || "触发安全校验 (-2041 / 环境异常)",
      };
    }
    if (login.rateLimited || login.errorKind === ERROR_KINDS.RATE_LIMIT) {
      return {
        kind: "weread_inspect",
        needsLogin: false,
        verifyRequired: false,
        rateLimited: true,
        probeFailed: true,
        errorKind: ERROR_KINDS.RATE_LIMIT,
        stopErrorKind: ERROR_KINDS.RATE_LIMIT,
        accounts: [],
        articleCount: 0,
        newCount: 0,
        archivedCount: 0,
        emptyCount: 0,
        articles: [],
        urls: [],
        warnings: [],
        stoppedEarly: true,
        stopReason: login.errMsg || login.transientError || "触发微信读书接口限速 (429 / -2013)",
      };
    }

    if (!login.loggedIn && login.probeFailed) {
      return {
        kind: "weread_inspect",
        needsLogin: false,
        probeFailed: true,
        errorKind: login.errorKind || ERROR_KINDS.NETWORK_ERROR,
        stopErrorKind: login.errorKind || ERROR_KINDS.NETWORK_ERROR,
        accounts: [],
        articleCount: 0,
        newCount: 0,
        archivedCount: 0,
        emptyCount: 0,
        articles: [],
        urls: [],
        warnings: [],
        stoppedEarly: true,
        stopReason: login.transientError || "微信读书连接探测失败，请检查网络或浏览器窗口",
      };
    }

    if (!login.loggedIn) {
      const reason = login.expired
        ? login.errMsg || "微信读书登录已过期，请点击「登录微信读书」重新微信扫码"
        : "尚未登录微信读书，请先点击「登录微信读书」在弹出的 Edge 窗口中微信扫码登录";
      return {
        kind: "weread_inspect",
        needsLogin: true,
        probeFailed: false,
        stopErrorKind: ERROR_KINDS.AUTH_EXPIRED,
        accounts: [],
        articleCount: 0,
        newCount: 0,
        archivedCount: 0,
        emptyCount: 0,
        articles: [],
        urls: [],
        warnings: [],
        stoppedEarly: true,
        stopReason: reason,
      };
    }

    if (login.loggedIn && login.probeFailed) {
      if (onProgress) {
        onProgress({
          phase: "weread_warn",
          message: `⚠️ 会话实时探测受网络波动影响（${login.transientError || "探测异常"}），尝试继续拉取目录...`,
        });
      }
      if (
        (login.errorKind === ERROR_KINDS.CDP_TIMEOUT || !activeSession.isConnected?.()) &&
        typeof activeSession.ensureConnected === "function"
      ) {
        await activeSession.ensureConnected({ autoLaunch: true, bringToFront: false, signal }).catch(() => {});
      }
    }

    const {
      accounts,
      warnings,
      verifyRequired: resolveVerify,
      rateLimited: resolveRateLimited,
      stopReason: resolveStopReason,
    } = await resolveWeReadAccountsFromInputs(inputs, {
      outputDir: activeStore.outputDir,
      session: activeSession,
      store: activeStore,
      signal,
      saveAccounts,
      onProgress,
    });

    if (resolveVerify || resolveRateLimited) {
      return {
        kind: "weread_inspect",
        needsLogin: false,
        verifyRequired: Boolean(resolveVerify),
        rateLimited: Boolean(resolveRateLimited),
        probeFailed: Boolean(login.probeFailed),
        stopErrorKind: resolveVerify ? ERROR_KINDS.VERIFY_REQUIRED : ERROR_KINDS.RATE_LIMIT,
        accounts,
        articleCount: 0,
        newCount: 0,
        archivedCount: 0,
        emptyCount: 0,
        articles: [],
        urls: [],
        warnings,
        stoppedEarly: true,
        stopReason: resolveStopReason || warnings[0] || "解析公众号链接触发限流或安全校验",
      };
    }

    if (accounts.length === 0) {
      return {
        kind: "weread_inspect",
        needsLogin: false,
        probeFailed: Boolean(login.probeFailed),
        accounts: [],
        articleCount: 0,
        newCount: 0,
        archivedCount: 0,
        emptyCount: 0,
        articles: [],
        urls: [],
        warnings,
        stoppedEarly: true,
        stopReason: warnings[0] || "未从输入中识别出公众号 bookId（请粘贴文章链接、含 __biz 的合集链接，或直接输入 MP_WXS_<数字>）",
      };
    }

    const postCooldownMap =
      preCooldown.cooldownMap.size > 0
        ? preCooldown.cooldownMap
        : await readPerAccountWeReadCooldowns({
            outputDir: activeStore.outputDir,
            subscriptionsPath,
            defaultOutputDir: DEFAULT_OUTPUT_DIR,
            signal,
          });
    const activeAccounts = [];
    const skippedCooldownEntries = [];
    for (const acc of accounts) {
      const cd = acc?.bookId ? postCooldownMap.get(acc.bookId) : null;
      if (cd) {
        skippedCooldownEntries.push(cd);
        if (!warnings.includes(cd.reason)) {
          warnings.push(cd.reason);
        }
        if (onProgress) {
          onProgress({ phase: "weread_warn", message: `⏳ ${cd.reason}` });
        }
      } else {
        activeAccounts.push(acc);
      }
    }
    if (activeAccounts.length === 0) {
      const coolSummary = summarizeCooldownEntries(skippedCooldownEntries);
      const errKind = coolSummary.anyVerifyPaused ? ERROR_KINDS.VERIFY_REQUIRED : ERROR_KINDS.RATE_LIMIT;
      return {
        kind: "weread_inspect",
        needsLogin: false,
        verifyRequired: Boolean(coolSummary.anyVerifyPaused),
        rateLimited: !coolSummary.anyVerifyPaused,
        skippedCooldown: true,
        probeFailed: Boolean(login.probeFailed),
        cooldownUntil: coolSummary.maxCooldownUntil,
        cooldownReason: coolSummary.reason,
        errorKind: errKind,
        stopErrorKind: errKind,
        accounts: [],
        articleCount: 0,
        newCount: 0,
        archivedCount: 0,
        emptyCount: 0,
        articles: [],
        urls: [],
        warnings,
        stoppedEarly: true,
        stopReason: coolSummary.reason,
      };
    }

    const effectiveStartPage = Math.max(1, Number(startPage) || 1);
    const effectiveMaxPages = Math.max(effectiveStartPage, Math.min(200, Number(maxPages) || 50));
    const effectiveMaxArticles = Math.max(1, Number(maxArticles) || 200);
    const hasExplicitFastDelay = delayMs !== undefined && delayMs !== null && Number(delayMs) < 100;
    const pageDelayMs = hasExplicitFastDelay ? Math.max(0, Number(delayMs) || 0) : Math.max(800, Number(delayMs) || 1500);
    const recoveryDelayMs = hasExplicitFastDelay ? Math.max(5, Number(delayMs) || 5) : Math.max(pageDelayMs, 2000);

    const allMatched = [];
    const seenReviewIds = new Set();
    let stoppedEarly = false;
    let stopReason = "";
    let stopErrorKind = null;
    let needsLogin = false;
    let verifyRequired = false;
    let rateLimited = false;
    let softRateLimit = false;
    let probeFailed = Boolean(login.probeFailed);
    let consecutiveNetErrors = 0;
    let pagesFetched = 0;

    outerAccountLoop: for (const acc of activeAccounts) {
      if (signal?.aborted || stoppedEarly || allMatched.length >= effectiveMaxArticles) break;

      if (onProgress) {
        onProgress({
          phase: "weread_list",
          message: `开始拉取微信读书目录：${acc.accountName || acc.bookId} (${acc.bookId})`,
        });
      }

      let offset = 0;
      let accCount = 0;

      for (let page = 1; page <= effectiveMaxPages; page++) {
        if (signal?.aborted) {
          stoppedEarly = true;
          stopErrorKind = ERROR_KINDS.ABORTED;
          stopReason = "用户手动中止任务";
          break outerAccountLoop;
        }
        if (pagesFetched > 0) {
          await politeDelayAbortable(pageDelayMs, signal);
          if (signal?.aborted) {
            stoppedEarly = true;
            stopErrorKind = ERROR_KINDS.ABORTED;
            stopReason = "用户手动中止任务";
            break outerAccountLoop;
          }
        }

        pagesFetched++;
        let res = null;
        let retriedThisPage = false;
        try {
          res = await activeSession.fetchArticlesPage(acc.bookId, offset, { signal });
        } catch (err) {
          if (signal?.aborted || err?.errorKind === ERROR_KINDS.ABORTED || err?.code === ERROR_KINDS.ABORTED) {
            stoppedEarly = true;
            stopErrorKind = ERROR_KINDS.ABORTED;
            stopReason = "用户手动中止任务";
            break outerAccountLoop;
          }
          const kind = classifyCdpOrNetworkError(err);
          if (kind === ERROR_KINDS.VERIFY_REQUIRED) {
            verifyRequired = true;
            rateLimited = false;
            stoppedEarly = true;
            stopErrorKind = ERROR_KINDS.VERIFY_REQUIRED;
            stopReason = err?.message || "触发安全校验 (-2041 / 环境异常)";
            if (onProgress) onProgress({ phase: "weread_warn", message: `⛔ ${stopReason}` });
            break outerAccountLoop;
          }
          if (kind === ERROR_KINDS.AUTH_EXPIRED) {
            needsLogin = true;
            stoppedEarly = true;
            stopErrorKind = ERROR_KINDS.AUTH_EXPIRED;
            stopReason = err?.message || "微信读书登录已过期，请重新扫码";
            if (onProgress) onProgress({ phase: "weread_warn", message: `⛔ ${stopReason}` });
            break outerAccountLoop;
          }
          if (isRetryableNetworkOrCdpError(err)) {
            consecutiveNetErrors++;
            if (consecutiveNetErrors >= 3) {
              stoppedEarly = true;
              stopErrorKind = kind || ERROR_KINDS.NETWORK_ERROR;
              stopReason = err?.message || "连续 3 次网络/CDP 异常，已保留已获取目录";
              if (onProgress) onProgress({ phase: "weread_warn", message: `⚠️ ${stopReason}` });
              break outerAccountLoop;
            }
            if (onProgress) {
              onProgress({
                phase: "weread_warn",
                message: `⚠️ 拉取目录遇到临时异常（${err?.message || kind}），正在重连会话并重试当前页...`,
              });
            }
            await politeDelayAbortable(recoveryDelayMs, signal);
            if (signal?.aborted) {
              stoppedEarly = true;
              stopErrorKind = ERROR_KINDS.ABORTED;
              stopReason = "用户手动中止任务";
              break outerAccountLoop;
            }
            const rc =
              typeof activeSession.reconnect === "function"
                ? await activeSession.reconnect({ autoLaunch: true, bringToFront: false, signal }).catch(() => ({ connected: false }))
                : typeof activeSession.ensureConnected === "function"
                ? await activeSession.ensureConnected({ autoLaunch: true, bringToFront: false, signal }).catch(() => ({ connected: false }))
                : { connected: false };
            if (signal?.aborted) {
              stoppedEarly = true;
              stopErrorKind = ERROR_KINDS.ABORTED;
              stopReason = "用户手动中止任务";
              break outerAccountLoop;
            }
            if (!rc?.connected) {
              stoppedEarly = true;
              stopErrorKind = ERROR_KINDS.CDP_DISCONNECTED;
              stopReason = "浏览器 CDP 重连失败，已保留已获取目录";
              if (onProgress) onProgress({ phase: "weread_warn", message: `⚠️ ${stopReason}` });
              break outerAccountLoop;
            }
            if (typeof activeSession.ensureFreshSession === "function") {
              const fresh = await activeSession.ensureFreshSession({ minTtlSec: 300, signal }).catch(() => null);
              if (signal?.aborted || fresh?.aborted || fresh?.errorKind === ERROR_KINDS.ABORTED) {
                stoppedEarly = true;
                stopErrorKind = ERROR_KINDS.ABORTED;
                stopReason = "用户手动中止任务";
                break outerAccountLoop;
              }
              if (fresh?.verifyRequired || fresh?.errorKind === ERROR_KINDS.VERIFY_REQUIRED) {
                verifyRequired = true;
                rateLimited = false;
                stoppedEarly = true;
                stopErrorKind = ERROR_KINDS.VERIFY_REQUIRED;
                stopReason = fresh.errMsg || fresh.transientError || "触发安全校验 (-2041 / 环境异常)";
                if (onProgress) onProgress({ phase: "weread_warn", message: `⛔ ${stopReason}` });
                break outerAccountLoop;
              }
              if (fresh?.rateLimited || fresh?.errorKind === ERROR_KINDS.RATE_LIMIT) {
                rateLimited = true;
                softRateLimit = Boolean(fresh.softRateLimit);
                stoppedEarly = true;
                stopErrorKind = ERROR_KINDS.RATE_LIMIT;
                stopReason = fresh.errMsg || fresh.transientError || "触发微信读书接口限速 (429 / -2013)";
                if (onProgress) onProgress({ phase: "weread_warn", message: `⛔ ${stopReason}` });
                break outerAccountLoop;
              }
              if (fresh?.expired || fresh?.errorKind === ERROR_KINDS.AUTH_EXPIRED) {
                needsLogin = true;
                stoppedEarly = true;
                stopErrorKind = ERROR_KINDS.AUTH_EXPIRED;
                stopReason = fresh.errMsg || "微信读书登录已过期，请重新扫码";
                if (onProgress) onProgress({ phase: "weread_warn", message: `⛔ ${stopReason}` });
                break outerAccountLoop;
              }
              if (fresh?.probeFailed) {
                probeFailed = true;
                stoppedEarly = true;
                stopErrorKind = fresh.errorKind || ERROR_KINDS.NETWORK_ERROR;
                stopReason = fresh.errMsg || fresh.transientError || "会话续期探测失败，已保留已获取目录";
                if (onProgress) onProgress({ phase: "weread_warn", message: `⚠️ ${stopReason}` });
                break outerAccountLoop;
              }
            }
            retriedThisPage = true;
            try {
              res = await activeSession.fetchArticlesPage(acc.bookId, offset, { signal });
            } catch (err2) {
              if (signal?.aborted || err2?.errorKind === ERROR_KINDS.ABORTED) {
                stoppedEarly = true;
                stopErrorKind = ERROR_KINDS.ABORTED;
                stopReason = "用户手动中止任务";
                break outerAccountLoop;
              }
              const kind2 = classifyCdpOrNetworkError(err2) || kind || ERROR_KINDS.NETWORK_ERROR;
              if (kind2 === ERROR_KINDS.VERIFY_REQUIRED) {
                verifyRequired = true;
                rateLimited = false;
              } else if (kind2 === ERROR_KINDS.AUTH_EXPIRED) {
                needsLogin = true;
              }
              stoppedEarly = true;
              stopErrorKind = kind2;
              stopReason = err2?.message || "微信读书目录接口请求失败，已保留已获取目录";
              if (onProgress) onProgress({ phase: "weread_warn", message: `⚠️ ${stopReason}` });
              break outerAccountLoop;
            }
          } else {
            stoppedEarly = true;
            stopErrorKind = kind || ERROR_KINDS.NETWORK_ERROR;
            stopReason = err?.message || "微信读书目录接口请求失败";
            if (onProgress) onProgress({ phase: "weread_warn", message: `⚠️ ${stopReason}` });
            break outerAccountLoop;
          }
        }

        if (!res.ok) {
          const checkVerify = (r) =>
            Boolean(
              r.verifyRequired ||
                Number(r.errCode) === -2041 ||
                r.errorKind === ERROR_KINDS.VERIFY_REQUIRED ||
                detectWeReadSoftError(r.errMsg || "").kind === "verify_required"
            );
          const checkAuth = (r) =>
            Number(r.errCode) === -2012 ||
            Number(r.errCode) === -2010 ||
            Number(r.errCode) === 401 ||
            r.errorKind === ERROR_KINDS.AUTH_EXPIRED;
          const checkRate = (r) =>
            Boolean(
              r.softRateLimit ||
                Number(r.errCode) === -2013 ||
                Number(r.errCode) === 429 ||
                r.errorKind === ERROR_KINDS.RATE_LIMIT
            );

          if (checkVerify(res)) {
            verifyRequired = true;
            rateLimited = false;
            stoppedEarly = true;
            stopErrorKind = ERROR_KINDS.VERIFY_REQUIRED;
            stopReason = res.errMsg || "触发安全校验 (-2041 / 环境异常)";
            if (onProgress) onProgress({ phase: "weread_warn", message: `⛔ ${stopReason}` });
            break outerAccountLoop;
          }
          if (checkAuth(res)) {
            needsLogin = true;
            stoppedEarly = true;
            stopErrorKind = ERROR_KINDS.AUTH_EXPIRED;
            stopReason = res.errMsg || "微信读书登录已过期，请重新扫码";
            if (onProgress) onProgress({ phase: "weread_warn", message: `⛔ ${stopReason}` });
            break outerAccountLoop;
          }
          if (!retriedThisPage && isRetryableNetworkOrCdpError(res)) {
            retriedThisPage = true;
            consecutiveNetErrors++;
            if (consecutiveNetErrors >= 3 || signal?.aborted) {
              stoppedEarly = true;
              stopErrorKind = res.errorKind || classifyCdpOrNetworkError(res) || ERROR_KINDS.NETWORK_ERROR;
              stopReason = signal?.aborted ? "用户手动中止任务" : res.errMsg || "微信读书目录接口连续异常，已保留已获取目录";
              if (onProgress) onProgress({ phase: "weread_warn", message: `⚠️ ${stopReason}` });
              break outerAccountLoop;
            }
            await politeDelayAbortable(hasExplicitFastDelay ? recoveryDelayMs : Math.max(pageDelayMs * 2, 3000), signal);
            if (signal?.aborted) {
              stoppedEarly = true;
              stopErrorKind = ERROR_KINDS.ABORTED;
              stopReason = "用户手动中止任务";
              break outerAccountLoop;
            }
            if (!activeSession.isConnected?.()) {
              const rc =
                typeof activeSession.reconnect === "function"
                  ? await activeSession.reconnect({ autoLaunch: true, bringToFront: false, signal }).catch(() => ({ connected: false }))
                  : { connected: false };
              if (signal?.aborted) {
                stoppedEarly = true;
                stopErrorKind = ERROR_KINDS.ABORTED;
                stopReason = "用户手动中止任务";
                break outerAccountLoop;
              }
              if (!rc?.connected) {
                stoppedEarly = true;
                stopErrorKind = ERROR_KINDS.CDP_DISCONNECTED;
                stopReason = "浏览器 CDP 重连失败，已保留已获取目录";
                if (onProgress) onProgress({ phase: "weread_warn", message: `⚠️ ${stopReason}` });
                break outerAccountLoop;
              }
            }
            try {
              res = await activeSession.fetchArticlesPage(acc.bookId, offset, { signal });
            } catch (err2) {
              if (signal?.aborted || err2?.errorKind === ERROR_KINDS.ABORTED) {
                stoppedEarly = true;
                stopErrorKind = ERROR_KINDS.ABORTED;
                stopReason = "用户手动中止任务";
                break outerAccountLoop;
              }
              const kind2 = classifyCdpOrNetworkError(err2) || ERROR_KINDS.NETWORK_ERROR;
              if (kind2 === ERROR_KINDS.VERIFY_REQUIRED) {
                verifyRequired = true;
                rateLimited = false;
              } else if (kind2 === ERROR_KINDS.AUTH_EXPIRED) {
                needsLogin = true;
              }
              stoppedEarly = true;
              stopErrorKind = kind2;
              stopReason = err2?.message || "微信读书目录接口重试失败，已保留已获取目录";
              if (onProgress) onProgress({ phase: "weread_warn", message: `⚠️ ${stopReason}` });
              break outerAccountLoop;
            }
          }
          if (!res.ok) {
            if (checkVerify(res)) {
              verifyRequired = true;
              rateLimited = false;
              stopErrorKind = ERROR_KINDS.VERIFY_REQUIRED;
            } else if (checkAuth(res)) {
              needsLogin = true;
              stopErrorKind = ERROR_KINDS.AUTH_EXPIRED;
            } else if (checkRate(res)) {
              rateLimited = true;
              softRateLimit = Boolean(res.softRateLimit);
              stopErrorKind = ERROR_KINDS.RATE_LIMIT;
            } else {
              if (res.probeFailed) probeFailed = true;
              stopErrorKind = res.errorKind || classifyCdpOrNetworkError(res) || null;
            }
            stoppedEarly = true;
            stopReason = res.errMsg || "微信读书目录接口请求失败";
            if (onProgress) {
              onProgress({ phase: "weread_warn", message: `⚠️ ${stopReason}` });
            }
            break outerAccountLoop;
          }
        }

        consecutiveNetErrors = 0;

        const parsed = parseWeReadArticlesResponse(res.data, {
          bookId: acc.bookId,
          accountHint: acc.accountName,
        });

        if (parsed.rawGroupCount === 0) {
          if (onProgress) {
            onProgress({
              phase: "weread_list",
              message: `${acc.accountName || acc.bookId} 已到达历史末尾（共翻 ${page - 1} 页，命中 ${accCount} 篇）`,
            });
          }
          break;
        }

        offset += parsed.rawGroupCount;

        // Backfill real account name from WeRead response
        if (parsed.items[0]?.account && parsed.items[0].account !== "未知公众号" && !acc.accountName) {
          acc.accountName = parsed.items[0].account;
          if (saveAccounts) {
            await saveWeReadAccount(acc);
          }
        }

        if (page < effectiveStartPage) {
          if (onProgress) {
            onProgress({
              phase: "weread_list",
              message: `跳过第 ${page} 页（当前设置从第 ${effectiveStartPage} 页开始，offset=${offset}）`,
            });
          }
          continue;
        }

        let oldestDateInPage = "";
        let allOlderThanFrom = Boolean(dateFrom) && parsed.items.length > 0;
        let addedThisPage = 0;

        for (const item of parsed.items) {
          if (item.date && (!oldestDateInPage || item.date < oldestDateInPage)) {
            oldestDateInPage = item.date;
          }
          if (dateFrom && item.date && item.date >= dateFrom) {
            allOlderThanFrom = false;
          } else if (dateFrom && !item.date) {
            allOlderThanFrom = false;
          }

          if (seenReviewIds.has(item.reviewId)) continue;
          seenReviewIds.add(item.reviewId);

          if (dateFrom && item.date && item.date < dateFrom) continue;
          if (dateTo && item.date && item.date > dateTo) continue;
          if (minReads > 0 && item.readNum < minReads) continue;
          if (onlyOriginal && !item.isOriginal) continue;

          const uid = parseWechatUrlIdentity(item.url);
          const itemMetaProbe = {
            reviewId: item.reviewId,
            sourceUrl: uid.canonicalUrl || item.url,
            articleKey: uid.articleKey || "",
            account: item.account,
            date: item.date,
            publishedAt: item.publishedAt || "",
            title: item.title,
          };
          const dup = activeStore.findDuplicate({
            meta: itemMetaProbe,
            contentHash: "",
          });
          const emptyHit = activeStore.findKnownEmpty(itemMetaProbe);

          allMatched.push({
            ...item,
            biz: acc.biz || "",
            alreadyArchived: Boolean(dup.duplicate),
            alreadyEmpty: Boolean(emptyHit.knownEmpty),
          });
          addedThisPage++;
          accCount++;

          if (allMatched.length >= effectiveMaxArticles) break;
        }

        if (onProgress) {
          onProgress({
            phase: "weread_list",
            message: `${acc.accountName || acc.bookId} 第 ${page} 页完成（本页命中 ${addedThisPage} 篇，累计 ${allMatched.length} 篇${oldestDateInPage ? `，已回溯至 ${oldestDateInPage}` : ""}）`,
          });
        }

        if (allMatched.length >= effectiveMaxArticles) {
          if (onProgress) {
            onProgress({
              phase: "weread_list",
              message: `已达到单次最大篇数上限 (${effectiveMaxArticles} 篇)，停止继续翻页`,
            });
          }
          break;
        }

        if (allOlderThanFrom) {
          if (onProgress) {
            onProgress({
              phase: "weread_list",
              message: `本页文章已全部早于起始日期 ${dateFrom}，提前结束翻页`,
            });
          }
          break;
        }
      }

      acc.articleCount = accCount;
    }

    const archivedCount = allMatched.filter((x) => x.alreadyArchived).length;
    const emptyCount = allMatched.filter((x) => !x.alreadyArchived && x.alreadyEmpty).length;
    const newCount = allMatched.length - archivedCount - emptyCount;

    return {
      kind: "weread_inspect",
      needsLogin,
      verifyRequired,
      rateLimited,
      softRateLimit,
      probeFailed,
      stopErrorKind,
      accounts,
      articleCount: allMatched.length,
      newCount,
      archivedCount,
      emptyCount,
      articles: allMatched,
      urls: allMatched.map((x) => x.url).filter(Boolean),
      warnings,
      stoppedEarly,
      stopReason,
    };
  } finally {
    if (ownSession) activeSession.close();
  }
}

/**
 * Full WeRead sync: catalog pagination (or prefetched list) -> /web/mp/content HTML -> clean Markdown + dedup + index
 */
export async function syncWeReadAccounts(inputs, options = {}) {
  const result = await _syncWeReadAccountsImpl(inputs, options);
  if (
    result &&
    !result.skippedCooldown &&
    !result.blockedByBreaker &&
    (result.verifyRequired || result.stopErrorKind === ERROR_KINDS.VERIFY_REQUIRED)
  ) {
    await recordWeReadVerifyBreaker(result, {
      outputDir: path.resolve(options?.outputDir || DEFAULT_OUTPUT_DIR),
      subscriptionsPath: options?.subscriptionsPath || "",
    }).catch(() => {});
  }
  return result;
}

async function _syncWeReadAccountsImpl(
  inputs,
  {
    outputDir = DEFAULT_OUTPUT_DIR,
    subscriptionsPath = "",
    dateFrom = "",
    dateTo = "",
    minReads = 0,
    minWords = 0,
    onlyOriginal = false,
    maxArticles = 200,
    maxPages = 50,
    startPage = 1,
    delayMs = 2500,
    downloadImages = false,
    force = false,
    extraTags = [],
    includeDatePrefix = true,
    includeYaml = true,
    saveMd = true,
    saveHtml = false,
    saveJson = false,
    saveJsonl = false,
    dailyLimit = DEFAULT_DAILY_WEREAD_LIMIT,
    prefetchedItems = null,
    session = null,
    quotaPath = "",
    saveAccounts = true,
    signal = null,
    onProgress = null,
  } = {}
) {
  const resolvedOutDir = path.resolve(outputDir || DEFAULT_OUTPUT_DIR);
  const breaker = await readActiveWeReadBreaker({
    outputDir: resolvedOutDir,
    subscriptionsPath,
    signal,
  });
  if (breaker.active) {
    if (onProgress) {
      onProgress({ phase: "weread_warn", message: `⏳ ${breaker.message}` });
    }
    const errKind =
      breaker.stopErrorKind ||
      (breaker.verifyPaused ? ERROR_KINDS.VERIFY_REQUIRED : ERROR_KINDS.RATE_LIMIT);
    return {
      channel: "weread",
      needsLogin: false,
      probeFailed: false,
      verifyRequired: Boolean(breaker.verifyPaused),
      rateLimited: Boolean(!breaker.verifyPaused && breaker.cooldownActive),
      blockedByBreaker: true,
      skippedCooldown: true,
      cooldownUntil: breaker.cooldownUntil || "",
      cooldownReason: breaker.cooldownReason || "",
      reason: breaker.message,
      errorKind: errKind,
      stopErrorKind: errKind,
      accounts: [],
      outputDir: resolvedOutDir,
      indexFile: path.join(resolvedOutDir, "00_文章索引.md"),
      totalInputs: 0,
      saved: 0,
      updated: 0,
      skipped: 0,
      filteredOut: 0,
      errors: 0,
      stoppedEarly: true,
      stopReason: breaker.message,
      dailyQuota: null,
      items: [],
    };
  }

  const store = new ArticleIndexStore(outputDir);
  await store.load({ signal });

  const quotaOpts = quotaPath ? { quotaPath } : {};
  const parsedDailyLimit =
    dailyLimit === undefined || dailyLimit === null || (typeof dailyLimit === "string" && dailyLimit.trim() === "")
      ? NaN
      : Number(dailyLimit);
  const effectiveDailyLimit = Number.isFinite(parsedDailyLimit)
    ? Math.max(0, Math.floor(parsedDailyLimit))
    : DEFAULT_DAILY_WEREAD_LIMIT;
  let quotaState = await getDailyWeReadQuota(store.outputDir, { ...quotaOpts, signal });
  let warnedQuotaNear = false;

  const preCooldown = await checkWeReadInputsCooldownPreflight({
    inputs,
    prefetchedItems,
    outputDir: store.outputDir,
    subscriptionsPath,
    store,
    signal,
  });
  if (preCooldown.allBlocked) {
    if (onProgress) {
      onProgress({ phase: "weread_warn", message: `⏳ ${preCooldown.reason}` });
    }
    const errKind = preCooldown.anyVerifyPaused ? ERROR_KINDS.VERIFY_REQUIRED : ERROR_KINDS.RATE_LIMIT;
    return {
      channel: "weread",
      needsLogin: false,
      probeFailed: false,
      verifyRequired: Boolean(preCooldown.anyVerifyPaused),
      rateLimited: !preCooldown.anyVerifyPaused,
      skippedCooldown: true,
      cooldownUntil: preCooldown.maxCooldownUntil,
      cooldownReason: preCooldown.reason,
      errorKind: errKind,
      stopErrorKind: errKind,
      accounts: [],
      outputDir: store.outputDir,
      indexFile: store.indexMdPath,
      totalInputs: 0,
      saved: 0,
      updated: 0,
      skipped: 0,
      filteredOut: 0,
      errors: 0,
      stoppedEarly: true,
      stopReason: preCooldown.reason,
      dailyQuota: quotaState,
      items: [],
    };
  }
  const effectivePrefetchedItems =
    Array.isArray(prefetchedItems) && prefetchedItems.length > 0
      ? preCooldown.remainingPrefetched || prefetchedItems
      : prefetchedItems;
  if (preCooldown.blockedEntries?.length > 0 && onProgress) {
    for (const w of preCooldown.warnings) {
      onProgress({ phase: "weread_warn", message: `⏳ ${w}` });
    }
  }

  if (effectiveDailyLimit > 0 && quotaState.contentFetches >= effectiveDailyLimit) {
    const stopReason = `今日微信读书正文拉取已达单日安全上限（${quotaState.contentFetches}/${effectiveDailyLimit} 篇），已自动停止以防触发 -2041 安全校验/封控。建议明天再继续（单日建议不超过 1200~1500 篇；如需调整可修改「每日安全上限」）。`;
    if (onProgress) {
      onProgress({ phase: "weread_warn", message: `⛔ ${stopReason}` });
    }
    return {
      channel: "weread",
      outputDir: store.outputDir,
      indexFile: store.indexMdPath,
      totalInputs: 0,
      saved: 0,
      updated: 0,
      skipped: 0,
      filteredOut: 0,
      errors: 0,
      needsLogin: false,
      verifyRequired: false,
      rateLimited: false,
      probeFailed: false,
      stopErrorKind: ERROR_KINDS.QUOTA_EXCEEDED,
      stoppedEarly: true,
      stopReason,
      dailyQuota: quotaState,
      items: [],
    };
  }

  const ownSession = !session;
  const activeSession = session || new WeReadSession();
  const hasExplicitFastDelay = delayMs !== undefined && delayMs !== null && Number(delayMs) < 100;
  const effDelayMs = hasExplicitFastDelay ? Math.max(0, Number(delayMs) || 0) : Math.max(0, Number(delayMs) || 2500);
  const recoveryDelayMs = hasExplicitFastDelay ? Math.max(5, Number(delayMs) || 5) : Math.max(effDelayMs, 2500);
  const netRetryDelayMs = hasExplicitFastDelay ? Math.max(5, Number(delayMs) || 5) : Math.max(effDelayMs * 2, 4000);
  const softRateCoolMs = hasExplicitFastDelay ? Math.max(5, Number(delayMs) || 5) : Math.max(effDelayMs * 3, 12000);

  const probeWeReadLogin = async () => {
    try {
      return await activeSession.checkLogin({ probeApi: true, signal });
    } catch (err) {
      if (signal?.aborted || err?.errorKind === ERROR_KINDS.ABORTED || err?.code === ERROR_KINDS.ABORTED) {
        return {
          loggedIn: false,
          verified: false,
          probeFailed: false,
          aborted: true,
          errorKind: ERROR_KINDS.ABORTED,
          errMsg: "用户手动中止任务",
        };
      }
      return {
        loggedIn: false,
        verified: false,
        probeFailed: true,
        transientError: String(err?.message || err),
        errorKind: classifyCdpOrNetworkError(err) || ERROR_KINDS.CDP_DISCONNECTED,
      };
    }
  };

  try {
    if (ownSession) {
      if (onProgress) onProgress({ phase: "weread_list", message: "正在连接本地微信读书浏览器会话..." });
      let conn = null;
      try {
        conn = await activeSession.connect({ autoLaunch: true, bringToFront: false, signal });
      } catch {
        conn = { connected: false };
      }
      if (!conn?.connected && !signal?.aborted) {
        try {
          conn = await activeSession.reconnect({ autoLaunch: true, bringToFront: false, signal });
        } catch {
          conn = { connected: false };
        }
      }
      if (!conn?.connected) {
        const wasAborted = Boolean(signal?.aborted);
        return {
          channel: "weread",
          needsLogin: false,
          probeFailed: !wasAborted,
          verifyRequired: false,
          rateLimited: false,
          errorKind: wasAborted ? ERROR_KINDS.ABORTED : ERROR_KINDS.CDP_DISCONNECTED,
          stopErrorKind: wasAborted ? ERROR_KINDS.ABORTED : ERROR_KINDS.CDP_DISCONNECTED,
          outputDir: store.outputDir,
          indexFile: store.indexMdPath,
          totalInputs: 0,
          saved: 0,
          updated: 0,
          skipped: 0,
          filteredOut: 0,
          errors: 0,
          stoppedEarly: true,
          stopReason: wasAborted ? "用户手动中止任务" : "连接本地微信读书浏览器 CDP 会话失败",
          dailyQuota: quotaState,
          items: [],
        };
      }
    }

    let login = await probeWeReadLogin();
    if (signal?.aborted || login.aborted || login.errorKind === ERROR_KINDS.ABORTED) {
      return {
        channel: "weread",
        needsLogin: false,
        probeFailed: false,
        verifyRequired: false,
        rateLimited: false,
        errorKind: ERROR_KINDS.ABORTED,
        stopErrorKind: ERROR_KINDS.ABORTED,
        outputDir: store.outputDir,
        indexFile: store.indexMdPath,
        totalInputs: 0,
        saved: 0,
        updated: 0,
        skipped: 0,
        filteredOut: 0,
        errors: 0,
        stoppedEarly: true,
        stopReason: "用户手动中止任务",
        dailyQuota: quotaState,
        items: [],
      };
    }
    if (login.verifyRequired || login.errorKind === ERROR_KINDS.VERIFY_REQUIRED) {
      return {
        channel: "weread",
        needsLogin: false,
        probeFailed: true,
        verifyRequired: true,
        rateLimited: false,
        errorKind: ERROR_KINDS.VERIFY_REQUIRED,
        stopErrorKind: ERROR_KINDS.VERIFY_REQUIRED,
        outputDir: store.outputDir,
        indexFile: store.indexMdPath,
        totalInputs: 0,
        saved: 0,
        updated: 0,
        skipped: 0,
        filteredOut: 0,
        errors: 0,
        stoppedEarly: true,
        stopReason: login.errMsg || login.transientError || "触发安全校验 (-2041 / 环境异常)",
        dailyQuota: quotaState,
        items: [],
      };
    }
    if (login.rateLimited || login.errorKind === ERROR_KINDS.RATE_LIMIT) {
      return {
        channel: "weread",
        needsLogin: false,
        probeFailed: true,
        verifyRequired: false,
        rateLimited: true,
        errorKind: ERROR_KINDS.RATE_LIMIT,
        stopErrorKind: ERROR_KINDS.RATE_LIMIT,
        outputDir: store.outputDir,
        indexFile: store.indexMdPath,
        totalInputs: 0,
        saved: 0,
        updated: 0,
        skipped: 0,
        filteredOut: 0,
        errors: 0,
        stoppedEarly: true,
        stopReason: login.errMsg || login.transientError || "触发微信读书接口限速 (429 / -2013)",
        dailyQuota: quotaState,
        items: [],
      };
    }
    if (!login.loggedIn && login.probeFailed && login.errCode !== 403 && !signal?.aborted) {
      if (onProgress) {
        onProgress({
          phase: "weread_warn",
          message: `⚠️ 微信读书连接探测受网络/CDP 波动影响（${login.transientError || "探测异常"}），正在尝试恢复连接后重试...`,
        });
      }
        try {
          if (
            typeof activeSession.reconnect === "function" &&
            (ownSession ||
              !activeSession.isConnected?.() ||
              login.errorKind === ERROR_KINDS.CDP_DISCONNECTED ||
              login.errorKind === ERROR_KINDS.CDP_TIMEOUT)
          ) {
            await activeSession.reconnect({ autoLaunch: true, bringToFront: false, signal });
          } else if (typeof activeSession.ensureConnected === "function") {
            await activeSession.ensureConnected({ autoLaunch: true, bringToFront: false, signal });
          }
        } catch {}
        login = await probeWeReadLogin();
        if (signal?.aborted || login.aborted || login.errorKind === ERROR_KINDS.ABORTED) {
          return {
            channel: "weread",
            needsLogin: false,
            probeFailed: false,
            verifyRequired: false,
            rateLimited: false,
            errorKind: ERROR_KINDS.ABORTED,
            stopErrorKind: ERROR_KINDS.ABORTED,
            outputDir: store.outputDir,
            indexFile: store.indexMdPath,
            totalInputs: 0,
            saved: 0,
            updated: 0,
            skipped: 0,
            filteredOut: 0,
            errors: 0,
            stoppedEarly: true,
            stopReason: "用户手动中止任务",
            dailyQuota: quotaState,
            items: [],
          };
        }
    }

    if (login.verifyRequired || login.errorKind === ERROR_KINDS.VERIFY_REQUIRED) {
      return {
        channel: "weread",
        needsLogin: false,
        probeFailed: true,
        verifyRequired: true,
        rateLimited: false,
        errorKind: ERROR_KINDS.VERIFY_REQUIRED,
        stopErrorKind: ERROR_KINDS.VERIFY_REQUIRED,
        outputDir: store.outputDir,
        indexFile: store.indexMdPath,
        totalInputs: 0,
        saved: 0,
        updated: 0,
        skipped: 0,
        filteredOut: 0,
        errors: 0,
        stoppedEarly: true,
        stopReason: login.errMsg || login.transientError || "触发安全校验 (-2041 / 环境异常)",
        dailyQuota: quotaState,
        items: [],
      };
    }
    if (login.rateLimited || login.errorKind === ERROR_KINDS.RATE_LIMIT) {
      return {
        channel: "weread",
        needsLogin: false,
        probeFailed: true,
        verifyRequired: false,
        rateLimited: true,
        errorKind: ERROR_KINDS.RATE_LIMIT,
        stopErrorKind: ERROR_KINDS.RATE_LIMIT,
        outputDir: store.outputDir,
        indexFile: store.indexMdPath,
        totalInputs: 0,
        saved: 0,
        updated: 0,
        skipped: 0,
        filteredOut: 0,
        errors: 0,
        stoppedEarly: true,
        stopReason: login.errMsg || login.transientError || "触发微信读书接口限速 (429 / -2013)",
        dailyQuota: quotaState,
        items: [],
      };
    }

    if (!login.loggedIn && login.probeFailed) {
      return {
        channel: "weread",
        needsLogin: false,
        probeFailed: true,
        verifyRequired: false,
        rateLimited: false,
        errorKind: login.errorKind || ERROR_KINDS.NETWORK_ERROR,
        stopErrorKind: login.errorKind || ERROR_KINDS.NETWORK_ERROR,
        outputDir: store.outputDir,
        indexFile: store.indexMdPath,
        totalInputs: 0,
        saved: 0,
        updated: 0,
        skipped: 0,
        filteredOut: 0,
        errors: 0,
        stoppedEarly: true,
        stopReason: login.transientError || "微信读书连接探测失败，请检查网络或浏览器窗口",
        dailyQuota: quotaState,
        items: [],
      };
    }

    if (!login.loggedIn) {
      const stopReason = login.expired
        ? login.errMsg || "微信读书登录已过期，请点击「登录微信读书」重新微信扫码"
        : "尚未登录微信读书，请先点击「登录微信读书」在弹出的 Edge 窗口中微信扫码登录";
      return {
        channel: "weread",
        needsLogin: true,
        probeFailed: false,
        verifyRequired: false,
        rateLimited: false,
        stopErrorKind: ERROR_KINDS.AUTH_EXPIRED,
        outputDir: store.outputDir,
        indexFile: store.indexMdPath,
        totalInputs: 0,
        saved: 0,
        updated: 0,
        skipped: 0,
        filteredOut: 0,
        errors: 0,
        stoppedEarly: true,
        stopReason,
        dailyQuota: quotaState,
        items: [],
      };
    }

    if (login.loggedIn && login.probeFailed) {
      if (onProgress) {
        onProgress({
          phase: "weread_warn",
          message: `⚠️ 会话实时探测受网络波动影响（${login.transientError || "探测异常"}），尝试继续同步...`,
        });
      }
      if (
        (login.errorKind === ERROR_KINDS.CDP_TIMEOUT || !activeSession.isConnected?.()) &&
        typeof activeSession.ensureConnected === "function"
      ) {
        await activeSession.ensureConnected({ autoLaunch: true, bringToFront: false, signal }).catch(() => {});
      }
    }

    let candidates = [];
    let accounts = [];
    let catalogStoppedEarly = false;
    let catalogStopReason = "";
    let catalogNeedsLogin = false;
    let catalogVerifyRequired = false;
    let catalogRateLimited = false;
    let catalogSoftRateLimit = false;
    let catalogProbeFailed = false;
    let catalogStopErrorKind = null;
    let didCatalogFetch = false;

    if (Array.isArray(effectivePrefetchedItems) && effectivePrefetchedItems.length > 0) {
      candidates = effectivePrefetchedItems.slice(0, Math.max(1, Number(maxArticles) || 200));
      if (onProgress) {
        onProgress({
          phase: "weread_list",
          message: `复用已解析的微信读书目录（共 ${candidates.length} 篇），直接开始拉取正文清洗...`,
        });
      }
    } else {
      didCatalogFetch = true;
      const inspected = await inspectWeReadAccounts(inputs, {
        outputDir: store.outputDir,
        subscriptionsPath,
        dateFrom,
        dateTo,
        minReads,
        onlyOriginal,
        maxArticles,
        maxPages,
        startPage,
        delayMs,
        session: activeSession,
        store,
        saveAccounts,
        signal,
        onProgress,
      });
      candidates = inspected.articles || [];
      accounts = inspected.accounts || [];
      catalogStoppedEarly = Boolean(inspected.stoppedEarly);
      catalogStopReason = inspected.stopReason || "";
      catalogNeedsLogin = Boolean(inspected.needsLogin);
      catalogVerifyRequired = Boolean(inspected.verifyRequired);
      catalogRateLimited = Boolean(inspected.rateLimited);
      catalogSoftRateLimit = Boolean(inspected.softRateLimit);
      catalogProbeFailed = Boolean(inspected.probeFailed);
      catalogStopErrorKind = inspected.stopErrorKind || null;
      if (candidates.length === 0) {
        return {
          channel: "weread",
          needsLogin: catalogNeedsLogin,
          verifyRequired: catalogVerifyRequired,
          rateLimited: catalogRateLimited,
          softRateLimit: catalogSoftRateLimit,
          skippedCooldown: Boolean(inspected.skippedCooldown),
          ...(inspected.cooldownUntil ? { cooldownUntil: inspected.cooldownUntil } : {}),
          ...(inspected.cooldownReason ? { cooldownReason: inspected.cooldownReason } : {}),
          probeFailed: Boolean(login.probeFailed || catalogProbeFailed),
          errorKind: catalogStopErrorKind,
          stopErrorKind: catalogStopErrorKind,
          accounts,
          outputDir: store.outputDir,
          indexFile: store.indexMdPath,
          totalInputs: 0,
          saved: 0,
          updated: 0,
          skipped: 0,
          filteredOut: 0,
          errors: 0,
          stoppedEarly: catalogStoppedEarly,
          stopReason: catalogStopReason || "未在指定筛选条件下找到可下载的文章",
          dailyQuota: quotaState,
          items: [],
        };
      }
    }

    const summary = {
      channel: "weread",
      accounts,
      outputDir: store.outputDir,
      indexFile: store.indexMdPath,
      totalInputs: candidates.length,
      saved: 0,
      updated: 0,
      skipped: 0,
      filteredOut: 0,
      errors: 0,
      needsLogin: catalogNeedsLogin,
      verifyRequired: catalogVerifyRequired,
      rateLimited: catalogRateLimited,
      softRateLimit: catalogSoftRateLimit,
      probeFailed: Boolean(login.probeFailed || catalogProbeFailed),
      stopErrorKind: catalogStopErrorKind,
      stoppedEarly: catalogStoppedEarly,
      stopReason: catalogStopReason,
      dailyQuota: quotaState,
      items: [],
    };

    let fetchedContentCount = 0;
    let metadataEnrichedCount = 0;
    let emptyRecordedCount = 0;
    let consecutiveNetErrors = 0;
    let consecutiveRateLimits = 0;
    const nextRestInterval = () => 28 + Math.floor(Math.random() * 15);
    let nextBatchRestAt = nextRestInterval();

    const recordBlockedBreak = (item, reasonKey, reasonMsg, errorKind, flags = {}) => {
      summary.stoppedEarly = true;
      summary.stopReason = reasonMsg;
      summary.stopErrorKind = errorKind;
      if (flags.needsLogin) summary.needsLogin = true;
      if (flags.verifyRequired) summary.verifyRequired = true;
      if (flags.rateLimited) {
        summary.rateLimited = true;
        summary.softRateLimit = Boolean(flags.softRateLimit);
      }
      summary.errors++;
      summary.items.push({
        reviewId: item.reviewId,
        ...(item.bookId ? { bookId: item.bookId } : {}),
        url: item.url,
        status: "blocked",
        title: item.title,
        reason: reasonKey,
        message: reasonMsg,
      });
      if (onProgress) {
        onProgress({
          index: flags.index,
          total: candidates.length,
          url: item.url,
          status: "blocked",
          title: item.title,
          message: reasonMsg,
        });
      }
    };

    try {
      const skipContentLoop =
        catalogVerifyRequired ||
        catalogRateLimited ||
        catalogNeedsLogin ||
        catalogStoppedEarly;
      if (skipContentLoop) {
        summary.stoppedEarly = true;
        if (onProgress && summary.stopReason) {
          onProgress({ phase: "weread_warn", message: `⛔ ${summary.stopReason}` });
        }
      }
      for (let i = 0; !skipContentLoop && i < candidates.length; i++) {
        if (signal?.aborted) {
          summary.stoppedEarly = true;
          summary.stopErrorKind = ERROR_KINDS.ABORTED;
          summary.stopReason = "用户手动中止任务";
          break;
        }

        const item = candidates[i];
        const uid = parseWechatUrlIdentity(item.url || "");
        const probeMeta = {
          reviewId: item.reviewId || "",
          sourceUrl: uid.canonicalUrl || item.url || "",
          articleKey: uid.articleKey || "",
          account: item.account || "",
          date: item.date || "",
          publishedAt: item.publishedAt || "",
          title: item.title || "",
        };

        // Instant local dedup & known-empty skip check BEFORE calling /web/mp/content
        if (!force) {
          const preDup = store.findDuplicate({
            meta: probeMeta,
            contentHash: "",
          });
          if (preDup.duplicate) {
            if (
              store.enrichExistingMetadata(preDup.existing, {
                reviewId: item.reviewId,
                wereadBookId: item.bookId,
                readNum: item.readNum,
                likeNum: item.likeNum,
                summary: item.summary,
              })
            ) {
              metadataEnrichedCount++;
            }
            summary.skipped++;
            summary.items.push({
              reviewId: item.reviewId,
              url: item.url,
              status: "skipped",
              title: preDup.existing.title || item.title,
              date: preDup.existing.date || item.date,
              reason: `duplicate:${preDup.reason}`,
              relativePath: preDup.existing.relative_path,
            });
            if (onProgress) {
              onProgress({
                index: i + 1,
                total: candidates.length,
                url: item.url,
                status: "skipped",
                title: preDup.existing.title || item.title,
                date: preDup.existing.date || item.date,
                reason: `duplicate:${preDup.reason}`,
              });
            }
            continue;
          }

          const knownEmpty = store.findKnownEmpty(probeMeta);
          if (knownEmpty.knownEmpty) {
            summary.skipped++;
            summary.items.push({
              reviewId: item.reviewId,
              url: item.url,
              status: "skipped",
              title: item.title || knownEmpty.entry?.title || "",
              date: item.date || knownEmpty.entry?.date || "",
              reason: `known_empty:${knownEmpty.reason}`,
            });
            if (onProgress) {
              onProgress({
                index: i + 1,
                total: candidates.length,
                url: item.url,
                status: "skipped",
                title: item.title || knownEmpty.entry?.title || "",
                date: item.date || knownEmpty.entry?.date || "",
                reason: `known_empty:${knownEmpty.reason}`,
              });
            }
            continue;
          }
        }

        if (fetchedContentCount > 0 || didCatalogFetch) {
          // Randomized batch rest (every 28–42 downloads for 12–25s) to reduce robotic cadence
          if (fetchedContentCount > 0 && fetchedContentCount >= nextBatchRestAt) {
            const restMs = 12000 + Math.floor(Math.random() * 13001);
            if (onProgress) {
              onProgress({
                phase: "weread_list",
                message: `已连续拉取 ${fetchedContentCount} 篇正文，主动休息 ${Math.round(restMs / 1000)} 秒以防触发微信读书连接限速...`,
              });
            }
            await abortableSleep(restMs, signal);
            nextBatchRestAt = fetchedContentCount + nextRestInterval();
          } else {
            await politeDelayAbortable(effDelayMs, signal);
          }
          if (signal?.aborted) {
            summary.stoppedEarly = true;
            summary.stopErrorKind = ERROR_KINDS.ABORTED;
            summary.stopReason = "用户手动中止任务";
            break;
          }
        }

        // Enforce and atomically reserve daily safe quota before making each actual /web/mp/content network request
        let reservation;
        try {
          reservation = await reserveDailyWeReadQuota(effectiveDailyLimit, 1, store.outputDir, {
            ...quotaOpts,
            signal,
          });
        } catch (err) {
          if (signal?.aborted || err?.code === ERROR_KINDS.ABORTED || err?.errorKind === ERROR_KINDS.ABORTED) {
            summary.stoppedEarly = true;
            summary.stopErrorKind = ERROR_KINDS.ABORTED;
            summary.stopReason = "用户手动中止任务";
            break;
          }
          throw err;
        }
        quotaState = reservation;
        summary.dailyQuota = quotaState;
        if (reservation.exceeded) {
          summary.stoppedEarly = true;
          summary.stopErrorKind = ERROR_KINDS.QUOTA_EXCEEDED;
          summary.stopReason = `今日微信读书正文拉取已达单日安全上限（${quotaState.contentFetches}/${effectiveDailyLimit} 篇），已自动停机保护账号并保存已完成归档。建议明天再继续（单日建议不超过 1200~1500 篇）。`;
          if (onProgress) {
            onProgress({ phase: "weread_warn", message: `⛔ ${summary.stopReason}` });
          }
          break;
        }
        if (effectiveDailyLimit > 0 && !warnedQuotaNear && quotaState.contentFetches >= Math.floor(effectiveDailyLimit * 0.8)) {
          warnedQuotaNear = true;
          if (onProgress) {
            onProgress({
              phase: "weread_warn",
              message: `⚠️ 安全提醒：今日已拉取 ${quotaState.contentFetches}/${effectiveDailyLimit} 篇，接近单日安全上限（单日超过约 1500 篇极易触发 -2041 校验）。`,
            });
          }
        }

        let activeReservation = reservation;
        fetchedContentCount++;
        let contentRes = null;
        let retriedThisItem = false;
        let countedNetErrorThisItem = false;
        let didCountableAttempt = false;
        let itemThrewAndHandled = false;

        const refundReservedQuotaIfUncounted = async () => {
          if (!didCountableAttempt && activeReservation?.reserved) {
            const cleanupAc = signal?.aborted ? new AbortController() : null;
            const cleanupTimer = cleanupAc
              ? setTimeout(() => cleanupAc.abort(new Error("quota_release_cleanup_timeout")), 2000)
              : null;
            try {
              quotaState = await releaseDailyWeReadQuota(1, store.outputDir, {
                ...quotaOpts,
                expectedDate: activeReservation.date || "",
                signal: cleanupAc ? cleanupAc.signal : signal,
                ...(cleanupAc ? { maxWaitMs: 2000 } : {}),
              }).catch(() => quotaState);
              summary.dailyQuota = quotaState;
            } finally {
              if (cleanupTimer) clearTimeout(cleanupTimer);
            }
          }
        };

        const reserveRetryQuotaIfNeeded = async () => {
          if (!didCountableAttempt) return true;
          let retryRes;
          try {
            retryRes = await reserveDailyWeReadQuota(effectiveDailyLimit, 1, store.outputDir, {
              ...quotaOpts,
              signal,
            });
          } catch (err) {
            if (signal?.aborted || err?.code === ERROR_KINDS.ABORTED || err?.errorKind === ERROR_KINDS.ABORTED) {
              summary.stoppedEarly = true;
              summary.stopErrorKind = ERROR_KINDS.ABORTED;
              summary.stopReason = "用户手动中止任务";
              return false;
            }
            throw err;
          }
          quotaState = retryRes;
          summary.dailyQuota = quotaState;
          if (retryRes.exceeded) {
            summary.stoppedEarly = true;
            summary.stopErrorKind = ERROR_KINDS.QUOTA_EXCEEDED;
            summary.stopReason = `今日微信读书正文拉取已达单日安全上限（${quotaState.contentFetches}/${effectiveDailyLimit} 篇），已自动停机保护账号并保存已完成归档。建议明天再继续（单日建议不超过 1200~1500 篇）。`;
            if (onProgress) {
              onProgress({ phase: "weread_warn", message: `⛔ ${summary.stopReason}` });
            }
            return false;
          }
          activeReservation = retryRes;
          didCountableAttempt = false;
          return true;
        };

        const onBeforeAuthRenewRetry = async () => {
          didCountableAttempt = true;
          return await reserveRetryQuotaIfNeeded();
        };

        const handleThrownContentErr = async (err) => {
          if (signal?.aborted || err?.errorKind === ERROR_KINDS.ABORTED) {
            summary.stoppedEarly = true;
            summary.stopErrorKind = ERROR_KINDS.ABORTED;
            summary.stopReason = "用户手动中止任务";
            return "break";
          }
          const kind = classifyCdpOrNetworkError(err);
          if (kind !== ERROR_KINDS.CDP_DISCONNECTED && kind !== ERROR_KINDS.ABORTED) {
            didCountableAttempt = true;
          }
          if (kind === ERROR_KINDS.VERIFY_REQUIRED) {
            recordBlockedBreak(
              item,
              "weread_verify_required",
              err?.message || "触发安全校验 (-2041 / 环境异常)",
              ERROR_KINDS.VERIFY_REQUIRED,
              { index: i + 1, verifyRequired: true, rateLimited: false }
            );
            return "break";
          }
          if (kind === ERROR_KINDS.AUTH_EXPIRED) {
            recordBlockedBreak(
              item,
              "weread_auth_expired",
              err?.message || "微信读书登录已过期，请重新扫码",
              ERROR_KINDS.AUTH_EXPIRED,
              { index: i + 1, needsLogin: true }
            );
            return "break";
          }
          if (!retriedThisItem && isRetryableNetworkOrCdpError(err)) {
            if (!countedNetErrorThisItem) {
              consecutiveNetErrors++;
              countedNetErrorThisItem = true;
            }
            if (consecutiveNetErrors >= 3) {
              recordBlockedBreak(
                item,
                "weread_connection_closed",
                `连续 ${consecutiveNetErrors} 次网络/CDP 异常（${err?.message || kind}），已自动熔断并保存已完成归档。`,
                kind || ERROR_KINDS.NETWORK_ERROR,
                { index: i + 1 }
              );
              return "break";
            }
            if (onProgress) {
              onProgress({
                phase: "weread_warn",
                message: `[${i + 1}/${candidates.length}] ⚠️ 正文拉取异常（${err?.message || kind}），正在重连会话并重试本篇...`,
              });
            }
            await politeDelayAbortable(recoveryDelayMs, signal);
            if (signal?.aborted) {
              summary.stoppedEarly = true;
              summary.stopErrorKind = ERROR_KINDS.ABORTED;
              summary.stopReason = "用户手动中止任务";
              return "break";
            }
            let conn = null;
            try {
              conn =
                typeof activeSession.reconnect === "function"
                  ? await activeSession.reconnect({ autoLaunch: true, bringToFront: false, signal })
                  : typeof activeSession.ensureConnected === "function"
                  ? await activeSession.ensureConnected({ autoLaunch: true, bringToFront: false, signal })
                  : { connected: false };
            } catch {
              conn = null;
            }
            if (signal?.aborted) {
              summary.stoppedEarly = true;
              summary.stopErrorKind = ERROR_KINDS.ABORTED;
              summary.stopReason = "用户手动中止任务";
              return "break";
            }
            if (!conn?.connected) {
              recordBlockedBreak(
                item,
                "weread_cdp_disconnected",
                "浏览器 CDP 重连失败，已自动熔断并保存已完成归档",
                ERROR_KINDS.CDP_DISCONNECTED,
                { index: i + 1 }
              );
              return "break";
            }
            if (typeof activeSession.ensureFreshSession === "function") {
              const fresh = await activeSession.ensureFreshSession({ minTtlSec: 300, signal }).catch(() => null);
              if (signal?.aborted || fresh?.aborted || fresh?.errorKind === ERROR_KINDS.ABORTED) {
                summary.stoppedEarly = true;
                summary.stopErrorKind = ERROR_KINDS.ABORTED;
                summary.stopReason = "用户手动中止任务";
                return "break";
              }
              if (fresh?.verifyRequired || fresh?.errorKind === ERROR_KINDS.VERIFY_REQUIRED) {
                recordBlockedBreak(
                  item,
                  "weread_verify_required",
                  fresh.errMsg || fresh.transientError || "触发安全校验 (-2041 / 环境异常)",
                  ERROR_KINDS.VERIFY_REQUIRED,
                  { index: i + 1, verifyRequired: true, rateLimited: false }
                );
                return "break";
              }
              if (fresh?.rateLimited || fresh?.errorKind === ERROR_KINDS.RATE_LIMIT) {
                recordBlockedBreak(
                  item,
                  `weread_err_${fresh.errCode || 429}`,
                  fresh.errMsg || fresh.transientError || "触发微信读书接口限速 (429 / -2013)",
                  ERROR_KINDS.RATE_LIMIT,
                  { index: i + 1, rateLimited: true }
                );
                return "break";
              }
              if (fresh?.expired || fresh?.errorKind === ERROR_KINDS.AUTH_EXPIRED) {
                recordBlockedBreak(
                  item,
                  "weread_auth_expired",
                  fresh.errMsg || "微信读书登录已过期，请重新扫码",
                  ERROR_KINDS.AUTH_EXPIRED,
                  { index: i + 1, needsLogin: true }
                );
                return "break";
              }
              if (fresh?.probeFailed) {
                recordBlockedBreak(
                  item,
                  "weread_session_renew_failed",
                  fresh.errMsg || fresh.transientError || "会话续期探测失败，已自动熔断并保存已完成归档",
                  fresh.errorKind || ERROR_KINDS.NETWORK_ERROR,
                  { index: i + 1 }
                );
                return "break";
              }
            }
            if (!(await reserveRetryQuotaIfNeeded())) {
              return "break";
            }
            retriedThisItem = true;
            try {
              contentRes = await activeSession.fetchContentHtml(item.reviewId, {
                signal,
                onBeforeRetry: onBeforeAuthRenewRetry,
              });
              if (
                contentRes &&
                contentRes.errorKind !== ERROR_KINDS.CDP_DISCONNECTED &&
                contentRes.errorKind !== ERROR_KINDS.ABORTED
              ) {
                didCountableAttempt = true;
              }
              return "resolved";
            } catch (err2) {
              if (signal?.aborted || err2?.errorKind === ERROR_KINDS.ABORTED) {
                summary.stoppedEarly = true;
                summary.stopErrorKind = ERROR_KINDS.ABORTED;
                summary.stopReason = "用户手动中止任务";
                return "break";
              }
              const kind2 = classifyCdpOrNetworkError(err2);
              if (kind2 !== ERROR_KINDS.CDP_DISCONNECTED && kind2 !== ERROR_KINDS.ABORTED) {
                didCountableAttempt = true;
              }
              if (kind2 === ERROR_KINDS.VERIFY_REQUIRED) {
                recordBlockedBreak(
                  item,
                  "weread_verify_required",
                  err2?.message || "触发安全校验 (-2041 / 环境异常)",
                  ERROR_KINDS.VERIFY_REQUIRED,
                  { index: i + 1, verifyRequired: true, rateLimited: false }
                );
                return "break";
              }
              if (kind2 === ERROR_KINDS.AUTH_EXPIRED) {
                recordBlockedBreak(
                  item,
                  "weread_auth_expired",
                  err2?.message || "微信读书登录已过期，请重新扫码",
                  ERROR_KINDS.AUTH_EXPIRED,
                  { index: i + 1, needsLogin: true }
                );
                return "break";
              }
              summary.errors++;
              const msg2 = String(err2?.message || err2);
              summary.items.push({
                reviewId: item.reviewId,
                url: item.url,
                status: "error",
                title: item.title,
                reason: kind2 || "network_error",
                message: msg2,
              });
              if (onProgress) {
                onProgress({
                  index: i + 1,
                  total: candidates.length,
                  url: item.url,
                  status: "error",
                  title: item.title,
                  message: msg2,
                });
              }
              return "continue";
            }
          }

          if (retriedThisItem && isRetryableNetworkOrCdpError(err)) {
            if (!countedNetErrorThisItem) {
              consecutiveNetErrors++;
              countedNetErrorThisItem = true;
            }
            if (consecutiveNetErrors >= 3) {
              recordBlockedBreak(
                item,
                "weread_connection_closed",
                `连续 ${consecutiveNetErrors} 次网络/CDP 异常（${err?.message || kind}），已自动熔断并保存已完成归档。`,
                kind || ERROR_KINDS.NETWORK_ERROR,
                { index: i + 1 }
              );
              return "break";
            }
          } else {
            consecutiveNetErrors = 0;
          }

          if (kind !== ERROR_KINDS.CDP_DISCONNECTED && kind !== ERROR_KINDS.ABORTED) {
            didCountableAttempt = true;
          }
          summary.errors++;
          const msg = String(err?.message || err);
          summary.items.push({
            reviewId: item.reviewId,
            url: item.url,
            status: "error",
            title: item.title,
            message: msg,
          });
          if (onProgress) {
            onProgress({
              index: i + 1,
              total: candidates.length,
              url: item.url,
              status: "error",
              title: item.title,
              message: msg,
            });
          }
          return "continue";
        };

        try {
          contentRes = await activeSession.fetchContentHtml(item.reviewId, {
            signal,
            onBeforeRetry: onBeforeAuthRenewRetry,
          });
          if (
            contentRes &&
            contentRes.errorKind !== ERROR_KINDS.CDP_DISCONNECTED &&
            contentRes.errorKind !== ERROR_KINDS.ABORTED
          ) {
            didCountableAttempt = true;
          }
        } catch (err) {
          const action = await handleThrownContentErr(err);
          if (action === "break") {
            await refundReservedQuotaIfUncounted();
            break;
          }
          if (action === "continue") {
            itemThrewAndHandled = true;
          }
        }

        if (itemThrewAndHandled) {
          await refundReservedQuotaIfUncounted();
          continue;
        }

        if (contentRes?.sessionRenewed && onProgress) {
          onProgress({
            phase: "weread_resolve",
            message: "🔄 检测到微信读书短期会话凭证（wr_skey）满 2 小时到期，已自动无感续期并无缝继续抓取",
          });
        }

        if (!contentRes.ok) {
          const detectVerify = (r) => {
            const c = Number(r?.errCode || 0);
            const k = r?.errorKind || classifyCdpOrNetworkError(r);
            return Boolean(
              r?.verifyRequired ||
                c === -2041 ||
                k === ERROR_KINDS.VERIFY_REQUIRED ||
                detectWeReadSoftError(r?.errMsg || "").kind === "verify_required"
            );
          };

          // Never auto-retry -2041 / verify_required
          if (detectVerify(contentRes)) {
            recordBlockedBreak(
              item,
              "weread_verify_required",
              contentRes.errMsg || "触发安全校验 (-2041 / 环境异常)",
              ERROR_KINDS.VERIFY_REQUIRED,
              { index: i + 1, verifyRequired: true, rateLimited: false }
            );
            await refundReservedQuotaIfUncounted();
            break;
          }

          if (contentRes.quotaExceeded || contentRes.errorKind === ERROR_KINDS.QUOTA_EXCEEDED) {
            if (!summary.stoppedEarly) {
              summary.stoppedEarly = true;
              summary.stopErrorKind = ERROR_KINDS.QUOTA_EXCEEDED;
              summary.stopReason = contentRes.errMsg || "今日微信读书正文拉取已达单日安全上限";
            }
            await refundReservedQuotaIfUncounted();
            break;
          }

          if (!retriedThisItem && contentRes.softRateLimit && contentRes.status !== 429) {
            if (onProgress) {
              onProgress({
                phase: "weread_warn",
                message: `[${i + 1}/${candidates.length}] ⏳ 遇微信读书「操作频繁，请稍后再试」，自动冷却 ${Math.round(softRateCoolMs / 1000)} 秒后重试本篇...`,
              });
            }
            await politeDelayAbortable(softRateCoolMs, signal);
            if (signal?.aborted) {
              summary.stoppedEarly = true;
              summary.stopErrorKind = ERROR_KINDS.ABORTED;
              summary.stopReason = "用户手动中止任务";
              await refundReservedQuotaIfUncounted();
              break;
            }
            if (!(await reserveRetryQuotaIfNeeded())) {
              await refundReservedQuotaIfUncounted();
              break;
            }
            retriedThisItem = true;
            try {
              contentRes = await activeSession.fetchContentHtml(item.reviewId, {
                signal,
                onBeforeRetry: onBeforeAuthRenewRetry,
              });
              if (
                contentRes &&
                contentRes.errorKind !== ERROR_KINDS.CDP_DISCONNECTED &&
                contentRes.errorKind !== ERROR_KINDS.ABORTED
              ) {
                didCountableAttempt = true;
              }
            } catch (err2) {
              const action = await handleThrownContentErr(err2);
              if (action === "break") {
                await refundReservedQuotaIfUncounted();
                break;
              }
              if (action === "continue") {
                await refundReservedQuotaIfUncounted();
                continue;
              }
            }
          } else if (!retriedThisItem && isRetryableNetworkOrCdpError(contentRes)) {
            if (!countedNetErrorThisItem) {
              consecutiveNetErrors++;
              countedNetErrorThisItem = true;
            }
            if (consecutiveNetErrors >= 3) {
              recordBlockedBreak(
                item,
                "weread_connection_closed",
                "连续 3 次网络断连（ERR_CONNECTION_CLOSED），判定触发微信读书频控限速，已自动熔断并保存已完成归档。请稍候 5~15 分钟后再次点击「2.批量下载清洗」，已归档篇目会自动去重跳过。",
                contentRes.errorKind || classifyCdpOrNetworkError(contentRes) || ERROR_KINDS.NETWORK_CLOSED,
                { index: i + 1 }
              );
              await refundReservedQuotaIfUncounted();
              break;
            }
            await politeDelayAbortable(netRetryDelayMs, signal);
            if (signal?.aborted) {
              summary.stoppedEarly = true;
              summary.stopErrorKind = ERROR_KINDS.ABORTED;
              summary.stopReason = "用户手动中止任务";
              await refundReservedQuotaIfUncounted();
              break;
            }
            if (!activeSession.isConnected?.()) {
              const conn =
                typeof activeSession.reconnect === "function"
                  ? await activeSession.reconnect({ autoLaunch: true, bringToFront: false, signal }).catch(() => null)
                  : null;
              if (signal?.aborted) {
                summary.stoppedEarly = true;
                summary.stopErrorKind = ERROR_KINDS.ABORTED;
                summary.stopReason = "用户手动中止任务";
                await refundReservedQuotaIfUncounted();
                break;
              }
              if (!conn?.connected) {
                recordBlockedBreak(
                  item,
                  "weread_cdp_disconnected",
                  "浏览器 CDP 重连失败，已自动熔断并保存已完成归档",
                  ERROR_KINDS.CDP_DISCONNECTED,
                  { index: i + 1 }
                );
                await refundReservedQuotaIfUncounted();
                break;
              }
            }
            if (!(await reserveRetryQuotaIfNeeded())) {
              await refundReservedQuotaIfUncounted();
              break;
            }
            retriedThisItem = true;
            try {
              contentRes = await activeSession.fetchContentHtml(item.reviewId, {
                signal,
                onBeforeRetry: onBeforeAuthRenewRetry,
              });
              if (
                contentRes &&
                contentRes.errorKind !== ERROR_KINDS.CDP_DISCONNECTED &&
                contentRes.errorKind !== ERROR_KINDS.ABORTED
              ) {
                didCountableAttempt = true;
              }
            } catch (err2) {
              const action = await handleThrownContentErr(err2);
              if (action === "break") {
                await refundReservedQuotaIfUncounted();
                break;
              }
              if (action === "continue") {
                await refundReservedQuotaIfUncounted();
                continue;
              }
            }
          }
        }

        await refundReservedQuotaIfUncounted();

        try {
          if (!contentRes.ok) {
            if (contentRes.quotaExceeded || contentRes.errorKind === ERROR_KINDS.QUOTA_EXCEEDED) {
              if (!summary.stoppedEarly) {
                summary.stoppedEarly = true;
                summary.stopErrorKind = ERROR_KINDS.QUOTA_EXCEEDED;
                summary.stopReason = contentRes.errMsg || "今日微信读书正文拉取已达单日安全上限";
              }
              break;
            }
            const code = Number(contentRes.errCode || 0);
            const errKind = contentRes.errorKind || classifyCdpOrNetworkError(contentRes);
            const isVerifyRequired = Boolean(
              contentRes.verifyRequired ||
                code === -2041 ||
                errKind === ERROR_KINDS.VERIFY_REQUIRED ||
                detectWeReadSoftError(contentRes.errMsg || "").kind === "verify_required"
            );
            const isNetDrop = !isVerifyRequired && isRetryableNetworkOrCdpError(contentRes);
            const isSoftRateLimit =
              Boolean(contentRes.softRateLimit) && !isVerifyRequired && contentRes.status !== 429;
            const isHardRateLimit =
              !isVerifyRequired &&
              !isSoftRateLimit &&
              (contentRes.status === 429 ||
                contentRes.rateLimited ||
                code === -2013 ||
                code === 403 ||
                code === 429 ||
                errKind === ERROR_KINDS.RATE_LIMIT ||
                /限速/.test(contentRes.errMsg || ""));
            const isAuthExpired =
              !isVerifyRequired &&
              !isHardRateLimit &&
              (code === -2012 ||
                code === -2010 ||
                code === 401 ||
                errKind === ERROR_KINDS.AUTH_EXPIRED ||
                /过期|登录超时/.test(contentRes.errMsg || ""));

            if (isNetDrop) {
              if (!countedNetErrorThisItem) {
                consecutiveNetErrors++;
                countedNetErrorThisItem = true;
              }
            } else {
              consecutiveNetErrors = 0;
            }

            if (isSoftRateLimit) consecutiveRateLimits++;
            else consecutiveRateLimits = 0;

            if (isVerifyRequired) {
              recordBlockedBreak(
                item,
                "weread_verify_required",
                contentRes.errMsg || "触发安全校验 (-2041 / 环境异常)",
                ERROR_KINDS.VERIFY_REQUIRED,
                { index: i + 1, verifyRequired: true, rateLimited: false }
              );
              break;
            }
            if (isHardRateLimit) {
              recordBlockedBreak(
                item,
                `weread_err_${code || 429}`,
                contentRes.errMsg || "微信读书接口返回限流异常，已安全停止",
                ERROR_KINDS.RATE_LIMIT,
                { index: i + 1, rateLimited: true }
              );
              break;
            }
            if (isAuthExpired) {
              recordBlockedBreak(
                item,
                "weread_auth_expired",
                contentRes.errMsg || "微信读书登录已过期，请重新扫码",
                ERROR_KINDS.AUTH_EXPIRED,
                { index: i + 1, needsLogin: true }
              );
              break;
            }
            if (consecutiveNetErrors >= 3 || consecutiveRateLimits >= 3) {
              const reasonMsg = isSoftRateLimit
                ? "连续 3 篇重试后仍触发微信读书「操作频繁，请稍后再试」，已自动熔断保护并保存全部已完成归档。建议将等待时间调至 5~6 秒，或稍候 3~5 分钟后继续。"
                : "连续 3 次网络断连（ERR_CONNECTION_CLOSED），判定触发微信读书频控限速，已自动熔断并保存已完成归档。请稍候 5~15 分钟后再次点击「2.批量下载清洗」，已归档篇目会自动去重跳过。";
              recordBlockedBreak(
                item,
                isSoftRateLimit ? "weread_soft_rate_limit" : "weread_connection_closed",
                reasonMsg,
                isSoftRateLimit ? ERROR_KINDS.RATE_LIMIT : errKind || ERROR_KINDS.NETWORK_CLOSED,
                { index: i + 1, rateLimited: isSoftRateLimit }
              );
              break;
            }

            // Record confirmed WeRead empty content (errCode -2) or deleted article (errCode -3) so future runs skip it
            if ((code === -2 || code === -3) && contentRes.status === 200) {
              store.recordKnownEmpty({
                ...probeMeta,
                reason: code === -3 ? "article_deleted" : "empty_body",
                message: contentRes.errMsg || "微信读书返回的正文为空",
              });
              emptyRecordedCount++;
            }

            summary.errors++;
            summary.items.push({
              reviewId: item.reviewId,
              url: item.url,
              status: "error",
              title: item.title,
              reason:
                code === -2
                  ? "empty_body"
                  : code === -3
                  ? "article_deleted"
                  : isSoftRateLimit
                  ? "weread_soft_rate_limit"
                  : `weread_err_${code}`,
              message: contentRes.errMsg || "正文获取失败",
            });
            if (onProgress) {
              onProgress({
                index: i + 1,
                total: candidates.length,
                url: item.url,
                status: "error",
                title: item.title,
                reason: code === -2 ? "empty_body" : code === -3 ? "article_deleted" : "",
                message:
                  code === -2 || code === -3
                    ? `${contentRes.errMsg || "正文为空"}（已记入空文跳过名单，下次自动跳过）`
                    : contentRes.errMsg || "正文获取失败",
              });
            }
            continue;
          }

          consecutiveNetErrors = 0;
          consecutiveRateLimits = 0;

          const html = contentRes.html;
          const htmlMeta = extractWechatMetadata(html, { sourceUrl: item.url || "" });
          const bodyHtml = extractWeReadBodyHtml(html);

          const mergedMeta = {
            title: item.title || htmlMeta.title || "未命名文章",
            account: item.account || htmlMeta.account || "未知公众号",
            author: htmlMeta.author || item.account || "",
            publishedAt: item.publishedAt || htmlMeta.publishedAt || item.date || "",
            date: item.date || htmlMeta.date || "",
            ipRegion: htmlMeta.ipRegion || "",
            sourceUrl: uid.canonicalUrl || item.url || htmlMeta.sourceUrl || "",
            sourceChannel: "weread",
            digest: item.summary || htmlMeta.digest || "",
            summary: item.summary || htmlMeta.digest || "",
            isOriginal: Boolean(item.isOriginal || htmlMeta.isOriginal),
            biz: item.biz || htmlMeta.biz || bizToWeReadBookId(item.bookId).biz || "",
            wereadBookId: item.bookId || "",
            reviewId: item.reviewId || "",
            readNum: typeof item.readNum === "number" ? item.readNum : 0,
            likeNum: typeof item.likeNum === "number" ? item.likeNum : 0,
            articleKey: uid.articleKey || htmlMeta.articleKey || `weread:${item.reviewId}`,
            outboundLinks: extractOutboundLinksFromHtml(bodyHtml),
          };

          if (onlyOriginal && !mergedMeta.isOriginal) {
            summary.filteredOut++;
            if (onProgress) {
              onProgress({
                index: i + 1,
                total: candidates.length,
                status: "filtered_out",
                title: mergedMeta.title,
                date: mergedMeta.date,
                reason: "not_original",
              });
            }
            continue;
          }

          let imageUrlMap = null;
          if (downloadImages && bodyHtml) {
            const imgUrls = extractImageUrlsFromHtml(bodyHtml);
            if (imgUrls.length > 0) {
              const accountDir = path.join(store.outputDir, sanitizeFilename(mergedMeta.account || "未知公众号", 50));
              const slug = `${mergedMeta.date || "0000-00-00"}_${sanitizeFilename(mergedMeta.title || "article", 50)}`;
              const assetsDir = path.join(accountDir, "assets", slug);
              imageUrlMap = await downloadImagesLocally(imgUrls, {
                assetsDir,
                relativeBaseDir: accountDir,
                signal,
              });
              if (signal?.aborted || imageUrlMap?.aborted) {
                summary.stoppedEarly = true;
                summary.stopErrorKind = ERROR_KINDS.ABORTED;
                summary.stopReason = "用户手动中止任务";
                break;
              }
              if (imageUrlMap?.verifyRequired) {
                recordBlockedBreak(
                  item,
                  "weread_verify_required",
                  imageUrlMap.stoppedReason || "图片下载触发安全校验 (-2041 / 环境异常)",
                  ERROR_KINDS.VERIFY_REQUIRED,
                  { index: i + 1, verifyRequired: true, rateLimited: false }
                );
                break;
              }
              if (imageUrlMap?.rateLimited) {
                recordBlockedBreak(
                  item,
                  "weread_rate_limited",
                  imageUrlMap.stoppedReason || "图片下载触发请求限流 (429)",
                  ERROR_KINDS.RATE_LIMIT,
                  { index: i + 1, rateLimited: true }
                );
                break;
              }
            }
          }

          const body = htmlFragmentToMarkdown(bodyHtml, { imageUrlMap });
          if (!body || body.trim().length === 0) {
            store.recordKnownEmpty({
              ...probeMeta,
              account: mergedMeta.account,
              date: mergedMeta.date,
              title: mergedMeta.title,
              reason: "empty_body",
              message: "正文提取为空",
            });
            emptyRecordedCount++;
            summary.errors++;
            summary.items.push({
              reviewId: item.reviewId,
              url: item.url,
              status: "error",
              title: mergedMeta.title,
              reason: "empty_body",
              message: "正文提取为空（已记入空文跳过名单，下次自动跳过）",
            });
            if (onProgress) {
              onProgress({
                index: i + 1,
                total: candidates.length,
                status: "error",
                title: mergedMeta.title,
                reason: "empty_body",
                message: "正文提取为空（已记入空文跳过名单，下次自动跳过）",
              });
            }
            continue;
          }

          const wordCount = body.replace(/\s+/g, "").length;
          if (minWords > 0 && wordCount < minWords) {
            summary.filteredOut++;
            if (onProgress) {
              onProgress({
                index: i + 1,
                total: candidates.length,
                status: "filtered_out",
                title: mergedMeta.title,
                date: mergedMeta.date,
                reason: `word_count_${wordCount}_lt_${minWords}`,
              });
            }
            continue;
          }

          const saved = await store.saveArticle({
            meta: mergedMeta,
            body,
            bodyHtml,
            force,
            extraTags,
            includeDatePrefix,
            includeYaml,
            saveMd,
            saveHtml,
            saveJson,
          });

          if (saved.status === "saved") summary.saved++;
          else if (saved.status === "updated") summary.updated++;
          else if (saved.status === "skipped") summary.skipped++;

          summary.items.push({
            reviewId: item.reviewId,
            url: mergedMeta.sourceUrl,
            status: saved.status,
            title: mergedMeta.title,
            account: mergedMeta.account,
            date: mergedMeta.date,
            readNum: mergedMeta.readNum,
            likeNum: mergedMeta.likeNum,
            relativePath: saved.relativePath || "",
            reason: saved.reason || "",
          });

          if (onProgress) {
            onProgress({
              index: i + 1,
              total: candidates.length,
              url: mergedMeta.sourceUrl,
              status: saved.status,
              title: mergedMeta.title,
              date: mergedMeta.date,
              readNum: mergedMeta.readNum,
              likeNum: mergedMeta.likeNum,
              reason: saved.reason || "",
            });
          }

          // Incremental flush right after each saved/updated article so committed articles survive later CDP timeout or SIGTERM
          if (saved.status === "saved" || saved.status === "updated") {
            await store.flush();
          }
        } catch (err) {
          summary.errors++;
          const msg = String(err?.message || err);
          summary.items.push({
            reviewId: item.reviewId,
            url: item.url,
            status: "error",
            title: item.title,
            message: msg,
          });
          if (onProgress) {
            onProgress({
              index: i + 1,
              total: candidates.length,
              url: item.url,
              status: "error",
              title: item.title,
              message: msg,
            });
          }
        }
      }
    } finally {
      const needsFinalFlush =
        typeof store.hasPendingChanges === "function"
          ? store.hasPendingChanges()
          : summary.saved > 0 || summary.updated > 0 || metadataEnrichedCount > 0 || emptyRecordedCount > 0;
      if (needsFinalFlush) {
        await store.flush();
      }
      summary.dailyQuota = quotaState;
    }

    if (saveJsonl) {
      const jsonl = await store.exportJsonl();
      summary.jsonlFile = jsonl.jsonlPath;
    }

    return summary;
  } finally {
    if (ownSession) activeSession.close();
  }
}

