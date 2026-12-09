/**
 * Zero-dependency E2E Test Harness & Protocol Mocks (Node.js v26 built-ins only).
 *
 * Provides:
 * - Isolated sandbox workspaces (`fs.mkdtemp`) copying source/assets without touching real `data/`
 * - Ephemeral free port allocation (`getFreePort`)
 * - Zero-dependency RFC 6455 WebSocket + HTTP Mock CDP server (`createMockCdpServer`)
 * - Programmable Mock HTTP server (`createMockHttpServer`) for article fetches & webhooks
 * - Subprocess runners (`startIsolatedWebServer`, `runIsolatedCli`, `startIsolatedMcpHttpServer`, `spawnIsolatedMcpStdio`)
 * - SSE stream reader (`readSseEvents`) & synthetic privacy-safe fixtures (R4 compliant)
 */
import crypto from "node:crypto";
import { spawn, execFile } from "node:child_process";
import fs from "node:fs/promises";
import http from "node:http";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
export const PROJECT_ROOT = path.resolve(__dirname, "..", "..");

export const TEST_ACCOUNTS = Object.freeze({
  A: {
    name: "test_account_a",
    bookId: "MP_WXS_0000000001",
    numericId: "0000000001",
    biz: Buffer.from("0000000001", "utf8").toString("base64"),
  },
  B: {
    name: "test_account_b",
    bookId: "MP_WXS_0000000002",
    numericId: "0000000002",
    biz: Buffer.from("0000000002", "utf8").toString("base64"),
  },
});

export function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export async function getFreePort() {
  return await new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.unref();
    srv.on("error", reject);
    srv.listen(0, "127.0.0.1", () => {
      const addr = srv.address();
      const port = addr && typeof addr === "object" ? addr.port : 0;
      srv.close((err) => {
        if (err) reject(err);
        else resolve(port);
      });
    });
  });
}

export function getTodayShanghaiDate() {
  const d = new Date(Date.now() + 8 * 3600 * 1000);
  const pad = (n) => String(n).padStart(2, "0");
  return `${d.getUTCFullYear()}-${pad(d.getUTCMonth() + 1)}-${pad(d.getUTCDate())}`;
}

export function getRecentTimestampSec(offsetSec = -3600) {
  return Math.floor(Date.now() / 1000) + offsetSec;
}

export function makeWechatArticleHtml({
  title = "测试研报：合成样本分析",
  account = TEST_ACCOUNTS.A.name,
  author = "投研观察员",
  publishTime = "",
  isOriginal = true,
  paragraphs = null,
  extraFooterNoise = true,
} = {}) {
  const effectiveParagraphs = paragraphs || [
    `这是一篇题为《${title}》的端到端自动化测试合成公众号文章正文（所属账号：${account}），包含足够长度的中文段落以确保清洗引擎与软错误分类器能够正确识别正文主体结构。`,
    `第二段针对《${title}》补充行业背景、供应链周期与量化指标分析，验证 HTML 到 Markdown 转换、YAML Frontmatter 生成以及去重索引落盘流程。`,
    `第三段包含《${title}》的关键结论：在严谨的可靠性工程保障下，超时控制、断线重连与合规限速熔断能够确保长期稳定运行。`,
  ];
  const pub = publishTime || `${getTodayShanghaiDate()} 09:30`;
  const origTag = isOriginal ? `<span id="copyright_logo" class="rich_media_meta rich_media_meta_text">原创</span>` : "";
  const body = effectiveParagraphs.map((p) => `<p>${p}</p>`).join("\n");
  const noise = extraFooterNoise
    ? `<p>预览时标签不可点</p><p>继续滑动看下一个</p><p>轻触阅读原文</p>`
    : "";
  return `<!DOCTYPE html>
<html lang="zh-CN">
<head>
  <meta charset="UTF-8" />
  <meta property="og:title" content="${title}" />
  <title>${title}</title>
</head>
<body>
  <div id="img-content">
    <h1 class="rich_media_title" id="activity-name">${title}</h1>
    <div id="meta_content" class="rich_media_meta_list">
      ${origTag}
      <span class="rich_media_meta rich_media_meta_text">${author}</span>
      <span class="rich_media_meta rich_media_meta_nickname"><a id="js_name">${account}</a></span>
      <em id="publish_time" class="rich_media_meta rich_media_meta_text">${pub}</em>
    </div>
    <div class="rich_media_content" id="js_content">
      ${body}
      ${noise}
    </div>
  </div>
</body>
</html>`;
}

export function makeWeReadCatalogResponse(items = []) {
  return {
    reviews: items.map((it, idx) => ({
      createTime: it.timestamp || getRecentTimestampSec(-1800 - idx * 300),
      review: {
        reviewId: it.reviewId || `rev_${idx + 1}`,
        mpInfo: {
          title: it.title || `测试文章 ${idx + 1}`,
          mp_name: it.account || TEST_ACCOUNTS.A.name,
          time: it.timestamp || getRecentTimestampSec(-1800 - idx * 300),
          originalId: it.originalId || `SYNTH_${it.reviewId || idx + 1}`,
          readNum: it.readNum ?? 1200 + idx * 100,
          likeNum: it.likeNum ?? 45 + idx * 5,
          copyrightStat: it.isOriginal === false ? 0 : 11,
          content: it.summary || `摘要：${it.title || `测试文章 ${idx + 1}`}`,
        },
      },
    })),
  };
}

/**
 * Create an isolated temporary workspace copying only source & public assets.
 * Never reads or mutates PROJECT_ROOT/data or PROJECT_ROOT/公众号清洗归档.
 */
export async function createIsolatedWorkspace() {
  const rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "wxclean-e2e-"));
  const srcDir = path.join(rootDir, "src");
  const publicDir = path.join(rootDir, "public");
  const dataDir = path.join(rootDir, "data");
  const outputDir = path.join(rootDir, "公众号清洗归档");

  const [, , , , defaultWereadPort, defaultMpAdminPort] = await Promise.all([
    fs.mkdir(srcDir, { recursive: true }),
    fs.mkdir(publicDir, { recursive: true }),
    fs.mkdir(dataDir, { recursive: true }),
    fs.mkdir(outputDir, { recursive: true }),
    getFreePort(),
    getFreePort(),
  ]);

  const rootFiles = ["package.json", "web-server.mjs", "cli.mjs", "mcp-server.mjs"];
  await Promise.all(
    rootFiles.map((f) => fs.copyFile(path.join(PROJECT_ROOT, f), path.join(rootDir, f)))
  );

  const srcEntries = await fs.readdir(path.join(PROJECT_ROOT, "src"), { withFileTypes: true });
  await Promise.all(
    srcEntries
      .filter((e) => e.isFile())
      .map((e) => fs.copyFile(path.join(PROJECT_ROOT, "src", e.name), path.join(srcDir, e.name)))
  );

  const pubEntries = await fs.readdir(path.join(PROJECT_ROOT, "public"), { withFileTypes: true });
  await Promise.all(
    pubEntries
      .filter((e) => e.isFile())
      .map((e) => fs.copyFile(path.join(PROJECT_ROOT, "public", e.name), path.join(publicDir, e.name)))
  );

  const readJsonSafe = async (p) => {
    try {
      const raw = await fs.readFile(p, "utf8");
      return JSON.parse(raw);
    } catch {
      return null;
    }
  };

  const cleanupStack = [];
  let cleaned = false;

  return {
    rootDir,
    srcDir,
    publicDir,
    dataDir,
    outputDir,
    defaultWereadPort,
    defaultMpAdminPort,
    deferCleanup(fn) {
      if (typeof fn === "function") cleanupStack.push(fn);
    },
    async seedSubscriptions(data) {
      await fs.writeFile(path.join(dataDir, "subscriptions.json"), JSON.stringify(data, null, 2) + "\n", "utf8");
    },
    async readSubscriptions() {
      return await readJsonSafe(path.join(dataDir, "subscriptions.json"));
    },
    async seedPushConfig(data) {
      await fs.writeFile(path.join(dataDir, "push-config.json"), JSON.stringify(data, null, 2) + "\n", "utf8");
    },
    async readPushConfig() {
      return await readJsonSafe(path.join(dataDir, "push-config.json"));
    },
    async seedDailyQuota(data) {
      await fs.writeFile(path.join(dataDir, "weread-daily-quota.json"), JSON.stringify(data, null, 2) + "\n", "utf8");
    },
    async readDailyQuota() {
      return await readJsonSafe(path.join(dataDir, "weread-daily-quota.json"));
    },
    async seedWeReadAccounts(list) {
      await fs.writeFile(path.join(dataDir, "weread-accounts.json"), JSON.stringify(list, null, 2) + "\n", "utf8");
    },
    async readWeReadAccounts() {
      return await readJsonSafe(path.join(dataDir, "weread-accounts.json"));
    },
    async seedIndex(data) {
      await fs.writeFile(path.join(outputDir, "index.json"), JSON.stringify(data, null, 2) + "\n", "utf8");
    },
    async readIndex() {
      return await readJsonSafe(path.join(outputDir, "index.json"));
    },
    async cleanup() {
      if (cleaned) return;
      cleaned = true;
      while (cleanupStack.length > 0) {
        const fn = cleanupStack.pop();
        try {
          await fn();
        } catch {}
      }
      for (let i = 0; i < 10; i++) {
        try {
          await fs.rm(rootDir, { recursive: true, force: true });
          return;
        } catch {
          await sleep(100 * (i + 1));
        }
      }
      await fs.rm(rootDir, { recursive: true, force: true });
    },
  };
}

// --- Zero-dependency RFC 6455 WebSocket Frame Codec ---

function encodeWsFrame(opcode, payloadBuf) {
  const len = payloadBuf.length;
  let header;
  if (len < 126) {
    header = Buffer.allocUnsafe(2);
    header[0] = 0x80 | opcode;
    header[1] = len;
  } else if (len < 65536) {
    header = Buffer.allocUnsafe(4);
    header[0] = 0x80 | opcode;
    header[1] = 126;
    header.writeUInt16BE(len, 2);
  } else {
    header = Buffer.allocUnsafe(10);
    header[0] = 0x80 | opcode;
    header[1] = 127;
    header.writeBigUInt64BE(BigInt(len), 2);
  }
  return Buffer.concat([header, payloadBuf]);
}

function sendWsText(socket, text) {
  if (!socket || socket.destroyed || !socket.writable) return false;
  try {
    socket.write(encodeWsFrame(0x1, Buffer.from(text, "utf8")));
    return true;
  } catch {
    return false;
  }
}

function sendWsClose(socket, code = 1000) {
  if (!socket || socket.destroyed || !socket.writable) return;
  try {
    const payload = Buffer.allocUnsafe(2);
    payload.writeUInt16BE(code, 0);
    socket.write(encodeWsFrame(0x8, payload));
    socket.end();
  } catch {
    try {
      socket.destroy();
    } catch {}
  }
}

function attachWsFrameParser(socket, { onMessage, onClose }) {
  let buf = Buffer.alloc(0);
  let fragOpcode = 0;
  let fragChunks = [];

  const cleanup = () => {
    buf = Buffer.alloc(0);
    fragChunks = [];
    fragOpcode = 0;
  };

  socket.on("data", (chunk) => {
    buf = Buffer.concat([buf, chunk]);
    while (buf.length >= 2) {
      const b0 = buf[0];
      const b1 = buf[1];
      const fin = Boolean(b0 & 0x80);
      const opcode = b0 & 0x0f;
      const masked = Boolean(b1 & 0x80);
      let payloadLen = b1 & 0x7f;
      let offset = 2;

      if (payloadLen === 126) {
        if (buf.length < 4) return;
        payloadLen = buf.readUInt16BE(2);
        offset = 4;
      } else if (payloadLen === 127) {
        if (buf.length < 10) return;
        const bigLen = buf.readBigUInt64BE(2);
        payloadLen = Number(bigLen);
        offset = 10;
      }

      const maskLen = masked ? 4 : 0;
      if (buf.length < offset + maskLen + payloadLen) return;

      let payload = buf.subarray(offset + maskLen, offset + maskLen + payloadLen);
      if (masked) {
        const mask = buf.subarray(offset, offset + 4);
        const unmasked = Buffer.allocUnsafe(payloadLen);
        for (let i = 0; i < payloadLen; i++) {
          unmasked[i] = payload[i] ^ mask[i & 3];
        }
        payload = unmasked;
      }
      buf = buf.subarray(offset + maskLen + payloadLen);

      if (opcode === 0x8) {
        sendWsClose(socket, 1000);
        cleanup();
        onClose();
        return;
      }
      if (opcode === 0x9) {
        // Ping -> Pong
        if (!socket.destroyed && socket.writable) {
          socket.write(encodeWsFrame(0xA, payload));
        }
        continue;
      }
      if (opcode === 0xA) {
        continue;
      }
      if (opcode === 0x1 || opcode === 0x2) {
        if (fin) {
          fragChunks = [];
          fragOpcode = 0;
          if (opcode === 0x1) onMessage(payload.toString("utf8"));
        } else {
          fragOpcode = opcode;
          fragChunks = [payload];
        }
      } else if (opcode === 0x0) {
        fragChunks.push(payload);
        if (fin) {
          const wasText = fragOpcode === 0x1;
          const full = wasText ? Buffer.concat(fragChunks).toString("utf8") : "";
          fragChunks = [];
          fragOpcode = 0;
          if (wasText) onMessage(full);
        }
      }
    }
  });

  socket.on("close", () => {
    cleanup();
    onClose();
  });
  socket.on("error", () => {
    cleanup();
    onClose();
  });
}

function defaultWereadCookies() {
  const future = Math.floor(Date.now() / 1000) + 7200;
  const rtFuture = Math.floor(Date.now() / 1000) + 86400 * 30;
  return [
    { name: "wr_vid", value: "990001", domain: ".weread.qq.com", path: "/", expires: rtFuture },
    { name: "wr_skey", value: "skey_initial_001", domain: ".weread.qq.com", path: "/", expires: future },
    { name: "wr_rt", value: "rt_valid_001", domain: ".weread.qq.com", path: "/", expires: rtFuture },
    { name: "wr_name", value: encodeURIComponent("测试读者"), domain: ".weread.qq.com", path: "/", expires: rtFuture },
  ];
}

function defaultMpAdminCookies() {
  const future = Math.floor(Date.now() / 1000) + 86400;
  return [
    { name: "slave_sid", value: "sid_mock_001", domain: ".mp.weixin.qq.com", path: "/", expires: future },
    { name: "slave_user", value: "gh_mock_001", domain: ".mp.weixin.qq.com", path: "/", expires: future },
  ];
}

/**
 * Full zero-dependency HTTP + WebSocket Mock CDP Server.
 */
export async function createMockCdpServer({
  kind = "weread",
  initialTargets = null,
  cookies = null,
  pageState = null,
  onCommand = null,
  onArticles = null,
  onContent = null,
  onUserProbe = null,
  onSearchBiz = null,
  onReload = null,
  onPing = null,
  onCreateTarget = null,
} = {}) {
  const port = await getFreePort();
  const origin = kind === "mp-admin" ? "https://mp.weixin.qq.com" : "https://weread.qq.com";
  const browserWsPath = "/devtools/browser/mock-browser";

  let targetSeq = 1;
  const state = {
    kind,
    origin,
    targets: initialTargets
      ? initialTargets.map((t) => ({ ...t }))
      : [
          {
            id: "page-1",
            type: "page",
            url: kind === "mp-admin" ? `${origin}/cgi-bin/home?t=home/index&lang=zh_CN&token=100001` : `${origin}/`,
            title: kind === "mp-admin" ? "微信公众平台" : "微信读书",
            wsPath: "/devtools/page/page-1",
          },
        ],
    cookies: cookies
      ? cookies.map((c) => ({ ...c }))
      : kind === "mp-admin"
      ? defaultMpAdminCookies()
      : defaultWereadCookies(),
    pageState: {
      href: kind === "mp-admin" ? `${origin}/cgi-bin/home?t=home/index&lang=zh_CN&token=100001` : `${origin}/`,
      readyState: "complete",
      pathname: "/",
      bodyTextLen: 240,
      token: kind === "mp-admin" ? "100001" : "",
      nick: kind === "mp-admin" ? "测试公众号管理员" : "",
      scanTip: "",
      ...(pageState || {}),
    },
    articlesCallCount: 0,
    contentCallCount: 0,
    userProbeCallCount: 0,
    searchBizCallCount: 0,
  };

  const log = {
    httpRequests: [],
    commands: [],
    evaluations: [],
    reloads: 0,
    terminations: 0,
    pings: 0,
    targetCreates: 0,
    targetCloses: 0,
    wsConnections: 0,
  };

  const activeSockets = new Set();
  const pageSockets = new Map(); // targetId -> Set<socket>

  const sendResult = (socket, id, result) => {
    sendWsText(socket, JSON.stringify({ id, result: result ?? {} }));
  };
  const sendError = (socket, id, code, message) => {
    sendWsText(socket, JSON.stringify({ id, error: { code, message } }));
  };

  const handleEvaluate = async (expr, { id, socket, targetId }) => {
    log.evaluations.push({ targetId, expr: expr.slice(0, 240), ts: Date.now() });

    // 1. Liveness ping "1"
    if (expr.trim() === "1") {
      log.pings++;
      if (onPing) {
        const res = await onPing({ socket, targetId, state, log });
        if (res === "hang") return;
        if (res === "close_ws") {
          socket.destroy();
          return;
        }
      }
      sendResult(socket, id, { result: { type: "number", value: 1 } });
      return;
    }

    // 2. Simple page metadata queries
    if (expr.trim() === "String(location.href || '')") {
      sendResult(socket, id, { result: { value: state.pageState.href } });
      return;
    }
    if (expr.trim() === "({ href: location.href, ready: document.readyState })") {
      sendResult(socket, id, {
        result: { value: { href: state.pageState.href, ready: state.pageState.readyState } },
      });
      return;
    }
    if (expr.trim() === "String(document.readyState || '')") {
      sendResult(socket, id, { result: { value: state.pageState.readyState } });
      return;
    }
    if (expr.trim() === "String(location.pathname || '/')") {
      sendResult(socket, id, { result: { value: state.pageState.pathname } });
      return;
    }
    if (expr.includes("innerText") && expr.includes("ready: document.readyState")) {
      sendResult(socket, id, {
        result: { value: { ready: state.pageState.readyState, len: state.pageState.bodyTextLen } },
      });
      return;
    }

    // 3. WeRead /web/user probe
    if (expr.includes("/web/user?userVid=")) {
      const idx = ++state.userProbeCallCount;
      let val = { status: 200, data: { name: "测试读者", userVid: 990001 } };
      if (onUserProbe) {
        const custom = await onUserProbe({ callIndex: idx, expr, socket, targetId, state, log });
        if (custom === "hang") return;
        if (custom === "close_ws") {
          socket.destroy();
          return;
        }
        if (custom !== undefined) val = custom;
      }
      sendResult(socket, id, { result: { value: val } });
      return;
    }

    // 4. MP Admin /cgi-bin/home probe (must come BEFORE _readPageState because probe regex also mentions nickname)
    if (expr.includes("/cgi-bin/home")) {
      const idx = ++state.userProbeCallCount;
      let val = { ok: true, status: 200, isLogin: false };
      if (onUserProbe) {
        const custom = await onUserProbe({ callIndex: idx, expr, socket, targetId, state, log });
        if (custom === "hang") return;
        if (custom === "close_ws") {
          socket.destroy();
          return;
        }
        if (custom !== undefined) val = custom;
      }
      sendResult(socket, id, { result: { value: val } });
      return;
    }

    // 5. MP Admin page state query
    if (expr.includes("weui-desktop-account__nickname") && expr.includes("scanTip")) {
      sendResult(socket, id, {
        result: {
          value: {
            href: state.pageState.href,
            token: state.pageState.token,
            nick: state.pageState.nick,
            scanTip: state.pageState.scanTip,
          },
        },
      });
      return;
    }

    // 6. WeRead /web/mp/articles catalog
    if (expr.includes("/web/mp/articles")) {
      const idx = ++state.articlesCallCount;
      const m = expr.match(/bookId=([^&"']+)&offset=(\d+)/);
      const bookId = m ? decodeURIComponent(m[1]) : "";
      const offset = m ? Number(m[2]) : 0;
      let val = { ok: true, status: 200, json: { reviews: [] }, textHead: "" };
      if (onArticles) {
        const custom = await onArticles({ bookId, offset, callIndex: idx, expr, socket, targetId, state, log });
        if (custom === "hang") return;
        if (custom === "close_ws") {
          socket.destroy();
          return;
        }
        if (custom !== undefined) val = custom;
      }
      sendResult(socket, id, { result: { value: val } });
      return;
    }

    // 7. WeRead /web/mp/content article HTML
    if (expr.includes("/web/mp/content")) {
      const idx = ++state.contentCallCount;
      const m = expr.match(/reviewId=([^"'&]+)/);
      const reviewId = m ? decodeURIComponent(m[1]) : "";
      let val = {
        ok: true,
        status: 200,
        contentType: "text/html; charset=utf-8",
        text: makeWechatArticleHtml({ title: `合成文章 ${reviewId}` }),
      };
      if (onContent) {
        const custom = await onContent({ reviewId, callIndex: idx, expr, socket, targetId, state, log });
        if (custom === "hang") return;
        if (custom === "close_ws") {
          socket.destroy();
          return;
        }
        if (custom !== undefined) val = custom;
      }
      sendResult(socket, id, { result: { value: val } });
      return;
    }

    // 8. MP Admin /cgi-bin/searchbiz
    if (expr.includes("/cgi-bin/searchbiz")) {
      const idx = ++state.searchBizCallCount;
      const qMatch = expr.match(/query=([^&"']+)/);
      const query = qMatch ? decodeURIComponent(qMatch[1]) : "";
      let val = {
        ok: true,
        status: 200,
        json: {
          base_resp: { ret: 0, err_msg: "ok" },
          total: 1,
          list: [
            {
              fakeid: TEST_ACCOUNTS.A.biz,
              nickname: query || TEST_ACCOUNTS.A.name,
              alias: "test_alias_a",
              service_type: 1,
            },
          ],
        },
      };
      if (onSearchBiz) {
        const custom = await onSearchBiz({ query, callIndex: idx, expr, socket, targetId, state, log });
        if (custom === "hang") return;
        if (custom === "close_ws") {
          socket.destroy();
          return;
        }
        if (custom !== undefined) val = custom;
      }
      sendResult(socket, id, { result: { value: val } });
      return;
    }

    // 9. Temp tab window.biz extraction
    if (expr.includes("window.biz")) {
      sendResult(socket, id, {
        result: {
          value: {
            ready: "complete",
            biz: TEST_ACCOUNTS.A.biz,
            account: TEST_ACCOUNTS.A.name,
            title: "临时标签页文章",
            isVerify: false,
          },
        },
      });
      return;
    }

    // 10. Default fallback
    sendResult(socket, id, { result: { value: null } });
  };

  const server = http.createServer((req, res) => {
    const urlPath = (req.url || "/").split("?")[0];
    log.httpRequests.push({ method: req.method, url: req.url, ts: Date.now() });

    if (urlPath === "/json/version") {
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(
        JSON.stringify({
          Browser: "MockEdge/130.0.0.0",
          "Protocol-Version": "1.3",
          webSocketDebuggerUrl: `ws://127.0.0.1:${port}${browserWsPath}`,
        })
      );
      return;
    }
    if (urlPath === "/json/list" || urlPath === "/json") {
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(
        JSON.stringify(
          state.targets.map((t) => ({
            id: t.id,
            type: t.type,
            title: t.title,
            url: t.url,
            webSocketDebuggerUrl: `ws://127.0.0.1:${port}${t.wsPath}`,
          }))
        )
      );
      return;
    }
    res.writeHead(404);
    res.end("Not Found");
  });

  server.on("upgrade", (req, socket) => {
    const reqPath = (req.url || "/").split("?")[0];
    const key = req.headers["sec-websocket-key"];
    if (!key) {
      socket.destroy();
      return;
    }
    const accept = crypto
      .createHash("sha1")
      .update(`${key}258EAFA5-E914-47DA-95CA-C5AB0DC85B11`)
      .digest("base64");

    socket.write(
      [
        "HTTP/1.1 101 Switching Protocols",
        "Upgrade: websocket",
        "Connection: Upgrade",
        `Sec-WebSocket-Accept: ${accept}`,
        "",
        "",
      ].join("\r\n")
    );

    log.wsConnections++;
    activeSockets.add(socket);

    let targetId = "browser";
    if (reqPath !== browserWsPath) {
      const target = state.targets.find((t) => t.wsPath === reqPath);
      targetId = target ? target.id : reqPath.split("/").pop() || "page";
      let set = pageSockets.get(targetId);
      if (!set) {
        set = new Set();
        pageSockets.set(targetId, set);
      }
      set.add(socket);
    }

    attachWsFrameParser(socket, {
      onMessage: async (raw) => {
        let msg;
        try {
          msg = JSON.parse(raw);
        } catch {
          return;
        }
        const { id, method, params = {} } = msg;
        log.commands.push({ targetId, id, method, params, ts: Date.now() });

        if (onCommand) {
          const custom = await onCommand({ id, method, params, targetId, socket, state, log });
          if (custom === "hang") return;
          if (custom === "close_ws") {
            socket.destroy();
            return;
          }
          if (custom && custom.handled) {
            if (custom.error) sendError(socket, id, custom.error.code ?? -32000, custom.error.message || "Error");
            else sendResult(socket, id, custom.result ?? {});
            return;
          }
        }

        if (method === "Runtime.evaluate") {
          await handleEvaluate(String(params.expression || ""), { id, socket, targetId });
          return;
        }
        if (method === "Runtime.terminateExecution") {
          log.terminations++;
          sendResult(socket, id, {});
          return;
        }
        if (method === "Network.getCookies") {
          sendResult(socket, id, { cookies: state.cookies.map((c) => ({ ...c })) });
          return;
        }
        if (method === "Network.clearBrowserCookies") {
          state.cookies = [];
          sendResult(socket, id, {});
          return;
        }
        if (method === "Page.reload") {
          log.reloads++;
          if (onReload) {
            await onReload({ state, targetId, socket, log });
          }
          sendResult(socket, id, {});
          sendWsText(socket, JSON.stringify({ method: "Page.loadEventFired", params: { timestamp: Date.now() / 1000 } }));
          return;
        }
        if (method === "Page.navigate") {
          if (params.url) {
            state.pageState.href = String(params.url);
            const t = state.targets.find((x) => x.id === targetId);
            if (t) t.url = String(params.url);
          }
          sendResult(socket, id, { frameId: "frame-1" });
          return;
        }
        if (method === "Target.createTarget") {
          log.targetCreates++;
          const newId = `page-${++targetSeq}`;
          const newTarget = {
            id: newId,
            type: "page",
            url: params.url || `${origin}/`,
            title: kind === "mp-admin" ? "微信公众平台" : "微信读书",
            wsPath: `/devtools/page/${newId}`,
          };
          if (onCreateTarget) {
            await onCreateTarget({ newTarget, params, state });
          }
          state.targets.push(newTarget);
          sendResult(socket, id, { targetId: newTarget.id });
          return;
        }
        if (method === "Target.closeTarget") {
          log.targetCloses++;
          state.targets = state.targets.filter((t) => t.id !== params.targetId);
          sendResult(socket, id, { success: true });
          return;
        }
        if (method === "Target.getTargetInfo") {
          const t = state.targets.find((x) => x.id === params.targetId);
          if (!t) {
            sendError(socket, id, -32000, "No target with given id found");
            return;
          }
          sendResult(socket, id, {
            targetInfo: {
              targetId: t.id,
              type: t.type,
              title: t.title,
              url: t.url,
              attached: false,
            },
          });
          return;
        }
        if (method === "Target.getTargets") {
          sendResult(socket, id, {
            targetInfos: state.targets.map((t) => ({
              targetId: t.id,
              type: t.type,
              title: t.title,
              url: t.url,
              attached: false,
            })),
          });
          return;
        }
        if (
          method === "Page.enable" ||
          method === "Page.bringToFront" ||
          method === "Target.setDiscoverTargets"
        ) {
          sendResult(socket, id, {});
          return;
        }
        if (method === "Page.captureScreenshot") {
          // 1x1 PNG base64
          sendResult(socket, id, {
            data: "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==",
          });
          return;
        }
        sendResult(socket, id, {});
      },
      onClose: () => {
        activeSockets.delete(socket);
        const set = pageSockets.get(targetId);
        if (set) {
          set.delete(socket);
          if (set.size === 0) pageSockets.delete(targetId);
        }
      },
    });
  });

  await new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(port, "127.0.0.1", resolve);
  });

  return {
    port,
    baseUrl: `http://127.0.0.1:${port}`,
    state,
    log,
    pushEvent(method, params = {}, targetId = null) {
      const payload = JSON.stringify({ method, params });
      if (targetId) {
        const set = pageSockets.get(targetId);
        if (set) {
          for (const s of set) sendWsText(s, payload);
        }
      } else {
        for (const [tid, set] of pageSockets.entries()) {
          if (tid !== "browser") {
            for (const s of set) sendWsText(s, payload);
          }
        }
      }
    },
    dropPageSockets(targetId = null) {
      for (const [tid, set] of [...pageSockets.entries()]) {
        if (targetId && tid !== targetId) continue;
        for (const s of [...set]) {
          try {
            s.destroy();
          } catch {}
        }
      }
    },
    replacePageTarget({ id = `page-${++targetSeq}`, url = `${origin}/`, title = "" } = {}) {
      const next = {
        id,
        type: "page",
        url,
        title: title || (kind === "mp-admin" ? "微信公众平台" : "微信读书"),
        wsPath: `/devtools/page/${id}`,
      };
      state.targets = [next];
      return next;
    },
    setCookies(nextCookies) {
      state.cookies = nextCookies.map((c) => ({ ...c }));
    },
    setPageState(patch) {
      Object.assign(state.pageState, patch);
    },
    async close() {
      for (const s of [...activeSockets]) {
        try {
          s.destroy();
        } catch {}
      }
      activeSockets.clear();
      pageSockets.clear();
      try {
        server.closeAllConnections?.();
      } catch {}
      await new Promise((resolve) => server.close(() => resolve()));
    },
  };
}

/**
 * Programmable Mock HTTP server for public article fetches & webhook deliveries.
 */
export async function createMockHttpServer(handler = null) {
  const port = await getFreePort();
  const requests = [];
  const openSockets = new Set();

  const server = http.createServer(async (req, res) => {
    const chunks = [];
    req.on("data", (c) => chunks.push(c));
    req.on("end", async () => {
      const rawBody = Buffer.concat(chunks).toString("utf8");
      let json = null;
      try {
        json = rawBody ? JSON.parse(rawBody) : null;
      } catch {}
      const urlObj = new URL(req.url || "/", `http://127.0.0.1:${port}`);
      const rec = {
        method: req.method,
        url: req.url,
        pathname: urlObj.pathname,
        searchParams: urlObj.searchParams,
        headers: req.headers,
        body: rawBody,
        json,
        ts: Date.now(),
      };
      requests.push(rec);

      if (handler) {
        const handled = await handler(rec, res, req);
        if (handled) return;
      }

      if (urlObj.pathname.startsWith("/wecom")) {
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ errcode: 0, errmsg: "ok" }));
        return;
      }
      if (urlObj.pathname.startsWith("/feishu")) {
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ code: 0, msg: "success" }));
        return;
      }
      if (urlObj.pathname.startsWith("/dingtalk")) {
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ errcode: 0, errmsg: "ok" }));
        return;
      }
      if (urlObj.pathname.startsWith("/custom")) {
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ ok: true }));
        return;
      }

      res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
      res.end(makeWechatArticleHtml());
    });
  });

  server.on("connection", (sock) => {
    openSockets.add(sock);
    sock.on("close", () => openSockets.delete(sock));
  });

  await new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(port, "127.0.0.1", resolve);
  });

  return {
    port,
    baseUrl: `http://127.0.0.1:${port}`,
    requests,
    async close() {
      for (const sock of [...openSockets]) {
        try {
          sock.destroy();
        } catch {}
      }
      openSockets.clear();
      try {
        server.closeAllConnections?.();
      } catch {}
      await new Promise((resolve) => server.close(() => resolve()));
    },
  };
}

function trackChildLifecycle(child) {
  let exitInfo = null;
  let closed = false;
  const exitPromise = new Promise((resolve) => {
    child.once("exit", (code, signal) => {
      exitInfo = { code, signal };
      resolve(exitInfo);
    });
  });
  const closePromise = new Promise((resolve) => {
    child.once("close", (code, signal) => {
      closed = true;
      if (!exitInfo) exitInfo = { code, signal };
      resolve(exitInfo);
    });
  });
  return {
    get closed() {
      return closed;
    },
    get exitInfo() {
      return exitInfo;
    },
    exitPromise,
    closePromise,
  };
}

export async function buildIsolatedEnv(
  workspace,
  { wereadPort = 0, mpAdminPort = 0, env = {} } = {}
) {
  const [effectiveWereadPort, effectiveMpAdminPort] = await Promise.all([
    wereadPort ? Promise.resolve(wereadPort) : workspace?.defaultWereadPort ? Promise.resolve(workspace.defaultWereadPort) : getFreePort(),
    mpAdminPort ? Promise.resolve(mpAdminPort) : workspace?.defaultMpAdminPort ? Promise.resolve(workspace.defaultMpAdminPort) : getFreePort(),
  ]);
  return {
    ...process.env,
    WEREAD_CDP_PORT: String(effectiveWereadPort),
    MP_ADMIN_CDP_PORT: String(effectiveMpAdminPort),
    WEREAD_BROWSER_PATH: process.execPath,
    CHROME_PATH: process.execPath,
    ...env,
  };
}

export function buildIsolatedEnvSync(
  workspace,
  { wereadPort = 0, mpAdminPort = 0, env = {} } = {}
) {
  const effectiveWereadPort = wereadPort || workspace?.defaultWereadPort;
  const effectiveMpAdminPort = mpAdminPort || workspace?.defaultMpAdminPort;
  if (!effectiveWereadPort || !effectiveMpAdminPort) {
    throw new Error("buildIsolatedEnvSync requires explicit ports or workspace.defaultWereadPort/defaultMpAdminPort");
  }
  return {
    ...process.env,
    WEREAD_CDP_PORT: String(effectiveWereadPort),
    MP_ADMIN_CDP_PORT: String(effectiveMpAdminPort),
    WEREAD_BROWSER_PATH: process.execPath,
    CHROME_PATH: process.execPath,
    ...env,
  };
}

export async function terminateChildTree(child, lifecycle = null) {
  if (!child) return { code: null, signal: null };
  const lc = lifecycle || trackChildLifecycle(child);
  if (child.exitCode === null && child.signalCode === null && !child.killed) {
    try {
      child.kill("SIGTERM");
    } catch {}
    const exited = await Promise.race([
      lc.exitPromise.then(() => true),
      sleep(2500).then(() => false),
    ]);
    if (!exited && child.exitCode === null && child.signalCode === null) {
      if (process.platform === "win32" && child.pid) {
        await new Promise((resolve) => {
          execFile("taskkill", ["/PID", String(child.pid), "/T", "/F"], { windowsHide: true }, () => resolve());
        });
      } else {
        try {
          child.kill("SIGKILL");
        } catch {}
      }
      await Promise.race([lc.exitPromise, sleep(1500)]);
    }
  }
  try {
    child.stdin?.destroy();
    child.stdout?.destroy();
    child.stderr?.destroy();
  } catch {}
  if (!lc.closed) {
    await Promise.race([lc.closePromise, sleep(400)]);
  }
  return lc.exitInfo || { code: child.exitCode, signal: child.signalCode };
}

export async function startIsolatedWebServer(
  workspace,
  { wereadPort = 0, mpAdminPort = 0, strictPort = true, port = null, extraArgs = [], env = {} } = {}
) {
  const chosenPort = port ?? (await getFreePort());
  const args = [path.join(workspace.rootDir, "web-server.mjs"), "--port", String(chosenPort)];
  if (strictPort) args.push("--strict-port");
  args.push(...extraArgs);

  const childEnv = await buildIsolatedEnv(workspace, { wereadPort, mpAdminPort, env });
  const child = spawn(process.execPath, args, {
    cwd: workspace.rootDir,
    env: childEnv,
    stdio: ["ignore", "pipe", "pipe"],
    windowsHide: true,
  });
  const lc = trackChildLifecycle(child);

  let stdout = "";
  let stderr = "";
  child.stdout.on("data", (d) => {
    stdout += d.toString("utf8");
  });
  child.stderr.on("data", (d) => {
    stderr += d.toString("utf8");
  });

  const stop = async (sig = "SIGTERM") => {
    if (lc.closed || child.exitCode !== null || child.signalCode !== null) {
      try {
        child.stdout?.destroy();
        child.stderr?.destroy();
      } catch {}
      if (!lc.closed) await Promise.race([lc.closePromise, sleep(400)]);
      return lc.exitInfo || { code: child.exitCode, signal: child.signalCode };
    }
    try {
      child.kill(sig);
    } catch {}
    const clean = await Promise.race([lc.exitPromise, sleep(3500).then(() => null)]);
    if (clean) {
      try {
        child.stdout?.destroy();
        child.stderr?.destroy();
      } catch {}
      if (!lc.closed) await Promise.race([lc.closePromise, sleep(400)]);
      return clean;
    }
    return await terminateChildTree(child, lc);
  };
  workspace?.deferCleanup?.(() => stop());

  const baseUrl = `http://127.0.0.1:${chosenPort}`;
  let exitedEarly = false;
  let earlyCode = null;
  lc.exitPromise.then(({ code }) => {
    exitedEarly = true;
    earlyCode = code;
  });

  const deadline = Date.now() + 12000;
  while (Date.now() < deadline) {
    if (exitedEarly) {
      await stop();
      throw new Error(`web-server exited early (code=${earlyCode}):\nSTDOUT:\n${stdout}\nSTDERR:\n${stderr}`);
    }
    try {
      const res = await fetch(`${baseUrl}/api/state`, { signal: AbortSignal.timeout(1000) });
      if (res.ok) {
        return {
          port: chosenPort,
          baseUrl,
          child,
          getStdout: () => stdout,
          getStderr: () => stderr,
          stop,
        };
      }
    } catch {}
    await sleep(100);
  }

  await terminateChildTree(child, lc);
  throw new Error(`Timed out waiting for web-server on ${baseUrl}\nSTDOUT:\n${stdout}\nSTDERR:\n${stderr}`);
}

export async function runIsolatedCli(
  workspace,
  cliArgs = [],
  { wereadPort = 0, mpAdminPort = 0, timeoutMs = 45000, env = {} } = {}
) {
  const childEnv = await buildIsolatedEnv(workspace, { wereadPort, mpAdminPort, env });
  const child = spawn(process.execPath, [path.join(workspace.rootDir, "cli.mjs"), ...cliArgs], {
    cwd: workspace.rootDir,
    env: childEnv,
    stdio: ["ignore", "pipe", "pipe"],
    windowsHide: true,
  });
  const lc = trackChildLifecycle(child);

  let stdout = "";
  let stderr = "";
  child.stdout.on("data", (d) => {
    stdout += d.toString("utf8");
  });
  child.stderr.on("data", (d) => {
    stderr += d.toString("utf8");
  });

  let timedOut = false;
  const timer = setTimeout(() => {
    timedOut = true;
    terminateChildTree(child, lc).catch(() => {});
  }, timeoutMs);

  const info = await lc.exitPromise;
  clearTimeout(timer);
  if (!lc.closed) {
    await Promise.race([lc.closePromise, sleep(400)]);
  }
  try {
    child.stdout?.destroy();
    child.stderr?.destroy();
  } catch {}
  return { code: info.code, signal: info.signal, timedOut, stdout, stderr };
}

export async function startIsolatedMcpHttpServer(
  workspace,
  { wereadPort = 0, mpAdminPort = 0, env = {} } = {}
) {
  const port = await getFreePort();
  const childEnv = await buildIsolatedEnv(workspace, { wereadPort, mpAdminPort, env });
  const child = spawn(
    process.execPath,
    [path.join(workspace.rootDir, "mcp-server.mjs"), "--http", "--port", String(port)],
    {
      cwd: workspace.rootDir,
      env: childEnv,
      stdio: ["ignore", "pipe", "pipe"],
      windowsHide: true,
    }
  );
  const lc = trackChildLifecycle(child);
  const stop = () => terminateChildTree(child, lc);
  workspace?.deferCleanup?.(stop);

  let stdout = "";
  let stderr = "";
  child.stdout.on("data", (d) => {
    stdout += d.toString("utf8");
  });
  child.stderr.on("data", (d) => {
    stderr += d.toString("utf8");
  });

  const baseUrl = `http://127.0.0.1:${port}`;
  const deadline = Date.now() + 10000;
  while (Date.now() < deadline) {
    if (child.exitCode !== null) {
      await stop();
      throw new Error(`mcp-server exited early (code=${child.exitCode}): ${stderr}`);
    }
    try {
      const res = await fetch(`${baseUrl}/health`, { signal: AbortSignal.timeout(1000) });
      if (res.ok) {
        return {
          port,
          baseUrl,
          child,
          getStdout: () => stdout,
          getStderr: () => stderr,
          stop,
        };
      }
    } catch {}
    await sleep(100);
  }
  await stop();
  throw new Error(`Timed out waiting for mcp-server on ${baseUrl}`);
}

export function spawnIsolatedMcpStdio(workspace, { wereadPort = 0, mpAdminPort = 0, env = {} } = {}) {
  const childEnv = buildIsolatedEnvSync(workspace, { wereadPort, mpAdminPort, env });
  const child = spawn(process.execPath, [path.join(workspace.rootDir, "mcp-server.mjs")], {
    cwd: workspace.rootDir,
    env: childEnv,
    stdio: ["pipe", "pipe", "pipe"],
    windowsHide: true,
  });
  const lc = trackChildLifecycle(child);
  const stop = () => terminateChildTree(child, lc);
  workspace?.deferCleanup?.(stop);

  let buf = "";
  const waiters = new Map(); // id -> { resolve, reject, timer }
  const rejectAllWaiters = (err) => {
    for (const [id, w] of waiters.entries()) {
      clearTimeout(w.timer);
      waiters.delete(id);
      w.reject(err);
    }
  };

  child.once("exit", (code, signal) => {
    rejectAllWaiters(new Error(`MCP stdio child exited prematurely (code=${code}, signal=${signal})`));
  });
  child.once("error", (err) => {
    rejectAllWaiters(err);
  });

  child.stdout.on("data", (chunk) => {
    buf += chunk.toString("utf8");
    const lines = buf.split(/\r?\n/);
    buf = lines.pop() || "";
    for (const line of lines) {
      const trimmed = line.trim();
      if (!trimmed) continue;
      try {
        const parsed = JSON.parse(trimmed);
        if (parsed && parsed.id !== undefined && waiters.has(parsed.id)) {
          const w = waiters.get(parsed.id);
          waiters.delete(parsed.id);
          clearTimeout(w.timer);
          w.resolve(parsed);
        }
      } catch {}
    }
  });

  return {
    child,
    async rpc(msg, timeoutMs = 8000) {
      if (child.exitCode !== null || child.signalCode !== null || child.killed) {
        throw new Error(`MCP stdio child is not running (exitCode=${child.exitCode})`);
      }
      if (msg?.id === undefined || msg?.id === null) {
        throw new Error("MCP stdio rpc requires numeric/string msg.id");
      }
      if (waiters.has(msg.id)) {
        throw new Error(`Duplicate pending JSON-RPC id: ${msg.id}`);
      }
      const p = new Promise((resolve, reject) => {
        const timer = setTimeout(() => {
          waiters.delete(msg.id);
          reject(new Error(`MCP stdio timeout waiting for response to ${msg.method} (id=${msg.id})`));
        }, timeoutMs);
        waiters.set(msg.id, { resolve, reject, timer });
      });
      try {
        child.stdin.write(JSON.stringify(msg) + "\n");
      } catch (err) {
        const w = waiters.get(msg.id);
        if (w) {
          clearTimeout(w.timer);
          waiters.delete(msg.id);
        }
        throw err;
      }
      return await p;
    },
    stop,
  };
}

export async function readSseEvents(
  url,
  { stopOnTypes = ["done", "error_event"], maxEvents = 200, timeoutMs = 45000, signal = null } = {}
) {
  const ac = new AbortController();
  const timer = setTimeout(() => ac.abort(new Error("sse_timeout")), timeoutMs);
  const onOuterAbort = () => ac.abort(signal.reason || new Error("sse_aborted"));
  if (signal) {
    if (signal.aborted) ac.abort(signal.reason);
    else signal.addEventListener("abort", onOuterAbort, { once: true });
  }

  const events = [];
  const comments = [];
  let reader = null;
  try {
    const res = await fetch(url, { signal: ac.signal });
    if (!res.ok || !res.body) {
      throw new Error(`SSE HTTP ${res.status}`);
    }
    reader = res.body.getReader();
    const decoder = new TextDecoder();
    let buffer = "";
    let curEvent = "";
    let curData = [];

    while (events.length < maxEvents) {
      const { value, done } = await reader.read();
      if (done) break;
      buffer += decoder.decode(value, { stream: true });
      const lines = buffer.split(/\r?\n/);
      buffer = lines.pop() || "";

      for (const line of lines) {
        if (line === "") {
          if (curData.length > 0) {
            const raw = curData.join("\n");
            let parsed = raw;
            try {
              parsed = JSON.parse(raw);
            } catch {}
            const item = { event: curEvent || parsed?.type || "message", data: parsed };
            events.push(item);
            if (stopOnTypes.includes(item.event) || stopOnTypes.includes(parsed?.type)) {
              return { events, comments };
            }
          }
          curEvent = "";
          curData = [];
        } else if (line.startsWith(":")) {
          comments.push(line.slice(1).trim());
        } else if (line.startsWith("event:")) {
          curEvent = line.slice(6).trim();
        } else if (line.startsWith("data:")) {
          curData.push(line.slice(5).trim());
        }
      }
    }
    return { events, comments };
  } finally {
    clearTimeout(timer);
    if (signal) signal.removeEventListener("abort", onOuterAbort);
    try {
      await reader?.cancel();
    } catch {}
  }
}

export async function waitForJobTerminal(baseUrl, jobId, { timeoutMs = 45000 } = {}) {
  const { events, comments } = await readSseEvents(`${baseUrl}/api/jobs/${jobId}/events`, {
    stopOnTypes: ["done", "error_event"],
    timeoutMs,
  });
  const terminal = events.find((e) => e.event === "done" || e.event === "error_event");
  return { events, comments, terminal };
}
