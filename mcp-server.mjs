#!/usr/bin/env node
/**
 * Standalone Local MCP Server (stdio or Streamable HTTP)
 */
import crypto from "node:crypto";
import fsSync from "node:fs";
import http from "node:http";
import readline from "node:readline";
import { fileURLToPath } from "node:url";
import { SERVER_INFO, handleJsonRpcMessage } from "./src/mcp-core.mjs";

export const MAX_MCP_BODY_BYTES = 5 * 1024 * 1024;

export function readRequestBodyWithLimit(req, maxBytes = MAX_MCP_BODY_BYTES) {
  const drainAndRejectTooLarge = (bytes) =>
    new Promise((resolve) => {
      let done = false;
      const finish = () => {
        if (done) return;
        done = true;
        clearTimeout(timer);
        resolve({ tooLarge: true, bytes });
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

  const cl = Number(req.headers["content-length"] || 0);
  if (Number.isFinite(cl) && cl > maxBytes) {
    return drainAndRejectTooLarge(cl);
  }
  return new Promise((resolve, reject) => {
    const chunks = [];
    let total = 0;
    let settled = false;
    req.on("data", (chunk) => {
      if (settled) return;
      total += chunk.length;
      if (total > maxBytes) {
        settled = true;
        chunks.length = 0;
        drainAndRejectTooLarge(total).then(resolve);
        return;
      }
      chunks.push(chunk);
    });
    req.on("end", () => {
      if (settled) return;
      settled = true;
      resolve({ tooLarge: false, body: Buffer.concat(chunks).toString("utf8") });
    });
    req.on("error", (err) => {
      if (settled) return;
      settled = true;
      reject(err);
    });
  });
}

export function startStdioServer({ handleMessage = handleJsonRpcMessage } = {}) {
  const rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
  const activePromises = new Set();
  const activeControllers = new Set();
  const inflightById = new Map();
  let shuttingDown = false;
  let shutdownPromise = null;

  rl.on("line", async (line) => {
    const trimmed = line.trim();
    if (!trimmed) return;
    let msg;
    try {
      msg = JSON.parse(trimmed);
    } catch {
      process.stdout.write(
        JSON.stringify({ jsonrpc: "2.0", id: null, error: { code: -32700, message: "Parse error" } }) + "\n"
      );
      return;
    }
    if (shuttingDown) {
      if (msg?.id !== undefined && msg?.id !== null) {
        process.stdout.write(
          JSON.stringify({
            jsonrpc: "2.0",
            id: msg.id,
            error: { code: -32000, message: "MCP server is shutting down" },
          }) + "\n"
        );
      }
      return;
    }
    const ac = new AbortController();
    activeControllers.add(ac);
    const hasId = msg?.id !== undefined && msg?.id !== null;
    if (hasId) {
      inflightById.set(msg.id, ac);
    }
    let taskSettled = false;
    let task = null;
    task = (async () => {
      try {
        const resp = await handleMessage(msg, {
          signal: ac.signal,
          onCancelRequest: (reqId, reason) => {
            const target = inflightById.get(reqId);
            if (target && !target.signal.aborted) {
              target.abort(new Error(reason ? String(reason) : "mcp_cancelled"));
            }
          },
        });
        if (resp !== null && !shuttingDown) {
          process.stdout.write(JSON.stringify(resp) + "\n");
        }
      } finally {
        taskSettled = true;
        if (hasId && inflightById.get(msg.id) === ac) {
          inflightById.delete(msg.id);
        }
        activeControllers.delete(ac);
        if (task) {
          activePromises.delete(task);
        }
      }
    })();
    if (!taskSettled) {
      activePromises.add(task);
    }
  });

  rl.shutdown = (sig = "SIGTERM", { timeoutMs = 50_000 } = {}) => {
    if (shutdownPromise) return shutdownPromise;
    shuttingDown = true;
    shutdownPromise = (async () => {
      for (const ac of activeControllers) {
        try {
          ac.abort(new Error(`mcp_shutdown_${sig}`));
        } catch {}
      }
      try {
        rl.close();
      } catch {}
      if (activePromises.size > 0) {
        await Promise.race([
          Promise.allSettled([...activePromises]),
          new Promise((resolve) => {
            const t = setTimeout(resolve, timeoutMs);
            if (typeof t.unref === "function") t.unref();
          }),
        ]);
      }
    })();
    return shutdownPromise;
  };
  return rl;
}

export function startHttpServer({ host = "127.0.0.1", port = 4546, handleMessage = handleJsonRpcMessage } = {}) {
  const sessions = new Set();
  const activePromises = new Set();
  const activeControllers = new Set();
  const inflightBySession = new Map();
  let shuttingDown = false;
  let shutdownPromise = null;

  const server = http.createServer(async (req, res) => {
    try {
      const url = new URL(req.url || "/", `http://${host}:${port}`);
      if (url.pathname === "/health" && req.method === "GET") {
        if (shuttingDown) {
          res.writeHead(503, { "Content-Type": "application/json; charset=utf-8" });
          res.end(JSON.stringify({ status: "shutting_down", server: SERVER_INFO }));
          return;
        }
        res.writeHead(200, { "Content-Type": "application/json; charset=utf-8" });
        res.end(JSON.stringify({ status: "ok", server: SERVER_INFO }));
        return;
      }
      if (url.pathname !== "/mcp") {
        res.writeHead(404, { "Content-Type": "application/json; charset=utf-8" });
        res.end(JSON.stringify({ error: "Not Found. Use /mcp" }));
        return;
      }
      if (shuttingDown) {
        res.writeHead(503, { "Content-Type": "application/json; charset=utf-8" });
        res.end(
          JSON.stringify({
            jsonrpc: "2.0",
            id: null,
            error: { code: -32000, message: "MCP server is shutting down" },
          })
        );
        return;
      }
      if (req.method === "DELETE") {
        const sid = req.headers["mcp-session-id"];
        if (sid) {
          const sidStr = String(sid);
          sessions.delete(sidStr);
          const sessMap = inflightBySession.get(sidStr);
          if (sessMap) {
            for (const target of sessMap.values()) {
              if (!target.signal.aborted) {
                target.abort(new Error("mcp_session_closed"));
              }
            }
            inflightBySession.delete(sidStr);
          }
        }
        res.writeHead(204);
        res.end();
        return;
      }
      if (req.method !== "POST") {
        res.writeHead(405, { "Content-Type": "application/json; charset=utf-8" });
        res.end(JSON.stringify({ error: "Method Not Allowed" }));
        return;
      }
      const readRes = await readRequestBodyWithLimit(req, MAX_MCP_BODY_BYTES);
      if (readRes.tooLarge) {
        res.writeHead(413, {
          "Content-Type": "application/json; charset=utf-8",
          Connection: "close",
        });
        res.end(JSON.stringify({ error: "Payload Too Large: request body exceeds 5MB limit" }));
        const cleanupTimer = setTimeout(() => {
          if (!req.destroyed) req.destroy();
        }, 5000);
        cleanupTimer.unref();
        req.once("end", () => clearTimeout(cleanupTimer));
        req.once("close", () => clearTimeout(cleanupTimer));
        return;
      }
      let msg;
      try {
        msg = JSON.parse(readRes.body || "");
      } catch {
        res.writeHead(400, { "Content-Type": "application/json; charset=utf-8" });
        res.end(JSON.stringify({ jsonrpc: "2.0", id: null, error: { code: -32700, message: "Parse error" } }));
        return;
      }
      if (shuttingDown) {
        res.writeHead(503, { "Content-Type": "application/json; charset=utf-8" });
        res.end(
          JSON.stringify({
            jsonrpc: "2.0",
            id: msg?.id ?? null,
            error: { code: -32000, message: "MCP server is shutting down" },
          })
        );
        return;
      }
      let sessionId = req.headers["mcp-session-id"] ? String(req.headers["mcp-session-id"]) : "";
      if (msg.method === "initialize" && !sessionId) {
        sessionId = crypto.randomUUID();
        sessions.add(sessionId);
      }
      const sessionKey = sessionId || "";
      const ac = new AbortController();
      activeControllers.add(ac);
      const onResClose = () => {
        if (!res.writableFinished && !ac.signal.aborted) {
          ac.abort(new Error("client_closed"));
        }
      };
      res.on("close", onResClose);
      if ((res.destroyed || res.closed) && !res.writableFinished && !ac.signal.aborted) {
        ac.abort(new Error("client_closed"));
      }
      const hasId = msg?.id !== undefined && msg?.id !== null;
      if (hasId) {
        let sessMap = inflightBySession.get(sessionKey);
        if (!sessMap) {
          sessMap = new Map();
          inflightBySession.set(sessionKey, sessMap);
        }
        sessMap.set(msg.id, ac);
      }
      let rpcSettled = false;
      let rpcPromise = null;
      rpcPromise = (async () => {
        try {
          if (ac.signal.aborted || res.destroyed) {
            throw Object.assign(new Error("client_closed"), { code: "aborted", errorKind: "aborted" });
          }
          return await handleMessage(msg, {
            signal: ac.signal,
            onCancelRequest: (reqId, reason) => {
              const target = inflightBySession.get(sessionKey)?.get(reqId);
              if (target && !target.signal.aborted) {
                target.abort(new Error(reason ? String(reason) : "mcp_cancelled"));
              }
            },
          });
        } finally {
          rpcSettled = true;
          res.off("close", onResClose);
          if (hasId) {
            const sessMap = inflightBySession.get(sessionKey);
            if (sessMap?.get(msg.id) === ac) {
              sessMap.delete(msg.id);
              if (sessMap.size === 0) inflightBySession.delete(sessionKey);
            }
          }
          activeControllers.delete(ac);
          if (rpcPromise) {
            activePromises.delete(rpcPromise);
          }
        }
      })();
      if (!rpcSettled) {
        activePromises.add(rpcPromise);
      }
      const resp = await rpcPromise;
      if (res.writableEnded || res.destroyed) return;
      if (resp === null) {
        const headers = sessionId ? { "Mcp-Session-Id": sessionId } : {};
        res.writeHead(202, headers);
        res.end();
        return;
      }
      const headers = { "Content-Type": "application/json; charset=utf-8" };
      if (sessionId) headers["Mcp-Session-Id"] = sessionId;
      res.writeHead(200, headers);
      res.end(JSON.stringify(resp));
    } catch (err) {
      if (res.writableEnded || res.destroyed) return;
      if (err?.code === "aborted" || err?.errorKind === "aborted") {
        if (!res.headersSent) {
          res.writeHead(shuttingDown ? 503 : 499, { "Content-Type": "application/json; charset=utf-8" });
        }
        if (!res.writableEnded && !res.destroyed) {
          res.end(JSON.stringify({ error: "请求已中止", aborted: true }));
        }
        return;
      }
      if (!res.headersSent) {
        res.writeHead(500, { "Content-Type": "application/json; charset=utf-8" });
      }
      if (!res.writableEnded && !res.destroyed) {
        res.end(JSON.stringify({ error: String(err?.message || err) }));
      }
    }
  });

  server.shutdown = (sig = "SIGTERM", { timeoutMs = 50_000 } = {}) => {
    if (shutdownPromise) return shutdownPromise;
    shuttingDown = true;
    shutdownPromise = (async () => {
      for (const ac of activeControllers) {
        try {
          ac.abort(new Error(`mcp_shutdown_${sig}`));
        } catch {}
      }
      try {
        server.closeIdleConnections?.();
      } catch {}
      const serverClosedPromise = new Promise((resolve) => {
        try {
          server.close(() => resolve());
        } catch {
          resolve();
        }
      });
      const pending = [...activePromises];
      const drainPromise =
        pending.length === 0
          ? Promise.resolve()
          : Promise.race([
              Promise.allSettled(pending),
              new Promise((resolve) => {
                const t = setTimeout(resolve, timeoutMs);
                if (typeof t.unref === "function") t.unref();
              }),
            ]);
      await Promise.all([
        drainPromise,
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
    })();
    return shutdownPromise;
  };

  server.listen(port, host, () => {
    console.error(`[wechat-article-cleaner-mcp] Streamable HTTP MCP listening at http://${host}:${port}/mcp`);
  });
  return server;
}

const isDirectRun = (() => {
  try {
    return Boolean(process.argv[1]) && fsSync.realpathSync(process.argv[1]) === fsSync.realpathSync(fileURLToPath(import.meta.url));
  } catch {
    return false;
  }
})();

if (isDirectRun) {
  const args = process.argv.slice(2);
  let target;
  if (args.includes("--http")) {
    const portIdx = args.indexOf("--port");
    const hostIdx = args.indexOf("--host");
    const port = portIdx >= 0 && args[portIdx + 1] ? Number(args[portIdx + 1]) : 4546;
    const host = hostIdx >= 0 && args[hostIdx + 1] ? args[hostIdx + 1] : "127.0.0.1";
    target = startHttpServer({ host, port });
  } else {
    target = startStdioServer();
  }
  const onSignal = async (sig) => {
    const forceTimer = setTimeout(() => process.exit(0), 51_000);
    if (typeof forceTimer.unref === "function") forceTimer.unref();
    await target.shutdown(sig).catch(() => {});
    clearTimeout(forceTimer);
    process.exit(0);
  };
  process.on("SIGTERM", () => void onSignal("SIGTERM"));
  process.on("SIGINT", () => void onSignal("SIGINT"));
}
