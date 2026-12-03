"use strict";

const http = require("node:http");
const crypto = require("node:crypto");
const { WebSocketServer, WebSocket } = require("ws");

const PORT = Number(process.env.PORT || 8080);
const CODE_TTL_MS = 5 * 60 * 1000;
const REQUEST_TTL_MS = 60 * 1000;

const server = http.createServer((req, res) => {
  if (req.url === "/health") {
    res.writeHead(200, {
      "content-type": "application/json; charset=utf-8",
      "cache-control": "no-store"
    });
    res.end(JSON.stringify({
      ok: true,
      service: "ryuko-pairing",
      version: 1,
      websocket: "available"
    }));
    return;
  }

  res.writeHead(404, { "content-type": "text/plain; charset=utf-8" });
  res.end("Not found");
});

const wss = new WebSocketServer({
  server,
  path: "/",
  maxPayload: 4096,
  perMessageDeflate: false,
  clientTracking: true
});

const targets = new Map();
const requests = new Map();
const socketMeta = new WeakMap();

function log(event, details = {}) {
  console.log(JSON.stringify({
    time: new Date().toISOString(),
    event,
    ...details
  }));
}

function send(ws, payload) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(payload), (err) => {
      if (err) log("send_error", { message: err.message });
    });
  }
}

function makeCode() {
  let code;
  do {
    code = String(crypto.randomInt(100000, 1000000));
  } while (targets.has(code));
  return code;
}

function unregister(ws, close = {}) {
  const meta = socketMeta.get(ws);
  if (!meta) return;

  log("socket_closed", {
    role: meta.role || "unknown",
    code: close.code ?? null,
    reason: close.reason || ""
  });

  if (meta.role === "target" && meta.code) {
    const entry = targets.get(meta.code);
    if (entry && entry.ws === ws) targets.delete(meta.code);

    for (const [id, request] of requests) {
      if (request.target === ws) {
        send(request.host, {
          type: "pairing_status",
          result: "target_disconnected"
        });
        requests.delete(id);
      }
    }
  }

  if (meta.role === "host" && meta.requestId) {
    const request = requests.get(meta.requestId);
    if (request && request.host === ws) requests.delete(meta.requestId);
  }
}
wss.on("connection", (ws, req) => {
  socketMeta.set(ws, { role: "unknown" });
  ws.isAlive = true;

  log("websocket_connected", {
    path: req.url,
    forwardedProto: req.headers["x-forwarded-proto"] || null
  });

  ws.on("pong", () => {
    ws.isAlive = true;
  });

  ws.on("message", (raw) => {
    let message;

    try {
      message = JSON.parse(raw.toString());
    } catch {
      send(ws, { type: "error", message: "Invalid JSON" });
      return;
    }

    if (!message || typeof message.type !== "string") {
      send(ws, { type: "error", message: "Message type is required" });
      return;
    }

    const meta = socketMeta.get(ws) || { role: "unknown" };

    log("message_received", {
      role: meta.role,
      type: message.type
    });

    if (message.type === "target_register") {
      if (meta.role !== "unknown") {
        send(ws, {
          type: "error",
          message: "Socket already registered"
        });
        return;
      }

      const code = makeCode();

      socketMeta.set(ws, {
        role: "target",
        code
      });

      targets.set(code, {
        ws,
        expiresAt: Date.now() + CODE_TTL_MS
      });

      log("target_registered", {
        activeTargets: targets.size
      });

      send(ws, {
        type: "registered",
        code,
        expiresInSeconds: 300
      });

      return;
    }

    if (message.type === "host_request") {
      if (meta.role !== "unknown") {
        send(ws, {
          type: "error",
          message: "Socket already used"
        });
        return;
      }

      const code = String(message.code || "");

      if (!/^[0-9]{6}$/.test(code)) {
        send(ws, {
          type: "error",
          message: "Pairing code must be six digits"
        });
        return;
      }

      const entry = targets.get(code);

      if (
        !entry ||
        entry.expiresAt < Date.now() ||
        entry.ws.readyState !== WebSocket.OPEN
      ) {
        send(ws, {
          type: "error",
          message: "Code not found, expired, or target offline"
        });
        return;
      }

      const requestId = crypto.randomUUID();

      socketMeta.set(ws, {
        role: "host",
        requestId
      });

      requests.set(requestId, {
        host: ws,
        target: entry.ws,
        createdAt: Date.now()
      });

      send(entry.ws, {
        type: "host_request",
        requestId
      });

      send(ws, {
        type: "pairing_status",
        result: "awaiting_target_approval"
      });

      log("pairing_request_created", {
        pendingRequests: requests.size
      });

      return;
      }
        if (message.type === "target_decision") {
      if (
        meta.role !== "target" ||
        typeof message.requestId !== "string"
      ) {
        send(ws, {
          type: "error",
          message: "Invalid target decision"
        });
        return;
      }

      const request = requests.get(message.requestId);

      if (!request || request.target !== ws) {
        send(ws, {
          type: "error",
          message: "Pairing request expired"
        });
        return;
      }

      const approved = message.approved === true;

      send(request.host, {
        type: "pairing_status",
        result: approved ? "approved" : "declined"
      });

      send(ws, {
        type: "pairing_result",
        result: approved ? "approved" : "declined"
      });

      requests.delete(message.requestId);

      log("pairing_decided", { approved });
      return;
    }

    send(ws, {
      type: "error",
      message: "Unknown message type"
    });
  });

  ws.on("close", (code, reason) => {
    unregister(ws, {
      code,
      reason: reason.toString()
    });
  });

  ws.on("error", (error) => {
    log("websocket_error", {
      role: (socketMeta.get(ws) || {}).role || "unknown",
      message: error.message
    });

    unregister(ws);
  });
});

const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) {
      log("heartbeat_timeout");
      ws.terminate();
      continue;
    }

    ws.isAlive = false;

    if (ws.readyState === WebSocket.OPEN) {
      ws.ping();
    }
  }
}, 25000);

heartbeat.unref();

const cleanup = setInterval(() => {
  const now = Date.now();

  for (const [code, entry] of targets) {
    if (
      entry.expiresAt <= now ||
      entry.ws.readyState !== WebSocket.OPEN
    ) {
      targets.delete(code);
    }
  }

  for (const [id, request] of requests) {
    if (now - request.createdAt > REQUEST_TTL_MS) {
      send(request.host, {
        type: "pairing_status",
        result: "request_expired"
      });

      send(request.target, {
        type: "pairing_result",
        result: "request_expired"
      });

      requests.delete(id);

      log("pairing_request_expired");
    }
  }
}, 10000);

cleanup.unref();

wss.on("wsClientError", (error) => {
  log("websocket_handshake_error", {
    message: error.message
  });
});

server.on("error", (error) => {
  log("http_server_error", {
    message: error.message
  });
});

server.listen(PORT, "0.0.0.0", () => {
  log("server_listening", { port: PORT });
});
