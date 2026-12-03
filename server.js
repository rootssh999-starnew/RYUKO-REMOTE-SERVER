"use strict";

const http = require("node:http");
const crypto = require("node:crypto");
const { WebSocketServer, WebSocket } = require("ws");

const PORT = Number(process.env.PORT || 8080);
const server = http.createServer((req, res) => {
  if (req.url === "/health") {
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify({ ok: true, service: "ryuko-pairing", version: 1 }));
    return;
  }
  res.writeHead(404); res.end("Not found");
});
const wss = new WebSocketServer({
  server,
  maxPayload: 4096,
  perMessageDeflate: false
});

const targets = new Map();       // code -> target websocket
const hostRequests = new Map();  // requestId -> host websocket + target socket
const socketMeta = new WeakMap();

function send(ws, obj) {
  if (ws && ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(obj));
}
function newCode() {
  let code;
  do { code = String(crypto.randomInt(100000, 1000000)); }
  while (targets.has(code));
  return code;
}
function removeSocket(ws) {
  const meta = socketMeta.get(ws);
  if (!meta) return;
  if (meta.role === "target" && meta.code && targets.get(meta.code) === ws) {
    targets.delete(meta.code);
    for (const [id, req] of hostRequests) {
      if (req.target === ws) {
        send(req.host, { type: "pairing_status", result: "target_disconnected" });
        hostRequests.delete(id);
      }
    }
  }
  if (meta.role === "host" && meta.requestId) {
    const req = hostRequests.get(meta.requestId);
    if (req && req.host === ws) hostRequests.delete(meta.requestId);
  }
}

wss.on("connection", (ws) => {
  socketMeta.set(ws, { role: "unknown" });
  ws.on("message", (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); }
    catch { send(ws, { type: "error", message: "Invalid JSON" }); return; }

    const meta = socketMeta.get(ws) || { role: "unknown" };
    if (msg.type === "target_register") {
      if (meta.role !== "unknown") {
        send(ws, { type: "error", message: "Socket already registered" }); return;
      }
      const code = newCode();
      socketMeta.set(ws, { role: "target", code });
      targets.set(code, ws);
      send(ws, { type: "registered", code });
      return;
    }

    if (msg.type === "host_request") {
      if (meta.role !== "unknown") {
        send(ws, { type: "error", message: "Socket already used" }); return;
      }
      const code = String(msg.code || "");
      if (!/^[0-9]{6}$/.test(code)) {
        send(ws, { type: "error", message: "Pairing code must be six digits" }); return;
      }
      const target = targets.get(code);
      if (!target || target.readyState !== WebSocket.OPEN) {
        send(ws, { type: "error", message: "Code not found or target is offline" }); return;
      }
      const requestId = crypto.randomUUID();
      socketMeta.set(ws, { role: "host", requestId });
      hostRequests.set(requestId, { host: ws, target, createdAt: Date.now() });
      send(target, { type: "host_request", requestId });
      send(ws, { type: "pairing_status", result: "awaiting_target_approval" });
      return;
    }

    if (msg.type === "target_decision") {
      if (meta.role !== "target" || typeof msg.requestId !== "string") {
        send(ws, { type: "error", message: "Invalid target decision" }); return;
      }
      const req = hostRequests.get(msg.requestId);
      if (!req || req.target !== ws) {
        send(ws, { type: "error", message: "Pairing request expired" }); return;
      }
      const approved = msg.approved === true;
      send(req.host, { type: "pairing_status", result: approved ? "approved" : "declined" });
      send(ws, { type: "pairing_result", result: approved ? "approved" : "declined" });
      hostRequests.delete(msg.requestId);
      return;
    }

    send(ws, { type: "error", message: "Unknown message type" });
  });

  ws.on("close", () => removeSocket(ws));
  ws.on("error", () => removeSocket(ws));
});

setInterval(() => {
  const now = Date.now();
  for (const [id, req] of hostRequests) {
    if (now - req.createdAt > 60_000) {
      send(req.host, { type: "pairing_status", result: "request_expired" });
      send(req.target, { type: "pairing_result", result: "request_expired" });
      hostRequests.delete(id);
    }
  }
}, 10_000).unref();

server.listen(PORT, "0.0.0.0", () => {
  console.log(`RYUKO pairing server listening on ${PORT}`);
});
