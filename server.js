// Mushroom City - Online Arena relay server.
// Both players connect here; it passes their messages (button presses) to each other.
// Rooms are the 5-letter codes. Nothing is stored. No packages needed (plain Node.js).
const http = require("http");
const crypto = require("crypto");
const { EventEmitter } = require("events");

// ---- a tiny WebSocket server (text messages, ping/pong, close) ----
class Sock extends EventEmitter {
  constructor(socket) {
    super(); this.socket = socket; this.readyState = 1; this.buf = Buffer.alloc(0); this.parts = [];
    socket.setNoDelay(true);
    socket.on("data", d => { this.buf = Buffer.concat([this.buf, d]); this.read(); });
    socket.on("close", () => this.closed());
    socket.on("error", () => this.closed());
  }
  read() {
    while (this.buf.length >= 2) {
      const b0 = this.buf[0], b1 = this.buf[1], fin = b0 & 0x80, op = b0 & 0x0f, masked = b1 & 0x80;
      let len = b1 & 0x7f, at = 2;
      if (len === 126) { if (this.buf.length < 4) return; len = this.buf.readUInt16BE(2); at = 4; }
      else if (len === 127) { if (this.buf.length < 10) return; len = Number(this.buf.readBigUInt64BE(2)); at = 10; }
      if (len > 1 << 20) return this.terminate();
      const need = at + (masked ? 4 : 0) + len;
      if (this.buf.length < need) return;
      let data = this.buf.slice(at + (masked ? 4 : 0), need);
      if (masked) { const mask = this.buf.slice(at, at + 4); data = Buffer.from(data); for (let i = 0; i < data.length; i++) data[i] ^= mask[i & 3]; }
      this.buf = this.buf.slice(need);
      if (op === 8) { this.frame(8, Buffer.alloc(0)); return this.terminate(); }
      if (op === 9) { this.frame(10, data); continue; }
      if (op === 10) { this.emit("pong"); continue; }
      if (op === 1 || op === 2 || op === 0) {
        this.parts.push(data);
        if (fin) { const msg = Buffer.concat(this.parts); this.parts = []; this.emit("message", msg); }
      }
    }
  }
  frame(op, payload) {
    if (this.readyState !== 1) return;
    const n = payload.length; let head;
    if (n < 126) head = Buffer.from([0x80 | op, n]);
    else if (n < 65536) { head = Buffer.alloc(4); head[0] = 0x80 | op; head[1] = 126; head.writeUInt16BE(n, 2); }
    else { head = Buffer.alloc(10); head[0] = 0x80 | op; head[1] = 127; head.writeBigUInt64BE(BigInt(n), 2); }
    try { this.socket.write(Buffer.concat([head, payload])); } catch (e) {}
  }
  send(text) { this.frame(1, Buffer.from(String(text))); }
  ping() { this.frame(9, Buffer.alloc(0)); }
  terminate() { try { this.socket.destroy(); } catch (e) {} this.closed(); }
  closed() { if (this.readyState === 3) return; this.readyState = 3; this.emit("close"); }
}
const clients = new Set();

const PORT = process.env.PORT || 8080;
const rooms = new Map();            // code -> { host, guest }

const server = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "text/plain", "Access-Control-Allow-Origin": "*" });
  res.end("Mushroom City relay is running. Rooms open: " + rooms.size + "\n");
});
server.on("upgrade", (req, socket) => {
  const key = req.headers["sec-websocket-key"];
  if (!key || String(req.headers.upgrade || "").toLowerCase() !== "websocket") { socket.destroy(); return; }
  const accept = crypto.createHash("sha1").update(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").digest("base64");
  socket.write("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " + accept + "\r\n\r\n");
  const ws = new Sock(socket); clients.add(ws); ws.on("close", () => clients.delete(ws));
  onConnection(ws);
});

const send = (ws, obj) => { if (ws && ws.readyState === 1) ws.send(typeof obj === "string" ? obj : JSON.stringify(obj)); };
const other = ws => { const r = ws.room && rooms.get(ws.room); return r ? (ws.role === "host" ? r.guest : r.host) : null; };

// leaving on purpose ends the room; a dropped connection gets 30 s to come back (free hosts drop sockets now and then)
function leave(ws, dropped) {
  const r = ws.room && rooms.get(ws.room); if (!r) return;
  const o = other(ws), code = ws.room, role = ws.role;
  if (r[role] === ws) r[role] = null;
  ws.room = null;
  if (dropped && o) {
    send(o, { relay: "away" });
    clearTimeout(r["t_" + role]);
    r["t_" + role] = setTimeout(() => { const rr = rooms.get(code); if (rr && !rr[role]) end(code, role); }, 30000);
    return;
  }
  end(code, role);
}
function end(code, role) {
  const r = rooms.get(code); if (!r) return;
  const o = role === "host" ? r.guest : r.host;
  if (role === "host") { rooms.delete(code); if (o) { send(o, { t: "left" }); o.room = null; } }
  else { r.guest = null; if (o) send(o, { t: "left" }); }
}

function onConnection(ws) {
  ws.alive = true;
  ws.on("pong", () => { ws.alive = true; });
  ws.on("message", data => {
    const text = data.toString();
    if (text.length > 20000) return;
    let m = null;
    if (text.charCodeAt(0) === 123 && text.indexOf('"relay"') > 0) { try { m = JSON.parse(text); } catch (e) {} }
    if (m && m.relay === "host") {
      const code = String(m.room || "").toUpperCase().slice(0, 12);
      if (!code || rooms.has(code)) return send(ws, { relay: "taken" });
      leave(ws); ws.room = code; ws.role = "host"; rooms.set(code, { host: ws, guest: null });
      return send(ws, { relay: "hosting", room: code });
    }
    if (m && m.relay === "join") {
      const code = String(m.room || "").toUpperCase().slice(0, 12), r = rooms.get(code);
      if (!r) return send(ws, { relay: "nohost" });
      if (r.guest && r.guest !== ws) return send(ws, { relay: "full" });
      leave(ws); ws.room = code; ws.role = "guest"; r.guest = ws;
      send(ws, { relay: "open" }); send(r.host, { relay: "open" });
      return;
    }
    if (m && m.relay === "rejoin") {                         // came back after a dropped connection
      const code = String(m.room || "").toUpperCase().slice(0, 12), role = m.role === "host" ? "host" : "guest", r = rooms.get(code);
      if (!r || (r[role] && r[role] !== ws)) return send(ws, { relay: "gone" });
      ws.room = code; ws.role = role; r[role] = ws; clearTimeout(r["t_" + role]);
      send(ws, { relay: "back" }); send(other(ws), { relay: "back" });
      return;
    }
    if (m && m.relay === "leave") { leave(ws, false); return; }
    if (m && m.relay === "ping") return send(ws, { relay: "pong" });
    send(other(ws), text);                                   // everything else goes to the other player
  });
  ws.on("close", () => leave(ws, true));
}

// drop dead connections
setInterval(() => { for (const ws of clients) { if (!ws.alive) { ws.terminate(); continue; } ws.alive = false; try { ws.ping(); } catch (e) {} } }, 25000);

server.listen(PORT, () => console.log("Mushroom City relay on port " + PORT));
