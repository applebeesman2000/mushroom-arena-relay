// Mushroom City - Online Arena relay server.
// Both players connect here; it passes their messages (button presses) to each other.
// Rooms are the 5-letter codes. Nothing is stored.
const http = require("http");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 8080;
const rooms = new Map();            // code -> { host, guest }

const server = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "text/plain", "Access-Control-Allow-Origin": "*" });
  res.end("Mushroom City relay is running. Rooms open: " + rooms.size + "\n");
});
const wss = new WebSocketServer({ server });

const send = (ws, obj) => { if (ws && ws.readyState === 1) ws.send(typeof obj === "string" ? obj : JSON.stringify(obj)); };
const other = ws => { const r = ws.room && rooms.get(ws.room); return r ? (ws.role === "host" ? r.guest : r.host) : null; };

function leave(ws) {
  const r = ws.room && rooms.get(ws.room); if (!r) return;
  const o = other(ws);
  if (ws.role === "host") { rooms.delete(ws.room); if (o) { send(o, { t: "left" }); o.room = null; } }
  else { r.guest = null; if (o) send(o, { t: "left" }); }
  ws.room = null;
}

wss.on("connection", ws => {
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
    if (m && m.relay === "ping") return send(ws, { relay: "pong" });
    send(other(ws), text);                                   // everything else goes to the other player
  });
  ws.on("close", () => leave(ws));
  ws.on("error", () => leave(ws));
});

// drop dead connections
setInterval(() => { for (const ws of wss.clients) { if (!ws.alive) { ws.terminate(); continue; } ws.alive = false; try { ws.ping(); } catch (e) {} } }, 25000);

server.listen(PORT, () => console.log("Mushroom City relay on port " + PORT));
