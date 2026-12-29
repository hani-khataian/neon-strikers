import { createServer } from "node:http";
import { randomBytes } from "node:crypto";
import { readFileSync } from "node:fs";
import { WebSocketServer } from "ws";
const html = readFileSync(new URL("./index.html", import.meta.url));
const server = createServer((req, res) => {
  if (req.url !== "/") {
    res.writeHead(404).end();
    return;
  }
  res.setHeader("Content-Type", "text/html; charset=utf-8");
  res.end(html);
});
const rooms = new Map(),
  wss = new WebSocketServer({ server, path: "/coop", maxPayload: 8192 });
function notify() {
  for (const client of wss.clients) {
    if (!client.watch || client.readyState !== 1 || client.bufferedAmount > 16384) continue;
    const invites = client.watch.flatMap(key => {
      const room = rooms.get(key);
      return room && !room.peer ? [[key, room.versus]] : [];
    });
    client.send(JSON.stringify({ type: 'invites', invites }));
  }
}
const validKey = key => typeof key === 'string' && /^[a-f0-9]{48}$/.test(key);
wss.on("connection", (s, req) => {
  if (
    wss.clients.size > 200 ||
    !["https://", "http://"].some(
      (prefix) => req.headers.origin === prefix + req.headers.host,
    )
  )
    return s.close(1008);
  let host = false,
    code,
    remaining = 120,
    alive = true;
  const send = (sock, data) => sock.send(JSON.stringify(data));
  const timer = setInterval(() => {
    if (!alive) return s.terminate();
    alive = false;
    s.ping();
  }, 15000);
  s.on("pong", () => (alive = true));
  s.on("error", () => s.terminate());
  s.on("close", () => {
    clearInterval(timer);
    clearInterval(rate);
    if (host) {
      rooms.delete(code);
      if (validKey(code)) notify();
    }
    s.peer?.close(1000, "left");
  });
  const rate = setInterval(() => (remaining = 120), 1000);
  s.on("message", (buf) => {
    if (--remaining < 0) return s.close(1008);
    let m;
    try {
      m = JSON.parse(buf);
    } catch {
      return s.close(1008);
    }
    if (s.watch) return;
    if (!s.peer && !host) {
      if (m?.type === 'watch' && Array.isArray(m.keys)) {
        s.watch = m.keys.slice(0, 50).filter(validKey);
        notify();
        return;
      }
      if (m?.type === 'invite' && validKey(m.key)) {
        if (rooms.has(m.key)) return s.close(1008, 'busy');
        host = true;
        code = m.key;
        s.versus = m.versus === true;
        rooms.set(code, s);
        send(s, { type: 'waiting' });
        notify();
        return;
      }
      if (m?.type === "create") {
        host = true;
        do {
          code = randomBytes(4).toString("hex").toUpperCase();
        } while (rooms.has(code));
        s.versus = m.versus === true;
        rooms.set(code, s);
        send(s, { type: "code", code });
        return;
      }
      const other = rooms.get(m?.code);
      if (m?.type !== "join" || !other || other.peer || other.readyState !== 1)
        return s.close(1008, "unavailable");
      other.peer = s;
      s.peer = other;
      const begin = { type: "begin", versus: other.versus,
        friend: validKey(m.code) ? m.code : randomBytes(24).toString('hex') };
      if (validKey(m.code)) notify();
      send(other, begin);
      send(s, begin);
      return;
    }
    if (
      s.peer?.readyState === 1 &&
      ["signal", "ping", "pong"].includes(m?.type)
    )
      return send(s.peer, m);
    if (!host && buf.length > 512) return s.close(1008);
    if (!s.peer || m?.type !== (host ? "frame" : "input")) return;
    if (
      s.peer.readyState === 1 &&
      (s.peer.bufferedAmount < 65536 || m.end || m.key)
    )
      send(s.peer, m);
  });
});
server.listen(Number(process.env.PORT || 3000), "0.0.0.0", () =>
  console.log("NEON CO-OP ready"),
);
