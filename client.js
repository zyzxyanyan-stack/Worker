// 本机端：主动连到 Worker（可走 HTTPS_PROXY 的 443），把请求转给本机 ST
import WebSocket from "ws";
import http from "node:http";
import { HttpsProxyAgent } from "https-proxy-agent";

const RELAY_URL = process.env.RELAY_URL; // wss://st-tunnel.xxx.workers.dev/_tunnel
const TOKEN = process.env.TOKEN;
const PORT = Number(process.env.LOCAL_PORT || 8000);
const PROXY = process.env.HTTPS_PROXY || process.env.https_proxy;
if (!RELAY_URL || !TOKEN) {
  console.error("需要环境变量 RELAY_URL 和 TOKEN");
  process.exit(1);
}
const agent = PROXY ? new HttpsProxyAgent(PROXY) : undefined;
const HOP = new Set(["connection", "keep-alive", "transfer-encoding", "upgrade", "content-length"]);
const log = (...a) => console.log(new Date().toISOString(), ...a);

let attempt = 0;

function connect() {
  const relay = new WebSocket(RELAY_URL, { headers: { Authorization: `Bearer ${TOKEN}` }, agent });
  const locals = new Map(); // ws id -> {sock, queue}
  let ping;

  const send = (o) => { if (relay.readyState === WebSocket.OPEN) relay.send(JSON.stringify(o)); };

  relay.on("open", () => {
    attempt = 0;
    log("tunnel connected");
    ping = setInterval(() => { if (relay.readyState === WebSocket.OPEN) relay.send("ping"); }, 25000);
  });

  relay.on("message", (data, isBinary) => {
    if (isBinary) return;
    const s = data.toString();
    if (s === "pong") return;
    let m;
    try { m = JSON.parse(s); } catch { return; }

    if (m.type === "req") {
      const headers = { ...m.headers, host: `127.0.0.1:${PORT}` };
      delete headers["accept-encoding"]; // 让 ST 返回未压缩内容，边缘会自己压缩
      for (const h of Object.keys(headers)) if (h === "connection" || h === "upgrade") delete headers[h];
      const req = http.request({ host: "127.0.0.1", port: PORT, method: m.method, path: m.path, headers }, (res) => {
        const hs = [];
        for (let i = 0; i < res.rawHeaders.length; i += 2) {
          if (!HOP.has(res.rawHeaders[i].toLowerCase())) hs.push([res.rawHeaders[i], res.rawHeaders[i + 1]]);
        }
        send({ type: "res-start", id: m.id, status: res.statusCode, headers: hs });
        res.on("data", (c) => send({ type: "res-chunk", id: m.id, data: c.toString("base64") }));
        res.on("end", () => send({ type: "res-end", id: m.id }));
        res.on("error", (e) => send({ type: "res-error", id: m.id, message: e.message }));
      });
      req.on("error", (e) => send({ type: "res-error", id: m.id, message: e.message }));
      if (m.body) req.write(Buffer.from(m.body, "base64"));
      req.end();
    } else if (m.type === "ws-open") {
      const sock = new WebSocket(`ws://127.0.0.1:${PORT}${m.path}`, {
        headers: { cookie: m.headers.cookie || "", "user-agent": m.headers["user-agent"] || "tunnel" },
        origin: `http://127.0.0.1:${PORT}`,
      });
      const entry = { sock, queue: [] };
      locals.set(m.id, entry);
      sock.on("open", () => { for (const q of entry.queue) sock.send(q.data, { binary: q.binary }); entry.queue = []; });
      sock.on("message", (d, isBinary) =>
        send({ type: "ws-msg", id: m.id, binary: isBinary, data: isBinary ? Buffer.from(d).toString("base64") : d.toString() }));
      sock.on("close", (code) => { locals.delete(m.id); send({ type: "ws-close", id: m.id, code }); });
      sock.on("error", () => {});
    } else if (m.type === "ws-msg") {
      const e = locals.get(m.id);
      if (!e) return;
      const item = { binary: m.binary, data: m.binary ? Buffer.from(m.data, "base64") : m.data };
      if (e.sock.readyState === WebSocket.OPEN) e.sock.send(item.data, { binary: item.binary });
      else e.queue.push(item);
    } else if (m.type === "ws-close") {
      const e = locals.get(m.id);
      if (e) { try { e.sock.close(); } catch {} locals.delete(m.id); }
    }
  });

  relay.on("error", (e) => log("relay error:", e.message));
  relay.on("close", () => {
    clearInterval(ping);
    for (const e of locals.values()) { try { e.sock.close(); } catch {} }
    const delay = Math.min(30000, 1000 * 2 ** attempt++);
    log(`tunnel closed, reconnect in ${delay}ms`);
    setTimeout(connect, delay);
  });
}

connect();
