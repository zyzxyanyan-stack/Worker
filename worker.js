// Cloudflare Worker + Durable Object 反向隧道中转站
// 浏览器 -> Worker -> DO -> (WebSocket, 由本机主动外连) -> client.js -> 本机 ST

const HOP = new Set(["connection", "keep-alive", "transfer-encoding", "upgrade", "content-length"]);

const b64 = (buf) => {
  const u = new Uint8Array(buf);
  let s = "";
  for (let i = 0; i < u.length; i += 0x8000) s += String.fromCharCode(...u.subarray(i, i + 0x8000));
  return btoa(s);
};
const unb64 = (s) => Uint8Array.from(atob(s), (c) => c.charCodeAt(0));
const safeCode = (c) => (c === 1000 || (c >= 3000 && c <= 4999) ? c : 1000);

export default {
  async fetch(request, env) {
    return env.TUNNEL.get(env.TUNNEL.idFromName("main")).fetch(request);
  },
};

export class Tunnel {
  constructor(state, env) {
    this.state = state;
    this.env = env;
    this.pending = new Map(); // 进行中的 HTTP 请求 id -> {resolve, timer, controller}
    // 心跳由运行时自动应答，不唤醒 DO、不计费
    state.setWebSocketAutoResponse(new WebSocketRequestResponsePair("ping", "pong"));
  }

  tunnel() {
    return this.state.getWebSockets("tunnel")[0];
  }

  async fetch(request) {
    const url = new URL(request.url);
    const isWs = request.headers.get("Upgrade") === "websocket";

    // 本机 client 接入
    if (url.pathname === "/_tunnel") {
      if (request.headers.get("Authorization") !== `Bearer ${this.env.TOKEN}`) {
        return new Response("forbidden", { status: 403 });
      }
      if (!isWs) return new Response("expected websocket", { status: 426 });
      for (const old of this.state.getWebSockets("tunnel")) {
        try { old.close(1000, "replaced"); } catch {}
      }
      const pair = new WebSocketPair();
      this.state.acceptWebSocket(pair[1], ["tunnel"]);
      return new Response(null, { status: 101, webSocket: pair[0] });
    }

    if (url.pathname === "/_status") {
      return new Response(this.tunnel() ? "online" : "offline");
    }

    const t = this.tunnel();
    if (!t) return new Response("Tunnel offline（本机还没连上来）", { status: 503 });

    const headers = {};
    for (const [k, v] of request.headers) {
      if (k.startsWith("cf-") || k.startsWith("x-forwarded") || k === "x-real-ip") continue;
      headers[k] = v;
    }

    // 浏览器 WebSocket
    if (isWs) {
      const id = crypto.randomUUID();
      const pair = new WebSocketPair();
      this.state.acceptWebSocket(pair[1], ["b:" + id]);
      t.send(JSON.stringify({ type: "ws-open", id, path: url.pathname + url.search, headers }));
      return new Response(null, { status: 101, webSocket: pair[0] });
    }

    // 普通 HTTP
    const id = crypto.randomUUID();
    const hasBody = !["GET", "HEAD"].includes(request.method);
    const body = hasBody ? b64(await request.arrayBuffer()) : null;
    return new Promise((resolve) => {
      const timer = setTimeout(() => {
        this.pending.delete(id);
        resolve(new Response("Tunnel timeout", { status: 504 }));
      }, 60000);
      this.pending.set(id, { resolve, timer, controller: null });
      t.send(JSON.stringify({ type: "req", id, method: request.method, path: url.pathname + url.search, headers, body }));
    });
  }

  async webSocketMessage(ws, msg) {
    const tags = this.state.getTags(ws);

    // 浏览器 -> 本机
    if (!tags.includes("tunnel")) {
      const t = this.tunnel();
      if (!t) return;
      const binary = typeof msg !== "string";
      t.send(JSON.stringify({ type: "ws-msg", id: tags[0].slice(2), binary, data: binary ? b64(msg) : msg }));
      return;
    }

    // 本机 -> 浏览器 / HTTP 响应
    if (typeof msg !== "string") return;
    let m;
    try { m = JSON.parse(msg); } catch { return; }

    if (m.type === "res-start") {
      const p = this.pending.get(m.id);
      if (!p) return;
      clearTimeout(p.timer);
      const headers = new Headers();
      for (const [k, v] of m.headers) if (!HOP.has(k.toLowerCase())) headers.append(k, v);
      if ([204, 205, 304].includes(m.status)) {
        this.pending.delete(m.id);
        p.resolve(new Response(null, { status: m.status, headers }));
        return;
      }
      const stream = new ReadableStream({
        start: (c) => { p.controller = c; },
        cancel: () => { this.pending.delete(m.id); },
      });
      p.resolve(new Response(stream, { status: m.status, headers }));
    } else if (m.type === "res-chunk") {
      const p = this.pending.get(m.id);
      try { p?.controller?.enqueue(unb64(m.data)); } catch {}
    } else if (m.type === "res-end") {
      const p = this.pending.get(m.id);
      try { p?.controller?.close(); } catch {}
      this.pending.delete(m.id);
    } else if (m.type === "res-error") {
      const p = this.pending.get(m.id);
      if (!p) return;
      clearTimeout(p.timer);
      if (p.controller) { try { p.controller.error(new Error(m.message)); } catch {} }
      else p.resolve(new Response("Bad gateway: " + m.message, { status: 502 }));
      this.pending.delete(m.id);
    } else if (m.type === "ws-msg") {
      const b = this.state.getWebSockets("b:" + m.id)[0];
      if (b) b.send(m.binary ? unb64(m.data) : m.data);
    } else if (m.type === "ws-close") {
      const b = this.state.getWebSockets("b:" + m.id)[0];
      if (b) { try { b.close(safeCode(m.code), "local closed"); } catch {} }
    }
  }

  async webSocketClose(ws, code) {
    const tags = this.state.getTags(ws);
    if (tags.includes("tunnel")) {
      // 本机断了：让所有进行中的请求失败，并关掉浏览器的 WebSocket
      for (const [id, p] of this.pending) {
        clearTimeout(p.timer);
        if (p.controller) { try { p.controller.error(new Error("tunnel closed")); } catch {} }
        else p.resolve(new Response("Tunnel closed", { status: 502 }));
        this.pending.delete(id);
      }
      for (const b of this.state.getWebSockets()) {
        if (!this.state.getTags(b).includes("tunnel")) { try { b.close(1001, "tunnel down"); } catch {} }
      }
    } else {
      const t = this.tunnel();
      if (t) t.send(JSON.stringify({ type: "ws-close", id: tags[0].slice(2), code }));
    }
    try { ws.close(safeCode(code)); } catch {}
  }

  async webSocketError(ws) {
    await this.webSocketClose(ws, 1011);
  }
}
