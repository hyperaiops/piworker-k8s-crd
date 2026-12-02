import { createConnection } from "node:net";
import WebSocket from "ws";

const host = "pw-7t6szsfbfgb6rhcj4o5d74y3fu.agents.example.com";
const token = "015f2a78d38113d7f288569f932865e9486a711a4c908d0b3247b6d547abe276";
const port = 8444;

const socket = createConnection({ host: "127.0.0.1", port }, () => {
  socket.write(`CONNECT ${host}:443 HTTP/1.1\r\nHost: ${host}:443\r\n\r\n`);
});
// Wait for CONNECT 200, then raw TLS not available via net socket. Use wss via agent hook instead.
socket.destroy();

const agent = new (class extends WebSocket.Agent {
  createConnection(opts, cb) {
    const s = createConnection({ host: "127.0.0.1", port, ...opts });
    cb(null, s);
  }
})();

const url = `wss://${host}/v1/rpc?token=${token}`;
const ws = new WebSocket(url, { agent, headers: { Host: host }, rejectUnauthorized: false });
ws.on("open", () => {
  console.log("CONNECTED");
  ws.send(JSON.stringify({ type: "request", prompt: "Reply with exactly: pong" }));
});
ws.on("message", (d) => {
  const evt = JSON.parse(d.toString());
  if (evt.type === "message_end" && evt.role === "assistant") {
    console.log("ASSISTANT:", evt.text || JSON.stringify(evt));
  }
  if (evt.type === "turn_end") { ws.close(); }
});
ws.on("error", (e) => { console.error("ERR", e.message); process.exit(1); });
ws.on("close", () => { console.log("CLOSED"); process.exit(0); });
setTimeout(() => { console.error("TIMEOUT"); process.exit(2); }, 60000);
