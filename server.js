import http from "http";
import express from "express";
import WebSocket, { WebSocketServer } from "ws";

const PORT = process.env.PORT || 10000;

const DASHBOARD_TOKEN = process.env.DASHBOARD_TOKEN || "any-string-you-want";
const OPENAI_API_KEY = process.env.OPENAI_API_KEY || "";
const OPENAI_MODEL = process.env.OPENAI_MODEL || "gpt-4o-mini-realtime-preview";

const app = express();

// Twilio posts x-www-form-urlencoded and/or JSON depending on webhook
app.use(express.urlencoded({ extended: false }));
app.use(express.json());

let activeCall = null;

// --- Dashboard (browser) ---
app.get("/dashboard", (_req, res) => {
  // keep your existing static HTML if you have it; this is a minimal placeholder
  res.setHeader("content-type", "text/html");
  res.end(`
<!doctype html>
<html>
<head><meta charset="utf-8"><title>Live Call Assist</title></head>
<body>
  <h2>Live Call Assist <span id="status">disconnected</span></h2>
  <input id="token" value="${DASHBOARD_TOKEN}" />
  <button id="btn">Connect</button>
  <div style="display:flex;gap:16px;">
    <div style="flex:1;">
      <h3>Transcript (live)</h3>
      <pre id="t" style="height:400px;border:1px solid #ccc;padding:8px;"></pre>
    </div>
    <div style="flex:1;">
      <h3>Suggested Agent Response (live)</h3>
      <pre id="a" style="height:400px;border:1px solid #ccc;padding:8px;"></pre>
    </div>
  </div>
<script>
  const statusEl = document.getElementById("status");
  const tEl = document.getElementById("t");
  const aEl = document.getElementById("a");
  const tokenEl = document.getElementById("token");
  document.getElementById("btn").onclick = () => {
    const ws = new WebSocket((location.protocol==="https:"?"wss":"ws")+"://"+location.host+"/dashboard?token="+encodeURIComponent(tokenEl.value));
    ws.onopen = ()=> statusEl.textContent="connected";
    ws.onclose = ()=> statusEl.textContent="disconnected";
    ws.onmessage = (ev)=>{
      try{
        const msg = JSON.parse(ev.data);
        if(msg.type==="transcript") tEl.textContent += msg.text;
        if(msg.type==="agent") aEl.textContent = msg.text;
        if(msg.type==="status") aEl.textContent = msg.text;
      }catch(e){}
    };
  };
</script>
</body>
</html>
  `);
});

app.get("/health", (_req, res) => {
  res.json({ ok: true, ts: new Date().toISOString(), activeCall });
});

// Twilio status callback endpoint (prevents 404 warnings)
app.post("/twilio-stream-status", (_req, res) => {
  // Twilio is happy with 204 + empty body
  res.status(204).send();
});

// --- Create HTTP server first (needed for WS upgrades) ---
const server = http.createServer(app);

// --- WebSocket servers (noServer so we can route by path) ---
const wssTwilio = new WebSocketServer({ noServer: true });
const wssDash = new WebSocketServer({ noServer: true });

// Dashboard clients
const dashClients = new Set();
function dashBroadcast(obj) {
  const msg = JSON.stringify(obj);
  for (const ws of dashClients) {
    if (ws.readyState === WebSocket.OPEN) ws.send(msg);
  }
}

// --- OpenAI Realtime connector ---
function openOpenAIRealtime() {
  if (!OPENAI_API_KEY) throw new Error("Missing OPENAI_API_KEY");

  const wsUrl = `wss://api.openai.com/v1/realtime?model=${encodeURIComponent(OPENAI_MODEL)}`;

  const openaiWs = new WebSocket(wsUrl, {
    headers: {
      Authorization: `Bearer ${OPENAI_API_KEY}`,
      "OpenAI-Beta": "realtime=v1",
    },
  });

  openaiWs.on("open", () => {
    // KEY FIXES:
    // - input_audio_format must be a STRING: "pcmu"
    // - enable input_audio_transcription so OpenAI emits transcript events
    // - enable server_vad so it segments speech automatically
    openaiWs.send(
      JSON.stringify({
        type: "session.update",
        session: {
          modalities: ["text"],
          input_audio_format: "pcmu",
          turn_detection: { type: "server_vad" },
          input_audio_transcription: { model: "gpt-4o-mini-transcribe" },
        },
      })
    );

    dashBroadcast({ type: "status", text: "OpenAI realtime connected" });
  });

  openaiWs.on("message", (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }

    // These event names are what you want to see for transcription:
    // - conversation.item.input_audio_transcription.delta
    // - conversation.item.input_audio_transcription.completed
    if (msg?.type?.includes("input_audio_transcription")) {
      const text = msg?.delta || msg?.transcript || "";
      if (text) dashBroadcast({ type: "transcript", text });
    }

    // If you later generate agent suggestions, you can forward them here too
    // (kept minimal for now)
  });

  openaiWs.on("close", () => {
    dashBroadcast({ type: "status", text: "OpenAI realtime disconnected" });
  });

  openaiWs.on("error", (err) => {
    dashBroadcast({ type: "status", text: `OpenAI realtime error: ${err.message}` });
  });

  return openaiWs;
}

// --- WS upgrade routing ---
server.on("upgrade", (req, socket, head) => {
  const url = new URL(req.url, `http://${req.headers.host}`);
  const pathname = url.pathname;

  if (pathname === "/stream") {
    wssTwilio.handleUpgrade(req, socket, head, (ws) => wssTwilio.emit("connection", ws, req));
    return;
  }

  if (pathname === "/dashboard") {
    wssDash.handleUpgrade(req, socket, head, (ws) => wssDash.emit("connection", ws, req));
    return;
  }

  socket.destroy();
});

// --- Dashboard WS auth ---
wssDash.on("connection", (ws, req) => {
  const url = new URL(req.url, `http://${req.headers.host}`);
  const token = url.searchParams.get("token") || "";
  if (token !== DASHBOARD_TOKEN) {
    ws.close(1008, "bad token");
    return;
  }

  dashClients.add(ws);
  ws.on("close", () => dashClients.delete(ws));
  ws.send(JSON.stringify({ type: "status", text: "dashboard connected" }));
});

// --- Twilio Media Stream WS ---
wssTwilio.on("connection", (twilioWs) => {
  let openaiWs = null;

  twilioWs.on("message", (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }

    if (msg.event === "start") {
      activeCall = { callSid: msg.start?.callSid, streamSid: msg.start?.streamSid };
      dashBroadcast({ type: "status", text: `Twilio start: ${activeCall.callSid}` });

      try {
        openaiWs = openOpenAIRealtime();
      } catch (e) {
        dashBroadcast({ type: "status", text: `OpenAI init failed: ${e.message}` });
      }
      return;
    }

    if (msg.event === "media") {
      // Twilio sends base64 µ-law frames at 8k. Pass straight through.
      const payloadB64 = msg.media?.payload;
      if (openaiWs && openaiWs.readyState === WebSocket.OPEN && payloadB64) {
        openaiWs.send(
          JSON.stringify({
            type: "input_audio_buffer.append",
            audio: payloadB64,
          })
        );
      }
      return;
    }

    if (msg.event === "stop") {
      dashBroadcast({ type: "status", text: "call ended: twilio stop" });
      activeCall = null;

      // let server_vad handle most turns; but a final commit is fine
      if (openaiWs && openaiWs.readyState === WebSocket.OPEN) {
        openaiWs.send(JSON.stringify({ type: "input_audio_buffer.commit" }));
      }

      try { openaiWs?.close(); } catch {}
      return;
    }
  });

  twilioWs.on("close", () => {
    activeCall = null;
    try { openaiWs?.close(); } catch {}
  });
});

// --- Start ---
server.listen(PORT, () => {
  console.log(`HTTP+WS server listening on ${PORT}`);
  console.log(`Twilio WS: ws(s)://<host>/stream`);
  console.log(`Dashboard: http(s)://<host>/dashboard?token=...`);
  console.log(`OPENAI_MODEL: ${OPENAI_MODEL}`);
});
