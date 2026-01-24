import http from "http";
import express from "express";
import WebSocket, { WebSocketServer } from "ws";

const app = express();
app.use(express.urlencoded({ extended: false }));
app.use(express.json());

const PORT = process.env.PORT || 10000;

const DASHBOARD_TOKEN = process.env.DASHBOARD_TOKEN || "any-string-you-want";
const OPENAI_API_KEY = process.env.OPENAI_API_KEY;
const OPENAI_MODEL = process.env.OPENAI_MODEL || "gpt-realtime"; // per OpenAI realtime docs

// -------------------------
// Minimal state
// -------------------------
let activeCall = null;
const dashClients = new Set();

// Broadcast helper (dashboard WS)
function dashBroadcast(obj) {
  const msg = JSON.stringify(obj);
  for (const ws of dashClients) {
    if (ws.readyState === WebSocket.OPEN) ws.send(msg);
  }
}

// -------------------------
// Health
// -------------------------
app.get("/health", (req, res) => {
  res.json({ ok: true, ts: new Date().toISOString(), activeCall });
});

// -------------------------
// Twilio status callback (you had 404 here before)
// Return 204 (no content) to satisfy Twilio.
// -------------------------
app.post("/twilio-stream-status", (req, res) => {
  res.status(204).send("");
});

// -------------------------
// Twilio voice webhook (simple TwiML that starts <Stream>)
// IMPORTANT: Set your Twilio Voice webhook to POST here.
// -------------------------
app.post("/twilio", (req, res) => {
  const host = req.get("host");
  const wsUrl = `wss://${host}/stream`;

  // Stream status callback hits /twilio-stream-status
  const statusUrl = `https://${host}/twilio-stream-status`;

  const twiml = `<?xml version="1.0" encoding="UTF-8"?>
<Response>
  <Connect>
    <Stream url="${wsUrl}" statusCallback="${statusUrl}" />
  </Connect>
</Response>`;

  res.set("Content-Type", "text/xml");
  res.status(200).send(twiml);
});

// -------------------------
// Basic dashboard page (optional)
// If you already have one, keep yours — this just ensures endpoint exists.
// -------------------------
app.get("/dashboard", (req, res) => {
  res.set("Content-Type", "text/html");
  res.send(`<!doctype html>
<html>
  <head><meta charset="utf-8"><title>Live Call Assist</title></head>
  <body>
    <h1>Live Call Assist <span id="status">disconnected</span></h1>
    <input id="token" value="${DASHBOARD_TOKEN}" />
    <button id="btn">Connect</button>
    <div style="display:flex; gap:16px; margin-top:12px;">
      <div style="flex:1;">
        <h3>Transcript (live)</h3>
        <pre id="t" style="border:1px solid #ccc; padding:12px; height:420px; overflow:auto;"></pre>
      </div>
      <div style="flex:1;">
        <h3>Suggested Agent Response (live)</h3>
        <pre id="r" style="border:1px solid #ccc; padding:12px; height:420px; overflow:auto;"></pre>
      </div>
    </div>
    <script>
      const status = document.getElementById("status");
      const token = document.getElementById("token");
      const t = document.getElementById("t");
      const r = document.getElementById("r");
      let ws;

      document.getElementById("btn").onclick = () => {
        if (ws && ws.readyState === 1) ws.close();
        ws = new WebSocket((location.protocol === "https:" ? "wss://" : "ws://") + location.host + "/dashboard?token=" + encodeURIComponent(token.value));
        ws.onopen = () => status.textContent = "connected";
        ws.onclose = () => status.textContent = "disconnected";
        ws.onmessage = (ev) => {
          const msg = JSON.parse(ev.data);
          if (msg.type === "call") t.textContent += msg.text;
          if (msg.type === "agent") r.textContent += msg.text;
        };
      };
    </script>
  </body>
</html>`);
});

// -------------------------
// HTTP server + WS servers
// -------------------------
const server = http.createServer(app);

// Dashboard WS (browser connects here)
const dashWss = new WebSocketServer({ server, path: "/dashboard" });
dashWss.on("connection", (ws, req) => {
  try {
    const url = new URL(req.url, `http://${req.headers.host}`);
    const token = url.searchParams.get("token");
    if (token !== DASHBOARD_TOKEN) {
      ws.close(1008, "bad token");
      return;
    }
  } catch {
    ws.close(1008, "bad request");
    return;
  }

  dashClients.add(ws);
  ws.on("close", () => dashClients.delete(ws));
  ws.send(JSON.stringify({ type: "agent", text: "dashboard connected\n" }));
});

// Twilio stream WS (Twilio connects here)
const twilioWss = new WebSocketServer({ server, path: "/stream" });

// -------------------------
// OpenAI Realtime WS connect
// -------------------------
function openaiConnect() {
  if (!OPENAI_API_KEY) throw new Error("Missing OPENAI_API_KEY");

  const url = `wss://api.openai.com/v1/realtime?model=${encodeURIComponent(OPENAI_MODEL)}`;

  const ws = new WebSocket(url, {
    headers: {
      Authorization: `Bearer ${OPENAI_API_KEY}`
    }
  });

  ws.on("open", () => {
    // Enable transcription here:
    // - Twilio media is G.711 u-law @ 8kHz (pcmu)
    // - turn_detection server_vad lets OpenAI segment speech
    ws.send(
      JSON.stringify({
        type: "session.update",
        session: {
          modalities: ["text"],
          input_audio_format: "g711_ulaw",
          turn_detection: { type: "server_vad" },
          input_audio_transcription: {
            model: "gpt-4o-mini-transcribe"
          },
          instructions:
            "You are a live call assistant. Produce concise helpful agent suggestions. No fluff."
        }
      })
    );

    dashBroadcast({ type: "agent", text: "OpenAI realtime connected\n" });
  });

  ws.on("message", (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }

    // 1) Live caller transcript events (this is what you’re missing)
    if (
      msg.type === "conversation.item.input_audio_transcription.delta" ||
      msg.type === "conversation.item.input_audio_transcription.completed"
    ) {
      const delta = msg.delta || msg.transcript || "";
      if (delta) dashBroadcast({ type: "call", text: delta });
      return;
    }

    // 2) Suggested agent response streaming
    if (msg.type === "response.text.delta") {
      if (msg.delta) dashBroadcast({ type: "agent", text: msg.delta });
      return;
    }

    // Optional: debug unexpected errors
    if (msg.type?.includes("error")) {
      dashBroadcast({ type: "agent", text: `OpenAI error: ${JSON.stringify(msg)}\n` });
    }
  });

  ws.on("close", (code, reason) => {
    dashBroadcast({ type: "agent", text: `OpenAI realtime disconnected (${code}) ${reason}\n` });
  });

  ws.on("error", (err) => {
    dashBroadcast({ type: "agent", text: `OpenAI ws error: ${err.message}\n` });
  });

  return ws;
}

// -------------------------
// Wire Twilio -> OpenAI
// -------------------------
twilioWss.on("connection", (twilioWs) => {
  let openaiWs = null;

  try {
    openaiWs = openaiConnect();
  } catch (e) {
    dashBroadcast({ type: "agent", text: `Failed to start OpenAI: ${e.message}\n` });
    twilioWs.close();
    return;
  }

  twilioWs.on("message", (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }

    if (msg.event === "start") {
      activeCall = { callSid: msg.start?.callSid || null, streamSid: msg.start?.streamSid || null };
      dashBroadcast({ type: "agent", text: `Twilio start: ${JSON.stringify(activeCall)}\n` });
      return;
    }

    if (msg.event === "media") {
      const audioB64 = msg.media?.payload;
      if (!audioB64) return;

      // Feed audio frames into OpenAI Realtime
      if (openaiWs && openaiWs.readyState === WebSocket.OPEN) {
        openaiWs.send(
          JSON.stringify({
            type: "input_audio_buffer.append",
            audio: audioB64
          })
        );
      }
      return;
    }

    if (msg.event === "stop") {
      dashBroadcast({ type: "agent", text: "call ended: twilio stop\n" });
      activeCall = null;
      try { openaiWs?.close(); } catch {}
      return;
    }
  });

  twilioWs.on("close", () => {
    try { openaiWs?.close(); } catch {}
  });

  twilioWs.on("error", () => {
    try { openaiWs?.close(); } catch {}
  });
});

server.listen(PORT, () => {
  console.log(`HTTP+WS server listening on port ${PORT}`);
  console.log(`Twilio WS: ws(s)://<host>/stream`);
  console.log(`Dashboard: http(s)://<host>/dashboard?token=...`);
  console.log(`OPENAI_MODEL: ${OPENAI_MODEL}`);
});
