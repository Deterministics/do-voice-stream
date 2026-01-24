import http from "http";
import express from "express";
import WebSocket, { WebSocketServer } from "ws";

const app = express();
app.use(express.urlencoded({ extended: false }));
app.use(express.json());

const PORT = Number(process.env.PORT || 10000);

const DASHBOARD_TOKEN = process.env.DASHBOARD_TOKEN || "any-string-you-want";
const OPENAI_API_KEY = process.env.OPENAI_API_KEY;
const OPENAI_MODEL = process.env.OPENAI_MODEL || "gpt-4o-mini-realtime-preview";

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

function safeJsonParse(buf) {
  try {
    return JSON.parse(buf.toString());
  } catch {
    return null;
  }
}

// -------------------------
// Health
// -------------------------
app.get("/health", (req, res) => {
  res.json({ ok: true, ts: new Date().toISOString(), activeCall });
});

// -------------------------
// Twilio status callback
// -------------------------
app.post("/twilio-stream-status", (req, res) => {
  res.status(204).send("");
});

// -------------------------
// Twilio voice webhook -> TwiML <Stream>
// -------------------------
app.post("/twilio", (req, res) => {
  const host = req.get("host");
  const wsUrl = `wss://${host}/stream`;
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
// Dashboard page
// -------------------------
app.get("/dashboard", (req, res) => {
  res.set("Content-Type", "text/html");
  res.send(`<!doctype html>
<html>
  <head>
    <meta charset="utf-8">
    <title>Live Call Assist</title>
    <style>
      body { font-family: Arial, sans-serif; padding: 16px; }
      .badge { display:inline-block; padding: 4px 10px; border-radius: 999px; background:#eee; margin-left:12px; }
      pre { white-space: pre-wrap; word-break: break-word; }
    </style>
  </head>
  <body>
    <h1>Live Call Assist <span id="status" class="badge">disconnected</span></h1>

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

      function setStatus(txt) {
        status.textContent = txt;
      }

      document.getElementById("btn").onclick = () => {
        if (ws && ws.readyState === 1) ws.close();

        const wsUrl = (location.protocol === "https:" ? "wss://" : "ws://")
          + location.host
          + "/dashboard?token="
          + encodeURIComponent(token.value);

        ws = new WebSocket(wsUrl);

        ws.onopen = () => setStatus("connected");
        ws.onclose = () => setStatus("disconnected");

        ws.onmessage = (ev) => {
          const msg = JSON.parse(ev.data);

          if (msg.type === "call") t.textContent += msg.text;
          if (msg.type === "agent") r.textContent += msg.text;

          // optional status line printing
          if (msg.type === "status") r.textContent += msg.text;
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
  ws.send(JSON.stringify({ type: "agent", text: `activeCall: ${JSON.stringify(activeCall)}\n` }));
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
      Authorization: `Bearer ${OPENAI_API_KEY}`,
      // This header matters; missing it often yields disconnect/handshake issues.
      "OpenAI-Beta": "realtime=v1",
    },
  });

  ws.on("open", () => {
    dashBroadcast({ type: "status", text: "OpenAI realtime connected\n" });

    // Configure session for transcription + agent suggestions
    ws.send(
      JSON.stringify({
        type: "session.update",
        session: {
          // We only need text out, but we ARE sending audio in.
          modalities: ["text"],
          input_audio_format: "g711_ulaw", // Twilio media: G.711 u-law 8kHz
          turn_detection: { type: "server_vad" },
          input_audio_transcription: { model: "gpt-4o-mini-transcribe" },
          instructions:
            "You are a live call assistant. Stream concise suggested replies for the agent. No fluff. No salesy filler.",
        },
      })
    );
  });

  ws.on("message", (raw) => {
    const msg = safeJsonParse(raw);
    if (!msg) return;

    // --- Transcription stream (caller)
    if (msg.type === "conversation.item.input_audio_transcription.delta") {
      if (msg.delta) dashBroadcast({ type: "call", text: msg.delta });
      return;
    }
    if (msg.type === "conversation.item.input_audio_transcription.completed") {
      const text = msg.transcript || "";
      if (text) dashBroadcast({ type: "call", text: text + "\n" });
      return;
    }

    // --- Agent response stream
    if (msg.type === "response.text.delta") {
      if (msg.delta) dashBroadcast({ type: "agent", text: msg.delta });
      return;
    }
    if (msg.type === "response.completed") {
      dashBroadcast({ type: "agent", text: "\n" });
      return;
    }

    // --- Turn detection signals (debug / useful)
    if (msg.type === "input_audio_buffer.speech_started") {
      dashBroadcast({ type: "status", text: "[vad] speech_started\n" });
      return;
    }
    if (msg.type === "input_audio_buffer.speech_stopped") {
      dashBroadcast({ type: "status", text: "[vad] speech_stopped\n" });
      // Note: commit + response.create is handled in Twilio wiring when we see this event
      return;
    }

    if (msg.type === "error" || (typeof msg.type === "string" && msg.type.includes("error"))) {
      dashBroadcast({ type: "status", text: `OpenAI error: ${JSON.stringify(msg)}\n` });
    }
  });

  ws.on("close", (code, reason) => {
    dashBroadcast({ type: "status", text: `OpenAI realtime disconnected (${code}) ${reason}\n` });
  });

  ws.on("error", (err) => {
    dashBroadcast({ type: "status", text: `OpenAI ws error: ${err.message}\n` });
  });

  return ws;
}

// -------------------------
// Wire Twilio -> OpenAI
// -------------------------
twilioWss.on("connection", (twilioWs) => {
  let openaiWs;
  try {
    openaiWs = openaiConnect();
  } catch (e) {
    dashBroadcast({ type: "status", text: `Failed to start OpenAI: ${e.message}\n` });
    try { twilioWs.close(); } catch {}
    return;
  }

  // When server VAD decides a turn ended, we commit + ask for a response
  function commitAndRespond() {
    if (!openaiWs || openaiWs.readyState !== WebSocket.OPEN) return;

    // 1) Commit the audio so transcription events actually fire
    openaiWs.send(JSON.stringify({ type: "input_audio_buffer.commit" }));

    // 2) Ask model to generate the agent suggestion for that turn
    openaiWs.send(
      JSON.stringify({
        type: "response.create",
        response: {
          modalities: ["text"],
          // keep it tight for live agents
          instructions:
            "Give the agent a short, actionable reply they can read verbatim. Ask 1 clarifying question max if needed.",
        },
      })
    );

    // 3) Clear buffer so the next turn starts clean
    openaiWs.send(JSON.stringify({ type: "input_audio_buffer.clear" }));
  }

  // Listen to OpenAI VAD events directly to decide when to commit
  openaiWs.on("message", (raw) => {
    const msg = safeJsonParse(raw);
    if (!msg) return;
    if (msg.type === "input_audio_buffer.speech_stopped") {
      commitAndRespond();
    }
  });

  twilioWs.on("message", (raw) => {
    const msg = safeJsonParse(raw);
    if (!msg) return;

    if (msg.event === "start") {
      activeCall = {
        callSid: msg.start?.callSid || null,
        streamSid: msg.start?.streamSid || null,
      };
      dashBroadcast({ type: "status", text: `Twilio start: ${JSON.stringify(activeCall)}\n` });
      return;
    }

    if (msg.event === "media") {
      const audioB64 = msg.media?.payload;
      if (!audioB64) return;

      if (openaiWs && openaiWs.readyState === WebSocket.OPEN) {
        openaiWs.send(JSON.stringify({ type: "input_audio_buffer.append", audio: audioB64 }));
      }
      return;
    }

    if (msg.event === "stop") {
      dashBroadcast({ type: "status", text: "call ended: twilio stop\n" });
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
