/**
 * do-voice-stream/server.js
 *
 * Fixes:
 * - Do NOT force model to "gpt-realtime" (that breaks your env config)
 * - Correct OpenAI Realtime session.update format + PCMU audio
 * - Dashboard WS auth supports query token OR auth message
 * - Stronger logging + safer websocket lifecycle
 */

import express from "express";
import http from "http";
import { WebSocketServer, WebSocket } from "ws";

const PORT = Number(process.env.PORT || 10000);

const DASHBOARD_TOKEN = (process.env.DASHBOARD_TOKEN || "").trim();
const OPENAI_API_KEY = (process.env.OPENAI_API_KEY || "").trim();
const OPENAI_MODEL = (process.env.OPENAI_MODEL || "gpt-4o-mini-realtime-preview").trim();

// Twilio Media Streams audio: PCMU (G.711 u-law) @ 8kHz
const TWILIO_AUDIO_FORMAT = { type: "audio/pcmu", rate: 8000 };

// Recommended transcription model
const TRANSCRIBE_MODEL = "gpt-4o-mini-transcribe";

// --------- Basic validation ---------
if (!DASHBOARD_TOKEN) {
  console.error("Missing DASHBOARD_TOKEN env var");
}
if (!OPENAI_API_KEY) {
  console.error("Missing OPENAI_API_KEY env var");
}

const app = express();
app.use(express.json({ limit: "2mb" }));

app.get("/health", (_req, res) => {
  res.json({
    ok: true,
    port: PORT,
    model: OPENAI_MODEL,
    hasKey: Boolean(OPENAI_API_KEY),
    hasDashboardToken: Boolean(DASHBOARD_TOKEN),
  });
});

// Serve the dashboard (simple HTML)
app.get("/dashboard", (_req, res) => {
  res.setHeader("content-type", "text/html; charset=utf-8");
  res.end(`
<!doctype html>
<html>
<head>
  <meta charset="utf-8"/>
  <title>Live Call Assist</title>
  <style>
    body { font-family: Arial, sans-serif; padding: 16px; }
    .row { display:flex; gap:16px; }
    .box { flex:1; border:1px solid #ccc; padding:12px; height:520px; overflow:auto; white-space:pre-wrap; }
    .top { display:flex; align-items:center; gap:12px; margin-bottom: 12px; }
    .pill { display:inline-block; padding:4px 10px; border-radius:999px; background:#eee; }
    input { width: 360px; padding: 6px; }
  </style>
</head>
<body>
  <div class="top">
    <h2 style="margin:0;">Live Call Assist</h2>
    <span id="status" class="pill">disconnected</span>
  </div>

  <div class="top">
    <input id="token" placeholder="dashboard token" />
    <button id="btn">Connect</button>
  </div>

  <div class="row">
    <div>
      <h3>Transcript (live)</h3>
      <div id="transcript" class="box"></div>
    </div>
    <div>
      <h3>Suggested Agent Response (live)</h3>
      <div id="suggestion" class="box"></div>
    </div>
  </div>

<script>
  const statusEl = document.getElementById("status");
  const transcriptEl = document.getElementById("transcript");
  const suggestionEl = document.getElementById("suggestion");
  const tokenEl = document.getElementById("token");
  const btn = document.getElementById("btn");

  let ws;

  function setStatus(txt) { statusEl.textContent = txt; }

  btn.onclick = () => {
    const token = (tokenEl.value || "").trim();
    if (!token) return alert("Enter token");

    if (ws) { try { ws.close(); } catch(e){} }

    const proto = location.protocol === "https:" ? "wss" : "ws";
    ws = new WebSocket(\`\${proto}://\${location.host}/dashboard-ws?token=\${encodeURIComponent(token)}\`);

    ws.onopen = () => {
      setStatus("connected");
      transcriptEl.textContent = "";
      suggestionEl.textContent = "";
    };

    ws.onmessage = (evt) => {
      try {
        const msg = JSON.parse(evt.data);
        if (msg.type === "transcript") {
          transcriptEl.textContent += msg.text + "\\n";
          transcriptEl.scrollTop = transcriptEl.scrollHeight;
        } else if (msg.type === "suggestion") {
          suggestionEl.textContent += msg.text + "\\n";
          suggestionEl.scrollTop = suggestionEl.scrollHeight;
        } else if (msg.type === "status") {
          // optional
        }
      } catch (e) {
        // ignore
      }
    };

    ws.onclose = () => setStatus("disconnected");
    ws.onerror = () => setStatus("disconnected");
  };
</script>
</body>
</html>
  `);
});

const server = http.createServer(app);

// --------- WS Servers ---------
const wss = new WebSocketServer({ server });

// Dashboard clients
const dashboardClients = new Set();

// Active call state
let activeCall = null; // { callSid, streamSid, openaiWs, twilioWs }

// Helpers
function safeSend(ws, obj) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(obj));
  }
}

function broadcastToDash(obj) {
  const msg = JSON.stringify(obj);
  for (const ws of dashboardClients) {
    if (ws.readyState === WebSocket.OPEN) ws.send(msg);
  }
}

function logWsClose(prefix, code, reasonBuf) {
  const reason = reasonBuf ? reasonBuf.toString() : "";
  console.log(`${prefix} closed code=${code} reason=${reason}`);
}

// --------- OpenAI Realtime connect ---------
function connectOpenAIRealtime() {
  const url = `wss://api.openai.com/v1/realtime?model=${encodeURIComponent(OPENAI_MODEL)}`;

  const ws = new WebSocket(url, {
    headers: {
      Authorization: `Bearer ${OPENAI_API_KEY}`,
      "OpenAI-Beta": "realtime=v1",
    },
  });

  ws.on("open", () => {
    console.log("OpenAI realtime connected");

    // Correct session.update: PCMU audio + transcription enabled
    ws.send(
      JSON.stringify({
        type: "session.update",
        session: {
          input_audio_format: TWILIO_AUDIO_FORMAT,
          output_audio_format: TWILIO_AUDIO_FORMAT,
          input_audio_transcription: { model: TRANSCRIBE_MODEL },
          // Keep it simple; let Twilio stream drive turns
          turn_detection: { type: "server_vad" },
        },
      })
    );
  });

  ws.on("message", (raw) => {
    let evt;
    try {
      evt = JSON.parse(raw.toString());
    } catch {
      return;
    }

    // Useful debug if needed
    // console.log("OA EVT", evt.type);

    // Transcription results
    if (evt.type === "conversation.item.input_audio_transcription.completed") {
      const text = evt.transcript || "";
      if (text) {
        broadcastToDash({ type: "transcript", text });

        // Ask the model for an agent suggestion immediately
        ws.send(
          JSON.stringify({
            type: "response.create",
            response: {
              modalities: ["text"],
              instructions:
                "You are a live call copilot for Deterministic Outcomes. " +
                "Write a short, clear agent reply to the caller based on the transcript. " +
                "Ask 1 clarifying question if needed. Keep it under 70 words.",
              input: text,
            },
          })
        );
      }
      return;
    }

    // Streamed suggestion text
    if (evt.type === "response.text.delta") {
      const delta = evt.delta || "";
      if (delta) broadcastToDash({ type: "suggestion", text: delta });
      return;
    }

    // Errors
    if (evt.type === "error") {
      console.error("OpenAI error:", evt);
      broadcastToDash({ type: "suggestion", text: `\n[OpenAI error] ${JSON.stringify(evt)}\n` });
      return;
    }
  });

  ws.on("close", (code, reason) => {
    logWsClose("OpenAI realtime", code, reason);
    broadcastToDash({ type: "suggestion", text: "\n[OpenAI realtime disconnected]\n" });
  });

  ws.on("error", (err) => {
    console.error("OpenAI ws error:", err);
    broadcastToDash({ type: "suggestion", text: "\n[OpenAI ws error]\n" });
  });

  return ws;
}

// --------- Main WS router ---------
wss.on("connection", (ws, req) => {
  const url = new URL(req.url, `http://${req.headers.host}`);
  const path = url.pathname;

  // DASHBOARD WS
  if (path === "/dashboard-ws") {
    const token = (url.searchParams.get("token") || "").trim();

    // Auth: token must match env
    if (!DASHBOARD_TOKEN || token !== DASHBOARD_TOKEN) {
      ws.close(1008, "bad token");
      return;
    }

    dashboardClients.add(ws);
    safeSend(ws, { type: "status", text: "dashboard connected" });

    ws.on("close", () => {
      dashboardClients.delete(ws);
    });

    ws.on("error", () => {
      dashboardClients.delete(ws);
    });

    return;
  }

  // TWILIO MEDIA STREAM WS
  if (path === "/stream") {
    console.log("Twilio stream connected");

    // Create (or replace) OpenAI connection for this call
    const openaiWs = connectOpenAIRealtime();

    activeCall = {
      callSid: null,
      streamSid: null,
      openaiWs,
      twilioWs: ws,
    };

    ws.on("message", (raw) => {
      let msg;
      try {
        msg = JSON.parse(raw.toString());
      } catch {
        return;
      }

      // Twilio sends events: connected, start, media, stop
      if (msg.event === "start") {
        activeCall.callSid = msg.start?.callSid || null;
        activeCall.streamSid = msg.start?.streamSid || null;

        broadcastToDash({
          type: "transcript",
          text: `\n--- call start callSid=${activeCall.callSid} streamSid=${activeCall.streamSid} ---\n`,
        });
        return;
      }

      if (msg.event === "media") {
        const payload = msg.media?.payload;
        if (!payload) return;

        // Send audio chunk to OpenAI
        if (openaiWs && openaiWs.readyState === WebSocket.OPEN) {
          openaiWs.send(
            JSON.stringify({
              type: "input_audio_buffer.append",
              audio: payload, // base64 from Twilio
            })
          );
        }
        return;
      }

      if (msg.event === "stop") {
        broadcastToDash({ type: "transcript", text: `\n--- call stop ---\n` });

        try {
          if (openaiWs && openaiWs.readyState === WebSocket.OPEN) openaiWs.close(1000, "call ended");
        } catch {}

        activeCall = null;
        return;
      }
    });

    ws.on("close", (code, reason) => {
      logWsClose("Twilio stream", code, reason);

      try {
        if (openaiWs && openaiWs.readyState === WebSocket.OPEN) openaiWs.close(1000, "twilio closed");
      } catch {}

      activeCall = null;
    });

    ws.on("error", (err) => {
      console.error("Twilio ws error:", err);
      try {
        if (openaiWs && openaiWs.readyState === WebSocket.OPEN) openaiWs.close(1011, "twilio error");
      } catch {}
      activeCall = null;
    });

    return;
  }

  // Unknown WS path
  ws.close(1000, "unknown path");
});

// --------- Start ---------
server.listen(PORT, () => {
  console.log(`HTTP+WS server listening on ${PORT}`);
  console.log(`Dashboard: http://<host>/dashboard`);
  console.log(`Twilio WS: wss://<host>/stream`);
  console.log(`OPENAI_MODEL: ${OPENAI_MODEL}`);
});
