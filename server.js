"use strict";

/**
 * server.js (ESM)
 * - Twilio Media Streams WS: /stream
 * - Dashboard page: /dashboard
 * - Dashboard WS: /dashboard?token=...
 * - Health: /health
 * - Twilio callback sink: /twilio-stream-status (204)
 */

import http from "http";
import { parse as parseUrl } from "url";
import express from "express";
import WebSocket, { WebSocketServer } from "ws";

// --------------------
// ENV
// --------------------
const PORT = Number(process.env.PORT || 10000);

const DASHBOARD_TOKEN = (process.env.DASHBOARD_TOKEN || "").trim();
const OPENAI_API_KEY = (process.env.OPENAI_API_KEY || "").trim();

// Use your Render env directly. Your screenshot shows gpt-4o-mini-realtime-preview.
// This is a valid model doc page: gpt-4o-mini-realtime-preview :contentReference[oaicite:7]{index=7}
const OPENAI_MODEL = (process.env.OPENAI_MODEL || "gpt-4o-mini-realtime-preview").trim();

// --------------------
// App
// --------------------
const app = express();
app.use(express.json({ limit: "2mb" }));
app.use(express.urlencoded({ extended: true }));

let activeCallSid = null;

// Health
app.get("/health", (req, res) => {
  res.json({ ok: true, ts: new Date().toISOString(), activeCall: activeCallSid || null });
});

// Twilio “status callback” sink (stop Twilio 404 noise)
// Return 204 No Content or 200 OK.
app.all("/twilio-stream-status", (req, res) => {
  res.status(204).send();
});

// Minimal dashboard HTML
app.get("/dashboard", (req, res) => {
  res.setHeader("content-type", "text/html; charset=utf-8");
  res.end(`<!doctype html>
<html>
<head>
  <meta charset="utf-8" />
  <title>Deterministic Outcomes — Live Call Assist</title>
  <style>
    body { font-family: Arial, sans-serif; margin: 24px; }
    .row { display: flex; gap: 16px; align-items: center; }
    input { width: 340px; padding: 8px; }
    button { padding: 8px 12px; }
    .grid { display: grid; grid-template-columns: 1fr 1fr; gap: 16px; margin-top: 16px; }
    .box { border: 1px solid #ccc; border-radius: 8px; padding: 12px; min-height: 260px; }
    .label { font-weight: bold; margin-bottom: 8px; }
    .status { display:inline-block; margin-left: 8px; padding: 2px 8px; border-radius: 999px; background:#eee; }
    pre { white-space: pre-wrap; word-break: break-word; margin: 0; }
  </style>
</head>
<body>
  <h2>Live Call Assist <span id="status" class="status">disconnected</span></h2>

  <div class="row">
    <input id="token" placeholder="DASHBOARD_TOKEN" />
    <button id="connectBtn">Connect</button>
  </div>

  <div class="grid">
    <div class="box">
      <div class="label">Transcript (live)</div>
      <pre id="transcript">No active call yet.</pre>
    </div>
    <div class="box">
      <div class="label">Suggested Agent Response (live)</div>
      <pre id="suggestion"></pre>
    </div>
  </div>

<script>
  let ws;

  function setStatus(s) {
    document.getElementById("status").textContent = s;
  }

  function appendTranscript(t) {
    const el = document.getElementById("transcript");
    if (el.textContent === "No active call yet.") el.textContent = "";
    el.textContent += t;
  }

  function connect() {
    const t = document.getElementById("token").value.trim();
    if (!t) return alert("Enter DASHBOARD_TOKEN");
    const proto = location.protocol === "https:" ? "wss:" : "ws:";
    ws = new WebSocket(proto + "//" + location.host + "/dashboard?token=" + encodeURIComponent(t));

    ws.onopen = () => setStatus("connected");
    ws.onclose = () => setStatus("disconnected");
    ws.onerror = () => setStatus("error");

    ws.onmessage = (evt) => {
      try {
        const msg = JSON.parse(evt.data);
        if (msg.type === "call") {
          if (msg.append) appendTranscript(msg.text || "");
          else document.getElementById("transcript").textContent = msg.text || "";
        } else if (msg.type === "suggestion") {
          document.getElementById("suggestion").textContent = msg.text || "";
        } else if (msg.type === "status") {
          document.getElementById("suggestion").textContent = msg.text || "";
        }
      } catch (e) {}
    };
  }

  document.getElementById("connectBtn").onclick = connect;
</script>
</body>
</html>`);
});

// --------------------
// HTTP server + WS upgrade
// --------------------
const server = http.createServer(app);
const wss = new WebSocketServer({ noServer: true });

// Dashboard clients
const dashboardClients = new Set();

function dashBroadcast(obj) {
  const data = JSON.stringify(obj);
  for (const ws of dashboardClients) {
    if (ws.readyState === WebSocket.OPEN) ws.send(data);
  }
}

// --------------------
// OpenAI Realtime WS
// --------------------
function openOpenAIRealtime() {
  if (!OPENAI_API_KEY) throw new Error("Missing OPENAI_API_KEY");

  // Realtime WebSocket guide :contentReference[oaicite:8]{index=8}
  const wsUrl = `wss://api.openai.com/v1/realtime?model=${encodeURIComponent(OPENAI_MODEL)}`;

  const openaiWs = new WebSocket(wsUrl, {
    headers: {
      Authorization: `Bearer ${OPENAI_API_KEY}`,
      // This header is required for Realtime WS flows :contentReference[oaicite:9]{index=9}
      "OpenAI-Beta": "realtime=v1",
    },
  });

  openaiWs.on("open", () => {
    dashBroadcast({ type: "status", text: "openai connected (ws open)" });

    // Twilio media stream payload is g711 ulaw (μ-law). Realtime accepts g711_ulaw. :contentReference[oaicite:10]{index=10}
    // Turn on input transcription so we receive conversation.item.input_audio_transcription.delta events. :contentReference[oaicite:11]{index=11}
    openaiWs.send(
      JSON.stringify({
        type: "session.update",
        session: {
          modalities: ["text"],

          // Correct format enum per docs: pcm16 | g711_ulaw | g711_alaw :contentReference[oaicite:12]{index=12}
          input_audio_format: "g711_ulaw",

          // Enable transcription (choose a transcription model)
          input_audio_transcription: {
            model: "gpt-4o-mini-transcribe",
          },

          // Let server VAD commit automatically so transcription actually emits deltas/completions
          turn_detection: { type: "server_vad" },

          // Optional: keep it focused
          instructions:
            "You are transcribing a phone call. Output accurate text. No extra commentary.",
        },
      })
    );
  });

  openaiWs.on("message", (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }

    // Useful visibility during debug
    if (msg.type === "session.created" || msg.type === "session.updated") {
      dashBroadcast({ type: "status", text: `openai ${msg.type}` });
    }

    // Transcription events per docs :contentReference[oaicite:13]{index=13}
    if (
      msg.type === "conversation.item.input_audio_transcription.delta" ||
      msg.type === "conversation.item.input_audio_transcription.completed"
    ) {
      const delta = msg.delta || msg.transcript || "";
      if (delta) dashBroadcast({ type: "call", text: delta, append: true });
    }

    // Surface errors directly
    if (msg.type === "error") {
      const em = msg.error?.message || "unknown";
      dashBroadcast({ type: "status", text: `openai error: ${em}` });
    }
  });

  openaiWs.on("close", (code, reason) => {
    dashBroadcast({ type: "status", text: `openai closed (${code}) ${reason || ""}` });
  });

  openaiWs.on("error", (err) => {
    dashBroadcast({ type: "status", text: `openai ws error: ${err.message}` });
  });

  return openaiWs;
}

// --------------------
// WS Upgrade Routing
// --------------------
server.on("upgrade", (req, socket, head) => {
  const parsed = parseUrl(req.url, true);
  const pathname = parsed.pathname;

  // Dashboard WS: /dashboard?token=...
  if (pathname === "/dashboard") {
    const token = (parsed.query.token || "").toString();
    if (!DASHBOARD_TOKEN || token !== DASHBOARD_TOKEN) {
      socket.write("HTTP/1.1 401 Unauthorized\r\n\r\n");
      socket.destroy();
      return;
    }
    wss.handleUpgrade(req, socket, head, (ws) => {
      ws._role = "dashboard";
      wss.emit("connection", ws, req);
    });
    return;
  }

  // Twilio Media Stream WS: /stream
  if (pathname === "/stream") {
    wss.handleUpgrade(req, socket, head, (ws) => {
      ws._role = "twilio";
      wss.emit("connection", ws, req);
    });
    return;
  }

  socket.destroy();
});

// --------------------
// WS Connections
// --------------------
wss.on("connection", (ws) => {
  if (ws._role === "dashboard") {
    dashboardClients.add(ws);
    ws.on("close", () => dashboardClients.delete(ws));
    ws.send(JSON.stringify({ type: "status", text: "dashboard connected" }));
    return;
  }

  if (ws._role === "twilio") {
    let openaiWs = null;

    ws.on("message", (raw) => {
      let msg;
      try {
        msg = JSON.parse(raw.toString());
      } catch {
        return;
      }

      if (msg.event === "start") {
        activeCallSid = msg.start?.callSid || null;

        dashBroadcast({
          type: "call",
          text: `callSid: ${activeCallSid || "?"} | streamSid: ${msg.start?.streamSid || "?"}\n`,
          append: false,
        });

        // Open OpenAI WS on call start
        try {
          openaiWs = openOpenAIRealtime();
        } catch (e) {
          dashBroadcast({ type: "status", text: `openai init failed: ${e.message}` });
        }
        return;
      }

      if (msg.event === "media") {
        const payloadB64 = msg.media?.payload;
        if (!payloadB64) return;

        if (openaiWs && openaiWs.readyState === WebSocket.OPEN) {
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
        activeCallSid = null;

        // If you want a final transcription flush, server_vad should handle commits.
        // Still safe to close.
        if (openaiWs && openaiWs.readyState === WebSocket.OPEN) {
          try {
            openaiWs.close();
          } catch {}
        }
        return;
      }
    });

    ws.on("close", () => {
      if (openaiWs && openaiWs.readyState === WebSocket.OPEN) {
        try {
          openaiWs.close();
        } catch {}
      }
    });

    return;
  }
});

// --------------------
// Start server
// --------------------
server.listen(PORT, () => {
  console.log(`HTTP+WS server listening on port ${PORT}`);
  console.log(`Twilio WS:     ws(s)://<host>/stream`);
  console.log(`Dashboard:     http(s)://<host>/dashboard (WS: /dashboard?token=...)`);
  console.log(`OPENAI_MODEL:  ${OPENAI_MODEL}`);
});
