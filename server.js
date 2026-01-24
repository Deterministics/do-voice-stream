// server.js (FULL REWRITE — ESM)
// Fixes: dropped audio before OpenAI ready, commit_empty, no transcription, unstable WS lifecycle

import express from "express";
import http from "http";
import WebSocket, { WebSocketServer } from "ws";
import crypto from "crypto";

const PORT = Number(process.env.PORT || 10000);
const OPENAI_API_KEY = process.env.OPENAI_API_KEY;
const OPENAI_MODEL = process.env.OPENAI_MODEL || "gpt-realtime-2025-08-25";
const DASHBOARD_TOKEN = process.env.DASHBOARD_TOKEN || "any-string-you-want";

if (!OPENAI_API_KEY) {
  console.error("FATAL: Missing OPENAI_API_KEY env var");
  process.exit(1);
}

const app = express();
app.use(express.json({ limit: "2mb" }));

// -----------------------------
// Simple dashboard UI (no build step)
// -----------------------------
app.get("/dashboard", (req, res) => {
  res.type("html").send(`<!doctype html>
<html>
<head>
  <meta charset="utf-8" />
  <title>Live Call Assist</title>
  <style>
    body { font-family: Arial, sans-serif; margin: 18px; }
    .row { display: flex; gap: 18px; }
    textarea { width: 48vw; height: 70vh; padding: 10px; font-family: monospace; }
    .top { display:flex; gap:12px; align-items:center; margin-bottom:12px;}
    .pill { padding:6px 10px; border-radius: 999px; background:#eee; display:inline-block; }
    .ok { background:#d7ffd7; }
    .bad { background:#ffd7d7; }
  </style>
</head>
<body>
  <h2>Live Call Assist</h2>
  <div class="top">
    <div>Dashboard WS token:</div>
    <input id="token" style="width:320px;" value="${DASHBOARD_TOKEN}" />
    <button id="btn">Connect</button>
    <span id="stDash" class="pill">dashboard: closed</span>
    <span id="stTwilio" class="pill">twilio: closed</span>
    <span id="stOpenAI" class="pill">openai: closed</span>
  </div>

  <div style="margin-bottom:10px;" id="callState">No active call</div>

  <div class="row">
    <div>
      <h3>Transcript (live)</h3>
      <textarea id="t" readonly></textarea>
    </div>
    <div>
      <h3>Suggested Agent Response (live)</h3>
      <textarea id="r" readonly></textarea>
    </div>
  </div>

<script>
let ws;
const elT = document.getElementById("t");
const elR = document.getElementById("r");
const stDash = document.getElementById("stDash");
const stTwilio = document.getElementById("stTwilio");
const stOpenAI = document.getElementById("stOpenAI");
const callState = document.getElementById("callState");

function pill(el, ok, text) {
  el.textContent = text;
  el.className = "pill " + (ok ? "ok" : "bad");
}

document.getElementById("btn").onclick = () => {
  if (ws && ws.readyState === 1) ws.close();

  const token = document.getElementById("token").value.trim();
  ws = new WebSocket((location.protocol === "https:" ? "wss://" : "ws://") + location.host + "/dashboard-ws?token=" + encodeURIComponent(token));

  ws.onopen = () => pill(stDash, true, "dashboard: connected");
  ws.onclose = () => pill(stDash, false, "dashboard: closed");
  ws.onerror = () => pill(stDash, false, "dashboard: error");

  ws.onmessage = (ev) => {
    let msg;
    try { msg = JSON.parse(ev.data); } catch { return; }

    if (msg.type === "status") {
      pill(stTwilio, msg.twilio === "connected", "twilio: " + msg.twilio);
      pill(stOpenAI, msg.openai === "connected", "openai: " + msg.openai + (msg.model ? " ("+msg.model+")" : ""));
      callState.textContent = msg.activeCall ? ("Active call: " + msg.activeCall.callSid) : "No active call";
      return;
    }

    if (msg.type === "call_start") {
      elT.value += "\\n--- call start ---\\n";
      elR.value += "\\n--- call start ---\\n";
      return;
    }

    if (msg.type === "call_stop") {
      elT.value += "\\n--- call stop ---\\n";
      elR.value += "\\n--- call stop ---\\n";
      return;
    }

    if (msg.type === "transcript") {
      elT.value += msg.text + "\\n";
      elT.scrollTop = elT.scrollHeight;
      return;
    }

    if (msg.type === "agent_delta") {
      elR.value += msg.text;
      elR.scrollTop = elR.scrollHeight;
      return;
    }

    if (msg.type === "agent_done") {
      elR.value += "\\n";
      elR.scrollTop = elR.scrollHeight;
      return;
    }

    if (msg.type === "log") {
      // optional: comment in if you want logs pushed
      // elT.value += "[LOG] " + msg.text + "\\n";
      return;
    }
  };
};
</script>
</body>
</html>`);
});

app.get("/health", (req, res) => res.json({ ok: true }));
app.get("/", (req, res) => res.json({ ok: true, dashboard: "/dashboard", ws: "/stream" }));

// -----------------------------
// HTTP + WebSocket servers
// -----------------------------
const server = http.createServer(app);

const wssDash = new WebSocketServer({ server, path: "/dashboard-ws" });
const wssTwilio = new WebSocketServer({ server, path: "/stream" });

// -----------------------------
// Global state for a single active call
// (If you want multi-call later, we’ll key by streamSid. For now keep it simple & stable.)
// -----------------------------
let activeCall = null;        // { callSid, streamSid }
let twilioConnected = false;

let openai = {
  ws: null,
  connected: false,
  model: OPENAI_MODEL,
  // audio queue until OpenAI is ready
  audioQueue: [],
  queuedBytes: 0,
  queueByteLimit: 1024 * 256, // 256KB (~3.2s of μlaw @ 8kHz). Enough to survive OpenAI connect latency.
  // live buffers
  currentResponseText: "",
  lastTranscriptId: null,
};

const dashboards = new Set();

// -----------------------------
// Helpers
// -----------------------------
function nowId() {
  return crypto.randomBytes(8).toString("hex");
}

function safeCloseWS(ws) {
  try { ws.close(); } catch {}
}

function dashBroadcast(obj) {
  const msg = JSON.stringify(obj);
  for (const ws of dashboards) {
    if (ws.readyState === WebSocket.OPEN) ws.send(msg);
  }
}

function broadcastStatus() {
  dashBroadcast({
    type: "status",
    twilio: twilioConnected ? "connected" : "closed",
    openai: openai.connected ? "connected" : "closed",
    model: OPENAI_MODEL,
    activeCall,
  });
}

function openaiSend(payload) {
  if (!openai.ws || openai.ws.readyState !== WebSocket.OPEN) return false;
  openai.ws.send(JSON.stringify(payload));
  return true;
}

// -----------------------------
// OpenAI Realtime connection per call
// -----------------------------
function connectOpenAIRealtime() {
  // Hard reset state
  if (openai.ws) safeCloseWS(openai.ws);
  openai.ws = null;
  openai.connected = false;
  openai.currentResponseText = "";
  openai.lastTranscriptId = null;
  // Keep queue (Twilio may already be sending) — do NOT wipe audioQueue here.

  const url = `wss://api.openai.com/v1/realtime?model=${encodeURIComponent(OPENAI_MODEL)}`;

  const ws = new WebSocket(url, {
    headers: {
      Authorization: `Bearer ${OPENAI_API_KEY}`,
      "OpenAI-Beta": "realtime=v1",
    },
  });

  openai.ws = ws;

  ws.on("open", () => {
    openai.connected = true;
    dashBroadcast({ type: "log", text: "[OpenAI] connected" });
    broadcastStatus();

    // Critical: enable transcription + server VAD + auto response creation
    openaiSend({
      type: "session.update",
      session: {
        modalities: ["text"],

        // Twilio Media Streams are 8kHz μ-law (G.711 ulaw)
        input_audio_format: "g711_ulaw",

        // Enable transcription events
        input_audio_transcription: { model: "gpt-4o-mini-transcribe" },

        // Server VAD detects turns and can auto-create responses
        turn_detection: {
          type: "server_vad",
          // these defaults are sane; adjust later if needed
          threshold: 0.5,
          prefix_padding_ms: 250,
          silence_duration_ms: 450,

          // KEY FIX: no manual commit, no commit_empty
          create_response: true,
        },

        // System instructions for “agent response”
        instructions:
          "You are a real-time call assistant. " +
          "You will receive the caller's speech audio. " +
          "Produce concise, confident suggested agent replies. " +
          "If you lack info, ask a single clarifying question. " +
          "No fluff. Be practical.",

        temperature: 0.2,
      },
    });

    // Flush queued Twilio audio that arrived before OpenAI was ready
    if (openai.audioQueue.length) {
      dashBroadcast({ type: "log", text: `[OpenAI] flushing queued audio frames=${openai.audioQueue.length}` });
      for (const b64 of openai.audioQueue) {
        openaiSend({ type: "input_audio_buffer.append", audio: b64 });
      }
      openai.audioQueue = [];
      openai.queuedBytes = 0;
    }
  });

  ws.on("message", (data) => {
    let evt;
    try {
      evt = JSON.parse(data.toString("utf8"));
    } catch {
      return;
    }

    // Optional debug:
    // dashBroadcast({ type: "log", text: "[OpenAI] " + evt.type });

    // 1) Transcription completed for the caller audio
    // Common event shapes include:
    // - conversation.item.input_audio_transcription.completed
    // - input_audio_transcription.completed
    const ttype = evt?.type || "";

    if (ttype.includes("input_audio_transcription") && (ttype.endsWith(".completed") || ttype === "input_audio_transcription.completed")) {
      const text =
        evt?.transcript ||
        evt?.text ||
        evt?.item?.transcription?.text ||
        evt?.item?.transcript ||
        "";

      if (text && text.trim()) {
        dashBroadcast({ type: "transcript", text: text.trim() });
      }
      return;
    }

    // 2) Streaming response text deltas
    // Common event shapes:
    // - response.output_text.delta { delta: "..." }
    // - response.text.delta { delta: "..." }
    if (ttype === "response.output_text.delta" || ttype === "response.text.delta") {
      const delta = evt?.delta || "";
      if (delta) {
        openai.currentResponseText += delta;
        dashBroadcast({ type: "agent_delta", text: delta });
      }
      return;
    }

    // 3) Response finished
    if (ttype === "response.done") {
      dashBroadcast({ type: "agent_done" });
      openai.currentResponseText = "";
      return;
    }

    // 4) Errors
    if (ttype === "error") {
      const code = evt?.error?.code;
      const msg = evt?.error?.message || "OpenAI error";
      dashBroadcast({ type: "log", text: `[OpenAI] error code=${code} msg=${msg}` });

      // If anything weird happens, don't kill Twilio stream immediately.
      // Just mark OpenAI as unhealthy; Twilio can continue while we reconnect.
      openai.connected = false;
      broadcastStatus();
      return;
    }
  });

  ws.on("close", (code, reason) => {
    openai.connected = false;
    dashBroadcast({ type: "log", text: `[OpenAI] closed code=${code} reason=${reason || ""}` });
    broadcastStatus();
  });

  ws.on("error", (err) => {
    openai.connected = false;
    dashBroadcast({ type: "log", text: `[OpenAI] ws error: ${err?.message || err}` });
    broadcastStatus();
  });

  return ws;
}

// -----------------------------
// Dashboard WS
// -----------------------------
wssDash.on("connection", (ws, req) => {
  try {
    const url = new URL(req.url, `http://${req.headers.host}`);
    const token = url.searchParams.get("token") || "";
    if (token !== DASHBOARD_TOKEN) {
      ws.close(1008, "unauthorized");
      return;
    }
  } catch {
    ws.close(1008, "bad_request");
    return;
  }

  dashboards.add(ws);
  broadcastStatus();

  ws.on("close", () => dashboards.delete(ws));
  ws.on("error", () => dashboards.delete(ws));
});

// -----------------------------
// Twilio Media Stream WS
// -----------------------------
wssTwilio.on("connection", (ws) => {
  twilioConnected = true;
  dashBroadcast({ type: "log", text: "[Twilio] stream connected" });
  broadcastStatus();

  // Twilio sends JSON messages: start, media, stop
  ws.on("message", (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString("utf8"));
    } catch {
      return;
    }

    if (msg.event === "start") {
      const callSid = msg?.start?.callSid || "unknown";
      const streamSid = msg?.start?.streamSid || nowId();

      activeCall = { callSid, streamSid };
      dashBroadcast({ type: "call_start", activeCall });
      broadcastStatus();

      // Start OpenAI connection immediately on call start
      // IMPORTANT: do not wipe audioQueue — Twilio may send media right after start.
      connectOpenAIRealtime();
      return;
    }

    if (msg.event === "media") {
      const b64 = msg?.media?.payload;
      if (!b64) return;

      // If OpenAI is open, forward immediately.
      // If not, buffer until OpenAI is ready so we do not drop the first seconds of audio.
      if (openai.ws && openai.ws.readyState === WebSocket.OPEN && openai.connected) {
        openaiSend({ type: "input_audio_buffer.append", audio: b64 });
      } else {
        // queue with a hard cap to prevent RAM runaway
        // Each Twilio frame is usually ~160 bytes raw; base64 is bigger. We'll approximate.
        const approxBytes = Math.ceil((b64.length * 3) / 4);
        if (openai.queuedBytes + approxBytes <= openai.queueByteLimit) {
          openai.audioQueue.push(b64);
          openai.queuedBytes += approxBytes;
        } else {
          // If queue overflows, drop oldest (keep most recent audio)
          while (openai.audioQueue.length && openai.queuedBytes + approxBytes > openai.queueByteLimit) {
            const old = openai.audioQueue.shift();
            const oldBytes = Math.ceil((old.length * 3) / 4);
            openai.queuedBytes -= oldBytes;
          }
          openai.audioQueue.push(b64);
          openai.queuedBytes += approxBytes;
        }
      }
      return;
    }

    if (msg.event === "stop") {
      dashBroadcast({ type: "call_stop", activeCall });
      activeCall = null;

      // Close OpenAI for this call
      if (openai.ws) safeCloseWS(openai.ws);
      openai.ws = null;
      openai.connected = false;
      openai.audioQueue = [];
      openai.queuedBytes = 0;

      broadcastStatus();
      return;
    }
  });

  ws.on("close", () => {
    twilioConnected = false;
    dashBroadcast({ type: "log", text: "[Twilio] stream closed" });

    // If Twilio dropped, also drop OpenAI to avoid zombie sessions
    activeCall = null;
    if (openai.ws) safeCloseWS(openai.ws);
    openai.ws = null;
    openai.connected = false;
    openai.audioQueue = [];
    openai.queuedBytes = 0;

    broadcastStatus();
  });

  ws.on("error", (err) => {
    dashBroadcast({ type: "log", text: `[Twilio] ws error: ${err?.message || err}` });
  });
});

// -----------------------------
server.listen(PORT, () => {
  console.log("BOOT_BANNER_DO_VOICE_STREAM_FINAL_V1");
  console.log("PORT:", PORT);
  console.log("OPENAI_MODEL:", OPENAI_MODEL);
  console.log("Health: /health");
  console.log("Dashboard: /dashboard");
  console.log("Twilio WS: /stream");
});
