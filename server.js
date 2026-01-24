/**
 * server.js — do-voice-stream (Render) — FULL REWRITE (stable)
 *
 * Goals:
 * - Twilio <Stream> Media WS -> OpenAI Realtime (audio in, text out)
 * - Live dashboard: transcript + suggested agent response (streaming)
 * - NO manual input_audio_buffer.commit / NO manual response.create (prevents:
 *     - input_audio_buffer_commit_empty
 *     - conversation_already_has_active_response)
 *
 * Env required:
 *   OPENAI_API_KEY=...
 * Optional:
 *   OPENAI_MODEL=gpt-realtime-2025-08-25
 *   DASHBOARD_TOKEN=any-string-you-want
 *   PORT=10000 (Render sets PORT automatically)
 *
 * Twilio:
 * - Point your Twilio Voice webhook to:  https://YOUR-RENDER-URL/twiml
 * - That TwiML instructs Twilio to stream audio to: wss://YOUR-RENDER-URL/stream
 */

import http from "http";
import crypto from "crypto";
import express from "express";
import { WebSocketServer, WebSocket } from "ws";

const APP_NAME = "do-voice-stream";
const PORT = Number(process.env.PORT || 10000);
const OPENAI_API_KEY = process.env.OPENAI_API_KEY || "";
const OPENAI_MODEL = process.env.OPENAI_MODEL || "gpt-realtime-2025-08-25";
const DASHBOARD_TOKEN = process.env.DASHBOARD_TOKEN || ""; // if set, dashboard must provide same token

if (!OPENAI_API_KEY) {
  console.error("FATAL: OPENAI_API_KEY is missing.");
}

const app = express();
app.use(express.json());
app.use(express.urlencoded({ extended: true }));

/* ----------------------------- Basic HTTP ----------------------------- */

app.get("/health", (_req, res) => res.status(200).send("ok"));

app.get("/", (_req, res) => {
  res.status(200).send(`${APP_NAME} up. Visit /dashboard`);
});

/**
 * TwiML endpoint for Twilio Voice webhook.
 * Set your Twilio phone number Voice webhook to:
 *   https://YOUR-RENDER-URL/twiml
 */
app.post("/twiml", (req, res) => {
  const host = req.headers["x-forwarded-host"] || req.headers.host;
  const proto = (req.headers["x-forwarded-proto"] || "https").toString();
  const wsProto = proto === "https" ? "wss" : "ws";
  const streamUrl = `${wsProto}://${host}/stream`;

  const twiml = `<?xml version="1.0" encoding="UTF-8"?>
<Response>
  <Connect>
    <Stream url="${streamUrl}" />
  </Connect>
</Response>`;

  res.type("text/xml").status(200).send(twiml);
});

/**
 * Live dashboard UI
 */
app.get("/dashboard", (_req, res) => {
  res.type("text/html").status(200).send(DASHBOARD_HTML);
});

/* ----------------------------- Server + WS ---------------------------- */

const server = http.createServer(app);

// We run TWO WS endpoints off the same server:
// - /stream        (Twilio Media Stream WS)
// - /dashboard-ws  (Browser dashboard WS)
const wssTwilio = new WebSocketServer({ noServer: true });
const wssDash = new WebSocketServer({ noServer: true });

server.on("upgrade", (req, socket, head) => {
  try {
    const url = new URL(req.url || "", `http://${req.headers.host}`);
    const pathname = url.pathname;

    if (pathname === "/stream") {
      wssTwilio.handleUpgrade(req, socket, head, (ws) => wssTwilio.emit("connection", ws, req));
      return;
    }

    if (pathname === "/dashboard-ws") {
      wssDash.handleUpgrade(req, socket, head, (ws) => wssDash.emit("connection", ws, req));
      return;
    }

    socket.destroy();
  } catch {
    socket.destroy();
  }
});

/* ----------------------------- Call State ----------------------------- */

function nowIso() {
  return new Date().toISOString();
}

function safeJsonParse(s) {
  try {
    return JSON.parse(s);
  } catch {
    return null;
  }
}

function wsSendJson(ws, obj) {
  if (!ws || ws.readyState !== WebSocket.OPEN) return false;
  ws.send(JSON.stringify(obj));
  return true;
}

function shortId() {
  return crypto.randomBytes(6).toString("hex");
}

/**
 * We keep one "active call" state at a time.
 * If Twilio starts a new call while one is active, we close the old one.
 */
const state = {
  active: null, // { callId, streamSid, callSid, twilioWs, openaiWs, startedAt, dashboardClients:Set, transcript, suggestion }
  dashboardClients: new Set(), // global connected dashboards
};

function broadcastToDash(obj) {
  for (const ws of state.dashboardClients) wsSendJson(ws, obj);
}

function setStatus(part, value, extra = {}) {
  broadcastToDash({ type: "status", part, value, ts: nowIso(), ...extra });
}

function appendTranscript(line) {
  if (!state.active) return;
  state.active.transcript += line;
  broadcastToDash({ type: "transcript_append", text: line });
}

function appendSuggestion(line) {
  if (!state.active) return;
  state.active.suggestion += line;
  broadcastToDash({ type: "suggestion_append", text: line });
}

function resetPanels() {
  broadcastToDash({ type: "reset_panels" });
}

/* ------------------------- OpenAI Realtime WS ------------------------- */

function openOpenAIRealtimeForCall(callId) {
  const url = `wss://api.openai.com/v1/realtime?model=${encodeURIComponent(OPENAI_MODEL)}`;

  const ws = new WebSocket(url, {
    headers: {
      Authorization: `Bearer ${OPENAI_API_KEY}`,
      "OpenAI-Beta": "realtime=v1",
    },
  });

  ws.on("open", () => {
    setStatus("openai", "connected", { model: OPENAI_MODEL });

    // IMPORTANT:
    // - We enable server-side VAD and let OpenAI decide turn boundaries.
    // - We DO NOT send input_audio_buffer.commit manually.
    // - We DO NOT send response.create manually.
    //
    // This prevents:
    // - input_audio_buffer_commit_empty
    // - conversation_already_has_active_response
    const sessionUpdate = {
      type: "session.update",
      session: {
        // Twilio Media Streams audio is 8kHz G.711 μ-law by default:
        input_audio_format: "g711_ulaw",

        // We only need text output:
        modalities: ["text"],

        // Server VAD handles turn end:
        turn_detection: {
          type: "server_vad",
          // These are sane defaults; tweak later if needed:
          threshold: 0.5,
          prefix_padding_ms: 300,
          silence_duration_ms: 450,
        },

        input_audio_transcription: {
          model: "whisper-1",
        },

        // Your assistant behavior:
        instructions:
          "You are a live call assistant for Deterministic Outcomes. " +
          "Given the caller's spoken words, produce a concise, high-quality agent response. " +
          "Be clear, confident, technical, and helpful. Ask a single focused question when needed. " +
          "Do not mention internal systems. Do not add fluff.",

        // Keep responses short-ish for live reading:
        max_response_output_tokens: 220,
      },
    };

    wsSendJson(ws, sessionUpdate);
  });

  ws.on("message", (buf) => {
    const msg = safeJsonParse(buf.toString("utf8"));
    if (!msg) return;

    // Useful for debugging:
    // console.log("[openai event]", msg.type);

    // Status/turn signals (optional)
    if (msg.type === "input_audio_buffer.speech_started") {
      broadcastToDash({ type: "call_event", name: "speech_started" });
    }
    if (msg.type === "input_audio_buffer.speech_stopped") {
      broadcastToDash({ type: "call_event", name: "speech_stopped" });
    }

    // Transcription (final)
    if (msg.type === "conversation.item.input_audio_transcription.completed") {
      const text = msg.transcription?.text || "";
      if (text.trim()) {
        appendTranscript(text.trim() + "\n");
      }
    }

    // Assistant text streaming
    if (msg.type === "response.text.delta") {
      const delta = msg.delta || "";
      if (delta) appendSuggestion(delta);
    }
    if (msg.type === "response.text.done") {
      appendSuggestion("\n");
    }

    // Some models emit output_text deltas instead:
    if (msg.type === "response.output_text.delta") {
      const delta = msg.delta || "";
      if (delta) appendSuggestion(delta);
    }
    if (msg.type === "response.output_text.done") {
      appendSuggestion("\n");
    }

    // Errors
    if (msg.type === "error") {
      const err = msg.error || {};
      const code = err.code || "unknown_error";
      const message = err.message || "Unknown OpenAI error";
      console.error("[OpenAI error]", code, message);

      // Show in dashboard:
      appendTranscript(`[openai_error] ${code}: ${message}\n`);
      appendSuggestion(`\n[openai_error] ${code}: ${message}\n\n`);

      // If OpenAI closes later, dashboard will show it via close handler.
    }
  });

  ws.on("close", (code, reason) => {
    setStatus("openai", "closed", { code, reason: reason?.toString?.() || "" });
  });

  ws.on("error", (err) => {
    console.error("[OpenAI ws error]", err?.message || err);
    setStatus("openai", "error", { message: err?.message || String(err) });
  });

  // Keepalive ping (helps with proxies / idle closes)
  const pingInterval = setInterval(() => {
    if (ws.readyState === WebSocket.OPEN) ws.ping();
    else clearInterval(pingInterval);
  }, 15000);

  return ws;
}

/* -------------------------- Twilio Stream WS -------------------------- */

function closeActiveCall(why = "reset") {
  if (!state.active) return;

  const { twilioWs, openaiWs } = state.active;

  try {
    if (twilioWs && twilioWs.readyState === WebSocket.OPEN) twilioWs.close(1000, "call_end");
  } catch {}
  try {
    if (openaiWs && openaiWs.readyState === WebSocket.OPEN) openaiWs.close(1000, "call_end");
  } catch {}

  state.active = null;
  setStatus("twilio", "closed", { why });
  setStatus("openai", "closed", { why });
  broadcastToDash({ type: "call_event", name: "call_stop" });
}

wssTwilio.on("connection", (ws) => {
  setStatus("twilio", "connected");
  console.log("[Twilio] stream connected");

  // If a prior call exists, kill it cleanly.
  closeActiveCall("new_call");

  const callId = shortId();
  state.active = {
    callId,
    streamSid: null,
    callSid: null,
    twilioWs: ws,
    openaiWs: null,
    startedAt: Date.now(),
    transcript: "",
    suggestion: "",
  };

  resetPanels();
  broadcastToDash({ type: "call_event", name: "call_start", callId });

  ws.on("message", (buf) => {
    const msg = safeJsonParse(buf.toString("utf8"));
    if (!msg) return;

    // Twilio messages:
    // - { event: "start", start: { streamSid, callSid, ... } }
    // - { event: "media", media: { payload: base64_g711_ulaw, ... } }
    // - { event: "stop" }
    const ev = msg.event;

    if (ev === "start") {
      const streamSid = msg.start?.streamSid || null;
      const callSid = msg.start?.callSid || null;

      state.active.streamSid = streamSid;
      state.active.callSid = callSid;

      console.log("[Twilio] start", { streamSid, callSid });
      setStatus("twilio", "streaming", { streamSid, callSid });

      // Open OpenAI connection for this call *once* on start
      state.active.openaiWs = openOpenAIRealtimeForCall(callId);

      return;
    }

    if (ev === "media") {
      const payload = msg.media?.payload;
      if (!payload || !state.active?.openaiWs) return;

      const ows = state.active.openaiWs;
      if (ows.readyState !== WebSocket.OPEN) return;

      // Send audio to OpenAI (G.711 μ-law)
      wsSendJson(ows, {
        type: "input_audio_buffer.append",
        audio: payload,
      });

      return;
    }

    if (ev === "stop") {
      console.log("[Twilio] stop");
      closeActiveCall("twilio_stop");
      return;
    }
  });

  ws.on("close", () => {
    console.log("[Twilio] ws closed");
    closeActiveCall("twilio_ws_closed");
  });

  ws.on("error", (err) => {
    console.error("[Twilio ws error]", err?.message || err);
    closeActiveCall("twilio_ws_error");
  });

  // Keepalive ping
  const pingInterval = setInterval(() => {
    if (ws.readyState === WebSocket.OPEN) ws.ping();
    else clearInterval(pingInterval);
  }, 15000);
});

/* ------------------------ Dashboard WebSocket ------------------------- */

wssDash.on("connection", (ws, req) => {
  const url = new URL(req.url || "", `http://${req.headers.host}`);
  const token = url.searchParams.get("token") || "";

  // If server requires token, enforce it
  if (DASHBOARD_TOKEN && token !== DASHBOARD_TOKEN) {
    wsSendJson(ws, { type: "auth", ok: false, reason: "bad_token" });
    ws.close(1008, "bad_token");
    return;
  }

  state.dashboardClients.add(ws);
  setStatus("dashboard", "connected");

  // Send initial snapshot
  wsSendJson(ws, {
    type: "snapshot",
    openaiModel: OPENAI_MODEL,
    hasActiveCall: !!state.active,
    transcript: state.active?.transcript || "",
    suggestion: state.active?.suggestion || "",
    twilio: state.active ? "connected" : "closed",
    openai: state.active?.openaiWs?.readyState === WebSocket.OPEN ? "connected" : "closed",
  });

  ws.on("message", (buf) => {
    const msg = safeJsonParse(buf.toString("utf8"));
    if (!msg) return;

    if (msg.type === "ping") {
      wsSendJson(ws, { type: "pong", ts: nowIso() });
      return;
    }

    if (msg.type === "reset") {
      // Dashboard-requested reset (kills active call)
      closeActiveCall("dashboard_reset");
      resetPanels();
      return;
    }
  });

  ws.on("close", () => {
    state.dashboardClients.delete(ws);
    if (state.dashboardClients.size === 0) setStatus("dashboard", "closed");
  });

  ws.on("error", () => {
    state.dashboardClients.delete(ws);
  });

  // Keepalive ping
  const pingInterval = setInterval(() => {
    if (ws.readyState === WebSocket.OPEN) ws.ping();
    else clearInterval(pingInterval);
  }, 15000);
});

/* ------------------------------ Start ------------------------------ */

server.listen(PORT, () => {
  console.log(`BOOT_${APP_NAME}_FINAL_V1`);
  console.log(`PORT: ${PORT}`);
  console.log(`OPENAI_MODEL: ${OPENAI_MODEL}`);
  console.log(`Health: /health`);
  console.log(`Dashboard: /dashboard`);
  console.log(`Twilio WS: /stream`);
  console.log("HTTP listening on", PORT);
});

/* ------------------------------ HTML ------------------------------ */

const DASHBOARD_HTML = `<!doctype html>
<html>
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>Live Call Assist</title>
  <style>
    body { font-family: Arial, sans-serif; margin: 18px; }
    h1 { margin: 0 0 10px 0; }
    .row { display:flex; gap:16px; align-items:center; flex-wrap:wrap; }
    .pill { display:inline-block; padding:6px 10px; border-radius:999px; font-size:13px; border:1px solid #ccc; }
    .ok { background:#e7ffe7; border-color:#68c268; }
    .bad { background:#ffe7e7; border-color:#d06a6a; }
    .mono { font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, "Liberation Mono", "Courier New", monospace; }
    .grid { display:grid; grid-template-columns: 1fr 1fr; gap:16px; margin-top:12px; }
    textarea { width:100%; height:62vh; resize:vertical; }
    input { padding:6px 8px; min-width:280px; }
    button { padding:6px 10px; }
    .hint { color:#666; font-size:13px; margin-top:6px; }
  </style>
</head>
<body>
  <h1>Live Call Assist</h1>

  <div class="row">
    <div>
      <div>Dashboard WS token:</div>
      <input id="token" placeholder="paste token (must match server DASHBOARD_TOKEN)" />
      <button id="connectBtn">Connect</button>
      <button id="resetBtn">Reset Call</button>
      <div class="hint">If DASHBOARD_TOKEN is set on Render, you MUST paste the same value here.</div>
    </div>

    <div class="row">
      <span id="stDash" class="pill bad">dashboard: closed</span>
      <span id="stTwilio" class="pill bad">twilio: closed</span>
      <span id="stOpenAI" class="pill bad">openai: closed</span>
    </div>
  </div>

  <div class="hint" id="callInfo">No active call</div>

  <div class="grid">
    <div>
      <h3>Transcript (live)</h3>
      <textarea id="transcript" class="mono" readonly></textarea>
    </div>
    <div>
      <h3>Suggested Agent Response (live)</h3>
      <textarea id="suggestion" class="mono" readonly></textarea>
    </div>
  </div>

<script>
(() => {
  const stDash = document.getElementById("stDash");
  const stTwilio = document.getElementById("stTwilio");
  const stOpenAI = document.getElementById("stOpenAI");
  const transcript = document.getElementById("transcript");
  const suggestion = document.getElementById("suggestion");
  const tokenEl = document.getElementById("token");
  const callInfo = document.getElementById("callInfo");
  const connectBtn = document.getElementById("connectBtn");
  const resetBtn = document.getElementById("resetBtn");

  let ws = null;

  function setPill(el, ok, text) {
    el.classList.remove("ok","bad");
    el.classList.add(ok ? "ok" : "bad");
    el.textContent = text;
  }

  function connect() {
    if (ws && ws.readyState === WebSocket.OPEN) ws.close(1000, "reconnect");
    const proto = location.protocol === "https:" ? "wss" : "ws";
    const url = proto + "://" + location.host + "/dashboard-ws?token=" + encodeURIComponent(tokenEl.value || "");
    ws = new WebSocket(url);

    setPill(stDash, false, "dashboard: connecting...");

    ws.onopen = () => setPill(stDash, true, "dashboard: connected");
    ws.onclose = () => setPill(stDash, false, "dashboard: closed");
    ws.onerror = () => setPill(stDash, false, "dashboard: error");

    ws.onmessage = (ev) => {
      let msg = null;
      try { msg = JSON.parse(ev.data); } catch { return; }

      if (msg.type === "auth" && msg.ok === false) {
        setPill(stDash, false, "dashboard: bad token");
        return;
      }

      if (msg.type === "snapshot") {
        transcript.value = msg.transcript || "";
        suggestion.value = msg.suggestion || "";
        callInfo.textContent = msg.hasActiveCall ? "Active call" : "No active call";

        setPill(stTwilio, msg.twilio !== "closed", "twilio: " + (msg.twilio || "closed"));
        setPill(stOpenAI, msg.openai !== "closed", "openai: " + (msg.openai || "closed") + " (" + (msg.openaiModel || "") + ")");
        return;
      }

      if (msg.type === "status") {
        if (msg.part === "twilio") setPill(stTwilio, msg.value !== "closed" && msg.value !== "error", "twilio: " + msg.value);
        if (msg.part === "openai") setPill(stOpenAI, msg.value !== "closed" && msg.value !== "error", "openai: " + msg.value + " (" + (msg.model || "") + ")");
        if (msg.part === "dashboard") setPill(stDash, msg.value === "connected", "dashboard: " + msg.value);
        return;
      }

      if (msg.type === "reset_panels") {
        transcript.value = "";
        suggestion.value = "";
        return;
      }

      if (msg.type === "call_event") {
        if (msg.name === "call_start") callInfo.textContent = "Active call (id: " + (msg.callId || "") + ")";
        if (msg.name === "call_stop") callInfo.textContent = "No active call";
        return;
      }

      if (msg.type === "transcript_append") {
        transcript.value += (msg.text || "");
        transcript.scrollTop = transcript.scrollHeight;
        return;
      }

      if (msg.type === "suggestion_append") {
        suggestion.value += (msg.text || "");
        suggestion.scrollTop = suggestion.scrollHeight;
        return;
      }
    };
  }

  connectBtn.onclick = connect;

  resetBtn.onclick = () => {
    if (!ws || ws.readyState !== WebSocket.OPEN) return;
    ws.send(JSON.stringify({ type: "reset" }));
  };
})();
</script>
</body>
</html>`;
