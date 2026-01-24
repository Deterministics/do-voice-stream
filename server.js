/**
 * server.js — DO Voice Stream (Twilio Media Streams -> OpenAI Realtime -> Live Dashboard)
 *
 * Fixes:
 * - Removes ALL manual input_audio_buffer.commit calls (they were causing commit_empty + disconnects).
 * - Uses server_vad + triggers response.create on speech_stopped (reliable turn-taking).
 * - Accepts dashboard WS WITHOUT auth if DASHBOARD_TOKEN is not set (so it won’t instantly close).
 * - Handles BOTH response.text.delta and response.output_text.delta event types.
 * - Hardens reconnection/close handling so one side dropping doesn’t cascade-chaos the whole tool.
 *
 * Required env:
 * - OPENAI_API_KEY
 *
 * Optional env:
 * - OPENAI_MODEL (default: gpt-realtime-2025-08-25)
 * - DASHBOARD_TOKEN (if set, dashboard WS requires it; if not set, no auth required)
 * - PORT (Render provides this)
 */

import http from "http";
import { WebSocketServer, WebSocket } from "ws";

const PORT = Number(process.env.PORT || 10000);
const OPENAI_API_KEY = (process.env.OPENAI_API_KEY || "").trim();
const OPENAI_MODEL = (process.env.OPENAI_MODEL || "gpt-realtime-2025-08-25").trim();
const DASHBOARD_TOKEN = (process.env.DASHBOARD_TOKEN || "").trim();

if (!OPENAI_API_KEY) {
  console.error("FATAL: OPENAI_API_KEY is missing.");
  process.exit(1);
}

// -----------------------
// Minimal HTML dashboard (served at /dashboard)
// -----------------------
const DASHBOARD_HTML = `<!doctype html>
<html>
<head>
  <meta charset="utf-8" />
  <title>Live Call Assist</title>
  <style>
    body { font-family: Arial, sans-serif; margin: 24px; }
    .row { display:flex; gap:16px; }
    .col { flex:1; }
    textarea { width: 100%; height: 70vh; font-family: ui-monospace, SFMono-Regular, Menlo, monospace; }
    .badges { display:flex; gap:10px; align-items:center; margin: 12px 0 18px; flex-wrap: wrap; }
    .badge { padding: 6px 10px; border-radius: 999px; background:#eee; }
    .ok { background:#d8ffd8; }
    .no { background:#ffd8d8; }
    .topline { display:flex; gap:12px; align-items:center; flex-wrap:wrap; }
    input { padding: 6px 10px; width: 280px; }
    button { padding: 6px 10px; cursor:pointer; }
    .hint { color:#666; font-size: 12px; margin-top: 6px; }
  </style>
</head>
<body>
  <h1>Live Call Assist</h1>

  <div class="topline">
    <label>Dashboard WS token:</label>
    <input id="token" placeholder="${DASHBOARD_TOKEN ? "paste DASHBOARD_TOKEN" : "any-string-you-want"}" value="${DASHBOARD_TOKEN ? "" : "any-string-you-want"}" />
    <button id="connect">Connect</button>
  </div>
  <div class="hint">
    ${DASHBOARD_TOKEN
      ? "DASHBOARD_TOKEN is set on the server — you MUST paste the same token here."
      : "DASHBOARD_TOKEN is NOT set — dashboard connects without auth."}
  </div>

  <div class="badges">
    <div id="bDash" class="badge no">dashboard: closed</div>
    <div id="bTwilio" class="badge no">twilio: closed</div>
    <div id="bOpenAI" class="badge no">openai: closed (${OPENAI_MODEL})</div>
  </div>

  <div style="margin-bottom:10px" id="callState">No active call</div>

  <div class="row">
    <div class="col">
      <h3>Transcript (live)</h3>
      <textarea id="t"></textarea>
    </div>
    <div class="col">
      <h3>Suggested Agent Response (live)</h3>
      <textarea id="a"></textarea>
    </div>
  </div>

<script>
(() => {
  const bDash = document.getElementById('bDash');
  const bTwilio = document.getElementById('bTwilio');
  const bOpenAI = document.getElementById('bOpenAI');
  const callState = document.getElementById('callState');
  const t = document.getElementById('t');
  const a = document.getElementById('a');

  let ws;

  function setBadge(el, ok, text) {
    el.classList.remove('ok','no');
    el.classList.add(ok ? 'ok' : 'no');
    el.textContent = text;
  }

  function connect() {
    if (ws && (ws.readyState === 0 || ws.readyState === 1)) ws.close();

    const token = document.getElementById('token').value.trim();
    const url = new URL(location.origin.replace('http','ws') + "/dashboard/ws");
    if (token) url.searchParams.set("token", token);

    ws = new WebSocket(url.toString());

    ws.onopen = () => setBadge(bDash, true, "dashboard: connected");
    ws.onclose = () => setBadge(bDash, false, "dashboard: closed");
    ws.onerror = () => setBadge(bDash, false, "dashboard: error");

    ws.onmessage = (ev) => {
      let msg;
      try { msg = JSON.parse(ev.data); } catch { return; }

      if (msg.type === "status") {
        setBadge(bTwilio, !!msg.twilio, "twilio: " + (msg.twilio ? "connected" : "closed"));
        setBadge(bOpenAI, !!msg.openai, "openai: " + (msg.openai ? "connected" : "closed") + " (${OPENAI_MODEL})");
        callState.textContent = msg.call || "No active call";
        return;
      }

      if (msg.type === "call_start") {
        t.value += "\\n--- call start ---\\n";
        a.value += "\\n--- call start ---\\n";
        return;
      }

      if (msg.type === "call_stop") {
        t.value += "\\n--- call stop ---\\n";
        a.value += "\\n--- call stop ---\\n";
        return;
      }

      if (msg.type === "transcript") {
        t.value += msg.text + "\\n";
        t.scrollTop = t.scrollHeight;
        return;
      }

      if (msg.type === "agent_delta") {
        a.value += msg.text;
        a.scrollTop = a.scrollHeight;
        return;
      }

      if (msg.type === "agent_done") {
        a.value += "\\n";
        a.scrollTop = a.scrollHeight;
        return;
      }

      if (msg.type === "openai_error") {
        t.value += "\\n[openai_error] " + (msg?.payload?.error?.message || "unknown") + "\\n";
        t.scrollTop = t.scrollHeight;
        return;
      }
    };
  }

  document.getElementById('connect').onclick = connect;
})();
</script>
</body>
</html>`;

// -----------------------
// HTTP server
// -----------------------
const server = http.createServer((req, res) => {
  const url = new URL(req.url, `http://${req.headers.host}`);

  if (url.pathname === "/health") {
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify({ ok: true }));
    return;
  }

  if (url.pathname === "/dashboard") {
    res.writeHead(200, { "content-type": "text/html; charset=utf-8" });
    res.end(DASHBOARD_HTML);
    return;
  }

  res.writeHead(200, { "content-type": "text/plain; charset=utf-8" });
  res.end(
    [
      "do-voice-stream is running",
      "",
      "Routes:",
      "  GET  /health",
      "  GET  /dashboard",
      "  WS   /dashboard/ws",
      "  WS   /stream   (Twilio Media Stream)",
    ].join("\n")
  );
});

// -----------------------
// WebSocket servers (noServer mode; we route upgrades manually)
// -----------------------
const wssDashboard = new WebSocketServer({ noServer: true });
const wssTwilio = new WebSocketServer({ noServer: true });

// -----------------------
// Global state (single active call at a time)
// -----------------------
let openaiWs = null;
let twilioWs = null;
let streamSid = null;
let callSid = null;

const dashboards = new Set();

// For response turn-taking guard (prevents duplicate response.create calls)
let lastSpeechStopAt = 0;

// -----------------------
// Helpers
// -----------------------
function safeJsonSend(ws, obj) {
  if (!ws || ws.readyState !== WebSocket.OPEN) return;
  ws.send(JSON.stringify(obj));
}

function broadcast(obj) {
  const msg = JSON.stringify(obj);
  for (const ws of dashboards) {
    if (ws.readyState === WebSocket.OPEN) ws.send(msg);
  }
}

function broadcastStatus() {
  broadcast({
    type: "status",
    twilio: !!(twilioWs && twilioWs.readyState === WebSocket.OPEN),
    openai: !!(openaiWs && openaiWs.readyState === WebSocket.OPEN),
    call: callSid ? `Active call: ${callSid} (stream: ${streamSid || "?"})` : "No active call",
  });
}

function closeOpenAI() {
  if (openaiWs) {
    try { openaiWs.close(); } catch {}
  }
  openaiWs = null;
  broadcastStatus();
}

function closeTwilio() {
  if (twilioWs) {
    try { twilioWs.close(); } catch {}
  }
  twilioWs = null;
  broadcastStatus();
}

function nowMs() {
  return Date.now();
}

// -----------------------
// OpenAI Realtime connection
// -----------------------
function connectOpenAIRealtime() {
  if (openaiWs && (openaiWs.readyState === WebSocket.OPEN || openaiWs.readyState === WebSocket.CONNECTING)) {
    return openaiWs;
  }

  const url = `wss://api.openai.com/v1/realtime?model=${encodeURIComponent(OPENAI_MODEL)}`;
  const ws = new WebSocket(url, {
    headers: {
      Authorization: `Bearer ${OPENAI_API_KEY}`,
      "OpenAI-Beta": "realtime=v1",
    },
  });

  openaiWs = ws;

  ws.on("open", () => {
    console.log("[OpenAI] connected");

    // Server-VAD does turn detection; DO NOT manually commit.
    safeJsonSend(ws, {
      type: "session.update",
      session: {
        // audio in from Twilio
        input_audio_format: "g711_ulaw",
        input_audio_transcription: { model: "whisper-1" },

        // output
        modalities: ["text"],

        // server-side turn detection
        turn_detection: {
          type: "server_vad",
          threshold: 0.5,
          prefix_padding_ms: 250,
          silence_duration_ms: 600,
        },

        // You can tighten this later; keep it stable for now.
        instructions:
          "You are a live call assistant. Produce short, direct agent suggestions. Ask one clarifying question when needed. Keep it actionable.",
      },
    });

    broadcastStatus();
  });

  ws.on("message", (data) => {
    let msg;
    try {
      msg = JSON.parse(data.toString("utf8"));
    } catch {
      console.warn("[OpenAI] non-JSON:", data.toString("utf8").slice(0, 200));
      return;
    }

    if (msg.type === "error") {
      console.error("[OpenAI] error:", msg);
      broadcast({ type: "openai_error", payload: msg });
      // Don’t instantly nuke everything; let Twilio keep streaming, but OpenAI may close itself.
      return;
    }

    // --- Transcription ---
    if (msg.type === "conversation.item.input_audio_transcription.completed") {
      const text = msg?.transcription?.text || "";
      if (text) broadcast({ type: "transcript", text });
      return;
    }

    // --- Turn events (server_vad) ---
    if (msg.type === "input_audio_buffer.speech_started") {
      // optional: could broadcast a marker
      return;
    }

    if (msg.type === "input_audio_buffer.speech_stopped") {
      // Trigger the model response AFTER user stops talking.
      // Debounce to avoid multiple response.create calls for the same stop.
      const t = nowMs();
      if (t - lastSpeechStopAt > 350) {
        lastSpeechStopAt = t;

        safeJsonSend(ws, {
          type: "response.create",
          response: {
            modalities: ["text"],
            // Keep it short to reduce latency
            max_output_tokens: 220,
          },
        });
      }
      return;
    }

    // --- Agent response streaming (support both event names) ---
    if (msg.type === "response.text.delta") {
      const delta = msg?.delta || "";
      if (delta) broadcast({ type: "agent_delta", text: delta });
      return;
    }

    if (msg.type === "response.output_text.delta") {
      const delta = msg?.delta || "";
      if (delta) broadcast({ type: "agent_delta", text: delta });
      return;
    }

    if (msg.type === "response.completed" || msg.type === "response.done") {
      broadcast({ type: "agent_done" });
      return;
    }

    // Lifecycle noise (optional)
    if (msg.type === "session.created" || msg.type === "session.updated") return;
  });

  ws.on("close", (code, reason) => {
    console.warn("[OpenAI] closed", code, reason?.toString?.() || "");
    openaiWs = null;
    broadcastStatus();
  });

  ws.on("error", (err) => {
    console.error("[OpenAI] ws error:", err?.message || err);
    // Close to force clean reconnect next time
    try { ws.close(); } catch {}
  });

  return ws;
}

// -----------------------
// Dashboard WS connections
// -----------------------
wssDashboard.on("connection", (ws) => {
  dashboards.add(ws);
  broadcastStatus();

  ws.on("close", () => {
    dashboards.delete(ws);
  });

  ws.on("error", () => {
    dashboards.delete(ws);
  });

  // immediate status push
  safeJsonSend(ws, {
    type: "status",
    twilio: !!(twilioWs && twilioWs.readyState === WebSocket.OPEN),
    openai: !!(openaiWs && openaiWs.readyState === WebSocket.OPEN),
    call: callSid ? `Active call: ${callSid} (stream: ${streamSid || "?"})` : "No active call",
  });
});

// -----------------------
// Twilio Media Stream WS (/stream)
// -----------------------
wssTwilio.on("connection", (ws) => {
  console.log("[Twilio] stream connected");
  twilioWs = ws;
  broadcastStatus();

  // Ensure OpenAI is up when Twilio connects
  connectOpenAIRealtime();

  ws.on("message", (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString("utf8"));
    } catch {
      return;
    }

    if (msg.event === "start") {
      streamSid = msg?.start?.streamSid || null;
      callSid = msg?.start?.callSid || null;

      console.log("[Twilio] start", { streamSid, callSid });
      broadcast({ type: "call_start", streamSid, callSid });
      broadcastStatus();

      // fresh debounce baseline
      lastSpeechStopAt = 0;

      // Make sure OpenAI is connected (again)
      connectOpenAIRealtime();
      return;
    }

    if (msg.event === "media") {
      const payloadB64 = msg?.media?.payload;
      if (!payloadB64) return;

      // Forward audio to OpenAI
      if (openaiWs && openaiWs.readyState === WebSocket.OPEN) {
        safeJsonSend(openaiWs, {
          type: "input_audio_buffer.append",
          audio: payloadB64,
        });
      }
      return;
    }

    if (msg.event === "stop") {
      console.log("[Twilio] stop");
      broadcast({ type: "call_stop" });
      streamSid = null;
      callSid = null;
      broadcastStatus();

      // Close OpenAI for cleanliness (optional; comment out if you want it persistent)
      closeOpenAI();
      return;
    }
  });

  ws.on("close", () => {
    console.log("[Twilio] stream closed");
    twilioWs = null;
    broadcast({ type: "call_stop" });
    streamSid = null;
    callSid = null;
    broadcastStatus();

    // Close OpenAI too (prevents zombie sessions)
    closeOpenAI();
  });

  ws.on("error", (err) => {
    console.error("[Twilio] ws error:", err?.message || err);
  });
});

// -----------------------
// Upgrade routing
// -----------------------
server.on("upgrade", (req, socket, head) => {
  const url = new URL(req.url, `http://${req.headers.host}`);

  // Dashboard WS: /dashboard/ws?token=...
  if (url.pathname === "/dashboard/ws") {
    const token = (url.searchParams.get("token") || "").trim();

    // If DASHBOARD_TOKEN is set, enforce it. If not set, allow all.
    if (DASHBOARD_TOKEN) {
      if (!token || token !== DASHBOARD_TOKEN) {
        socket.write("HTTP/1.1 401 Unauthorized\r\n\r\n");
        socket.destroy();
        return;
      }
    }

    wssDashboard.handleUpgrade(req, socket, head, (ws) => {
      wssDashboard.emit("connection", ws, req);
    });
    return;
  }

  // Twilio Media Stream WS: /stream
  if (url.pathname === "/stream") {
    wssTwilio.handleUpgrade(req, socket, head, (ws) => {
      wssTwilio.emit("connection", ws, req);
    });
    return;
  }

  socket.write("HTTP/1.1 404 Not Found\r\n\r\n");
  socket.destroy();
});

// -----------------------
// Boot
// -----------------------
server.listen(PORT, () => {
  console.log("BOOT_BANNER_DO_VOICE_STREAM_FINAL_V1");
  console.log("PORT:", PORT);
  console.log("OPENAI_MODEL:", OPENAI_MODEL);
  console.log("Health: /health");
  console.log("Dashboard: /dashboard");
  console.log("Twilio WS: /stream");
  if (!DASHBOARD_TOKEN) {
    console.log("WARN: DASHBOARD_TOKEN not set (dashboard auth disabled).");
  }
  console.log("HTTP listening on", PORT);
});
