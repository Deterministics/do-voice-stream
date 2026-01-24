/* server.js (ESM) — Render + Twilio Media Streams + OpenAI Realtime
   Fixes: input_audio_buffer_commit_empty by NEVER calling input_audio_buffer.commit.
   Strategy: server_vad + listen for speech_stopped -> response.create
*/

import http from "http";
import WebSocket, { WebSocketServer } from "ws";

/* =========================
   ENV
========================= */
const PORT = Number(process.env.PORT || 10000);

// If DASHBOARD_TOKEN is empty, dashboard WS auth is disabled (allowed).
const DASHBOARD_TOKEN = (process.env.DASHBOARD_TOKEN || "").trim();

const OPENAI_API_KEY = (process.env.OPENAI_API_KEY || "").trim();
const OPENAI_MODEL = (process.env.OPENAI_MODEL || "gpt-realtime-2025-08-25").trim();

// Twilio Media Streams default: audio/x-mulaw;rate=8000
const INPUT_AUDIO_FORMAT = "g711_ulaw";

// Minimal banner so you can confirm deploy version in logs
console.log("BOOT_BANNER=DO_VOICE_STREAM_FIX_COMMIT_EMPTY_V1");
console.log("PORT:", PORT);
console.log("OPENAI_MODEL:", OPENAI_MODEL);
console.log("Health: /health");
console.log("Dashboard: /dashboard");
console.log("Twilio WS: /stream");

/* =========================
   STATE
========================= */

// Dashboard WS clients
const dashboardClients = new Set();

// One active call (simple single-call server)
let activeCall = null; // { callSid, streamSid, startedAt }

// Twilio WS for the active call (optional)
let twilioWs = null;

// OpenAI WS for the active call
let openaiWs = null;

// Track if OpenAI thinks user is currently speaking (from server_vad events)
let openaiSpeaking = false;

// Track whether we’re currently streaming a response (for dashboard UX)
let responseStreaming = false;

/* =========================
   HELPERS
========================= */

function broadcast(obj) {
  const s = JSON.stringify(obj);
  for (const ws of dashboardClients) {
    if (ws.readyState === WebSocket.OPEN) ws.send(s);
  }
}

function safeClose(ws, code = 1000, reason = "closing") {
  try {
    ws.close(code, reason);
  } catch {}
}

function wsIsOpen(ws) {
  return ws && ws.readyState === WebSocket.OPEN;
}

function requireDashboardToken(urlObj) {
  // If no token set in env, allow without auth (avoids “dashboard says closed” confusion)
  if (!DASHBOARD_TOKEN) return true;
  const token = (urlObj.searchParams.get("token") || "").trim();
  return token && token === DASHBOARD_TOKEN;
}

/* =========================
   OPENAI REALTIME
========================= */

function connectOpenAIRealtime() {
  if (!OPENAI_API_KEY) {
    console.error("[OpenAI] OPENAI_API_KEY missing");
    broadcast({ type: "openai_status", status: "missing_key" });
    return null;
  }

  const url = `wss://api.openai.com/v1/realtime?model=${encodeURIComponent(OPENAI_MODEL)}`;

  const ws = new WebSocket(url, {
    headers: {
      Authorization: `Bearer ${OPENAI_API_KEY}`,
      "OpenAI-Beta": "realtime=v1",
    },
  });

  ws.on("open", () => {
    console.log("[OpenAI] connected");
    broadcast({ type: "openai_status", status: "connected", model: OPENAI_MODEL });

    openaiSpeaking = false;
    responseStreaming = false;

    // IMPORTANT:
    // - server_vad means OpenAI detects speech boundaries.
    // - We DO NOT commit the audio buffer (fixes commit_empty).
    // - We trigger response.create when OpenAI emits speech_stopped.
    ws.send(
      JSON.stringify({
        type: "session.update",
        session: {
          input_audio_format: INPUT_AUDIO_FORMAT,
          modalities: ["text"],
          turn_detection: {
            type: "server_vad",
            // (Optional tuning — safe defaults)
            // threshold: 0.5,
            // prefix_padding_ms: 300,
            // silence_duration_ms: 500
          },
          input_audio_transcription: {
            model: "gpt-4o-mini-transcribe",
          },
          instructions:
            "You are a realtime call co-pilot for a sales/service agent. " +
            "Output short, direct suggested responses the agent can read. " +
            "Keep it concise. Ask ONE clarifying question only when necessary.",
        },
      })
    );
  });

  ws.on("message", (data) => {
    let msg;
    try {
      msg = JSON.parse(data.toString("utf8"));
    } catch {
      console.warn("[OpenAI] non-JSON message:", data.toString("utf8").slice(0, 200));
      return;
    }

    // Surface full error payloads (your logs showed this is critical)
    if (msg.type === "error") {
      console.error("[OpenAI] error event:", msg);
      broadcast({ type: "openai_error", payload: msg });
      return;
    }

    // Server-VAD speech boundary events (these are what we drive off)
    // When speech stops, we request a response.
    if (msg.type === "input_audio_buffer.speech_started") {
      openaiSpeaking = true;
      broadcast({ type: "vad", state: "speech_started" });
      return;
    }

    if (msg.type === "input_audio_buffer.speech_stopped") {
      openaiSpeaking = false;
      broadcast({ type: "vad", state: "speech_stopped" });

      // Ask the model to produce text output for the agent.
      // NOTE: No commit. OpenAI already knows the turn ended from server_vad.
      if (wsIsOpen(ws)) {
        responseStreaming = true;
        broadcast({ type: "agent_begin" });

        ws.send(
          JSON.stringify({
            type: "response.create",
            response: {
              modalities: ["text"],
              // Keep responses tight and readable on calls
              // (If the model ignores, still fine)
              instructions:
                "Write the next best agent reply in 1–4 sentences. " +
                "If needed, add a single clarifying question at the end.",
            },
          })
        );
      }
      return;
    }

    // Transcript event
    if (msg.type === "conversation.item.input_audio_transcription.completed") {
      const text = msg?.transcription?.text || "";
      if (text) broadcast({ type: "transcript", text });
      return;
    }

    // Agent response streaming
    if (msg.type === "response.text.delta") {
      const delta = msg?.delta || "";
      if (delta) broadcast({ type: "agent_delta", text: delta });
      return;
    }

    if (msg.type === "response.completed") {
      responseStreaming = false;
      broadcast({ type: "agent_done" });
      return;
    }

    // Useful lifecycle logs (keep minimal)
    if (msg.type === "session.created" || msg.type === "session.updated") {
      console.log("[OpenAI]", msg.type);
      return;
    }
  });

  ws.on("close", (code, reason) => {
    const r = Buffer.isBuffer(reason) ? reason.toString("utf8") : String(reason || "");
    console.warn(`[OpenAI] closed code=${code} reason=${r}`);
    broadcast({ type: "openai_status", status: "closed", code, reason: r });

    // Don’t kill the server — just mark state.
    openaiWs = null;
    openaiSpeaking = false;
    responseStreaming = false;
  });

  ws.on("error", (err) => {
    console.error("[OpenAI] ws error:", err?.message || err);
    broadcast({ type: "openai_status", status: "ws_error", message: String(err?.message || err) });
  });

  // Keepalive ping
  const pingTimer = setInterval(() => {
    if (!wsIsOpen(ws)) return;
    try {
      ws.ping();
    } catch {}
  }, 15000);

  ws.on("close", () => clearInterval(pingTimer));
  ws.on("error", () => clearInterval(pingTimer));

  return ws;
}

/* =========================
   HTTP SERVER + ROUTES
========================= */

const server = http.createServer((req, res) => {
  const url = new URL(req.url, `http://${req.headers.host}`);

  if (url.pathname === "/" || url.pathname === "/health") {
    res.writeHead(200, { "content-type": "application/json" });
    res.end(
      JSON.stringify({
        ok: true,
        activeCall,
        openai: wsIsOpen(openaiWs) ? "connected" : "disconnected",
        speaking: openaiSpeaking,
        responding: responseStreaming,
      })
    );
    return;
  }

  if (url.pathname === "/dashboard" || url.pathname === "/dashboard/") {
    res.writeHead(200, { "content-type": "text/html; charset=utf-8" });
    res.end(getDashboardHtml());
    return;
  }

  // Optional: TwiML helper endpoint
  if (url.pathname === "/twiml") {
    const host = url.host;
    const streamUrl = `wss://${host}/stream`;
    res.writeHead(200, { "content-type": "text/xml" });
    res.end(`<?xml version="1.0" encoding="UTF-8"?>
<Response>
  <Connect>
    <Stream url="${streamUrl}" />
  </Connect>
</Response>`);
    return;
  }

  res.writeHead(404, { "content-type": "text/plain" });
  res.end("not found\n");
});

/* =========================
   WEBSOCKET SERVERS
========================= */

const wssDashboard = new WebSocketServer({ noServer: true });
const wssTwilio = new WebSocketServer({ noServer: true });

server.on("upgrade", (req, socket, head) => {
  const url = new URL(req.url, `http://${req.headers.host}`);

  if (url.pathname === "/dashboard/ws") {
    if (!requireDashboardToken(url)) {
      socket.write("HTTP/1.1 401 Unauthorized\r\n\r\n");
      socket.destroy();
      return;
    }
    wssDashboard.handleUpgrade(req, socket, head, (ws) => {
      wssDashboard.emit("connection", ws, req);
    });
    return;
  }

  if (url.pathname === "/stream") {
    wssTwilio.handleUpgrade(req, socket, head, (ws) => {
      wssTwilio.emit("connection", ws, req);
    });
    return;
  }

  socket.write("HTTP/1.1 404 Not Found\r\n\r\n");
  socket.destroy();
});

/* =========================
   DASHBOARD WS HANDLER
========================= */

wssDashboard.on("connection", (ws) => {
  dashboardClients.add(ws);

  // Send initial snapshot
  ws.send(
    JSON.stringify({
      type: "snapshot",
      activeCall,
      openai: wsIsOpen(openaiWs) ? { status: "connected", model: OPENAI_MODEL } : { status: "disconnected", model: OPENAI_MODEL },
      speaking: openaiSpeaking,
      responding: responseStreaming,
      token_required: Boolean(DASHBOARD_TOKEN),
    })
  );

  ws.on("close", () => dashboardClients.delete(ws));
  ws.on("error", () => dashboardClients.delete(ws));
});

/* =========================
   TWILIO WS HANDLER
========================= */

wssTwilio.on("connection", (ws) => {
  console.log("[Twilio] stream connected");
  twilioWs = ws;

  // Ensure OpenAI is up as soon as Twilio connects
  if (!wsIsOpen(openaiWs)) {
    openaiWs = connectOpenAIRealtime();
  }

  ws.on("message", (data) => {
    let msg;
    try {
      msg = JSON.parse(data.toString("utf8"));
    } catch {
      return;
    }

    if (msg.event === "start") {
      const callSid = msg?.start?.callSid || null;
      const streamSid = msg?.start?.streamSid || null;

      activeCall = { callSid, streamSid, startedAt: new Date().toISOString() };
      console.log("[Twilio] start", activeCall);

      broadcast({ type: "call_start", activeCall });

      // Reconnect OpenAI cleanly per call start (prevents stale state)
      if (openaiWs) safeClose(openaiWs, 1000, "new_call");
      openaiWs = connectOpenAIRealtime();
      return;
    }

    if (msg.event === "media") {
      const b64 = msg?.media?.payload;
      if (!b64) return;

      // Forward audio to OpenAI
      if (wsIsOpen(openaiWs)) {
        openaiWs.send(
          JSON.stringify({
            type: "input_audio_buffer.append",
            audio: b64,
          })
        );
      } else {
        // If OpenAI dropped, try to recover once
        broadcast({ type: "openai_status", status: "reconnecting" });
        openaiWs = connectOpenAIRealtime();
      }
      return;
    }

    if (msg.event === "stop") {
      console.log("[Twilio] stop");
      broadcast({ type: "call_stop", activeCall });

      activeCall = null;

      // Close OpenAI session after call ends
      if (openaiWs) safeClose(openaiWs, 1000, "call_end");
      openaiWs = null;

      broadcast({ type: "call_state", activeCall });
      return;
    }
  });

  ws.on("close", () => {
    console.log("[Twilio] stream closed");
    twilioWs = null;

    // Do NOT kill OpenAI immediately; but if no call, close it.
    if (!activeCall && openaiWs) {
      safeClose(openaiWs, 1000, "twilio_closed_no_call");
      openaiWs = null;
    }

    broadcast({ type: "twilio_status", status: "closed" });
  });

  ws.on("error", (err) => {
    console.error("[Twilio] ws error:", err?.message || err);
    broadcast({ type: "twilio_status", status: "error", message: String(err?.message || err) });
  });
});

/* =========================
   DASHBOARD HTML
========================= */

function getDashboardHtml() {
  return `<!doctype html>
<html>
<head>
  <meta charset="utf-8" />
  <title>Live Call Assist</title>
  <style>
    body { font-family: Arial, sans-serif; padding: 18px; }
    .top { display:flex; align-items:center; justify-content:space-between; gap:12px; }
    .pill { display:inline-block; padding:6px 10px; border-radius:999px; background:#eee; font-weight:700; }
    .row { display:flex; gap:16px; margin-top:14px; }
    .col { flex:1; }
    textarea { width:100%; height:72vh; font-size:14px; }
    .meta { margin-top:10px; color:#444; font-size:12px; }
    .btn { padding:8px 12px; cursor:pointer; }
    input { padding:8px; width:320px; }
  </style>
</head>
<body>
  <div class="top">
    <h2 style="margin:0;">Live Call Assist</h2>
    <div>
      <span class="pill" id="dashPill">dashboard: disconnected</span>
      <span class="pill" id="twilioPill">twilio: unknown</span>
      <span class="pill" id="openaiPill">openai: unknown</span>
    </div>
  </div>

  <div class="meta">
    <div>
      Dashboard WS token:
      <input id="token" placeholder="${DASHBOARD_TOKEN ? "enter token" : "not required"}" />
      <button class="btn" id="btn">Connect</button>
    </div>
    <div id="callMeta"></div>
    <div id="errMeta" style="color:#b00020; font-weight:700;"></div>
  </div>

  <div class="row">
    <div class="col">
      <h3>Transcript (live)</h3>
      <textarea id="transcript" readonly></textarea>
    </div>
    <div class="col">
      <h3>Suggested Agent Response (live)</h3>
      <textarea id="agent" readonly></textarea>
    </div>
  </div>

<script>
  const dashPill = document.getElementById("dashPill");
  const twilioPill = document.getElementById("twilioPill");
  const openaiPill = document.getElementById("openaiPill");
  const callMeta = document.getElementById("callMeta");
  const errMeta = document.getElementById("errMeta");

  const tokenEl = document.getElementById("token");
  const btn = document.getElementById("btn");

  const transcriptEl = document.getElementById("transcript");
  const agentEl = document.getElementById("agent");

  let ws;

  function setPill(el, text) { el.textContent = text; }

  function wsUrl(token) {
    const proto = location.protocol === "https:" ? "wss:" : "ws:";
    const t = token ? ("?token=" + encodeURIComponent(token)) : "";
    return proto + "//" + location.host + "/dashboard/ws" + t;
  }

  function connect() {
    errMeta.textContent = "";
    if (ws && (ws.readyState === WebSocket.OPEN || ws.readyState === WebSocket.CONNECTING)) {
      try { ws.close(); } catch {}
    }

    const token = tokenEl.value.trim();
    ws = new WebSocket(wsUrl(token));

    ws.onopen = () => setPill(dashPill, "dashboard: connected");
    ws.onclose = () => setPill(dashPill, "dashboard: disconnected");
    ws.onerror = () => setPill(dashPill, "dashboard: error");

    ws.onmessage = (ev) => {
      let msg;
      try { msg = JSON.parse(ev.data); } catch { return; }

      if (msg.type === "snapshot") {
        setPill(openaiPill, "openai: " + msg.openai.status + (msg.openai.model ? (" ("+msg.openai.model+")") : ""));
        setPill(twilioPill, "twilio: " + (msg.activeCall ? "call_active" : "idle"));
        callMeta.textContent = msg.activeCall ? ("CallSid: " + msg.activeCall.callSid + " | StreamSid: " + msg.activeCall.streamSid) : "No active call";
        return;
      }

      if (msg.type === "call_start") {
        setPill(twilioPill, "twilio: call_active");
        callMeta.textContent = "CallSid: " + msg.activeCall.callSid + " | StreamSid: " + msg.activeCall.streamSid;
        transcriptEl.value += (transcriptEl.value ? "\\n" : "") + "--- call start ---";
        agentEl.value += (agentEl.value ? "\\n" : "") + "--- call start ---\\n";
        return;
      }

      if (msg.type === "call_stop") {
        setPill(twilioPill, "twilio: idle");
        callMeta.textContent = "No active call";
        transcriptEl.value += "\\n--- call stop ---\\n";
        agentEl.value += "\\n--- call stop ---\\n\\n";
        return;
      }

      if (msg.type === "twilio_status") {
        setPill(twilioPill, "twilio: " + msg.status);
        return;
      }

      if (msg.type === "openai_status") {
        setPill(openaiPill, "openai: " + msg.status + (msg.model ? (" ("+msg.model+")") : ""));
        return;
      }

      if (msg.type === "openai_error") {
        errMeta.textContent = "OpenAI ERROR: " + JSON.stringify(msg.payload);
        return;
      }

      if (msg.type === "vad") {
        // optional debug — keep quiet
        return;
      }

      if (msg.type === "transcript") {
        transcriptEl.value += (transcriptEl.value ? "\\n" : "") + msg.text;
        transcriptEl.scrollTop = transcriptEl.scrollHeight;
        return;
      }

      if (msg.type === "agent_begin") {
        agentEl.value += (agentEl.value.endsWith("\\n") ? "" : "\\n");
        return;
      }

      if (msg.type === "agent_delta") {
        agentEl.value += msg.text;
        agentEl.scrollTop = agentEl.scrollHeight;
        return;
      }

      if (msg.type === "agent_done") {
        agentEl.value += "\\n\\n";
        agentEl.scrollTop = agentEl.scrollHeight;
        return;
      }
    };
  }

  btn.onclick = connect;

  // Auto-connect if token not required
  ${DASHBOARD_TOKEN ? "" : "connect();"}
</script>
</body>
</html>`;
}

/* =========================
   START
========================= */

server.listen(PORT, () => {
  console.log("HTTP listening on", PORT);
});
