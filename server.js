/* eslint-disable no-console */
const http = require("http");
const fs = require("fs");
const path = require("path");
const WebSocket = require("ws");

const PORT = process.env.PORT || 10000;

const DASHBOARD_TOKEN = (process.env.DASHBOARD_TOKEN || "").trim();
const OPENAI_API_KEY = (process.env.OPENAI_API_KEY || "").trim();
const OPENAI_MODEL = (process.env.OPENAI_MODEL || "gpt-4o-mini-realtime-preview").trim();

// Twilio Media Streams default: audio/x-mulaw;rate=8000 (G.711 μ-law)
const INPUT_AUDIO_FORMAT = "g711_ulaw";

// ---- Minimal “boot banner” so we can prove deploy mismatch instantly ----
console.log("BOOT_BANNER=DO_VOICE_STREAM__2026_01_24__VAD_COMMIT_FIX__A");

// ---- Simple in-memory client sets ----
const dashboardClients = new Set();

// ---- Helper: broadcast to dashboard clients ----
function broadcastToDashboards(obj) {
  const msg = JSON.stringify(obj);
  for (const ws of dashboardClients) {
    if (ws.readyState === WebSocket.OPEN) {
      ws.send(msg);
    }
  }
}

// ---- OpenAI logging ----
function logOpenAIError(err) {
  console.error("[OpenAI] WS error:", err?.message || err);
  broadcastToDashboards({
    type: "openai_status",
    status: "ws_error",
    message: String(err?.message || err),
  });
}

function logOpenAIClose(code, reason) {
  const r = reason ? reason.toString() : "";
  console.warn(`[OpenAI] WS closed. code=${code} reason=${r}`);
  broadcastToDashboards({
    type: "openai_status",
    status: "ws_closed",
    code,
    reason: r,
  });
}

function safeClose(ws) {
  try {
    if (!ws) return;
    if (ws.readyState === WebSocket.OPEN || ws.readyState === WebSocket.CONNECTING) {
      ws.close();
    }
  } catch {}
}

// ---------- HTTP ROUTES (dashboard + health) ----------
const server = http.createServer((req, res) => {
  const url = new URL(req.url, `http://${req.headers.host}`);

  // Health
  if (url.pathname === "/health") {
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify({ ok: true }));
    return;
  }

  // Dashboard UI
  if (url.pathname === "/dashboard" || url.pathname === "/dashboard/") {
    const html = `
<!doctype html>
<html>
<head>
  <meta charset="utf-8" />
  <title>Live Call Assist</title>
  <style>
    body { font-family: Arial, sans-serif; margin: 20px; }
    h1 { margin-top: 0; }
    .row { display: flex; gap: 20px; }
    .col { flex: 1; }
    textarea { width: 100%; height: 65vh; }
    .status { padding: 6px 10px; border-radius: 6px; background: #eee; display: inline-block; }
    .small { color: #666; font-size: 12px; }
    input { padding: 6px; width: 260px; }
    button { padding: 6px 10px; }
  </style>
</head>
<body>
  <h1>Live Call Assist <span id="wsStatus" class="status">disconnected</span></h1>
  <div>
    <input id="token" placeholder="any-string-you-want" />
    <button id="btn">Connect</button>
    <div class="small">This connects your browser to the dashboard feed. Twilio connects separately.</div>
    <div class="small" id="openaiStatus">OpenAI: unknown</div>
  </div>

  <div class="row" style="margin-top: 14px;">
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
let ws;

function setWsStatus(s) {
  document.getElementById("wsStatus").textContent = s;
}
function setOpenAIStatus(s) {
  document.getElementById("openaiStatus").textContent = "OpenAI: " + s;
}

document.getElementById("btn").onclick = () => {
  const token = document.getElementById("token").value.trim();
  if (!token) return alert("Enter token");
  const proto = location.protocol === "https:" ? "wss:" : "ws:";
  const wsUrl = proto + "//" + location.host + "/dashboard/ws?token=" + encodeURIComponent(token);

  ws = new WebSocket(wsUrl);

  ws.onopen = () => { setWsStatus("connected"); };
  ws.onclose = () => { setWsStatus("disconnected"); };
  ws.onerror = () => { setWsStatus("error"); };

  ws.onmessage = (ev) => {
    let msg;
    try { msg = JSON.parse(ev.data); } catch { return; }

    if (msg.type === "openai_status") {
      setOpenAIStatus(msg.status + (msg.code ? (" code=" + msg.code) : ""));
    }

    if (msg.type === "call_start") {
      document.getElementById("transcript").value += "\\n--- call start ---\\n";
      document.getElementById("agent").value += "\\n--- call start ---\\n";
    }
    if (msg.type === "call_stop") {
      document.getElementById("transcript").value += "\\n--- call stop ---\\n";
      document.getElementById("agent").value += "\\n--- call stop ---\\n";
    }

    if (msg.type === "transcript") {
      document.getElementById("transcript").value += msg.text + "\\n";
    }

    if (msg.type === "agent_delta") {
      document.getElementById("agent").value += msg.text;
    }
    if (msg.type === "agent_done") {
      document.getElementById("agent").value += "\\n";
    }

    if (msg.type === "openai_error") {
      document.getElementById("agent").value += "\\n[openai_error] " + JSON.stringify(msg.payload) + "\\n";
    }
  };
};
</script>
</body>
</html>
`;
    res.writeHead(200, { "content-type": "text/html; charset=utf-8" });
    res.end(html);
    return;
  }

  res.writeHead(404, { "content-type": "text/plain" });
  res.end("not found");
});

// ---------- OpenAI Realtime WS ----------
function connectOpenAIRealtime() {
  if (!OPENAI_API_KEY) {
    broadcastToDashboards({ type: "openai_status", status: "missing_key" });
    return null;
  }

  const url = `wss://api.openai.com/v1/realtime?model=${encodeURIComponent(OPENAI_MODEL)}`;
  console.log(`[OpenAI] connecting url=${url}`);

  const ws = new WebSocket(url, {
    headers: {
      Authorization: `Bearer ${OPENAI_API_KEY}`,
      "OpenAI-Beta": "realtime=v1",
    },
  });

  function send(obj) {
    try {
      if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(obj));
    } catch (e) {
      console.error("[OpenAI] send failed:", e?.message || e);
    }
  }

  ws.on("open", () => {
    console.log(`[OpenAI] connected model=${OPENAI_MODEL}`);
    broadcastToDashboards({ type: "openai_status", status: "connected", model: OPENAI_MODEL });

    // Configure the session.
    // NOTE: Realtime will NOT emit transcription until you COMMIT the input_audio_buffer.
    // We'll commit on server VAD speech_stop, and then request a response.
    send({
      type: "session.update",
      session: {
        turn_detection: { type: "server_vad" },
        input_audio_format: INPUT_AUDIO_FORMAT,
        modalities: ["text"],
        instructions:
          "You are a realtime call co-pilot. " +
          "Produce short, direct suggested agent responses. " +
          "Do not mention system messages. " +
          "Ask one clarifying question if the customer request is ambiguous.",
        input_audio_transcription: { model: "gpt-4o-mini-transcribe" },
      },
    });
  });

  ws.on("message", (data) => {
    let msg;
    try {
      msg = JSON.parse(data.toString("utf8"));
    } catch {
      console.warn("[OpenAI] non-JSON message:", data.toString("utf8").slice(0, 200));
      return;
    }

    // Always forward raw errors to dashboard so you can see WHY it disconnects.
    if (msg.type === "error") {
      console.error("[OpenAI] error payload:", msg);
      broadcastToDashboards({ type: "openai_error", payload: msg });
      return;
    }

    // ---- VAD / buffer lifecycle ----
    // With Twilio Media Streams, we append continuously.
    // To get transcription + responses, we must COMMIT at end-of-utterance.
    if (msg.type === "input_audio_buffer.speech_started") {
      broadcastToDashboards({ type: "openai_status", status: "speech_started" });
      return;
    }

    if (msg.type === "input_audio_buffer.speech_stopped") {
      // End of utterance: flush audio and ask the model to generate suggestions.
      send({ type: "input_audio_buffer.commit" });
      send({ type: "response.create", response: { modalities: ["text"] } });
      broadcastToDashboards({ type: "openai_status", status: "speech_stopped_commit" });
      return;
    }

    // Transcription events (fill Transcript box)
    if (msg.type === "conversation.item.input_audio_transcription.completed") {
      const t = msg?.transcription?.text || "";
      if (t) broadcastToDashboards({ type: "transcript", text: t });
      return;
    }

    // Model response streaming (suggested agent response)
    if (msg.type === "response.text.delta") {
      const delta = msg?.delta || "";
      if (delta) broadcastToDashboards({ type: "agent_delta", text: delta });
      return;
    }

    if (msg.type === "response.completed") {
      broadcastToDashboards({ type: "agent_done" });
      return;
    }

    // Useful lifecycle events
    if (
      msg.type === "session.created" ||
      msg.type === "session.updated" ||
      msg.type === "rate_limits.updated"
    ) {
      console.log("[OpenAI]", msg.type);
      return;
    }
  });

  ws.on("close", (code, reason) => logOpenAIClose(code, reason));
  ws.on("error", (err) => logOpenAIError(err));

  return ws;
}

// ---------- UPGRADE ROUTING ----------
server.on("upgrade", (req, socket, head) => {
  const url = new URL(req.url, `http://${req.headers.host}`);

  // Dashboard WS: /dashboard/ws?token=...
  if (url.pathname === "/dashboard/ws") {
    const token = (url.searchParams.get("token") || "").trim();
    if (!token || token !== DASHBOARD_TOKEN) {
      socket.write("HTTP/1.1 401 Unauthorized\r\n\r\n");
      socket.destroy();
      return;
    }

    wssDashboard.handleUpgrade(req, socket, head, (ws) => {
      wssDashboard.emit("connection", ws, req);
    });
    return;
  }

  // Twilio WS: /stream
  if (url.pathname === "/stream") {
    wssTwilio.handleUpgrade(req, socket, head, (ws) => {
      wssTwilio.emit("connection", ws, req);
    });
    return;
  }

  socket.destroy();
});

// ---------- WebSocket servers ----------
const wssDashboard = new WebSocket.Server({ noServer: true });
const wssTwilio = new WebSocket.Server({ noServer: true });

// Dashboard clients connect here
wssDashboard.on("connection", (ws) => {
  dashboardClients.add(ws);
  ws.send(JSON.stringify({ type: "openai_status", status: "dashboard_connected" }));

  ws.on("close", () => dashboardClients.delete(ws));
});

// Twilio media stream connects here
let openaiWs = null;
let activeCall = null;

wssTwilio.on("connection", (ws) => {
  console.log("[Twilio] stream connected");

  // Ensure OpenAI WS exists for this call
  if (!openaiWs || openaiWs.readyState !== WebSocket.OPEN) {
    broadcastToDashboards({ type: "openai_status", status: "connecting" });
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
      activeCall = {
        streamSid: msg.start?.streamSid || null,
        callSid: msg.start?.callSid || null,
      };
      broadcastToDashboards({ type: "call_start", activeCall });
      return;
    }

    if (msg.event === "stop") {
      broadcastToDashboards({ type: "call_stop", activeCall });

      // Flush any remaining buffered audio before closing the OpenAI session.
      try {
        if (openaiWs && openaiWs.readyState === WebSocket.OPEN) {
          openaiWs.send(JSON.stringify({ type: "input_audio_buffer.commit" }));
        }
      } catch {}

      activeCall = null;
      if (openaiWs) safeClose(openaiWs);
      openaiWs = null;
      return;
    }

    if (msg.event === "media") {
      const b64 = msg.media?.payload || "";
      if (!b64) return;

      if (!openaiWs || openaiWs.readyState !== WebSocket.OPEN) {
        broadcastToDashboards({ type: "openai_status", status: "not_open_while_audio" });
        return;
      }

      // Forward audio bytes to OpenAI
      openaiWs.send(
        JSON.stringify({
          type: "input_audio_buffer.append",
          audio: b64,
        })
      );
    }
  });

  ws.on("close", () => {
    console.log("[Twilio] stream closed");
    if (openaiWs) safeClose(openaiWs);
    openaiWs = null;
    broadcastToDashboards({ type: "openai_status", status: "twilio_closed" });
  });
});

// ---------- Startup ----------
server.listen(PORT, () => {
  console.log(`HTTP server listening on port ${PORT}`);
  console.log(`Dashboard: http(s)://<host>/dashboard`);
  console.log(`Twilio WS: ws(s)://<host>/stream`);
  console.log(`OpenAI model: ${OPENAI_MODEL}`);
});
