import http from "http";
import { WebSocketServer } from "ws";
import WebSocket from "ws";
import { parse as parseUrl } from "url";
import crypto from "crypto";

const PORT = process.env.PORT || 10000;

const OPENAI_API_KEY = process.env.OPENAI_API_KEY;
const DASHBOARD_TOKEN = process.env.DASHBOARD_TOKEN || "any-string-you-want";
const OPENAI_MODEL = process.env.OPENAI_MODEL || "gpt-4o-mini-realtime-preview";
const TRANSCRIBE_MODEL =
  process.env.TRANSCRIBE_MODEL || "gpt-4o-mini-transcribe";

// Twilio Media Streams = G.711 μ-law 8kHz
const TWILIO_AUDIO_FORMAT = { type: "g711_ulaw", sample_rate: 8000 };

// Commit tuning (these are the important knobs)
const COMMIT_INTERVAL_MS = Number(process.env.COMMIT_INTERVAL_MS || 700); // force commits while audio flows
const MIN_AUDIO_FRAMES_BEFORE_COMMIT = Number(
  process.env.MIN_AUDIO_FRAMES_BEFORE_COMMIT || 8
); // small buffer before commit
const ENABLE_SERVER_VAD = process.env.ENABLE_SERVER_VAD !== "false";

// Basic guards
if (!OPENAI_API_KEY) {
  console.error("Missing env: OPENAI_API_KEY");
  process.exit(1);
}
if (!DASHBOARD_TOKEN) {
  console.error("Missing env: DASHBOARD_TOKEN");
  process.exit(1);
}

let activeCall = null; // enforce one active call (simple operationally)
const dashboardClients = new Set();

function nowISO() {
  return new Date().toISOString();
}

function safeSend(ws, obj) {
  try {
    if (ws && ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(obj));
  } catch (_) {}
}

function broadcastDashboard(obj) {
  for (const ws of dashboardClients) safeSend(ws, obj);
}

function resetActiveCall(reason = "reset") {
  if (!activeCall) return;

  const { twilioWs, openaiWs, commitTimer } = activeCall;

  try {
    if (commitTimer) clearInterval(commitTimer);
  } catch (_) {}

  try {
    if (twilioWs && twilioWs.readyState === WebSocket.OPEN) twilioWs.close();
  } catch (_) {}

  try {
    if (openaiWs && openaiWs.readyState === WebSocket.OPEN) openaiWs.close();
  } catch (_) {}

  broadcastDashboard({ type: "call_end", at: nowISO(), reason });
  activeCall = null;
}

function makeOpenAIWs() {
  const url = `wss://api.openai.com/v1/realtime?model=${encodeURIComponent(
    OPENAI_MODEL
  )}`;

  // IMPORTANT: include OpenAI-Beta header for Realtime
  return new WebSocket(url, {
    headers: {
      Authorization: `Bearer ${OPENAI_API_KEY}`,
      "OpenAI-Beta": "realtime=v1",
    },
  });
}

function sendSessionUpdate(openaiWs) {
  const session = {
    type: "session.update",
    session: {
      modalities: ["text"],

      // Tell OpenAI EXACTLY what Twilio is sending
      input_audio_format: TWILIO_AUDIO_FORMAT,

      // Turn transcription ON
      input_audio_transcription: {
        model: TRANSCRIBE_MODEL,
      },

      // VAD helps, but we will ALSO force commits
      turn_detection: ENABLE_SERVER_VAD
        ? {
            type: "server_vad",
            // keep these forgiving so speech triggers more easily
            threshold: 0.4,
            prefix_padding_ms: 300,
            silence_duration_ms: 600,
          }
        : null,
    },
  };

  openaiWs.send(JSON.stringify(session));
}

function forceCommitIfNeeded() {
  if (!activeCall) return;
  const { openaiWs, audioFramesSinceCommit, audioFlowing } = activeCall;
  if (!openaiWs || openaiWs.readyState !== WebSocket.OPEN) return;

  // Only commit if audio is actually flowing and we have a minimum buffer
  if (audioFlowing && audioFramesSinceCommit >= MIN_AUDIO_FRAMES_BEFORE_COMMIT) {
    openaiWs.send(JSON.stringify({ type: "input_audio_buffer.commit" }));
    activeCall.audioFramesSinceCommit = 0;
  }
}

function startCommitTimer() {
  if (!activeCall) return;
  if (activeCall.commitTimer) clearInterval(activeCall.commitTimer);

  activeCall.commitTimer = setInterval(() => {
    // This is the main fix: commits happen even if VAD doesn’t fire.
    forceCommitIfNeeded();
  }, COMMIT_INTERVAL_MS);
}

/**
 * HTTP routes:
 *  - /health -> JSON
 *  - /dashboard -> HTML UI
 *  - /stream -> WebSocket (Twilio Media Stream)
 */
const server = http.createServer((req, res) => {
  const { pathname, query } = parseUrl(req.url, true);

  if (pathname === "/health") {
    res.setHeader("content-type", "application/json");
    res.end(
      JSON.stringify({
        ok: true,
        ts: nowISO(),
        activeCall: activeCall
          ? { callSid: activeCall.callSid, streamSid: activeCall.streamSid }
          : null,
      })
    );
    return;
  }

  if (pathname === "/dashboard") {
    res.setHeader("content-type", "text/html; charset=utf-8");
    res.end(DASHBOARD_HTML);
    return;
  }

  res.statusCode = 404;
  res.end("Not found");
});

const wss = new WebSocketServer({ noServer: true });

server.on("upgrade", (req, socket, head) => {
  const { pathname, query } = parseUrl(req.url, true);

  // Dashboard WS: ws(s)://host/dashboard-ws?token=...
  if (pathname === "/dashboard-ws") {
    if (query?.token !== DASHBOARD_TOKEN) {
      socket.write("HTTP/1.1 401 Unauthorized\r\n\r\n");
      socket.destroy();
      return;
    }

    wss.handleUpgrade(req, socket, head, (ws) => {
      ws._kind = "dashboard";
      wss.emit("connection", ws, req);
    });
    return;
  }

  // Twilio Media Stream: ws(s)://host/stream
  if (pathname === "/stream") {
    wss.handleUpgrade(req, socket, head, (ws) => {
      ws._kind = "twilio";
      wss.emit("connection", ws, req);
    });
    return;
  }

  socket.write("HTTP/1.1 404 Not Found\r\n\r\n");
  socket.destroy();
});

wss.on("connection", (ws, req) => {
  if (ws._kind === "dashboard") {
    dashboardClients.add(ws);
    safeSend(ws, { type: "dashboard_ok", at: nowISO() });

    ws.on("close", () => dashboardClients.delete(ws));
    ws.on("error", () => dashboardClients.delete(ws));
    return;
  }

  if (ws._kind !== "twilio") return;

  // One active call at a time
  if (activeCall) {
    // reject new call stream to keep it simple
    safeSend(ws, { type: "error", message: "Already have an active call" });
    ws.close();
    return;
  }

  const openaiWs = makeOpenAIWs();

  activeCall = {
    id: crypto.randomUUID(),
    twilioWs: ws,
    openaiWs,
    callSid: null,
    streamSid: null,

    // transcription flow
    audioFramesSinceCommit: 0,
    audioFlowing: false,
    commitTimer: null,
  };

  broadcastDashboard({ type: "call_waiting", at: nowISO() });

  openaiWs.on("open", () => {
    console.log("OpenAI WS connected");
    sendSessionUpdate(openaiWs);
    startCommitTimer();
    broadcastDashboard({ type: "openai_connected", at: nowISO() });
  });

  openaiWs.on("message", (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }

    // Helpful for debugging if you need it:
    // console.log("OPENAI:", msg.type);

    // Transcription events (the ones you WANT to see)
    if (msg.type === "conversation.item.input_audio_transcription.delta") {
      broadcastDashboard({
        type: "transcript_delta",
        text: msg.delta || "",
      });
    }

    if (msg.type === "conversation.item.input_audio_transcription.completed") {
      broadcastDashboard({
        type: "transcript_final",
        text: msg.transcript || "",
      });
    }

    // VAD events (nice, but not required now that we force commits)
    if (msg.type === "input_audio_buffer.speech_started") {
      broadcastDashboard({ type: "speech_started", at: nowISO() });
    }

    if (msg.type === "input_audio_buffer.speech_stopped") {
      broadcastDashboard({ type: "speech_stopped", at: nowISO() });

      // still do an immediate commit when VAD says speech ended
      try {
        openaiWs.send(JSON.stringify({ type: "input_audio_buffer.commit" }));
        activeCall.audioFramesSinceCommit = 0;
      } catch (_) {}
    }

    // You can add your “suggested agent response” logic after transcript is stable.
  });

  openaiWs.on("close", () => {
    console.log("OpenAI WS closed");
    resetActiveCall("openai_ws_closed");
  });

  openaiWs.on("error", (err) => {
    console.error("OpenAI WS error", err?.message || err);
    resetActiveCall("openai_ws_error");
  });

  ws.on("message", (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }

    // Twilio events: start, media, mark, stop
    if (msg.event === "start") {
      activeCall.callSid = msg.start?.callSid || null;
      activeCall.streamSid = msg.start?.streamSid || null;

      console.log("Twilio start", activeCall.callSid, activeCall.streamSid);

      broadcastDashboard({
        type: "call_start",
        at: nowISO(),
        callSid: activeCall.callSid,
        streamSid: activeCall.streamSid,
      });
      return;
    }

    if (msg.event === "media") {
      const payload = msg.media?.payload;
      if (!payload) return;

      // Audio is flowing
      activeCall.audioFlowing = true;

      // Count frames for forced commit decisions
      activeCall.audioFramesSinceCommit += 1;

      // Push audio straight into OpenAI buffer
      if (openaiWs.readyState === WebSocket.OPEN) {
        openaiWs.send(
          JSON.stringify({
            type: "input_audio_buffer.append",
            audio: payload,
          })
        );
      }
      return;
    }

    if (msg.event === "stop") {
      console.log("Twilio stop");
      broadcastDashboard({ type: "call_stop", at: nowISO() });

      // final commit before closing
      try {
        if (openaiWs.readyState === WebSocket.OPEN) {
          openaiWs.send(JSON.stringify({ type: "input_audio_buffer.commit" }));
        }
      } catch (_) {}

      resetActiveCall("twilio_stop");
      return;
    }
  });

  ws.on("close", () => {
    // If Twilio drops, end the session
    resetActiveCall("twilio_ws_closed");
  });

  ws.on("error", (err) => {
    console.error("Twilio WS error", err?.message || err);
    resetActiveCall("twilio_ws_error");
  });
});

server.listen(PORT, () => {
  console.log(`HTTP+WS server listening on port ${PORT}`);
  console.log(`Primary URL:  https://do-voice-stream.onrender.com`);
  console.log(`Health:       https://do-voice-stream.onrender.com/health`);
  console.log(`Dashboard:    https://do-voice-stream.onrender.com/dashboard`);
  console.log(
    `Twilio WS:    wss://do-voice-stream.onrender.com/stream (in Twilio <Stream>)`
  );
});

/* ------------------ DASHBOARD HTML ------------------ */

const DASHBOARD_HTML = `<!doctype html>
<html>
<head>
  <meta charset="utf-8"/>
  <meta name="viewport" content="width=device-width, initial-scale=1"/>
  <title>Deterministic Outcomes — Live Call Assist</title>
  <style>
    body { font-family: Arial, sans-serif; margin: 24px; }
    .row { display: flex; gap: 16px; }
    .col { flex: 1; }
    .box { border: 1px solid #ddd; border-radius: 8px; padding: 12px; min-height: 180px; white-space: pre-wrap; }
    .top { display:flex; align-items:center; gap: 10px; margin-bottom: 10px; }
    .pill { padding: 2px 8px; border-radius: 999px; background: #eee; font-size: 12px; }
    input { width: 320px; padding: 8px; }
    button { padding: 8px 10px; }
    .muted { color: #666; font-size: 12px; }
  </style>
</head>
<body>
  <div class="top">
    <h2 style="margin:0">Live Call Assist</h2>
    <span id="status" class="pill">disconnected</span>
  </div>

  <div style="margin-bottom: 12px;">
    <input id="token" placeholder="DASHBOARD_TOKEN" />
    <button id="connectBtn">Connect</button>
    <span class="muted" id="hint"></span>
  </div>

  <div class="row">
    <div class="col">
      <h3>Transcript (live)</h3>
      <div id="transcript" class="box">No active call yet.</div>
    </div>
    <div class="col">
      <h3>Suggested Agent Response (live)</h3>
      <div id="suggestion" class="box">(wire this after transcript is stable)</div>
    </div>
  </div>

<script>
  const statusEl = document.getElementById("status");
  const tokenEl = document.getElementById("token");
  const connectBtn = document.getElementById("connectBtn");
  const hintEl = document.getElementById("hint");
  const transcriptEl = document.getElementById("transcript");
  const suggestionEl = document.getElementById("suggestion");

  let ws;

  function setStatus(s) {
    statusEl.textContent = s;
  }

  function appendTranscript(line) {
    if (transcriptEl.textContent === "No active call yet.") transcriptEl.textContent = "";
    transcriptEl.textContent += line;
  }

  connectBtn.onclick = () => {
    const token = tokenEl.value.trim();
    if (!token) { hintEl.textContent = "Enter DASHBOARD_TOKEN."; return; }
    hintEl.textContent = "";

    if (ws && ws.readyState === 1) ws.close();

    const proto = location.protocol === "https:" ? "wss" : "ws";
    ws = new WebSocket(\`\${proto}://\${location.host}/dashboard-ws?token=\${encodeURIComponent(token)}\`);

    ws.onopen = () => setStatus("connected");
    ws.onclose = () => setStatus("disconnected");
    ws.onerror = () => setStatus("error");

    ws.onmessage = (ev) => {
      let msg;
      try { msg = JSON.parse(ev.data); } catch { return; }

      if (msg.type === "call_start") {
        transcriptEl.textContent = \`callSid: \${msg.callSid} | streamSid: \${msg.streamSid}\\n\\n\`;
        suggestionEl.textContent = "";
      }

      if (msg.type === "transcript_delta") {
        appendTranscript(msg.text);
      }

      if (msg.type === "transcript_final") {
        appendTranscript("\\n");
      }

      if (msg.type === "call_end") {
        suggestionEl.textContent = \`call ended: \${msg.reason}\`;
      }
    };
  };
</script>
</body>
</html>`;
