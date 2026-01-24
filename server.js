/* server.js (ESM) - Node 18+ - Render
   Twilio Media Streams -> OpenAI Realtime WS
   Dashboard UI -> /dashboard + /dashboard-ws
*/

import http from "http";
import { WebSocketServer, WebSocket } from "ws";
import { parse as parseUrl } from "url";

// -------------------- ENV --------------------
const PORT = Number(process.env.PORT || 10000);

// Dashboard auth token (optional). If set, dashboard page will auto-use it.
const DASHBOARD_TOKEN = (process.env.DASHBOARD_TOKEN || "").trim();

// OpenAI
const OPENAI_API_KEY = (process.env.OPENAI_API_KEY || "").trim();
const OPENAI_MODEL = (process.env.OPENAI_MODEL || "gpt-realtime-2025-08-25").trim();

// Twilio Media Streams default: G.711 μ-law @ 8k
const INPUT_AUDIO_FORMAT = "g711_ulaw";

// Commit guard: OpenAI requires >= ~100ms buffered audio.
// For 8kHz 8-bit audio => 800 bytes ~= 100ms
const MIN_COMMIT_BYTES = 800;

// -------------------- BOOT LOGS --------------------
console.log("BOOT: do-voice-stream (ESM)");
console.log("PORT:", PORT);
console.log("OPENAI_MODEL:", OPENAI_MODEL);
console.log("Health:", "/health");
console.log("Dashboard:", "/dashboard");
console.log("Twilio WS:", "/stream");
if (!OPENAI_API_KEY) console.warn("[WARN] OPENAI_API_KEY is missing (OpenAI WS will fail).");
if (!DASHBOARD_TOKEN) console.warn("[WARN] DASHBOARD_TOKEN is missing (dashboard auth disabled).");

// -------------------- DASHBOARD CLIENTS --------------------
const dashboardClients = new Set();

function broadcastToDashboards(payload) {
  const msg = JSON.stringify(payload);
  for (const ws of dashboardClients) {
    if (ws.readyState === WebSocket.OPEN) ws.send(msg);
  }
}

function safeJsonParse(s) {
  try {
    return JSON.parse(s);
  } catch {
    return null;
  }
}

function nowTs() {
  return Date.now();
}

function b64DecodedByteLen(b64) {
  // robust enough for Twilio payload sizes
  try {
    return Buffer.from(b64, "base64").length;
  } catch {
    return 0;
  }
}

// -------------------- HTTP SERVER --------------------
const server = http.createServer((req, res) => {
  const u = parseUrl(req.url || "", true);

  // Health
  if (u.pathname === "/" || u.pathname === "/health") {
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify({ ok: true, service: "do-voice-stream", ts: nowTs() }));
    return;
  }

  // Dashboard UI
  if (u.pathname === "/dashboard" || u.pathname === "/dashboard/") {
    res.writeHead(200, { "content-type": "text/html; charset=utf-8" });
    res.end(getDashboardHtml({ injectedToken: DASHBOARD_TOKEN }));
    return;
  }

  res.writeHead(404, { "content-type": "text/plain; charset=utf-8" });
  res.end("not found");
});

// -------------------- WS SERVERS (noServer) --------------------
const wssDashboard = new WebSocketServer({ noServer: true });
const wssTwilio = new WebSocketServer({ noServer: true });

// -------------------- UPGRADE ROUTING --------------------
server.on("upgrade", (req, socket, head) => {
  const u = parseUrl(req.url || "", true);

  // Dashboard WS (browser -> server)
  if (u.pathname === "/dashboard-ws") {
    if (DASHBOARD_TOKEN) {
      const token = String(u.query.token || "");
      if (token !== DASHBOARD_TOKEN) {
        socket.destroy();
        return;
      }
    }
    wssDashboard.handleUpgrade(req, socket, head, (ws) => {
      wssDashboard.emit("connection", ws);
    });
    return;
  }

  // Twilio Media Stream WS
  if (u.pathname === "/stream") {
    wssTwilio.handleUpgrade(req, socket, head, (ws) => {
      wssTwilio.emit("connection", ws);
    });
    return;
  }

  socket.destroy();
});

// -------------------- DASHBOARD WS --------------------
wssDashboard.on("connection", (ws) => {
  dashboardClients.add(ws);
  ws.send(JSON.stringify({ type: "status", message: "dashboard_connected", ts: nowTs() }));

  ws.on("close", () => dashboardClients.delete(ws));
  ws.on("error", () => dashboardClients.delete(ws));
});

// -------------------- TWILIO WS (per call) --------------------
wssTwilio.on("connection", (twilioWs) => {
  console.log("[Twilio] stream connected");
  broadcastToDashboards({ type: "twilio_status", status: "connected", ts: nowTs() });

  let openaiWs = null;
  let openaiReady = false;

  // Track how much audio we have appended since last commit
  let audioBytesInBuffer = 0;

  // prevent rapid double commits
  let commitInFlight = false;

  function openaiSend(obj) {
    if (openaiWs && openaiWs.readyState === WebSocket.OPEN) {
      openaiWs.send(JSON.stringify(obj));
    }
  }

  function canCommit() {
    return audioBytesInBuffer >= MIN_COMMIT_BYTES && !commitInFlight;
  }

  function doCommitAndRequestResponse(reason) {
    if (!canCommit()) {
      // Useful for debugging but keep it light
      broadcastToDashboards({
        type: "debug",
        message: `skip_commit (${reason}) bytes=${audioBytesInBuffer}`,
        ts: nowTs(),
      });
      return;
    }

    commitInFlight = true;

    openaiSend({ type: "input_audio_buffer.commit" });
    openaiSend({
      type: "response.create",
      response: {
        modalities: ["text"],
        max_output_tokens: 220,
      },
    });

    // Reset local counter immediately; any subsequent audio goes into the next turn
    audioBytesInBuffer = 0;

    // Release commit lock shortly after to avoid spam
    setTimeout(() => {
      commitInFlight = false;
    }, 150);
  }

  function connectOpenAI() {
    if (!OPENAI_API_KEY) {
      broadcastToDashboards({ type: "openai_status", status: "missing_api_key", ts: nowTs() });
      return;
    }

    const wsUrl = `wss://api.openai.com/v1/realtime?model=${encodeURIComponent(OPENAI_MODEL)}`;

    openaiWs = new WebSocket(wsUrl, {
      headers: {
        Authorization: `Bearer ${OPENAI_API_KEY}`,
        "OpenAI-Beta": "realtime=v1",
      },
    });

    openaiWs.on("open", () => {
      openaiReady = true;
      console.log("[OpenAI] connected");
      broadcastToDashboards({ type: "openai_status", status: "connected", ts: nowTs() });

      openaiSend({
        type: "session.update",
        session: {
          modalities: ["text", "audio"],
          input_audio_format: INPUT_AUDIO_FORMAT,
          output_audio_format: INPUT_AUDIO_FORMAT,
          turn_detection: { type: "server_vad" },
          input_audio_transcription: { model: "gpt-4o-mini-transcribe" },
          instructions:
            "You are a live call copilot. Provide short, actionable suggested replies for the human agent. " +
            "Do not mention system messages. If you need info, ask one tight question.",
        },
      });
    });

    openaiWs.on("message", (data) => {
      const msg = safeJsonParse(data.toString());
      if (!msg) return;

      if (msg.type === "conversation.transcription.delta") {
        broadcastToDashboards({ type: "transcript", text: msg.delta || "" });
        return;
      }

      if (msg.type === "response.output_text.delta") {
        broadcastToDashboards({ type: "agent_suggestion", text: msg.delta || "" });
        return;
      }

      // Speech ended -> commit ONLY if we have enough audio buffered
      if (msg.type === "input_audio_buffer.speech_stopped") {
        doCommitAndRequestResponse("speech_stopped");
        return;
      }

      if (msg.type === "error") {
        console.error("[OpenAI] error event:", msg);
        broadcastToDashboards({
          type: "openai_status",
          status: "error",
          message: msg.error?.message || "unknown_error",
          code: msg.error?.code,
          ts: nowTs(),
        });

        // If OpenAI says commit empty, unlock and keep going
        if (msg.error?.code === "input_audio_buffer_commit_empty") {
          commitInFlight = false;
          audioBytesInBuffer = 0;
        }

        return;
      }
    });

    openaiWs.on("close", (code, reason) => {
      openaiReady = false;
      const r = reason?.toString?.() || "";
      console.warn("[OpenAI] closed", code, r);
      broadcastToDashboards({
        type: "openai_status",
        status: "closed",
        code,
        reason: r,
        ts: nowTs(),
      });
    });

    openaiWs.on("error", (err) => {
      openaiReady = false;
      console.error("[OpenAI] ws error:", err?.message || err);
      broadcastToDashboards({
        type: "openai_status",
        status: "ws_error",
        message: String(err?.message || err),
        ts: nowTs(),
      });
    });
  }

  connectOpenAI();

  // Twilio inbound frames
  twilioWs.on("message", (data) => {
    const msg = safeJsonParse(data.toString());
    if (!msg) return;

    if (msg.event === "start") {
      audioBytesInBuffer = 0;
      commitInFlight = false;
      broadcastToDashboards({
        type: "twilio_status",
        status: "start",
        streamSid: msg.start?.streamSid,
        ts: nowTs(),
      });
      return;
    }

    if (msg.event === "media") {
      const payload = msg.media?.payload || "";
      if (openaiReady && payload) {
        // Track decoded bytes (important for commit threshold)
        audioBytesInBuffer += b64DecodedByteLen(payload);

        openaiSend({
          type: "input_audio_buffer.append",
          audio: payload,
        });
      }
      return;
    }

    if (msg.event === "stop") {
      broadcastToDashboards({ type: "twilio_status", status: "stop", ts: nowTs() });

      // Optional: if the caller hung up mid-utterance, attempt one final commit if enough audio exists.
      doCommitAndRequestResponse("twilio_stop");

      try {
        openaiWs?.close();
      } catch {}
      return;
    }
  });

  twilioWs.on("close", () => {
    console.log("[Twilio] stream closed");
    broadcastToDashboards({ type: "twilio_status", status: "closed", ts: nowTs() });
    try {
      openaiWs?.close();
    } catch {}
  });

  twilioWs.on("error", (err) => {
    console.error("[Twilio] ws error:", err?.message || err);
    broadcastToDashboards({
      type: "twilio_status",
      status: "error",
      message: String(err?.message || err),
      ts: nowTs(),
    });
    try {
      openaiWs?.close();
    } catch {}
  });
});

// -------------------- START --------------------
server.listen(PORT, () => {
  console.log(`HTTP listening on ${PORT}`);
});

// -------------------- DASHBOARD UI --------------------
function getDashboardHtml({ injectedToken }) {
  const tokenJs = JSON.stringify(injectedToken || "");

  return `<!doctype html>
<html>
<head>
<meta charset="utf-8" />
<title>Live Call Assist</title>
<style>
  body { font-family: system-ui, -apple-system, Segoe UI, Roboto, Arial, sans-serif; margin: 18px; }
  .row { display: flex; gap: 16px; }
  .col { flex: 1; }
  textarea { width: 100%; height: 260px; padding: 10px; font-size: 14px; }
  .pill { display:inline-block; padding: 4px 10px; border-radius: 999px; background:#eee; margin-left: 8px; font-size: 12px; }
  .muted { color:#666; font-size:12px; margin-top:6px; }
</style>
</head>
<body>
  <h2>Live Call Assist <span id="status" class="pill">connecting…</span></h2>
  <div class="muted">Dashboard WS: <span id="wsUrl"></span></div>

  <div class="row" style="margin-top:14px;">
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
  const statusEl = document.getElementById("status");
  const wsUrlEl = document.getElementById("wsUrl");
  const transcriptEl = document.getElementById("transcript");
  const agentEl = document.getElementById("agent");

  const INJECTED_TOKEN = ${tokenJs};

  function buildWsUrl() {
    const base =
      (location.protocol === "https:" ? "wss://" : "ws://") +
      location.host +
      "/dashboard-ws";

    if (INJECTED_TOKEN) {
      return base + "?token=" + encodeURIComponent(INJECTED_TOKEN);
    }

    return base + (location.search || "");
  }

  let ws;
  let reconnectTimer;

  function setStatus(s) { statusEl.textContent = s; }

  function connect() {
    const url = buildWsUrl();
    wsUrlEl.textContent = url;

    try { ws && ws.close(); } catch {}
    ws = new WebSocket(url);

    ws.onopen = () => setStatus("connected");
    ws.onclose = () => {
      setStatus("closed");
      clearTimeout(reconnectTimer);
      reconnectTimer = setTimeout(connect, 1000);
    };
    ws.onerror = () => setStatus("error");

    ws.onmessage = (e) => {
      let msg;
      try { msg = JSON.parse(e.data); } catch { return; }

      if (msg.type === "transcript") {
        transcriptEl.value += (msg.text || "");
        transcriptEl.scrollTop = transcriptEl.scrollHeight;
      }

      if (msg.type === "agent_suggestion") {
        agentEl.value += (msg.text || "");
        agentEl.scrollTop = agentEl.scrollHeight;
      }

      if (msg.type === "openai_status") {
        setStatus("openai: " + msg.status);
      }

      if (msg.type === "twilio_status") {
        setStatus("twilio: " + msg.status);
      }
    };
  }

  connect();
</script>
</body>
</html>`;
}
