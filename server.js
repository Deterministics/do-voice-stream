/* server.js (ESM) - Node 18+ - Render
   Twilio Media Streams -> OpenAI Realtime WS
   Dashboard UI -> /dashboard + /dashboard-ws
*/

import http from "http";
import { WebSocketServer, WebSocket } from "ws";
import { parse as parseUrl } from "url";

// -------------------- ENV --------------------
const PORT = Number(process.env.PORT || 10000);

// Dashboard auth token (optional). If set, dashboard-ws requires token.
const DASHBOARD_TOKEN = (process.env.DASHBOARD_TOKEN || "").trim();

// OpenAI
const OPENAI_API_KEY = (process.env.OPENAI_API_KEY || "").trim();
const OPENAI_MODEL = (process.env.OPENAI_MODEL || "gpt-realtime-2025-08-25").trim();

// Twilio Media Streams default: G.711 μ-law @ 8k
const INPUT_AUDIO_FORMAT = "g711_ulaw";

// OpenAI requires >= ~100ms buffered audio to commit.
// 8kHz * 0.1s = 800 samples; ulaw is 1 byte/sample => 800 bytes
const MIN_COMMIT_BYTES = 800;

// -------------------- BOOT --------------------
console.log("BOOT_BANNER=DO_VOICE_STREAM_v3_COMMIT_GUARD");
console.log("PORT:", PORT);
console.log("OPENAI_MODEL:", OPENAI_MODEL);
console.log("Health:", "/health");
console.log("Dashboard:", "/dashboard");
console.log("Twilio WS:", "/stream");
if (!OPENAI_API_KEY) console.warn("[WARN] OPENAI_API_KEY missing (OpenAI WS will fail).");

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
  try {
    return Buffer.from(b64, "base64").length;
  } catch {
    return 0;
  }
}

// -------------------- HTTP SERVER --------------------
const server = http.createServer((req, res) => {
  const u = parseUrl(req.url || "", true);

  if (u.pathname === "/" || u.pathname === "/health") {
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify({ ok: true, service: "do-voice-stream", ts: nowTs() }));
    return;
  }

  if (u.pathname === "/dashboard" || u.pathname === "/dashboard/") {
    res.writeHead(200, { "content-type": "text/html; charset=utf-8" });
    res.end(getDashboardHtml({ injectedToken: DASHBOARD_TOKEN }));
    return;
  }

  res.writeHead(404, { "content-type": "text/plain; charset=utf-8" });
  res.end("not found");
});

// -------------------- WS SERVERS --------------------
const wssDashboard = new WebSocketServer({ noServer: true });
const wssTwilio = new WebSocketServer({ noServer: true });

// -------------------- UPGRADE ROUTING --------------------
server.on("upgrade", (req, socket, head) => {
  const u = parseUrl(req.url || "", true);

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

  // bytes appended since last commit
  let audioBytesInBuffer = 0;

  // OpenAI can say speech stopped even when we have basically nothing.
  // We'll mark "turn ended", then a timer decides whether commit is legal.
  let pendingTurnEnd = false;

  // prevent any accidental double-commit
  let commitInFlight = false;

  function openaiSend(obj) {
    if (openaiWs && openaiWs.readyState === WebSocket.OPEN) {
      openaiWs.send(JSON.stringify(obj));
    }
  }

  function canCommit() {
    return audioBytesInBuffer >= MIN_COMMIT_BYTES && !commitInFlight;
  }

  function commitAndRequestResponse(trigger) {
    if (!canCommit()) return;

    commitInFlight = true;

    // DEBUG proof in logs
    console.log(`[COMMIT] trigger=${trigger} bytes=${audioBytesInBuffer}`);

    openaiSend({ type: "input_audio_buffer.commit" });
    openaiSend({
      type: "response.create",
      response: { modalities: ["text"], max_output_tokens: 240 },
    });

    // reset buffer counter for next turn
    audioBytesInBuffer = 0;
    pendingTurnEnd = false;

    // unlock shortly after
    setTimeout(() => {
      commitInFlight = false;
    }, 200);
  }

  // Timer: if we saw speech_stopped, only commit if bytes >= threshold.
  // If bytes are too small, drop the commit attempt (no error spam).
  const turnTimer = setInterval(() => {
    if (!openaiReady) return;
    if (!pendingTurnEnd) return;

    if (canCommit()) {
      commitAndRequestResponse("timer_after_speech_stopped");
      return;
    }

    // If speech ended but we don't have enough audio, DO NOT COMMIT.
    // Clear pending flag so we don't spin forever.
    console.log(`[SKIP_COMMIT] bytes=${audioBytesInBuffer} (<${MIN_COMMIT_BYTES})`);
    pendingTurnEnd = false;
  }, 120);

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
            "Do not mention system messages. Ask one tight question only if required.",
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

      // Mark end-of-turn; commit happens ONLY via timer+threshold.
      if (msg.type === "input_audio_buffer.speech_stopped") {
        pendingTurnEnd = true;
        console.log(`[VAD] speech_stopped bytes=${audioBytesInBuffer}`);
        return;
      }

      if (msg.type === "input_audio_buffer.speech_started") {
        // optional: clear pending end when new speech begins
        pendingTurnEnd = false;
        console.log("[VAD] speech_started");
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

        // If OpenAI complains about commit empty, that means some commit happened.
        // With this file, commits only happen via commitAndRequestResponse() with logging.
        if (msg.error?.code === "input_audio_buffer_commit_empty") {
          commitInFlight = false;
          pendingTurnEnd = false;
          audioBytesInBuffer = 0;
          console.warn("[OpenAI] commit_empty -> reset local state");
        }
        return;
      }
    });

    openaiWs.on("close", (code, reason) => {
      openaiReady = false;
      const r = reason?.toString?.() || "";
      console.warn("[OpenAI] closed", code, r);
      broadcastToDashboards({ type: "openai_status", status: "closed", code, reason: r, ts: nowTs() });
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
      pendingTurnEnd = false;
      commitInFlight = false;
      console.log("[Twilio] start", msg.start?.streamSid || "");
      broadcastToDashboards({ type: "twilio_status", status: "start", streamSid: msg.start?.streamSid, ts: nowTs() });
      return;
    }

    if (msg.event === "media") {
      const payload = msg.media?.payload || "";
      if (!payload) return;

      // Count bytes no matter what; used for debug + commit threshold
      const bytes = b64DecodedByteLen(payload);
      audioBytesInBuffer += bytes;

      // Only append if OpenAI ready
      if (openaiReady) {
        openaiSend({ type: "input_audio_buffer.append", audio: payload });
      }

      return;
    }

    if (msg.event === "stop") {
      console.log("[Twilio] stop");
      broadcastToDashboards({ type: "twilio_status", status: "stop", ts: nowTs() });

      // IMPORTANT: Do NOT do a final commit here.
      // It’s the #1 way to trigger commit_empty at hangup.

      try {
        openaiWs?.close();
      } catch {}
      return;
    }
  });

  twilioWs.on("close", () => {
    console.log("[Twilio] stream closed");
    broadcastToDashboards({ type: "twilio_status", status: "closed", ts: nowTs() });
    clearInterval(turnTimer);
    try {
      openaiWs?.close();
    } catch {}
  });

  twilioWs.on("error", (err) => {
    console.error("[Twilio] ws error:", err?.message || err);
    broadcastToDashboards({ type: "twilio_status", status: "error", message: String(err?.message || err), ts: nowTs() });
    clearInterval(turnTimer);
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

      if (msg.type === "openai_status") setStatus("openai: " + msg.status);
      if (msg.type === "twilio_status") setStatus("twilio: " + msg.status);
    };
  }

  connect();
</script>
</body>
</html>`;
}
