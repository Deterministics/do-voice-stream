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
    // If token is configured, enforce it.
    if (DASHBOARD_TOKEN) {
      const token = String(u.query.token || "");
      if (token !== DASHBOARD_TOKEN) {
        socket.destroy();
        return;
      }
    }

    wssDashboard.handleUpgrade(req, socket, head, (ws) => {
      wssDashboard.emit("connection", ws, u);
    });
    return;
  }

  // Twilio Media Stream WS
  if (u.pathname === "/stream") {
    wssTwilio.handleUpgrade(req, socket, head, (ws) => {
      wssTwilio.emit("connection", ws, u);
    });
    return;
  }

  socket.destroy();
});

// -------------------- DASHBOARD WS --------------------
wssDashboard.on("connection", (ws) => {
  dashboardClients.add(ws);

  ws.send(JSON.stringify({ type: "status", message: "dashboard_connected", ts: nowTs() }));

  ws.on("close", () => {
    dashboardClients.delete(ws);
  });

  ws.on("error", () => {
    dashboardClients.delete(ws);
  });
});

// -------------------- TWILIO WS (per call) --------------------
wssTwilio.on("connection", (twilioWs) => {
  console.log("[Twilio] stream connected");
  broadcastToDashboards({ type: "twilio_status", status: "connected", ts: nowTs() });

  let openaiWs = null;
  let openaiReady = false;

  function openaiSend(obj) {
    if (openaiWs && openaiWs.readyState === WebSocket.OPEN) {
      openaiWs.send(JSON.stringify(obj));
    }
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

      // Session config
      openaiSend({
        type: "session.update",
        session: {
          modalities: ["text", "audio"],
          input_audio_format: INPUT_AUDIO_FORMAT,
          output_audio_format: INPUT_AUDIO_FORMAT,
          turn_detection: { type: "server_vad" },

          // Best-effort transcription (if supported by your model/account).
          // If the API rejects it, you’ll see an error event and everything else still runs.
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

      // 1) Transcript deltas (best-effort)
      if (msg.type === "conversation.transcription.delta") {
        broadcastToDashboards({ type: "transcript", text: msg.delta || "" });
        return;
      }

      // 2) Suggested response text deltas
      if (msg.type === "response.output_text.delta") {
        broadcastToDashboards({ type: "agent_suggestion", text: msg.delta || "" });
        return;
      }

      // 3) When VAD says speech ended, commit audio + request a response.
      // This is the common missing step that makes “connected but nothing happens”.
      if (msg.type === "input_audio_buffer.speech_stopped") {
        openaiSend({ type: "input_audio_buffer.commit" });
        openaiSend({
          type: "response.create",
          response: {
            modalities: ["text"],
            // Keep short for real-time agent assist
            max_output_tokens: 220,
          },
        });
        return;
      }

      // 4) Error handling
      if (msg.type === "error") {
        console.error("[OpenAI] error event:", msg);
        broadcastToDashboards({
          type: "openai_status",
          status: "error",
          message: msg.error?.message || "unknown_error",
        });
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

    // Twilio: start / media / stop
    if (msg.event === "start") {
      broadcastToDashboards({
        type: "twilio_status",
        status: "start",
        streamSid: msg.start?.streamSid,
        ts: nowTs(),
      });
      return;
    }

    if (msg.event === "media") {
      // Forward audio payload to OpenAI
      if (openaiReady) {
        openaiSend({
          type: "input_audio_buffer.append",
          audio: msg.media?.payload || "",
        });
      }
      return;
    }

    if (msg.event === "stop") {
      broadcastToDashboards({ type: "twilio_status", status: "stop", ts: nowTs() });
      try {
        // Flush anything remaining
        openaiSend({ type: "input_audio_buffer.commit" });
      } catch {}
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
  // Inject token into page so you don't have to type ?token=...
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

    // If token exists, always include it.
    if (INJECTED_TOKEN) {
      return base + "?token=" + encodeURIComponent(INJECTED_TOKEN);
    }

    // Otherwise keep any existing query params (useful for your own future flags).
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
