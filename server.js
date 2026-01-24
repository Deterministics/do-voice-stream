/* server.js (ESM) - Node 18+ - Render */

import http from "http";
import { WebSocketServer, WebSocket } from "ws";
import { parse as parseUrl } from "url";

// -------------------- ENV --------------------
const PORT = Number(process.env.PORT || 10000);

// Dashboard auth token (optional)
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
if (!OPENAI_API_KEY) console.warn("[WARN] OPENAI_API_KEY is missing (OpenAI WS will fail).");
if (!DASHBOARD_TOKEN) console.warn("[WARN] DASHBOARD_TOKEN is missing (dashboard WS auth disabled).");

// -------------------- DASHBOARD CLIENTS --------------------
const dashboardClients = new Set();

function broadcastToDashboards(payload) {
  const msg = JSON.stringify(payload);
  for (const ws of dashboardClients) {
    if (ws.readyState === ws.OPEN) ws.send(msg);
  }
}

function safeJsonParse(s) {
  try {
    return JSON.parse(s);
  } catch {
    return null;
  }
}

// -------------------- HTTP SERVER --------------------
const server = http.createServer((req, res) => {
  const u = parseUrl(req.url || "", true);

  // Health (Render friendly)
  if (u.pathname === "/" || u.pathname === "/health") {
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify({ ok: true, service: "do-voice-stream", ts: Date.now() }));
    return;
  }

  // Dashboard UI
  if (u.pathname === "/dashboard" || u.pathname === "/dashboard/") {
    res.writeHead(200, { "content-type": "text/html; charset=utf-8" });
    res.end(getDashboardHtml());
    return;
  }

  res.writeHead(404, { "content-type": "text/plain" });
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
    if (DASHBOARD_TOKEN && u.query.token !== DASHBOARD_TOKEN) {
      socket.destroy();
      return;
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

  ws.send(JSON.stringify({ type: "status", message: "dashboard_connected" }));

  ws.on("close", () => {
    dashboardClients.delete(ws);
  });
});

// -------------------- TWILIO WS (per call) --------------------
wssTwilio.on("connection", (twilioWs) => {
  console.log("[Twilio] stream connected");

  // OpenAI WS for this call
  let openaiWs = null;
  let openaiReady = false;

  function openaiSend(obj) {
    if (openaiWs && openaiWs.readyState === WebSocket.OPEN) {
      openaiWs.send(JSON.stringify(obj));
    }
  }

  function connectOpenAI() {
    if (!OPENAI_API_KEY) return;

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

      // Session config
      openaiSend({
        type: "session.update",
        session: {
          modalities: ["text", "audio"],
          input_audio_format: INPUT_AUDIO_FORMAT,
          output_audio_format: INPUT_AUDIO_FORMAT,
          turn_detection: { type: "server_vad" },
          // Keep this short — you can harden later
          instructions:
            "You are a live call copilot. Provide short, actionable suggested replies for the human agent. Do not mention system messages.",
        },
      });

      broadcastToDashboards({ type: "openai_status", status: "connected" });
    });

    openaiWs.on("message", (data) => {
      const msg = safeJsonParse(data.toString());
      if (!msg) return;

      // Suggested response text deltas
      if (msg.type === "response.output_text.delta") {
        broadcastToDashboards({ type: "agent_suggestion", text: msg.delta || "" });
      }

      // Live transcript deltas
      if (msg.type === "conversation.transcription.delta") {
        broadcastToDashboards({ type: "transcript", text: msg.delta || "" });
      }

      // Useful debug signals (optional)
      if (msg.type === "error") {
        broadcastToDashboards({
          type: "openai_status",
          status: "error",
          message: msg.error?.message || "unknown_error",
        });
        console.error("[OpenAI] error event:", msg);
      }
    });

    openaiWs.on("close", (code, reason) => {
      openaiReady = false;
      console.warn("[OpenAI] closed", code, reason?.toString?.() || "");
      broadcastToDashboards({
        type: "openai_status",
        status: "closed",
        code,
        reason: reason?.toString?.() || "",
      });
    });

    openaiWs.on("error", (err) => {
      openaiReady = false;
      console.error("[OpenAI] ws error:", err?.message || err);
      broadcastToDashboards({
        type: "openai_status",
        status: "ws_error",
        message: String(err?.message || err),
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
      broadcastToDashboards({ type: "twilio_status", status: "start", streamSid: msg.start?.streamSid });
      return;
    }

    if (msg.event === "media") {
      // Forward audio payload to OpenAI
      if (openaiReady) {
        openaiSend({ type: "input_audio_buffer.append", audio: msg.media?.payload || "" });
      }
      return;
    }

    if (msg.event === "stop") {
      broadcastToDashboards({ type: "twilio_status", status: "stop" });
      try { openaiWs?.close(); } catch {}
      return;
    }
  });

  twilioWs.on("close", () => {
    console.log("[Twilio] stream closed");
    try { openaiWs?.close(); } catch {}
  });

  twilioWs.on("error", (err) => {
    console.error("[Twilio] ws error:", err?.message || err);
    try { openaiWs?.close(); } catch {}
  });
});

// -------------------- START --------------------
server.listen(PORT, () => {
  console.log(`HTTP listening on ${PORT}`);
  console.log(`Health: /health`);
  console.log(`Dashboard: /dashboard`);
  console.log(`Twilio WS: /stream`);
});

// -------------------- DASHBOARD UI --------------------
function getDashboardHtml() {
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
</style>
</head>
<body>
  <h2>Live Call Assist <span id="status" class="pill">connecting…</span></h2>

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
  const statusEl = document.getElementById("status");
  const transcriptEl = document.getElementById("transcript");
  const agentEl = document.getElementById("agent");

  const wsUrl =
    (location.protocol === "https:" ? "wss://" : "ws://") +
    location.host +
    "/dashboard-ws" +
    (location.search || "");

  const ws = new WebSocket(wsUrl);

  ws.onopen = () => statusEl.textContent = "connected";
  ws.onclose = () => statusEl.textContent = "closed";
  ws.onerror = () => statusEl.textContent = "error";

  ws.onmessage = (e) => {
    const msg = JSON.parse(e.data);

    if (msg.type === "transcript") {
      transcriptEl.value += (msg.text || "");
      transcriptEl.scrollTop = transcriptEl.scrollHeight;
    }

    if (msg.type === "agent_suggestion") {
      agentEl.value += (msg.text || "");
      agentEl.scrollTop = agentEl.scrollHeight;
    }

    if (msg.type === "openai_status") {
      statusEl.textContent = "openai: " + msg.status;
    }

    if (msg.type === "twilio_status") {
      statusEl.textContent = "twilio: " + msg.status;
    }
  };
</script>
</body>
</html>`;
}
