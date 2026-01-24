/* eslint-disable no-console */
/**
 * server.js
 * Node 18+ (Render)
 * Twilio Media Streams -> OpenAI Realtime WS
 * Dashboard UI + WS
 */

const http = require("http");
const WebSocket = require("ws");
const url = require("url");

// -------------------- ENV --------------------
const PORT = process.env.PORT || 10000;
const DASHBOARD_TOKEN = (process.env.DASHBOARD_TOKEN || "").trim();
const OPENAI_API_KEY = (process.env.OPENAI_API_KEY || "").trim();
const OPENAI_MODEL =
  (process.env.OPENAI_MODEL || "gpt-realtime-2025-08-25").trim();

// Twilio Media Streams default: G.711 μ-law @ 8k
const INPUT_AUDIO_FORMAT = "g711_ulaw";

// -------------------- SAFETY LOGS --------------------
console.log("BOOT: do-voice-stream");
console.log("PORT:", PORT);
console.log("MODEL:", OPENAI_MODEL);

if (!OPENAI_API_KEY) {
  console.warn("[WARN] OPENAI_API_KEY missing — realtime WS will fail.");
}
if (!DASHBOARD_TOKEN) {
  console.warn("[WARN] DASHBOARD_TOKEN missing — dashboard WS auth disabled.");
}

// -------------------- STATE --------------------
const dashboardClients = new Set();

// -------------------- HELPERS --------------------
function broadcastToDashboards(payload) {
  const msg = JSON.stringify(payload);
  for (const ws of dashboardClients) {
    if (ws.readyState === WebSocket.OPEN) {
      ws.send(msg);
    }
  }
}

function logOpenAIError(err) {
  console.error("[OpenAI WS error]", err?.message || err);
  broadcastToDashboards({
    type: "openai_status",
    status: "ws_error",
    message: String(err?.message || err),
  });
}

function logOpenAIClose(code, reason) {
  console.warn("[OpenAI WS closed]", code, reason?.toString() || "");
  broadcastToDashboards({
    type: "openai_status",
    status: "ws_closed",
    code,
    reason: reason?.toString() || "",
  });
}

// -------------------- HTTP SERVER --------------------
const server = http.createServer((req, res) => {
  const parsed = url.parse(req.url, true);

  // Health
  if (parsed.pathname === "/health") {
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify({ ok: true }));
    return;
  }

  // Dashboard UI
  if (parsed.pathname === "/dashboard" || parsed.pathname === "/dashboard/") {
    res.writeHead(200, { "content-type": "text/html; charset=utf-8" });
    res.end(getDashboardHtml());
    return;
  }

  // Default
  res.writeHead(404, { "content-type": "text/plain" });
  res.end("not found");
});

// -------------------- WS: DASHBOARD --------------------
const wssDashboard = new WebSocket.Server({ noServer: true });

// -------------------- WS: TWILIO MEDIA --------------------
const wssTwilio = new WebSocket.Server({ noServer: true });

// -------------------- UPGRADE HANDLER --------------------
server.on("upgrade", (req, socket, head) => {
  const parsed = url.parse(req.url, true);

  // Dashboard WS
  if (parsed.pathname === "/dashboard-ws") {
    if (DASHBOARD_TOKEN && parsed.query.token !== DASHBOARD_TOKEN) {
      socket.destroy();
      return;
    }

    wssDashboard.handleUpgrade(req, socket, head, (ws) => {
      wssDashboard.emit("connection", ws);
    });
    return;
  }

  // Twilio Media Stream
  if (parsed.pathname === "/stream") {
    wssTwilio.handleUpgrade(req, socket, head, (ws) => {
      wssTwilio.emit("connection", ws);
    });
    return;
  }

  socket.destroy();
});

// -------------------- DASHBOARD WS LOGIC --------------------
wssDashboard.on("connection", (ws) => {
  dashboardClients.add(ws);

  ws.send(
    JSON.stringify({
      type: "status",
      message: "Dashboard connected",
    })
  );

  ws.on("close", () => {
    dashboardClients.delete(ws);
  });
});

// -------------------- TWILIO WS LOGIC --------------------
wssTwilio.on("connection", (twilioWs) => {
  console.log("[Twilio] stream connected");

  let openaiWs = null;

  function connectOpenAI() {
    if (!OPENAI_API_KEY) return;

    openaiWs = new WebSocket(
      `wss://api.openai.com/v1/realtime?model=${OPENAI_MODEL}`,
      {
        headers: {
          Authorization: `Bearer ${OPENAI_API_KEY}`,
          "OpenAI-Beta": "realtime=v1",
        },
      }
    );

    openaiWs.on("open", () => {
      console.log("[OpenAI] connected");

      openaiWs.send(
        JSON.stringify({
          type: "session.update",
          session: {
            input_audio_format: INPUT_AUDIO_FORMAT,
            output_audio_format: INPUT_AUDIO_FORMAT,
            turn_detection: { type: "server_vad" },
            modalities: ["text", "audio"],
            instructions:
              "You are a live call copilot. Provide concise, helpful agent suggestions.",
          },
        })
      );

      broadcastToDashboards({
        type: "openai_status",
        status: "connected",
      });
    });

    openaiWs.on("message", (data) => {
      try {
        const msg = JSON.parse(data.toString());

        if (msg.type === "response.output_text.delta") {
          broadcastToDashboards({
            type: "agent_suggestion",
            text: msg.delta,
          });
        }

        if (msg.type === "conversation.transcription.delta") {
          broadcastToDashboards({
            type: "transcript",
            text: msg.delta,
          });
        }
      } catch (e) {
        console.warn("[OpenAI] bad message");
      }
    });

    openaiWs.on("error", logOpenAIError);
    openaiWs.on("close", logOpenAIClose);
  }

  connectOpenAI();

  twilioWs.on("message", (data) => {
    let msg;
    try {
      msg = JSON.parse(data.toString());
    } catch {
      return;
    }

    if (msg.event === "media" && openaiWs?.readyState === WebSocket.OPEN) {
      openaiWs.send(
        JSON.stringify({
          type: "input_audio_buffer.append",
          audio: msg.media.payload,
        })
      );
    }

    if (msg.event === "stop") {
      console.log("[Twilio] stream stopped");
      openaiWs?.close();
    }
  });

  twilioWs.on("close", () => {
    console.log("[Twilio] stream closed");
    openaiWs?.close();
  });
});

// -------------------- START --------------------
server.listen(PORT, () => {
  console.log(`HTTP server listening on ${PORT}`);
});

// -------------------- DASHBOARD HTML --------------------
function getDashboardHtml() {
  return `
<!doctype html>
<html>
<head>
<meta charset="utf-8" />
<title>Live Call Assist</title>
<style>
body { font-family: system-ui, sans-serif; margin: 20px; }
textarea { width: 100%; height: 200px; }
.row { display: flex; gap: 16px; }
.col { flex: 1; }
</style>
</head>
<body>
<h2>Live Call Assist</h2>

<div class="row">
  <div class="col">
    <h3>Transcript (live)</h3>
    <textarea id="transcript" readonly></textarea>
  </div>
  <div class="col">
    <h3>Suggested Agent Response</h3>
    <textarea id="agent" readonly></textarea>
  </div>
</div>

<script>
const ws = new WebSocket(
  (location.protocol === "https:" ? "wss://" : "ws://") +
  location.host +
  "/dashboard-ws" +
  (location.search || "")
);

ws.onmessage = (e) => {
  const msg = JSON.parse(e.data);

  if (msg.type === "transcript") {
    transcript.value += msg.text;
    transcript.scrollTop = transcript.scrollHeight;
  }

  if (msg.type === "agent_suggestion") {
    agent.value += msg.text;
    agent.scrollTop = agent.scrollHeight;
  }
};
</script>
</body>
</html>
`;
}
