// server.js (ESM)
// Node 18+ / Render
import http from "http";
import fs from "fs";
import path from "path";
import { fileURLToPath } from "url";
import WebSocket, { WebSocketServer } from "ws";

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

// ---------- ENV ----------
const PORT = Number(process.env.PORT || 10000);

// Dashboard auth token (simple shared secret)
const DASHBOARD_TOKEN = (process.env.DASHBOARD_TOKEN || "").trim();

// OpenAI
const OPENAI_API_KEY = (process.env.OPENAI_API_KEY || "").trim();

// IMPORTANT: model names change; default to a currently-documented Realtime model.
// You can still override via OPENAI_MODEL in Render env.
const OPENAI_MODEL = (process.env.OPENAI_MODEL || "gpt-realtime-2025-08-25").trim();

// Twilio Media Streams are commonly G.711 μ-law (8k). Realtime supports g711_ulaw.
const INPUT_AUDIO_FORMAT = "g711_ulaw";

// ---------- BASIC VALIDATION ----------
function warnEnv() {
  if (!DASHBOARD_TOKEN) {
    console.warn("[WARN] DASHBOARD_TOKEN is missing. Dashboard WS auth will fail.");
  }
  if (!OPENAI_API_KEY) {
    console.warn("[WARN] OPENAI_API_KEY is missing. Realtime will fail to connect.");
  }
  if (!OPENAI_MODEL) {
    console.warn("[WARN] OPENAI_MODEL is missing. Using fallback may fail.");
  }
}
warnEnv();

// ---------- HTTP SERVER ----------
const server = http.createServer((req, res) => {
  const url = new URL(req.url, `http://${req.headers.host}`);

  // Health check
  if (url.pathname === "/") {
    res.writeHead(200, { "Content-Type": "text/plain" });
    res.end("ok\n");
    return;
  }

  // Dashboard page
  if (url.pathname === "/dashboard") {
    res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
    res.end(getDashboardHtml());
    return;
  }

  // Twilio will hit this to get TwiML (optional if you already do it elsewhere)
  if (url.pathname === "/twiml") {
    res.writeHead(200, { "Content-Type": "text/xml" });
    res.end(getTwiml(url));
    return;
  }

  res.writeHead(404, { "Content-Type": "text/plain" });
  res.end("not found\n");
});

// ---------- DASHBOARD WS (browser <-> server) ----------
const wssDashboard = new WebSocketServer({ noServer: true });

// We keep a set of connected dashboard clients
const dashboardClients = new Set();

// helper to broadcast to dashboards
function broadcastToDashboards(msgObj) {
  const s = JSON.stringify(msgObj);
  for (const ws of dashboardClients) {
    if (ws.readyState === WebSocket.OPEN) ws.send(s);
  }
}

// ---------- TWILIO WS (Twilio <-> server) ----------
const wssTwilio = new WebSocketServer({ noServer: true });

/**
 * Track active calls so the dashboard can show call state even if OpenAI drops.
 */
let activeCall = null; // { callSid, streamSid }

/**
 * OpenAI Realtime connection for the current call.
 * We keep it per-call (simplest).
 */
let openaiWs = null;

function safeClose(ws) {
  try { ws.close(); } catch {}
}

function logOpenAIClose(code, reason) {
  const reasonStr = Buffer.isBuffer(reason) ? reason.toString("utf8") : String(reason || "");
  console.error(`[OpenAI] WS closed. code=${code} reason=${reasonStr}`);
  broadcastToDashboards({ type: "openai_status", status: "closed", code, reason: reasonStr });
}

function logOpenAIError(err) {
  console.error("[OpenAI] WS error:", err?.message || err);
  broadcastToDashboards({ type: "openai_status", status: "error", message: err?.message || String(err) });
}

/**
 * Connect to OpenAI Realtime.
 * Critical fixes vs your version:
 * - Uses correct endpoint and includes required beta header
 * - Logs close codes/reasons and error payloads
 * - Sets input_audio_format=g711_ulaw and enables transcription events
 */
function connectOpenAIRealtime() {
  if (!OPENAI_API_KEY) {
    broadcastToDashboards({ type: "openai_status", status: "missing_key" });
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
    console.log(`[OpenAI] connected model=${OPENAI_MODEL}`);
    broadcastToDashboards({ type: "openai_status", status: "connected", model: OPENAI_MODEL });

    // Configure the session.
    // Server VAD: server auto-triggers responses when it detects end of speech.
    // Enable transcription events so we can fill the Transcript box.
    ws.send(JSON.stringify({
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
        input_audio_transcription: {
          model: "gpt-4o-mini-transcribe"
        }
      }
    }));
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

    // Transcription events (what you actually want in the Transcript box)
    if (msg.type === "conversation.item.input_audio_transcription.completed") {
      const text = msg?.transcription?.text || "";
      if (text) {
        broadcastToDashboards({ type: "transcript", text });
      }
      return;
    }

    // Model response streaming (suggested agent response)
    if (msg.type === "response.text.delta") {
      const delta = msg?.delta || "";
      if (delta) broadcastToDashboards({ type: "agent_delta", text: delta });
      return;
    }

    // Response ended
    if (msg.type === "response.completed") {
      broadcastToDashboards({ type: "agent_done" });
      return;
    }

    // Optional: log a couple of useful lifecycle events
    if (msg.type === "session.created" || msg.type === "session.updated") {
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

// ---------- DASHBOARD WS HANDLER ----------
wssDashboard.on("connection", (ws) => {
  dashboardClients.add(ws);

  // Immediately inform client of current status
  ws.send(JSON.stringify({ type: "dashboard_status", status: "connected" }));
  ws.send(JSON.stringify({ type: "call_state", activeCall }));
  ws.send(JSON.stringify({
    type: "openai_status",
    status: openaiWs && openaiWs.readyState === WebSocket.OPEN ? "connected" : "disconnected",
    model: OPENAI_MODEL
  }));

  ws.on("close", () => {
    dashboardClients.delete(ws);
  });

  ws.on("error", () => {
    dashboardClients.delete(ws);
  });
});

// ---------- TWILIO WS HANDLER ----------
wssTwilio.on("connection", (ws) => {
  console.log("[Twilio] stream connected");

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

      activeCall = { callSid, streamSid };
      broadcastToDashboards({ type: "call_start", activeCall });

      // (Re)connect OpenAI for this call
      if (openaiWs) safeClose(openaiWs);
      openaiWs = connectOpenAIRealtime();
      return;
    }

    if (msg.event === "media") {
      // Twilio sends base64 audio chunks
      const b64 = msg?.media?.payload;
      if (!b64) return;

      // Forward audio into OpenAI Realtime
      if (openaiWs && openaiWs.readyState === WebSocket.OPEN) {
        openaiWs.send(JSON.stringify({
          type: "input_audio_buffer.append",
          audio: b64
        }));
      } else {
        // show on dashboard that OpenAI isn't connected while Twilio audio arrives
        broadcastToDashboards({ type: "openai_status", status: "not_open_while_audio" });
      }
      return;
    }

    if (msg.event === "stop") {
      broadcastToDashboards({ type: "call_stop", activeCall });

      activeCall = null;
      if (openaiWs) safeClose(openaiWs);
      openaiWs = null;

      broadcastToDashboards({ type: "call_state", activeCall });
      return;
    }
  });

  ws.on("close", () => {
    console.log("[Twilio] stream closed");
  });

  ws.on("error", (err) => {
    console.error("[Twilio] WS error:", err?.message || err);
  });
});

// ---------- HTML ----------
function getDashboardHtml() {
  // IMPORTANT: browser must connect to /dashboard/ws with a token.
  // This is separate from Twilio.
  return `<!doctype html>
<html>
<head>
  <meta charset="utf-8" />
  <title>Live Call Assist</title>
  <style>
    body { font-family: Arial, sans-serif; padding: 20px; }
    .row { display: flex; gap: 16px; }
    .col { flex: 1; }
    textarea { width: 100%; height: 70vh; }
    .status { font-weight: bold; padding: 4px 10px; border-radius: 14px; background: #eee; display: inline-block; }
    .small { color: #555; font-size: 12px; margin-top: 6px; }
  </style>
</head>
<body>
  <h1>Live Call Assist <span id="status" class="status">disconnected</span></h1>

  <div>
    <input id="token" value="any-string-you-want" style="width: 380px;" />
    <button id="btn">Connect</button>
    <div class="small">This connects your browser to the dashboard feed. Twilio connects separately.</div>
    <div class="small" id="openaiStatus"></div>
  </div>

  <div class="row" style="margin-top: 16px;">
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
  const openaiStatusEl = document.getElementById("openaiStatus");
  const btn = document.getElementById("btn");
  const tokenEl = document.getElementById("token");
  const transcriptEl = document.getElementById("transcript");
  const agentEl = document.getElementById("agent");

  let ws;

  function setStatus(s) {
    statusEl.textContent = s;
  }

  function wsUrl(token) {
    const proto = location.protocol === "https:" ? "wss:" : "ws:";
    return proto + "//" + location.host + "/dashboard/ws?token=" + encodeURIComponent(token);
  }

  function connect() {
    if (ws && (ws.readyState === WebSocket.OPEN || ws.readyState === WebSocket.CONNECTING)) {
      try { ws.close(); } catch {}
    }

    const token = tokenEl.value.trim();
    ws = new WebSocket(wsUrl(token));

    ws.onopen = () => {
      setStatus("connected");
      openaiStatusEl.textContent = "";
    };

    ws.onclose = () => {
      setStatus("disconnected");
    };

    ws.onerror = () => {
      setStatus("disconnected");
    };

    ws.onmessage = (ev) => {
      let msg;
      try { msg = JSON.parse(ev.data); } catch { return; }

      if (msg.type === "openai_status") {
        openaiStatusEl.textContent = "OpenAI: " + (msg.status || "") + (msg.model ? (" (" + msg.model + ")") : "");
        return;
      }

      if (msg.type === "openai_error") {
        openaiStatusEl.textContent = "OpenAI ERROR: " + JSON.stringify(msg.payload);
        return;
      }

      if (msg.type === "transcript") {
        // append transcript lines
        transcriptEl.value += (transcriptEl.value ? "\\n" : "") + msg.text;
        transcriptEl.scrollTop = transcriptEl.scrollHeight;
        return;
      }

      if (msg.type === "agent_delta") {
        agentEl.value += msg.text;
        agentEl.scrollTop = agentEl.scrollHeight;
        return;
      }

      if (msg.type === "agent_done") {
        agentEl.value += "\\n\\n";
        return;
      }

      if (msg.type === "call_start") {
        agentEl.value += "\\n--- call start ---\\n";
        transcriptEl.value += "\\n--- call start ---\\n";
        return;
      }

      if (msg.type === "call_stop") {
        agentEl.value += "\\n--- call stop ---\\n\\n";
        transcriptEl.value += "\\n--- call stop ---\\n\\n";
        return;
      }
    };
  }

  btn.onclick = connect;
</script>
</body>
</html>`;
}

// Optional TwiML endpoint (use if you want Twilio to fetch it from your server)
function getTwiml(url) {
  const host = url.host; // do-voice-stream.onrender.com
  // Twilio Media Stream uses wss and your /stream route
  const streamUrl = `wss://${host}/stream`;

  return `<?xml version="1.0" encoding="UTF-8"?>
<Response>
  <Connect>
    <Stream url="${streamUrl}" />
  </Connect>
</Response>`;
}

// ---------- START ----------
server.listen(PORT, () => {
  console.log("HTTP server listening on port", PORT);
  console.log("Dashboard: http(s)://<host>/dashboard");
  console.log("Twilio WS: ws(s)://<host>/stream");
  console.log("OpenAI model:", OPENAI_MODEL);
});
