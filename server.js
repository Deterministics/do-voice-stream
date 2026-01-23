"use strict";

const http = require("http");
const url = require("url");
const WebSocket = require("ws");

const PORT = process.env.PORT || 10000;

const OPENAI_API_KEY = (process.env.OPENAI_API_KEY || "").trim();
const OPENAI_MODEL = (process.env.OPENAI_MODEL || "gpt-4o-mini-realtime-preview").trim();
const DASHBOARD_TOKEN = (process.env.DASHBOARD_TOKEN || "any-string-you-want").trim();

if (!OPENAI_API_KEY) {
  console.error("Missing env: OPENAI_API_KEY");
}

function safeJsonParse(s) {
  try { return JSON.parse(s); } catch { return null; }
}

function wsSend(ws, obj) {
  if (ws && ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(obj));
}

function nowIso() {
  return new Date().toISOString();
}

/**
 * Minimal HTTP server for /health
 */
const server = http.createServer((req, res) => {
  const { pathname } = url.parse(req.url, true);

  if (pathname === "/health") {
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify({ ok: true, ts: nowIso() }));
    return;
  }

  // tiny dashboard hint
  if (pathname === "/") {
    res.writeHead(200, { "content-type": "text/plain" });
    res.end("OK. Use /health, websocket /stream (Twilio), websocket /dashboard (UI).");
    return;
  }

  res.writeHead(404);
  res.end("Not found");
});

/**
 * WebSocket server (noServer) so we can route upgrades by path
 */
const wss = new WebSocket.Server({ noServer: true });

/**
 * Dashboard clients (browser)
 * - they connect to ws://host/dashboard?token=...
 */
const dashboardClients = new Set();

function broadcastDashboard(msg) {
  for (const ws of dashboardClients) {
    wsSend(ws, msg);
  }
}

function closeWith(ws, code, reason) {
  try { ws.close(code, reason); } catch {}
}

/**
 * Create OpenAI Realtime WS for one call
 */
function createOpenAiWs({ callSid, streamSid }) {
  const endpoint = `wss://api.openai.com/v1/realtime?model=${encodeURIComponent(OPENAI_MODEL)}`;

  const headers = {
    Authorization: `Bearer ${OPENAI_API_KEY}`,
    // Leaving this header in is harmless and helps if your account is on an older realtime gate:
    "OpenAI-Beta": "realtime=v1",
  };

  const openaiWs = new WebSocket(endpoint, { headers });

  openaiWs.on("open", () => {
    // IMPORTANT: Twilio Media Streams audio is g711_ulaw by default.
    // Tell OpenAI the exact format or transcription will be empty / error-prone.
    wsSend(openaiWs, {
      type: "session.update",
      session: {
        modalities: ["text"],
        input_audio_format: "g711_ulaw",
        input_audio_transcription: {
          model: "gpt-4o-mini-transcribe",
        },
        // Good default VAD (server-side)
        turn_detection: {
          type: "server_vad",
          // You can tune these later; keep stable for now.
          threshold: 0.5,
          prefix_padding_ms: 300,
          silence_duration_ms: 700,
        },
        // Optional: helps “suggested agent response” style outputs if you trigger response.create
        instructions:
          "You are a live call assistant for Deterministic Outcomes. Be concise. Ask 1 clarifying question at a time when needed.",
      },
    });

    broadcastDashboard({
      type: "status",
      level: "info",
      message: `openai connected (callSid=${callSid}, streamSid=${streamSid})`,
      ts: nowIso(),
    });
  });

  openaiWs.on("error", (err) => {
    broadcastDashboard({
      type: "status",
      level: "error",
      message: `openai ws error: ${err?.message || String(err)}`,
      ts: nowIso(),
    });
  });

  openaiWs.on("close", (code, reasonBuf) => {
    const reason = Buffer.isBuffer(reasonBuf) ? reasonBuf.toString("utf8") : String(reasonBuf || "");
    broadcastDashboard({
      type: "status",
      level: "warn",
      message: `openai ws closed: code=${code} reason=${reason || "(none)"}`,
      ts: nowIso(),
    });
  });

  return openaiWs;
}

/**
 * Twilio stream session state
 */
function createCallState() {
  return {
    callSid: null,
    streamSid: null,
    openaiWs: null,
    // live transcript buffer (caller)
    callerTranscript: "",
    // live assistant suggestion buffer
    assistantText: "",
    // track whether we already requested a response for the current turn
    requestedResponse: false,
  };
}

/**
 * Handle Twilio WS messages
 * Twilio sends JSON events: start, media, mark, stop
 */
function handleTwilioMessage(twilioWs, state, raw) {
  const msg = safeJsonParse(raw);
  if (!msg || !msg.event) return;

  if (msg.event === "start") {
    state.callSid = msg.start?.callSid || null;
    state.streamSid = msg.start?.streamSid || null;

    state.openaiWs = createOpenAiWs({ callSid: state.callSid, streamSid: state.streamSid });

    broadcastDashboard({
      type: "call",
      action: "start",
      callSid: state.callSid,
      streamSid: state.streamSid,
      ts: nowIso(),
    });
    return;
  }

  if (msg.event === "media") {
    const payload = msg.media?.payload;
    if (!payload || !state.openaiWs) return;

    // Append audio chunk to OpenAI input buffer
    wsSend(state.openaiWs, {
      type: "input_audio_buffer.append",
      audio: payload, // base64 from Twilio
    });

    return;
  }

  if (msg.event === "stop") {
    broadcastDashboard({
      type: "call",
      action: "stop",
      callSid: state.callSid,
      streamSid: state.streamSid,
      ts: nowIso(),
    });

    // Close OpenAI ws gracefully
    if (state.openaiWs && state.openaiWs.readyState === WebSocket.OPEN) {
      try {
        wsSend(state.openaiWs, { type: "input_audio_buffer.commit" });
      } catch {}
      try {
        state.openaiWs.close(1000, "twilio stop");
      } catch {}
    }

    return;
  }
}

/**
 * Handle OpenAI realtime events
 */
function handleOpenAiMessage(state, raw) {
  const evt = safeJsonParse(raw);
  if (!evt || !evt.type) return;

  // --- Caller transcription events (you may see one or more of these depending on account/model) ---
  if (evt.type === "conversation.item.input_audio_transcription.delta") {
    const delta = evt.delta || "";
    state.callerTranscript += delta;
    broadcastDashboard({
      type: "transcript",
      who: "caller",
      delta,
      full: state.callerTranscript,
      ts: nowIso(),
    });
    return;
  }

  if (evt.type === "conversation.item.input_audio_transcription.completed") {
    const text = evt.transcript || "";
    // Completed often repeats the full utterance; reset buffer to that
    state.callerTranscript = text;
    state.requestedResponse = false;

    broadcastDashboard({
      type: "transcript",
      who: "caller",
      delta: "",
      full: state.callerTranscript,
      ts: nowIso(),
    });

    // Trigger a suggested response once per completed caller turn
    if (state.openaiWs && state.openaiWs.readyState === WebSocket.OPEN) {
      // Ask the model for a concise “agent suggestion” based on the transcript so far.
      wsSend(state.openaiWs, {
        type: "response.create",
        response: {
          modalities: ["text"],
          instructions:
            "Draft the exact next sentence the agent should say. Keep it short and actionable.",
        },
      });
      state.requestedResponse = true;
    }

    return;
  }

  // --- Assistant response text streaming (newer event shape) ---
  if (evt.type === "response.output_text.delta") {
    const delta = evt.delta || "";
    state.assistantText += delta;
    broadcastDashboard({
      type: "assistant",
      delta,
      full: state.assistantText,
      ts: nowIso(),
    });
    return;
  }

  if (evt.type === "response.completed") {
    // response is done; keep buffer as-is
    broadcastDashboard({
      type: "assistant_done",
      full: state.assistantText,
      ts: nowIso(),
    });
    return;
  }

  // --- Useful debug / error surfacing ---
  if (evt.type === "error") {
    broadcastDashboard({
      type: "status",
      level: "error",
      message: `openai error event: ${evt.error?.message || JSON.stringify(evt.error || evt)}`,
      ts: nowIso(),
    });
    return;
  }
}

/**
 * Upgrade routing: /stream (Twilio) and /dashboard (browser UI)
 */
server.on("upgrade", (req, socket, head) => {
  const parsed = url.parse(req.url, true);
  const pathname = parsed.pathname;

  if (pathname !== "/stream" && pathname !== "/dashboard") {
    socket.destroy();
    return;
  }

  wss.handleUpgrade(req, socket, head, (ws) => {
    ws._pathname = pathname;
    ws._query = parsed.query || {};
    wss.emit("connection", ws, req);
  });
});

wss.on("connection", (ws) => {
  const pathname = ws._pathname;

  // Dashboard client
  if (pathname === "/dashboard") {
    const token = String(ws._query.token || "");
    if (!token || token !== DASHBOARD_TOKEN) {
      closeWith(ws, 1008, "unauthorized");
      return;
    }

    dashboardClients.add(ws);
    wsSend(ws, { type: "status", level: "info", message: "dashboard connected", ts: nowIso() });

    ws.on("close", () => dashboardClients.delete(ws));
    ws.on("error", () => dashboardClients.delete(ws));
    return;
  }

  // Twilio stream client
  if (pathname === "/stream") {
    const state = createCallState();

    ws.on("message", (raw) => {
      handleTwilioMessage(ws, state, raw);

      // attach OpenAI message handler once openaiWs exists
      if (state.openaiWs && !state._openaiHooked) {
        state._openaiHooked = true;

        state.openaiWs.on("message", (data) => {
          handleOpenAiMessage(state, data.toString("utf8"));
        });
      }
    });

    ws.on("close", () => {
      if (state.openaiWs && state.openaiWs.readyState === WebSocket.OPEN) {
        try { state.openaiWs.close(1000, "twilio stream closed"); } catch {}
      }
    });

    ws.on("error", () => {
      if (state.openaiWs && state.openaiWs.readyState === WebSocket.OPEN) {
        try { state.openaiWs.close(1011, "twilio stream error"); } catch {}
      }
    });

    return;
  }
});

server.listen(PORT, () => {
  console.log(`HTTP+WS server listening on ${PORT}`);
  console.log(`Model: ${OPENAI_MODEL}`);
});
