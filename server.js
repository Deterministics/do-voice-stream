import express from "express";
import http from "http";
import WebSocket, { WebSocketServer } from "ws";

// ----------------------------
// Config
// ----------------------------
const PORT = process.env.PORT || 3000;

// If someone sets OPENAI_MODEL to a dead/old name, we hard-override to valid Realtime models.
// Per OpenAI Realtime WebSocket docs, the model in the URL should be "gpt-realtime". :contentReference[oaicite:1]{index=1}
const RAW_OPENAI_MODEL = (process.env.OPENAI_MODEL || "").trim();
const OPENAI_MODEL =
  RAW_OPENAI_MODEL === "gpt-realtime" || RAW_OPENAI_MODEL === "gpt-realtime-mini"
    ? RAW_OPENAI_MODEL
    : "gpt-realtime"; // safe default

const OPENAI_API_KEY = (process.env.OPENAI_API_KEY || "").trim();
if (!OPENAI_API_KEY) {
  console.warn("[BOOT] OPENAI_API_KEY is missing. OpenAI WS will fail until you set it.");
}

const OPENAI_WS_URL = `wss://api.openai.com/v1/realtime?model=${encodeURIComponent(OPENAI_MODEL)}`;

// Used only to protect /dashboard websocket feed (your simple token gate)
const DASHBOARD_TOKEN = (process.env.DASHBOARD_TOKEN || "any-string-you-want").trim();

// ----------------------------
// App + server
// ----------------------------
const app = express();
const server = http.createServer(app);

// basic health
app.get("/health", (req, res) => {
  res.json({
    ok: true,
    model: OPENAI_MODEL,
    hasOpenAIKey: Boolean(OPENAI_API_KEY),
    ts: new Date().toISOString(),
  });
});

// ----------------------------
// WebSocket servers
//   1) Twilio Media Stream:   ws://.../stream
//   2) Dashboard feed:        ws://.../dashboard-ws?token=...
// ----------------------------
const wss = new WebSocketServer({ noServer: true });

// Track dashboards so we can broadcast transcript + statuses
const dashboards = new Set();

function safeSend(ws, obj) {
  try {
    if (ws && ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(obj));
  } catch {}
}

function broadcastToDashboards(obj) {
  for (const ws of dashboards) safeSend(ws, obj);
}

// ----------------------------
// OpenAI Realtime WS helper
// ----------------------------
function connectOpenAIRealtime({ callSid, streamSid }) {
  const headers = {
    Authorization: `Bearer ${OPENAI_API_KEY}`,
  };

  const openaiWs = new WebSocket(OPENAI_WS_URL, { headers });

  openaiWs.on("open", () => {
    console.log(`[OPENAI] connected model=${OPENAI_MODEL} callSid=${callSid} streamSid=${streamSid}`);

    // Configure session for transcription.
    // (We’re not doing TTS here, just text transcript + optional agent suggestions.)
    // If you want responses, we can add response.create later.
    const sessionUpdate = {
      type: "session.update",
      session: {
        // Twilio media stream is G.711 u-law @ 8kHz
        input_audio_format: "g711_ulaw",

        // Turn detection helps the server decide when speech ends
        turn_detection: { type: "server_vad" },

        // Ask for transcription events
        input_audio_transcription: {
          // keep your existing transcribe model name if it’s working in your account
          model: "gpt-4o-mini-transcribe",
        },

        // Only need text events back
        modalities: ["text"],
      },
    };

    openaiWs.send(JSON.stringify(sessionUpdate));

    broadcastToDashboards({
      type: "openai.connected",
      callSid,
      streamSid,
      model: OPENAI_MODEL,
    });
  });

  openaiWs.on("message", (raw) => {
    let evt;
    try {
      evt = JSON.parse(raw.toString());
    } catch {
      return;
    }

    // You can uncomment this to see every event (it’s noisy)
    // console.log("[OPENAI EVT]", evt.type);

    // Transcription results
    if (evt.type === "conversation.item.input_audio_transcription.completed") {
      const text = evt?.transcript || "";
      if (text) {
        broadcastToDashboards({
          type: "transcript",
          callSid,
          streamSid,
          text,
          ts: new Date().toISOString(),
        });
      }
      return;
    }

    // Useful debug if OpenAI sends an error event
    if (evt.type === "error") {
      console.error("[OPENAI error event]", evt);
      broadcastToDashboards({
        type: "openai.error_event",
        callSid,
        streamSid,
        error: evt,
      });
      return;
    }
  });

  openaiWs.on("close", (code, reasonBuf) => {
    const reason = reasonBuf ? reasonBuf.toString() : "";
    console.error(`[OPENAI] closed code=${code} reason=${reason || "(none)"} callSid=${callSid}`);

    broadcastToDashboards({
      type: "openai.closed",
      callSid,
      streamSid,
      code,
      reason,
    });
  });

  openaiWs.on("error", (err) => {
    console.error("[OPENAI] ws error:", err?.message || err);
    broadcastToDashboards({
      type: "openai.ws_error",
      callSid,
      streamSid,
      message: err?.message || String(err),
    });
  });

  return openaiWs;
}

// ----------------------------
// Twilio stream handling
// ----------------------------
function handleTwilioStream(ws) {
  // Per-call state
  let callSid = null;
  let streamSid = null;
  let openaiWs = null;

  ws.on("message", (msg) => {
    let data;
    try {
      data = JSON.parse(msg.toString());
    } catch {
      return;
    }

    // Twilio Media Stream events: start, media, stop
    if (data.event === "start") {
      callSid = data?.start?.callSid || null;
      streamSid = data?.start?.streamSid || null;

      console.log(`[TWILIO] start callSid=${callSid} streamSid=${streamSid}`);

      broadcastToDashboards({
        type: "call.start",
        callSid,
        streamSid,
        ts: new Date().toISOString(),
      });

      // Connect to OpenAI ONLY after Twilio start
      openaiWs = connectOpenAIRealtime({ callSid, streamSid });
      return;
    }

    if (data.event === "media") {
      // Twilio sends base64 audio payload (mulaw bytes)
      const payload = data?.media?.payload;
      if (!payload) return;

      // If OpenAI WS isn’t open yet, drop audio (no buffering)
      if (!openaiWs || openaiWs.readyState !== WebSocket.OPEN) return;

      // Append audio into OpenAI input buffer
      openaiWs.send(
        JSON.stringify({
          type: "input_audio_buffer.append",
          audio: payload,
        })
      );
      return;
    }

    if (data.event === "stop") {
      console.log(`[TWILIO] stop callSid=${callSid} streamSid=${streamSid}`);
      broadcastToDashboards({
        type: "call.stop",
        callSid,
        streamSid,
        ts: new Date().toISOString(),
      });

      try {
        if (openaiWs && openaiWs.readyState === WebSocket.OPEN) openaiWs.close();
      } catch {}
      openaiWs = null;
      return;
    }
  });

  ws.on("close", () => {
    try {
      if (openaiWs && openaiWs.readyState === WebSocket.OPEN) openaiWs.close();
    } catch {}
  });
}

// ----------------------------
// Dashboard WS handling
// ----------------------------
function handleDashboard(ws, req) {
  const url = new URL(req.url, `http://${req.headers.host}`);
  const token = (url.searchParams.get("token") || "").trim();

  if (token !== DASHBOARD_TOKEN) {
    safeSend(ws, { type: "auth.error", message: "invalid token" });
    ws.close();
    return;
  }

  dashboards.add(ws);
  safeSend(ws, { type: "auth.ok" });

  ws.on("close", () => dashboards.delete(ws));
}

// ----------------------------
// Upgrade router
// ----------------------------
server.on("upgrade", (req, socket, head) => {
  const { url } = req;

  // Twilio stream endpoint
  if (url && url.startsWith("/stream")) {
    wss.handleUpgrade(req, socket, head, (ws) => {
      handleTwilioStream(ws);
    });
    return;
  }

  // Dashboard websocket endpoint (if your frontend uses it)
  if (url && url.startsWith("/dashboard-ws")) {
    wss.handleUpgrade(req, socket, head, (ws) => {
      handleDashboard(ws, req);
    });
    return;
  }

  socket.destroy();
});

// ----------------------------
// Start
// ----------------------------
server.listen(PORT, () => {
  console.log(`[BOOT] listening on ${PORT}`);
  console.log(`[BOOT] OPENAI_WS_URL=${OPENAI_WS_URL}`);
  if (RAW_OPENAI_MODEL && RAW_OPENAI_MODEL !== OPENAI_MODEL) {
    console.warn(`[BOOT] OPENAI_MODEL "${RAW_OPENAI_MODEL}" is invalid for Realtime WS, forcing "${OPENAI_MODEL}"`);
  }
});
