"use strict";

/**
 * do-voice-stream/server.js
 *
 * Twilio Media Streams -> WebSocket (/stream)
 * Dashboard -> WebSocket (/dashboard?token=...)
 * OpenAI Realtime -> WebSocket (wss://api.openai.com/v1/realtime?model=...)
 */

const http = require("http");
const express = require("express");
const WebSocket = require("ws");

const PORT = process.env.PORT || 10000;

const DASHBOARD_TOKEN = (process.env.DASHBOARD_TOKEN || "").trim();
const OPENAI_API_KEY = (process.env.OPENAI_API_KEY || "").trim();

// IMPORTANT: default to the GA docs model
// If you keep using an old preview model name, you'll often get openai_ws_error.
const OPENAI_MODEL = (process.env.OPENAI_MODEL || "gpt-realtime").trim();

// Twilio sends PCMU (g711_ulaw) in many examples when using Media Streams.
// We'll explicitly tell OpenAI what we are sending.
const INPUT_AUDIO_FORMAT = "g711_ulaw";

if (!DASHBOARD_TOKEN) console.warn("[WARN] DASHBOARD_TOKEN is not set.");
if (!OPENAI_API_KEY) console.warn("[WARN] OPENAI_API_KEY is not set.");

const app = express();

app.get("/health", (req, res) => {
  res.json({
    ok: true,
    ts: new Date().toISOString(),
    model: OPENAI_MODEL,
  });
});

app.get("/dashboard", (req, res) => {
  // Static UI is assumed to be served elsewhere in your repo/build.
  // If you already serve HTML here, keep it. Otherwise leave this.
  res.status(200).send("OK");
});

const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

// Track dashboard clients
const dashboards = new Set();

// Track one active Twilio call (simple version)
let activeCall = null;

// --- Utilities ---
function safeJsonParse(s) {
  try {
    return JSON.parse(s);
  } catch {
    return null;
  }
}

function broadcastToDashboards(payload) {
  const msg = JSON.stringify(payload);
  for (const ws of dashboards) {
    if (ws.readyState === WebSocket.OPEN) ws.send(msg);
  }
}

function endActiveCall(reason) {
  if (!activeCall) return;
  try {
    activeCall.cleanup?.();
  } catch {}
  activeCall = null;
  broadcastToDashboards({ type: "call_status", status: "ended", reason });
}

// --- OpenAI Realtime WS ---
function connectOpenAIRealtime({ onTranscriptDelta, onAssistantDelta, onError, onClose }) {
  const url = `wss://api.openai.com/v1/realtime?model=${encodeURIComponent(OPENAI_MODEL)}`;

  const ws = new WebSocket(url, {
    headers: {
      Authorization: `Bearer ${OPENAI_API_KEY}`,
      // NOTE: Do NOT add OpenAI-Beta unless you're intentionally using legacy beta behavior.
      // GA docs: beta header was required before; GA does not require it. :contentReference[oaicite:5]{index=5}
    },
  });

  ws.on("open", () => {
    console.log("[openai] connected", { model: OPENAI_MODEL });

    // Session config (GA)
    // - type: realtime
    // - text output only (we are not asking OpenAI to speak)
    // - server_vad to automatically segment speech
    // - audio input format set for Twilio stream
    ws.send(
      JSON.stringify({
        type: "session.update",
        session: {
          type: "realtime", // GA requires explicit type (realtime vs transcription). :contentReference[oaicite:6]{index=6}
          // If you want only transcription (no AI responses), switch to "transcription".
          modalities: ["text"],
          instructions:
            "You are a real-time call assistant for Deterministic Outcomes. " +
            "1) Produce a clean live transcript of the caller. " +
            "2) Suggest short, direct agent replies. " +
            "Keep it business, technical, and concise.",
          turn_detection: {
            type: "server_vad",
          },

          // Backward/forward compatibility: some SDKs used input_audio_format,
          // GA shape is evolving; include both to be resilient.
          input_audio_format: INPUT_AUDIO_FORMAT,
          audio: {
            input: { format: INPUT_AUDIO_FORMAT },
          },
        },
      })
    );
  });

  ws.on("message", (data) => {
    const evt = safeJsonParse(data.toString("utf8"));
    if (!evt || !evt.type) return;

    // Helpful to debug model-side complaints
    if (evt.type === "error") {
      console.error("[openai] error event:", evt);
      onError?.(evt);
      return;
    }

    // --- TRANSCRIPT EVENTS ---
    // GA renamed a bunch of events. Handle both old and new names. :contentReference[oaicite:7]{index=7}

    // New: response.output_text.delta (assistant text output)
    if (evt.type === "response.output_text.delta") {
      const delta = evt.delta || "";
      if (delta) onAssistantDelta?.(delta);
      return;
    }

    // Old: response.text.delta
    if (evt.type === "response.text.delta") {
      const delta = evt.delta || "";
      if (delta) onAssistantDelta?.(delta);
      return;
    }

    // New: response.output_audio_transcript.delta (if model ever outputs audio)
    if (evt.type === "response.output_audio_transcript.delta") {
      const delta = evt.delta || "";
      if (delta) onTranscriptDelta?.(delta);
      return;
    }

    // Old: response.audio_transcript.delta
    if (evt.type === "response.audio_transcript.delta") {
      const delta = evt.delta || "";
      if (delta) onTranscriptDelta?.(delta);
      return;
    }

    // Optional: if OpenAI emits input audio transcription events in your account/model,
    // they may appear as conversation-level events. Log them so you can see real names.
    if (evt.type.includes("transcription") || evt.type.includes("input_audio")) {
      // You can tighten this once you see exact event types in logs.
      // console.log("[openai] transcription-ish event:", evt.type);
    }
  });

  ws.on("close", (code, reasonBuf) => {
    const reason = reasonBuf ? reasonBuf.toString("utf8") : "";
    console.error("[openai] closed", { code, reason });
    onClose?.({ code, reason });
  });

  ws.on("error", (err) => {
    console.error("[openai] ws error", err);
    onError?.({ type: "ws_error", message: err.message });
  });

  return ws;
}

// --- WebSocket routing (dashboard + stream) ---
wss.on("connection", (ws, req) => {
  const url = new URL(req.url, `http://${req.headers.host}`);
  const pathname = url.pathname;

  // Dashboard WS: /dashboard?token=...
  if (pathname === "/dashboard") {
    const token = (url.searchParams.get("token") || "").trim();
    if (!token || token !== DASHBOARD_TOKEN) {
      ws.close(1008, "bad_token");
      return;
    }

    dashboards.add(ws);
    ws.send(JSON.stringify({ type: "dashboard", status: "connected" }));

    ws.on("close", () => dashboards.delete(ws));
    ws.on("error", () => dashboards.delete(ws));
    return;
  }

  // Twilio Media Stream WS: /stream
  if (pathname === "/stream") {
    let openaiWs = null;

    let transcriptBuffer = "";
    let assistantBuffer = "";

    function pushTranscriptDelta(delta) {
      transcriptBuffer += delta;
      broadcastToDashboards({ type: "transcript_delta", delta });
    }

    function pushAssistantDelta(delta) {
      assistantBuffer += delta;
      broadcastToDashboards({ type: "assistant_delta", delta });
    }

    function openOpenAI() {
      openaiWs = connectOpenAIRealtime({
        onTranscriptDelta: pushTranscriptDelta,
        onAssistantDelta: pushAssistantDelta,
        onError: (e) => {
          broadcastToDashboards({ type: "call_error", source: "openai", error: e });
          // End call assistant side, Twilio may continue forwarding but your AI channel is dead.
          // If you want to keep the call going no matter what, DO NOT close the Twilio socket here.
        },
        onClose: ({ code, reason }) => {
          broadcastToDashboards({
            type: "call_error",
            source: "openai",
            error: { code, reason },
          });
        },
      });
    }

    openOpenAI();

    ws.on("message", (msg) => {
      const data = safeJsonParse(msg.toString("utf8"));
      if (!data) return;

      // Twilio Media Stream events:
      // "start", "media", "stop"
      if (data.event === "start") {
        const callSid = data.start?.callSid;
        const streamSid = data.start?.streamSid;
        activeCall = {
          callSid,
          streamSid,
          cleanup: () => {
            try {
              if (openaiWs && openaiWs.readyState === WebSocket.OPEN) openaiWs.close();
            } catch {}
          },
        };

        broadcastToDashboards({
          type: "call_status",
          status: "started",
          callSid,
          streamSid,
        });
        return;
      }

      if (data.event === "media") {
        const payload = data.media?.payload; // base64 audio
        if (!payload) return;

        // Send audio into OpenAI (handle both old and new style message names)
        if (openaiWs && openaiWs.readyState === WebSocket.OPEN) {
          openaiWs.send(
            JSON.stringify({
              type: "input_audio_buffer.append",
              audio: payload,
            })
          );

          // If you are doing VAD, OpenAI should auto-trigger responses.
          // If you find no responses, you can force a response.create periodically,
          // but start simple first.
        }
        return;
      }

      if (data.event === "stop") {
        broadcastToDashboards({ type: "call_status", status: "stopped" });
        endActiveCall("twilio_stop");
        return;
      }
    });

    ws.on("close", () => {
      // Twilio disconnected
      endActiveCall("twilio_socket_closed");
      try {
        if (openaiWs && openaiWs.readyState === WebSocket.OPEN) openaiWs.close();
      } catch {}
    });

    ws.on("error", () => {
      endActiveCall("twilio_socket_error");
      try {
        if (openaiWs && openaiWs.readyState === WebSocket.OPEN) openaiWs.close();
      } catch {}
    });

    return;
  }

  // Unknown path
  ws.close(1008, "unknown_path");
});

server.listen(PORT, () => {
  console.log(`HTTP+WS server listening on port ${PORT}`);
  console.log(`Health: http://localhost:${PORT}/health`);
});
