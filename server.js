// server.js
import express from "express";
import http from "http";
import { WebSocketServer, WebSocket } from "ws";

const PORT = process.env.PORT || 10000;

// REQUIRED env vars on Render:
// - OPENAI_API_KEY
// - DASHBOARD_TOKEN (must match what you type in /dashboard)
// OPTIONAL:
// - OPENAI_MODEL (defaults below)

const OPENAI_API_KEY = process.env.OPENAI_API_KEY;
const DASHBOARD_TOKEN = process.env.DASHBOARD_TOKEN || "any-string-you-want";
const OPENAI_MODEL = process.env.OPENAI_MODEL || "gpt-realtime-2025-08-25";

if (!OPENAI_API_KEY) {
  console.error("Missing OPENAI_API_KEY env var");
  process.exit(1);
}

const app = express();
const server = http.createServer(app);
const wss = new WebSocketServer({ server });

/**
 * Simple shared state for demo
 */
const globalState = {
  // Twilio side
  twilioWs: null,
  activeCallSid: null,
  activeStreamSid: null,

  // OpenAI side
  openaiWs: null,

  // Dashboard(s)
  dashboards: new Set(),

  // Reset trigger
  forceReset: false,
};

function broadcast(obj) {
  const msg = JSON.stringify(obj);
  for (const ws of globalState.dashboards) {
    if (ws.readyState === WebSocket.OPEN) ws.send(msg);
  }
}

function safeClose(ws, code = 1000, reason = "") {
  try {
    if (ws && ws.readyState === WebSocket.OPEN) ws.close(code, reason);
  } catch {}
}

function connectOpenAIRealtime() {
  // If already connected, skip
  if (globalState.openaiWs && globalState.openaiWs.readyState === WebSocket.OPEN) {
    return globalState.openaiWs;
  }

  const ws = new WebSocket("wss://api.openai.com/v1/realtime?model=" + encodeURIComponent(OPENAI_MODEL), {
    headers: {
      Authorization: `Bearer ${OPENAI_API_KEY}`,
      "OpenAI-Beta": "realtime=v1",
    },
  });

  globalState.openaiWs = ws;

  let responseInFlight = false;

  ws.on("open", () => {
    broadcast({ type: "openai_status", text: `connected (${OPENAI_MODEL})` });

    // Session config: set transcription on + reasonable defaults
    ws.send(
      JSON.stringify({
        type: "session.update",
        session: {
          modalities: ["text"],
          input_audio_transcription: { model: "gpt-4o-mini-transcribe" },
          // IMPORTANT: minimum enforced by API (you hit this earlier)
          temperature: 0.6,
        },
      })
    );
  });

  // =========================
  // ✅ ONLY CHANGED SECTION
  // =========================
  ws.on("message", (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString("utf8"));
    } catch {
      return;
    }

    // Persistent per-connection state kept on globalState so we don't have to add new top-level vars.
    globalState._pendingResponseCreate ??= false;
    globalState._queuedTranscript ??= null;

    // If your server gets stuck in "active response", hard reset it (wired to the Reset Call button).
    if (globalState.forceReset) {
      globalState.forceReset = false;
      responseInFlight = false;
      globalState._pendingResponseCreate = false;
      globalState._queuedTranscript = null;
      try {
        ws.send(JSON.stringify({ type: "response.cancel" }));
      } catch {}
    }

    // ---------- Error handling ----------
    if (msg.type === "error") {
      const code = msg.error?.code;
      const message = msg.error?.message || JSON.stringify(msg);
      broadcast({ type: "openai_error", text: message });

      // You tried to create a response while one is still running.
      // Fix: cancel current + queue a new create after we get response.done.
      if (code === "conversation_already_has_active_response") {
        globalState._pendingResponseCreate = true;
        try {
          ws.send(JSON.stringify({ type: "response.cancel" }));
        } catch {}
      }
      return;
    }

    // ---------- Transcript ----------
    if (msg.type === "conversation.item.input_audio_transcription.completed") {
      const text = (msg.transcript || "").trim();
      if (!text) return;

      broadcast({ type: "transcript", text });

      // Always keep the most recent transcript; if a response is running, we'll run it next.
      globalState._queuedTranscript = text;

      if (!responseInFlight) {
        responseInFlight = true;
        globalState._pendingResponseCreate = false;

        broadcast({ type: "suggestion_reset" });

        ws.send(
          JSON.stringify({
            type: "response.create",
            response: {
              modalities: ["text"],
              instructions:
                "You draft what the HUMAN agent should say next. " +
                "Write 1–3 sentences. Be direct. Ask ONE clarifying question only if needed. " +
                "No disclaimers, no mention of being an AI. Caller said: " +
                JSON.stringify(text),
            },
          })
        );
      } else {
        globalState._pendingResponseCreate = true;
      }
      return;
    }

    // ---------- Response stream ----------
    if (msg.type === "response.created") {
      broadcast({ type: "suggestion_reset" });
      return;
    }

    if (msg.type === "response.output_text.delta") {
      if (typeof msg.delta === "string" && msg.delta.length) {
        broadcast({ type: "suggestion", text: msg.delta });
      }
      return;
    }

    // ---------- Response done / unlock ----------
    if (
      msg.type === "response.done" ||
      msg.type === "response.completed" ||
      msg.type === "response.failed" ||
      msg.type === "response.cancelled"
    ) {
      responseInFlight = false;

      // If we queued a transcript while the previous response was running, run it now.
      if (globalState._pendingResponseCreate && globalState._queuedTranscript) {
        const latest = globalState._queuedTranscript;
        globalState._pendingResponseCreate = false;
        responseInFlight = true;

        broadcast({ type: "suggestion_reset" });

        try {
          ws.send(
            JSON.stringify({
              type: "response.create",
              response: {
                modalities: ["text"],
                instructions:
                  "You draft what the HUMAN agent should say next. " +
                  "Write 1–3 sentences. Be direct. Ask ONE clarifying question only if needed. " +
                  "No disclaimers, no mention of being an AI. Caller said: " +
                  JSON.stringify(latest),
              },
            })
          );
        } catch (e) {
          responseInFlight = false;
          broadcast({
            type: "openai_error",
            text: "Failed to send response.create: " + (e?.message || String(e)),
          });
        }
      }
      return;
    }

    // (Optional) uncomment to see any other OpenAI events:
    // broadcast({ type: "openai_event", text: JSON.stringify(msg) });
  });
  // =========================
  // ✅ END CHANGED SECTION
  // =========================

  ws.on("close", (code) => {
    broadcast({ type: "openai_status", text: `closed (${code})` });
  });

  ws.on("error", (err) => {
    broadcast({ type: "openai_status", text: `error: ${err?.message || String(err)}` });
  });

  return ws;
}

/**
 * Dashboard endpoint (browser connects here)
 * Example:
 *   wss://do-voice-stream.onrender.com/dashboard-ws?token=any-string-you-want
 */
wss.on("connection", (ws, req) => {
  const url = new URL(req.url, "http://localhost");
  const path = url.pathname;

  // Dashboard WebSocket
  if (path === "/dashboard-ws") {
    const token = url.searchParams.get("token") || "";
    if (token !== DASHBOARD_TOKEN) {
      ws.close(1008, "Invalid token");
      return;
    }

    globalState.dashboards.add(ws);
    ws.send(JSON.stringify({ type: "dashboard_status", text: "connected" }));

    ws.on("message", (raw) => {
      let msg;
      try {
        msg = JSON.parse(raw.toString("utf8"));
      } catch {
        return;
      }

      // reset call button
      if (msg.type === "reset_call") {
        globalState.forceReset = true;

        // close Twilio side
        safeClose(globalState.twilioWs, 1000, "reset");
        globalState.twilioWs = null;
        globalState.activeCallSid = null;
        globalState.activeStreamSid = null;

        // close OpenAI side
        safeClose(globalState.openaiWs, 1000, "reset");
        globalState.openaiWs = null;

        broadcast({ type: "call_status", text: "reset" });
      }
    });

    ws.on("close", () => {
      globalState.dashboards.delete(ws);
    });

    return;
  }

  // Twilio Media Stream WebSocket
  if (path === "/stream") {
    globalState.twilioWs = ws;
    broadcast({ type: "twilio_status", text: "stream connected" });

    // ensure OpenAI connected
    const openaiWs = connectOpenAIRealtime();

    ws.on("message", (data) => {
      let msg;
      try {
        msg = JSON.parse(data.toString("utf8"));
      } catch {
        return;
      }

      if (msg.event === "start") {
        const streamSid = msg.start?.streamSid;
        const callSid = msg.start?.callSid;
        globalState.activeStreamSid = streamSid;
        globalState.activeCallSid = callSid;

        broadcast({ type: "call_status", text: `start streamSid=${streamSid} callSid=${callSid}` });
      }

      if (msg.event === "media") {
        const payload = msg.media?.payload;
        if (!payload) return;

        if (openaiWs && openaiWs.readyState === WebSocket.OPEN) {
          openaiWs.send(
            JSON.stringify({
              type: "input_audio_buffer.append",
              audio: payload,
            })
          );
        }
      }

      if (msg.event === "stop") {
        broadcast({ type: "call_status", text: "stop" });
        safeClose(openaiWs, 1000, "call stop");
      }
    });

    ws.on("close", () => {
      broadcast({ type: "twilio_status", text: "ws closed" });
      globalState.twilioWs = null;
      globalState.activeCallSid = null;
      globalState.activeStreamSid = null;
    });

    return;
  }

  ws.close(1008, "Unknown endpoint");
});

// Simple HTTP routes
app.get("/health", (_req, res) => res.status(200).send("ok"));

app.get("/dashboard", (_req, res) => {
  // very basic dashboard
  res.setHeader("Content-Type", "text/html; charset=utf-8");
  res.end(`<!doctype html>
<html>
  <head>
    <meta charset="utf-8" />
    <title>Live Call Assist</title>
    <style>
      body { font-family: Arial, sans-serif; padding: 24px; }
      .pill { display: inline-block; padding: 6px 10px; border-radius: 12px; margin-right: 8px; }
      .ok { background: #d1fae5; }
      .bad { background: #fee2e2; }
      textarea { width: 48%; height: 420px; }
      .row { display: flex; gap: 18px; }
    </style>
  </head>
  <body>
    <h1>Live Call Assist</h1>

    <label>Dashboard WS token:&nbsp;</label>
    <input id="token" value="any-string-you-want" style="width:260px" />
    <button id="connect">Connect</button>
    <button id="reset">Reset Call</button>
    <div style="margin-top:10px; margin-bottom:14px;">
      <span id="dash" class="pill bad">dashboard: closed</span>
      <span id="twilio" class="pill bad">twilio: closed</span>
      <span id="openai" class="pill bad">openai: closed</span>
    </div>
    <div id="call" style="margin-bottom:14px;">No active call</div>

    <div class="row">
      <div style="width:48%">
        <h3>Transcript (live)</h3>
        <textarea id="transcript" readonly></textarea>
      </div>
      <div style="width:48%">
        <h3>Suggested Agent Response (live)</h3>
        <textarea id="suggestion" readonly></textarea>
      </div>
    </div>

    <script>
      let ws;

      const dashPill = document.getElementById("dash");
      const twilioPill = document.getElementById("twilio");
      const openaiPill = document.getElementById("openai");
      const callDiv = document.getElementById("call");
      const transcriptBox = document.getElementById("transcript");
      const suggestionBox = document.getElementById("suggestion");

      function setPill(el, ok, text) {
        el.className = "pill " + (ok ? "ok" : "bad");
        el.textContent = text;
      }

      document.getElementById("connect").onclick = () => {
        const token = document.getElementById("token").value.trim();
        if (!token) return alert("Enter token");

        if (ws) ws.close();

        ws = new WebSocket("wss://" + location.host + "/dashboard-ws?token=" + encodeURIComponent(token));

        ws.onopen = () => setPill(dashPill, true, "dashboard: connected");
        ws.onclose = () => setPill(dashPill, false, "dashboard: closed");

        ws.onmessage = (ev) => {
          let msg;
          try { msg = JSON.parse(ev.data); } catch { return; }

          if (msg.type === "twilio_status") {
            setPill(twilioPill, msg.text.includes("connected"), "twilio: " + (msg.text.includes("connected") ? "connected" : "closed"));
          }
          if (msg.type === "openai_status") {
            const ok = msg.text.startsWith("connected");
            setPill(openaiPill, ok, "openai: " + msg.text);
          }
          if (msg.type === "call_status") {
            callDiv.textContent = msg.text.includes("start") ? msg.text : "No active call";
            transcriptBox.value += "\\n--- " + msg.text + " ---\\n";
          }
          if (msg.type === "transcript") {
            transcriptBox.value += msg.text + "\\n";
            transcriptBox.scrollTop = transcriptBox.scrollHeight;
          }
          if (msg.type === "suggestion_reset") {
            suggestionBox.value = "";
          }
          if (msg.type === "suggestion") {
            suggestionBox.value += msg.text;
            suggestionBox.scrollTop = suggestionBox.scrollHeight;
          }
          if (msg.type === "openai_error") {
            transcriptBox.value += "\\n[openai_error] " + msg.text + "\\n";
            transcriptBox.scrollTop = transcriptBox.scrollHeight;
          }
        };
      };

      document.getElementById("reset").onclick = () => {
        if (!ws || ws.readyState !== 1) return;
        ws.send(JSON.stringify({ type: "reset_call" }));
      };
    </script>
  </body>
</html>`);
});

server.listen(PORT, () => {
  console.log("BOOT_do-voice-stream_FIXED");
  console.log(`PORT: ${PORT}`);
  console.log(`OPENAI_MODEL: ${OPENAI_MODEL}`);
  console.log(`Health: /health`);
  console.log(`Dashboard: /dashboard`);
  console.log(`Twilio WS: /stream`);
  console.log(`HTTP listening on ${PORT}`);
});
