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
const OPENAI_MODEL = process.env.OPENAI_MODEL || "gpt-4o-realtime-preview";

if (!OPENAI_API_KEY) {
  console.warn("[WARN] OPENAI_API_KEY is not set. OpenAI connection will fail.");
}

const app = express();
const server = http.createServer(app);

// One WS server for the dashboard (agent UI)
const dashboardWss = new WebSocketServer({ noServer: true });
// One WS server for Twilio Media Streams
const twilioWss = new WebSocketServer({ noServer: true });

const dashboardClients = new Set();

// Global status
const globalState = {
  dashboardClients: 0,
  twilioConnected: false,
  openaiConnected: false,
  forceReset: false,
};

function broadcast(payload) {
  const str = JSON.stringify(payload);
  for (const ws of dashboardClients) {
    if (ws.readyState === WebSocket.OPEN) ws.send(str);
  }
}

function sendStatus() {
  globalState.dashboardClients = dashboardClients.size;
  broadcast({
    type: "status",
    dashboardClients: globalState.dashboardClients,
    twilioConnected: globalState.twilioConnected,
    openaiConnected: globalState.openaiConnected,
  });
}

// --------------------
// HTTP routes
// --------------------
app.get("/health", (req, res) => res.status(200).send("ok"));

app.get("/dashboard", (req, res) => {
  // Simple static HTML (no build step) so Render deploy stays easy.
  // Type token then connect.
  const html = `<!doctype html>
<html>
<head>
  <meta charset="utf-8"/>
  <title>Live Call Assist</title>
  <style>
    body { font-family: Arial, sans-serif; padding: 16px; background: #0b0f18; color: #e7ecff; }
    .row { display: flex; gap: 16px; margin-top: 12px; }
    .card { background: #121a2b; border: 1px solid #22304f; border-radius: 10px; padding: 12px; flex: 1; }
    .pill { display: inline-block; padding: 6px 10px; border-radius: 999px; font-size: 12px; margin-right: 8px; border: 1px solid #2a3a62; }
    .ok { background: #10311f; color: #a9f7c2; border-color: #1b7a3c; }
    .bad { background: #2d1020; color: #ffb3c2; border-color: #8b2b47; }
    textarea { width: 100%; height: 55vh; resize: vertical; background: #0b0f18; color: #e7ecff; border: 1px solid #22304f; border-radius: 10px; padding: 10px; }
    input { background: #0b0f18; color: #e7ecff; border: 1px solid #22304f; border-radius: 10px; padding: 10px; width: 360px; }
    button { background: #2b6cff; color: white; border: none; border-radius: 10px; padding: 10px 14px; cursor: pointer; }
    .logs { font-size: 12px; opacity: 0.9; white-space: pre-wrap; }
  </style>
</head>
<body>
  <h2>Deterministic Outcomes — Live Call Assist</h2>

  <div>
    <span id="pillDash" class="pill bad">dashboard: disconnected</span>
    <span id="pillTwilio" class="pill bad">twilio: disconnected</span>
    <span id="pillOpenAI" class="pill bad">openai: disconnected</span>
  </div>

  <div style="margin-top: 12px;">
    <input id="token" placeholder="DASHBOARD_TOKEN" />
    <button id="connectBtn">Connect</button>
    <button id="resetBtn">Force Reset</button>
  </div>

  <div class="row">
    <div class="card">
      <h3>Transcript (live)</h3>
      <textarea id="transcript" readonly></textarea>
    </div>
    <div class="card">
      <h3>Suggested Agent Response (live)</h3>
      <textarea id="suggestion" readonly></textarea>
    </div>
  </div>

  <div class="card" style="margin-top: 12px;">
    <h3>Logs</h3>
    <div id="logs" class="logs"></div>
  </div>

<script>
  const pillDash = document.getElementById("pillDash");
  const pillTwilio = document.getElementById("pillTwilio");
  const pillOpenAI = document.getElementById("pillOpenAI");
  const transcriptEl = document.getElementById("transcript");
  const suggestionEl = document.getElementById("suggestion");
  const logsEl = document.getElementById("logs");
  const tokenEl = document.getElementById("token");

  let ws;

  function setPill(el, ok, label) {
    el.className = "pill " + (ok ? "ok" : "bad");
    el.textContent = label + ": " + (ok ? "connected" : "disconnected");
  }

  function log(line) {
    logsEl.textContent += line + "\\n";
    logsEl.scrollTop = logsEl.scrollHeight;
  }

  document.getElementById("connectBtn").onclick = () => {
    const token = tokenEl.value.trim();
    if (!token) return alert("Enter DASHBOARD_TOKEN");

    if (ws && ws.readyState === WebSocket.OPEN) ws.close();

    const url = (location.protocol === "https:" ? "wss://" : "ws://") + location.host + "/dashboard/ws?token=" + encodeURIComponent(token);
    ws = new WebSocket(url);

    ws.onopen = () => {
      setPill(pillDash, true, "dashboard");
      log("[dashboard] connected");
    };

    ws.onclose = () => {
      setPill(pillDash, false, "dashboard");
      log("[dashboard] closed");
    };

    ws.onmessage = (ev) => {
      let msg;
      try { msg = JSON.parse(ev.data); } catch { return; }

      if (msg.type === "status") {
        setPill(pillTwilio, !!msg.twilioConnected, "twilio");
        setPill(pillOpenAI, !!msg.openaiConnected, "openai");
        return;
      }

      if (msg.type === "log") {
        log(msg.text);
        return;
      }

      if (msg.type === "openai_error") {
        log("[openai_error] " + msg.text);
        return;
      }

      if (msg.type === "transcript") {
        transcriptEl.value += (transcriptEl.value ? "\\n" : "") + msg.text;
        transcriptEl.scrollTop = transcriptEl.scrollHeight;
        return;
      }

      if (msg.type === "suggestion") {
        suggestionEl.value += msg.text;
        suggestionEl.scrollTop = suggestionEl.scrollHeight;
        return;
      }

      if (msg.type === "suggestion_reset") {
        suggestionEl.value = "";
        return;
      }
    };
  };

  document.getElementById("resetBtn").onclick = async () => {
    try {
      await fetch("/force-reset", { method: "POST" });
      log("[ui] force reset requested");
      suggestionEl.value = "";
    } catch (e) {
      log("[ui] force reset failed: " + (e?.message || e));
    }
  };
</script>
</body>
</html>`;
  res.status(200).send(html);
});

app.post("/force-reset", express.json(), (req, res) => {
  globalState.forceReset = true;
  broadcast({ type: "log", text: "[UI] force reset set" });
  broadcast({ type: "suggestion_reset" });
  res.status(200).json({ ok: true });
});

// --------------------
// Start server
// --------------------
server.listen(PORT, () => {
  console.log(`HTTP listening on ${PORT}`);
});

// --------------------
// OpenAI Realtime connector
// --------------------
function connectOpenAIRealtime() {
  const url = `wss://api.openai.com/v1/realtime?model=${encodeURIComponent(OPENAI_MODEL)}`;

  const ws = new WebSocket(url, {
    headers: {
      Authorization: `Bearer ${OPENAI_API_KEY}`,
      "OpenAI-Beta": "realtime=v1",
    },
  });

  let responseInFlight = false;

  // NEW: used to dedupe + debounce transcription triggers
  let lastTranscript = "";
  let lastCreateAt = 0;

  ws.on("open", () => {
    globalState.openaiConnected = true;
    sendStatus();
    broadcast({ type: "log", text: `[OpenAI] connected (${OPENAI_MODEL})` });

    // CRITICAL FIX:
    // temperature must be >= 0.6 (your logs prove 0.2 gets rejected)
    const sessionUpdate = {
      type: "session.update",
      session: {
        modalities: ["text"],

        // Twilio Media Streams inbound audio is typically G.711 u-law @ 8k
        input_audio_format: "g711_ulaw",

        // IMPORTANT: >= 0.6
        temperature: 0.7,

        // Turn detection helps segment speech
        turn_detection: { type: "server_vad" },

        // Enable transcription of inbound audio
        input_audio_transcription: {
          model: "gpt-4o-mini-transcribe",
        },

        // Keep responses short and usable for an agent prompt
        instructions:
          "You are a call-coach. Produce concise suggested replies for the agent. " +
          "Do not mention you are an AI. Ask one clarifying question when needed.",
      },
    };

    ws.send(JSON.stringify(sessionUpdate));
  });

  ws.on("close", (code, reason) => {
    globalState.openaiConnected = false;
    sendStatus();
    broadcast({ type: "log", text: `[OpenAI] closed ${code} ${reason || ""}` });
  });

  ws.on("error", (err) => {
    globalState.openaiConnected = false;
    sendStatus();
    broadcast({ type: "log", text: `[OpenAI] error ${err?.message || err}` });
  });

  ws.on("message", (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString("utf8"));
    } catch {
      return;
    }

    // Light event tracing (useful when suggestion output is empty)
    if (
      msg.type === "conversation.item.input_audio_transcription.completed" ||
      msg.type === "error" ||
      (typeof msg.type === "string" && msg.type.startsWith("response."))
    ) {
      broadcast({ type: "log", text: "[OpenAI evt] " + msg.type });
    }

    // If force reset requested, cancel any active response and release gate
    if (globalState.forceReset) {
      globalState.forceReset = false;
      responseInFlight = false;
      lastTranscript = "";
      lastCreateAt = 0;
      try {
        ws.send(JSON.stringify({ type: "response.cancel" }));
      } catch {}
    }

    // Broadcast OpenAI errors to dashboard
    if (msg.type === "error") {
      broadcast({
        type: "openai_error",
        text: msg.error?.message || JSON.stringify(msg),
      });

      // If OpenAI says there's already an active response, do not send another.
      if (msg.error?.code === "conversation_already_has_active_response") {
        responseInFlight = true; // it *is* active; wait for done
      }
      return;
    }

    // When transcription completes, you'll see this event
    if (msg.type === "conversation.item.input_audio_transcription.completed") {
      const text = (msg.transcript || "").trim();
      if (!text) return;

      broadcast({ type: "transcript", text });

      // Optional: clear suggestion pane at the start of a new user turn
      broadcast({ type: "suggestion_reset" });

      // Debounce + dedupe (prevents spam + concurrency errors)
      const now = Date.now();
      const isSameAsLast = text === lastTranscript;
      const tooSoon = now - lastCreateAt < 450;
      if (isSameAsLast || tooSoon) return;

      lastTranscript = text;

      if (responseInFlight) return;

      responseInFlight = true;
      lastCreateAt = now;

      // IMPORTANT FIX:
      // Ensure the model has an explicit user message item to respond to.
      try {
        ws.send(
          JSON.stringify({
            type: "conversation.item.create",
            item: {
              type: "message",
              role: "user",
              content: [{ type: "input_text", text }],
            },
          })
        );
        broadcast({ type: "log", text: "[OpenAI] conversation.item.create sent" });
      } catch (e) {
        broadcast({
          type: "log",
          text: "[OpenAI] conversation.item.create send failed: " + (e?.message || e),
        });
      }

      // Now request the coached reply
      try {
        ws.send(
          JSON.stringify({
            type: "response.create",
            response: {
              modalities: ["text"],
              instructions:
                "You are the agent's live call-coach. Reply with a suggested agent response in 1-3 sentences. " +
                "Be direct and helpful. If missing a key detail, ask exactly ONE clarifying question. " +
                "Do not mention you are an AI.",
            },
          })
        );
        broadcast({ type: "log", text: "[OpenAI] response.create sent" });
      } catch (e) {
        broadcast({
          type: "log",
          text: "[OpenAI] response.create send failed: " + (e?.message || e),
        });
        responseInFlight = false;
      }

      return;
    }

    // Stream model output text (multiple possible event shapes)
    if (
      msg.type === "response.output_text.delta" ||
      msg.type === "response.text.delta" ||
      msg.type === "response.output_item.delta" ||
      msg.type === "response.output_item.added" ||
      (typeof msg.type === "string" && msg.type.startsWith("response.") && msg.type.endsWith(".delta"))
    ) {
      let delta = "";

      if (typeof msg.delta === "string") delta = msg.delta;

      const c0 = msg?.content?.[0];
      if (!delta && typeof c0?.delta === "string") delta = c0.delta;
      if (!delta && typeof c0?.text === "string") delta = c0.text;

      const item = msg?.item;
      const ic0 = item?.content?.[0];
      if (!delta && typeof ic0?.delta === "string") delta = ic0.delta;
      if (!delta && typeof ic0?.text === "string") delta = ic0.text;

      if (delta) {
        broadcast({ type: "suggestion", text: delta });
      }
      return;
    }

    // Release gate on ANY terminal outcome
    if (
      msg.type === "response.done" ||
      msg.type === "response.completed" ||
      msg.type === "response.cancelled" ||
      msg.type === "response.failed"
    ) {
      responseInFlight = false;
      return;
    }
  });

  return ws;
}

// --------------------
// Upgrade routing
// --------------------
server.on("upgrade", (req, socket, head) => {
  const { url } = req;

  // Dashboard ws: /dashboard/ws?token=...
  if (url.startsWith("/dashboard/ws")) {
    const u = new URL(url, `http://${req.headers.host}`);
    const token = u.searchParams.get("token");

    if (token !== DASHBOARD_TOKEN) {
      socket.write("HTTP/1.1 401 Unauthorized\r\n\r\n");
      socket.destroy();
      return;
    }

    dashboardWss.handleUpgrade(req, socket, head, (ws) => {
      dashboardWss.emit("connection", ws, req);
    });
    return;
  }

  // Twilio media stream: /stream
  if (url.startsWith("/stream")) {
    twilioWss.handleUpgrade(req, socket, head, (ws) => {
      twilioWss.emit("connection", ws, req);
    });
    return;
  }

  socket.write("HTTP/1.1 404 Not Found\r\n\r\n");
  socket.destroy();
});

// Dashboard WS connections
dashboardWss.on("connection", (ws) => {
  dashboardClients.add(ws);
  sendStatus();

  ws.on("close", () => {
    dashboardClients.delete(ws);
  });
});

// Twilio WS connections
twilioWss.on("connection", (twilioWs) => {
  globalState.twilioConnected = true;
  sendStatus();
  broadcast({ type: "log", text: "[Twilio] stream connected" });

  // Connect OpenAI for this call
  const openaiWs = connectOpenAIRealtime();

  twilioWs.on("message", (data) => {
    let msg;
    try {
      msg = JSON.parse(data.toString("utf8"));
    } catch {
      return;
    }

    // Twilio Media Streams messages:
    // { event: "connected" }
    // { event: "start", start: {...} }
    // { event: "media", media: { payload: "..." } }
    // { event: "stop" }

    if (msg.event === "start") {
      broadcast({ type: "log", text: "[Twilio] --- call start ---" });
      broadcast({ type: "suggestion_reset" });
      return;
    }

    if (msg.event === "stop") {
      broadcast({ type: "log", text: "[Twilio] --- call stop ---" });
      globalState.twilioConnected = false;
      sendStatus();
      try {
        if (openaiWs && openaiWs.readyState === WebSocket.OPEN) openaiWs.close();
      } catch {}
      return;
    }

    if (msg.event === "media") {
      // Forward inbound audio frames to OpenAI Realtime
      // payload is base64 of g711_ulaw audio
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
  });

  twilioWs.on("close", () => {
    globalState.twilioConnected = false;
    sendStatus();
    broadcast({ type: "log", text: "[Twilio] stream closed" });
    try {
      if (openaiWs && openaiWs.readyState === WebSocket.OPEN) openaiWs.close();
    } catch {}
  });

  twilioWs.on("error", (err) => {
    broadcast({ type: "log", text: `[Twilio] error ${err?.message || err}` });
  });
});
