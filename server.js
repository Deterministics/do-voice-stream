/**
 * DO Voice Stream - FINAL (stable)
 * - No manual input_audio_buffer.commit (prevents commit_empty)
 * - Uses OpenAI server_vad (turn detection)
 * - Cancels in-flight responses before starting a new one (prevents active_response error)
 */

import express from "express";
import http from "http";
import WebSocket, { WebSocketServer } from "ws";
import crypto from "crypto";

const PORT = process.env.PORT || 10000;

const OPENAI_API_KEY = process.env.OPENAI_API_KEY;
const OPENAI_MODEL = process.env.OPENAI_MODEL || "gpt-realtime-2025-08-25";
const INPUT_AUDIO_FORMAT = process.env.INPUT_AUDIO_FORMAT || "g711_ulaw";

// dashboard auth token (simple shared secret)
const DASHBOARD_TOKEN = process.env.DASHBOARD_TOKEN || "any-string-you-want";

if (!OPENAI_API_KEY) {
  console.error("Missing OPENAI_API_KEY");
  process.exit(1);
}

const app = express();
app.use(express.json());

app.get("/health", (_req, res) => res.json({ ok: true }));

// serve your dashboard page (keep yours if you already have it)
app.get("/dashboard", (_req, res) => {
  res.setHeader("content-type", "text/html");
  res.end(`<!doctype html>
<html>
<head>
  <meta charset="utf-8" />
  <title>Live Call Assist</title>
  <style>
    body { font-family: Arial, sans-serif; margin: 24px; }
    .row { display:flex; gap:24px; }
    textarea { width:100%; height:520px; }
    .pill { display:inline-block; padding:6px 10px; border-radius:16px; margin-right:8px; }
    .ok { background:#d6f5d6; border:1px solid #58a858; }
    .bad{ background:#ffd6d6; border:1px solid #c85b5b; }
    .muted{ color:#666; font-size: 13px; margin: 6px 0 18px; }
  </style>
</head>
<body>
  <h1>Live Call Assist</h1>

  <div>
    <label>Dashboard WS token:</label>
    <input id="token" style="width:320px" value="any-string-you-want" />
    <button id="btn">Connect</button>
    <button id="reset">Reset Call</button>
    <div class="muted">If DASHBOARD_TOKEN is set on Render, you MUST paste the same value here.</div>

    <span id="pillDash" class="pill bad">dashboard: closed</span>
    <span id="pillTwilio" class="pill bad">twilio: closed</span>
    <span id="pillOpenAI" class="pill bad">openai: closed</span>
    <div id="callState" class="muted">No active call</div>
  </div>

  <div class="row">
    <div style="flex:1">
      <h3>Transcript (live)</h3>
      <textarea id="t" readonly></textarea>
    </div>
    <div style="flex:1">
      <h3>Suggested Agent Response (live)</h3>
      <textarea id="r" readonly></textarea>
    </div>
  </div>

<script>
let ws;

function setPill(el, ok, text){
  el.className = "pill " + (ok ? "ok" : "bad");
  el.textContent = text;
}

function append(id, s){
  const el = document.getElementById(id);
  el.value += s;
  el.scrollTop = el.scrollHeight;
}

document.getElementById("btn").onclick = () => {
  if (ws && ws.readyState === 1) ws.close();
  const token = document.getElementById("token").value || "";
  ws = new WebSocket((location.protocol === "https:" ? "wss://" : "ws://") + location.host + "/dashboard/ws?token=" + encodeURIComponent(token));
  setPill(document.getElementById("pillDash"), false, "dashboard: connecting...");

  ws.onopen = () => setPill(document.getElementById("pillDash"), true, "dashboard: connected");
  ws.onclose = () => setPill(document.getElementById("pillDash"), false, "dashboard: closed");
  ws.onerror = () => setPill(document.getElementById("pillDash"), false, "dashboard: error");

  ws.onmessage = (ev) => {
    const msg = JSON.parse(ev.data);

    if (msg.type === "state") {
      setPill(document.getElementById("pillTwilio"), msg.twilio === "connected", "twilio: " + msg.twilio);
      setPill(document.getElementById("pillOpenAI"), msg.openai === "connected", "openai: " + msg.openai);
      document.getElementById("callState").textContent = msg.call || "No active call";
      return;
    }
    if (msg.type === "transcript") append("t", msg.text + "\\n");
    if (msg.type === "suggest_delta") append("r", msg.delta);
    if (msg.type === "suggest_done") append("r", "\\n\\n---\\n");
    if (msg.type === "log") append("t", "[log] " + msg.text + "\\n");
    if (msg.type === "error") append("t", "[openai_error] " + msg.text + "\\n");
    if (msg.type === "clear") { document.getElementById("t").value=""; document.getElementById("r").value=""; }
  };
};

document.getElementById("reset").onclick = async () => {
  await fetch("/reset", { method:"POST" });
};
</script>
</body>
</html>`);
});

const server = http.createServer(app);

// --- WS servers ---
const wssTwilio = new WebSocketServer({ noServer: true });
const wssDash = new WebSocketServer({ noServer: true });

// single active call state (good enough for v1)
const state = {
  twilioWS: null,
  openaiWS: null,
  dashClients: new Set(),
  callSid: null,
  streamSid: null,
  openaiConnected: false,
  twilioConnected: false,
  activeResponseId: null,
  lastUserTranscriptHash: null,
};

function broadcast(obj) {
  const s = JSON.stringify(obj);
  for (const c of state.dashClients) {
    if (c.readyState === WebSocket.OPEN) c.send(s);
  }
}

function broadcastState() {
  broadcast({
    type: "state",
    twilio: state.twilioConnected ? "connected" : "closed",
    openai: state.openaiConnected ? "connected" : "closed",
    call: state.callSid ? `Active callSid=${state.callSid} streamSid=${state.streamSid}` : "No active call",
  });
}

function safeClose(ws) {
  try { ws?.close?.(); } catch {}
}

async function resetAll(reason) {
  if (reason) broadcast({ type: "log", text: `reset: ${reason}` });

  state.callSid = null;
  state.streamSid = null;
  state.twilioConnected = false;
  state.openaiConnected = false;
  state.activeResponseId = null;
  state.lastUserTranscriptHash = null;

  safeClose(state.twilioWS);
  safeClose(state.openaiWS);
  state.twilioWS = null;
  state.openaiWS = null;

  broadcastState();
}

app.post("/reset", async (_req, res) => {
  await resetAll("manual reset");
  broadcast({ type: "clear" });
  res.json({ ok: true });
});

// --- OpenAI Realtime connect ---
function connectOpenAIRealtime() {
  // IMPORTANT: use the official realtime WS endpoint your code already used.
  // Keep your existing URL if different. This is the common pattern:
  const url = "wss://api.openai.com/v1/realtime?model=" + encodeURIComponent(OPENAI_MODEL);

  const openaiWS = new WebSocket(url, {
    headers: {
      Authorization: `Bearer ${OPENAI_API_KEY}`,
      "OpenAI-Beta": "realtime=v1",
    },
  });

  state.openaiWS = openaiWS;

  openaiWS.on("open", () => {
    state.openaiConnected = true;
    broadcastState();
    broadcast({ type: "log", text: `[OpenAI] connected (${OPENAI_MODEL})` });

    // Session config:
    // - server_vad handles turn detection => no commit_empty ever
    // - input_audio_transcription enabled => you get transcript events
    // - we only output TEXT suggestions, not voice
    const sessionUpdate = {
      type: "session.update",
      session: {
        input_audio_format: INPUT_AUDIO_FORMAT,
        turn_detection: {
          type: "server_vad",
          // tune if needed:
          // threshold: 0.6,
          // prefix_padding_ms: 200,
          // silence_duration_ms: 450
        },
        input_audio_transcription: {
          // If your account/model expects a different transcribe model name,
          // keep this field but change the model string.
          model: "gpt-4o-mini-transcribe"
        },
        // We only want text out:
        modalities: ["text"],
        temperature: 0.2,
      },
    };

    openaiWS.send(JSON.stringify(sessionUpdate));
  });

  openaiWS.on("message", (data) => {
    let msg;
    try { msg = JSON.parse(data.toString()); }
    catch { return; }

    // Debug if needed:
    // broadcast({ type:"log", text: "[OpenAI] " + msg.type });

    // --- transcription events (most important) ---
    // Common event names you may see:
    // - conversation.item.input_audio_transcription.completed
    // - input_audio_transcription.completed
    // - response.audio_transcript.done (older patterns)
    const t =
      (msg.type === "conversation.item.input_audio_transcription.completed" && msg.transcript) ||
      (msg.type === "input_audio_transcription.completed" && msg.transcript) ||
      null;

    if (t && t.trim()) {
      const transcript = t.trim();
      broadcast({ type: "transcript", text: transcript });

      // Deduplicate rapid repeats
      const h = crypto.createHash("sha1").update(transcript).digest("hex");
      if (h === state.lastUserTranscriptHash) return;
      state.lastUserTranscriptHash = h;

      // Before creating a new suggestion response, cancel any active one
      if (state.activeResponseId) {
        try {
          openaiWS.send(JSON.stringify({ type: "response.cancel", response_id: state.activeResponseId }));
        } catch {}
        state.activeResponseId = null;
      }

      // Create a new suggestion response
      // We keep it short + agent-usable.
      openaiWS.send(JSON.stringify({
        type: "response.create",
        response: {
          modalities: ["text"],
          // Put your deterministic-outcomes agent prompt here:
          instructions:
`You are a real-time call coaching assistant for a sales/support agent.
Given the caller transcript, output a concise suggested agent reply.
Rules:
- 2-6 sentences max.
- Ask 1 smart follow-up question if needed.
- No filler. No disclaimers. No meta.
Caller said: """${transcript}"""`,
        }
      }));

      return;
    }

    // --- response lifecycle / deltas ---
    if (msg.type === "response.created" && msg.response?.id) {
      state.activeResponseId = msg.response.id;
      return;
    }

    // text streaming (delta)
    if (msg.type === "response.output_text.delta" && msg.delta) {
      broadcast({ type: "suggest_delta", delta: msg.delta });
      return;
    }

    if (msg.type === "response.completed" || msg.type === "response.done") {
      state.activeResponseId = null;
      broadcast({ type: "suggest_done" });
      return;
    }

    // --- errors we saw in your screenshots ---
    if (msg.type === "error" || msg.type === "response.error") {
      const code = msg.error?.code || msg.code;
      const message = msg.error?.message || msg.message || JSON.stringify(msg);

      broadcast({ type: "error", text: `${code || "error"}: ${message}` });

      // Auto-recover from the exact failure you had:
      if (code === "conversation_already_has_active_response") {
        // cancel and clear active id so next turn works
        if (state.activeResponseId) {
          try {
            openaiWS.send(JSON.stringify({ type: "response.cancel", response_id: state.activeResponseId }));
          } catch {}
        }
        state.activeResponseId = null;
      }
      return;
    }
  });

  openaiWS.on("close", (code, reason) => {
    state.openaiConnected = false;
    state.activeResponseId = null;
    broadcast({ type: "log", text: `[OpenAI] closed ${code} ${reason || ""}` });
    broadcastState();

    // If Twilio is still connected, keep going by reconnecting OpenAI
    if (state.twilioConnected) {
      broadcast({ type: "log", text: "[OpenAI] reconnecting..." });
      setTimeout(() => {
        if (state.twilioConnected) connectOpenAIRealtime();
      }, 250);
    }
  });

  openaiWS.on("error", (err) => {
    broadcast({ type: "log", text: `[OpenAI] ws error: ${err?.message || err}` });
  });
}

// --- Twilio WS handling ---
wssTwilio.on("connection", (ws) => {
  state.twilioWS = ws;
  state.twilioConnected = true;
  broadcast({ type: "log", text: "[Twilio] stream connected" });
  broadcastState();

  // connect OpenAI per call
  connectOpenAIRealtime();

  ws.on("message", (data) => {
    let msg;
    try { msg = JSON.parse(data.toString()); }
    catch { return; }

    if (msg.event === "start") {
      state.streamSid = msg.start?.streamSid || null;
      state.callSid = msg.start?.callSid || null;
      broadcast({ type: "log", text: `[Twilio] start streamSid=${state.streamSid} callSid=${state.callSid}` });
      broadcastState();
      return;
    }

    if (msg.event === "media") {
      const payload = msg.media?.payload;
      if (!payload) return;

      // Forward inbound audio to OpenAI
      const openaiWS = state.openaiWS;
      if (openaiWS && openaiWS.readyState === WebSocket.OPEN) {
        openaiWS.send(JSON.stringify({
          type: "input_audio_buffer.append",
          audio: payload
        }));
      }
      return;
    }

    if (msg.event === "stop") {
      broadcast({ type: "log", text: "[Twilio] stop" });
      // close OpenAI; keep dashboard up
      state.twilioConnected = false;
      broadcastState();
      safeClose(state.openaiWS);
      state.openaiWS = null;
      return;
    }
  });

  ws.on("close", () => {
    broadcast({ type: "log", text: "[Twilio] ws closed" });
    state.twilioConnected = false;
    broadcastState();
    safeClose(state.openaiWS);
    state.openaiWS = null;
  });

  ws.on("error", (err) => {
    broadcast({ type: "log", text: `[Twilio] ws error: ${err?.message || err}` });
  });
});

// --- Dashboard WS handling ---
wssDash.on("connection", (ws, req) => {
  const url = new URL(req.url, "http://localhost");
  const token = url.searchParams.get("token") || "";

  if (token !== DASHBOARD_TOKEN) {
    ws.close(1008, "invalid token");
    return;
  }

  state.dashClients.add(ws);
  broadcastState();

  ws.on("close", () => state.dashClients.delete(ws));
});

// --- Upgrade routing ---
server.on("upgrade", (req, socket, head) => {
  const { url } = req;
  if (!url) return socket.destroy();

  if (url.startsWith("/stream")) {
    wssTwilio.handleUpgrade(req, socket, head, (ws) => wssTwilio.emit("connection", ws, req));
    return;
  }
  if (url.startsWith("/dashboard/ws")) {
    wssDash.handleUpgrade(req, socket, head, (ws) => wssDash.emit("connection", ws, req));
    return;
  }

  socket.destroy();
});

server.listen(PORT, () => {
  console.log("BOOT_do-voice-stream_FINAL_V1");
  console.log("PORT:", PORT);
  console.log("OPENAI_MODEL:", OPENAI_MODEL);
  console.log("Health: /health");
  console.log("Dashboard: /dashboard");
  console.log("Twilio WS: /stream");
  console.log("HTTP listening on", PORT);
});
