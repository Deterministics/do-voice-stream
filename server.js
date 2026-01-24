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
  console.error("FATAL: missing OPENAI_API_KEY");
  process.exit(1);
}

const app = express();
const server = http.createServer(app);

// --------------------
// Basic routes
// --------------------
app.get("/health", (_req, res) => res.status(200).send("ok"));

// IMPORTANT: avoid Render/bot 404 noise
app.get("/", (_req, res) => res.redirect(302, "/dashboard"));

app.get("/dashboard", (_req, res) => {
  res.setHeader("content-type", "text/html; charset=utf-8");
  res.end(`<!doctype html>
<html>
<head>
  <meta charset="utf-8" />
  <title>Live Call Assist</title>
  <style>
    body { font-family: Arial, sans-serif; margin: 24px; }
    .row { display:flex; gap:24px; }
    textarea { width: 100%; height: 70vh; font-family: monospace; font-size: 13px; }
    .pill { display:inline-block; padding:6px 10px; border-radius:999px; margin-left:8px; }
    .ok { background:#d1fae5; border:1px solid #10b981; }
    .bad { background:#fee2e2; border:1px solid #ef4444; }
    .top { margin: 12px 0 18px; }
  </style>
</head>
<body>
  <h1>Live Call Assist</h1>

  <div class="top">
    <label>Dashboard WS token:&nbsp;</label>
    <input id="token" value="${escapeHtml(DASHBOARD_TOKEN)}" style="width:300px" />
    <button id="btn">Connect</button>
    <button id="reset">Reset Call</button>

    <span id="dashPill" class="pill bad">dashboard: closed</span>
    <span id="twilioPill" class="pill bad">twilio: closed</span>
    <span id="openaiPill" class="pill bad">openai: closed</span>

    <div id="callMeta" style="margin-top:10px; color:#444;"></div>
  </div>

  <div class="row">
    <div style="flex:1">
      <h3>Transcript (live)</h3>
      <textarea id="left" readonly></textarea>
    </div>
    <div style="flex:1">
      <h3>Suggested Agent Response (live)</h3>
      <textarea id="right" readonly></textarea>
    </div>
  </div>

<script>
  let ws;

  const left = document.getElementById("left");
  const right = document.getElementById("right");
  const dashPill = document.getElementById("dashPill");
  const twilioPill = document.getElementById("twilioPill");
  const openaiPill = document.getElementById("openaiPill");
  const callMeta = document.getElementById("callMeta");

  function setPill(el, ok, text){
    el.className = "pill " + (ok ? "ok" : "bad");
    el.textContent = text;
  }

  function appendLeft(line){
    left.value += line + "\\n";
    left.scrollTop = left.scrollHeight;
  }
  function appendRight(line){
    right.value += line + "\\n";
    right.scrollTop = right.scrollHeight;
  }

  document.getElementById("btn").onclick = () => {
    const token = document.getElementById("token").value.trim();
    ws = new WebSocket(\`\${location.origin.replace("http","ws")}/dashboard/ws?token=\${encodeURIComponent(token)}\`);

    ws.onopen = () => setPill(dashPill, true, "dashboard: connected");
    ws.onclose = () => setPill(dashPill, false, "dashboard: closed");
    ws.onerror = () => setPill(dashPill, false, "dashboard: error");

    ws.onmessage = (ev) => {
      const msg = JSON.parse(ev.data);

      if (msg.type === "status") {
        setPill(twilioPill, msg.twilio === "connected", "twilio: " + msg.twilio);
        setPill(openaiPill, msg.openai === "connected", "openai: " + msg.openai);
        callMeta.textContent = msg.meta || "";
        return;
      }

      if (msg.type === "log") appendLeft("[log] " + msg.text);
      if (msg.type === "transcript") appendLeft(msg.text);
      if (msg.type === "suggestion") appendRight(msg.text);
      if (msg.type === "openai_error") appendLeft("[openai_error] " + msg.text);
    };
  };

  document.getElementById("reset").onclick = async () => {
    await fetch("/reset", { method: "POST" });
    appendLeft("--- reset requested ---");
  };
</script>
</body>
</html>`);
});

app.post("/reset", (_req, res) => {
  // Force-clear any stuck OpenAI response state globally
  globalState.forceReset = true;
  res.status(200).json({ ok: true });
});

// --------------------
// WS: dashboard clients
// --------------------
const dashboardWss = new WebSocketServer({ noServer: true });
const dashboardClients = new Set();

function broadcast(obj) {
  const data = JSON.stringify(obj);
  for (const c of dashboardClients) {
    if (c.readyState === WebSocket.OPEN) c.send(data);
  }
}

// --------------------
// WS: Twilio media stream
// --------------------
const twilioWss = new WebSocketServer({ noServer: true });

// Global-ish state (simple app, single call expected)
const globalState = {
  twilioConnected: false,
  openaiConnected: false,
  callSid: null,
  streamSid: null,
  forceReset: false,
};

function sendStatus() {
  const meta = globalState.callSid
    ? `Active callSid=${globalState.callSid} streamSid=${globalState.streamSid}`
    : "No active call";

  broadcast({
    type: "status",
    twilio: globalState.twilioConnected ? "connected" : "closed",
    openai: globalState.openaiConnected ? "connected" : "closed",
    meta,
  });
}

function escapeHtml(s) {
  return String(s)
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;")
    .replaceAll("'", "&#039;");
}

// --------------------
// OpenAI Realtime helper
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
        // You can leave output audio off since we only need text.
        // output_audio_format: "g711_ulaw",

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

    // If your server gets stuck in "active response", hard reset it.
    if (globalState.forceReset) {
      globalState.forceReset = false;
      responseInFlight = false;
      try {
        ws.send(JSON.stringify({ type: "response.cancel" }));
      } catch {}
    }

    if (msg.type === "error") {
      broadcast({ type: "openai_error", text: msg.error?.message || JSON.stringify(msg) });
      // If the error is "conversation already has active response", clear the flag.
      if (msg.error?.code === "conversation_already_has_active_response") {
        responseInFlight = true; // it *is* active; wait for done
      }
      return;
    }

    // When transcription completes, you'll see this event
    if (msg.type === "conversation.item.input_audio_transcription.completed") {
      const text = msg.transcript || "";
      if (text.trim()) {
        broadcast({ type: "transcript", text });

        // Avoid spamming response.create while one is in progress
        if (!responseInFlight) {
          responseInFlight = true;
          ws.send(
            JSON.stringify({
              type: "response.create",
              response: {
                modalities: ["text"],
                instructions:
                  "Given the caller's last statement, suggest an agent reply in 1-3 sentences. " +
                  "Be direct. If missing a key detail, ask ONE clarifying question.",
              },
            })
          );
        }
      }
      return;
    }

    // Stream suggestion text deltas
    if (msg.type === "response.output_text.delta") {
      if (msg.delta) broadcast({ type: "suggestion", text: msg.delta });
      return;
    }

    // When response finishes, allow a new one
    if (msg.type === "response.done") {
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

    if (msg.event === "start") {
      globalState.streamSid = msg.start?.streamSid || null;
      globalState.callSid = msg.start?.callSid || null;
      sendStatus();
      broadcast({
        type: "log",
        text: `[Twilio] start streamSid=${globalState.streamSid} callSid=${globalState.callSid}`,
      });
      broadcast({ type: "transcript", text: "--- call start ---" });
      broadcast({ type: "suggestion", text: "--- call start ---" });
      return;
    }

    if (msg.event === "media") {
      // Twilio sends base64 audio in msg.media.payload (mulaw 8k)
      const payload = msg.media?.payload;
      if (!payload) return;

      // Send audio to OpenAI input buffer
      if (openaiWs.readyState === WebSocket.OPEN) {
        openaiWs.send(
          JSON.stringify({
            type: "input_audio_buffer.append",
            audio: payload,
          })
        );
      }
      return;
    }

    if (msg.event === "stop") {
      broadcast({ type: "transcript", text: "--- call stop ---" });
      broadcast({ type: "suggestion", text: "--- call stop ---" });
      return;
    }
  });

  twilioWs.on("close", () => {
    globalState.twilioConnected = false;
    globalState.callSid = null;
    globalState.streamSid = null;
    sendStatus();
    broadcast({ type: "log", text: "[Twilio] ws closed" });

    try {
      if (openaiWs.readyState === WebSocket.OPEN) openaiWs.close();
    } catch {}
  });

  twilioWs.on("error", (err) => {
    broadcast({ type: "log", text: `[Twilio] ws error ${err?.message || err}` });
  });
});

server.listen(PORT, () => {
  console.log(`BOOT_do-voice-stream_FIXED`);
  console.log(`PORT: ${PORT}`);
  console.log(`OPENAI_MODEL: ${OPENAI_MODEL}`);
  console.log(`Health: /health`);
  console.log(`Dashboard: /dashboard`);
  console.log(`Twilio WS: /stream`);
  console.log(`HTTP listening on ${PORT}`);
});
