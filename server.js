"use strict";

const http = require("http");
const url = require("url");
const WebSocket = require("ws");
const express = require("express");

// --------------------
// ENV
// --------------------
const PORT = Number(process.env.PORT || 10000);

const DASHBOARD_TOKEN = (process.env.DASHBOARD_TOKEN || "").trim();
const OPENAI_API_KEY = (process.env.OPENAI_API_KEY || "").trim();

// IMPORTANT: your screenshot shows OPENAI_MODEL = gpt-4o-mini-realtime-preview (bad)
// Force safe default unless you explicitly set a known-good one.
const OPENAI_MODEL_RAW = (process.env.OPENAI_MODEL || "").trim();
const OPENAI_MODEL =
  OPENAI_MODEL_RAW && OPENAI_MODEL_RAW.startsWith("gpt-realtime")
    ? OPENAI_MODEL_RAW
    : "gpt-realtime";

// --------------------
// App
// --------------------
const app = express();

app.get("/health", (req, res) => {
  res.json({ ok: true, ts: new Date().toISOString(), activeCall: activeCallSid || null });
});

// Minimal dashboard HTML (works with your existing “token + connect” flow)
app.get("/dashboard", (req, res) => {
  res.setHeader("content-type", "text/html; charset=utf-8");
  res.end(`<!doctype html>
<html>
<head>
  <meta charset="utf-8" />
  <title>Deterministic Outcomes — Live Call Assist</title>
  <style>
    body { font-family: Arial, sans-serif; margin: 24px; }
    .row { display: flex; gap: 16px; align-items: center; }
    input { width: 340px; padding: 8px; }
    button { padding: 8px 12px; }
    .grid { display: grid; grid-template-columns: 1fr 1fr; gap: 16px; margin-top: 16px; }
    .box { border: 1px solid #ccc; border-radius: 8px; padding: 12px; min-height: 260px; }
    .label { font-weight: bold; margin-bottom: 8px; }
    .status { display:inline-block; margin-left: 8px; padding: 2px 8px; border-radius: 999px; background:#eee; }
    pre { white-space: pre-wrap; word-break: break-word; margin: 0; }
  </style>
</head>
<body>
  <h2>Live Call Assist <span id="status" class="status">disconnected</span></h2>

  <div class="row">
    <input id="token" placeholder="DASHBOARD_TOKEN" />
    <button id="connectBtn">Connect</button>
  </div>

  <div class="grid">
    <div class="box">
      <div class="label">Transcript (live)</div>
      <pre id="transcript">No active call yet.</pre>
    </div>
    <div class="box">
      <div class="label">Suggested Agent Response (live)</div>
      <pre id="suggestion"></pre>
    </div>
  </div>

<script>
  let ws;

  function setStatus(s) {
    document.getElementById("status").textContent = s;
  }

  function connect() {
    const t = document.getElementById("token").value.trim();
    if (!t) return alert("Enter DASHBOARD_TOKEN");
    const proto = location.protocol === "https:" ? "wss:" : "ws:";
    ws = new WebSocket(proto + "//" + location.host + "/dashboard?token=" + encodeURIComponent(t));

    ws.onopen = () => setStatus("connected");
    ws.onclose = () => setStatus("disconnected");
    ws.onerror = () => setStatus("error");

    ws.onmessage = (evt) => {
      try {
        const msg = JSON.parse(evt.data);
        if (msg.type === "call") {
          document.getElementById("transcript").textContent = msg.text || "";
        } else if (msg.type === "suggestion") {
          document.getElementById("suggestion").textContent = msg.text || "";
        } else if (msg.type === "status") {
          document.getElementById("suggestion").textContent = msg.text || "";
        }
      } catch (e) {}
    };
  }

  document.getElementById("connectBtn").onclick = connect;
</script>
</body>
</html>`);
});

// --------------------
// HTTP server + WS upgrade
// --------------------
const server = http.createServer(app);
const wss = new WebSocket.Server({ noServer: true });

// Connected dashboard clients
const dashboardClients = new Set();

// Twilio call state
let activeCallSid = null;

// Utility: broadcast to dashboards
function dashBroadcast(obj) {
  const data = JSON.stringify(obj);
  for (const ws of dashboardClients) {
    if (ws.readyState === WebSocket.OPEN) ws.send(data);
  }
}

// --------------------
// OpenAI Realtime WS per current WebSocket docs
// --------------------
function openOpenAIRealtime() {
  if (!OPENAI_API_KEY) throw new Error("Missing OPENAI_API_KEY");

  const wsUrl = `wss://api.openai.com/v1/realtime?model=${encodeURIComponent(OPENAI_MODEL)}`;

  const openaiWs = new WebSocket(wsUrl, {
    headers: {
      Authorization: `Bearer ${OPENAI_API_KEY}`,
    },
  });

  openaiWs.on("open", () => {
    // Configure session for transcription from telephony µ-law (pcmu)
    // Current docs support audio input format type "audio/pcmu" for telephony.
    openaiWs.send(
      JSON.stringify({
        type: "session.update",
        session: {
          // keep it transcription-only for now (you can add response generation later)
          modalities: ["text"],
          input_audio_format: { type: "audio/pcmu" },
          // If your account supports the built-in transcription config, keep it simple:
          // Many setups accept transcript automatically once audio is appended.
        },
      })
    );

    dashBroadcast({ type: "status", text: "openai connected" });
  });

  openaiWs.on("message", (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }

    // Different Realtime versions emit slightly different event names.
    // Handle the common transcript payloads.
    if (
      msg.type === "response.audio_transcript.delta" ||
      msg.type === "response.audio_transcript.done" ||
      msg.type === "conversation.item.input_audio_transcription.delta" ||
      msg.type === "conversation.item.input_audio_transcription.completed"
    ) {
      const delta = msg.delta || msg.transcript || msg.text || "";
      if (delta) {
        dashBroadcast({ type: "call", text: delta, append: true });
      }
    }

    // Surface errors directly
    if (msg.type === "error") {
      dashBroadcast({ type: "status", text: `openai error: ${msg.error?.message || "unknown"}` });
    }
  });

  openaiWs.on("close", (code, reason) => {
    dashBroadcast({ type: "status", text: `openai closed (${code}) ${reason || ""}` });
  });

  openaiWs.on("error", (err) => {
    dashBroadcast({ type: "status", text: `openai ws error: ${err.message}` });
  });

  return openaiWs;
}

// --------------------
// WS Upgrade Routing
// --------------------
server.on("upgrade", (req, socket, head) => {
  const parsed = url.parse(req.url, true);
  const pathname = parsed.pathname;

  // Dashboard WS: /dashboard?token=...
  if (pathname === "/dashboard") {
    const token = (parsed.query.token || "").toString();
    if (!DASHBOARD_TOKEN || token !== DASHBOARD_TOKEN) {
      socket.write("HTTP/1.1 401 Unauthorized\r\n\r\n");
      socket.destroy();
      return;
    }
    wss.handleUpgrade(req, socket, head, (ws) => {
      ws._role = "dashboard";
      wss.emit("connection", ws, req);
    });
    return;
  }

  // Twilio Media Stream WS: /stream
  if (pathname === "/stream") {
    wss.handleUpgrade(req, socket, head, (ws) => {
      ws._role = "twilio";
      wss.emit("connection", ws, req);
    });
    return;
  }

  socket.destroy();
});

// --------------------
// WS Connections
// --------------------
wss.on("connection", (ws) => {
  if (ws._role === "dashboard") {
    dashboardClients.add(ws);
    ws.on("close", () => dashboardClients.delete(ws));
    ws.send(JSON.stringify({ type: "status", text: "dashboard connected" }));
    return;
  }

  if (ws._role === "twilio") {
    let openaiWs = null;

    ws.on("message", (raw) => {
      let msg;
      try {
        msg = JSON.parse(raw.toString());
      } catch {
        return;
      }

      if (msg.event === "start") {
        activeCallSid = msg.start?.callSid || null;
        dashBroadcast({
          type: "call",
          text: `callSid: ${activeCallSid || "?"} | streamSid: ${msg.start?.streamSid || "?"}\n`,
        });

        // Open OpenAI WS on call start
        try {
          openaiWs = openOpenAIRealtime();
        } catch (e) {
          dashBroadcast({ type: "status", text: `openai init failed: ${e.message}` });
        }
        return;
      }

      if (msg.event === "media") {
        // Twilio sends base64 µ-law payload in msg.media.payload
        const payloadB64 = msg.media?.payload;
        if (!payloadB64) return;

        if (openaiWs && openaiWs.readyState === WebSocket.OPEN) {
          // Realtime expects base64 audio bytes in input_audio_buffer.append
          openaiWs.send(
            JSON.stringify({
              type: "input_audio_buffer.append",
              audio: payloadB64,
            })
          );
        }
        return;
      }

      if (msg.event === "stop") {
        dashBroadcast({ type: "status", text: "call ended: twilio stop" });
        activeCallSid = null;
        if (openaiWs && openaiWs.readyState === WebSocket.OPEN) {
          try {
            openaiWs.send(JSON.stringify({ type: "input_audio_buffer.commit" }));
          } catch {}
          try {
            openaiWs.close();
          } catch {}
        }
        return;
      }
    });

    ws.on("close", () => {
      if (openaiWs && openaiWs.readyState === WebSocket.OPEN) {
        try {
          openaiWs.close();
        } catch {}
      }
    });

    return;
  }
});

// --------------------
// Start server
// --------------------
server.listen(PORT, () => {
  console.log(`HTTP+WS server listening on port ${PORT}`);
  console.log(`Twilio WS:     ws(s)://<host>/stream`);
  console.log(`Dashboard:     http(s)://<host>/dashboard (WS: /dashboard?token=...)`);
  console.log(`OPENAI_MODEL:  ${OPENAI_MODEL}`);
});
