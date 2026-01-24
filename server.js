import http from "http";
import express from "express";
import WebSocket, { WebSocketServer } from "ws";

const app = express();
app.use(express.urlencoded({ extended: false }));
app.use(express.json());

const PORT = Number(process.env.PORT || 10000);

const DASHBOARD_TOKEN = process.env.DASHBOARD_TOKEN || "any-string-you-want";
const OPENAI_API_KEY = process.env.OPENAI_API_KEY;
const OPENAI_MODEL = process.env.OPENAI_MODEL || "gpt-4o-mini-realtime-preview";

// -------------------------
// Minimal state
// -------------------------
let activeCall = null; // { callSid, streamSid }
const dashClients = new Set();

// Broadcast helper (dashboard WS)
function dashBroadcast(obj) {
  const msg = JSON.stringify(obj);
  for (const ws of dashClients) {
    if (ws.readyState === WebSocket.OPEN) ws.send(msg);
  }
}

function dashStatus(line) {
  dashBroadcast({ type: "status", text: line.endsWith("\n") ? line : line + "\n" });
}

// -------------------------
// HTTP endpoints
// -------------------------
app.get("/health", (req, res) => {
  res.json({
    ok: true,
    ts: new Date().toISOString(),
    activeCall,
    model: OPENAI_MODEL,
  });
});

// Twilio status callback: return 204 to satisfy Twilio
app.post("/twilio-stream-status", (req, res) => {
  res.status(204).send("");
});

// Twilio Voice webhook -> returns TwiML that starts Media Stream
app.post("/twilio", (req, res) => {
  const host = req.get("host"); // Render hostname
  const wsUrl = `wss://${host}/stream`;
  const statusUrl = `https://${host}/twilio-stream-status`;

  const twiml = `<?xml version="1.0" encoding="UTF-8"?>
<Response>
  <Connect>
    <Stream url="${wsUrl}" statusCallback="${statusUrl}" />
  </Connect>
</Response>`;

  res.set("Content-Type", "text/xml");
  res.status(200).send(twiml);
});

// Basic dashboard UI (kept simple)
app.get("/dashboard", (req, res) => {
  res.set("Content-Type", "text/html");
  res.send(`<!doctype html>
<html>
<head>
  <meta charset="utf-8" />
  <title>Live Call Assist</title>
  <style>
    body { font-family: Arial, sans-serif; padding: 16px; }
    .row { display:flex; gap:16px; }
    pre { border:1px solid #ccc; padding:12px; height:420px; overflow:auto; white-space:pre-wrap; }
    #status { padding: 4px 10px; border-radius: 999px; background:#eee; }
  </style>
</head>
<body>
  <h1>Live Call Assist <span id="status">disconnected</span></h1>

  <div>
    <input id="token" value="${DASHBOARD_TOKEN}" style="width:280px" />
    <button id="btn">Connect</button>
  </div>

  <div class="row" style="margin-top:12px">
    <div style="flex:1">
      <h3>Transcript (live)</h3>
      <pre id="t"></pre>
    </div>
    <div style="flex:1">
      <h3>Suggested Agent Response (live)</h3>
      <pre id="r"></pre>
    </div>
  </div>

  <h3>Status / Errors</h3>
  <pre id="s" style="height:160px"></pre>

<script>
  const status = document.getElementById("status");
  const token = document.getElementById("token");
  const t = document.getElementById("t");
  const r = document.getElementById("r");
  const s = document.getElementById("s");
  let ws;

  function wsUrl() {
    const proto = location.protocol === "https:" ? "wss://" : "ws://";
    return proto + location.host + "/dashboard?token=" + encodeURIComponent(token.value);
  }

  document.getElementById("btn").onclick = () => {
    if (ws && ws.readyState === 1) ws.close();

    ws = new WebSocket(wsUrl());

    ws.onopen = () => {
      status.textContent = "connected";
      s.textContent += "dashboard ws open\\n";
    };

    ws.onclose = () => {
      status.textContent = "disconnected";
      s.textContent += "dashboard ws closed\\n";
    };

    ws.onerror = () => {
      s.textContent += "dashboard ws error\\n";
    };

    ws.onmessage = (ev) => {
      const msg = JSON.parse(ev.data);
      if (msg.type === "call") t.textContent += msg.text;
      if (msg.type === "agent") r.textContent += msg.text;
      if (msg.type === "status") s.textContent += msg.text;
    };
  };
</script>
</body>
</html>`);
});

// -------------------------
// HTTP server + WS servers
// -------------------------
const server = http.createServer(app);

// Dashboard WS (browser connects here): /dashboard?token=...
const dashWss = new WebSocketServer({ server, path: "/dashboard" });
dashWss.on("connection", (ws, req) => {
  try {
    const url = new URL(req.url, `http://${req.headers.host}`);
    const token = url.searchParams.get("token");
    if (token !== DASHBOARD_TOKEN) {
      ws.close(1008, "bad token");
      return;
    }
  } catch {
    ws.close(1008, "bad request");
    return;
  }

  dashClients.add(ws);
  ws.on("close", () => dashClients.delete(ws));
  ws.send(JSON.stringify({ type: "status", text: "dashboard connected\n" }));

  // Show current call state immediately
  ws.send(JSON.stringify({ type: "status", text: `activeCall: ${JSON.stringify(activeCall)}\n` }));
});

// Twilio stream WS (Twilio connects here): /stream
const twilioWss = new WebSocketServer({ server, path: "/stream" });

// -------------------------
// OpenAI Realtime WS connect
// -------------------------
function openaiConnect() {
  if (!OPENAI_API_KEY) throw new Error("Missing OPENAI_API_KEY");

  const url = `wss://api.openai.com/v1/realtime?model=${encodeURIComponent(OPENAI_MODEL)}`;

  const ws = new WebSocket(url, {
    headers: {
      Authorization: `Bearer ${OPENAI_API_KEY}`,
      // This header is required for many realtime deployments.
      "OpenAI-Beta": "realtime=v1",
    },
  });

  ws.on("open", () => {
    dashStatus("OpenAI realtime connected");

    // Configure session for audio transcription + text responses
    ws.send(
      JSON.stringify({
        type: "session.update",
        session: {
          modalities: ["text"], // we only stream text back, but we DO send audio in
          input_audio_format: "g711_ulaw",
          turn_detection: { type: "server_vad" },
          input_audio_transcription: {
            model: "gpt-4o-mini-transcribe",
          },
          instructions:
            "You are a live call assistant. Return concise, high-signal agent suggestions. No fluff.",
        },
      })
    );
  });

  ws.on("close", (code, reason) => {
    dashStatus(`OpenAI realtime CLOSED code=${code} reason=${reason?.toString?.() || ""}`);
  });

  ws.on("error", (err) => {
    dashStatus(`OpenAI realtime ERROR: ${err?.message || String(err)}`);
  });

  ws.on("message", (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }

    // Always surface OpenAI errors
    if (msg.type === "error") {
      dashStatus(`OpenAI error: ${JSON.stringify(msg.error || msg)}`);
      return;
    }

    // ✅ Transcription deltas/completions (naming can vary by rollout)
    // We accept several variants so you still get transcript even if OpenAI changes the event label.
    if (
      msg.type === "conversation.item.input_audio_transcription.delta" ||
      msg.type === "conversation.item.input_audio_transcription.completed" ||
      msg.type === "input_audio_transcription.delta" ||
      msg.type === "input_audio_transcription.completed"
    ) {
      const text = msg.delta || msg.transcript || "";
      if (text) dashBroadcast({ type: "call", text });
      return;
    }

    // ✅ Agent response streaming
    if (msg.type === "response.text.delta") {
      if (msg.delta) dashBroadcast({ type: "agent", text: msg.delta });
      return;
    }

    // When a response completes, add a newline so it’s readable
    if (msg.type === "response.completed") {
      dashBroadcast({ type: "agent", text: "\n\n" });
      return;
    }
  });

  return ws;
}

// Trigger a response whenever OpenAI decides the user finished a turn (server_vad)
// Some realtime stacks need this explicit hook.
function requestAgentResponse(openaiWs) {
  if (!openaiWs || openaiWs.readyState !== WebSocket.OPEN) return;
  openaiWs.send(
    JSON.stringify({
      type: "response.create",
      response: {
        modalities: ["text"],
        // Keep it short so it’s usable live
        instructions:
          "Give the agent a short, direct suggested reply. If you need a missing detail, ask ONE question.",
      },
    })
  );
}

// -------------------------
// Twilio -> OpenAI wiring
// -------------------------
twilioWss.on("connection", (twilioWs) => {
  let openaiWs = null;
  let openaiReady = false;

  dashStatus("Twilio WS connected");

  twilioWs.on("message", (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }

    if (msg.event === "start") {
      activeCall = {
        callSid: msg.start?.callSid || null,
        streamSid: msg.start?.streamSid || null,
      };
      dashStatus(`Call start: ${JSON.stringify(activeCall)}`);

      // Start OpenAI realtime
      try {
        openaiWs = openaiConnect();
        openaiReady = false;

        openaiWs.on("open", () => {
          openaiReady = true;
        });

        // When OpenAI detects end-of-turn, request an agent suggestion
        openaiWs.on("message", (raw2) => {
          let m2;
          try {
            m2 = JSON.parse(raw2.toString());
          } catch {
            return;
          }
          if (m2.type === "input_audio_buffer.speech_stopped") {
            // speech turn ended -> ask for response
            requestAgentResponse(openaiWs);
          }
        });
      } catch (e) {
        dashStatus(`OpenAI init failed: ${e?.message || String(e)}`);
      }

      return;
    }

    if (msg.event === "media") {
      const payloadB64 = msg.media?.payload;
      if (!payloadB64) return;

      // Push audio into OpenAI buffer
      if (openaiWs && openaiWs.readyState === WebSocket.OPEN) {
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
      dashStatus("Call stop: twilio stop");
      activeCall = null;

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

  twilioWs.on("close", () => {
    dashStatus("Twilio WS closed");
    activeCall = null;
    if (openaiWs && openaiWs.readyState === WebSocket.OPEN) {
      try {
        openaiWs.close();
      } catch {}
    }
  });

  twilioWs.on("error", (err) => {
    dashStatus(`Twilio WS error: ${err?.message || String(err)}`);
  });
});

// -------------------------
// Start server
// -------------------------
server.listen(PORT, () => {
  console.log(`HTTP+WS server listening on port ${PORT}`);
  console.log(`Twilio WS:     ws(s)://<host>/stream`);
  console.log(`Dashboard:     http(s)://<host>/dashboard (WS: /dashboard?token=...)`);
  console.log(`OPENAI_MODEL:  ${OPENAI_MODEL}`);
});
