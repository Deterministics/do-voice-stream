import express from "express";
import http from "http";
import WebSocket, { WebSocketServer } from "ws";

const PORT = process.env.PORT || 10000;

const OPENAI_API_KEY = process.env.OPENAI_API_KEY;
const OPENAI_MODEL = process.env.OPENAI_MODEL || "gpt-4o-mini-realtime-preview"; // keep your env value
const TRANSCRIBE_MODEL = process.env.TRANSCRIBE_MODEL || "gpt-4o-mini-transcribe"; // or gpt-4o-transcribe / whisper-1

if (!OPENAI_API_KEY) {
  console.error("Missing OPENAI_API_KEY");
}

const app = express();
const server = http.createServer(app);

// ---------- Dashboard WS (browser connects here) ----------
const wssDashboard = new WebSocketServer({ noServer: true });
const dashboardClients = new Set();

wssDashboard.on("connection", (ws) => {
  dashboardClients.add(ws);
  ws.on("close", () => dashboardClients.delete(ws));
});

function broadcast(obj) {
  const msg = JSON.stringify(obj);
  for (const ws of dashboardClients) {
    if (ws.readyState === WebSocket.OPEN) ws.send(msg);
  }
}

// ---------- Twilio Stream WS ----------
const wssTwilio = new WebSocketServer({ noServer: true });

// track one active call
let active = {
  callSid: null,
  streamSid: null,
  openaiWs: null,
};

function closeOpenAI() {
  try {
    if (active.openaiWs && active.openaiWs.readyState === WebSocket.OPEN) {
      active.openaiWs.close();
    }
  } catch {}
  active.openaiWs = null;
}

function connectOpenAIForCall() {
  const url = `wss://api.openai.com/v1/realtime?model=${encodeURIComponent(
    OPENAI_MODEL
  )}`;

  const ws = new WebSocket(url, {
    headers: {
      Authorization: `Bearer ${OPENAI_API_KEY}`,
      "OpenAI-Beta": "realtime=v1",
    },
  });

  ws.on("open", () => {
    // Correct session shape: configure μ-law input + transcription
    ws.send(
      JSON.stringify({
        type: "session.update",
        session: {
          modalities: ["text", "audio"],
          audio: {
            input: {
              format: { type: "audio/pcmu" },
              transcription: {
                model: TRANSCRIBE_MODEL,
                language: "en",
              },
              turn_detection: {
                type: "server_vad",
                threshold: 0.5,
                prefix_padding_ms: 300,
                silence_duration_ms: 500,
              },
            },
            output: {
              format: { type: "audio/pcmu" },
            },
          },

          // optional: keeps the agent output tight
          instructions:
            "You are a live call assist tool. Provide short, direct suggested responses for the agent to read.",
        },
      })
    );

    broadcast({ type: "openai_status", status: "connected", model: OPENAI_MODEL });
  });

  ws.on("message", (raw) => {
    let evt;
    try {
      evt = JSON.parse(raw.toString());
    } catch {
      return;
    }

    // 1) INPUT TRANSCRIPTION (this is what you want)
    if (evt.type === "conversation.item.input_audio_transcription.delta") {
      broadcast({ type: "transcript_delta", delta: evt.delta });
      return;
    }
    if (evt.type === "conversation.item.input_audio_transcription.completed") {
      broadcast({ type: "transcript_final", transcript: evt.transcript });
      return;
    }

    // 2) AGENT SUGGESTION (text output from the model)
    if (evt.type === "response.text.delta") {
      broadcast({ type: "suggestion_delta", delta: evt.delta });
      return;
    }
    if (evt.type === "response.text.done") {
      broadcast({ type: "suggestion_done" });
      return;
    }

    // 3) errors for visibility
    if (evt.type === "error") {
      broadcast({ type: "openai_error", error: evt.error || evt });
      return;
    }
  });

  ws.on("close", () => {
    broadcast({ type: "openai_status", status: "disconnected" });
  });

  ws.on("error", (err) => {
    broadcast({ type: "openai_status", status: "error", error: String(err?.message || err) });
  });

  return ws;
}

// When we detect a finished user turn, ask the model for a short suggestion.
// (Server VAD commits turns; we just request a response.)
function requestSuggestion(openaiWs) {
  if (!openaiWs || openaiWs.readyState !== WebSocket.OPEN) return;
  openaiWs.send(
    JSON.stringify({
      type: "response.create",
      response: {
        modalities: ["text"],
        instructions:
          "Give the agent a short, effective response to say next. 1-3 sentences.",
      },
    })
  );
}

// ---------- Express routes ----------
app.get("/health", (_req, res) => {
  res.json({
    ok: true,
    ts: new Date().toISOString(),
    activeCall: active.callSid ? { callSid: active.callSid, streamSid: active.streamSid } : null,
    model: OPENAI_MODEL,
    transcribe_model: TRANSCRIBE_MODEL,
  });
});

app.get("/dashboard", (_req, res) => {
  res.setHeader("content-type", "text/html; charset=utf-8");
  res.end(`<!doctype html>
<html>
<head>
  <meta charset="utf-8" />
  <title>Live Call Assist</title>
  <style>
    body{font-family:system-ui,Arial;margin:24px}
    .row{display:flex;gap:20px}
    .box{flex:1;border:1px solid #ddd;border-radius:10px;padding:12px;height:420px;overflow:auto;white-space:pre-wrap}
    .status{display:inline-block;padding:4px 10px;border-radius:999px;background:#eee;margin-left:8px}
    input{padding:8px;width:320px}
    button{padding:8px 12px}
  </style>
</head>
<body>
  <h1>Live Call Assist <span id="conn" class="status">disconnected</span></h1>
  <div style="margin:10px 0">
    <input id="token" placeholder="any-string-you-want" />
    <button id="btn">Connect</button>
    <div style="color:#666;margin-top:6px;font-size:13px;">
      This only connects your browser to the dashboard feed. Twilio connects separately.
    </div>
  </div>
  <div class="row">
    <div>
      <h3>Transcript (live)</h3>
      <div id="t" class="box"></div>
    </div>
    <div>
      <h3>Suggested Agent Response (live)</h3>
      <div id="s" class="box"></div>
    </div>
  </div>

<script>
  let ws;
  let transcript = "";
  let suggestion = "";

  function setConn(v){ document.getElementById("conn").textContent = v; }

  document.getElementById("btn").onclick = () => {
    if (ws && ws.readyState === WebSocket.OPEN) ws.close();
    const token = document.getElementById("token").value || "x";
    ws = new WebSocket((location.protocol === "https:" ? "wss://" : "ws://") + location.host + "/dashboard-ws?token=" + encodeURIComponent(token));
    ws.onopen = () => setConn("connected");
    ws.onclose = () => setConn("disconnected");
    ws.onmessage = (m) => {
      const evt = JSON.parse(m.data);

      if (evt.type === "transcript_delta") {
        transcript += evt.delta;
        document.getElementById("t").textContent = transcript;
      }
      if (evt.type === "transcript_final") {
        transcript += "\\n";
        document.getElementById("t").textContent = transcript;

        // reset suggestion box each turn (optional)
        suggestion = "";
        document.getElementById("s").textContent = suggestion;
      }

      if (evt.type === "suggestion_delta") {
        suggestion += evt.delta;
        document.getElementById("s").textContent = suggestion;
      }

      if (evt.type === "openai_status") {
        // just show status inline for debugging
        // console.log(evt);
      }
      if (evt.type === "openai_error") {
        document.getElementById("s").textContent = "OpenAI error: " + JSON.stringify(evt.error);
      }
    };
  };
</script>
</body>
</html>`);
});

// ---------- Server upgrade routing ----------
server.on("upgrade", (req, socket, head) => {
  const { url } = req;

  if (url.startsWith("/dashboard-ws")) {
    wssDashboard.handleUpgrade(req, socket, head, (ws) => {
      wssDashboard.emit("connection", ws, req);
    });
    return;
  }

  if (url === "/stream") {
    wssTwilio.handleUpgrade(req, socket, head, (ws) => {
      wssTwilio.emit("connection", ws, req);
    });
    return;
  }

  socket.destroy();
});

// Twilio WS handler
wssTwilio.on("connection", (twilioWs) => {
  closeOpenAI();
  active.openaiWs = connectOpenAIForCall();

  broadcast({ type: "twilio_status", status: "connected" });

  twilioWs.on("message", (msg) => {
    let data;
    try {
      data = JSON.parse(msg.toString());
    } catch {
      return;
    }

    if (data.event === "start") {
      active.callSid = data.start.callSid;
      active.streamSid = data.start.streamSid;
      broadcast({ type: "call_start", callSid: active.callSid, streamSid: active.streamSid });
      return;
    }

    if (data.event === "media") {
      const payloadB64 = data.media.payload;

      // push audio to OpenAI
      if (active.openaiWs && active.openaiWs.readyState === WebSocket.OPEN) {
        active.openaiWs.send(
          JSON.stringify({
            type: "input_audio_buffer.append",
            audio: payloadB64, // already base64 μ-law from Twilio
          })
        );
      }
      return;
    }

    if (data.event === "mark") {
      // ignore
      return;
    }

    if (data.event === "stop") {
      broadcast({ type: "call_end", reason: "twilio_stop" });
      active.callSid = null;
      active.streamSid = null;
      closeOpenAI();
      return;
    }
  });

  // When OpenAI commits a turn, request a suggestion.
  // We detect this by listening to input_audio_buffer.committed.
  active.openaiWs?.on("message", (raw) => {
    let evt;
    try { evt = JSON.parse(raw.toString()); } catch { return; }
    if (evt.type === "input_audio_buffer.committed") {
      requestSuggestion(active.openaiWs);
    }
  });

  twilioWs.on("close", () => {
    broadcast({ type: "twilio_status", status: "disconnected" });
    active.callSid = null;
    active.streamSid = null;
    closeOpenAI();
  });

  twilioWs.on("error", () => {});
});

server.listen(PORT, () => {
  console.log(`HTTP+WS server listening on port ${PORT}`);
  console.log(`Dashboard: http://<host>/dashboard`);
  console.log(`Twilio WS: wss://<host>/stream`);
  console.log(`OPENAI_MODEL: ${OPENAI_MODEL}`);
});
