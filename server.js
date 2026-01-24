import http from "http";
import { WebSocketServer, WebSocket } from "ws";

const PORT = process.env.PORT || 10000;

// REQUIRED env vars in Render:
const OPENAI_API_KEY = process.env.OPENAI_API_KEY;
const OPENAI_MODEL = process.env.OPENAI_MODEL || "gpt-4o-mini-realtime-preview";

// Pick a transcriber model. If this one errors for your account, switch to "whisper-1".
const TRANSCRIBE_MODEL = process.env.TRANSCRIBE_MODEL || "gpt-4o-mini-transcribe";

if (!OPENAI_API_KEY) {
  console.error("Missing OPENAI_API_KEY");
}

const state = {
  activeCall: null, // { callSid, streamSid, startedAt, lastTranscript, lastSuggestion }
  dashboards: new Set(), // browser WS clients
};

function json(res, code, obj) {
  const body = JSON.stringify(obj);
  res.writeHead(code, {
    "Content-Type": "application/json",
    "Content-Length": Buffer.byteLength(body),
  });
  res.end(body);
}

function broadcast(type, payload) {
  const msg = JSON.stringify({ type, payload, ts: new Date().toISOString() });
  for (const ws of state.dashboards) {
    if (ws.readyState === WebSocket.OPEN) ws.send(msg);
  }
}

function dashboardHTML() {
  return `<!doctype html>
<html>
<head>
  <meta charset="utf-8"/>
  <title>Live Call Assist</title>
  <style>
    body { font-family: system-ui, Arial; margin: 24px; }
    .row { display: flex; gap: 18px; }
    .col { flex: 1; }
    .box { border: 1px solid #ddd; border-radius: 10px; padding: 12px; min-height: 320px; white-space: pre-wrap; overflow: auto; }
    .badge { display:inline-block; padding: 4px 10px; border-radius: 999px; background:#eee; margin-left:10px; }
    input { width: 360px; padding: 10px; border-radius: 8px; border: 1px solid #ccc; }
    button { padding: 10px 14px; border-radius: 8px; border: 1px solid #ccc; cursor: pointer; }
    .muted { color:#666; font-size: 12px; }
  </style>
</head>
<body>
  <h1>Live Call Assist <span id="status" class="badge">disconnected</span></h1>

  <div style="margin:12px 0 18px 0;">
    <input id="token" placeholder="any-string-you-want" />
    <button id="connectBtn">Connect</button>
    <div class="muted">This only connects your browser to the dashboard feed. Twilio connects separately.</div>
  </div>

  <div class="row">
    <div class="col">
      <h3>Transcript (live)</h3>
      <div id="transcript" class="box"></div>
    </div>
    <div class="col">
      <h3>Suggested Agent Response (live)</h3>
      <div id="suggestion" class="box"></div>
    </div>
  </div>

<script>
  let ws;
  const statusEl = document.getElementById("status");
  const transcriptEl = document.getElementById("transcript");
  const suggestionEl = document.getElementById("suggestion");

  function setStatus(s) {
    statusEl.textContent = s;
    statusEl.style.background = (s === "connected") ? "#d7ffd7" : "#eee";
  }

  function connect() {
    const token = document.getElementById("token").value || "x";
    const proto = location.protocol === "https:" ? "wss" : "ws";
    ws = new WebSocket(\`\${proto}://\${location.host}/dashboard?token=\${encodeURIComponent(token)}\`);

    ws.onopen = () => setStatus("connected");
    ws.onclose = () => setStatus("disconnected");
    ws.onerror = () => setStatus("error");

    ws.onmessage = (ev) => {
      try {
        const msg = JSON.parse(ev.data);
        if (msg.type === "call") {
          // optional metadata hook
        }
        if (msg.type === "transcript") {
          transcriptEl.textContent = msg.payload.text || "";
        }
        if (msg.type === "suggestion") {
          suggestionEl.textContent = msg.payload.text || "";
        }
        if (msg.type === "info") {
          suggestionEl.textContent = msg.payload.text || "";
        }
      } catch (e) {}
    };
  }

  document.getElementById("connectBtn").onclick = connect;
  setStatus("disconnected");
</script>
</body>
</html>`;
}

function openaiRealtimeWS() {
  const url = `wss://api.openai.com/v1/realtime?model=${encodeURIComponent(OPENAI_MODEL)}`;
  const ws = new WebSocket(url, {
    headers: {
      Authorization: `Bearer ${OPENAI_API_KEY}`,
      "OpenAI-Beta": "realtime=v1",
    },
  });
  return ws;
}

function initOpenAISession(openaiWs) {
  // Enable transcription + VAD so you actually get usable turns.
  const sessionUpdate = {
    type: "session.update",
    session: {
      modalities: ["text"],
      turn_detection: { type: "server_vad" },

      // Twilio Media Streams = PCMU (mulaw) at 8k. No transcoding needed.
      input_audio_format: { type: "audio/pcmu" },

      // This is the missing piece for your “transcriber”.
      input_audio_transcription: { model: TRANSCRIBE_MODEL },

      // System rules for the suggestion generator:
      instructions:
        "You are a live call assistant for Deterministic Outcomes. " +
        "Your job: produce short, high-confidence suggested replies for the HUMAN agent. " +
        "Ask 1-2 clarifying questions max if needed. " +
        "Be direct, professional, and avoid fluff. " +
        "Never pretend you performed actions you did not do.",
    },
  };

  openaiWs.send(JSON.stringify(sessionUpdate));
}

function requestSuggestionFromTranscript(openaiWs, transcriptText) {
  // Out-of-band suggestion generation from the latest transcript.
  // Using response.create with conversation:"none" avoids building long convo state.
  const req = {
    type: "response.create",
    response: {
      conversation: "none",
      modalities: ["text"],
      instructions:
        "Generate the next thing the HUMAN agent should say. " +
        "Output only the exact agent reply (no labels). " +
        "If the caller asked multiple things, prioritize booking/qualification. " +
        "Keep it under 70 words.\n\n" +
        "CALLER SAID:\n" +
        transcriptText,
    },
  };
  openaiWs.send(JSON.stringify(req));
}

const server = http.createServer((req, res) => {
  const u = new URL(req.url, `http://${req.headers.host}`);

  if (u.pathname === "/health") {
    return json(res, 200, {
      ok: true,
      ts: new Date().toISOString(),
      activeCall: state.activeCall
        ? { callSid: state.activeCall.callSid, streamSid: state.activeCall.streamSid }
        : null,
    });
  }

  if (u.pathname === "/dashboard") {
    const body = dashboardHTML();
    res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
    return res.end(body);
  }

  // Fix your Twilio statusCallback 404.
  if (u.pathname === "/twilio-stream-status") {
    let buf = "";
    req.on("data", (d) => (buf += d));
    req.on("end", () => {
      // don’t spam logs in production; keep it light
      json(res, 200, { ok: true });
    });
    return;
  }

  res.writeHead(404, { "Content-Type": "text/plain" });
  res.end("Not found");
});

const wss = new WebSocketServer({ noServer: true });

server.on("upgrade", (req, socket, head) => {
  const u = new URL(req.url, `http://${req.headers.host}`);

  if (u.pathname !== "/stream" && u.pathname !== "/dashboard") {
    socket.destroy();
    return;
  }

  wss.handleUpgrade(req, socket, head, (ws) => {
    ws._path = u.pathname;
    ws._query = Object.fromEntries(u.searchParams.entries());
    wss.emit("connection", ws, req);
  });
});

wss.on("connection", (ws) => {
  if (ws._path === "/dashboard") {
    state.dashboards.add(ws);

    ws.send(
      JSON.stringify({
        type: "info",
        payload: { text: state.activeCall ? "connected (call active)" : "connected (no active call)" },
      })
    );

    ws.on("close", () => state.dashboards.delete(ws));
    return;
  }

  // Twilio Media Stream WS (/stream)
  let openaiWs = null;
  let lastTranscript = "";
  let lastSuggestion = "";
  let started = false;

  ws.on("message", (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }

    if (msg.event === "start") {
      started = true;
      const callSid = msg?.start?.callSid || "unknown_callSid";
      const streamSid = msg?.start?.streamSid || "unknown_streamSid";

      state.activeCall = {
        callSid,
        streamSid,
        startedAt: new Date().toISOString(),
        lastTranscript: "",
        lastSuggestion: "",
      };

      broadcast("call", { callSid, streamSid });

      openaiWs = openaiRealtimeWS();

      openaiWs.on("open", () => {
        initOpenAISession(openaiWs);
        broadcast("info", { text: `OpenAI realtime connected (${OPENAI_MODEL})` });
      });

      openaiWs.on("message", (data) => {
        let evt;
        try {
          evt = JSON.parse(data.toString());
        } catch {
          return;
        }

        // 1) Transcription events (this is what you were missing)
        if (evt.type === "conversation.item.input_audio_transcription.delta") {
          const delta = evt.delta || "";
          if (delta) {
            lastTranscript += delta;
            state.activeCall.lastTranscript = lastTranscript;
            broadcast("transcript", { text: lastTranscript });
          }
          return;
        }

        if (evt.type === "conversation.item.input_audio_transcription.completed") {
          const t = evt.transcript || lastTranscript;
          lastTranscript = t || lastTranscript;

          state.activeCall.lastTranscript = lastTranscript;
          broadcast("transcript", { text: lastTranscript });

          // Trigger a suggestion whenever a turn completes.
          requestSuggestionFromTranscript(openaiWs, lastTranscript);
          return;
        }

        // 2) Suggested response text deltas
        if (evt.type === "response.text.delta" || evt.type === "response.output_text.delta") {
          const d = evt.delta || "";
          if (d) {
            lastSuggestion += d;
            state.activeCall.lastSuggestion = lastSuggestion;
            broadcast("suggestion", { text: lastSuggestion });
          }
          return;
        }

        if (evt.type === "response.done") {
          // reset buffer for next suggestion
          lastSuggestion = "";
          return;
        }

        if (evt.type === "error") {
          broadcast("info", { text: `OpenAI error: ${evt.message || JSON.stringify(evt)}` });
        }
      });

      openaiWs.on("close", () => {
        broadcast("info", { text: "OpenAI realtime disconnected" });
      });

      openaiWs.on("error", (e) => {
        broadcast("info", { text: `OpenAI WS error: ${e?.message || String(e)}` });
      });

      return;
    }

    if (msg.event === "media") {
      if (!openaiWs || openaiWs.readyState !== WebSocket.OPEN) return;

      // Twilio sends base64 audio already PCMU.
      const payload = msg?.media?.payload;
      if (!payload) return;

      openaiWs.send(
        JSON.stringify({
          type: "input_audio_buffer.append",
          audio: payload,
        })
      );
      return;
    }

    if (msg.event === "stop") {
      broadcast("info", { text: "call ended: twilio stop" });
      if (openaiWs && openaiWs.readyState === WebSocket.OPEN) openaiWs.close();
      state.activeCall = null;
      return;
    }
  });

  ws.on("close", () => {
    if (started) broadcast("info", { text: "twilio stream disconnected" });
    if (openaiWs && openaiWs.readyState === WebSocket.OPEN) openaiWs.close();
    state.activeCall = null;
  });
});

server.listen(PORT, () => {
  console.log(`HTTP+WS server listening on port ${PORT}`);
  console.log(`Dashboard: http://localhost:${PORT}/dashboard`);
  console.log(`Health:    http://localhost:${PORT}/health`);
});
