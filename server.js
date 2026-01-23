import http from "http";
import { WebSocketServer } from "ws";
import WebSocket from "ws";
import { parse as parseUrl } from "url";

const PORT = process.env.PORT || 10000;

const OPENAI_API_KEY = process.env.OPENAI_API_KEY;
const DASHBOARD_TOKEN = process.env.DASHBOARD_TOKEN;
const OPENAI_MODEL = process.env.OPENAI_MODEL || "gpt-realtime"; // override with env

if (!OPENAI_API_KEY) {
  console.error("Missing env: OPENAI_API_KEY");
  process.exit(1);
}
if (!DASHBOARD_TOKEN) {
  console.error("Missing env: DASHBOARD_TOKEN");
  process.exit(1);
}

/**
 * One active call at a time is the simplest operationally.
 */
let activeCall = null; // { callSid, streamSid, twilioWs, openaiWs, dashboardClients:Set, ... }

function nowIso() {
  return new Date().toISOString();
}

function safeJsonParse(s) {
  try {
    return JSON.parse(s);
  } catch {
    return null;
  }
}

function sendWsJson(ws, obj) {
  if (!ws || ws.readyState !== WebSocket.OPEN) return false;
  ws.send(JSON.stringify(obj));
  return true;
}

function broadcastToDashboard(payload) {
  if (!activeCall) return;
  for (const client of activeCall.dashboardClients) {
    if (client.readyState === WebSocket.OPEN) client.send(JSON.stringify(payload));
  }
}

function resetActiveCall(reason) {
  if (!activeCall) return;

  console.log(`[${nowIso()}] Resetting active call (${reason})`, {
    callSid: activeCall.callSid,
    streamSid: activeCall.streamSid,
  });

  try {
    if (activeCall.suggestionTimer) clearInterval(activeCall.suggestionTimer);
  } catch {}

  try {
    if (activeCall.openaiWs && activeCall.openaiWs.readyState === WebSocket.OPEN) {
      activeCall.openaiWs.close(1000, "call ended");
    }
  } catch {}

  try {
    if (activeCall.twilioWs && activeCall.twilioWs.readyState === WebSocket.OPEN) {
      activeCall.twilioWs.close(1000, "call ended");
    }
  } catch {}

  try {
    for (const client of activeCall.dashboardClients) {
      if (client.readyState === WebSocket.OPEN) {
        client.send(
          JSON.stringify({
            type: "call.ended",
            ts: nowIso(),
            callSid: activeCall.callSid,
            streamSid: activeCall.streamSid,
            reason,
          })
        );
      }
    }
  } catch {}

  activeCall = null;
}

/**
 * IMPORTANT FIX:
 * - Twilio media is appended continuously.
 * - OpenAI Realtime transcription does NOT reliably emit transcript events
 *   unless we COMMIT the input_audio_buffer (typically on VAD speech_stopped).
 */
function commitOpenAIAudioBuffer(tag = "") {
  if (!activeCall?.openaiWs || activeCall.openaiWs.readyState !== WebSocket.OPEN) return;

  // Commit => tells server "process what you have into a conversation item"
  sendWsJson(activeCall.openaiWs, { type: "input_audio_buffer.commit" });

  // Clear => start fresh for next utterance (prevents mixing segments)
  sendWsJson(activeCall.openaiWs, { type: "input_audio_buffer.clear" });

  broadcastToDashboard({
    type: "audio.committed",
    ts: nowIso(),
    callSid: activeCall?.callSid,
    tag,
  });
}

/**
 * OpenAI Realtime WS connection.
 */
function openOpenAIRealtimeForCall(callSid) {
  const url = `wss://api.openai.com/v1/realtime?model=${encodeURIComponent(OPENAI_MODEL)}`;

  const openaiWs = new WebSocket(url, {
    headers: { Authorization: `Bearer ${OPENAI_API_KEY}` },
  });

  openaiWs.on("open", () => {
    console.log(`[${nowIso()}] OpenAI Realtime connected`, { callSid, model: OPENAI_MODEL });

    // Configure session:
    // - g711_ulaw matches Twilio Media Streams payload.
    // - enable input_audio_transcription so we get transcript events.
    // - server_vad so we can commit on speech_stopped + cancel suggestions on speech_started.
    sendWsJson(openaiWs, {
      type: "session.update",
      session: {
        type: "realtime",
        modalities: ["text"],
        input_audio_format: "g711_ulaw",

        input_audio_transcription: {
          model: "gpt-4o-mini-transcribe",
          language: "en",
        },

        turn_detection: {
          type: "server_vad",
          create_response: false,
          interrupt_response: true,
        },

        instructions: [
          "You are a real-time call assistant for Deterministic Outcomes.",
          "Suggest exactly what the human agent should say next while the caller is speaking.",
          "Be concise. Output 1–2 short sentences max.",
          "Ask one clarifying question if needed.",
          "Avoid filler.",
        ].join("\n"),
      },
    });

    broadcastToDashboard({
      type: "openai.connected",
      ts: nowIso(),
      callSid,
      model: OPENAI_MODEL,
    });
  });

  openaiWs.on("message", (raw) => {
    const evt = safeJsonParse(raw.toString());
    if (!evt || !evt.type) return;

    switch (evt.type) {
      case "error": {
        console.error(`[${nowIso()}] OpenAI error`, evt.error || evt);
        broadcastToDashboard({
          type: "openai.error",
          ts: nowIso(),
          callSid: activeCall?.callSid,
          error: evt.error || evt,
        });
        break;
      }

      // Transcript events
      case "conversation.item.input_audio_transcription.delta": {
        broadcastToDashboard({
          type: "transcript.delta",
          ts: nowIso(),
          callSid: activeCall?.callSid,
          item_id: evt.item_id,
          delta: evt.delta || "",
        });
        break;
      }
      case "conversation.item.input_audio_transcription.completed": {
        broadcastToDashboard({
          type: "transcript.completed",
          ts: nowIso(),
          callSid: activeCall?.callSid,
          item_id: evt.item_id,
          transcript: evt.transcript || "",
        });
        break;
      }

      // VAD events
      case "input_audio_buffer.speech_started": {
        if (activeCall) {
          activeCall.callerSpeaking = true;

          // Cancel any in-progress suggestion so we don’t talk over caller.
          if (activeCall.openaiResponseInProgress) {
            sendWsJson(activeCall.openaiWs, { type: "response.cancel" });
          }
        }

        broadcastToDashboard({
          type: "vad.speech_started",
          ts: nowIso(),
          callSid: activeCall?.callSid,
        });
        break;
      }

      case "input_audio_buffer.speech_stopped": {
        if (activeCall) activeCall.callerSpeaking = false;

        broadcastToDashboard({
          type: "vad.speech_stopped",
          ts: nowIso(),
          callSid: activeCall?.callSid,
        });

        // 🔥 FIX: commit buffer here so transcription actually finalizes and emits events
        commitOpenAIAudioBuffer("vad.speech_stopped");
        break;
      }

      // Suggestion streaming (text deltas)
      case "response.created": {
        if (activeCall) {
          activeCall.openaiResponseInProgress = true;
          activeCall.lastResponseId = evt.response?.id || null;
          activeCall.suggestionText = "";
          broadcastToDashboard({
            type: "suggestion.started",
            ts: nowIso(),
            callSid: activeCall.callSid,
            response_id: activeCall.lastResponseId,
          });
        }
        break;
      }

      case "response.output_text.delta": {
        const delta = evt.delta || "";
        if (activeCall) activeCall.suggestionText += delta;

        broadcastToDashboard({
          type: "suggestion.delta",
          ts: nowIso(),
          callSid: activeCall?.callSid,
          response_id: evt.response_id,
          delta,
        });
        break;
      }

      case "response.output_text.done": {
        broadcastToDashboard({
          type: "suggestion.done",
          ts: nowIso(),
          callSid: activeCall?.callSid,
          response_id: evt.response_id,
          text: evt.text || "",
        });
        break;
      }

      case "response.done": {
        if (activeCall) activeCall.openaiResponseInProgress = false;
        broadcastToDashboard({
          type: "response.done",
          ts: nowIso(),
          callSid: activeCall?.callSid,
          response: evt.response,
        });
        break;
      }

      default:
        break;
    }
  });

  openaiWs.on("close", (code, reasonBuf) => {
    const reason = reasonBuf?.toString?.() || "";
    console.log(`[${nowIso()}] OpenAI WS closed`, { code, reason, callSid });
    broadcastToDashboard({
      type: "openai.closed",
      ts: nowIso(),
      callSid,
      code,
      reason,
    });
  });

  openaiWs.on("error", (err) => {
    console.error(`[${nowIso()}] OpenAI WS error`, err);
    broadcastToDashboard({
      type: "openai.ws_error",
      ts: nowIso(),
      callSid,
      message: err?.message || String(err),
    });
  });

  return openaiWs;
}

/**
 * Trigger suggestions continuously with a tight loop.
 * Requirement: “as the customer speaks” (not post-call).
 */
function startSuggestionLoop() {
  if (!activeCall) return;

  const cadenceMs = 650;
  activeCall.suggestionTimer = setInterval(() => {
    if (!activeCall) return;
    const ws = activeCall.openaiWs;
    if (!ws || ws.readyState !== WebSocket.OPEN) return;

    // Don’t spam: if a response is already streaming, skip.
    if (activeCall.openaiResponseInProgress) return;

    // If we have received audio recently, generate a suggestion.
    const sinceAudioMs = Date.now() - (activeCall.lastAudioAt || 0);
    if (sinceAudioMs > 2000) return;

    sendWsJson(ws, {
      type: "response.create",
      response: {
        modalities: ["text"],
        max_output_tokens: 90,
        instructions: [
          "Generate the best next thing the agent should say RIGHT NOW.",
          "Output only the agent’s words (no labels).",
          "1–2 short sentences max.",
        ].join("\n"),
      },
    });
  }, cadenceMs);
}

/**
 * HTTP server:
 * - /health
 * - /dashboard (HTML)
 */
const server = http.createServer((req, res) => {
  const { pathname } = parseUrl(req.url, true);

  if (pathname === "/health") {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(
      JSON.stringify({
        ok: true,
        ts: nowIso(),
        activeCall: activeCall ? { callSid: activeCall.callSid, streamSid: activeCall.streamSid } : null,
      })
    );
    return;
  }

  if (pathname === "/dashboard") {
    res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
    res.end(DASHBOARD_HTML);
    return;
  }

  res.writeHead(404, { "Content-Type": "text/plain" });
  res.end("Not found");
});

/**
 * Two WebSocket servers on the same port:
 * - /stream    : Twilio Media Streams
 * - /dashboard : Agent dashboard WS
 */
const wssTwilio = new WebSocketServer({ noServer: true });
const wssDash = new WebSocketServer({ noServer: true });

server.on("upgrade", (req, socket, head) => {
  const { pathname, query } = parseUrl(req.url, true);

  if (pathname === "/stream") {
    wssTwilio.handleUpgrade(req, socket, head, (ws) => wssTwilio.emit("connection", ws, req));
    return;
  }

  if (pathname === "/dashboard") {
    const token = query?.token;
    if (token !== DASHBOARD_TOKEN) {
      socket.write("HTTP/1.1 401 Unauthorized\r\n\r\n");
      socket.destroy();
      return;
    }
    wssDash.handleUpgrade(req, socket, head, (ws) => wssDash.emit("connection", ws, req));
    return;
  }

  socket.write("HTTP/1.1 404 Not Found\r\n\r\n");
  socket.destroy();
});

wssDash.on("connection", (ws) => {
  console.log(`[${nowIso()}] Dashboard client connected`);

  if (!activeCall) {
    activeCall = {
      callSid: null,
      streamSid: null,
      twilioWs: null,
      openaiWs: null,
      dashboardClients: new Set(),
      openaiResponseInProgress: false,
      callerSpeaking: false,
      lastAudioAt: 0,
      suggestionText: "",
      suggestionTimer: null,
      lastResponseId: null,
    };
  }

  activeCall.dashboardClients.add(ws);

  ws.send(
    JSON.stringify({
      type: "status",
      ts: nowIso(),
      activeCall: activeCall.callSid ? { callSid: activeCall.callSid, streamSid: activeCall.streamSid } : null,
    })
  );

  ws.on("close", () => {
    console.log(`[${nowIso()}] Dashboard client disconnected`);
    if (activeCall) {
      activeCall.dashboardClients.delete(ws);
      if (!activeCall.twilioWs && activeCall.dashboardClients.size === 0) activeCall = null;
    }
  });
});

wssTwilio.on("connection", (ws) => {
  console.log(`[${nowIso()}] Twilio stream connected`);

  if (activeCall?.twilioWs) resetActiveCall("new call connected");

  activeCall =
    activeCall || {
      callSid: null,
      streamSid: null,
      twilioWs: null,
      openaiWs: null,
      dashboardClients: new Set(),
      openaiResponseInProgress: false,
      callerSpeaking: false,
      lastAudioAt: 0,
      suggestionText: "",
      suggestionTimer: null,
      lastResponseId: null,
    };

  activeCall.twilioWs = ws;

  ws.on("message", (msg) => {
    const data = safeJsonParse(msg.toString());
    if (!data || !data.event) return;

    if (data.event === "start") {
      const callSid = data?.start?.callSid || null;
      const streamSid = data?.start?.streamSid || null;

      activeCall.callSid = callSid;
      activeCall.streamSid = streamSid;

      console.log(`[${nowIso()}] Stream started`, { callSid, streamSid });

      activeCall.openaiWs = openOpenAIRealtimeForCall(callSid);

      startSuggestionLoop();

      broadcastToDashboard({
        type: "call.started",
        ts: nowIso(),
        callSid,
        streamSid,
      });
      return;
    }

    if (data.event === "media") {
      const b64 = data?.media?.payload;
      if (!b64) return;

      activeCall.lastAudioAt = Date.now();

      if (activeCall.openaiWs && activeCall.openaiWs.readyState === WebSocket.OPEN) {
        sendWsJson(activeCall.openaiWs, {
          type: "input_audio_buffer.append",
          audio: b64,
        });
      }
      return;
    }

    if (data.event === "stop") {
      console.log(`[${nowIso()}] Stream stopped`, {
        callSid: activeCall?.callSid,
        streamSid: activeCall?.streamSid,
      });

      // Commit one last time in case Twilio stops before VAD speech_stopped fires.
      commitOpenAIAudioBuffer("twilio.stop");

      resetActiveCall("twilio stop");
      return;
    }
  });

  ws.on("close", () => {
    console.log(`[${nowIso()}] Twilio stream disconnected`);
    // same safety commit
    commitOpenAIAudioBuffer("twilio.ws.close");
    resetActiveCall("twilio ws close");
  });

  ws.on("error", (err) => {
    console.error(`[${nowIso()}] Twilio WS error`, err);
    commitOpenAIAudioBuffer("twilio.ws.error");
    resetActiveCall("twilio ws error");
  });
});

server.listen(PORT, () => {
  console.log(`HTTP+WS server listening on port ${PORT}`);
  console.log(`Twilio WS:    ws(s)://<host>/stream`);
  console.log(`Dashboard:    http(s)://<host>/dashboard   (WS: /dashboard?token=...)`);
});

const DASHBOARD_HTML = `<!doctype html>
<html>
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width,initial-scale=1" />
  <title>Deterministic Outcomes – Live Call Assist</title>
  <style>
    body { font-family: system-ui, -apple-system, Segoe UI, Roboto, Arial, sans-serif; margin: 16px; }
    .row { display: flex; gap: 16px; flex-wrap: wrap; }
    .card { border: 1px solid #ddd; border-radius: 10px; padding: 12px; flex: 1; min-width: 320px; }
    .title { font-weight: 700; margin-bottom: 8px; }
    pre { white-space: pre-wrap; word-wrap: break-word; margin: 0; }
    .meta { color: #666; font-size: 12px; margin-top: 8px; }
    input { padding: 8px; width: 340px; max-width: 100%; }
    button { padding: 8px 10px; }
    .pill { display:inline-block; padding: 2px 8px; border-radius: 999px; background:#f2f2f2; font-size: 12px; margin-left: 8px; }
  </style>
</head>
<body>
  <h2>Live Call Assist <span class="pill" id="conn">disconnected</span></h2>

  <div style="margin: 10px 0;">
    <input id="token" placeholder="DASHBOARD_TOKEN" type="password" />
    <button id="connectBtn">Connect</button>
    <span class="meta" id="status"></span>
  </div>

  <div class="row">
    <div class="card">
      <div class="title">Transcript (live)</div>
      <pre id="transcript"></pre>
      <div class="meta" id="callMeta"></div>
    </div>
    <div class="card">
      <div class="title">Suggested Agent Response (live)</div>
      <pre id="suggestion"></pre>
      <div class="meta" id="vadMeta"></div>
    </div>
  </div>

<script>
(() => {
  const connEl = document.getElementById("conn");
  const tokenEl = document.getElementById("token");
  const btn = document.getElementById("connectBtn");
  const statusEl = document.getElementById("status");
  const transcriptEl = document.getElementById("transcript");
  const suggestionEl = document.getElementById("suggestion");
  const callMetaEl = document.getElementById("callMeta");
  const vadMetaEl = document.getElementById("vadMeta");

  let ws = null;
  let callSid = null;
  let streamSid = null;

  function setConn(state) { connEl.textContent = state; }
  function setStatus(s) { statusEl.textContent = s || ""; }

  function setCallMeta() {
    callMetaEl.textContent = callSid ? ("callSid: " + callSid + " | streamSid: " + streamSid) : "No active call yet.";
  }

  function connect() {
    const token = tokenEl.value.trim();
    if (!token) { setStatus("Enter DASHBOARD_TOKEN."); return; }

    const proto = (location.protocol === "https:") ? "wss" : "ws";
    const url = proto + "://" + location.host + "/dashboard?token=" + encodeURIComponent(token);

    ws = new WebSocket(url);
    setStatus("connecting...");
    setConn("connecting");

    ws.onopen = () => { setConn("connected"); setStatus(""); };
    ws.onclose = () => { setConn("disconnected"); setStatus("closed"); };
    ws.onerror = () => { setConn("error"); setStatus("ws error"); };

    ws.onmessage = (e) => {
      const msg = JSON.parse(e.data);

      if (msg.type === "status") {
        if (msg.activeCall) { callSid = msg.activeCall.callSid; streamSid = msg.activeCall.streamSid; }
        setCallMeta();
        return;
      }

      if (msg.type === "call.started") {
        callSid = msg.callSid;
        streamSid = msg.streamSid;
        transcriptEl.textContent = "";
        suggestionEl.textContent = "";
        vadMetaEl.textContent = "";
        setCallMeta();
        return;
      }

      if (msg.type === "call.ended") {
        setCallMeta();
        vadMetaEl.textContent = "call ended: " + (msg.reason || "");
        return;
      }

      if (msg.type === "audio.committed") {
        // useful debug signal
        // vadMetaEl.textContent = "audio committed (" + (msg.tag || "") + ")";
        return;
      }

      if (msg.type === "transcript.delta") { transcriptEl.textContent += msg.delta; return; }
      if (msg.type === "transcript.completed") { transcriptEl.textContent += "\\n"; return; }

      if (msg.type === "suggestion.started") { suggestionEl.textContent = ""; return; }
      if (msg.type === "suggestion.delta") { suggestionEl.textContent += msg.delta; return; }

      if (msg.type === "vad.speech_started") { vadMetaEl.textContent = "caller speaking…"; return; }
      if (msg.type === "vad.speech_stopped") { vadMetaEl.textContent = "caller paused"; return; }

      if (msg.type === "openai.error") {
        vadMetaEl.textContent = "OpenAI error: " + (msg.error?.message || JSON.stringify(msg.error));
        return;
      }
    };
  }

  btn.addEventListener("click", connect);
  setCallMeta();
  setConn("disconnected");
})();
</script>
</body>
</html>`;
