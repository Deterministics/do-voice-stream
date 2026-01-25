// server.js
import express from "express";
import http from "http";
import { WebSocketServer, WebSocket } from "ws";

const PORT = process.env.PORT || 10000;

const OPENAI_API_KEY = process.env.OPENAI_API_KEY;
const DASHBOARD_TOKEN = process.env.DASHBOARD_TOKEN || "any-string-you-want";
const OPENAI_MODEL = process.env.OPENAI_MODEL || "gpt-4o-realtime-preview";

if (!OPENAI_API_KEY) {
  console.warn("[WARN] OPENAI_API_KEY is not set. OpenAI connection will fail.");
}

const app = express();
const server = http.createServer(app);

const dashboardWss = new WebSocketServer({ noServer: true });
const twilioWss = new WebSocketServer({ noServer: true });

const dashboardClients = new Set();

const globalState = {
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
  broadcast({
    type: "status",
    twilioConnected: globalState.twilioConnected,
    openaiConnected: globalState.openaiConnected,
    dashboardClients: dashboardClients.size,
  });
}

function logDash(line) {
  broadcast({ type: "log", text: line });
}

function logServer(line) {
  console.log(line);
  logDash(line);
}

// --------------------
// HTTP routes
// --------------------
app.get("/health", (req, res) => res.status(200).send("ok"));

app.get("/dashboard", (req, res) => {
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

    const url = (location.protocol === "https:" ? "wss://" : "ws://") + location.host + "/dashboard-ws?token=" + encodeURIComponent(token);
    ws = new WebSocket(url);

    ws.onopen = () => { setPill(pillDash, true, "dashboard"); log("[dashboard] connected"); };
    ws.onclose = () => { setPill(pillDash, false, "dashboard"); log("[dashboard] closed"); };

    ws.onmessage = (ev) => {
      let msg;
      try { msg = JSON.parse(ev.data); } catch { return; }

      if (msg.type === "status") {
        setPill(pillTwilio, !!msg.twilioConnected, "twilio");
        setPill(pillOpenAI, !!msg.openaiConnected, "openai");
        return;
      }

      if (msg.type === "log") return log(msg.text);
      if (msg.type === "openai_error") return log("[openai_error] " + msg.text);

      if (msg.type === "transcript") {
        transcriptEl.value += (transcriptEl.value ? "\\n" : "") + msg.text;
        transcriptEl.scrollTop = transcriptEl.scrollHeight;
        return;
      }

      if (msg.type === "suggestion_reset") {
        suggestionEl.value = "";
        return;
      }

      // We only want ONE final suggested response per turn.
      // Keep "suggestion_chunk" as the final write.
      if (msg.type === "suggestion_chunk") {
        suggestionEl.value = msg.text; // overwrite (no separators, no accumulation)
        suggestionEl.scrollTop = suggestionEl.scrollHeight;
        return;
      }

      // (kept for compatibility; server no longer emits streaming suggestion deltas by default)
      if (msg.type === "suggestion") {
        suggestionEl.value = msg.text;
        suggestionEl.scrollTop = suggestionEl.scrollHeight;
        return;
      }
    };
  };

  document.getElementById("resetBtn").onclick = async () => {
    await fetch("/force-reset", { method: "POST" });
    log("[ui] force reset requested");
    suggestionEl.value = "";
  };
</script>
</body>
</html>`;
  res.status(200).send(html);
});

app.post("/force-reset", express.json(), (req, res) => {
  globalState.forceReset = true;
  broadcast({ type: "suggestion_reset" });
  logServer("[UI] force reset flagged");
  res.status(200).json({ ok: true });
});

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
  let lastTranscript = "";
  let lastCreateAt = 0;

  // === TUNING: delayed + replaceable trigger ===
  let pendingTranscript = null;
  let pendingTimer = null;

  // Requested: more delay after last utterance
  const RESPONSE_DELAY_MS = 1200; // tune 1000–1500ms

  // IMPORTANT: to kill flicker + duplicates, default to FINAL-ONLY output
  // (no streaming deltas, no output_item.added emitting duplicates)
  const STREAM_PARTIAL_SUGGESTION = false;

  // Track per-response emission so we never emit twice for the same response
  let activeResponseId = null;
  let finalEmittedForActive = false;

  const emitFinalSuggestion = (text) => {
    if (!text) return;
    broadcast({ type: "suggestion_chunk", text });
  };

  function extractTextFromOutput(outputArr) {
    let out = "";
    if (!Array.isArray(outputArr)) return out;

    for (const item of outputArr) {
      const content = item?.content;
      if (!Array.isArray(content)) continue;

      for (const c of content) {
        const t =
          (typeof c?.text === "string" && c.text) ||
          (typeof c?.transcript === "string" && c.transcript) ||
          (typeof c?.delta === "string" && c.delta) ||
          "";
        if (t) out += t;
      }
    }
    return out.trim();
  }

  // HARD fallback (keep, but only used if output is empty)
  function deepFindText(root, maxChars = 2000) {
    const preferredKeys = new Set(["text", "output_text", "transcript", "delta"]);
    const seen = new Set();
    const queue = [root];
    let result = "";

    while (queue.length && result.length < maxChars) {
      const cur = queue.shift();
      if (!cur || typeof cur !== "object") continue;
      if (seen.has(cur)) continue;
      seen.add(cur);

      if (Array.isArray(cur)) {
        for (const v of cur) queue.push(v);
        continue;
      }

      for (const k of Object.keys(cur)) {
        if (!preferredKeys.has(k)) continue;
        const v = cur[k];
        if (typeof v === "string" && v.trim()) {
          result += (result ? "\n" : "") + v.trim();
          if (result.length >= maxChars) return result.slice(0, maxChars);
        } else if (v && typeof v === "object") {
          queue.push(v);
        }
      }

      for (const k of Object.keys(cur)) {
        if (preferredKeys.has(k)) continue;
        const v = cur[k];
        if (typeof v === "string" && v.trim()) {
          const s = v.trim();
          if (s.length <= 800) {
            result += (result ? "\n" : "") + s;
            if (result.length >= maxChars) return result.slice(0, maxChars);
          }
        } else if (v && typeof v === "object") {
          queue.push(v);
        }
      }
    }

    return result.slice(0, maxChars).trim();
  }

  ws.on("open", () => {
    globalState.openaiConnected = true;
    sendStatus();
    logServer(`[OpenAI] connected (${OPENAI_MODEL})`);

    ws.send(
      JSON.stringify({
        type: "session.update",
        session: {
          modalities: ["text"],
          input_audio_format: "g711_ulaw",
          temperature: 0.7,
          turn_detection: { type: "server_vad" },
          input_audio_transcription: { model: "gpt-4o-mini-transcribe" },
          instructions:
            "You are a call-coach. Produce concise suggested replies for the agent. " +
            "Do not mention you are an AI. Ask one clarifying question when needed.",
        },
      })
    );
  });

  ws.on("close", (code, reason) => {
    globalState.openaiConnected = false;
    sendStatus();
    logServer(`[OpenAI] closed ${code} ${reason || ""}`);
  });

  ws.on("error", (err) => {
    globalState.openaiConnected = false;
    sendStatus();
    logServer(`[OpenAI] error ${err?.message || err}`);
  });

  ws.on("message", (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString("utf8"));
    } catch {
      return;
    }

    if (typeof msg.type === "string" && (msg.type.startsWith("response.") || msg.type === "error")) {
      console.log("[OpenAI evt]", msg.type);
    }

    // Force reset
    if (globalState.forceReset) {
      globalState.forceReset = false;

      responseInFlight = false;
      lastTranscript = "";
      lastCreateAt = 0;

      pendingTranscript = null;
      if (pendingTimer) {
        clearTimeout(pendingTimer);
        pendingTimer = null;
      }

      activeResponseId = null;
      finalEmittedForActive = false;

      try {
        ws.send(JSON.stringify({ type: "response.cancel" }));
      } catch {}
      logServer("[OpenAI] force reset applied (response.cancel + gate reset)");
    }

    // Errors
    if (msg.type === "error") {
      const text = msg.error?.message || JSON.stringify(msg);
      broadcast({ type: "openai_error", text });
      logServer(`[OpenAI] error event: ${text}`);

      if (msg.error?.code === "conversation_already_has_active_response") {
        responseInFlight = true;
      } else {
        responseInFlight = false;
      }
      return;
    }

    // Capture response id (helps prevent duplicate final emits)
    if (msg.type === "response.created") {
      activeResponseId = msg.response?.id || null;
      finalEmittedForActive = false;
      return;
    }

    // Transcription completed
    if (msg.type === "conversation.item.input_audio_transcription.completed") {
      const text = (msg.transcript || "").trim();
      if (!text) return;

      // Transcript stays IMMEDIATE
      broadcast({ type: "transcript", text });

      // Same text suppression
      if (text === lastTranscript) return;
      lastTranscript = text;

      // Replace pending and restart timer
      pendingTranscript = text;

      if (pendingTimer) {
        clearTimeout(pendingTimer);
        pendingTimer = null;
      }

      pendingTimer = setTimeout(() => {
        pendingTimer = null;

        if (responseInFlight) return;

        const now = Date.now();
        const tooSoon = now - lastCreateAt < 450;
        if (tooSoon) return;

        responseInFlight = true;
        lastCreateAt = now;

        // Reset UI ONCE per response so there is ONLY one final suggestion visible.
        broadcast({ type: "suggestion_reset" });

        // Reset per-response emit guards for this turn
        activeResponseId = null;
        finalEmittedForActive = false;

        try {
          ws.send(
            JSON.stringify({
              type: "conversation.item.create",
              item: {
                type: "message",
                role: "user",
                content: [{ type: "input_text", text: pendingTranscript }],
              },
            })
          );
          logServer(
            `[OpenAI] conversation.item.create (delayed ${RESPONSE_DELAY_MS}ms): "${pendingTranscript.slice(0, 80)}${
              pendingTranscript.length > 80 ? "…" : ""
            }"`
          );
        } catch (e) {
          logServer("[OpenAI] conversation.item.create FAILED: " + (e?.message || e));
          responseInFlight = false;
          return;
        }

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
          logServer("[OpenAI] response.create sent (delayed)");
        } catch (e) {
          logServer("[OpenAI] response.create FAILED: " + (e?.message || e));
          responseInFlight = false;
        }
      }, RESPONSE_DELAY_MS);

      return;
    }

    // OPTIONAL: streaming deltas (disabled by default to eliminate flicker/duplicates)
    if (
      STREAM_PARTIAL_SUGGESTION &&
      (msg.type === "response.output_text.delta" ||
        msg.type === "response.text.delta" ||
        (typeof msg.type === "string" && msg.type.startsWith("response.") && msg.type.endsWith(".delta")))
    ) {
      const delta =
        (typeof msg?.delta === "string" && msg.delta) ||
        (typeof msg?.content?.[0]?.delta === "string" && msg.content[0].delta) ||
        (typeof msg?.item?.content?.[0]?.delta === "string" && msg.item.content[0].delta) ||
        (typeof msg?.content?.[0]?.text === "string" && msg.content[0].text) ||
        (typeof msg?.item?.content?.[0]?.text === "string" && msg.item.content[0].text) ||
        "";

      if (delta) broadcast({ type: "suggestion", text: delta });
      return;
    }

    // IMPORTANT: do NOT emit from output_item.added (this was a major duplicate source)
    // We only emit once from response.done.
    if (msg.type === "response.output_item.added") {
      return;
    }

    // Terminal: response.done
    if (msg.type === "response.done") {
      const status = msg.response?.status;
      const err = msg.response?.status_details?.error || msg.response?.error || null;

      if (status === "failed" || err) {
        const text =
          err?.message ||
          err?.code ||
          (typeof err === "string" ? err : "") ||
          JSON.stringify(err || msg.response || msg, null, 0);

        broadcast({ type: "openai_error", text });
        logServer(`[OpenAI] response.done FAILED: ${text}`);
        responseInFlight = false;
        return;
      }

      // De-dupe final emit: only once per response id (or once per in-flight if id missing)
      const rid = msg.response?.id || activeResponseId || null;
      if (rid && rid === activeResponseId && finalEmittedForActive) {
        responseInFlight = false;
        return;
      }
      activeResponseId = rid || activeResponseId;
      finalEmittedForActive = true;

      // Prefer official output extraction
      let full = extractTextFromOutput(msg.response?.output);

      // Only fallback if output is empty
      if (!full) full = deepFindText(msg, 2000);

      if (full) {
        emitFinalSuggestion(full);
        logServer(`[OpenAI] FINAL suggestion from response.done (${full.length} chars)`);
      } else {
        logServer("[OpenAI] response.done had NO extractable text (payload shape mismatch)");
      }

      responseInFlight = false;
      return;
    }

    if (msg.type === "response.completed" || msg.type === "response.cancelled" || msg.type === "response.failed") {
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

  // Support BOTH dashboard paths
  if (url.startsWith("/dashboard-ws") || url.startsWith("/dashboard/ws")) {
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
    sendStatus();
  });
});

// Twilio WS connections
twilioWss.on("connection", (twilioWs) => {
  globalState.twilioConnected = true;
  sendStatus();
  logServer("[Twilio] stream connected");

  const openaiWs = connectOpenAIRealtime();

  twilioWs.on("message", (data) => {
    let msg;
    try {
      msg = JSON.parse(data.toString("utf8"));
    } catch {
      return;
    }

    if (msg.event === "start") {
      logServer("[Twilio] --- call start ---");
      broadcast({ type: "suggestion_reset" }); // clear at call start
      return;
    }

    if (msg.event === "stop") {
      logServer("[Twilio] --- call stop ---");
      globalState.twilioConnected = false;
      sendStatus();
      try {
        if (openaiWs && openaiWs.readyState === WebSocket.OPEN) openaiWs.close();
      } catch {}
      return;
    }

    if (msg.event === "media") {
      const payload = msg.media?.payload;
      if (!payload) return;

      if (openaiWs && openaiWs.readyState === WebSocket.OPEN) {
        openaiWs.send(JSON.stringify({ type: "input_audio_buffer.append", audio: payload }));
      }
    }
  });

  twilioWs.on("close", () => {
    globalState.twilioConnected = false;
    sendStatus();
    logServer("[Twilio] stream closed");
    try {
      if (openaiWs && openaiWs.readyState === WebSocket.OPEN) openaiWs.close();
    } catch {}
  });

  twilioWs.on("error", (err) => {
    logServer("[Twilio] error " + (err?.message || err));
  });
});
