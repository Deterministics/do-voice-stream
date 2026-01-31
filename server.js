// server.js
import express from "express";
import http from "http";
import { WebSocketServer, WebSocket } from "ws";
import fs from "fs";
import path from "path";

const PORT = process.env.PORT || 10000;

const OPENAI_API_KEY = process.env.OPENAI_API_KEY;
const DASHBOARD_TOKEN = process.env.DASHBOARD_TOKEN || "any-string-you-want";
const OPENAI_MODEL = process.env.OPENAI_MODEL || "gpt-4o-realtime-preview";

// Knowledge file wiring (Deterministic Outcomes training)
const KNOWLEDGE_FILE = process.env.DO_KNOWLEDGE_FILE || "do_knowledge.txt";
const KNOWLEDGE_PATH = path.join(process.cwd(), KNOWLEDGE_FILE);

let DO_KNOWLEDGE = "";
try {
  DO_KNOWLEDGE = fs.readFileSync(KNOWLEDGE_PATH, "utf8").trim();
  console.log(`[BOOT] Loaded knowledge file: ${KNOWLEDGE_FILE} (${DO_KNOWLEDGE.length} chars)`);
} catch (err) {
  console.error(`[BOOT] FAILED to load knowledge file: ${KNOWLEDGE_FILE} at ${KNOWLEDGE_PATH}`);
  console.error(err);
  DO_KNOWLEDGE = "";
}

// Build a single authoritative instruction block.
// (No behavioral logic change elsewhere—only instruction text.)
function buildCoachInstructions() {
  const base =
    "You are the live call-coach for Deterministic Outcomes. " +
    "Your job is to generate a suggested agent reply only. " +
    "Keep it concise (1–3 sentences). " +
    "Ask at most ONE clarifying question when needed. " +
    "Do not mention you are an AI. " +
    "Do not invent offerings, pricing, timelines, customers, certifications, or integrations. " +
    "If information is missing, ask a clarifying question.\n";

  if (!DO_KNOWLEDGE) return base;

  return (
    base +
    "\n=== DETERMINISTIC OUTCOMES KNOWLEDGE (AUTHORITATIVE) ===\n" +
    DO_KNOWLEDGE +
    "\n=== END KNOWLEDGE ===\n"
  );
}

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

      // FINAL-ONLY: overwrite box with the final suggestion (prevents flicker/duplicate stacking)
      if (msg.type === "suggestion_chunk") {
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

  // Gate to prevent concurrent responses
  let responseInFlight = false;

  // Debounce / timing
  let lastCreateAt = 0;
  let lastTranscript = "";

  // Requested tuning: delay after last utterance (debounced)
  let pendingTranscript = null;
  let pendingTimer = null;

  // Tune this. Start here.
  const RESPONSE_DELAY_MS = 900; // try 650–1100ms range
  const MIN_CREATE_GAP_MS = 450; // safety gap

  // Prevent duplicate final emits (some payloads can cause multiple "done-like" signals)
  let activeResponseId = null;
  let finalEmittedForActive = false;

  const emitSuggestionChunk = (text) => {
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

  // Fallback scan payload for plausible text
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

  function clearPendingTimer() {
    if (pendingTimer) {
      clearTimeout(pendingTimer);
      pendingTimer = null;
    }
  }

  function scheduleResponseCreate() {
    clearPendingTimer();

    pendingTimer = setTimeout(() => {
      pendingTimer = null;

      if (!pendingTranscript) return;
      if (responseInFlight) return;

      const now = Date.now();
      if (now - lastCreateAt < MIN_CREATE_GAP_MS) return;

      const text = pendingTranscript;
      pendingTranscript = null;

      responseInFlight = true;
      lastCreateAt = now;

      // Response tracking
      activeResponseId = null;
      finalEmittedForActive = false;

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
        logServer(
          `[OpenAI] conversation.item.create sent (debounced): "${text.slice(0, 80)}${text.length > 80 ? "…" : ""}"`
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
              instructions: buildCoachInstructions(),
            },
          })
        );
        logServer("[OpenAI] response.create sent (DO knowledge applied)");
      } catch (e) {
        logServer("[OpenAI] response.create FAILED: " + (e?.message || e));
        responseInFlight = false;
      }
    }, RESPONSE_DELAY_MS);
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
          instructions: buildCoachInstructions(),
        },
      })
    );
    logServer("[OpenAI] session.update applied (DO knowledge applied)");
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

    // Trace response lifecycle to Render logs
    if (typeof msg.type === "string" && (msg.type.startsWith("response.") || msg.type === "error")) {
      console.log("[OpenAI evt]", msg.type);
    }

    // Force reset
    if (globalState.forceReset) {
      globalState.forceReset = false;

      responseInFlight = false;
      lastCreateAt = 0;
      lastTranscript = "";

      pendingTranscript = null;
      clearPendingTimer();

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

    // Clear suggestion only when a response truly starts (prevents “flash then wipe”)
    if (msg.type === "response.created") {
      activeResponseId = msg.response?.id || null;
      finalEmittedForActive = false;
      broadcast({ type: "suggestion_reset" });
      return;
    }

    // Transcription completed: immediate transcript + delayed suggestion trigger
    if (msg.type === "conversation.item.input_audio_transcription.completed") {
      const text = (msg.transcript || "").trim();
      if (!text) return;

      // Transcript stays instant
      broadcast({ type: "transcript", text });

      // Suppress exact duplicate transcript events
      if (text === lastTranscript) return;
      lastTranscript = text;

      // If it’s a tiny micro-utterance, still allow it, but it will get absorbed by the delay
      pendingTranscript = text;
      scheduleResponseCreate();
      return;
    }

    // FINAL-ONLY:
    // Do NOT emit on deltas or output_item.added. Those cause the flicker / “two responses”.
    if (msg.type === "response.done") {
      const status = msg.response?.status;
      const err = msg.response?.status_details?.error || msg.response?.error || null;

      // If response failed, surface as openai_error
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

      const rid = msg.response?.id || null;

      // If we have an activeResponseId, enforce single final emit per response id
      if (activeResponseId && rid && rid !== activeResponseId) {
        // Different response; ignore
        return;
      }
      if (finalEmittedForActive) {
        // Duplicate "done" path; ignore
        responseInFlight = false;
        return;
      }

      let full = extractTextFromOutput(msg.response?.output);
      if (!full) full = deepFindText(msg, 2000);

      if (full) {
        emitSuggestionChunk(full);
        logServer(`[OpenAI] final suggestion emitted (${full.length} chars)`);
      } else {
        logServer("[OpenAI] response.done had NO extractable text (payload shape mismatch)");
      }

      finalEmittedForActive = true;
      responseInFlight = false;
      return;
    }

    // Safety: make sure gate drops on other terminal signals too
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
      broadcast({ type: "suggestion_reset" }); // ONLY clear here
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
