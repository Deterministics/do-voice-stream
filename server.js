import { WebSocketServer } from "ws";

const PORT = process.env.PORT || 10000;

const wss = new WebSocketServer({ port: PORT });

console.log("WebSocket server listening on port", PORT);

wss.on("connection", (ws) => {
  console.log("Twilio stream connected");

  ws.on("message", (msg) => {
    try {
      const data = JSON.parse(msg.toString());

      if (data.event === "start") {
        console.log("Stream started:", data.start.callSid);
      }

      if (data.event === "media") {
        // audio payload is base64 µ-law
        // we are intentionally just confirming flow right now
      }

      if (data.event === "stop") {
        console.log("Stream stopped");
      }
    } catch (e) {
      console.error("Bad message", e);
    }
  });

  ws.on("close", () => {
    console.log("Twilio stream disconnected");
  });
});
