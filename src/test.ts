import WebSocket from "ws";

// Replace with your server URL
const ws = new WebSocket("ws://localhost:3000");

ws.on("open", () => {
  console.log("Connected to server!");

  // Example: send a message to a group or single user
  const message = {
    type: "chat",
    payload: {
      content: "Hello from test client!",
      to: "group", // or a specific userId
      from: "test-client",
    },
  };

  ws.send(JSON.stringify(message));
});

ws.on("message", (data) => {
  const msg = JSON.parse(data.toString());
  console.log("Received:", msg);
});

ws.on("close", () => {
  console.log("Disconnected from server");
});

ws.on("error", (err) => {
  console.error("WebSocket error:", err);
});
