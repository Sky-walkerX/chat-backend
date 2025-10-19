import { WebSocketServer } from "ws";
import redisClient from "./lib/redis";
import { producer, consumer } from "./lib/kafka";
import { PrismaClient } from "../generated/prisma";

const prisma = new PrismaClient();

const wss = new WebSocketServer({ port: 3000 });
const localClients = new Map<string, import("ws").WebSocket>();
const ONLINE_USERS_KEY = "online_users";

async function init() {
  await producer.connect();
  await consumer.connect();
  await consumer.subscribe({ topic: "chat_messages" });

  consumer.run({
    eachMessage: async ({ message }) => {
      if (!message.value) return;
      const msg = JSON.parse(message.value.toString());

      if (msg.receiverId) {
        // Direct message
        const ws = localClients.get(msg.receiverId);
        if (ws && ws.readyState === ws.OPEN) ws.send(JSON.stringify(msg));
      } else if (msg.groupId) {
        // Group message
        const members = await prisma.groupMember.findMany({
          where: { groupId: msg.groupId },
        });

        for (const member of members) {
          if (member.userId === msg.senderId) continue; // skip sender
          const ws = localClients.get(member.userId);
          if (ws && ws.readyState === ws.OPEN) ws.send(JSON.stringify(msg));
        }
      }
    },
  });

  wss.on("connection", async (ws, req) => {
    const userId = req.url?.split("=")[1];
    if (!userId) return ws.close();
    localClients.set(userId, ws);
    await redisClient.hSet(ONLINE_USERS_KEY, userId, Date.now());

    ws.on("message", async (message) => {
      const msg = JSON.parse(message.toString());
      // Publish to Kafka
      await producer.send({
        topic: "chat_messages",
        messages: [{ key: msg.receiverId || msg.groupId, value: JSON.stringify(msg) }],
      });
    });

    ws.on("close", async () => {
      localClients.delete(userId);
      await redisClient.hDel(ONLINE_USERS_KEY, userId);
    });
  });
}

init();
