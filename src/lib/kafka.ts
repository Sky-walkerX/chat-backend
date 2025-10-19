import { Kafka } from "kafkajs";
const kafka = new Kafka({
  clientId: "chat-backend",
  brokers: [process.env.KAFKA_BOOTSTRAP || "localhost:9092"],
});

const producer = kafka.producer();
await producer.connect();

const consumer = kafka.consumer({ groupId: "chat-group" });
await consumer.connect();

export { producer, consumer };