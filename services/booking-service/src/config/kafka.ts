import { Kafka, Producer, Consumer, logLevel } from "kafkajs";
import { logger } from "./logger";

const kafka = new Kafka({
  clientId: "booking-service",
  brokers: (process.env.KAFKA_BROKERS || "localhost:9092").split(","),
  logLevel: logLevel.WARN,
  retry: {
    initialRetryTime: 300,
    retries: 10,
  },
});

export let producer: Producer;
export let consumer: Consumer;

export const connectKafka = async () => {
  producer = kafka.producer({
    allowAutoTopicCreation: true,
    transactionTimeout: 30000,
  });

  consumer = kafka.consumer({
    groupId: "booking-service-group",
    sessionTimeout: 30000,
    heartbeatInterval: 3000,
  });

  await producer.connect();
  await consumer.connect();
  logger.info("✅ Kafka producer + consumer connected (booking-service)");
};

export const publishEvent = async (topic: string, payload: object) => {
  await producer.send({
    topic,
    messages: [
      {
        key: (payload as any).data?.bookingId || "default",
        value: JSON.stringify(payload),
        headers: {
          "content-type": "application/json",
          "service": "booking-service",
        },
      },
    ],
  });
  logger.info(`📤 Published to ${topic}`, { eventType: (payload as any).eventType });
};
