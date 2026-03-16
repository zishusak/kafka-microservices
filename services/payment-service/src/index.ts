import "dotenv/config";
import { Kafka, logLevel } from "kafkajs";
import { v4 as uuidv4 } from "uuid";
import { TOPICS, PaymentRequestedEvent, PaymentSucceededEvent, PaymentFailedEvent } from "../../../shared/types";
import winston from "winston";
import express from "express";

const logger = winston.createLogger({
  level: "info",
  format: winston.format.combine(
    winston.format.timestamp(), winston.format.colorize(),
    winston.format.printf(({ timestamp, level, message, ...meta }) =>
      `${timestamp} [payment-service] [${level}]: ${message} ${Object.keys(meta).length ? JSON.stringify(meta) : ""}`)
  ),
  transports: [new winston.transports.Console()],
});

const kafka = new Kafka({
  clientId: "payment-service",
  brokers: (process.env.KAFKA_BROKERS || "localhost:9092").split(","),
  logLevel: logLevel.WARN,
  retry: { initialRetryTime: 300, retries: 10 },
});

const producer = kafka.producer({ allowAutoTopicCreation: true });
const consumer = kafka.consumer({ groupId: "payment-service-group" });

const publishEvent = async (topic: string, payload: object) => {
  await producer.send({
    topic,
    messages: [{
      key: (payload as any).data?.bookingId || "default",
      value: JSON.stringify(payload),
      headers: { "service": "payment-service" },
    }],
  });
  logger.info(`📤 Published to ${topic}`);
};

/**
 * Simulates Stripe payment processing
 * In production: call stripe.paymentIntents.create() here
 * 90% success rate to demonstrate failure handling
 */
const processPayment = async (data: PaymentRequestedEvent["data"]) => {
  // Simulate payment processing delay
  await new Promise((r) => setTimeout(r, 500 + Math.random() * 1000));

  const success = Math.random() > 0.1; // 90% success

  if (success) {
    const succeededEvent: PaymentSucceededEvent = {
      eventId: uuidv4(),
      eventType: "payment.succeeded",
      timestamp: new Date().toISOString(),
      data: {
        bookingId: data.bookingId,
        paymentIntentId: `pi_${uuidv4().replace(/-/g, "").slice(0, 24)}`,
        amount: data.amount,
        currency: data.currency,
      },
    };
    await publishEvent(TOPICS.PAYMENT_SUCCEEDED, succeededEvent);
    logger.info("Payment succeeded ✅", { bookingId: data.bookingId });
  } else {
    const failedEvent: PaymentFailedEvent = {
      eventId: uuidv4(),
      eventType: "payment.failed",
      timestamp: new Date().toISOString(),
      data: {
        bookingId: data.bookingId,
        reason: "Your card was declined",
        failureCode: "card_declined",
      },
    };
    await publishEvent(TOPICS.PAYMENT_FAILED, failedEvent);
    logger.warn("Payment failed ⚠️", { bookingId: data.bookingId });
  }
};

const start = async () => {
  await producer.connect();
  await consumer.connect();
  await consumer.subscribe({ topics: [TOPICS.PAYMENT_REQUESTED], fromBeginning: false });

  await consumer.run({
    eachMessage: async ({ message }) => {
      if (!message.value) return;
      const event = JSON.parse(message.value.toString()) as PaymentRequestedEvent;
      logger.info(`📥 Payment requested`, { bookingId: event.data.bookingId });
      await processPayment(event.data);
    },
  });

  // Health endpoint
  const app = express();
  app.get("/health", (_req, res) => res.json({ service: "payment-service", status: "ok" }));
  app.listen(process.env.PORT || 3002, () =>
    logger.info(`Payment service running on port ${process.env.PORT || 3002}`)
  );
};

start().catch((err) => { logger.error("Startup failed", { err }); process.exit(1); });
