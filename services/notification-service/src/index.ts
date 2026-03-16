import "dotenv/config";
import { Kafka, logLevel } from "kafkajs";
import { TOPICS, NotificationSendEvent } from "../../../shared/types";
import winston from "winston";
import express from "express";

const logger = winston.createLogger({
  level: "info",
  format: winston.format.combine(
    winston.format.timestamp(), winston.format.colorize(),
    winston.format.printf(({ timestamp, level, message, ...meta }) =>
      `${timestamp} [notification-service] [${level}]: ${message} ${Object.keys(meta).length ? JSON.stringify(meta) : ""}`)
  ),
  transports: [new winston.transports.Console()],
});

const kafka = new Kafka({
  clientId: "notification-service",
  brokers: (process.env.KAFKA_BROKERS || "localhost:9092").split(","),
  logLevel: logLevel.WARN,
  retry: { initialRetryTime: 300, retries: 10 },
});

const consumer = kafka.consumer({ groupId: "notification-service-group" });

// In-memory log — in production: send via SendGrid / SNS / Firebase
const notificationLog: any[] = [];

const sendNotification = async (data: NotificationSendEvent["data"]) => {
  // Simulate sending delay
  await new Promise((r) => setTimeout(r, 100 + Math.random() * 200));

  const record = {
    id: `notif-${Date.now()}`,
    ...data,
    sentAt: new Date().toISOString(),
    status: "sent",
  };

  notificationLog.push(record);

  logger.info(`📧 Notification sent [${data.type}]`, {
    to: data.to,
    subject: data.subject,
    bookingId: data.bookingId,
  });

  return record;
};

const start = async () => {
  await consumer.connect();
  await consumer.subscribe({
    topics: [TOPICS.NOTIFICATION_SEND, TOPICS.BOOKING_CONFIRMED, TOPICS.BOOKING_CANCELLED],
    fromBeginning: false,
  });

  await consumer.run({
    eachMessage: async ({ topic, message }) => {
      if (!message.value) return;
      const event = JSON.parse(message.value.toString());

      if (topic === TOPICS.NOTIFICATION_SEND) {
        await sendNotification((event as NotificationSendEvent).data);
      } else if (topic === TOPICS.BOOKING_CONFIRMED) {
        // booking-service already publishes notification.send,
        // but we can also react directly to booking.confirmed here
        logger.info("📥 Booking confirmed received", { bookingId: event.data?.bookingId });
      } else if (topic === TOPICS.BOOKING_CANCELLED) {
        await sendNotification({
          userId: event.data.userId,
          to: event.data.contactEmail,
          type: "email",
          subject: `Booking Cancelled — ${event.data.bookingId}`,
          body: `Your booking ${event.data.bookingId} has been cancelled.`,
          bookingId: event.data.bookingId,
        });
      }
    },
  });

  // Health + log endpoint
  const app = express();
  app.get("/health", (_req, res) => res.json({ service: "notification-service", status: "ok" }));
  app.get("/notifications", (_req, res) => res.json({ success: true, data: notificationLog }));
  app.listen(process.env.PORT || 3003, () =>
    logger.info(`Notification service running on port ${process.env.PORT || 3003}`)
  );
};

start().catch((err) => { logger.error("Startup failed", { err }); process.exit(1); });
