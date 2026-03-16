import "dotenv/config";
import express from "express";
import cors from "cors";
import helmet from "helmet";
import { connectKafka } from "./config/kafka";
import { connectMongo } from "./config/mongo";
import { startPaymentConsumer } from "./consumers/paymentConsumer";
import { createBooking, getBooking, cancelBooking } from "./controllers/bookingController";
import { logger } from "./config/logger";

const app = express();
app.use(helmet()); app.use(cors()); app.use(express.json());

app.post("/api/bookings", createBooking);
app.get("/api/bookings/:bookingId", getBooking);
app.delete("/api/bookings/:bookingId", cancelBooking);
app.get("/health", (_req, res) => res.json({ service: "booking-service", status: "ok" }));

const start = async () => {
  await connectMongo();
  await connectKafka();
  await startPaymentConsumer();
  app.listen(process.env.PORT || 3001, () => {
    logger.info(`Booking service running on port ${process.env.PORT || 3001}`);
  });
};

start().catch((err) => { logger.error("Startup failed", { err }); process.exit(1); });
