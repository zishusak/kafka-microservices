import mongoose from "mongoose";
import { logger } from "./logger";

const BookingSchema = new mongoose.Schema(
  {
    bookingId:     { type: String, required: true, unique: true, index: true },
    userId:        { type: String, required: true, index: true },
    flightId:      String,
    origin:        String,
    destination:   String,
    departureDate: String,
    passengers:    Number,
    totalAmount:   Number,
    currency:      { type: String, default: "USD" },
    contactEmail:  String,
    status: {
      type: String,
      enum: ["created", "payment_pending", "payment_succeeded", "payment_failed", "confirmed", "cancelled"],
      default: "created",
    },
    pnr:           String,
    paymentIntentId: String,
  },
  { timestamps: true }
);

export const Booking = mongoose.model("Booking", BookingSchema);

export const connectMongo = async () => {
  await mongoose.connect(process.env.MONGO_URI || "mongodb://localhost:27017/bookings");
  logger.info("✅ MongoDB connected (booking-service)");
};
