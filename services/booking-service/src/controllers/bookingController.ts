import { Request, Response } from "express";
import { v4 as uuidv4 } from "uuid";
import { Booking } from "../config/mongo";
import { publishEvent } from "../config/kafka";
import { TOPICS, BookingCreatedEvent, PaymentRequestedEvent } from "../../../../shared/types";
import { logger } from "../config/logger";

export const createBooking = async (req: Request, res: Response) => {
  const {
    userId, flightId, origin, destination,
    departureDate, passengers, totalAmount, currency,
    contactEmail, paymentMethodId,
  } = req.body;

  if (!userId || !flightId || !totalAmount || !contactEmail || !paymentMethodId) {
    return res.status(400).json({ success: false, error: "Missing required fields" });
  }

  const bookingId = `BK-${uuidv4().slice(0, 8).toUpperCase()}`;

  try {
    // 1. Persist booking with "created" status
    const booking = await Booking.create({
      bookingId, userId, flightId, origin, destination,
      departureDate, passengers, totalAmount,
      currency: currency || "USD",
      contactEmail, status: "created",
    });

    // 2. Publish booking.created event — payment-service will pick this up
    const bookingCreatedEvent: BookingCreatedEvent = {
      eventId: uuidv4(),
      eventType: "booking.created",
      timestamp: new Date().toISOString(),
      data: {
        bookingId, userId, flightId, origin, destination,
        departureDate, passengers, totalAmount,
        currency: currency || "USD", contactEmail,
      },
    };
    await publishEvent(TOPICS.BOOKING_CREATED, bookingCreatedEvent);

    // 3. Publish payment.requested — payment-service charges the card
    const paymentEvent: PaymentRequestedEvent = {
      eventId: uuidv4(),
      eventType: "payment.requested",
      timestamp: new Date().toISOString(),
      data: {
        bookingId, userId,
        amount: totalAmount,
        currency: currency || "USD",
        paymentMethodId,
      },
    };
    await publishEvent(TOPICS.PAYMENT_REQUESTED, paymentEvent);

    // 4. Update status to payment_pending
    await Booking.findOneAndUpdate({ bookingId }, { status: "payment_pending" });

    logger.info("Booking created, payment requested", { bookingId });
    return res.status(201).json({ success: true, data: { bookingId, status: "payment_pending" } });
  } catch (err: any) {
    logger.error("createBooking failed", { err: err.message });
    return res.status(500).json({ success: false, error: err.message });
  }
};

export const getBooking = async (req: Request, res: Response) => {
  const booking = await Booking.findOne({ bookingId: req.params.bookingId }).lean();
  if (!booking) return res.status(404).json({ success: false, error: "Booking not found" });
  return res.json({ success: true, data: booking });
};

export const cancelBooking = async (req: Request, res: Response) => {
  const { bookingId } = req.params;
  const booking = await Booking.findOne({ bookingId });
  if (!booking) return res.status(404).json({ success: false, error: "Booking not found" });
  if (["cancelled", "confirmed"].includes(booking.status)) {
    return res.status(400).json({ success: false, error: `Cannot cancel a ${booking.status} booking` });
  }

  await Booking.findOneAndUpdate({ bookingId }, { status: "cancelled" });
  await publishEvent(TOPICS.BOOKING_CANCELLED, {
    eventId: uuidv4(),
    eventType: "booking.cancelled",
    timestamp: new Date().toISOString(),
    data: { bookingId, userId: booking.userId, contactEmail: booking.contactEmail },
  });

  return res.json({ success: true, data: { bookingId, status: "cancelled" } });
};
