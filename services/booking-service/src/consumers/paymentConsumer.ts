import { consumer, publishEvent } from "../config/kafka";
import { Booking } from "../config/mongo";
import { TOPICS, PaymentSucceededEvent, PaymentFailedEvent, BookingConfirmedEvent, NotificationSendEvent } from "../../../../shared/types";
import { logger } from "../config/logger";
import { v4 as uuidv4 } from "uuid";

export const startPaymentConsumer = async () => {
  await consumer.subscribe({
    topics: [TOPICS.PAYMENT_SUCCEEDED, TOPICS.PAYMENT_FAILED],
    fromBeginning: false,
  });

  await consumer.run({
    eachMessage: async ({ topic, message }) => {
      if (!message.value) return;
      const event = JSON.parse(message.value.toString());

      logger.info(`📥 Received: ${topic}`, { bookingId: event.data?.bookingId });

      if (topic === TOPICS.PAYMENT_SUCCEEDED) {
        await handlePaymentSucceeded(event as PaymentSucceededEvent);
      } else if (topic === TOPICS.PAYMENT_FAILED) {
        await handlePaymentFailed(event as PaymentFailedEvent);
      }
    },
  });

  logger.info("✅ Payment consumer running (booking-service)");
};

const handlePaymentSucceeded = async (event: PaymentSucceededEvent) => {
  const { bookingId, paymentIntentId } = event.data;
  const pnr = `PNR-${uuidv4().slice(0, 6).toUpperCase()}`;

  const booking = await Booking.findOneAndUpdate(
    { bookingId },
    { status: "confirmed", paymentIntentId, pnr },
    { new: true }
  );

  if (!booking) return logger.error("Booking not found for payment success", { bookingId });

  // Publish booking.confirmed — notification-service sends confirmation email
  const confirmedEvent: BookingConfirmedEvent = {
    eventId: uuidv4(),
    eventType: "booking.confirmed",
    timestamp: new Date().toISOString(),
    data: {
      bookingId,
      userId: booking.userId,
      pnr,
      contactEmail: booking.contactEmail!,
      flightDetails: {
        origin: booking.origin!,
        destination: booking.destination!,
        departureDate: booking.departureDate!,
      },
    },
  };
  await publishEvent(TOPICS.BOOKING_CONFIRMED, confirmedEvent);

  // Also publish notification directly
  const notifEvent: NotificationSendEvent = {
    eventId: uuidv4(),
    eventType: "notification.send",
    timestamp: new Date().toISOString(),
    data: {
      userId: booking.userId,
      to: booking.contactEmail!,
      type: "email",
      subject: `Booking Confirmed — ${pnr}`,
      body: `Your flight from ${booking.origin} to ${booking.destination} is confirmed. PNR: ${pnr}`,
      bookingId,
    },
  };
  await publishEvent(TOPICS.NOTIFICATION_SEND, notifEvent);

  logger.info("Booking confirmed ✅", { bookingId, pnr });
};

const handlePaymentFailed = async (event: PaymentFailedEvent) => {
  const { bookingId, reason } = event.data;

  const booking = await Booking.findOneAndUpdate(
    { bookingId },
    { status: "payment_failed" },
    { new: true }
  );

  if (!booking) return;

  // Notify user of failure
  const notifEvent: NotificationSendEvent = {
    eventId: uuidv4(),
    eventType: "notification.send",
    timestamp: new Date().toISOString(),
    data: {
      userId: booking.userId,
      to: booking.contactEmail!,
      type: "email",
      subject: "Payment Failed — Action Required",
      body: `Your payment for booking ${bookingId} failed. Reason: ${reason}. Please try again.`,
      bookingId,
    },
  };
  await publishEvent(TOPICS.NOTIFICATION_SEND, notifEvent);

  logger.warn("Booking payment failed", { bookingId, reason });
};
