// Shared event types — every service uses these
// In production these would be in a private npm package

export type BookingStatus =
  | "created"
  | "payment_pending"
  | "payment_succeeded"
  | "payment_failed"
  | "confirmed"
  | "cancelled";

export type NotificationType = "email" | "sms" | "push";

// Kafka topics
export const TOPICS = {
  BOOKING_CREATED:      "booking.created",
  BOOKING_CONFIRMED:    "booking.confirmed",
  BOOKING_CANCELLED:    "booking.cancelled",
  PAYMENT_REQUESTED:    "payment.requested",
  PAYMENT_SUCCEEDED:    "payment.succeeded",
  PAYMENT_FAILED:       "payment.failed",
  NOTIFICATION_SEND:    "notification.send",
} as const;

// Event payloads
export interface BookingCreatedEvent {
  eventId: string;
  eventType: "booking.created";
  timestamp: string;
  data: {
    bookingId: string;
    userId: string;
    flightId: string;
    origin: string;
    destination: string;
    departureDate: string;
    passengers: number;
    totalAmount: number;
    currency: string;
    contactEmail: string;
  };
}

export interface PaymentRequestedEvent {
  eventId: string;
  eventType: "payment.requested";
  timestamp: string;
  data: {
    bookingId: string;
    userId: string;
    amount: number;
    currency: string;
    paymentMethodId: string;
  };
}

export interface PaymentSucceededEvent {
  eventId: string;
  eventType: "payment.succeeded";
  timestamp: string;
  data: {
    bookingId: string;
    paymentIntentId: string;
    amount: number;
    currency: string;
  };
}

export interface PaymentFailedEvent {
  eventId: string;
  eventType: "payment.failed";
  timestamp: string;
  data: {
    bookingId: string;
    reason: string;
    failureCode: string;
  };
}

export interface NotificationSendEvent {
  eventId: string;
  eventType: "notification.send";
  timestamp: string;
  data: {
    userId: string;
    to: string;
    type: NotificationType;
    subject: string;
    body: string;
    bookingId?: string;
  };
}

export interface BookingConfirmedEvent {
  eventId: string;
  eventType: "booking.confirmed";
  timestamp: string;
  data: {
    bookingId: string;
    userId: string;
    pnr: string;
    contactEmail: string;
    flightDetails: {
      origin: string;
      destination: string;
      departureDate: string;
    };
  };
}
