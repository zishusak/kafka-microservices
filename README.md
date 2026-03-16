# 🚀 Kafka Microservices — Event-Driven Travel Booking

An event-driven microservices architecture using **Apache Kafka** for async communication between services. Models a real-world travel booking flow: booking creation → payment processing → confirmation → notifications.

---

## 🏗️ Architecture

```
                        ┌─────────────────────────────────┐
                        │         Apache Kafka             │
                        │                                  │
  Client                │  Topics:                         │
    │                   │  • booking.created               │
    │ POST /bookings     │  • payment.requested             │
    ▼                   │  • payment.succeeded             │
┌──────────────┐  pub   │  • payment.failed                │
│              │───────▶│  • booking.confirmed             │
│   Booking    │        │  • booking.cancelled             │
│   Service    │◀───────│  • notification.send             │
│  (port 3001) │  sub   └─────────────────────────────────┘
└──────────────┘               ▲              ▲
                               │              │
                    pub        │              │    pub
             ┌─────────────────┘              └──────────────┐
             │                                               │
    ┌────────────────┐                          ┌────────────────────┐
    │    Payment     │                          │   Notification     │
    │    Service     │                          │     Service        │
    │  (port 3002)   │                          │   (port 3003)      │
    └────────────────┘                          └────────────────────┘
    Consumes:                                   Consumes:
    • payment.requested                         • notification.send
    Publishes:                                  • booking.confirmed
    • payment.succeeded                         • booking.cancelled
    • payment.failed
```

---

## 📋 Event Flow

```
1. Client → POST /api/bookings
2. Booking Service → saves to MongoDB (status: "created")
3. Booking Service → publishes booking.created + payment.requested
4. Payment Service → consumes payment.requested → processes payment
5a. Payment succeeds → publishes payment.succeeded
    Booking Service → updates status to "confirmed", generates PNR
    Booking Service → publishes booking.confirmed + notification.send
    Notification Service → sends confirmation email
5b. Payment fails → publishes payment.failed
    Booking Service → updates status to "payment_failed"
    Notification Service → sends failure email
```

---

## ⚡ Quick Start

```bash
git clone https://github.com/YOUR_USERNAME/kafka-microservices.git
cd kafka-microservices

# Start everything (Kafka + Zookeeper + all services + Kafka UI)
docker-compose up -d

# Or run services locally (install deps in each service)
cd services/booking-service && npm install && npm run dev
cd services/payment-service && npm install && npm run dev
cd services/notification-service && npm install && npm run dev
```

**Kafka UI** → http://localhost:8080 (view topics, messages, consumer groups live)

---

## 📡 API

### Create Booking
```
POST http://localhost:3001/api/bookings

{
  "userId": "user-123",
  "flightId": "FL-001",
  "origin": "DXB",
  "destination": "LHR",
  "departureDate": "2024-12-01",
  "passengers": 2,
  "totalAmount": 89900,
  "currency": "USD",
  "contactEmail": "traveller@example.com",
  "paymentMethodId": "pm_test_xxx"
}

Response:
{ "success": true, "data": { "bookingId": "BK-A1B2C3D4", "status": "payment_pending" } }
```

### Get Booking Status
```
GET http://localhost:3001/api/bookings/BK-A1B2C3D4
```

### Cancel Booking
```
DELETE http://localhost:3001/api/bookings/BK-A1B2C3D4
```

### View Sent Notifications
```
GET http://localhost:3003/notifications
```

---

## 🛠️ Tech Stack

| | |
|---|---|
| Message Broker | Apache Kafka (via KafkaJS) |
| Services | Node.js 20 + TypeScript |
| Framework | Express.js |
| Database | MongoDB (booking-service) |
| Containers | Docker + Docker Compose |
| Monitoring | Kafka UI (http://localhost:8080) |

---

## 📁 Project Structure

```
kafka-microservices/
├── shared/
│   └── types.ts              # Shared event types + topic names
├── services/
│   ├── booking-service/      # REST API + Kafka producer/consumer
│   ├── payment-service/      # Kafka consumer (payment.requested)
│   └── notification-service/ # Kafka consumer (notification.send)
└── docker-compose.yml        # Full stack — Kafka + all services
```

---

## 🔑 Key Design Decisions

**Why Kafka over direct HTTP calls?**
- Services are fully decoupled — payment-service can restart without affecting bookings
- Events are durable — if notification-service is down, it catches up on restart
- Easy to add new consumers (e.g. analytics-service) without touching existing code

**Why `Promise.allSettled` pattern in consumers?**
- One bad message doesn't crash the consumer loop
- Failed messages can be routed to a dead-letter topic for retry

**Shared types package**
- All services import from `../../shared/types.ts`
- In production: publish as a private npm package so services are truly independent

---

## 📄 License
MIT
