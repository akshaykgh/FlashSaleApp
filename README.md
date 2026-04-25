# Flash Sale Event-Driven E-Commerce System

This repository implements a distributed flash sale system in Java, Spring Boot, and Apache Kafka. It is intentionally event-driven: the gateway accepts edge requests, then every service communicates through Kafka facts rather than direct service-to-service REST.

## Architecture

```mermaid
flowchart LR
    Users["50,000 simulated users<br/>20% bot traffic"] --> Gateway["API Gateway<br/>edge HTTP only"]
    Simulator["Simulation Engine<br/>10k RPS burst"] --> K1["Kafka: order-requested"]
    Gateway --> K1
    K1 --> Fraud["Fraud Detection Service<br/>real-time ML scoring"]
    K1 --> Order["Order Service DB"]
    K1 --> Inventory["Inventory Service DB"]
    K1 --> Payment["Payment Service DB"]
    Fraud --> K2["Kafka: fraud-score-calculated"]
    K2 --> Order
    K2 --> Inventory
    Inventory --> K3["Kafka: inventory-reserved / inventory-failed"]
    K3 --> Order
    K3 --> Payment
    Payment --> K4["Kafka: payment-processed / payment-failed"]
    K4 --> Order
    Order --> K5["Kafka: order-completed / order-cancelled"]
    K5 --> Notification["Notification Service DB"]
```

## Services

| Service | Responsibility | Database |
| --- | --- | --- |
| `api-gateway` | Accepts edge order requests and publishes `OrderRequested` | none |
| `fraud-detection-service` | Consumes `OrderRequested`, calculates ML fraud score, publishes `FraudScoreCalculated` | H2 `frauddb` |
| `order-service` | Tracks order lifecycle and publishes terminal order events | H2 `orderdb` |
| `inventory-service` | Stores order facts, applies fraud decision, reserves stock atomically | H2 `inventorydb` |
| `payment-service` | Stores order amount, charges only after inventory reservation | H2 `paymentdb` |
| `notification-service` | Logs user notifications for completed/cancelled orders | H2 `notificationdb` |
| `simulation-engine` | Generates realistic traffic and duplicate events | none |
| `analytics-ui` | Angular dashboard for event flow, fraud decisions, and outcome metrics | none |

## Kafka Topic Design

| Topic | Partitions | Key | Why |
| --- | ---: | --- | --- |
| `order-requested` | 20 | `userId` | Preserves per-user request frequency for ML features and scales to high fan-in traffic. |
| `fraud-score-calculated` | 20 | `userId` | Keeps a user's fraud decisions ordered relative to their behavior stream. |
| `inventory-reserved` | 20 | `userId` | Lets order/payment processing scale while preserving user-local event order. |
| `inventory-failed` | 20 | `userId` | Same consumer group scaling model as reservation events. |
| `payment-processed` | 20 | `userId` | Keeps user-local payment facts ordered. |
| `payment-failed` | 20 | `userId` | Same as payment success. |
| `order-completed` | 20 | `userId` | Notification workers scale horizontally. |
| `order-cancelled` | 20 | `userId` | Cancellation notifications scale horizontally. |
| `flash-sale-dlq` | 20 | original partition | Failed records are isolated after exponential retries. |

`userId` is preferred over `orderId` for the hot path because the fraud model depends on user frequency and time-between-actions. The tradeoff is that a very hot abusive user can create a hot partition; in production, a hybrid key such as `userId#bucket` can reduce skew, but it weakens strict per-user ordering.

## ML Fraud Service

The fraud service uses an online scoring model backed by local traffic profiles:

| Feature | Description |
| --- | --- |
| `userRps` | Recent request pressure for a user, normalized against 8 RPS. |
| `ipRps` | Shared IP pressure, normalized against 20 RPS. |
| `minGapUnder250ms` | Flags unrealistically fast repeated actions. |
| `botUserAgent` | Flags headless, curl, Python, scraper-like agents. |
| `gatewaySuspectedBot` | Carries edge heuristic/bot simulation signal. |

The weighted score is mapped to decisions:

| Score | Decision | System behavior |
| --- | --- | --- |
| `< 0.55` | `ALLOW` | Inventory attempts immediate reservation. |
| `0.55 - 0.82` | `DELAY` | Inventory delays processing before reservation, introducing friction/backpressure. |
| `>= 0.82` | `REJECT` or `THROTTLE` | Order service cancels; inventory skips reservation. |

This is an intentionally explainable online model rather than an offline black box. It is easy to tune during a sale, but a production system would feed labeled outcomes into a trained model and calibrate thresholds against false-positive cost.

## Consistency and Failure Handling

The system uses eventual consistency and choreography. There are no distributed transactions. Each service commits its own database changes and publishes the next immutable fact.

Overselling is prevented inside `inventory-service` with one atomic conditional update:

```sql
update product_inventory
set available = available - ?
where product_id = ? and available >= ?
```

Consumers are idempotent through per-service `ProcessedEvent` records. The simulator can publish duplicate Kafka values, and services ignore duplicate `eventId`s. Spring Kafka uses exponential backoff and a shared `flash-sale-dlq` after retries. Local service crashes are recovered by Kafka offsets plus each service's idempotency table.

## Run Locally

Build and start the stack:

```bash
docker compose up --build
```

Submit one order through the gateway:

```bash
curl -X POST http://localhost:8080/orders \
  -H 'Content-Type: application/json' \
  -d '{"userId":"user-1","productId":"flash-product-1","quantity":1,"amount":99.99}'
```

Run a small local simulation:

```bash
SIMULATION_ENABLED=true SIMULATION_RPS=100 SIMULATION_DURATION_SECONDS=15 docker compose up --build simulation-engine
```

Run the full burst target:

```bash
SIMULATION_ENABLED=true SIMULATION_USERS=50000 SIMULATION_RPS=10000 SIMULATION_DURATION_SECONDS=60 SIMULATION_BOT_RATIO=0.20 docker compose up --build simulation-engine
```

Scale services horizontally:

```bash
docker compose up --build --scale fraud-detection-service=3 --scale inventory-service=3 --scale payment-service=3
```

Watch the event flow:

```bash
docker compose logs -f fraud-detection-service order-service inventory-service payment-service notification-service
```

Open the Angular dashboard:

```text
http://localhost:4200
```

The dashboard polls `GET /analytics/snapshot` on the API Gateway. The gateway builds that read model by consuming Kafka events with its own analytics consumer group, so the UI does not call backend services directly.

Useful log markers:

| Marker | Meaning |
| --- | --- |
| `event=FraudScoreCalculated` | Fraud score, decision, and feature vector. |
| `event=InventoryReserved` / `event=InventoryFailed` | Stock outcome. |
| `event=PaymentProcessed` / `event=PaymentFailed` | Payment outcome. |
| `event=OrderCompleted` / `event=OrderCancelled` | Terminal order result. |

## Code Structure

```text
shared-events/                 Shared immutable event records and topic constants
api-gateway/                   Edge HTTP to Kafka
fraud-detection-service/       Online ML scoring and decision events
order-service/                 Lifecycle state machine and terminal events
inventory-service/             Atomic stock reservation
payment-service/               Payment simulation and idempotent charge records
notification-service/          Terminal event notifications
simulation-engine/             50k-user, 10k-RPS configurable traffic generator
analytics-ui/                  Angular analytics dashboard
docs/event-schemas.md          JSON schema examples
```

## Tradeoffs

Partitioning by `userId` improves fraud feature ordering and spreads normal users well, but bot swarms can skew partitions. Partitioning by `orderId` would distribute load more evenly but makes per-user frequency features harder and risks out-of-order decisions for rapid repeated attempts.

Fraud thresholds balance revenue loss against abuse. A low reject threshold protects inventory but rejects more good customers. This implementation uses a moderate delay band so uncertain orders are slowed rather than immediately cancelled.

Eventual consistency avoids two-phase commit and scales better under burst traffic. The cost is temporary intermediate states, so each service must tolerate missing facts, retries, duplicates, and terminal events arriving after local state has already moved on.

Failure recovery uses at-least-once Kafka delivery, idempotent consumers, exponential retry, and DLQs. This is simpler and more robust than distributed transactions, but every consumer must be written as if any event can be replayed.
