# Event Schemas

All Kafka values are JSON `EventEnvelope<T>` objects. Producers set Kafka message key to `userId` for the hot path so one user's request, fraud score, inventory, payment, and terminal events stay ordered within each topic partition.

```json
{
  "eventId": "uuid",
  "eventType": "OrderRequested",
  "aggregateId": "order-id",
  "occurredAt": "2026-04-24T21:00:00Z",
  "payload": {}
}
```

## OrderRequested

```json
{
  "orderId": "uuid",
  "userId": "user-42",
  "productId": "flash-product-1",
  "quantity": 1,
  "amount": 99.99,
  "ipAddress": "10.1.2.3",
  "userAgent": "Mozilla/5.0 FlashSaleApp",
  "suspectedBot": false,
  "requestedAt": "2026-04-24T21:00:00Z"
}
```

## FraudScoreCalculated

```json
{
  "orderId": "uuid",
  "userId": "user-42",
  "score": 0.73,
  "decision": "DELAY",
  "features": {
    "userRps": 0.55,
    "ipRps": 0.21,
    "minGapUnder250ms": 1.0,
    "botUserAgent": 0.0,
    "gatewaySuspectedBot": 0.0
  },
  "calculatedAt": "2026-04-24T21:00:01Z"
}
```

## InventoryReserved / InventoryFailed

```json
{
  "orderId": "uuid",
  "userId": "user-42",
  "productId": "flash-product-1",
  "quantity": 1,
  "remaining": 4999,
  "reservedAt": "2026-04-24T21:00:02Z"
}
```

```json
{
  "orderId": "uuid",
  "userId": "user-42",
  "productId": "flash-product-1",
  "quantity": 1,
  "reason": "OUT_OF_STOCK",
  "failedAt": "2026-04-24T21:00:02Z"
}
```

## PaymentProcessed / PaymentFailed

```json
{
  "orderId": "uuid",
  "userId": "user-42",
  "amount": 99.99,
  "status": "APPROVED",
  "transactionId": "uuid",
  "processedAt": "2026-04-24T21:00:03Z"
}
```

```json
{
  "orderId": "uuid",
  "userId": "user-42",
  "amount": 99.99,
  "reason": "declined",
  "failedAt": "2026-04-24T21:00:03Z"
}
```

## OrderCompleted / OrderCancelled

```json
{
  "orderId": "uuid",
  "userId": "user-42",
  "productId": "flash-product-1",
  "completedAt": "2026-04-24T21:00:04Z"
}
```

```json
{
  "orderId": "uuid",
  "userId": "user-42",
  "reason": "fraud-reject-score-0.921",
  "cancelledAt": "2026-04-24T21:00:04Z"
}
```
