package com.flashsale.events;

import java.time.Instant;

public record InventoryReserved(
        String orderId,
        String userId,
        String productId,
        int quantity,
        int remaining,
        Instant reservedAt
) {
}
