package com.flashsale.events;

import com.flashsale.events.enums.InventoryFailureReason;

import java.time.Instant;

public record InventoryFailed(
        String orderId,
        String userId,
        String productId,
        int quantity,
        InventoryFailureReason reason,
        Instant failedAt
) {
}
