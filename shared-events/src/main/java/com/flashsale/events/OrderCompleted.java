package com.flashsale.events;

import java.time.Instant;

public record OrderCompleted(
        String orderId,
        String userId,
        String productId,
        Instant completedAt
) {
}
