package com.flashsale.events;

import java.time.Instant;

public record OrderCancelled(
        String orderId,
        String userId,
        String reason,
        Instant cancelledAt
) {
}
