package com.flashsale.events;

import java.math.BigDecimal;
import java.time.Instant;

public record OrderRequested(
        String orderId,
        String userId,
        String productId,
        int quantity,
        BigDecimal amount,
        String ipAddress,
        String userAgent,
        boolean suspectedBot,
        Instant requestedAt
) {
}
