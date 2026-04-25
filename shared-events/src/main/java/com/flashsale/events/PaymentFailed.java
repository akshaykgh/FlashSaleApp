package com.flashsale.events;

import java.math.BigDecimal;
import java.time.Instant;

public record PaymentFailed(
        String orderId,
        String userId,
        BigDecimal amount,
        String reason,
        Instant failedAt
) {
}
