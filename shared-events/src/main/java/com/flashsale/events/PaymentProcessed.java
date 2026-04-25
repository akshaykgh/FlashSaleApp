package com.flashsale.events;

import com.flashsale.events.enums.PaymentStatus;

import java.math.BigDecimal;
import java.time.Instant;

public record PaymentProcessed(
        String orderId,
        String userId,
        BigDecimal amount,
        PaymentStatus status,
        String transactionId,
        Instant processedAt
) {
}
