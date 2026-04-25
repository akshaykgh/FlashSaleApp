package com.flashsale.gateway.analytics;

import java.time.Instant;

public record EventSample(
        Instant observedAt,
        String eventType,
        String orderId,
        String userId,
        String summary
) {
}
