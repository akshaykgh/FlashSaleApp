package com.flashsale.gateway.analytics;

import java.time.Instant;

public record FraudDecisionSample(
        Instant observedAt,
        String orderId,
        String userId,
        double score,
        String decision
) {
}
