package com.flashsale.events;

import com.flashsale.events.enums.FraudDecision;

import java.time.Instant;
import java.util.Map;

public record FraudScoreCalculated(
        String orderId,
        String userId,
        double score,
        FraudDecision decision,
        Map<String, Double> features,
        Instant calculatedAt
) {
}
