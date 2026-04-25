package com.flashsale.gateway.analytics;

import java.time.Instant;
import java.util.List;
import java.util.Map;

public record AnalyticsSnapshot(
        Instant generatedAt,
        long totalEvents,
        long orderRequested,
        long fraudAllowed,
        long fraudDelayed,
        long fraudRejected,
        long fraudThrottled,
        long inventoryReserved,
        long inventoryFailed,
        long paymentProcessed,
        long paymentFailed,
        long orderCompleted,
        long orderCancelled,
        double successRate,
        double cancellationRate,
        double averageFraudScore,
        Map<String, Long> eventCounts,
        List<FraudDecisionSample> fraudDecisions,
        List<EventSample> recentEvents
) {
}
