package com.flashsale.gateway.analytics;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashsale.events.Topics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.DoubleAdder;
import java.util.concurrent.atomic.LongAdder;

@Service
public class AnalyticsProjection {
    private static final Logger log = LoggerFactory.getLogger(AnalyticsProjection.class);
    private static final int MAX_RECENT_EVENTS = 60;
    private static final int MAX_FRAUD_DECISIONS = 40;

    private final ObjectMapper mapper;
    private final Map<String, LongAdder> eventCounts = new ConcurrentHashMap<>();
    private final Map<String, LongAdder> fraudDecisionCounts = new ConcurrentHashMap<>();
    private final LongAdder totalEvents = new LongAdder();
    private final LongAdder fraudSamples = new LongAdder();
    private final DoubleAdder fraudScoreTotal = new DoubleAdder();
    private final ArrayDeque<EventSample> recentEvents = new ArrayDeque<>();
    private final ArrayDeque<FraudDecisionSample> fraudDecisions = new ArrayDeque<>();

    public AnalyticsProjection(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    @KafkaListener(
            topics = {
                    Topics.ORDER_REQUESTED,
                    Topics.FRAUD_SCORE_CALCULATED,
                    Topics.INVENTORY_RESERVED,
                    Topics.INVENTORY_FAILED,
                    Topics.PAYMENT_PROCESSED,
                    Topics.PAYMENT_FAILED,
                    Topics.ORDER_COMPLETED,
                    Topics.ORDER_CANCELLED
            },
            groupId = "api-gateway-analytics"
    )
    public void observe(String value) {
        try {
            JsonNode envelope = mapper.readTree(value);
            String eventType = envelope.path("eventType").asText("UnknownEvent");
            JsonNode payload = envelope.path("payload");
            totalEvents.increment();
            eventCounts.computeIfAbsent(eventType, ignored -> new LongAdder()).increment();
            EventSample sample = sample(eventType, payload);
            synchronized (recentEvents) {
                recentEvents.addFirst(sample);
                while (recentEvents.size() > MAX_RECENT_EVENTS) {
                    recentEvents.removeLast();
                }
            }
            if ("FraudScoreCalculated".equals(eventType)) {
                double score = payload.path("score").asDouble();
                String decision = payload.path("decision").asText();
                fraudSamples.increment();
                fraudScoreTotal.add(score);
                fraudDecisionCounts.computeIfAbsent(decision, ignored -> new LongAdder()).increment();
                FraudDecisionSample fraud = new FraudDecisionSample(
                        Instant.now(),
                        payload.path("orderId").asText(),
                        payload.path("userId").asText(),
                        score,
                        decision
                );
                synchronized (fraudDecisions) {
                    fraudDecisions.addFirst(fraud);
                    while (fraudDecisions.size() > MAX_FRAUD_DECISIONS) {
                        fraudDecisions.removeLast();
                    }
                }
            }
        } catch (Exception e) {
            log.warn("analytics projection could not parse event", e);
        }
    }

    public AnalyticsSnapshot snapshot() {
        Map<String, Long> counts = new LinkedHashMap<>();
        eventCounts.entrySet().stream()
                .sorted(Map.Entry.comparingByKey())
                .forEach(entry -> counts.put(entry.getKey(), entry.getValue().sum()));

        long completed = count("OrderCompleted");
        long cancelled = count("OrderCancelled");
        long terminal = completed + cancelled;
        double successRate = terminal == 0 ? 0.0 : completed * 100.0 / terminal;
        double cancellationRate = terminal == 0 ? 0.0 : cancelled * 100.0 / terminal;
        double averageFraudScore = fraudSamples.sum() == 0 ? 0.0 : fraudScoreTotal.sum() / fraudSamples.sum();

        return new AnalyticsSnapshot(
                Instant.now(),
                totalEvents.sum(),
                count("OrderRequested"),
                fraudDecisionCount("ALLOW"),
                fraudDecisionCount("DELAY"),
                fraudDecisionCount("REJECT"),
                fraudDecisionCount("THROTTLE"),
                count("InventoryReserved"),
                count("InventoryFailed"),
                count("PaymentProcessed"),
                count("PaymentFailed"),
                completed,
                cancelled,
                successRate,
                cancellationRate,
                averageFraudScore,
                counts,
                fraudDecisionList(),
                eventList()
        );
    }

    private EventSample sample(String eventType, JsonNode payload) {
        String orderId = payload.path("orderId").asText("-");
        String userId = payload.path("userId").asText("-");
        String summary = switch (eventType) {
            case "FraudScoreCalculated" -> "score=" + round(payload.path("score").asDouble()) + ", decision=" + payload.path("decision").asText();
            case "InventoryReserved" -> "reserved, remaining=" + payload.path("remaining").asInt();
            case "InventoryFailed" -> "inventory failed: " + payload.path("reason").asText();
            case "PaymentProcessed" -> "payment approved";
            case "PaymentFailed" -> "payment failed: " + payload.path("reason").asText();
            case "OrderCancelled" -> "cancelled: " + payload.path("reason").asText();
            case "OrderCompleted" -> "completed";
            default -> "requested product=" + payload.path("productId").asText();
        };
        return new EventSample(Instant.now(), eventType, orderId, userId, summary);
    }

    private long count(String eventType) {
        LongAdder adder = eventCounts.get(eventType);
        return adder == null ? 0 : adder.sum();
    }

    private long fraudDecisionCount(String decision) {
        LongAdder adder = fraudDecisionCounts.get(decision);
        return adder == null ? 0 : adder.sum();
    }

    private List<FraudDecisionSample> fraudDecisionList() {
        synchronized (fraudDecisions) {
            return new ArrayList<>(fraudDecisions);
        }
    }

    private List<EventSample> eventList() {
        synchronized (recentEvents) {
            return new ArrayList<>(recentEvents);
        }
    }

    private String round(double value) {
        return String.format("%.3f", value);
    }
}
