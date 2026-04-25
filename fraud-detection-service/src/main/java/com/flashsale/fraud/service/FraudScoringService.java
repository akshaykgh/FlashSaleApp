package com.flashsale.fraud.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashsale.events.EventEnvelope;
import com.flashsale.events.EventJson;
import com.flashsale.events.FraudScoreCalculated;
import com.flashsale.events.OrderRequested;
import com.flashsale.events.Topics;
import com.flashsale.events.enums.FraudDecision;
import com.flashsale.fraud.model.ProcessedEvent;
import com.flashsale.fraud.model.TrafficProfile;
import com.flashsale.fraud.repo.ProcessedEventRepository;
import com.flashsale.fraud.repo.TrafficProfileRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

@Service
public class FraudScoringService {
    private static final Logger log = LoggerFactory.getLogger(FraudScoringService.class);

    private final ObjectMapper mapper;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final TrafficProfileRepository profiles;
    private final ProcessedEventRepository processedEvents;
    private final double rejectThreshold;
    private final double delayThreshold;

    public FraudScoringService(ObjectMapper mapper,
                               KafkaTemplate<String, String> kafkaTemplate,
                               TrafficProfileRepository profiles,
                               ProcessedEventRepository processedEvents,
                               @Value("${fraud.reject-threshold:0.82}") double rejectThreshold,
                               @Value("${fraud.delay-threshold:0.55}") double delayThreshold) {
        this.mapper = mapper;
        this.kafkaTemplate = kafkaTemplate;
        this.profiles = profiles;
        this.processedEvents = processedEvents;
        this.rejectThreshold = rejectThreshold;
        this.delayThreshold = delayThreshold;
    }

    @KafkaListener(topics = Topics.ORDER_REQUESTED, groupId = "fraud-detection-service")
    @Transactional
    public void onOrderRequested(String value) {
        EventEnvelope<OrderRequested> envelope = EventJson.readEnvelope(mapper, value, OrderRequested.class);
        if (processedEvents.existsById(envelope.eventId().toString())) {
            log.info("duplicate event ignored service=fraud eventId={} orderId={}", envelope.eventId(), envelope.aggregateId());
            return;
        }

        OrderRequested order = envelope.payload();
        Instant now = Instant.now();
        TrafficProfile userProfile = profiles.findById("user:" + order.userId())
                .orElseGet(() -> new TrafficProfile("user:" + order.userId(), now));
        TrafficProfile ipProfile = profiles.findById("ip:" + order.ipAddress())
                .orElseGet(() -> new TrafficProfile("ip:" + order.ipAddress(), now));
        userProfile.observe(now);
        ipProfile.observe(now);
        profiles.save(userProfile);
        profiles.save(ipProfile);

        Map<String, Double> features = features(order, userProfile, ipProfile, now);
        double score = score(features);
        FraudDecision decision = decision(score, order.suspectedBot());
        FraudScoreCalculated fraud = new FraudScoreCalculated(order.orderId(), order.userId(), score, decision, features, now);
        EventEnvelope<FraudScoreCalculated> output = EventEnvelope.of("FraudScoreCalculated", order.orderId(), fraud);

        processedEvents.save(new ProcessedEvent(envelope.eventId().toString()));
        kafkaTemplate.send(Topics.FRAUD_SCORE_CALCULATED, order.userId(), EventJson.write(mapper, output));
        log.info("event=FraudScoreCalculated orderId={} userId={} score={} decision={} features={}",
                order.orderId(), order.userId(), String.format("%.3f", score), decision, features);
    }

    private Map<String, Double> features(OrderRequested order, TrafficProfile userProfile, TrafficProfile ipProfile, Instant now) {
        double accountAgeSeconds = Math.max(1, Duration.between(userProfile.getFirstSeenAt(), now).toSeconds());
        double userRps = userProfile.getRequestCount() / accountAgeSeconds;
        double ipRps = ipProfile.getRequestCount() / Math.max(1, Duration.between(ipProfile.getFirstSeenAt(), now).toSeconds());
        double minGapScore = userProfile.getMinMillisBetweenRequests() < 250 ? 1.0 : 0.0;
        double botUaScore = order.userAgent().toLowerCase().matches(".*(bot|curl|python|scrapy|headless).*") ? 1.0 : 0.0;
        Map<String, Double> features = new LinkedHashMap<>();
        features.put("userRps", Math.min(userRps / 8.0, 1.0));
        features.put("ipRps", Math.min(ipRps / 20.0, 1.0));
        features.put("minGapUnder250ms", minGapScore);
        features.put("botUserAgent", botUaScore);
        features.put("gatewaySuspectedBot", order.suspectedBot() ? 1.0 : 0.0);
        return features;
    }

    private double score(Map<String, Double> features) {
        double raw = features.get("userRps") * 0.30
                + features.get("ipRps") * 0.20
                + features.get("minGapUnder250ms") * 0.20
                + features.get("botUserAgent") * 0.15
                + features.get("gatewaySuspectedBot") * 0.15;
        return Math.min(1.0, raw);
    }

    private FraudDecision decision(double score, boolean suspectedBot) {
        if (score >= rejectThreshold) {
            return suspectedBot ? FraudDecision.THROTTLE : FraudDecision.REJECT;
        }
        if (score >= delayThreshold) {
            return FraudDecision.DELAY;
        }
        return FraudDecision.ALLOW;
    }
}
