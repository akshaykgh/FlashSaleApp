package com.flashsale.simulation.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashsale.events.EventEnvelope;
import com.flashsale.events.EventJson;
import com.flashsale.events.OrderRequested;
import com.flashsale.events.Topics;
import com.flashsale.simulation.config.SimulationProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.CommandLineRunner;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

@Component
public class TrafficSimulator implements CommandLineRunner {
    private static final Logger log = LoggerFactory.getLogger(TrafficSimulator.class);

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper mapper;
    private final SimulationProperties properties;

    public TrafficSimulator(KafkaTemplate<String, String> kafkaTemplate, ObjectMapper mapper, SimulationProperties properties) {
        this.kafkaTemplate = kafkaTemplate;
        this.mapper = mapper;
        this.properties = properties;
    }

    @Override
    public void run(String... args) throws Exception {
        if (!properties.enabled()) {
            log.info("simulation disabled. Set SIMULATION_ENABLED=true to generate traffic.");
            return;
        }
        List<String> normalUsers = users("user-", (int) (properties.users() * (1.0 - properties.botRatio())));
        List<String> botUsers = users("bot-", Math.max(1, properties.users() - normalUsers.size()));
        int total = properties.requestsPerSecond() * properties.durationSeconds();
        log.info("simulation starting users={} rps={} durationSeconds={} totalRequests={} botRatio={} duplicateRatio={}",
                properties.users(), properties.requestsPerSecond(), properties.durationSeconds(), total,
                properties.botRatio(), properties.duplicateRatio());

        long nanosPerRequest = 1_000_000_000L / Math.max(1, properties.requestsPerSecond());
        long next = System.nanoTime();
        for (int i = 0; i < total; i++) {
            boolean bot = ThreadLocalRandom.current().nextDouble() < properties.botRatio();
            String userId = bot ? pick(botUsers) : pick(normalUsers);
            EventEnvelope<OrderRequested> envelope = newOrder(userId, bot);
            String json = EventJson.write(mapper, envelope);
            kafkaTemplate.send(Topics.ORDER_REQUESTED, userId, json);
            if (ThreadLocalRandom.current().nextDouble() < properties.duplicateRatio()) {
                kafkaTemplate.send(Topics.ORDER_REQUESTED, userId, json);
            }
            next += nanosPerRequest;
            long sleepNanos = next - System.nanoTime();
            if (sleepNanos > 0) {
                Thread.sleep(sleepNanos / 1_000_000, (int) (sleepNanos % 1_000_000));
            }
        }
        kafkaTemplate.flush();
        log.info("simulation finished totalRequests={}", total);
    }

    private EventEnvelope<OrderRequested> newOrder(String userId, boolean bot) {
        String ip = bot ? "10.66." + ThreadLocalRandom.current().nextInt(1, 8) + "." + ThreadLocalRandom.current().nextInt(1, 255)
                : "10." + ThreadLocalRandom.current().nextInt(1, 220) + "." + ThreadLocalRandom.current().nextInt(1, 255) + "." + ThreadLocalRandom.current().nextInt(1, 255);
        String agent = bot ? "python-requests/2.32 headless" : "Mozilla/5.0 FlashSaleApp";
        String orderId = UUID.randomUUID().toString();
        OrderRequested event = new OrderRequested(orderId, userId, properties.productId(), 1,
                BigDecimal.valueOf(99.99), ip, agent, bot, Instant.now());
        return EventEnvelope.of("OrderRequested", orderId, event);
    }

    private List<String> users(String prefix, int count) {
        List<String> users = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            users.add(prefix + i);
        }
        return users;
    }

    private String pick(List<String> values) {
        return values.get(ThreadLocalRandom.current().nextInt(values.size()));
    }
}
