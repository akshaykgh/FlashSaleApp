package com.flashsale.inventory.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashsale.events.EventEnvelope;
import com.flashsale.events.EventJson;
import com.flashsale.events.FraudScoreCalculated;
import com.flashsale.events.InventoryFailed;
import com.flashsale.events.InventoryReserved;
import com.flashsale.events.OrderRequested;
import com.flashsale.events.Topics;
import com.flashsale.events.enums.FraudDecision;
import com.flashsale.events.enums.InventoryFailureReason;
import com.flashsale.inventory.model.PendingOrder;
import com.flashsale.inventory.model.ProcessedEvent;
import com.flashsale.inventory.repo.PendingOrderRepository;
import com.flashsale.inventory.repo.ProcessedEventRepository;
import com.flashsale.inventory.repo.ProductInventoryRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;

@Service
public class InventoryEventHandler {
    private static final Logger log = LoggerFactory.getLogger(InventoryEventHandler.class);

    private final ObjectMapper mapper;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final PendingOrderRepository pendingOrders;
    private final ProductInventoryRepository inventory;
    private final ProcessedEventRepository processedEvents;

    public InventoryEventHandler(ObjectMapper mapper,
                                 KafkaTemplate<String, String> kafkaTemplate,
                                 PendingOrderRepository pendingOrders,
                                 ProductInventoryRepository inventory,
                                 ProcessedEventRepository processedEvents) {
        this.mapper = mapper;
        this.kafkaTemplate = kafkaTemplate;
        this.pendingOrders = pendingOrders;
        this.inventory = inventory;
        this.processedEvents = processedEvents;
    }

    @KafkaListener(topics = Topics.ORDER_REQUESTED, groupId = "inventory-service-orders")
    @Transactional
    public void rememberOrder(String value) {
        EventEnvelope<OrderRequested> envelope = EventJson.readEnvelope(mapper, value, OrderRequested.class);
        if (processedEvents.existsById(envelope.eventId().toString())) {
            return;
        }
        OrderRequested order = envelope.payload();
        pendingOrders.save(new PendingOrder(order.orderId(), order.userId(), order.productId(), order.quantity()));
        processedEvents.save(new ProcessedEvent(envelope.eventId().toString()));
    }

    @KafkaListener(topics = Topics.FRAUD_SCORE_CALCULATED, groupId = "inventory-service")
    @Transactional
    public void onFraudScore(String value) throws InterruptedException {
        EventEnvelope<FraudScoreCalculated> envelope = EventJson.readEnvelope(mapper, value, FraudScoreCalculated.class);
        if (processedEvents.existsById(envelope.eventId().toString())) {
            log.info("duplicate event ignored service=inventory eventId={} orderId={}", envelope.eventId(), envelope.aggregateId());
            return;
        }
        FraudScoreCalculated fraud = envelope.payload();
        if (fraud.decision() == FraudDecision.REJECT || fraud.decision() == FraudDecision.THROTTLE) {
            processedEvents.save(new ProcessedEvent(envelope.eventId().toString()));
            log.info("inventory skipped orderId={} decision={} score={}", fraud.orderId(), fraud.decision(), fraud.score());
            return;
        }
        if (fraud.decision() == FraudDecision.DELAY) {
            Thread.sleep(2_000);
        }
        PendingOrder order = pendingOrders.findById(fraud.orderId())
                .orElseThrow(() -> new IllegalStateException("Order details not available yet: " + fraud.orderId()));
        int updatedRows = inventory.reserve(order.getProductId(), order.getQuantity());
        if (updatedRows == 1) {
            int remaining = inventory.findById(order.getProductId()).map(ProductInventoryProjection::available).orElse(0);
            InventoryReserved reserved = new InventoryReserved(order.getOrderId(), order.getUserId(), order.getProductId(),
                    order.getQuantity(), remaining, Instant.now());
            kafkaTemplate.send(Topics.INVENTORY_RESERVED, order.getUserId(),
                    EventJson.write(mapper, EventEnvelope.of("InventoryReserved", order.getOrderId(), reserved)));
            log.info("event=InventoryReserved orderId={} userId={} remaining={} fraudDecision={}",
                    order.getOrderId(), order.getUserId(), remaining, fraud.decision());
        } else {
            InventoryFailed failed = new InventoryFailed(order.getOrderId(), order.getUserId(), order.getProductId(),
                    order.getQuantity(), InventoryFailureReason.OUT_OF_STOCK, Instant.now());
            kafkaTemplate.send(Topics.INVENTORY_FAILED, order.getUserId(),
                    EventJson.write(mapper, EventEnvelope.of("InventoryFailed", order.getOrderId(), failed)));
            log.info("event=InventoryFailed orderId={} userId={} reason=OUT_OF_STOCK", order.getOrderId(), order.getUserId());
        }
        processedEvents.save(new ProcessedEvent(envelope.eventId().toString()));
    }

    private record ProductInventoryProjection(int available) {
        static int available(com.flashsale.inventory.model.ProductInventory inventory) {
            return inventory.getAvailable();
        }
    }
}
