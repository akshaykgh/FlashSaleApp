package com.flashsale.order.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashsale.events.EventEnvelope;
import com.flashsale.events.EventJson;
import com.flashsale.events.FraudScoreCalculated;
import com.flashsale.events.InventoryFailed;
import com.flashsale.events.InventoryReserved;
import com.flashsale.events.OrderCancelled;
import com.flashsale.events.OrderCompleted;
import com.flashsale.events.OrderRequested;
import com.flashsale.events.PaymentFailed;
import com.flashsale.events.PaymentProcessed;
import com.flashsale.events.Topics;
import com.flashsale.events.enums.FraudDecision;
import com.flashsale.events.enums.PaymentStatus;
import com.flashsale.order.model.OrderState;
import com.flashsale.order.model.ProcessedEvent;
import com.flashsale.order.model.SaleOrder;
import com.flashsale.order.repo.OrderRepository;
import com.flashsale.order.repo.ProcessedEventRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;

@Service
public class OrderEventHandler {
    private static final Logger log = LoggerFactory.getLogger(OrderEventHandler.class);

    private final ObjectMapper mapper;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final OrderRepository orders;
    private final ProcessedEventRepository processedEvents;

    public OrderEventHandler(ObjectMapper mapper, KafkaTemplate<String, String> kafkaTemplate,
                             OrderRepository orders, ProcessedEventRepository processedEvents) {
        this.mapper = mapper;
        this.kafkaTemplate = kafkaTemplate;
        this.orders = orders;
        this.processedEvents = processedEvents;
    }

    @KafkaListener(topics = Topics.ORDER_REQUESTED, groupId = "order-service")
    @Transactional
    public void onOrderRequested(String value) {
        EventEnvelope<OrderRequested> envelope = EventJson.readEnvelope(mapper, value, OrderRequested.class);
        if (seen(envelope)) {
            return;
        }
        OrderRequested event = envelope.payload();
        orders.save(new SaleOrder(event.orderId(), event.userId(), event.productId(), event.amount()));
        mark(envelope);
        log.info("order state orderId={} state=REQUESTED userId={}", event.orderId(), event.userId());
    }

    @KafkaListener(topics = Topics.FRAUD_SCORE_CALCULATED, groupId = "order-service-fraud")
    @Transactional
    public void onFraudScore(String value) {
        EventEnvelope<FraudScoreCalculated> envelope = EventJson.readEnvelope(mapper, value, FraudScoreCalculated.class);
        if (seen(envelope)) {
            return;
        }
        FraudScoreCalculated fraud = envelope.payload();
        SaleOrder order = orders.findById(fraud.orderId())
                .orElseThrow(() -> new IllegalStateException("Order not found yet: " + fraud.orderId()));
        if (fraud.decision() == FraudDecision.REJECT || fraud.decision() == FraudDecision.THROTTLE) {
            cancel(order, "fraud-" + fraud.decision().name().toLowerCase() + "-score-" + String.format("%.3f", fraud.score()));
        } else if (fraud.decision() == FraudDecision.DELAY) {
            order.state(OrderState.FRAUD_DELAYED, "moderate-fraud-score");
            orders.save(order);
            log.info("order state orderId={} state=FRAUD_DELAYED score={}", fraud.orderId(), fraud.score());
        }
        mark(envelope);
    }

    @KafkaListener(topics = Topics.INVENTORY_RESERVED, groupId = "order-service-inventory-reserved")
    @Transactional
    public void onInventoryReserved(String value) {
        EventEnvelope<InventoryReserved> envelope = EventJson.readEnvelope(mapper, value, InventoryReserved.class);
        if (seen(envelope)) {
            return;
        }
        InventoryReserved event = envelope.payload();
        SaleOrder order = orders.findById(event.orderId()).orElseThrow();
        order.state(OrderState.INVENTORY_RESERVED, null);
        orders.save(order);
        mark(envelope);
        log.info("order state orderId={} state=INVENTORY_RESERVED", event.orderId());
    }

    @KafkaListener(topics = Topics.INVENTORY_FAILED, groupId = "order-service-inventory-failed")
    @Transactional
    public void onInventoryFailed(String value) {
        EventEnvelope<InventoryFailed> envelope = EventJson.readEnvelope(mapper, value, InventoryFailed.class);
        if (seen(envelope)) {
            return;
        }
        InventoryFailed event = envelope.payload();
        SaleOrder order = orders.findById(event.orderId()).orElseThrow();
        cancel(order, "inventory-" + event.reason().name().toLowerCase());
        mark(envelope);
    }

    @KafkaListener(topics = Topics.PAYMENT_PROCESSED, groupId = "order-service-payment-processed")
    @Transactional
    public void onPaymentProcessed(String value) {
        EventEnvelope<PaymentProcessed> envelope = EventJson.readEnvelope(mapper, value, PaymentProcessed.class);
        if (seen(envelope)) {
            return;
        }
        PaymentProcessed payment = envelope.payload();
        SaleOrder order = orders.findById(payment.orderId()).orElseThrow();
        if (payment.status() == PaymentStatus.APPROVED) {
            complete(order);
        } else {
            cancel(order, "payment-declined");
        }
        mark(envelope);
    }

    @KafkaListener(topics = Topics.PAYMENT_FAILED, groupId = "order-service-payment-failed")
    @Transactional
    public void onPaymentFailed(String value) {
        EventEnvelope<PaymentFailed> envelope = EventJson.readEnvelope(mapper, value, PaymentFailed.class);
        if (seen(envelope)) {
            return;
        }
        PaymentFailed payment = envelope.payload();
        SaleOrder order = orders.findById(payment.orderId()).orElseThrow();
        cancel(order, "payment-" + payment.reason());
        mark(envelope);
    }

    private void complete(SaleOrder order) {
        if (order.getState() == OrderState.COMPLETED || order.getState() == OrderState.CANCELLED) {
            return;
        }
        order.state(OrderState.COMPLETED, null);
        orders.save(order);
        OrderCompleted event = new OrderCompleted(order.getOrderId(), order.getUserId(), order.getProductId(), Instant.now());
        kafkaTemplate.send(Topics.ORDER_COMPLETED, order.getUserId(),
                EventJson.write(mapper, EventEnvelope.of("OrderCompleted", order.getOrderId(), event)));
        log.info("event=OrderCompleted orderId={} userId={}", order.getOrderId(), order.getUserId());
    }

    private void cancel(SaleOrder order, String reason) {
        if (order.getState() == OrderState.COMPLETED || order.getState() == OrderState.CANCELLED) {
            return;
        }
        order.state(OrderState.CANCELLED, reason);
        orders.save(order);
        OrderCancelled event = new OrderCancelled(order.getOrderId(), order.getUserId(), reason, Instant.now());
        kafkaTemplate.send(Topics.ORDER_CANCELLED, order.getUserId(),
                EventJson.write(mapper, EventEnvelope.of("OrderCancelled", order.getOrderId(), event)));
        log.info("event=OrderCancelled orderId={} userId={} reason={}", order.getOrderId(), order.getUserId(), reason);
    }

    private boolean seen(EventEnvelope<?> envelope) {
        return processedEvents.existsById(envelope.eventId().toString());
    }

    private void mark(EventEnvelope<?> envelope) {
        processedEvents.save(new ProcessedEvent(envelope.eventId().toString()));
    }
}
