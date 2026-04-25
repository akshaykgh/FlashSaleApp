package com.flashsale.payment.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashsale.events.EventEnvelope;
import com.flashsale.events.EventJson;
import com.flashsale.events.InventoryReserved;
import com.flashsale.events.OrderRequested;
import com.flashsale.events.PaymentFailed;
import com.flashsale.events.PaymentProcessed;
import com.flashsale.events.Topics;
import com.flashsale.events.enums.PaymentStatus;
import com.flashsale.payment.model.PendingPaymentOrder;
import com.flashsale.payment.model.PaymentRecord;
import com.flashsale.payment.model.ProcessedEvent;
import com.flashsale.payment.repo.PendingPaymentOrderRepository;
import com.flashsale.payment.repo.PaymentRecordRepository;
import com.flashsale.payment.repo.ProcessedEventRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

@Service
public class PaymentEventHandler {
    private static final Logger log = LoggerFactory.getLogger(PaymentEventHandler.class);

    private final ObjectMapper mapper;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final PendingPaymentOrderRepository pendingOrders;
    private final PaymentRecordRepository payments;
    private final ProcessedEventRepository processedEvents;
    private final double declineRate;
    private final long artificialDelayMs;

    public PaymentEventHandler(ObjectMapper mapper,
                               KafkaTemplate<String, String> kafkaTemplate,
                               PendingPaymentOrderRepository pendingOrders,
                               PaymentRecordRepository payments,
                               ProcessedEventRepository processedEvents,
                               @Value("${payment.decline-rate:0.03}") double declineRate,
                               @Value("${payment.artificial-delay-ms:25}") long artificialDelayMs) {
        this.mapper = mapper;
        this.kafkaTemplate = kafkaTemplate;
        this.pendingOrders = pendingOrders;
        this.payments = payments;
        this.processedEvents = processedEvents;
        this.declineRate = declineRate;
        this.artificialDelayMs = artificialDelayMs;
    }

    @KafkaListener(topics = Topics.ORDER_REQUESTED, groupId = "payment-service-orders")
    @Transactional
    public void rememberOrder(String value) {
        EventEnvelope<OrderRequested> envelope = EventJson.readEnvelope(mapper, value, OrderRequested.class);
        if (processedEvents.existsById(envelope.eventId().toString())) {
            return;
        }
        OrderRequested order = envelope.payload();
        pendingOrders.save(new PendingPaymentOrder(order.orderId(), order.userId(), order.amount()));
        processedEvents.save(new ProcessedEvent(envelope.eventId().toString()));
    }

    @KafkaListener(topics = Topics.INVENTORY_RESERVED, groupId = "payment-service")
    @Transactional
    public void onInventoryReserved(String value) throws InterruptedException {
        EventEnvelope<InventoryReserved> envelope = EventJson.readEnvelope(mapper, value, InventoryReserved.class);
        if (processedEvents.existsById(envelope.eventId().toString())) {
            log.info("duplicate event ignored service=payment eventId={} orderId={}", envelope.eventId(), envelope.aggregateId());
            return;
        }
        if (artificialDelayMs > 0) {
            Thread.sleep(artificialDelayMs);
        }
        InventoryReserved reservation = envelope.payload();
        PendingPaymentOrder order = pendingOrders.findById(reservation.orderId())
                .orElseThrow(() -> new IllegalStateException("Payment order details missing: " + reservation.orderId()));
        if (payments.existsById(order.getOrderId())) {
            processedEvents.save(new ProcessedEvent(envelope.eventId().toString()));
            return;
        }
        boolean declined = ThreadLocalRandom.current().nextDouble() < declineRate;
        if (declined) {
            PaymentFailed failed = new PaymentFailed(order.getOrderId(), order.getUserId(), order.getAmount(), "declined", Instant.now());
            kafkaTemplate.send(Topics.PAYMENT_FAILED, order.getUserId(),
                    EventJson.write(mapper, EventEnvelope.of("PaymentFailed", order.getOrderId(), failed)));
            payments.save(new PaymentRecord(order.getOrderId(), null, "DECLINED"));
            log.info("event=PaymentFailed orderId={} userId={} reason=declined", order.getOrderId(), order.getUserId());
        } else {
            String tx = UUID.randomUUID().toString();
            PaymentProcessed processed = new PaymentProcessed(order.getOrderId(), order.getUserId(), order.getAmount(),
                    PaymentStatus.APPROVED, tx, Instant.now());
            kafkaTemplate.send(Topics.PAYMENT_PROCESSED, order.getUserId(),
                    EventJson.write(mapper, EventEnvelope.of("PaymentProcessed", order.getOrderId(), processed)));
            payments.save(new PaymentRecord(order.getOrderId(), tx, "APPROVED"));
            log.info("event=PaymentProcessed orderId={} userId={} transactionId={}", order.getOrderId(), order.getUserId(), tx);
        }
        processedEvents.save(new ProcessedEvent(envelope.eventId().toString()));
    }
}
