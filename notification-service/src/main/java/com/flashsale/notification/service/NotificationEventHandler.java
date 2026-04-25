package com.flashsale.notification.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashsale.events.EventEnvelope;
import com.flashsale.events.EventJson;
import com.flashsale.events.OrderCancelled;
import com.flashsale.events.OrderCompleted;
import com.flashsale.events.Topics;
import com.flashsale.notification.model.NotificationRecord;
import com.flashsale.notification.repo.NotificationRecordRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class NotificationEventHandler {
    private static final Logger log = LoggerFactory.getLogger(NotificationEventHandler.class);

    private final ObjectMapper mapper;
    private final NotificationRecordRepository notifications;

    public NotificationEventHandler(ObjectMapper mapper, NotificationRecordRepository notifications) {
        this.mapper = mapper;
        this.notifications = notifications;
    }

    @KafkaListener(topics = Topics.ORDER_COMPLETED, groupId = "notification-service-completed")
    @Transactional
    public void onCompleted(String value) {
        EventEnvelope<OrderCompleted> envelope = EventJson.readEnvelope(mapper, value, OrderCompleted.class);
        if (notifications.existsById(envelope.eventId().toString())) {
            return;
        }
        OrderCompleted event = envelope.payload();
        notifications.save(new NotificationRecord(envelope.eventId().toString(), event.orderId(), event.userId(), "ORDER_COMPLETED"));
        log.info("notification type=ORDER_COMPLETED orderId={} userId={}", event.orderId(), event.userId());
    }

    @KafkaListener(topics = Topics.ORDER_CANCELLED, groupId = "notification-service-cancelled")
    @Transactional
    public void onCancelled(String value) {
        EventEnvelope<OrderCancelled> envelope = EventJson.readEnvelope(mapper, value, OrderCancelled.class);
        if (notifications.existsById(envelope.eventId().toString())) {
            return;
        }
        OrderCancelled event = envelope.payload();
        notifications.save(new NotificationRecord(envelope.eventId().toString(), event.orderId(), event.userId(), "ORDER_CANCELLED"));
        log.info("notification type=ORDER_CANCELLED orderId={} userId={} reason={}", event.orderId(), event.userId(), event.reason());
    }
}
