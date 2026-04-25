package com.flashsale.notification.model;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;

import java.time.Instant;

@Entity
public class NotificationRecord {
    @Id
    private String eventId;
    private String orderId;
    private String userId;
    private String type;
    private Instant sentAt;

    protected NotificationRecord() {
    }

    public NotificationRecord(String eventId, String orderId, String userId, String type) {
        this.eventId = eventId;
        this.orderId = orderId;
        this.userId = userId;
        this.type = type;
        this.sentAt = Instant.now();
    }
}
