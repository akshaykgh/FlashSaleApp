package com.flashsale.payment.model;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;

import java.time.Instant;

@Entity
public class PaymentRecord {
    @Id
    private String orderId;
    private String transactionId;
    private String status;
    private Instant processedAt;

    protected PaymentRecord() {
    }

    public PaymentRecord(String orderId, String transactionId, String status) {
        this.orderId = orderId;
        this.transactionId = transactionId;
        this.status = status;
        this.processedAt = Instant.now();
    }
}
