package com.flashsale.payment.model;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;

import java.math.BigDecimal;

@Entity
public class PendingPaymentOrder {
    @Id
    private String orderId;
    private String userId;
    private BigDecimal amount;

    protected PendingPaymentOrder() {
    }

    public PendingPaymentOrder(String orderId, String userId, BigDecimal amount) {
        this.orderId = orderId;
        this.userId = userId;
        this.amount = amount;
    }

    public String getOrderId() {
        return orderId;
    }

    public String getUserId() {
        return userId;
    }

    public BigDecimal getAmount() {
        return amount;
    }
}
