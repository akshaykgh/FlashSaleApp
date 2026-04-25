package com.flashsale.inventory.model;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;

import java.time.Instant;

@Entity
public class PendingOrder {
    @Id
    private String orderId;
    private String userId;
    private String productId;
    private int quantity;
    private Instant receivedAt;

    protected PendingOrder() {
    }

    public PendingOrder(String orderId, String userId, String productId, int quantity) {
        this.orderId = orderId;
        this.userId = userId;
        this.productId = productId;
        this.quantity = quantity;
        this.receivedAt = Instant.now();
    }

    public String getOrderId() {
        return orderId;
    }

    public String getUserId() {
        return userId;
    }

    public String getProductId() {
        return productId;
    }

    public int getQuantity() {
        return quantity;
    }
}
