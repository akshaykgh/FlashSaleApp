package com.flashsale.order.model;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;

import java.math.BigDecimal;
import java.time.Instant;

@Entity
public class SaleOrder {
    @Id
    private String orderId;
    private String userId;
    private String productId;
    private BigDecimal amount;
    private OrderState state;
    private String reason;
    private Instant updatedAt;

    protected SaleOrder() {
    }

    public SaleOrder(String orderId, String userId, String productId, BigDecimal amount) {
        this.orderId = orderId;
        this.userId = userId;
        this.productId = productId;
        this.amount = amount;
        this.state = OrderState.REQUESTED;
        this.updatedAt = Instant.now();
    }

    public void state(OrderState state, String reason) {
        this.state = state;
        this.reason = reason;
        this.updatedAt = Instant.now();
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

    public OrderState getState() {
        return state;
    }
}
