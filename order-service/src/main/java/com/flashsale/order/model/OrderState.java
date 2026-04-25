package com.flashsale.order.model;

public enum OrderState {
    REQUESTED,
    FRAUD_DELAYED,
    INVENTORY_RESERVED,
    COMPLETED,
    CANCELLED
}
