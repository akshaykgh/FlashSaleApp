package com.flashsale.events;

public final class Topics {
    public static final String ORDER_REQUESTED = "order-requested";
    public static final String FRAUD_SCORE_CALCULATED = "fraud-score-calculated";
    public static final String INVENTORY_RESERVED = "inventory-reserved";
    public static final String INVENTORY_FAILED = "inventory-failed";
    public static final String PAYMENT_PROCESSED = "payment-processed";
    public static final String PAYMENT_FAILED = "payment-failed";
    public static final String ORDER_COMPLETED = "order-completed";
    public static final String ORDER_CANCELLED = "order-cancelled";

    private Topics() {
    }
}
