package com.flashsale.inventory.model;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Version;

@Entity
public class ProductInventory {
    @Id
    private String productId;
    private int available;
    @Version
    private long version;

    protected ProductInventory() {
    }

    public ProductInventory(String productId, int available) {
        this.productId = productId;
        this.available = available;
    }

    public int getAvailable() {
        return available;
    }
}
