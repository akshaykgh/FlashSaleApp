package com.flashsale.inventory.repo;

import com.flashsale.inventory.model.PendingOrder;
import org.springframework.data.jpa.repository.JpaRepository;

public interface PendingOrderRepository extends JpaRepository<PendingOrder, String> {
}
