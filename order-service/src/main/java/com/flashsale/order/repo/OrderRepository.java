package com.flashsale.order.repo;

import com.flashsale.order.model.SaleOrder;
import org.springframework.data.jpa.repository.JpaRepository;

public interface OrderRepository extends JpaRepository<SaleOrder, String> {
}
