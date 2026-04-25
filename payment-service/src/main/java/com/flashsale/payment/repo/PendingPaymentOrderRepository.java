package com.flashsale.payment.repo;

import com.flashsale.payment.model.PendingPaymentOrder;
import org.springframework.data.jpa.repository.JpaRepository;

public interface PendingPaymentOrderRepository extends JpaRepository<PendingPaymentOrder, String> {
}
