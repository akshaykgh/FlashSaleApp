package com.flashsale.notification.repo;

import com.flashsale.notification.model.NotificationRecord;
import org.springframework.data.jpa.repository.JpaRepository;

public interface NotificationRecordRepository extends JpaRepository<NotificationRecord, String> {
}
