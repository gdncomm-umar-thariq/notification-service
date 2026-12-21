package com.example.notification_service.Repository;

import com.example.notification_service.Entity.NotificationLog;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.UUID;

public interface NotificationRepository extends JpaRepository<NotificationLog, Long> {
    boolean existsByEventId(UUID eventId);
}
