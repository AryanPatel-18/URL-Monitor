package com.example.UrlMonitor.notification;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Optional;
import java.util.UUID;

/**
 * Spring Data JPA repository for {@link NotificationLog}.
 */
public interface NotificationLogRepository extends JpaRepository<NotificationLog, UUID> {

    Optional<NotificationLog> findByIncidentIdAndNotificationType(UUID incidentId, String notificationType);

    Optional<NotificationLog> findByEventId(UUID eventId);
}
