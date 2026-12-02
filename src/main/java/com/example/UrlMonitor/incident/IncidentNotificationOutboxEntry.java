package com.example.UrlMonitor.incident;

import com.example.UrlMonitor.messaging.NotificationEvent;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * Representation of a row in {@code incident_notification_outbox} awaiting Kafka delivery.
 */
public record IncidentNotificationOutboxEntry(
        UUID id,
        UUID incidentId,
        UUID monitorRequestId,
        UUID userId,
        String notificationType,
        Instant occurredAt,
        int failureCount
) {
    public IncidentNotificationOutboxEntry {
        Objects.requireNonNull(id, "id must not be null");
        Objects.requireNonNull(incidentId, "incidentId must not be null");
        Objects.requireNonNull(monitorRequestId, "monitorRequestId must not be null");
        Objects.requireNonNull(userId, "userId must not be null");
        Objects.requireNonNull(notificationType, "notificationType must not be null");
        Objects.requireNonNull(occurredAt, "occurredAt must not be null");
    }

    public static UUID deterministicId(UUID incidentId, String notificationType) {
        Objects.requireNonNull(incidentId, "incidentId must not be null");
        Objects.requireNonNull(notificationType, "notificationType must not be null");
        String seed = incidentId + ":" + notificationType;
        return UUID.nameUUIDFromBytes(seed.getBytes(StandardCharsets.UTF_8));
    }

    public NotificationEvent toNotificationEvent() {
        return new NotificationEvent(
                id,
                incidentId,
                monitorRequestId,
                userId,
                notificationType,
                occurredAt,
                failureCount
        );
    }
}
