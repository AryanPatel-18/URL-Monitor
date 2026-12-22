package com.example.UrlMonitor.messaging;

import java.time.Instant;
import java.util.UUID;

/**
 * Baseline notification job contract published to {@link KafkaTopics#NOTIFICATIONS} (Section 9).
 *
 * <p>Keyed by {@code incidentId} (K-7).
 *
 * <p><strong>OPEN design notes:</strong>
 * <ul>
 *   <li>{@code N-2}: Exact notification event schema and idempotency payload remain OPEN for Phase 6.</li>
 *   <li>{@code N-3}: Whether recovery emails are confirmed product behavior remains OPEN for Phase 6.</li>
 * </ul>
 */
public record NotificationEvent(
        UUID eventId,
        UUID incidentId,
        UUID monitorRequestId,
        UUID userId,
        String notificationType,
        Instant occurredAt,
        Integer failureCount
) {
}
