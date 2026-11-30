package com.example.UrlMonitor.messaging;

import java.time.Instant;
import java.util.UUID;

/**
 * Confirmed thin due-check job contract published to {@link KafkaTopics#CHECKS_DUE} (S-6).
 *
 * <p>Keyed by {@code monitorRequestId} (K-7). Carries only execution and staleness metadata;
 * secrets, target URLs, and credentials must NEVER be included in Kafka payloads. Workers
 * retrieve full request configuration from PostgreSQL (or a validated cache) and reject stale
 * {@code configVersion} events.
 */
public record CheckDueEvent(
        UUID executionId,
        UUID monitorRequestId,
        Instant scheduledAt,
        Integer timeoutMs,
        Long configVersion
) {
    public CheckDueEvent {
        if (executionId == null) {
            throw new IllegalArgumentException("executionId must not be null");
        }
        if (monitorRequestId == null) {
            throw new IllegalArgumentException("monitorRequestId must not be null");
        }
        if (scheduledAt == null) {
            throw new IllegalArgumentException("scheduledAt must not be null");
        }
        if (timeoutMs == null || timeoutMs <= 0) {
            throw new IllegalArgumentException("timeoutMs must be positive");
        }
        if (configVersion == null || configVersion < 1L) {
            throw new IllegalArgumentException("configVersion must be >= 1");
        }
    }
}
