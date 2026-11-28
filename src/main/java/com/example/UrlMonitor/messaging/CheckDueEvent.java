package com.example.UrlMonitor.messaging;

import java.time.Instant;
import java.util.UUID;

/**
 * Baseline due-check job contract published to {@link KafkaTopics#CHECKS_DUE} (Section 6.3).
 *
 * <p>Keyed by {@code monitorRequestId} (K-7).
 *
 * <p><strong>OPEN design note (S-6):</strong> Whether {@code checks.due} carries full non-secret
 * configuration snapshots or workers fetch current configuration from PostgreSQL remains OPEN
 * for Phases 3–4.
 */
public record CheckDueEvent(
        UUID executionId,
        UUID monitorRequestId,
        Instant scheduledAt,
        int timeoutMs
) {
}
