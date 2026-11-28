package com.example.UrlMonitor.messaging;

import java.time.Instant;
import java.util.UUID;

/**
 * Baseline HTTP check outcome contract published to {@link KafkaTopics#CHECKS_RESULTS} (Section 7.2).
 *
 * <p>Keyed by {@code monitorRequestId} (K-7). {@code executionId} enforces idempotent persistence
 * in {@code monitor_request_results}.
 *
 * <p><strong>OPEN design notes:</strong>
 * <ul>
 *   <li>{@code R-1}: Out-of-order completion handling and any sequence metadata remain OPEN for Phase 5.</li>
 *   <li>{@code R-6}: Whether response body snippets are captured/stored remains OPEN for Phase 4–5.</li>
 * </ul>
 */
public record CheckResultEvent(
        UUID executionId,
        UUID monitorRequestId,
        boolean isSuccess,
        Integer httpStatusCode,
        Long responseTimeMs,
        String errorType,
        String errorMessage,
        Instant checkedAt,
        Instant completedAt
) {
}
