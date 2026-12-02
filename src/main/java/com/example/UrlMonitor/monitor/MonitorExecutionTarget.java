package com.example.UrlMonitor.monitor;

import java.time.Instant;
import java.util.UUID;

/**
 * Joined worker execution projection for a {@link MonitorRequest} and its parent {@link Monitor}
 * (Decisions S-6, W-5/W-6). Carries encrypted {@link RequestConfig} and both active flags so workers
 * can verify {@link #effectiveActive()}, detect stale config versions, and bound {@code monitors.url} updates.
 */
public record MonitorExecutionTarget(
        UUID id,
        UUID monitorId,
        String baseUrl,
        String path,
        String requestMethod,
        int intervalSeconds,
        int timeoutMs,
        int expectedStatusCode,
        Integer expectedResponseTimeMs,
        RequestConfig requestConfig,
        long version,
        boolean monitorActive,
        boolean requestActive,
        Instant monitorUpdatedAt
) {
    public boolean effectiveActive() {
        return monitorActive && requestActive;
    }
}
