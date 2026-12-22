package com.example.UrlMonitor.monitor;

import java.time.Instant;
import java.util.UUID;

/**
 * Joined worker execution projection for a {@link MonitorRequest} and its parent {@link Monitor}
 * (Decisions S-6, W-5/W-6, M-3). Carries encrypted {@link RequestConfig}s, inheritance gating,
 * and both active flags so workers can verify {@link #effectiveActive()}, detect stale config versions,
 * bound {@code monitors.url} updates, and merge monitor defaults when {@link #inheritsMonitorDefaults()} is true.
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
        Instant monitorUpdatedAt,
        RequestConfig defaultRequestConfig,
        boolean inheritsMonitorDefaults
) {
    public MonitorExecutionTarget(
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
            Instant monitorUpdatedAt) {
        this(
                id,
                monitorId,
                baseUrl,
                path,
                requestMethod,
                intervalSeconds,
                timeoutMs,
                expectedStatusCode,
                expectedResponseTimeMs,
                requestConfig,
                version,
                monitorActive,
                requestActive,
                monitorUpdatedAt,
                null,
                false
        );
    }

    public boolean effectiveActive() {
        return monitorActive && requestActive;
    }
}
