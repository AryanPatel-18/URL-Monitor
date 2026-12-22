package com.example.UrlMonitor.monitor;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Aggregated dry-run execution result for {@code POST /api/v1/monitors/{monitorId}/test-all}
 * (Phase 5.1: A2, M-1, MON-05).
 */
public record MonitorTestAllResponse(
        UUID monitorId,
        Instant testedAt,
        int totalEndpoints,
        int passedCount,
        int failedCount,
        List<EndpointTestResult> results
) {
    public MonitorTestAllResponse {
        results = results == null ? List.of() : List.copyOf(results);
    }

    public record EndpointTestResult(
            UUID monitorRequestId,
            String name,
            String path,
            String requestMethod,
            @JsonProperty("isSuccess") boolean isSuccess,
            Integer httpStatusCode,
            Long responseTimeMs,
            String errorType,
            String errorMessage,
            List<String> warnings
    ) {
        public EndpointTestResult {
            warnings = warnings == null ? List.of() : List.copyOf(warnings);
        }
    }
}
