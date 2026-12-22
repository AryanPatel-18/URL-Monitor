package com.example.UrlMonitor.monitor;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record MonitorRequestResponse(
        UUID id,
        UUID monitorId,
        String name,
        String path,
        String requestMethod,
        int intervalSeconds,
        int timeoutMs,
        int expectedStatusCode,
        Integer expectedResponseTimeMs,
        int failureThreshold,
        int recoveryThreshold,
        RequestConfigView requestConfig,
        long version,
        Instant scheduleAnchorAt,
        @JsonProperty("isActive") boolean isActive,
        boolean effectiveActive,
        List<String> warnings,
        Instant createdAt,
        Instant updatedAt,
        boolean inheritsMonitorDefaults,
        boolean inheritsDefaultInterval,
        boolean inheritsDefaultTimeout
) {
    public MonitorRequestResponse(
            UUID id,
            UUID monitorId,
            String name,
            String path,
            String requestMethod,
            int intervalSeconds,
            int timeoutMs,
            int expectedStatusCode,
            Integer expectedResponseTimeMs,
            int failureThreshold,
            int recoveryThreshold,
            RequestConfigView requestConfig,
            long version,
            Instant scheduleAnchorAt,
            boolean isActive,
            boolean effectiveActive,
            List<String> warnings,
            Instant createdAt,
            Instant updatedAt) {
        this(
                id,
                monitorId,
                name,
                path,
                requestMethod,
                intervalSeconds,
                timeoutMs,
                expectedStatusCode,
                expectedResponseTimeMs,
                failureThreshold,
                recoveryThreshold,
                requestConfig,
                version,
                scheduleAnchorAt,
                isActive,
                effectiveActive,
                warnings,
                createdAt,
                updatedAt,
                false,
                false,
                false
        );
    }
}
