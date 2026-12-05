package com.example.UrlMonitor.monitor;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record MonitorResponse(
        UUID id,
        UUID userId,
        String name,
        String url,
        @JsonProperty("isActive") boolean isActive,
        Integer defaultIntervalSeconds,
        Integer defaultTimeoutMs,
        RequestConfigView defaultRequestConfig,
        boolean syncScheduleAnchor,
        Instant sharedAnchorAt,
        List<MonitorRequestResponse> endpoints,
        Instant createdAt,
        Instant updatedAt
) {
    public MonitorResponse(
            UUID id,
            UUID userId,
            String name,
            String url,
            boolean isActive,
            Instant createdAt,
            Instant updatedAt) {
        this(id, userId, name, url, isActive, null, null, null, false, null, null, createdAt, updatedAt);
    }

    public static MonitorResponse from(Monitor monitor) {
        return from(monitor, null, null);
    }

    public static MonitorResponse from(
            Monitor monitor,
            List<MonitorRequestResponse> endpoints,
            RequestConfigView defaultRequestConfig) {
        return new MonitorResponse(
                monitor.getId(),
                monitor.getUserId(),
                monitor.getName(),
                monitor.getUrl(),
                monitor.isActive(),
                monitor.getDefaultIntervalSeconds(),
                monitor.getDefaultTimeoutMs(),
                defaultRequestConfig,
                monitor.isSyncScheduleAnchor(),
                monitor.getSharedAnchorAt(),
                endpoints,
                monitor.getCreatedAt(),
                monitor.getUpdatedAt()
        );
    }
}
