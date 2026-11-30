package com.example.UrlMonitor.monitor;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.Instant;
import java.util.UUID;

public record MonitorResponse(
        UUID id,
        UUID userId,
        String name,
        String url,
        @JsonProperty("isActive") boolean isActive,
        Instant createdAt,
        Instant updatedAt
) {
    public static MonitorResponse from(Monitor monitor) {
        return new MonitorResponse(
                monitor.getId(),
                monitor.getUserId(),
                monitor.getName(),
                monitor.getUrl(),
                monitor.isActive(),
                monitor.getCreatedAt(),
                monitor.getUpdatedAt()
        );
    }
}
