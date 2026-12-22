package com.example.UrlMonitor.incident;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.Instant;
import java.util.UUID;

/**
 * Public API representation of an {@link Incident}.
 */
public record IncidentResponse(
        UUID id,
        UUID monitorRequestId,
        Instant startedAt,
        Instant resolvedAt,
        @JsonProperty("isResolved") boolean isResolved,
        int failureCount,
        Instant createdAt
) {
    public static IncidentResponse from(Incident incident) {
        return new IncidentResponse(
                incident.getId(),
                incident.getMonitorRequestId(),
                incident.getStartedAt(),
                incident.getResolvedAt(),
                incident.isResolved(),
                incident.getFailureCount(),
                incident.getCreatedAt()
        );
    }
}
