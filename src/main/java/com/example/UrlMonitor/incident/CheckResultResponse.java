package com.example.UrlMonitor.incident;

import com.example.UrlMonitor.result.MonitorRequestResult;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.Instant;
import java.util.UUID;

/**
 * Public API representation of a persisted {@link MonitorRequestResult} (R-6: no response body snippets).
 */
public record CheckResultResponse(
        UUID id,
        UUID executionId,
        UUID monitorRequestId,
        @JsonProperty("isSuccess") boolean isSuccess,
        Integer httpStatusCode,
        Long responseTimeMs,
        String errorType,
        String errorMessage,
        Instant checkedAt,
        Instant completedAt
) {
    public static CheckResultResponse from(MonitorRequestResult result) {
        return new CheckResultResponse(
                result.getId(),
                result.getExecutionId(),
                result.getMonitorRequestId(),
                result.isSuccess(),
                result.getHttpStatusCode(),
                result.getResponseTimeMs(),
                result.getErrorType(),
                result.getErrorMessage(),
                result.getCheckedAt(),
                result.getCompletedAt()
        );
    }
}
