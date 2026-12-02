package com.example.UrlMonitor.result;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.PrePersist;
import jakarta.persistence.Table;

import java.time.Instant;
import java.util.UUID;

/**
 * Persisted HTTP check result ({@code monitor_request_results} table, R-6: no response body storage).
 */
@Entity
@Table(name = "monitor_request_results")
public class MonitorRequestResult {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    @Column(name = "id", nullable = false, updatable = false)
    private UUID id;

    @Column(name = "execution_id", nullable = false, unique = true, updatable = false)
    private UUID executionId;

    @Column(name = "monitor_request_id", nullable = false, updatable = false)
    private UUID monitorRequestId;

    @Column(name = "is_success", nullable = false)
    private boolean success;

    @Column(name = "http_status_code")
    private Integer httpStatusCode;

    @Column(name = "response_time_ms")
    private Long responseTimeMs;

    @Column(name = "error_type", length = 50)
    private String errorType;

    @Column(name = "error_message", columnDefinition = "text")
    private String errorMessage;

    @Column(name = "checked_at", nullable = false)
    private Instant checkedAt;

    @Column(name = "completed_at")
    private Instant completedAt;

    public MonitorRequestResult() {
    }

    public MonitorRequestResult(
            UUID executionId,
            UUID monitorRequestId,
            boolean success,
            Integer httpStatusCode,
            Long responseTimeMs,
            String errorType,
            String errorMessage,
            Instant checkedAt,
            Instant completedAt) {
        this.executionId = executionId;
        this.monitorRequestId = monitorRequestId;
        this.success = success;
        this.httpStatusCode = httpStatusCode;
        this.responseTimeMs = responseTimeMs;
        this.errorType = errorType;
        this.errorMessage = errorMessage;
        this.checkedAt = checkedAt;
        this.completedAt = completedAt;
    }

    @PrePersist
    void onCreate() {
        if (this.checkedAt == null) {
            this.checkedAt = Instant.now();
        }
    }

    public UUID getId() {
        return id;
    }

    public void setId(UUID id) {
        this.id = id;
    }

    public UUID getExecutionId() {
        return executionId;
    }

    public void setExecutionId(UUID executionId) {
        this.executionId = executionId;
    }

    public UUID getMonitorRequestId() {
        return monitorRequestId;
    }

    public void setMonitorRequestId(UUID monitorRequestId) {
        this.monitorRequestId = monitorRequestId;
    }

    public boolean isSuccess() {
        return success;
    }

    public void setSuccess(boolean success) {
        this.success = success;
    }

    public Integer getHttpStatusCode() {
        return httpStatusCode;
    }

    public void setHttpStatusCode(Integer httpStatusCode) {
        this.httpStatusCode = httpStatusCode;
    }

    public Long getResponseTimeMs() {
        return responseTimeMs;
    }

    public void setResponseTimeMs(Long responseTimeMs) {
        this.responseTimeMs = responseTimeMs;
    }

    public String getErrorType() {
        return errorType;
    }

    public void setErrorType(String errorType) {
        this.errorType = errorType;
    }

    public String getErrorMessage() {
        return errorMessage;
    }

    public void setErrorMessage(String errorMessage) {
        this.errorMessage = errorMessage;
    }

    public Instant getCheckedAt() {
        return checkedAt;
    }

    public void setCheckedAt(Instant checkedAt) {
        this.checkedAt = checkedAt;
    }

    public Instant getCompletedAt() {
        return completedAt;
    }

    public void setCompletedAt(Instant completedAt) {
        this.completedAt = completedAt;
    }
}
