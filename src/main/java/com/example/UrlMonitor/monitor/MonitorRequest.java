package com.example.UrlMonitor.monitor;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.PrePersist;
import jakarta.persistence.PreUpdate;
import jakarta.persistence.Table;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import java.time.Instant;
import java.util.UUID;

/**
 * Independently scheduled HTTP check under a parent {@link Monitor} ({@code monitor_requests} table).
 */
@Entity
@Table(name = "monitor_requests")
public class MonitorRequest {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    @Column(name = "id", nullable = false, updatable = false)
    private UUID id;

    @Column(name = "monitor_id", nullable = false)
    private UUID monitorId;

    @Column(name = "name", nullable = false, length = 255)
    private String name;

    @Column(name = "path", nullable = false, length = 2048)
    private String path = "/";

    @Column(name = "request_method", nullable = false, length = 10)
    private String requestMethod = "GET";

    @Column(name = "interval_seconds", nullable = false)
    private int intervalSeconds = 60;

    @Column(name = "timeout_ms", nullable = false)
    private int timeoutMs = 5000;

    @Column(name = "expected_status_code", nullable = false)
    private int expectedStatusCode = 200;

    @Column(name = "expected_response_time_ms")
    private Integer expectedResponseTimeMs;

    @Column(name = "failure_threshold", nullable = false)
    private int failureThreshold = 3;

    @Column(name = "recovery_threshold", nullable = false)
    private int recoveryThreshold = 2;

    @JdbcTypeCode(SqlTypes.JSON)
    @Column(name = "request_config", columnDefinition = "jsonb")
    private RequestConfig requestConfig;

    @Column(name = "version", nullable = false)
    private long version = 1L;

    @Column(name = "schedule_anchor_at", nullable = false)
    private Instant scheduleAnchorAt;

    @Column(name = "is_active", nullable = false)
    private boolean active = true;

    @Column(name = "inherits_monitor_defaults", nullable = false)
    private boolean inheritsMonitorDefaults = false;

    @Column(name = "inherits_default_interval", nullable = false)
    private boolean inheritsDefaultInterval = false;

    @Column(name = "inherits_default_timeout", nullable = false)
    private boolean inheritsDefaultTimeout = false;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    public MonitorRequest() {
    }

    @PrePersist
    void onCreate() {
        Instant now = Instant.now();
        if (this.createdAt == null) {
            this.createdAt = now;
        }
        if (this.updatedAt == null) {
            this.updatedAt = this.createdAt;
        }
        if (this.scheduleAnchorAt == null) {
            this.scheduleAnchorAt = this.createdAt;
        }
        if (this.path == null || this.path.isBlank()) {
            this.path = "/";
        }
        if (this.version < 1L) {
            this.version = 1L;
        }
    }

    @PreUpdate
    void onUpdate() {
        this.updatedAt = Instant.now();
    }

    public long incrementVersion() {
        this.version += 1L;
        return this.version;
    }

    public UUID getId() {
        return id;
    }

    public void setId(UUID id) {
        this.id = id;
    }

    public UUID getMonitorId() {
        return monitorId;
    }

    public void setMonitorId(UUID monitorId) {
        this.monitorId = monitorId;
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public String getPath() {
        return path;
    }

    public void setPath(String path) {
        this.path = path;
    }

    public String getRequestMethod() {
        return requestMethod;
    }

    public void setRequestMethod(String requestMethod) {
        this.requestMethod = requestMethod;
    }

    public int getIntervalSeconds() {
        return intervalSeconds;
    }

    public void setIntervalSeconds(int intervalSeconds) {
        this.intervalSeconds = intervalSeconds;
    }

    public int getTimeoutMs() {
        return timeoutMs;
    }

    public void setTimeoutMs(int timeoutMs) {
        this.timeoutMs = timeoutMs;
    }

    public int getExpectedStatusCode() {
        return expectedStatusCode;
    }

    public void setExpectedStatusCode(int expectedStatusCode) {
        this.expectedStatusCode = expectedStatusCode;
    }

    public Integer getExpectedResponseTimeMs() {
        return expectedResponseTimeMs;
    }

    public void setExpectedResponseTimeMs(Integer expectedResponseTimeMs) {
        this.expectedResponseTimeMs = expectedResponseTimeMs;
    }

    public int getFailureThreshold() {
        return failureThreshold;
    }

    public void setFailureThreshold(int failureThreshold) {
        this.failureThreshold = failureThreshold;
    }

    public int getRecoveryThreshold() {
        return recoveryThreshold;
    }

    public void setRecoveryThreshold(int recoveryThreshold) {
        this.recoveryThreshold = recoveryThreshold;
    }

    public RequestConfig getRequestConfig() {
        return requestConfig;
    }

    public void setRequestConfig(RequestConfig requestConfig) {
        this.requestConfig = requestConfig;
    }

    public long getVersion() {
        return version;
    }

    public void setVersion(long version) {
        this.version = version;
    }

    public Instant getScheduleAnchorAt() {
        return scheduleAnchorAt;
    }

    public void setScheduleAnchorAt(Instant scheduleAnchorAt) {
        this.scheduleAnchorAt = scheduleAnchorAt;
    }

    public boolean isActive() {
        return active;
    }

    public void setActive(boolean active) {
        this.active = active;
    }

    public boolean isInheritsMonitorDefaults() {
        return inheritsMonitorDefaults;
    }

    public void setInheritsMonitorDefaults(boolean inheritsMonitorDefaults) {
        this.inheritsMonitorDefaults = inheritsMonitorDefaults;
    }

    public boolean isInheritsDefaultInterval() {
        return inheritsDefaultInterval;
    }

    public void setInheritsDefaultInterval(boolean inheritsDefaultInterval) {
        this.inheritsDefaultInterval = inheritsDefaultInterval;
    }

    public boolean isInheritsDefaultTimeout() {
        return inheritsDefaultTimeout;
    }

    public void setInheritsDefaultTimeout(boolean inheritsDefaultTimeout) {
        this.inheritsDefaultTimeout = inheritsDefaultTimeout;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public void setCreatedAt(Instant createdAt) {
        this.createdAt = createdAt;
    }

    public Instant getUpdatedAt() {
        return updatedAt;
    }

    public void setUpdatedAt(Instant updatedAt) {
        this.updatedAt = updatedAt;
    }
}
