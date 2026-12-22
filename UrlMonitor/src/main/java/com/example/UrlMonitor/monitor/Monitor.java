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
 * Parent service / base URL resource ({@code monitors} table).
 * Individual scheduled HTTP checks live in {@link MonitorRequest}.
 */
@Entity
@Table(name = "monitors")
public class Monitor {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    @Column(name = "id", nullable = false, updatable = false)
    private UUID id;

    @Column(name = "user_id", nullable = false)
    private UUID userId;

    @Column(name = "name", nullable = false, length = 255)
    private String name;

    @Column(name = "url", nullable = false, columnDefinition = "text")
    private String url;

    @Column(name = "is_active", nullable = false)
    private boolean active = true;

    @Column(name = "default_interval_seconds")
    private Integer defaultIntervalSeconds;

    @Column(name = "default_timeout_ms")
    private Integer defaultTimeoutMs;

    @JdbcTypeCode(SqlTypes.JSON)
    @Column(name = "default_request_config", columnDefinition = "jsonb")
    private RequestConfig defaultRequestConfig;

    @Column(name = "sync_schedule_anchor", nullable = false)
    private boolean syncScheduleAnchor = false;

    @Column(name = "shared_anchor_at")
    private Instant sharedAnchorAt;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    public Monitor() {
    }

    public Monitor(UUID userId, String name, String url, boolean active) {
        this.userId = userId;
        this.name = name;
        this.url = url;
        this.active = active;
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
    }

    @PreUpdate
    void onUpdate() {
        this.updatedAt = Instant.now();
    }

    public UUID getId() {
        return id;
    }

    public void setId(UUID id) {
        this.id = id;
    }

    public UUID getUserId() {
        return userId;
    }

    public void setUserId(UUID userId) {
        this.userId = userId;
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public String getUrl() {
        return url;
    }

    public void setUrl(String url) {
        this.url = url;
    }

    public boolean isActive() {
        return active;
    }

    public void setActive(boolean active) {
        this.active = active;
    }

    public Integer getDefaultIntervalSeconds() {
        return defaultIntervalSeconds;
    }

    public void setDefaultIntervalSeconds(Integer defaultIntervalSeconds) {
        this.defaultIntervalSeconds = defaultIntervalSeconds;
    }

    public Integer getDefaultTimeoutMs() {
        return defaultTimeoutMs;
    }

    public void setDefaultTimeoutMs(Integer defaultTimeoutMs) {
        this.defaultTimeoutMs = defaultTimeoutMs;
    }

    public RequestConfig getDefaultRequestConfig() {
        return defaultRequestConfig;
    }

    public void setDefaultRequestConfig(RequestConfig defaultRequestConfig) {
        this.defaultRequestConfig = defaultRequestConfig;
    }

    public boolean isSyncScheduleAnchor() {
        return syncScheduleAnchor;
    }

    public void setSyncScheduleAnchor(boolean syncScheduleAnchor) {
        this.syncScheduleAnchor = syncScheduleAnchor;
    }

    public Instant getSharedAnchorAt() {
        return sharedAnchorAt;
    }

    public void setSharedAnchorAt(Instant sharedAnchorAt) {
        this.sharedAnchorAt = sharedAnchorAt;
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
