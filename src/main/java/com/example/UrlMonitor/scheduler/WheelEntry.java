package com.example.UrlMonitor.scheduler;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * Mutable timing-wheel entry representing a single scheduled {@code monitor_request}.
 *
 * <p>Equality and hash code are tied strictly to the immutable {@code monitorRequestId} so
 * entries can be safely tracked inside per-slot {@link java.util.LinkedHashSet} buckets.
 */
public final class WheelEntry {

    private final UUID monitorRequestId;
    private UUID monitorId;
    private long version;
    private int intervalSeconds;
    private int timeoutMs;
    private Instant scheduleAnchorAt;
    private Instant scheduledAt;
    private long targetTickEpochSec;
    private int slotIndex;
    private long remainingRotations;
    private boolean inFlight;
    private UUID activeExecutionId;
    private int retryAttempt;

    public WheelEntry(
            UUID monitorRequestId,
            UUID monitorId,
            long version,
            int intervalSeconds,
            int timeoutMs,
            Instant scheduleAnchorAt,
            Instant scheduledAt,
            long targetTickEpochSec) {
        this.monitorRequestId = Objects.requireNonNull(monitorRequestId, "monitorRequestId must not be null");
        this.monitorId = Objects.requireNonNull(monitorId, "monitorId must not be null");
        this.version = version;
        this.intervalSeconds = intervalSeconds;
        this.timeoutMs = timeoutMs;
        this.scheduleAnchorAt = Objects.requireNonNull(scheduleAnchorAt, "scheduleAnchorAt must not be null");
        this.scheduledAt = Objects.requireNonNull(scheduledAt, "scheduledAt must not be null");
        this.targetTickEpochSec = targetTickEpochSec;
    }

    public UUID getMonitorRequestId() {
        return monitorRequestId;
    }

    public UUID getMonitorId() {
        return monitorId;
    }

    public void setMonitorId(UUID monitorId) {
        this.monitorId = Objects.requireNonNull(monitorId, "monitorId must not be null");
    }

    public long getVersion() {
        return version;
    }

    public void setVersion(long version) {
        this.version = version;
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

    public Instant getScheduleAnchorAt() {
        return scheduleAnchorAt;
    }

    public void setScheduleAnchorAt(Instant scheduleAnchorAt) {
        this.scheduleAnchorAt = Objects.requireNonNull(scheduleAnchorAt, "scheduleAnchorAt must not be null");
    }

    public Instant getScheduledAt() {
        return scheduledAt;
    }

    public void setScheduledAt(Instant scheduledAt) {
        this.scheduledAt = Objects.requireNonNull(scheduledAt, "scheduledAt must not be null");
    }

    public long getTargetTickEpochSec() {
        return targetTickEpochSec;
    }

    public void setTargetTickEpochSec(long targetTickEpochSec) {
        this.targetTickEpochSec = targetTickEpochSec;
    }

    public int getSlotIndex() {
        return slotIndex;
    }

    public void setSlotIndex(int slotIndex) {
        this.slotIndex = slotIndex;
    }

    public long getRemainingRotations() {
        return remainingRotations;
    }

    public void setRemainingRotations(long remainingRotations) {
        this.remainingRotations = remainingRotations;
    }

    public boolean isInFlight() {
        return inFlight;
    }

    public void setInFlight(boolean inFlight) {
        this.inFlight = inFlight;
    }

    public UUID getActiveExecutionId() {
        return activeExecutionId;
    }

    public void setActiveExecutionId(UUID activeExecutionId) {
        this.activeExecutionId = activeExecutionId;
    }

    public int getRetryAttempt() {
        return retryAttempt;
    }

    public void setRetryAttempt(int retryAttempt) {
        this.retryAttempt = retryAttempt;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof WheelEntry that)) {
            return false;
        }
        return monitorRequestId.equals(that.monitorRequestId);
    }

    @Override
    public int hashCode() {
        return monitorRequestId.hashCode();
    }
}
