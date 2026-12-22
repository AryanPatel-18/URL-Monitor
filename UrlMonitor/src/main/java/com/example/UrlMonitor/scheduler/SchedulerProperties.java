package com.example.UrlMonitor.scheduler;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Configuration properties for the Single Scheduler (Phase 3: S-1, S-4, S-5).
 */
@ConfigurationProperties(prefix = "monitor.scheduler")
public class SchedulerProperties {

    private int wheelSize = 3600;
    private long tickIntervalMs = 1000L;
    private long catchupWindowSeconds = 30L;
    private boolean checkpointEnabled = true;
    private long sendTimeoutMs = 5000L;
    private String kafkaConsumerGroup = "scheduler-config-consumer";
    private long retryBaseBackoffMs = 1000L;
    private long retryMaxBackoffMs = 10000L;

    public int getWheelSize() {
        return wheelSize;
    }

    public void setWheelSize(int wheelSize) {
        if (wheelSize < 1) {
            throw new IllegalArgumentException("wheelSize must be >= 1");
        }
        this.wheelSize = wheelSize;
    }

    public long getTickIntervalMs() {
        return tickIntervalMs;
    }

    public void setTickIntervalMs(long tickIntervalMs) {
        if (tickIntervalMs < 1L) {
            throw new IllegalArgumentException("tickIntervalMs must be >= 1");
        }
        this.tickIntervalMs = tickIntervalMs;
    }

    public long getCatchupWindowSeconds() {
        return catchupWindowSeconds;
    }

    public void setCatchupWindowSeconds(long catchupWindowSeconds) {
        if (catchupWindowSeconds < 0L) {
            throw new IllegalArgumentException("catchupWindowSeconds must be >= 0");
        }
        this.catchupWindowSeconds = catchupWindowSeconds;
    }

    public boolean isCheckpointEnabled() {
        return checkpointEnabled;
    }

    public void setCheckpointEnabled(boolean checkpointEnabled) {
        this.checkpointEnabled = checkpointEnabled;
    }

    public long getSendTimeoutMs() {
        return sendTimeoutMs;
    }

    public void setSendTimeoutMs(long sendTimeoutMs) {
        if (sendTimeoutMs < 1L) {
            throw new IllegalArgumentException("sendTimeoutMs must be >= 1");
        }
        this.sendTimeoutMs = sendTimeoutMs;
    }

    public String getKafkaConsumerGroup() {
        return kafkaConsumerGroup;
    }

    public void setKafkaConsumerGroup(String kafkaConsumerGroup) {
        if (kafkaConsumerGroup == null || kafkaConsumerGroup.isBlank()) {
            throw new IllegalArgumentException("kafkaConsumerGroup must not be blank");
        }
        this.kafkaConsumerGroup = kafkaConsumerGroup.trim();
    }

    public long getRetryBaseBackoffMs() {
        return retryBaseBackoffMs;
    }

    public void setRetryBaseBackoffMs(long retryBaseBackoffMs) {
        if (retryBaseBackoffMs < 1L) {
            throw new IllegalArgumentException("retryBaseBackoffMs must be >= 1");
        }
        this.retryBaseBackoffMs = retryBaseBackoffMs;
    }

    public long getRetryMaxBackoffMs() {
        return retryMaxBackoffMs;
    }

    public void setRetryMaxBackoffMs(long retryMaxBackoffMs) {
        if (retryMaxBackoffMs < 1L) {
            throw new IllegalArgumentException("retryMaxBackoffMs must be >= 1");
        }
        this.retryMaxBackoffMs = retryMaxBackoffMs;
    }
}
