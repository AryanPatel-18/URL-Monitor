package com.example.UrlMonitor.notification;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.util.List;

/**
 * Configuration properties for Notification Workers (Phase 6: N-1..N-7).
 */
@Validated
@ConfigurationProperties(prefix = "monitor.notification")
public class NotificationProperties {

    @NotBlank
    private String kafkaConsumerGroup = "notification-worker-group";

    @Min(1)
    private int concurrency = 3;

    @Min(1)
    private int maxPollRecords = 10;

    @Min(1)
    private int retryMaxPollRecords = 1;

    @Min(1000)
    private int maxPollIntervalMs = 600_000;

    @Min(0)
    private int retryMaxAttempts = 3;

    @NotEmpty
    private List<Long> retryDelaysMs = List.of(10_000L, 30_000L, 90_000L);

    @Min(1)
    private long claimLeaseSeconds = 45L;

    @Min(1)
    private long sendTimeoutMs = 5000L;

    private String from = "";

    @Min(1)
    private int retentionDays = 90;

    @Min(1)
    private long retentionCleanupIntervalMs = 3_600_000L;

    @Min(0)
    private long retentionInitialDelayMs = 60_000L;

    @Min(1)
    private int retentionDeleteBatchSize = 1000;

    public String getKafkaConsumerGroup() {
        return kafkaConsumerGroup;
    }

    public void setKafkaConsumerGroup(String kafkaConsumerGroup) {
        if (kafkaConsumerGroup == null || kafkaConsumerGroup.isBlank()) {
            throw new IllegalArgumentException("kafkaConsumerGroup must not be blank");
        }
        this.kafkaConsumerGroup = kafkaConsumerGroup.trim();
    }

    public int getConcurrency() {
        return concurrency;
    }

    public void setConcurrency(int concurrency) {
        if (concurrency < 1) {
            throw new IllegalArgumentException("concurrency must be >= 1");
        }
        this.concurrency = concurrency;
    }

    public int getMaxPollRecords() {
        return maxPollRecords;
    }

    public void setMaxPollRecords(int maxPollRecords) {
        if (maxPollRecords < 1) {
            throw new IllegalArgumentException("maxPollRecords must be >= 1");
        }
        this.maxPollRecords = maxPollRecords;
    }

    public int getRetryMaxPollRecords() {
        return retryMaxPollRecords;
    }

    public void setRetryMaxPollRecords(int retryMaxPollRecords) {
        if (retryMaxPollRecords < 1) {
            throw new IllegalArgumentException("retryMaxPollRecords must be >= 1");
        }
        this.retryMaxPollRecords = retryMaxPollRecords;
    }

    public int getMaxPollIntervalMs() {
        return maxPollIntervalMs;
    }

    public void setMaxPollIntervalMs(int maxPollIntervalMs) {
        if (maxPollIntervalMs < 1000) {
            throw new IllegalArgumentException("maxPollIntervalMs must be >= 1000");
        }
        this.maxPollIntervalMs = maxPollIntervalMs;
    }

    public int getRetryMaxAttempts() {
        return retryMaxAttempts;
    }

    public void setRetryMaxAttempts(int retryMaxAttempts) {
        if (retryMaxAttempts < 0) {
            throw new IllegalArgumentException("retryMaxAttempts must be >= 0");
        }
        this.retryMaxAttempts = retryMaxAttempts;
    }

    public List<Long> getRetryDelaysMs() {
        return retryDelaysMs;
    }

    public void setRetryDelaysMs(List<Long> retryDelaysMs) {
        if (retryDelaysMs == null || retryDelaysMs.isEmpty()) {
            throw new IllegalArgumentException("retryDelaysMs must not be empty");
        }
        for (Long delay : retryDelaysMs) {
            if (delay == null || delay < 0L) {
                throw new IllegalArgumentException("retryDelaysMs entries must be >= 0");
            }
        }
        this.retryDelaysMs = List.copyOf(retryDelaysMs);
    }

    public long getClaimLeaseSeconds() {
        return claimLeaseSeconds;
    }

    public void setClaimLeaseSeconds(long claimLeaseSeconds) {
        if (claimLeaseSeconds < 1L) {
            throw new IllegalArgumentException("claimLeaseSeconds must be >= 1");
        }
        this.claimLeaseSeconds = claimLeaseSeconds;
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

    public String getFrom() {
        return from;
    }

    public void setFrom(String from) {
        this.from = from == null ? "" : from.trim();
    }

    public int getRetentionDays() {
        return retentionDays;
    }

    public void setRetentionDays(int retentionDays) {
        if (retentionDays < 1) {
            throw new IllegalArgumentException("retentionDays must be >= 1");
        }
        this.retentionDays = retentionDays;
    }

    public long getRetentionCleanupIntervalMs() {
        return retentionCleanupIntervalMs;
    }

    public void setRetentionCleanupIntervalMs(long retentionCleanupIntervalMs) {
        if (retentionCleanupIntervalMs < 1L) {
            throw new IllegalArgumentException("retentionCleanupIntervalMs must be >= 1");
        }
        this.retentionCleanupIntervalMs = retentionCleanupIntervalMs;
    }

    public long getRetentionInitialDelayMs() {
        return retentionInitialDelayMs;
    }

    public void setRetentionInitialDelayMs(long retentionInitialDelayMs) {
        if (retentionInitialDelayMs < 0L) {
            throw new IllegalArgumentException("retentionInitialDelayMs must be >= 0");
        }
        this.retentionInitialDelayMs = retentionInitialDelayMs;
    }

    public int getRetentionDeleteBatchSize() {
        return retentionDeleteBatchSize;
    }

    public void setRetentionDeleteBatchSize(int retentionDeleteBatchSize) {
        if (retentionDeleteBatchSize < 1) {
            throw new IllegalArgumentException("retentionDeleteBatchSize must be >= 1");
        }
        this.retentionDeleteBatchSize = retentionDeleteBatchSize;
    }
}
