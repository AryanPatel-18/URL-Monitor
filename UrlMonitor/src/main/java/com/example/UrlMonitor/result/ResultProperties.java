package com.example.UrlMonitor.result;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * Configuration properties for the Result Processor & Incident engine (Phase 5: R-1..R-7).
 */
@Validated
@ConfigurationProperties(prefix = "monitor.result")
public class ResultProperties {

    @NotBlank
    private String kafkaConsumerGroup = "result-processor-group";

    @Min(1)
    private int batchSize = 100;

    @Min(0)
    private int fetchMaxWaitMs = 300;

    @Min(1)
    private int concurrency = 3;

    @Min(1)
    private int retentionDays = 14;

    @Min(1)
    private long retentionCleanupIntervalMs = 3_600_000L;

    @Min(1)
    private int retentionDeleteBatchSize = 1000;

    @Min(1)
    private long sendTimeoutMs = 5000L;

    @Min(1)
    private long outboxSweepIntervalMs = 5000L;

    @Min(1)
    private int outboxRetentionDays = 7;

    @Min(1000)
    private int maxPollIntervalMs = 600_000;

    public String getKafkaConsumerGroup() {
        return kafkaConsumerGroup;
    }

    public void setKafkaConsumerGroup(String kafkaConsumerGroup) {
        if (kafkaConsumerGroup == null || kafkaConsumerGroup.isBlank()) {
            throw new IllegalArgumentException("kafkaConsumerGroup must not be blank");
        }
        this.kafkaConsumerGroup = kafkaConsumerGroup.trim();
    }

    public int getBatchSize() {
        return batchSize;
    }

    public void setBatchSize(int batchSize) {
        if (batchSize < 1) {
            throw new IllegalArgumentException("batchSize must be >= 1");
        }
        this.batchSize = batchSize;
    }

    public int getFetchMaxWaitMs() {
        return fetchMaxWaitMs;
    }

    public void setFetchMaxWaitMs(int fetchMaxWaitMs) {
        if (fetchMaxWaitMs < 0) {
            throw new IllegalArgumentException("fetchMaxWaitMs must be >= 0");
        }
        this.fetchMaxWaitMs = fetchMaxWaitMs;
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

    public int getRetentionDeleteBatchSize() {
        return retentionDeleteBatchSize;
    }

    public void setRetentionDeleteBatchSize(int retentionDeleteBatchSize) {
        if (retentionDeleteBatchSize < 1) {
            throw new IllegalArgumentException("retentionDeleteBatchSize must be >= 1");
        }
        this.retentionDeleteBatchSize = retentionDeleteBatchSize;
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

    public long getOutboxSweepIntervalMs() {
        return outboxSweepIntervalMs;
    }

    public void setOutboxSweepIntervalMs(long outboxSweepIntervalMs) {
        if (outboxSweepIntervalMs < 1L) {
            throw new IllegalArgumentException("outboxSweepIntervalMs must be >= 1");
        }
        this.outboxSweepIntervalMs = outboxSweepIntervalMs;
    }

    public int getOutboxRetentionDays() {
        return outboxRetentionDays;
    }

    public void setOutboxRetentionDays(int outboxRetentionDays) {
        if (outboxRetentionDays < 1) {
            throw new IllegalArgumentException("outboxRetentionDays must be >= 1");
        }
        this.outboxRetentionDays = outboxRetentionDays;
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
}
