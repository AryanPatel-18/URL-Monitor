package com.example.UrlMonitor.worker;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.List;
import java.util.Set;

/**
 * Configuration properties for Monitoring Workers (Phase 4: K-3..K-6, W-1..W-9).
 */
@ConfigurationProperties(prefix = "monitor.worker")
public class WorkerProperties {

    private int maxConcurrency = 50;
    private int maxPerHost = 10;
    private long stalenessThresholdSeconds = 60L;
    private long configCacheTtlSeconds = 20L;
    private int configCacheMaxEntries = 10_000;
    private int maxResponseBodyBytes = 1_048_576;
    private Set<Integer> allowedPorts = Set.of(80, 443);
    private String kafkaConsumerGroup = "monitoring-worker-group";
    private int retryMaxAttempts = 3;
    private List<Long> retryDelaysMs = List.of(5000L, 15000L, 30000L);
    private long sendTimeoutMs = 5000L;
    private long maxRequestTimeoutMs = 30_000L;
    private long batchTimeoutMs = 120_000L;

    public int getMaxConcurrency() {
        return maxConcurrency;
    }

    public void setMaxConcurrency(int maxConcurrency) {
        if (maxConcurrency < 1) {
            throw new IllegalArgumentException("maxConcurrency must be >= 1");
        }
        this.maxConcurrency = maxConcurrency;
    }

    public int getMaxPerHost() {
        return maxPerHost;
    }

    public void setMaxPerHost(int maxPerHost) {
        if (maxPerHost < 1) {
            throw new IllegalArgumentException("maxPerHost must be >= 1");
        }
        this.maxPerHost = maxPerHost;
    }

    public long getStalenessThresholdSeconds() {
        return stalenessThresholdSeconds;
    }

    public void setStalenessThresholdSeconds(long stalenessThresholdSeconds) {
        if (stalenessThresholdSeconds < 1L) {
            throw new IllegalArgumentException("stalenessThresholdSeconds must be >= 1");
        }
        this.stalenessThresholdSeconds = stalenessThresholdSeconds;
    }

    public long getConfigCacheTtlSeconds() {
        return configCacheTtlSeconds;
    }

    public void setConfigCacheTtlSeconds(long configCacheTtlSeconds) {
        if (configCacheTtlSeconds < 1L) {
            throw new IllegalArgumentException("configCacheTtlSeconds must be >= 1");
        }
        this.configCacheTtlSeconds = configCacheTtlSeconds;
    }

    public int getConfigCacheMaxEntries() {
        return configCacheMaxEntries;
    }

    public void setConfigCacheMaxEntries(int configCacheMaxEntries) {
        if (configCacheMaxEntries < 1) {
            throw new IllegalArgumentException("configCacheMaxEntries must be >= 1");
        }
        this.configCacheMaxEntries = configCacheMaxEntries;
    }

    public int getMaxResponseBodyBytes() {
        return maxResponseBodyBytes;
    }

    public void setMaxResponseBodyBytes(int maxResponseBodyBytes) {
        if (maxResponseBodyBytes < 1) {
            throw new IllegalArgumentException("maxResponseBodyBytes must be >= 1");
        }
        this.maxResponseBodyBytes = maxResponseBodyBytes;
    }

    public Set<Integer> getAllowedPorts() {
        return allowedPorts;
    }

    public void setAllowedPorts(Set<Integer> allowedPorts) {
        if (allowedPorts == null || allowedPorts.isEmpty()) {
            throw new IllegalArgumentException("allowedPorts must not be empty");
        }
        for (Integer port : allowedPorts) {
            if (port == null || port < 1 || port > 65535) {
                throw new IllegalArgumentException("Invalid port in allowedPorts: " + port);
            }
        }
        this.allowedPorts = Set.copyOf(allowedPorts);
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

    public long getSendTimeoutMs() {
        return sendTimeoutMs;
    }

    public void setSendTimeoutMs(long sendTimeoutMs) {
        if (sendTimeoutMs < 1L) {
            throw new IllegalArgumentException("sendTimeoutMs must be >= 1");
        }
        this.sendTimeoutMs = sendTimeoutMs;
    }

    public long getMaxRequestTimeoutMs() {
        return maxRequestTimeoutMs;
    }

    public void setMaxRequestTimeoutMs(long maxRequestTimeoutMs) {
        if (maxRequestTimeoutMs < 1L) {
            throw new IllegalArgumentException("maxRequestTimeoutMs must be >= 1");
        }
        this.maxRequestTimeoutMs = maxRequestTimeoutMs;
    }

    public long getBatchTimeoutMs() {
        return batchTimeoutMs;
    }

    public void setBatchTimeoutMs(long batchTimeoutMs) {
        if (batchTimeoutMs < 1L) {
            throw new IllegalArgumentException("batchTimeoutMs must be >= 1");
        }
        this.batchTimeoutMs = batchTimeoutMs;
    }
}
