package com.example.UrlMonitor.monitor;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * Configuration properties for monitor endpoint caps and on-demand bulk {@code test-all} execution
 * (Phase 5.1: A3, M-1, MON-04).
 */
@Validated
@ConfigurationProperties(prefix = "monitor")
public class MonitorProperties {

    @Min(1)
    private int maxRequestsPerMonitor = 20;

    @Valid
    private TestAll testAll = new TestAll();

    public int getMaxRequestsPerMonitor() {
        return maxRequestsPerMonitor;
    }

    public void setMaxRequestsPerMonitor(int maxRequestsPerMonitor) {
        if (maxRequestsPerMonitor < 1) {
            throw new IllegalArgumentException("maxRequestsPerMonitor must be >= 1");
        }
        this.maxRequestsPerMonitor = maxRequestsPerMonitor;
    }

    public TestAll getTestAll() {
        return testAll;
    }

    public void setTestAll(TestAll testAll) {
        this.testAll = testAll == null ? new TestAll() : testAll;
    }

    public static class TestAll {

        @Min(1)
        private int maxConcurrency = 50;

        @Min(1)
        private int maxPerHost = 10;

        @Min(1)
        private long overallTimeoutMs = 65_000L;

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

        public long getOverallTimeoutMs() {
            return overallTimeoutMs;
        }

        public void setOverallTimeoutMs(long overallTimeoutMs) {
            if (overallTimeoutMs < 1L) {
                throw new IllegalArgumentException("overallTimeoutMs must be >= 1");
            }
            this.overallTimeoutMs = overallTimeoutMs;
        }
    }
}
