package com.example.UrlMonitor.observability;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Micrometer metrics for Monitoring Workers executing HTTP checks (Section 13.2).
 */
@Component
public class WorkerMetrics {

    private final AtomicInteger activeHttpConcurrency = new AtomicInteger(0);

    private final Timer requestDurationTimer;
    private final Counter timeoutCounter;
    private final Counter networkErrorCounter;
    private final Counter staleJobsDiscardedCounter;
    private final Map<String, Counter> httpStatusClassCounters;
    private final Map<String, Counter> resultsPublishedCounters;
    private final Map<String, Counter> retryCounters;
    private final Map<String, Counter> dlqCounters;
    private final Map<String, Counter> configCacheCounters;

    public WorkerMetrics(MeterRegistry meterRegistry) {
        Gauge.builder("monitor.urls.worker.active.concurrency", activeHttpConcurrency, AtomicInteger::get)
                .description("Current number of in-flight HTTP check executions on this worker")
                .register(meterRegistry);

        this.requestDurationTimer = Timer.builder("monitor.urls.worker.request.duration")
                .description("Duration of outbound HTTP check executions")
                .publishPercentileHistogram()
                .register(meterRegistry);

        this.timeoutCounter = Counter.builder("monitor.urls.worker.timeouts")
                .description("Total HTTP checks that failed due to timeout")
                .register(meterRegistry);

        this.networkErrorCounter = Counter.builder("monitor.urls.worker.network.errors")
                .description("Total HTTP checks that failed due to network, DNS, TLS, or SSRF errors")
                .register(meterRegistry);

        this.staleJobsDiscardedCounter = Counter.builder("monitor.urls.worker.stale.jobs.discarded")
                .description("Total due jobs discarded by workers due to staleness threshold")
                .register(meterRegistry);

        this.httpStatusClassCounters = Map.of(
                "1xx", statusClassCounter(meterRegistry, "1xx"),
                "2xx", statusClassCounter(meterRegistry, "2xx"),
                "3xx", statusClassCounter(meterRegistry, "3xx"),
                "4xx", statusClassCounter(meterRegistry, "4xx"),
                "5xx", statusClassCounter(meterRegistry, "5xx"),
                "other", statusClassCounter(meterRegistry, "other")
        );

        this.resultsPublishedCounters = Map.of(
                "success", taggedCounter(meterRegistry, "monitor.urls.worker.results.published",
                        "Worker check result Kafka publish outcomes", "outcome", "success"),
                "failure", taggedCounter(meterRegistry, "monitor.urls.worker.results.published",
                        "Worker check result Kafka publish outcomes", "outcome", "failure")
        );

        this.retryCounters = Map.of(
                "enqueued", taggedCounter(meterRegistry, "monitor.urls.worker.retries",
                        "Worker non-blocking retry topic outcomes", "outcome", "enqueued"),
                "exhausted", taggedCounter(meterRegistry, "monitor.urls.worker.retries",
                        "Worker non-blocking retry topic outcomes", "outcome", "exhausted")
        );

        this.dlqCounters = Map.of(
                "malformed", taggedCounter(meterRegistry, "monitor.urls.worker.dlq",
                        "Worker messages routed to checks.due.dlq by reason", "reason", "malformed"),
                "retry_exhausted", taggedCounter(meterRegistry, "monitor.urls.worker.dlq",
                        "Worker messages routed to checks.due.dlq by reason", "reason", "retry_exhausted"),
                "decrypt_error", taggedCounter(meterRegistry, "monitor.urls.worker.dlq",
                        "Worker messages routed to checks.due.dlq by reason", "reason", "decrypt_error"),
                "other", taggedCounter(meterRegistry, "monitor.urls.worker.dlq",
                        "Worker messages routed to checks.due.dlq by reason", "reason", "other")
        );

        this.configCacheCounters = Map.of(
                "hit", taggedCounter(meterRegistry, "monitor.urls.worker.config.cache",
                        "Worker in-memory monitor request config cache outcomes", "outcome", "hit"),
                "miss", taggedCounter(meterRegistry, "monitor.urls.worker.config.cache",
                        "Worker in-memory monitor request config cache outcomes", "outcome", "miss"),
                "invalidated", taggedCounter(meterRegistry, "monitor.urls.worker.config.cache",
                        "Worker in-memory monitor request config cache outcomes", "outcome", "invalidated")
        );
    }

    private static Counter statusClassCounter(MeterRegistry registry, String statusClass) {
        return taggedCounter(registry, "monitor.urls.worker.http.responses",
                "HTTP response count bucketed by status class", "status_class", statusClass);
    }

    private static Counter taggedCounter(MeterRegistry registry, String name, String description,
                                         String tagKey, String tagValue) {
        return Counter.builder(name)
                .description(description)
                .tag(tagKey, tagValue)
                .register(registry);
    }

    public void incrementActiveConcurrency() {
        activeHttpConcurrency.incrementAndGet();
    }

    public void decrementActiveConcurrency() {
        activeHttpConcurrency.updateAndGet(current -> Math.max(0, current - 1));
    }

    public void setActiveConcurrency(int active) {
        activeHttpConcurrency.set(Math.max(0, active));
    }

    public void recordRequestDuration(Duration duration) {
        if (duration != null && !duration.isNegative()) {
            requestDurationTimer.record(duration);
        }
    }

    public void recordRequestDurationMs(long durationMs) {
        requestDurationTimer.record(Math.max(0L, durationMs), TimeUnit.MILLISECONDS);
    }

    public void incrementTimeouts() {
        timeoutCounter.increment();
    }

    public void incrementNetworkErrors() {
        networkErrorCounter.increment();
    }

    public void recordHttpStatus(int statusCode) {
        String statusClass = classifyStatus(statusCode);
        httpStatusClassCounters.get(statusClass).increment();
    }

    public void incrementStaleJobsDiscarded() {
        staleJobsDiscardedCounter.increment();
    }

    public void incrementResultsPublishedSuccess() {
        resultsPublishedCounters.get("success").increment();
    }

    public void incrementResultsPublishedFailure() {
        resultsPublishedCounters.get("failure").increment();
    }

    public void incrementRetryEnqueued() {
        retryCounters.get("enqueued").increment();
    }

    public void incrementRetryExhausted() {
        retryCounters.get("exhausted").increment();
    }

    public void incrementDlq(String reason) {
        Counter counter = reason != null ? dlqCounters.get(reason) : null;
        if (counter == null) {
            counter = dlqCounters.get("other");
        }
        counter.increment();
    }

    public void incrementConfigCacheHit() {
        configCacheCounters.get("hit").increment();
    }

    public void incrementConfigCacheMiss() {
        configCacheCounters.get("miss").increment();
    }

    public void incrementConfigCacheInvalidated() {
        configCacheCounters.get("invalidated").increment();
    }

    private static String classifyStatus(int statusCode) {
        if (statusCode >= 100 && statusCode < 200) {
            return "1xx";
        }
        if (statusCode >= 200 && statusCode < 300) {
            return "2xx";
        }
        if (statusCode >= 300 && statusCode < 400) {
            return "3xx";
        }
        if (statusCode >= 400 && statusCode < 500) {
            return "4xx";
        }
        if (statusCode >= 500 && statusCode < 600) {
            return "5xx";
        }
        return "other";
    }
}
