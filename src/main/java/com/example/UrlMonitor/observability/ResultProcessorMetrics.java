package com.example.UrlMonitor.observability;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Micrometer metrics for the Result Processor and Incident state engine (Section 13.2).
 */
@Component
public class ResultProcessorMetrics {

    private final AtomicLong processingBacklog = new AtomicLong(0);

    private final Timer processingLatencyTimer;
    private final Counter insertedResultsCounter;
    private final Counter duplicateResultsCounter;
    private final Counter incidentOpenedCounter;
    private final Counter incidentResolvedCounter;

    public ResultProcessorMetrics(MeterRegistry meterRegistry) {
        this.processingLatencyTimer = Timer.builder("monitor.urls.result.processing.latency")
                .description("End-to-end processing latency for check result batches/records")
                .publishPercentileHistogram()
                .register(meterRegistry);

        this.insertedResultsCounter = Counter.builder("monitor.urls.result.inserted")
                .description("Total check results persisted to PostgreSQL")
                .register(meterRegistry);

        this.duplicateResultsCounter = Counter.builder("monitor.urls.result.duplicates")
                .description("Total duplicate check results skipped via execution_id idempotency")
                .register(meterRegistry);

        this.incidentOpenedCounter = Counter.builder("monitor.urls.incident.transitions")
                .description("Incident lifecycle state transitions")
                .tag("transition", "open")
                .register(meterRegistry);

        this.incidentResolvedCounter = Counter.builder("monitor.urls.incident.transitions")
                .description("Incident lifecycle state transitions")
                .tag("transition", "resolve")
                .register(meterRegistry);

        Gauge.builder("monitor.urls.result.backlog", processingBacklog, AtomicLong::get)
                .description("Current buffered or pending result processing backlog")
                .register(meterRegistry);
    }

    public void recordProcessingLatency(Duration latency) {
        if (latency != null && !latency.isNegative()) {
            processingLatencyTimer.record(latency);
        }
    }

    public void recordProcessingLatencyMs(long latencyMs) {
        processingLatencyTimer.record(Math.max(0L, latencyMs), TimeUnit.MILLISECONDS);
    }

    public void incrementInserted() {
        insertedResultsCounter.increment();
    }

    public void incrementInserted(long count) {
        if (count > 0) {
            insertedResultsCounter.increment(count);
        }
    }

    public void incrementDuplicates() {
        duplicateResultsCounter.increment();
    }

    public void incrementIncidentOpened() {
        incidentOpenedCounter.increment();
    }

    public void incrementIncidentResolved() {
        incidentResolvedCounter.increment();
    }

    public void setBacklog(long backlogCount) {
        processingBacklog.set(Math.max(0L, backlogCount));
    }
}
