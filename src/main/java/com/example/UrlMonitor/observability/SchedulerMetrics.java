package com.example.UrlMonitor.observability;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Micrometer metrics for the Single Scheduler, timing wheel, configuration event consumer,
 * and Transactional Outbox publisher (Section 13.2).
 */
@Component
public class SchedulerMetrics {

    private final AtomicLong tickLagMs = new AtomicLong(0);
    private final AtomicLong timingWheelEntries = new AtomicLong(0);
    private final AtomicLong configEventLagMs = new AtomicLong(0);
    private final AtomicLong outboxBacklog = new AtomicLong(0);
    private final AtomicLong inFlightDispatches = new AtomicLong(0);

    private final Timer tickLagTimer;
    private final Timer tickDurationTimer;
    private final Counter dueJobsCounter;
    private final Timer schedulingDelayTimer;
    private final Timer kafkaPublishSuccessTimer;
    private final Timer kafkaPublishFailureTimer;
    private final Counter dispatchRetryCounter;
    private final Counter dispatchExpiredCounter;
    private final Timer configEventProcessingLagTimer;
    private final Map<String, Counter> configEventCounters;
    private final Timer startupRecoveryDurationTimer;
    private final Counter missedExecutionsRecoveredCounter;
    private final Counter missedExecutionsSkippedCounter;
    private final Counter outboxPublishSuccessCounter;
    private final Counter outboxPublishFailureCounter;
    private final Counter outboxPublishRetryCounter;

    public SchedulerMetrics(MeterRegistry meterRegistry) {
        Gauge.builder("monitor.urls.scheduler.tick.lag.ms", tickLagMs, AtomicLong::get)
                .description("Latest scheduler timing-wheel tick lag in milliseconds")
                .register(meterRegistry);

        this.tickLagTimer = Timer.builder("monitor.urls.scheduler.tick.lag")
                .description("Distribution of scheduler timing-wheel tick lag")
                .publishPercentileHistogram()
                .register(meterRegistry);

        this.tickDurationTimer = Timer.builder("monitor.urls.scheduler.tick.duration")
                .description("Total execution duration of each scheduler timing-wheel tick")
                .publishPercentileHistogram()
                .register(meterRegistry);

        this.dueJobsCounter = Counter.builder("monitor.urls.scheduler.due.jobs")
                .description("Total number of due monitoring jobs dispatched by the scheduler")
                .register(meterRegistry);

        this.schedulingDelayTimer = Timer.builder("monitor.urls.scheduler.scheduling.delay")
                .description("Delay between scheduled execution time and actual dispatch time")
                .publishPercentileHistogram()
                .register(meterRegistry);

        Gauge.builder("monitor.urls.scheduler.timing.wheel.entries", timingWheelEntries, AtomicLong::get)
                .description("Current number of scheduled entries in the in-memory circular timing wheel")
                .register(meterRegistry);

        Gauge.builder("monitor.urls.scheduler.in.flight.dispatches", inFlightDispatches, AtomicLong::get)
                .description("Current number of in-flight check dispatches awaiting Kafka broker ack")
                .register(meterRegistry);

        this.kafkaPublishSuccessTimer = Timer.builder("monitor.urls.scheduler.kafka.publish.latency")
                .description("Latency of Kafka checks.due publish calls")
                .tag("outcome", "success")
                .publishPercentileHistogram()
                .register(meterRegistry);

        this.kafkaPublishFailureTimer = Timer.builder("monitor.urls.scheduler.kafka.publish.latency")
                .description("Latency of Kafka checks.due publish calls")
                .tag("outcome", "failure")
                .publishPercentileHistogram()
                .register(meterRegistry);

        this.dispatchRetryCounter = Counter.builder("monitor.urls.scheduler.dispatch.retries")
                .description("Scheduler check dispatch retry and expiry counts")
                .tag("reason", "retry")
                .register(meterRegistry);

        this.dispatchExpiredCounter = Counter.builder("monitor.urls.scheduler.dispatch.retries")
                .description("Scheduler check dispatch retry and expiry counts")
                .tag("reason", "expired")
                .register(meterRegistry);

        Gauge.builder("monitor.urls.scheduler.config.event.lag.ms", configEventLagMs, AtomicLong::get)
                .description("Latest configuration event processing lag in milliseconds")
                .register(meterRegistry);

        this.configEventProcessingLagTimer = Timer.builder("monitor.urls.scheduler.config.event.processing.lag")
                .description("Distribution of configuration event processing lag from occurredAt to apply")
                .publishPercentileHistogram()
                .register(meterRegistry);

        this.configEventCounters = Map.of(
                "applied", configEventCounter(meterRegistry, "applied"),
                "ignored_duplicate", configEventCounter(meterRegistry, "ignored_duplicate"),
                "ignored_stale", configEventCounter(meterRegistry, "ignored_stale"),
                "malformed", configEventCounter(meterRegistry, "malformed")
        );

        this.startupRecoveryDurationTimer = Timer.builder("monitor.urls.scheduler.startup.recovery.duration")
                .description("Duration of scheduler startup DB snapshot and recovery initialization")
                .register(meterRegistry);

        this.missedExecutionsRecoveredCounter = Counter.builder("monitor.urls.scheduler.missed.executions")
                .description("Missed executions handled on scheduler startup recovery")
                .tag("action", "recovered")
                .register(meterRegistry);

        this.missedExecutionsSkippedCounter = Counter.builder("monitor.urls.scheduler.missed.executions")
                .description("Missed executions handled on scheduler startup recovery")
                .tag("action", "skipped")
                .register(meterRegistry);

        Gauge.builder("monitor.urls.outbox.backlog", outboxBacklog, AtomicLong::get)
                .description("Current number of PENDING events in outbox_events")
                .register(meterRegistry);

        this.outboxPublishSuccessCounter = Counter.builder("monitor.urls.outbox.publish")
                .description("Outbox event publish outcomes")
                .tag("outcome", "success")
                .register(meterRegistry);

        this.outboxPublishFailureCounter = Counter.builder("monitor.urls.outbox.publish")
                .description("Outbox event publish outcomes")
                .tag("outcome", "failure")
                .register(meterRegistry);

        this.outboxPublishRetryCounter = Counter.builder("monitor.urls.outbox.publish")
                .description("Outbox event publish outcomes")
                .tag("outcome", "retry")
                .register(meterRegistry);
    }

    private static Counter configEventCounter(MeterRegistry registry, String outcome) {
        return Counter.builder("monitor.urls.scheduler.config.events")
                .description("Scheduler configuration event processing outcomes")
                .tag("outcome", outcome)
                .register(registry);
    }

    public void recordTickLag(Duration lag) {
        if (lag != null && !lag.isNegative()) {
            tickLagMs.set(lag.toMillis());
            tickLagTimer.record(lag);
        }
    }

    public void recordTickLagMs(long lagMs) {
        long bounded = Math.max(0L, lagMs);
        tickLagMs.set(bounded);
        tickLagTimer.record(bounded, TimeUnit.MILLISECONDS);
    }

    public void recordTickDuration(Duration duration) {
        if (duration != null && !duration.isNegative()) {
            tickDurationTimer.record(duration);
        }
    }

    public void recordTickDurationMs(long durationMs) {
        tickDurationTimer.record(Math.max(0L, durationMs), TimeUnit.MILLISECONDS);
    }

    public void incrementDueJobs() {
        dueJobsCounter.increment();
    }

    public void incrementDueJobs(long count) {
        if (count > 0) {
            dueJobsCounter.increment(count);
        }
    }

    public void recordSchedulingDelay(Duration delay) {
        if (delay != null && !delay.isNegative()) {
            schedulingDelayTimer.record(delay);
        }
    }

    public void recordSchedulingDelayMs(long delayMs) {
        schedulingDelayTimer.record(Math.max(0L, delayMs), TimeUnit.MILLISECONDS);
    }

    public void setTimingWheelEntries(long count) {
        timingWheelEntries.set(Math.max(0L, count));
    }

    public void setInFlightDispatches(long count) {
        inFlightDispatches.set(Math.max(0L, count));
    }

    public void recordKafkaPublishLatency(Duration latency, boolean success) {
        if (latency != null && !latency.isNegative()) {
            (success ? kafkaPublishSuccessTimer : kafkaPublishFailureTimer).record(latency);
        }
    }

    public void incrementDispatchRetry() {
        dispatchRetryCounter.increment();
    }

    public void incrementDispatchExpired() {
        dispatchExpiredCounter.increment();
    }

    public void recordConfigEventLag(Duration lag) {
        if (lag != null && !lag.isNegative()) {
            configEventLagMs.set(lag.toMillis());
            configEventProcessingLagTimer.record(lag);
        }
    }

    public void recordConfigEventLagMs(long lagMs) {
        long bounded = Math.max(0L, lagMs);
        configEventLagMs.set(bounded);
        configEventProcessingLagTimer.record(bounded, TimeUnit.MILLISECONDS);
    }

    public void incrementConfigEvent(String outcome) {
        Counter counter = outcome != null ? configEventCounters.get(outcome) : null;
        if (counter != null) {
            counter.increment();
        }
    }

    public void recordStartupRecoveryDuration(Duration duration) {
        if (duration != null && !duration.isNegative()) {
            startupRecoveryDurationTimer.record(duration);
        }
    }

    public void incrementMissedExecutionsRecovered(long count) {
        if (count > 0) {
            missedExecutionsRecoveredCounter.increment(count);
        }
    }

    public void incrementMissedExecutionsSkipped(long count) {
        if (count > 0) {
            missedExecutionsSkippedCounter.increment(count);
        }
    }

    public void setOutboxBacklog(long pendingCount) {
        outboxBacklog.set(Math.max(0L, pendingCount));
    }

    public void incrementOutboxPublishSuccess() {
        outboxPublishSuccessCounter.increment();
    }

    public void incrementOutboxPublishFailure() {
        outboxPublishFailureCounter.increment();
    }

    public void incrementOutboxPublishRetry() {
        outboxPublishRetryCounter.increment();
    }
}
