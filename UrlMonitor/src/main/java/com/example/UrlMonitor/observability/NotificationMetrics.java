package com.example.UrlMonitor.observability;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

/**
 * Micrometer metrics for Notification Workers delivering incident alerts (Section 13.2).
 */
@Component
public class NotificationMetrics {

    private final Counter emailsSentCounter;
    private final Counter deliveryFailuresCounter;
    private final Counter retriesCounter;
    private final Counter deadLetterCounter;
    private final Counter skippedCounter;
    private final Counter retentionDeletedCounter;
    private final Timer deliveryLatencyTimer;

    public NotificationMetrics(MeterRegistry meterRegistry) {
        this.emailsSentCounter = Counter.builder("monitor.urls.notification.emails.sent")
                .description("Total incident/recovery emails successfully delivered")
                .register(meterRegistry);

        this.deliveryFailuresCounter = Counter.builder("monitor.urls.notification.delivery.failures")
                .description("Total notification delivery failures")
                .register(meterRegistry);

        this.retriesCounter = Counter.builder("monitor.urls.notification.retries")
                .description("Total notification delivery retry attempts")
                .register(meterRegistry);

        this.deadLetterCounter = Counter.builder("monitor.urls.notification.dead.letter")
                .description("Total notification events routed to dead-letter")
                .register(meterRegistry);

        this.skippedCounter = Counter.builder("monitor.urls.notification.skipped")
                .description("Total notifications skipped due to unverified user email or deleted entity")
                .register(meterRegistry);

        this.retentionDeletedCounter = Counter.builder("monitor.urls.notification.retention.deleted")
                .description("Total expired terminal notification_logs rows pruned by retention cleanup")
                .register(meterRegistry);

        this.deliveryLatencyTimer = Timer.builder("monitor.urls.notification.delivery.latency")
                .description("Notification delivery latency")
                .publishPercentileHistogram()
                .register(meterRegistry);
    }

    public void incrementEmailsSent() {
        emailsSentCounter.increment();
    }

    public void incrementDeliveryFailures() {
        deliveryFailuresCounter.increment();
    }

    public void incrementRetries() {
        retriesCounter.increment();
    }

    public void incrementDeadLetter() {
        deadLetterCounter.increment();
    }

    public void incrementSkipped() {
        skippedCounter.increment();
    }

    public void incrementRetentionDeleted(long count) {
        if (count > 0) {
            retentionDeletedCounter.increment(count);
        }
    }

    public void recordDeliveryLatency(Duration latency) {
        if (latency != null && !latency.isNegative()) {
            deliveryLatencyTimer.record(latency);
        }
    }

    public void recordDeliveryLatencyMs(long latencyMs) {
        deliveryLatencyTimer.record(Math.max(0L, latencyMs), TimeUnit.MILLISECONDS);
    }
}
