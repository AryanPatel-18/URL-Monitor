package com.example.UrlMonitor.scheduler;

import com.example.UrlMonitor.messaging.CheckDueEvent;
import com.example.UrlMonitor.messaging.KafkaTopics;
import com.example.UrlMonitor.observability.SchedulerMetrics;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;

/**
 * Publishes thin {@link CheckDueEvent} jobs to {@link KafkaTopics#CHECKS_DUE} keyed by
 * {@code monitor_request_id} (S-6, K-7) and records Kafka publish latency metrics.
 */
@Component
@Profile("!test")
public class CheckDueProducer {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final SchedulerMetrics schedulerMetrics;

    @Autowired
    public CheckDueProducer(
            @Qualifier("schedulerKafkaTemplate") KafkaTemplate<String, String> kafkaTemplate,
            ObjectMapper objectMapper,
            ObjectProvider<SchedulerMetrics> schedulerMetricsProvider) {
        this(kafkaTemplate, objectMapper, schedulerMetricsProvider.getIfAvailable());
    }

    public CheckDueProducer(
            KafkaTemplate<String, String> kafkaTemplate,
            ObjectMapper objectMapper) {
        this(kafkaTemplate, objectMapper, (SchedulerMetrics) null);
    }

    public CheckDueProducer(
            KafkaTemplate<String, String> kafkaTemplate,
            ObjectMapper objectMapper,
            SchedulerMetrics schedulerMetrics) {
        this.kafkaTemplate = Objects.requireNonNull(kafkaTemplate, "kafkaTemplate must not be null");
        this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper must not be null");
        this.schedulerMetrics = schedulerMetrics;
    }

    public CompletableFuture<SendResult<String, String>> publish(CheckDueEvent event) {
        Objects.requireNonNull(event, "event must not be null");
        long startNanos = System.nanoTime();
        String key = event.monitorRequestId().toString();
        final String payload;
        try {
            payload = objectMapper.writeValueAsString(event);
        } catch (Exception ex) {
            recordLatency(startNanos, false);
            return CompletableFuture.failedFuture(ex);
        }

        try {
            CompletableFuture<SendResult<String, String>> future =
                    kafkaTemplate.send(KafkaTopics.CHECKS_DUE, key, payload);
            return future.whenComplete((result, ex) -> recordLatency(startNanos, ex == null));
        } catch (Exception ex) {
            recordLatency(startNanos, false);
            return CompletableFuture.failedFuture(ex);
        }
    }

    private void recordLatency(long startNanos, boolean success) {
        if (schedulerMetrics != null) {
            schedulerMetrics.recordKafkaPublishLatency(
                    Duration.ofNanos(Math.max(0L, System.nanoTime() - startNanos)),
                    success
            );
        }
    }
}
