package com.example.UrlMonitor.worker;

import com.example.UrlMonitor.messaging.CheckDueEvent;
import com.example.UrlMonitor.messaging.KafkaTopics;
import com.example.UrlMonitor.observability.WorkerMetrics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Delayed retry consumer for {@link KafkaTopics#CHECKS_DUE_RETRY} (K-5, K-6).
 *
 * <p>Checks staleness before sleeping so expired jobs are discarded immediately without blocking
 * the retry partition, enforces a bounded remaining delay, and routes exhausted attempts to
 * {@link KafkaTopics#CHECKS_DUE_DLQ}.
 */
@Component
@Profile("!test")
public class CheckDueRetryConsumer {

    public static final String LISTENER_ID = "workerChecksDueRetryListener";

    private static final Logger log = LoggerFactory.getLogger(CheckDueRetryConsumer.class);

    @FunctionalInterface
    public interface Sleeper {
        void sleep(long millis) throws InterruptedException;
    }

    private final WorkerCheckProcessor processor;
    private final CheckResultProducer checkResultProducer;
    private final WorkerProperties properties;
    private final WorkerMetrics metrics;
    private final Clock clock;
    private final Sleeper sleeper;

    @Autowired
    public CheckDueRetryConsumer(
            WorkerConfigCache configCache,
            HttpCheckExecutor httpCheckExecutor,
            CheckResultProducer checkResultProducer,
            WorkerProperties properties,
            ObjectMapper objectMapper,
            ObjectProvider<WorkerMetrics> metricsProvider) {
        this(
                configCache,
                httpCheckExecutor,
                checkResultProducer,
                properties,
                objectMapper,
                metricsProvider.getIfAvailable(),
                Clock.systemUTC(),
                Thread::sleep
        );
    }

    public CheckDueRetryConsumer(
            WorkerConfigCache configCache,
            HttpCheckExecutor httpCheckExecutor,
            CheckResultProducer checkResultProducer,
            WorkerProperties properties,
            ObjectMapper objectMapper,
            WorkerMetrics metrics,
            Clock clock,
            Sleeper sleeper) {
        this.processor = new WorkerCheckProcessor(
                configCache,
                httpCheckExecutor,
                checkResultProducer,
                properties,
                objectMapper,
                metrics,
                clock
        );
        this.checkResultProducer = Objects.requireNonNull(checkResultProducer, "checkResultProducer must not be null");
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
        this.metrics = metrics;
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
        this.sleeper = Objects.requireNonNull(sleeper, "sleeper must not be null");
    }

    @KafkaListener(
            id = LISTENER_ID,
            topics = KafkaTopics.CHECKS_DUE_RETRY,
            groupId = "${monitor.worker.kafka-consumer-group:monitoring-worker-group}-retry",
            containerFactory = "workerRetryKafkaListenerContainerFactory"
    )
    public void onRetryMessage(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        if (record == null) {
            if (acknowledgment != null) {
                acknowledgment.acknowledge();
            }
            return;
        }

        int attempt = Math.max(1, parseIntHeader(record, CheckResultProducer.HEADER_RETRY_ATTEMPT, 1));
        long notBeforeMs = parseLongHeader(record, CheckResultProducer.HEADER_RETRY_NOT_BEFORE_MS, 0L);

        Optional<CheckDueEvent> parsed = processor.parseCheckDueEvent(record.value());
        if (parsed.isEmpty()) {
            try {
                checkResultProducer.publishDlq(
                        record.value(),
                        record.key(),
                        "malformed",
                        record.topic(),
                        record.partition(),
                        record.offset(),
                        attempt,
                        "Malformed CheckDueEvent JSON payload in retry topic"
                ).get(properties.getSendTimeoutMs(), TimeUnit.MILLISECONDS);
                if (acknowledgment != null) {
                    acknowledgment.acknowledge();
                }
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            } catch (Exception ex) {
                throw new IllegalStateException("Failed to route malformed retry record to DLQ", ex);
            }
            return;
        }

        CheckDueEvent event = parsed.get();
        if (processor.isCoarselyStale(event)) {
            if (metrics != null) {
                metrics.incrementStaleJobsDiscarded();
            }
            if (acknowledgment != null) {
                acknowledgment.acknowledge();
            }
            return;
        }

        long maxAllowedDelayMs = properties.getRetryDelaysMs().stream()
                .mapToLong(Long::longValue)
                .max()
                .orElse(30_000L);
        long remainingMs = Math.min(Math.max(0L, notBeforeMs - clock.millis()), maxAllowedDelayMs);
        if (remainingMs > 0L) {
            try {
                sleeper.sleep(remainingMs);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                log.warn("Interrupted during retry backoff sleep for executionId={}; leaving offset uncommitted",
                        event.executionId());
                return;
            }
        }

        if (processor.isCoarselyStale(event)) {
            if (metrics != null) {
                metrics.incrementStaleJobsDiscarded();
            }
            if (acknowledgment != null) {
                acknowledgment.acknowledge();
            }
            return;
        }

        CompletableFuture<Void> future = processor.processRecord(record, attempt);
        try {
            future.get(properties.getBatchTimeoutMs(), TimeUnit.MILLISECONDS);
            if (acknowledgment != null) {
                acknowledgment.acknowledge();
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            future.cancel(true);
            log.warn("Interrupted while processing retry executionId={}; leaving offset uncommitted",
                    event.executionId());
        } catch (TimeoutException ex) {
            future.cancel(true);
            throw new IllegalStateException(
                    "Timed out processing retry executionId=" + event.executionId()
                            + " after " + properties.getBatchTimeoutMs() + " ms",
                    ex
            );
        } catch (ExecutionException ex) {
            Throwable cause = ex.getCause() != null ? ex.getCause() : ex;
            throw new IllegalStateException(
                    "Failed to process retry executionId=" + event.executionId(), cause);
        }
    }

    private static int parseIntHeader(ConsumerRecord<String, String> record, String headerName, int defaultValue) {
        Header header = record.headers().lastHeader(headerName);
        if (header == null || header.value() == null) {
            return defaultValue;
        }
        try {
            return Integer.parseInt(new String(header.value(), StandardCharsets.UTF_8).trim());
        } catch (NumberFormatException ex) {
            return defaultValue;
        }
    }

    private static long parseLongHeader(ConsumerRecord<String, String> record, String headerName, long defaultValue) {
        Header header = record.headers().lastHeader(headerName);
        if (header == null || header.value() == null) {
            return defaultValue;
        }
        try {
            return Long.parseLong(new String(header.value(), StandardCharsets.UTF_8).trim());
        } catch (NumberFormatException ex) {
            return defaultValue;
        }
    }
}
