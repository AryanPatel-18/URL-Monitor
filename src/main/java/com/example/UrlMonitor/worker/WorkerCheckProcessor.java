package com.example.UrlMonitor.worker;

import com.example.UrlMonitor.messaging.CheckDueEvent;
import com.example.UrlMonitor.messaging.CheckResultEvent;
import com.example.UrlMonitor.monitor.MonitorExecutionTarget;
import com.example.UrlMonitor.observability.WorkerMetrics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.ObjectMapper;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

/**
 * Shared single-record processing pipeline for {@link CheckDueConsumer} and {@link CheckDueRetryConsumer}.
 */
final class WorkerCheckProcessor {

    private static final Logger log = LoggerFactory.getLogger(WorkerCheckProcessor.class);

    private final WorkerConfigCache configCache;
    private final HttpCheckExecutor httpCheckExecutor;
    private final CheckResultProducer checkResultProducer;
    private final WorkerProperties properties;
    private final ObjectMapper objectMapper;
    private final WorkerMetrics metrics;
    private final Clock clock;

    WorkerCheckProcessor(
            WorkerConfigCache configCache,
            HttpCheckExecutor httpCheckExecutor,
            CheckResultProducer checkResultProducer,
            WorkerProperties properties,
            ObjectMapper objectMapper,
            WorkerMetrics metrics,
            Clock clock) {
        this.configCache = Objects.requireNonNull(configCache, "configCache must not be null");
        this.httpCheckExecutor = Objects.requireNonNull(httpCheckExecutor, "httpCheckExecutor must not be null");
        this.checkResultProducer = Objects.requireNonNull(checkResultProducer, "checkResultProducer must not be null");
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
        this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper must not be null");
        this.metrics = metrics;
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
    }

    Optional<CheckDueEvent> parseCheckDueEvent(String payload) {
        if (payload == null || payload.isBlank()) {
            return Optional.empty();
        }
        try {
            CheckDueEvent event = objectMapper.readValue(payload, CheckDueEvent.class);
            return Optional.ofNullable(event);
        } catch (Exception ex) {
            return Optional.empty();
        }
    }

    boolean isCoarselyStale(CheckDueEvent event) {
        return isStale(event.scheduledAt(), clock.instant(), properties.getStalenessThresholdSeconds());
    }

    CompletableFuture<Void> processRecord(ConsumerRecord<String, String> record, int currentAttempt) {
        if (record == null) {
            return CompletableFuture.completedFuture(null);
        }

        Optional<CheckDueEvent> parsed = parseCheckDueEvent(record.value());
        if (parsed.isEmpty()) {
            log.warn("Malformed CheckDueEvent at {}-{} offset {}; routing to DLQ",
                    record.topic(), record.partition(), record.offset());
            return awaitBrokerAck(checkResultProducer.publishDlq(
                    record.value(),
                    record.key(),
                    "malformed",
                    record.topic(),
                    record.partition(),
                    record.offset(),
                    currentAttempt,
                    "Malformed CheckDueEvent JSON payload"
            ));
        }

        CheckDueEvent event = parsed.get();
        if (isCoarselyStale(event)) {
            if (metrics != null) {
                metrics.incrementStaleJobsDiscarded();
            }
            return CompletableFuture.completedFuture(null);
        }

        final Optional<MonitorExecutionTarget> targetOpt;
        try {
            targetOpt = configCache.getTarget(event.monitorRequestId(), event.configVersion());
        } catch (RuntimeException dbEx) {
            log.warn("Transient config lookup failure for monitorRequestId={} executionId={} attempt={}: {}",
                    event.monitorRequestId(), event.executionId(), currentAttempt, safeMessage(dbEx));
            return routeToRetryOrDlq(
                    record,
                    event.monitorRequestId(),
                    currentAttempt,
                    "Database config lookup failed: " + safeMessage(dbEx)
            );
        }

        if (targetOpt.isEmpty()) {
            if (metrics != null) {
                metrics.incrementStaleJobsDiscarded();
            }
            return CompletableFuture.completedFuture(null);
        }

        MonitorExecutionTarget target = targetOpt.get();
        if (!target.effectiveActive() || target.version() > event.configVersion()) {
            if (metrics != null) {
                metrics.incrementStaleJobsDiscarded();
            }
            return CompletableFuture.completedFuture(null);
        }

        if (target.version() < event.configVersion()) {
            return routeToRetryOrDlq(
                    record,
                    event.monitorRequestId(),
                    currentAttempt,
                    "Config version not yet visible in DB: expected=" + event.configVersion()
                            + ", actual=" + target.version()
            );
        }

        long effectiveCutoffSeconds = Math.min(
                properties.getStalenessThresholdSeconds(),
                Math.max(1L, target.intervalSeconds())
        );
        if (isStale(event.scheduledAt(), clock.instant(), effectiveCutoffSeconds)) {
            if (metrics != null) {
                metrics.incrementStaleJobsDiscarded();
            }
            return CompletableFuture.completedFuture(null);
        }

        CompletableFuture<CheckResultEvent> execFuture;
        try {
            execFuture = httpCheckExecutor.execute(event, target);
        } catch (Exception ex) {
            execFuture = CompletableFuture.failedFuture(ex);
        }

        final CompletableFuture<CheckResultEvent> finalExecFuture = execFuture;
        CompletableFuture<Void> pipelineFuture = execFuture.handle((result, execEx) -> {
            if (execEx != null) {
                Throwable cause = unwrap(execEx);
                if (cause instanceof ConfigDecryptionException) {
                    return awaitBrokerAck(checkResultProducer.publishDlq(
                            record.value(),
                            event.monitorRequestId().toString(),
                            "decrypt_error",
                            record.topic(),
                            record.partition(),
                            record.offset(),
                            currentAttempt,
                            "Failed to decrypt request_config"
                    ));
                }
                return routeToRetryOrDlq(
                        record,
                        event.monitorRequestId(),
                        currentAttempt,
                        "HTTP check execution error: " + safeMessage(cause)
                );
            }

            return publishResultWithRetryFallback(record, event, result, currentAttempt);
        }).thenCompose(f -> f);

        pipelineFuture.whenComplete((ignored, ex) -> {
            if (pipelineFuture.isCancelled()) {
                finalExecFuture.cancel(true);
            }
        });
        return pipelineFuture;
    }

    private CompletableFuture<Void> publishResultWithRetryFallback(
            ConsumerRecord<String, String> record,
            CheckDueEvent event,
            CheckResultEvent result,
            int currentAttempt) {
        return awaitBrokerAck(checkResultProducer.publishResult(result))
                .handle((ignored, publishEx) -> {
                    if (publishEx == null) {
                        return CompletableFuture.<Void>completedFuture(null);
                    }
                    Throwable cause = unwrap(publishEx);
                    log.warn("Failed to publish CheckResultEvent executionId={} to {}: {}",
                            event.executionId(), record.topic(), safeMessage(cause));
                    return routeToRetryOrDlq(
                            record,
                            event.monitorRequestId(),
                            currentAttempt,
                            "Failed to publish check result: " + safeMessage(cause)
                    );
                })
                .thenCompose(f -> f);
    }

    private CompletableFuture<Void> routeToRetryOrDlq(
            ConsumerRecord<String, String> record,
            UUID monitorRequestId,
            int currentAttempt,
            String sanitizedError) {
        if (currentAttempt >= properties.getRetryMaxAttempts()) {
            if (metrics != null) {
                metrics.incrementRetryExhausted();
            }
            return awaitBrokerAck(checkResultProducer.publishDlq(
                    record.value(),
                    monitorRequestId != null ? monitorRequestId.toString() : record.key(),
                    "retry_exhausted",
                    record.topic(),
                    record.partition(),
                    record.offset(),
                    currentAttempt,
                    sanitizedError
            ));
        }

        int nextAttempt = currentAttempt + 1;
        long delayMs = resolveRetryDelayMs(nextAttempt, properties.getRetryDelaysMs());
        long notBeforeEpochMs = clock.millis() + delayMs;
        return awaitBrokerAck(checkResultProducer.publishRetry(
                record.value(),
                monitorRequestId,
                nextAttempt,
                notBeforeEpochMs,
                sanitizedError
        ));
    }

    private <T> CompletableFuture<Void> awaitBrokerAck(CompletableFuture<T> future) {
        if (future == null) {
            return CompletableFuture.failedFuture(new IllegalStateException("Kafka producer returned null future"));
        }
        return future
                .orTimeout(properties.getSendTimeoutMs(), TimeUnit.MILLISECONDS)
                .thenAccept(ignored -> {
                });
    }

    static boolean isStale(Instant scheduledAt, Instant now, long thresholdSeconds) {
        return Duration.between(scheduledAt, now).compareTo(Duration.ofSeconds(thresholdSeconds)) > 0;
    }

    static long resolveRetryDelayMs(int nextAttempt, List<Long> delaysMs) {
        if (delaysMs == null || delaysMs.isEmpty()) {
            return 0L;
        }
        int index = Math.min(Math.max(0, nextAttempt - 1), delaysMs.size() - 1);
        return Math.max(0L, delaysMs.get(index));
    }

    private static Throwable unwrap(Throwable throwable) {
        Throwable current = throwable;
        while ((current instanceof CompletionException || current instanceof ExecutionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    static String safeMessage(Throwable throwable) {
        if (throwable == null || throwable.getMessage() == null || throwable.getMessage().isBlank()) {
            return "unknown error";
        }
        String sanitized = JavaHttpCheckExecutor.sanitizeErrorMessage(throwable.getMessage(), List.of());
        return (sanitized == null || sanitized.isBlank()) ? "unknown error" : sanitized;
    }
}
