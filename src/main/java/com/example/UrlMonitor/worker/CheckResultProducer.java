package com.example.UrlMonitor.worker;

import com.example.UrlMonitor.messaging.CheckResultEvent;
import com.example.UrlMonitor.messaging.KafkaTopics;
import com.example.UrlMonitor.observability.WorkerMetrics;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/**
 * Publishes {@link CheckResultEvent} outcomes to {@link KafkaTopics#CHECKS_RESULTS} and routes
 * transient infrastructure failures / poison records to {@link KafkaTopics#CHECKS_DUE_RETRY}
 * and {@link KafkaTopics#CHECKS_DUE_DLQ} (K-3, K-5, K-6).
 */
@Component
@Profile("!test")
public class CheckResultProducer {

    public static final String HEADER_RETRY_ATTEMPT = "x-retry-attempt";
    public static final String HEADER_RETRY_NOT_BEFORE_MS = "x-retry-not-before-ms";
    public static final String HEADER_RETRY_ERROR = "x-retry-error";
    public static final String HEADER_DLQ_REASON = "x-dlq-reason";
    public static final String HEADER_DLQ_ORIGINAL_TOPIC = "x-dlq-original-topic";
    public static final String HEADER_DLQ_ORIGINAL_PARTITION = "x-dlq-original-partition";
    public static final String HEADER_DLQ_ORIGINAL_OFFSET = "x-dlq-original-offset";
    public static final String HEADER_DLQ_ERROR = "x-dlq-error";

    private static final int MAX_HEADER_ERROR_LENGTH = 500;

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final WorkerMetrics metrics;

    @Autowired
    public CheckResultProducer(
            WorkerKafkaClients kafkaClients,
            ObjectMapper objectMapper,
            ObjectProvider<WorkerMetrics> metricsProvider) {
        this(
                Objects.requireNonNull(kafkaClients, "kafkaClients must not be null").kafkaTemplate(),
                objectMapper,
                metricsProvider.getIfAvailable()
        );
    }

    public CheckResultProducer(
            KafkaTemplate<String, String> kafkaTemplate,
            ObjectMapper objectMapper,
            WorkerMetrics metrics) {
        this.kafkaTemplate = Objects.requireNonNull(kafkaTemplate, "kafkaTemplate must not be null");
        this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper must not be null");
        this.metrics = metrics;
    }

    public CompletableFuture<SendResult<String, String>> publishResult(CheckResultEvent event) {
        Objects.requireNonNull(event, "event must not be null");
        String key = event.monitorRequestId().toString();
        final String payload;
        try {
            payload = objectMapper.writeValueAsString(event);
        } catch (Exception ex) {
            if (metrics != null) {
                metrics.incrementResultsPublishedFailure();
            }
            return CompletableFuture.failedFuture(ex);
        }

        try {
            CompletableFuture<SendResult<String, String>> future =
                    kafkaTemplate.send(KafkaTopics.CHECKS_RESULTS, key, payload);
            return future.whenComplete((res, ex) -> {
                if (metrics != null) {
                    if (ex == null) {
                        metrics.incrementResultsPublishedSuccess();
                    } else {
                        metrics.incrementResultsPublishedFailure();
                    }
                }
            });
        } catch (Exception ex) {
            if (metrics != null) {
                metrics.incrementResultsPublishedFailure();
            }
            return CompletableFuture.failedFuture(ex);
        }
    }

    public CompletableFuture<SendResult<String, String>> publishRetry(
            String rawPayload,
            UUID monitorRequestId,
            int retryAttempt,
            long notBeforeEpochMs,
            String sanitizedError) {
        String key = monitorRequestId != null ? monitorRequestId.toString() : null;
        ProducerRecord<String, String> record = new ProducerRecord<>(
                KafkaTopics.CHECKS_DUE_RETRY,
                key,
                rawPayload != null ? rawPayload : ""
        );
        addHeader(record, HEADER_RETRY_ATTEMPT, Integer.toString(retryAttempt));
        addHeader(record, HEADER_RETRY_NOT_BEFORE_MS, Long.toString(notBeforeEpochMs));
        if (sanitizedError != null && !sanitizedError.isBlank()) {
            addHeader(record, HEADER_RETRY_ERROR, truncate(sanitizedError, MAX_HEADER_ERROR_LENGTH));
        }

        try {
            CompletableFuture<SendResult<String, String>> future = kafkaTemplate.send(record);
            return future.whenComplete((res, ex) -> {
                if (ex == null && metrics != null) {
                    metrics.incrementRetryEnqueued();
                }
            });
        } catch (Exception ex) {
            return CompletableFuture.failedFuture(ex);
        }
    }

    public CompletableFuture<SendResult<String, String>> publishDlq(
            String rawPayload,
            String monitorRequestKey,
            String reason,
            String originalTopic,
            int originalPartition,
            long originalOffset,
            int retryAttempt,
            String sanitizedError) {
        ProducerRecord<String, String> record = new ProducerRecord<>(
                KafkaTopics.CHECKS_DUE_DLQ,
                monitorRequestKey,
                rawPayload != null ? rawPayload : ""
        );
        String effectiveReason = (reason == null || reason.isBlank()) ? "other" : reason;
        addHeader(record, HEADER_DLQ_REASON, effectiveReason);
        if (originalTopic != null) {
            addHeader(record, HEADER_DLQ_ORIGINAL_TOPIC, originalTopic);
        }
        addHeader(record, HEADER_DLQ_ORIGINAL_PARTITION, Integer.toString(originalPartition));
        addHeader(record, HEADER_DLQ_ORIGINAL_OFFSET, Long.toString(originalOffset));
        addHeader(record, HEADER_RETRY_ATTEMPT, Integer.toString(retryAttempt));
        if (sanitizedError != null && !sanitizedError.isBlank()) {
            addHeader(record, HEADER_DLQ_ERROR, truncate(sanitizedError, MAX_HEADER_ERROR_LENGTH));
        }

        try {
            CompletableFuture<SendResult<String, String>> future = kafkaTemplate.send(record);
            return future.whenComplete((res, ex) -> {
                if (ex == null && metrics != null) {
                    metrics.incrementDlq(effectiveReason);
                }
            });
        } catch (Exception ex) {
            return CompletableFuture.failedFuture(ex);
        }
    }

    private static void addHeader(ProducerRecord<String, String> record, String name, String value) {
        record.headers().add(new RecordHeader(name, value.getBytes(StandardCharsets.UTF_8)));
    }

    private static String truncate(String value, int maxLength) {
        String cleaned = value.replace('\r', ' ').replace('\n', ' ').trim();
        return cleaned.length() <= maxLength ? cleaned : cleaned.substring(0, maxLength);
    }
}
