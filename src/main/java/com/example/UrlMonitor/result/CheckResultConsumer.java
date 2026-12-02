package com.example.UrlMonitor.result;

import com.example.UrlMonitor.messaging.CheckResultEvent;
import com.example.UrlMonitor.messaging.KafkaTopics;
import com.example.UrlMonitor.observability.ResultProcessorMetrics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.hibernate.JDBCException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * Batch manual-ack Kafka consumer for {@link KafkaTopics#CHECKS_RESULTS} (R-7).
 *
 * <p>Malformed, schema-invalid, or non-transient persistence poison records are routed in pipelined batches to
 * {@link KafkaTopics#CHECKS_RESULTS_DLQ} without poisoning valid sibling records in the same poll. Offsets are
 * acknowledged strictly after DLQ routing (if any), PostgreSQL persistence, and post-commit notification
 * publishing all succeed.
 */
@Component
@Profile("!test")
public class CheckResultConsumer {

    public static final String LISTENER_ID = "result-check-consumer";

    public static final String HEADER_DLQ_REASON = "dlq-reason";
    public static final String HEADER_ORIGINAL_TOPIC = "original-topic";
    public static final String HEADER_ORIGINAL_PARTITION = "original-partition";
    public static final String HEADER_ORIGINAL_OFFSET = "original-offset";

    public static final String DLQ_REASON_NON_TRANSIENT_PERSISTENCE = "non_transient_persistence_error";

    private static final Logger log = LoggerFactory.getLogger(CheckResultConsumer.class);

    private final ResultPersistenceService resultPersistenceService;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ResultProperties resultProperties;
    private final ObjectMapper objectMapper;
    private final ResultProcessorMetrics metrics;

    @Autowired
    public CheckResultConsumer(
            ResultPersistenceService resultPersistenceService,
            ResultKafkaClients kafkaClients,
            ResultProperties resultProperties,
            ObjectMapper objectMapper,
            ObjectProvider<ResultProcessorMetrics> metricsProvider) {
        this(
                resultPersistenceService,
                Objects.requireNonNull(kafkaClients, "kafkaClients must not be null").kafkaTemplate(),
                resultProperties,
                objectMapper,
                metricsProvider.getIfAvailable()
        );
    }

    public CheckResultConsumer(
            ResultPersistenceService resultPersistenceService,
            KafkaTemplate<String, String> kafkaTemplate,
            ResultProperties resultProperties,
            ObjectMapper objectMapper,
            ResultProcessorMetrics metrics) {
        this.resultPersistenceService = Objects.requireNonNull(
                resultPersistenceService, "resultPersistenceService must not be null");
        this.kafkaTemplate = Objects.requireNonNull(kafkaTemplate, "kafkaTemplate must not be null");
        this.resultProperties = Objects.requireNonNull(resultProperties, "resultProperties must not be null");
        this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper must not be null");
        this.metrics = metrics;
    }

    @KafkaListener(
            id = LISTENER_ID,
            topics = KafkaTopics.CHECKS_RESULTS,
            groupId = "${monitor.result.kafka-consumer-group:result-processor-group}",
            containerFactory = "resultKafkaListenerContainerFactory"
    )
    public void onBatch(List<ConsumerRecord<String, String>> records, Acknowledgment acknowledgment) {
        if (records == null || records.isEmpty()) {
            if (acknowledgment != null) {
                acknowledgment.acknowledge();
            }
            return;
        }

        long startNanos = System.nanoTime();
        if (metrics != null) {
            metrics.setBacklog(records.size());
        }

        try {
            List<ValidItem> validItems = new ArrayList<>(records.size());
            List<CheckResultEvent> validEvents = new ArrayList<>(records.size());
            List<DlqCandidate> dlqCandidates = new ArrayList<>();

            for (ConsumerRecord<String, String> record : records) {
                if (record == null) {
                    continue;
                }
                ParseOutcome parsed = parseAndValidate(record.value());
                if (parsed.event() != null) {
                    validItems.add(new ValidItem(record, parsed.event()));
                    validEvents.add(parsed.event());
                } else {
                    dlqCandidates.add(new DlqCandidate(record, parsed.dlqReason()));
                }
            }

            if (!dlqCandidates.isEmpty()) {
                publishDlqBatch(dlqCandidates);
            }

            if (!validItems.isEmpty()) {
                try {
                    resultPersistenceService.processBatch(validEvents);
                } catch (RuntimeException ex) {
                    if (!isNonTransientDataException(ex)) {
                        throw ex;
                    }
                    handleNonTransientBatchFailure(validItems, ex);
                }
            }

            if (acknowledgment != null) {
                acknowledgment.acknowledge();
            }
        } finally {
            if (metrics != null) {
                metrics.setBacklog(0L);
                metrics.recordProcessingLatency(Duration.ofNanos(System.nanoTime() - startNanos));
            }
        }
    }

    private void handleNonTransientBatchFailure(List<ValidItem> validItems, RuntimeException batchEx) {
        if (validItems.size() == 1) {
            ValidItem only = validItems.getFirst();
            log.warn("Routing single check result (executionId={}, partition={}, offset={}) to DLQ due to non-transient persistence error: {}",
                    only.event().executionId(), only.record().partition(), only.record().offset(), batchEx.getMessage());
            publishDlqBatch(List.of(new DlqCandidate(only.record(), DLQ_REASON_NON_TRANSIENT_PERSISTENCE)));
            return;
        }

        log.warn("Batch persistence of {} check results hit non-transient data error ({}); isolating per-record",
                validItems.size(), batchEx.getMessage());
        List<DlqCandidate> poisonCandidates = new ArrayList<>();
        for (ValidItem item : validItems) {
            try {
                resultPersistenceService.processBatch(List.of(item.event()));
            } catch (RuntimeException singleEx) {
                if (isNonTransientDataException(singleEx)) {
                    log.warn("Isolating poison check result (executionId={}, partition={}, offset={}) to DLQ: {}",
                            item.event().executionId(), item.record().partition(), item.record().offset(),
                            singleEx.getMessage());
                    poisonCandidates.add(new DlqCandidate(item.record(), DLQ_REASON_NON_TRANSIENT_PERSISTENCE));
                } else {
                    throw singleEx;
                }
            }
        }
        if (!poisonCandidates.isEmpty()) {
            publishDlqBatch(poisonCandidates);
        }
    }

    static boolean isNonTransientDataException(Throwable ex) {
        Throwable current = ex;
        int depth = 0;
        while (current != null && depth < 32) {
            if (current instanceof DataIntegrityViolationException) {
                return true;
            }
            if (current instanceof JDBCException jdbcEx) {
                String sqlState = jdbcEx.getSQLState();
                if (sqlState != null && sqlState.startsWith("22")) {
                    return true;
                }
            }
            if (current instanceof SQLException sqlEx) {
                String sqlState = sqlEx.getSQLState();
                if (sqlState != null && sqlState.startsWith("22")) {
                    return true;
                }
                SQLException next = sqlEx.getNextException();
                while (next != null && depth < 32) {
                    String nextState = next.getSQLState();
                    if (nextState != null && nextState.startsWith("22")) {
                        return true;
                    }
                    next = next.getNextException();
                    depth++;
                }
            }
            current = current.getCause();
            depth++;
        }
        return false;
    }

    private ParseOutcome parseAndValidate(String payload) {
        if (payload == null || payload.isBlank()) {
            return new ParseOutcome(null, "empty_payload");
        }
        final CheckResultEvent event;
        try {
            event = objectMapper.readValue(payload, CheckResultEvent.class);
        } catch (Exception ex) {
            return new ParseOutcome(null, "malformed_json");
        }
        if (event == null
                || event.executionId() == null
                || event.monitorRequestId() == null
                || event.checkedAt() == null) {
            return new ParseOutcome(null, "missing_required_fields");
        }
        return new ParseOutcome(event, null);
    }

    private void publishDlqBatch(List<DlqCandidate> dlqCandidates) {
        List<SubmittedDlq> submitted = new ArrayList<>(dlqCandidates.size());
        for (DlqCandidate candidate : dlqCandidates) {
            ConsumerRecord<String, String> record = candidate.record();
            String reason = candidate.reason();
            String key = (record.key() != null && !record.key().isBlank()) ? record.key() : "unknown";
            String value = record.value() != null ? record.value() : "";
            String originalTopic = record.topic() != null ? record.topic() : KafkaTopics.CHECKS_RESULTS;

            ProducerRecord<String, String> dlqRecord = new ProducerRecord<>(
                    KafkaTopics.CHECKS_RESULTS_DLQ,
                    key,
                    value
            );
            dlqRecord.headers().add(new RecordHeader(
                    HEADER_DLQ_REASON, reason.getBytes(StandardCharsets.UTF_8)));
            dlqRecord.headers().add(new RecordHeader(
                    HEADER_ORIGINAL_TOPIC, originalTopic.getBytes(StandardCharsets.UTF_8)));
            dlqRecord.headers().add(new RecordHeader(
                    HEADER_ORIGINAL_PARTITION, Integer.toString(record.partition()).getBytes(StandardCharsets.UTF_8)));
            dlqRecord.headers().add(new RecordHeader(
                    HEADER_ORIGINAL_OFFSET, Long.toString(record.offset()).getBytes(StandardCharsets.UTF_8)));

            try {
                CompletableFuture<SendResult<String, String>> future = kafkaTemplate.send(dlqRecord);
                if (future == null) {
                    throw new IllegalStateException("KafkaTemplate.send returned null future for DLQ record");
                }
                submitted.add(new SubmittedDlq(candidate, originalTopic, future));
            } catch (RuntimeException ex) {
                throw new IllegalStateException("Failed to publish invalid check result to DLQ", ex);
            }
        }

        long deadlineNanos = System.nanoTime()
                + TimeUnit.MILLISECONDS.toNanos(Math.max(1L, resultProperties.getSendTimeoutMs()));

        for (SubmittedDlq item : submitted) {
            try {
                long remainingNanos = Math.max(0L, deadlineNanos - System.nanoTime());
                item.future().get(remainingNanos, TimeUnit.NANOSECONDS);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while publishing invalid check result to DLQ", ex);
            } catch (Exception ex) {
                throw new IllegalStateException("Failed to publish invalid check result to DLQ", ex);
            }
        }

        for (SubmittedDlq item : submitted) {
            ConsumerRecord<String, String> record = item.candidate().record();
            log.warn("Routed invalid check result at {}-{} offset {} to {} (reason={})",
                    item.originalTopic(), record.partition(), record.offset(),
                    KafkaTopics.CHECKS_RESULTS_DLQ, item.candidate().reason());
            if (metrics != null) {
                metrics.incrementDlq();
            }
        }
    }

    private record ParseOutcome(CheckResultEvent event, String dlqReason) {
    }

    private record ValidItem(ConsumerRecord<String, String> record, CheckResultEvent event) {
    }

    private record DlqCandidate(ConsumerRecord<String, String> record, String reason) {
    }

    private record SubmittedDlq(
            DlqCandidate candidate,
            String originalTopic,
            CompletableFuture<SendResult<String, String>> future) {
    }
}
