package com.example.UrlMonitor.notification;

import com.example.UrlMonitor.messaging.KafkaTopics;
import com.example.UrlMonitor.messaging.NotificationEvent;
import com.example.UrlMonitor.observability.NotificationMetrics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;
import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * Core notification delivery orchestrator (Phase 6: N-1..N-7).
 *
 * <p>Validates incoming {@link NotificationEvent} payloads, enriches recipient and target metadata
 * from PostgreSQL, performs short-transaction atomic claim/update operations via
 * {@link NotificationLogStore}, executes {@link EmailSender#send} strictly outside database
 * transactions, and routes transient/permanent failures to {@link KafkaTopics#NOTIFICATIONS_RETRY}
 * and {@link KafkaTopics#NOTIFICATIONS_DLQ} before acknowledging Kafka offsets.
 */
@Service
@Profile("!test")
public class NotificationService {

    private static final Logger log = LoggerFactory.getLogger(NotificationService.class);

    public static final String HEADER_RETRY_ATTEMPT = "x-retry-attempt";
    public static final String HEADER_RETRY_NOT_BEFORE_MS = "x-retry-not-before-ms";
    public static final String HEADER_RETRY_ERROR = "x-retry-error";
    public static final String HEADER_DLQ_REASON = "x-dlq-reason";
    public static final String HEADER_DLQ_ORIGINAL_TOPIC = "x-dlq-original-topic";
    public static final String HEADER_DLQ_ORIGINAL_PARTITION = "x-dlq-original-partition";
    public static final String HEADER_DLQ_ORIGINAL_OFFSET = "x-dlq-original-offset";
    public static final String HEADER_DLQ_ERROR = "x-dlq-error";

    private static final int MAX_HEADER_ERROR_LENGTH = 500;
    private static final Set<String> TERMINAL_STATUSES = Set.of(
            NotificationLog.STATUS_SENT,
            NotificationLog.STATUS_DEAD_LETTER,
            NotificationLog.STATUS_SKIPPED
    );

    public record ParseOutcome(
            NotificationEvent event,
            String dlqReason,
            String errorDetail
    ) {
    }

    private final NotificationLogStore logStore;
    private final EmailSender emailSender;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final NotificationProperties properties;
    private final ObjectMapper objectMapper;
    private final NotificationMetrics metrics;
    private final Clock clock;

    @Autowired
    public NotificationService(
            NotificationLogStore logStore,
            EmailSender emailSender,
            NotificationKafkaClients kafkaClients,
            NotificationProperties properties,
            ObjectMapper objectMapper,
            ObjectProvider<NotificationMetrics> metricsProvider) {
        this(
                logStore,
                emailSender,
                Objects.requireNonNull(kafkaClients, "kafkaClients must not be null").kafkaTemplate(),
                properties,
                objectMapper,
                metricsProvider.getIfAvailable(),
                Clock.systemUTC()
        );
    }

    public NotificationService(
            NotificationLogStore logStore,
            EmailSender emailSender,
            KafkaTemplate<String, String> kafkaTemplate,
            NotificationProperties properties,
            ObjectMapper objectMapper,
            NotificationMetrics metrics,
            Clock clock) {
        this.logStore = Objects.requireNonNull(logStore, "logStore must not be null");
        this.emailSender = Objects.requireNonNull(emailSender, "emailSender must not be null");
        this.kafkaTemplate = Objects.requireNonNull(kafkaTemplate, "kafkaTemplate must not be null");
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
        this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper must not be null");
        this.metrics = metrics;
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
    }

    public ParseOutcome parseAndValidate(String payload) {
        if (payload == null || payload.isBlank()) {
            return new ParseOutcome(null, "empty_payload", "Empty NotificationEvent payload");
        }
        final NotificationEvent event;
        try {
            event = objectMapper.readValue(payload, NotificationEvent.class);
        } catch (Exception ex) {
            return new ParseOutcome(null, "malformed_json", "Malformed NotificationEvent JSON payload");
        }
        if (event == null
                || event.eventId() == null
                || event.incidentId() == null
                || event.monitorRequestId() == null
                || event.userId() == null
                || event.occurredAt() == null) {
            return new ParseOutcome(null, "missing_required_fields", "NotificationEvent missing required fields");
        }
        if (!NotificationLog.TYPE_INCIDENT_OPENED.equals(event.notificationType())
                && !NotificationLog.TYPE_INCIDENT_RESOLVED.equals(event.notificationType())) {
            return new ParseOutcome(null, "invalid_notification_type", "Unsupported NotificationEvent type");
        }
        return new ParseOutcome(event, null, null);
    }

    public boolean shouldSkipRetrySleep(NotificationEvent event) {
        if (event == null || event.incidentId() == null || event.notificationType() == null) {
            return true;
        }
        if (isExpiredRetentionWindow(event)) {
            return true;
        }
        Optional<String> statusOpt = logStore.findDeliveryStatus(event.incidentId(), event.notificationType());
        if (statusOpt.isPresent() && TERMINAL_STATUSES.contains(statusOpt.get())) {
            return true;
        }
        return logStore.loadContext(event).isEmpty();
    }

    private boolean isExpiredRetentionWindow(NotificationEvent event) {
        if (event.occurredAt() == null) {
            return false;
        }
        Instant retentionCutoff = clock.instant().minus(Duration.ofDays(properties.getRetentionDays()));
        return event.occurredAt().isBefore(retentionCutoff);
    }

    public void handleRecord(
            ConsumerRecord<String, String> record,
            int currentAttempt,
            Acknowledgment acknowledgment) {
        if (record == null) {
            ack(acknowledgment);
            return;
        }

        ParseOutcome parsed = parseAndValidate(record.value());
        if (parsed.event() == null) {
            log.warn("Routing invalid NotificationEvent at {}-{} offset {} to {} (reason={})",
                    record.topic(), record.partition(), record.offset(),
                    KafkaTopics.NOTIFICATIONS_DLQ, parsed.dlqReason());
            if (publishDlqAndAwait(record, record.key(), parsed.dlqReason(), currentAttempt, parsed.errorDetail())) {
                if (metrics != null) {
                    metrics.incrementDeadLetter();
                }
                ack(acknowledgment);
            }
            return;
        }

        NotificationEvent event = parsed.event();
        String incidentKey = event.incidentId().toString();

        if (isExpiredRetentionWindow(event)) {
            log.warn("Routing expired NotificationEvent eventId={} incidentId={} occurredAt={} older than retentionDays={} to {}",
                    event.eventId(), event.incidentId(), event.occurredAt(),
                    properties.getRetentionDays(), KafkaTopics.NOTIFICATIONS_DLQ);
            if (publishDlqAndAwait(
                    record,
                    incidentKey,
                    "expired_retention_window",
                    currentAttempt,
                    "NotificationEvent occurredAt precedes notification retention window")) {
                if (metrics != null) {
                    metrics.incrementDeadLetter();
                }
                ack(acknowledgment);
            }
            return;
        }

        Optional<EmailSender.NotificationContext> ctxOpt = logStore.loadContext(event);
        if (ctxOpt.isEmpty()) {
            log.info("Skipping notification for missing/deleted incident eventId={} incidentId={} monitorRequestId={} type={}",
                    event.eventId(), event.incidentId(), event.monitorRequestId(), event.notificationType());
            if (metrics != null) {
                metrics.incrementSkipped();
            }
            ack(acknowledgment);
            return;
        }

        EmailSender.NotificationContext ctx = ctxOpt.get();
        if (!ctx.monitorRequestId().equals(event.monitorRequestId())
                || !ctx.userId().equals(event.userId())) {
            log.warn("Entity mismatch for eventId={} incidentId={} expectedMonitorRequestId={} expectedUserId={}; routing to DLQ",
                    event.eventId(), event.incidentId(), ctx.monitorRequestId(), ctx.userId());
            if (publishDlqAndAwait(
                    record,
                    incidentKey,
                    "entity_mismatch",
                    currentAttempt,
                    "NotificationEvent monitorRequestId/userId does not match PostgreSQL incident lineage")) {
                if (metrics != null) {
                    metrics.incrementDeadLetter();
                }
                ack(acknowledgment);
            }
            return;
        }

        if (!ctx.emailVerified()) {
            NotificationLogStore.SkipOutcome skipOutcome = logStore.recordSkippedUnverified(event);
            if (skipOutcome == NotificationLogStore.SkipOutcome.CONFLICTING_EVENT_ID) {
                log.warn("Conflicting eventId={} during unverified skip for incidentId={} type={}; routing to DLQ",
                        event.eventId(), event.incidentId(), event.notificationType());
                if (publishDlqAndAwait(
                        record,
                        incidentKey,
                        "conflicting_event_id",
                        currentAttempt,
                        "Duplicate eventId mapped to different incidentId or notificationType")) {
                    if (metrics != null) {
                        metrics.incrementDeadLetter();
                    }
                    ack(acknowledgment);
                }
                return;
            }
            if (skipOutcome == NotificationLogStore.SkipOutcome.SKIPPED
                    || skipOutcome == NotificationLogStore.SkipOutcome.DELETED_ENTITY) {
                if (metrics != null) {
                    metrics.incrementSkipped();
                }
            }
            log.info("Skipped unverified notification eventId={} incidentId={} userId={} type={} outcome={}",
                    event.eventId(), event.incidentId(), event.userId(), event.notificationType(), skipOutcome);
            ack(acknowledgment);
            return;
        }

        NotificationLogStore.ClaimResult claim =
                logStore.claimForDelivery(event, properties.getClaimLeaseSeconds());

        switch (claim.status()) {
            case DELETED_ENTITY -> {
                log.info("Skipping notification after FK deletion eventId={} incidentId={} type={}",
                        event.eventId(), event.incidentId(), event.notificationType());
                if (metrics != null) {
                    metrics.incrementSkipped();
                }
                ack(acknowledgment);
                return;
            }
            case ALREADY_TERMINAL -> {
                log.info("Skipping duplicate terminal notification eventId={} incidentId={} type={} status={}",
                        event.eventId(), event.incidentId(), event.notificationType(), claim.terminalStatus());
                ack(acknowledgment);
                return;
            }
            case CONFLICTING_EVENT_ID -> {
                log.warn("Conflicting eventId={} for incidentId={} type={}; routing to DLQ",
                        event.eventId(), event.incidentId(), event.notificationType());
                if (publishDlqAndAwait(
                        record,
                        incidentKey,
                        "conflicting_event_id",
                        currentAttempt,
                        "Duplicate eventId mapped to different incidentId or notificationType")) {
                    if (metrics != null) {
                        metrics.incrementDeadLetter();
                    }
                    ack(acknowledgment);
                }
                return;
            }
            case ACTIVE_LEASE_IN_FLIGHT -> {
                if (currentAttempt < properties.getRetryMaxAttempts()) {
                    int nextAttempt = currentAttempt + 1;
                    long delayMs = resolveRetryDelayMs(nextAttempt, properties.getRetryDelaysMs());
                    long notBeforeMs = clock.millis() + delayMs;
                    log.info("Active delivery lease in flight for eventId={} incidentId={} type={}; routing attempt {} to retry",
                            event.eventId(), event.incidentId(), event.notificationType(), nextAttempt);
                    if (publishRetryAndAwait(
                            record,
                            incidentKey,
                            nextAttempt,
                            notBeforeMs,
                            "Active notification delivery lease in flight")) {
                        if (metrics != null) {
                            metrics.incrementRetries();
                        }
                        ack(acknowledgment);
                    }
                    return;
                }
                throw new IllegalStateException(
                        "Active notification delivery lease still in flight at max attempt " + currentAttempt
                                + " for incidentId=" + event.incidentId());
            }
            case CLAIMED -> {
                // Proceed to off-TX EmailSender execution below.
            }
        }

        UUID logId = claim.logId();
        int attemptCount = claim.attemptCount();
        EmailSender.EmailDeliveryResult deliveryResult = sendOffTransaction(ctx);

        if (deliveryResult.sent()) {
            if (logStore.markSent(logId, attemptCount)) {
                if (metrics != null) {
                    metrics.incrementEmailsSent();
                }
                ack(acknowledgment);
            } else {
                log.warn("Skipped markSent ack/metric for logId={} attemptCount={} incidentId={} because lease was superseded or row is no longer PENDING",
                        logId, attemptCount, event.incidentId());
            }
            return;
        }

        if (metrics != null) {
            metrics.incrementDeliveryFailures();
        }

        String rawError = (deliveryResult.errorMessage() != null && !deliveryResult.errorMessage().isBlank())
                ? deliveryResult.errorMessage()
                : deliveryResult.reasonCode();
        String sanitizedError = sanitizeError(rawError, ctx.recipientEmail());

        if (!deliveryResult.retryable()) {
            String reason = (deliveryResult.reasonCode() != null && !deliveryResult.reasonCode().isBlank())
                    ? deliveryResult.reasonCode()
                    : "permanent_failure";
            if (publishDlqAndAwait(record, incidentKey, reason, currentAttempt, sanitizedError)) {
                if (logStore.markDeadLetter(logId, attemptCount, sanitizedError)) {
                    if (metrics != null) {
                        metrics.incrementDeadLetter();
                    }
                } else {
                    log.warn("Skipped dead-letter metric increment for logId={} attemptCount={} incidentId={} because lease was superseded or row is no longer PENDING",
                            logId, attemptCount, event.incidentId());
                }
                ack(acknowledgment);
            }
            return;
        }

        if (currentAttempt < properties.getRetryMaxAttempts()) {
            int nextAttempt = currentAttempt + 1;
            long delayMs = resolveRetryDelayMs(nextAttempt, properties.getRetryDelaysMs());
            Instant nextAttemptAt = clock.instant().plusMillis(delayMs);
            if (publishRetryAndAwait(
                    record,
                    incidentKey,
                    nextAttempt,
                    nextAttemptAt.toEpochMilli(),
                    sanitizedError)) {
                if (logStore.markFailedRetryable(logId, attemptCount, nextAttemptAt, sanitizedError)) {
                    if (metrics != null) {
                        metrics.incrementRetries();
                    }
                } else {
                    log.warn("Skipped retry metric increment for logId={} attemptCount={} incidentId={} because lease was superseded or row is no longer PENDING",
                            logId, attemptCount, event.incidentId());
                }
                ack(acknowledgment);
            }
            return;
        }

        if (publishDlqAndAwait(record, incidentKey, "retry_exhausted", currentAttempt, sanitizedError)) {
            if (logStore.markDeadLetter(logId, attemptCount, sanitizedError)) {
                if (metrics != null) {
                    metrics.incrementDeadLetter();
                }
            } else {
                log.warn("Skipped dead-letter metric increment for logId={} attemptCount={} incidentId={} because lease was superseded or row is no longer PENDING",
                        logId, attemptCount, event.incidentId());
            }
            ack(acknowledgment);
        }
    }

    private EmailSender.EmailDeliveryResult sendOffTransaction(EmailSender.NotificationContext ctx) {
        long startNanos = System.nanoTime();
        try {
            EmailSender.EmailDeliveryResult result = emailSender.send(ctx);
            if (result == null) {
                return EmailSender.EmailDeliveryResult.retryableFailure(
                        "null_delivery_result", "EmailSender returned null result");
            }
            return result;
        } catch (RuntimeException ex) {
            NotificationMailExceptionClassifier.Classification classification =
                    NotificationMailExceptionClassifier.classify(ex);
            String msg = ex.getMessage() != null ? ex.getMessage() : ex.getClass().getSimpleName();
            return classification.kind() == NotificationMailExceptionClassifier.FailureKind.TRANSIENT
                    ? EmailSender.EmailDeliveryResult.retryableFailure(classification.reasonCode(), msg)
                    : EmailSender.EmailDeliveryResult.permanentFailure(classification.reasonCode(), msg);
        } finally {
            if (metrics != null) {
                metrics.recordDeliveryLatency(Duration.ofNanos(System.nanoTime() - startNanos));
            }
        }
    }

    private boolean publishRetryAndAwait(
            ConsumerRecord<String, String> source,
            String incidentKey,
            int nextAttempt,
            long notBeforeEpochMs,
            String sanitizedError) {
        ProducerRecord<String, String> retryRecord = new ProducerRecord<>(
                KafkaTopics.NOTIFICATIONS_RETRY,
                incidentKey,
                source.value() != null ? source.value() : ""
        );
        addHeader(retryRecord, HEADER_RETRY_ATTEMPT, Integer.toString(nextAttempt));
        addHeader(retryRecord, HEADER_RETRY_NOT_BEFORE_MS, Long.toString(notBeforeEpochMs));
        if (sanitizedError != null && !sanitizedError.isBlank()) {
            addHeader(retryRecord, HEADER_RETRY_ERROR, truncateHeaderError(sanitizedError));
        }
        return sendAndAwait(retryRecord, "Failed to publish notification retry record");
    }

    private boolean publishDlqAndAwait(
            ConsumerRecord<String, String> source,
            String key,
            String reason,
            int attempt,
            String sanitizedError) {
        ProducerRecord<String, String> dlqRecord = new ProducerRecord<>(
                KafkaTopics.NOTIFICATIONS_DLQ,
                key,
                source.value() != null ? source.value() : ""
        );
        String effectiveReason = (reason == null || reason.isBlank()) ? "other" : reason;
        addHeader(dlqRecord, HEADER_DLQ_REASON, effectiveReason);
        if (source.topic() != null) {
            addHeader(dlqRecord, HEADER_DLQ_ORIGINAL_TOPIC, source.topic());
        }
        addHeader(dlqRecord, HEADER_DLQ_ORIGINAL_PARTITION, Integer.toString(source.partition()));
        addHeader(dlqRecord, HEADER_DLQ_ORIGINAL_OFFSET, Long.toString(source.offset()));
        addHeader(dlqRecord, HEADER_RETRY_ATTEMPT, Integer.toString(attempt));
        if (sanitizedError != null && !sanitizedError.isBlank()) {
            addHeader(dlqRecord, HEADER_DLQ_ERROR, truncateHeaderError(sanitizedError));
        }
        return sendAndAwait(dlqRecord, "Failed to publish notification DLQ record");
    }

    private boolean sendAndAwait(ProducerRecord<String, String> outRecord, String failureMessage) {
        try {
            CompletableFuture<SendResult<String, String>> future = kafkaTemplate.send(outRecord);
            if (future == null) {
                throw new IllegalStateException(failureMessage + ": KafkaTemplate returned null future");
            }
            future.get(properties.getSendTimeoutMs(), TimeUnit.MILLISECONDS);
            return true;
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            log.warn("Interrupted while awaiting Kafka broker ack for topic={}; leaving offset uncommitted",
                    outRecord.topic());
            return false;
        } catch (IllegalStateException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new IllegalStateException(failureMessage, ex);
        }
    }

    static long resolveRetryDelayMs(int nextAttempt, List<Long> delaysMs) {
        if (delaysMs == null || delaysMs.isEmpty()) {
            return 0L;
        }
        int index = Math.min(Math.max(0, nextAttempt - 1), delaysMs.size() - 1);
        return Math.max(0L, delaysMs.get(index));
    }

    static String sanitizeError(String raw, String recipientEmail) {
        List<String> caseInsensitiveLiterals = (recipientEmail != null && !recipientEmail.isBlank())
                ? List.of(recipientEmail.trim())
                : List.of();
        return EmailSender.sanitizeErrorMessage(
                raw,
                "unknown error",
                List.of(),
                caseInsensitiveLiterals
        );
    }

    private static String truncateHeaderError(String value) {
        String cleaned = value.replace("\0", "").replace('\r', ' ').replace('\n', ' ').trim();
        return cleaned.length() <= MAX_HEADER_ERROR_LENGTH
                ? cleaned
                : cleaned.substring(0, MAX_HEADER_ERROR_LENGTH);
    }

    private static void addHeader(ProducerRecord<String, String> record, String name, String value) {
        record.headers().add(new RecordHeader(name, value.getBytes(StandardCharsets.UTF_8)));
    }

    private static void ack(Acknowledgment acknowledgment) {
        if (acknowledgment != null) {
            acknowledgment.acknowledge();
        }
    }
}
