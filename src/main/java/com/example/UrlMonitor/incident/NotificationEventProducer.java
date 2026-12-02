package com.example.UrlMonitor.incident;

import com.example.UrlMonitor.common.ProcessRoleProperties;
import com.example.UrlMonitor.messaging.KafkaTopics;
import com.example.UrlMonitor.messaging.NotificationEvent;
import com.example.UrlMonitor.observability.ResultProcessorMetrics;
import com.example.UrlMonitor.result.ResultKafkaClients;
import com.example.UrlMonitor.result.ResultProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.BatchPreparedStatementSetter;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.PreparedStatementSetter;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.ObjectMapper;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

/**
 * Publishes {@link NotificationEvent} payloads to {@link KafkaTopics#NOTIFICATIONS} keyed by
 * {@code incidentId} (K-7) outside PostgreSQL transactions and marks {@code incident_notification_outbox}
 * rows published after broker acknowledgment.
 */
@Service
@Profile("!test")
public class NotificationEventProducer {

    private static final Logger log = LoggerFactory.getLogger(NotificationEventProducer.class);

    public static final int CLAIM_LEASE_SECONDS = 30;
    public static final long BASE_BACKOFF_SECONDS = 5L;
    public static final long MAX_BACKOFF_SECONDS = 300L;

    public static final String CLAIM_UNPUBLISHED_SQL = """
            WITH claimed AS (
                SELECT id
                FROM incident_notification_outbox
                WHERE published_at IS NULL
                  AND next_attempt_at <= now()
                ORDER BY next_attempt_at ASC, created_at ASC, occurred_at ASC, id ASC
                LIMIT ?
                FOR UPDATE SKIP LOCKED
            )
            UPDATE incident_notification_outbox o
            SET next_attempt_at = now() + (? * interval '1 second')
            FROM claimed
            WHERE o.id = claimed.id
            RETURNING o.id, o.incident_id, o.monitor_request_id, o.user_id, o.notification_type, o.occurred_at, o.failure_count, o.retry_count
            """;

    public static final String MARK_PUBLISHED_BATCH_SQL = """
            UPDATE incident_notification_outbox
            SET published_at = now()
            WHERE id = ANY(?) AND published_at IS NULL
            """;

    public static final String SCHEDULE_RETRY_SQL = """
            UPDATE incident_notification_outbox
            SET retry_count = retry_count + 1,
                next_attempt_at = now() + (? * interval '1 second')
            WHERE id = ? AND published_at IS NULL
            """;

    public static final String RESET_NEXT_ATTEMPT_BATCH_SQL = """
            UPDATE incident_notification_outbox
            SET next_attempt_at = now()
            WHERE id = ANY(?) AND published_at IS NULL
            """;

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ResultProperties resultProperties;
    private final JdbcTemplate jdbcTemplate;
    private final ProcessRoleProperties processRoleProperties;
    private final ObjectMapper objectMapper;
    private final ResultProcessorMetrics metrics;
    private final TransactionTemplate claimTx;
    private final ReentrantLock sweepLock = new ReentrantLock();

    @Autowired
    public NotificationEventProducer(
            ResultKafkaClients kafkaClients,
            ResultProperties resultProperties,
            JdbcTemplate jdbcTemplate,
            ProcessRoleProperties processRoleProperties,
            ObjectMapper objectMapper,
            ObjectProvider<ResultProcessorMetrics> metricsProvider,
            ObjectProvider<PlatformTransactionManager> transactionManagerProvider) {
        this(
                Objects.requireNonNull(kafkaClients, "kafkaClients must not be null").kafkaTemplate(),
                resultProperties,
                jdbcTemplate,
                processRoleProperties,
                objectMapper,
                metricsProvider.getIfAvailable(),
                transactionManagerProvider.getIfAvailable()
        );
    }

    public NotificationEventProducer(
            KafkaTemplate<String, String> kafkaTemplate,
            ResultProperties resultProperties,
            JdbcTemplate jdbcTemplate,
            ProcessRoleProperties processRoleProperties,
            ObjectMapper objectMapper,
            ResultProcessorMetrics metrics) {
        this(kafkaTemplate, resultProperties, jdbcTemplate, processRoleProperties, objectMapper, metrics, null);
    }

    public NotificationEventProducer(
            KafkaTemplate<String, String> kafkaTemplate,
            ResultProperties resultProperties,
            JdbcTemplate jdbcTemplate,
            ProcessRoleProperties processRoleProperties,
            ObjectMapper objectMapper,
            ResultProcessorMetrics metrics,
            PlatformTransactionManager transactionManager) {
        this.kafkaTemplate = Objects.requireNonNull(kafkaTemplate, "kafkaTemplate must not be null");
        this.resultProperties = Objects.requireNonNull(resultProperties, "resultProperties must not be null");
        this.jdbcTemplate = Objects.requireNonNull(jdbcTemplate, "jdbcTemplate must not be null");
        this.processRoleProperties = Objects.requireNonNull(
                processRoleProperties, "processRoleProperties must not be null");
        this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper must not be null");
        this.metrics = metrics;
        this.claimTx = transactionManager != null ? new TransactionTemplate(transactionManager) : null;
    }

    public void publishOutboxEntries(List<IncidentNotificationOutboxEntry> entries) {
        if (entries == null || entries.isEmpty()) {
            return;
        }

        List<ClaimedNotificationEntry> batch = entries.stream()
                .map(entry -> new ClaimedNotificationEntry(entry, 0))
                .toList();

        PublishBatchOutcome outcome = publishPipelined(batch);

        if (!outcome.ackedIds().isEmpty()) {
            if (!outcome.failedEntries().isEmpty()) {
                try {
                    markPublished(outcome.ackedIds());
                } catch (Exception markEx) {
                    log.warn("Failed to mark {} acked notification outbox rows after publish failure: {}",
                            outcome.ackedIds().size(), markEx.getMessage());
                }
            } else {
                markPublished(outcome.ackedIds());
            }
        }

        if (!outcome.failedEntries().isEmpty()) {
            List<UUID> failedIds = outcome.failedEntries().stream()
                    .map(f -> f.claimed().entry().id())
                    .toList();
            try {
                resetNextAttemptNow(failedIds);
            } catch (Exception resetEx) {
                log.warn("Failed to reset next_attempt_at for {} failed notification outbox rows: {}",
                        failedIds.size(), resetEx.getMessage());
            }
            FailedEntry firstFailure = outcome.failedEntries().getFirst();
            Throwable cause = firstFailure.cause();
            if (outcome.interrupted()) {
                throw new IllegalStateException(
                        "Interrupted while publishing notification event " + firstFailure.claimed().entry().id(),
                        cause);
            }
            if (cause instanceof IllegalStateException illegalStateEx) {
                throw illegalStateEx;
            }
            throw new IllegalStateException(
                    "Failed to publish notification event " + firstFailure.claimed().entry().id(),
                    cause);
        }
    }

    @Scheduled(fixedDelayString = "${monitor.result.outbox-sweep-interval-ms:5000}")
    public int sweepUnpublishedNotifications() {
        if (!processRoleProperties.isResultEnabled()) {
            return 0;
        }
        if (!sweepLock.tryLock()) {
            return 0;
        }
        try {
            int limit = Math.max(1, resultProperties.getBatchSize());
            List<ClaimedNotificationEntry> claimed = executeClaim(() -> jdbcTemplate.query(
                    CLAIM_UNPUBLISHED_SQL,
                    (rs, rowNum) -> {
                        OffsetDateTime occurredOdt = rs.getObject("occurred_at", OffsetDateTime.class);
                        Instant occurredAt = occurredOdt != null ? occurredOdt.toInstant() : Instant.now();
                        IncidentNotificationOutboxEntry entry = new IncidentNotificationOutboxEntry(
                                rs.getObject("id", UUID.class),
                                rs.getObject("incident_id", UUID.class),
                                rs.getObject("monitor_request_id", UUID.class),
                                rs.getObject("user_id", UUID.class),
                                rs.getString("notification_type"),
                                occurredAt,
                                rs.getInt("failure_count")
                        );
                        int retryCount = rs.getInt("retry_count");
                        return new ClaimedNotificationEntry(entry, retryCount);
                    },
                    limit,
                    CLAIM_LEASE_SECONDS
            ));
            if (claimed == null || claimed.isEmpty()) {
                return 0;
            }

            PublishBatchOutcome outcome = publishPipelined(claimed);

            if (!outcome.ackedIds().isEmpty()) {
                try {
                    markPublished(outcome.ackedIds());
                } catch (Exception markEx) {
                    log.warn("Failed to mark {} swept notification outbox rows published: {}",
                            outcome.ackedIds().size(), markEx.getMessage());
                }
            }

            if (!outcome.failedEntries().isEmpty()) {
                try {
                    scheduleRetries(outcome.failedEntries());
                } catch (Exception retryEx) {
                    log.warn("Failed to schedule retry backoff for {} notification outbox rows: {}",
                            outcome.failedEntries().size(), retryEx.getMessage());
                }
            }

            return outcome.ackedIds().size();
        } catch (Exception ex) {
            log.warn("Failed to sweep unpublished incident notification outbox rows: {}", ex.getMessage());
            return 0;
        } finally {
            sweepLock.unlock();
        }
    }

    public static long computeBackoffSeconds(int currentRetryCount) {
        int clampedRetry = Math.max(0, Math.min(currentRetryCount, 6));
        return Math.min(MAX_BACKOFF_SECONDS, BASE_BACKOFF_SECONDS * (1L << clampedRetry));
    }

    private PublishBatchOutcome publishPipelined(List<ClaimedNotificationEntry> entries) {
        List<PendingSend> pendingSends = new ArrayList<>(entries.size());
        for (ClaimedNotificationEntry claimed : entries) {
            IncidentNotificationOutboxEntry entry = claimed.entry();
            try {
                NotificationEvent event = entry.toNotificationEvent();
                String payload = objectMapper.writeValueAsString(event);
                String key = entry.incidentId().toString();
                CompletableFuture<SendResult<String, String>> future =
                        kafkaTemplate.send(KafkaTopics.NOTIFICATIONS, key, payload);
                if (future == null) {
                    pendingSends.add(new PendingSend(
                            claimed,
                            null,
                            new IllegalStateException("KafkaTemplate.send returned null future for " + entry.id())));
                } else {
                    pendingSends.add(new PendingSend(claimed, future, null));
                }
            } catch (Exception ex) {
                pendingSends.add(new PendingSend(claimed, null, ex));
            }
        }

        long deadlineNanos = System.nanoTime()
                + TimeUnit.MILLISECONDS.toNanos(Math.max(1L, resultProperties.getSendTimeoutMs()));
        List<UUID> ackedIds = new ArrayList<>(entries.size());
        List<FailedEntry> failedEntries = new ArrayList<>();
        boolean interrupted = false;

        for (PendingSend pending : pendingSends) {
            ClaimedNotificationEntry claimed = pending.claimed();
            if (pending.immediateFailure() != null) {
                recordNotificationMetric(false);
                failedEntries.add(new FailedEntry(claimed, pending.immediateFailure()));
                continue;
            }
            if (interrupted) {
                recordNotificationMetric(false);
                failedEntries.add(new FailedEntry(
                        claimed, new IllegalStateException("Interrupted while publishing notification events")));
                continue;
            }
            try {
                long remainingNanos = Math.max(0L, deadlineNanos - System.nanoTime());
                pending.future().get(remainingNanos, TimeUnit.NANOSECONDS);
                recordNotificationMetric(true);
                ackedIds.add(claimed.entry().id());
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                interrupted = true;
                recordNotificationMetric(false);
                failedEntries.add(new FailedEntry(claimed, ex));
            } catch (Exception ex) {
                recordNotificationMetric(false);
                failedEntries.add(new FailedEntry(claimed, unwrapCause(ex)));
            }
        }

        return new PublishBatchOutcome(ackedIds, failedEntries, interrupted);
    }

    private void markPublished(List<UUID> ackedIds) {
        jdbcTemplate.update(MARK_PUBLISHED_BATCH_SQL, uuidArraySetter(ackedIds));
    }

    private void resetNextAttemptNow(List<UUID> failedIds) {
        jdbcTemplate.update(RESET_NEXT_ATTEMPT_BATCH_SQL, uuidArraySetter(failedIds));
    }

    private void scheduleRetries(List<FailedEntry> failedEntries) {
        jdbcTemplate.batchUpdate(SCHEDULE_RETRY_SQL, new BatchPreparedStatementSetter() {
            @Override
            public void setValues(PreparedStatement ps, int i) throws SQLException {
                ClaimedNotificationEntry claimed = failedEntries.get(i).claimed();
                long backoffSeconds = computeBackoffSeconds(claimed.retryCount());
                ps.setLong(1, backoffSeconds);
                ps.setObject(2, claimed.entry().id());
            }

            @Override
            public int getBatchSize() {
                return failedEntries.size();
            }
        });
    }

    private <T> T executeClaim(Supplier<T> action) {
        if (claimTx == null) {
            return action.get();
        }
        return claimTx.execute(status -> action.get());
    }

    private void recordNotificationMetric(boolean success) {
        if (metrics != null) {
            metrics.incrementNotificationPublished(success);
        }
    }

    private static PreparedStatementSetter uuidArraySetter(List<UUID> uuids) {
        UUID[] array = uuids.toArray(UUID[]::new);
        return ps -> ps.setArray(1, ps.getConnection().createArrayOf("uuid", array));
    }

    private static Throwable unwrapCause(Exception ex) {
        if (ex instanceof ExecutionException execEx && execEx.getCause() != null) {
            return execEx.getCause();
        }
        return ex;
    }

    private record ClaimedNotificationEntry(IncidentNotificationOutboxEntry entry, int retryCount) {
    }

    private record PendingSend(
            ClaimedNotificationEntry claimed,
            CompletableFuture<SendResult<String, String>> future,
            Throwable immediateFailure) {
    }

    private record FailedEntry(ClaimedNotificationEntry claimed, Throwable cause) {
    }

    private record PublishBatchOutcome(
            List<UUID> ackedIds,
            List<FailedEntry> failedEntries,
            boolean interrupted) {
    }
}
