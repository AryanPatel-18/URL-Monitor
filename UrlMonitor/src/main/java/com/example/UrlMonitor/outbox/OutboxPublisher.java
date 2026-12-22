package com.example.UrlMonitor.outbox;

import com.example.UrlMonitor.common.ProcessRoleProperties;
import com.example.UrlMonitor.observability.SchedulerMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.ObjectMapper;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

/**
 * Decoupled Transactional Outbox publisher polling PostgreSQL and publishing
 * configuration projection events to Kafka keyed by {@code monitor_request_id} (D-OUTBOX, K-7).
 *
 * <p>Uses separate short read/write transactions so no database connection or row lock is held
 * across blocking Kafka network I/O.
 */
@Component
@Profile("!test")
public class OutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);

    public static final int DEFAULT_BATCH_SIZE = 100;
    public static final int DEFAULT_MAX_ATTEMPTS = 10;
    public static final long DEFAULT_BASE_BACKOFF_MS = 1000L;
    public static final long DEFAULT_MAX_BACKOFF_MS = 60_000L;
    public static final long DEFAULT_SEND_TIMEOUT_MS = 5_000L;
    public static final int DEFAULT_CLEANUP_BATCH_SIZE = 500;
    public static final int DEFAULT_MAX_CLEANUP_BATCHES = 20;
    public static final Duration DEFAULT_RETENTION = Duration.ofDays(7);

    private final OutboxEventRepository outboxEventRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final ProcessRoleProperties processRoleProperties;
    private final Clock clock;
    private final int batchSize;
    private final int maxAttempts;
    private final long baseBackoffMs;
    private final long maxBackoffMs;
    private final long sendTimeoutMs;
    private final int cleanupBatchSize;
    private final Duration retention;
    private final TransactionTemplate readTx;
    private final TransactionTemplate writeTx;
    private final SchedulerMetrics schedulerMetrics;
    private final ReentrantLock pollLock = new ReentrantLock();

    @Autowired
    public OutboxPublisher(
            OutboxEventRepository outboxEventRepository,
            KafkaTemplate<String, String> kafkaTemplate,
            ObjectMapper objectMapper,
            ProcessRoleProperties processRoleProperties,
            ObjectProvider<PlatformTransactionManager> transactionManagerProvider,
            ObjectProvider<SchedulerMetrics> schedulerMetricsProvider,
            @Value("${monitor.outbox.batch-size:100}") int batchSize,
            @Value("${monitor.outbox.max-attempts:10}") int maxAttempts,
            @Value("${monitor.outbox.base-backoff-ms:1000}") long baseBackoffMs,
            @Value("${monitor.outbox.max-backoff-ms:60000}") long maxBackoffMs,
            @Value("${monitor.outbox.send-timeout-ms:5000}") long sendTimeoutMs,
            @Value("${monitor.outbox.cleanup-batch-size:500}") int cleanupBatchSize,
            @Value("${monitor.outbox.retention-days:7}") long retentionDays) {
        this(
                outboxEventRepository,
                kafkaTemplate,
                objectMapper,
                processRoleProperties,
                Clock.systemUTC(),
                batchSize,
                maxAttempts,
                baseBackoffMs,
                maxBackoffMs,
                sendTimeoutMs,
                cleanupBatchSize,
                Duration.ofDays(retentionDays),
                transactionManagerProvider.getIfAvailable(),
                schedulerMetricsProvider.getIfAvailable()
        );
    }

    public OutboxPublisher(
            OutboxEventRepository outboxEventRepository,
            KafkaTemplate<String, String> kafkaTemplate,
            ObjectMapper objectMapper,
            ProcessRoleProperties processRoleProperties,
            Clock clock,
            int batchSize,
            int maxAttempts,
            long baseBackoffMs,
            long maxBackoffMs,
            long sendTimeoutMs,
            int cleanupBatchSize,
            Duration retention) {
        this(
                outboxEventRepository,
                kafkaTemplate,
                objectMapper,
                processRoleProperties,
                clock,
                batchSize,
                maxAttempts,
                baseBackoffMs,
                maxBackoffMs,
                sendTimeoutMs,
                cleanupBatchSize,
                retention,
                null,
                null
        );
    }

    public OutboxPublisher(
            OutboxEventRepository outboxEventRepository,
            KafkaTemplate<String, String> kafkaTemplate,
            ObjectMapper objectMapper,
            ProcessRoleProperties processRoleProperties,
            Clock clock,
            int batchSize,
            int maxAttempts,
            long baseBackoffMs,
            long maxBackoffMs,
            long sendTimeoutMs,
            int cleanupBatchSize,
            Duration retention,
            PlatformTransactionManager transactionManager,
            SchedulerMetrics schedulerMetrics) {
        this.outboxEventRepository = outboxEventRepository;
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
        this.processRoleProperties = processRoleProperties;
        this.clock = clock;
        this.batchSize = Math.max(1, Math.min(batchSize, 100));
        this.maxAttempts = Math.max(1, maxAttempts);
        this.baseBackoffMs = Math.max(100L, baseBackoffMs);
        this.maxBackoffMs = Math.max(this.baseBackoffMs, maxBackoffMs);
        this.sendTimeoutMs = Math.max(100L, sendTimeoutMs);
        this.cleanupBatchSize = Math.max(1, cleanupBatchSize);
        this.retention = retention;
        if (transactionManager != null) {
            // PostgreSQL rejects SELECT ... FOR UPDATE SKIP LOCKED inside read-only transactions.
            this.readTx = new TransactionTemplate(transactionManager);
            this.writeTx = new TransactionTemplate(transactionManager);
        } else {
            this.readTx = null;
            this.writeTx = null;
        }
        this.schedulerMetrics = schedulerMetrics;
    }

    @Scheduled(fixedDelayString = "${monitor.outbox.poll-interval-ms:300}")
    public int pollAndPublish() {
        if (!processRoleProperties.isOutboxEnabled()) {
            return 0;
        }
        if (!pollLock.tryLock()) {
            return 0;
        }
        try {
            Instant now = clock.instant();
            ClaimedBatch claimed = executeRead(() -> {
                List<OutboxEvent> events = outboxEventRepository.claimPendingBatch(now, batchSize);
                long backlog = outboxEventRepository.countByStatus(OutboxEvent.STATUS_PENDING);
                return new ClaimedBatch(events, backlog);
            });
            if (claimed == null || claimed.events().isEmpty()) {
                recordBacklog(claimed == null ? 0L : claimed.backlog());
                return 0;
            }

            int publishedCount = 0;
            // Preserve per-aggregate ordering within a claimed batch if an earlier event fails.
            Set<UUID> blockedAggregateIds = new HashSet<>();
            List<OutboxEvent> modifiedEvents = new ArrayList<>();

            for (OutboxEvent event : claimed.events()) {
                if (!OutboxEvent.STATUS_PENDING.equals(event.getStatus())) {
                    continue;
                }
                UUID aggregateId = event.getAggregateId();
                if (blockedAggregateIds.contains(aggregateId)) {
                    continue;
                }

                try {
                    String serializedPayload = objectMapper.writeValueAsString(event.getPayload());
                    String key = aggregateId.toString();
                    kafkaTemplate.send(event.getTopic(), key, serializedPayload)
                            .get(sendTimeoutMs, TimeUnit.MILLISECONDS);
                    event.markPublished(clock.instant());
                    modifiedEvents.add(event);
                    publishedCount++;
                    recordPublishSuccess();
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    log.warn(
                            "Outbox publisher interrupted while sending event {} (aggregateId={}, version={}); flushing {} completed updates",
                            event.getId(),
                            aggregateId,
                            event.getAggregateVersion(),
                            modifiedEvents.size()
                    );
                    break;
                } catch (Exception ex) {
                    blockedAggregateIds.add(aggregateId);
                    handleFailure(event, ex, clock.instant());
                    modifiedEvents.add(event);
                }
            }

            if (!modifiedEvents.isEmpty()) {
                Long remainingBacklog = executeWrite(() -> {
                    outboxEventRepository.saveAll(modifiedEvents);
                    return outboxEventRepository.countByStatus(OutboxEvent.STATUS_PENDING);
                });
                if (remainingBacklog != null) {
                    recordBacklog(remainingBacklog);
                }
            } else {
                recordBacklog(claimed.backlog());
            }
            return publishedCount;
        } finally {
            pollLock.unlock();
        }
    }

    @Scheduled(fixedDelayString = "${monitor.outbox.cleanup-interval-ms:3600000}")
    public int cleanupPublishedEvents() {
        if (!processRoleProperties.isOutboxEnabled()) {
            return 0;
        }
        Instant cutoff = clock.instant().minus(retention);
        int totalDeleted = 0;
        for (int batch = 0; batch < DEFAULT_MAX_CLEANUP_BATCHES; batch++) {
            Integer deletedObj = executeWrite(() -> outboxEventRepository.deletePublishedOlderThan(cutoff, cleanupBatchSize));
            int deleted = deletedObj == null ? 0 : deletedObj;
            totalDeleted += deleted;
            if (deleted < cleanupBatchSize) {
                break;
            }
        }
        if (totalDeleted > 0) {
            log.info("Cleaned up {} published outbox events older than {}", totalDeleted, cutoff);
        }
        return totalDeleted;
    }

    private void handleFailure(OutboxEvent event, Exception ex, Instant now) {
        int nextRetryCount = event.getRetryCount() + 1;
        String sanitizedError = sanitizeError(ex);

        if (nextRetryCount >= maxAttempts) {
            event.markFailed(nextRetryCount, sanitizedError);
            recordPublishFailure();
            log.error(
                    "OPERATIONAL ALERT: Outbox event {} (aggregateId={}, version={}, topic={}) marked FAILED after {} attempts: {}",
                    event.getId(),
                    event.getAggregateId(),
                    event.getAggregateVersion(),
                    event.getTopic(),
                    nextRetryCount,
                    sanitizedError
            );
            return;
        }

        long backoffMs = computeBackoffMs(nextRetryCount);
        Instant nextAttemptAt = now.plusMillis(backoffMs);
        event.markRetry(nextRetryCount, nextAttemptAt, sanitizedError);
        recordPublishRetry();
        log.warn(
                "Outbox publish failed for event {} (aggregateId={}, version={}, attempt={}/{}), next retry at {}: {}",
                event.getId(),
                event.getAggregateId(),
                event.getAggregateVersion(),
                nextRetryCount,
                maxAttempts,
                nextAttemptAt,
                sanitizedError
        );
    }

    long computeBackoffMs(int attemptNumber) {
        if (baseBackoffMs >= maxBackoffMs) {
            return maxBackoffMs;
        }
        int exponent = Math.max(0, Math.min(attemptNumber - 1, 20));
        long multiplier = 1L << exponent;
        if (baseBackoffMs > maxBackoffMs / multiplier) {
            return maxBackoffMs;
        }
        return baseBackoffMs * multiplier;
    }

    private <T> T executeRead(Supplier<T> action) {
        if (readTx == null) {
            return action.get();
        }
        return readTx.execute(status -> action.get());
    }

    private <T> T executeWrite(Supplier<T> action) {
        if (writeTx == null) {
            return action.get();
        }
        return writeTx.execute(status -> action.get());
    }

    private void recordBacklog(long pendingCount) {
        if (schedulerMetrics != null) {
            schedulerMetrics.setOutboxBacklog(pendingCount);
        }
    }

    private void recordPublishSuccess() {
        if (schedulerMetrics != null) {
            schedulerMetrics.incrementOutboxPublishSuccess();
        }
    }

    private void recordPublishRetry() {
        if (schedulerMetrics != null) {
            schedulerMetrics.incrementOutboxPublishRetry();
        }
    }

    private void recordPublishFailure() {
        if (schedulerMetrics != null) {
            schedulerMetrics.incrementOutboxPublishFailure();
        }
    }

    private record ClaimedBatch(List<OutboxEvent> events, long backlog) {
    }

    private static String sanitizeError(Exception ex) {
        String type = ex.getClass().getSimpleName();
        String msg = ex.getMessage();
        if (msg == null || msg.isBlank()) {
            return type;
        }
        String cleaned = msg.replace('\r', ' ').replace('\n', ' ').trim();
        String combined = type + ": " + cleaned;
        return combined.length() > 1000 ? combined.substring(0, 1000) : combined;
    }
}
