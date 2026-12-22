package com.example.UrlMonitor.notification;

import com.example.UrlMonitor.common.ProcessRoleProperties;
import com.example.UrlMonitor.observability.NotificationMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Objects;

/**
 * Scheduled batched retention cleanup for terminal {@code notification_logs} rows (Phase 8: C-8 Option A).
 *
 * <p>Deletes only terminal statuses ({@code SENT}, {@code SKIPPED}, {@code DEAD_LETTER}) older than
 * {@link NotificationProperties#getRetentionDays()} while preserving active {@code PENDING} and
 * {@code FAILED_RETRYABLE} rows as well as the {@code incidents} table indefinitely.
 */
@Component
@Profile("!test")
public class NotificationRetentionJob {

    private static final Logger log = LoggerFactory.getLogger(NotificationRetentionJob.class);

    public static final int DEFAULT_MAX_CLEANUP_BATCHES = 50;

    static final String DELETE_TERMINAL_LOGS_BATCH_SQL = """
            DELETE FROM notification_logs
            WHERE id IN (
                SELECT id FROM notification_logs
                WHERE delivery_status IN ('SENT', 'SKIPPED', 'DEAD_LETTER')
                  AND updated_at < ?
                ORDER BY updated_at ASC
                LIMIT ?
                FOR UPDATE SKIP LOCKED
            )
            """;

    private final JdbcTemplate jdbcTemplate;
    private final NotificationProperties notificationProperties;
    private final ProcessRoleProperties processRoleProperties;
    private final NotificationMetrics metrics;
    private final Clock clock;

    @Autowired
    public NotificationRetentionJob(
            JdbcTemplate jdbcTemplate,
            NotificationProperties notificationProperties,
            ProcessRoleProperties processRoleProperties,
            ObjectProvider<NotificationMetrics> metricsProvider) {
        this(
                jdbcTemplate,
                notificationProperties,
                processRoleProperties,
                metricsProvider.getIfAvailable(),
                Clock.systemUTC()
        );
    }

    public NotificationRetentionJob(
            JdbcTemplate jdbcTemplate,
            NotificationProperties notificationProperties,
            ProcessRoleProperties processRoleProperties,
            NotificationMetrics metrics,
            Clock clock) {
        this.jdbcTemplate = Objects.requireNonNull(jdbcTemplate, "jdbcTemplate must not be null");
        this.notificationProperties = Objects.requireNonNull(
                notificationProperties, "notificationProperties must not be null");
        this.processRoleProperties = Objects.requireNonNull(
                processRoleProperties, "processRoleProperties must not be null");
        this.metrics = metrics;
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
    }

    @Scheduled(
            fixedDelayString = "${monitor.notification.retention-cleanup-interval-ms:3600000}",
            initialDelayString = "${monitor.notification.retention-initial-delay-ms:60000}"
    )
    public void runRetentionCleanup() {
        if (!processRoleProperties.isNotificationEnabled()) {
            return;
        }
        Instant now = clock.instant();
        int deleteBatchSize = notificationProperties.getRetentionDeleteBatchSize();
        Instant cutoff = now.minus(Duration.ofDays(notificationProperties.getRetentionDays()));
        long deleted = 0L;
        try {
            deleted = pruneTerminalLogsOlderThan(cutoff, deleteBatchSize, DEFAULT_MAX_CLEANUP_BATCHES);
        } catch (Exception ex) {
            log.warn("Retention cleanup failed while pruning terminal notification_logs rows (cutoff={}): {}",
                    cutoff, ex.getMessage(), ex);
        }

        if (deleted > 0) {
            log.info("Retention cleanup pruned {} terminal notification_logs rows (cutoff={})",
                    deleted, cutoff);
        }
    }

    public long pruneTerminalLogsOlderThan(Instant cutoff, int batchSize) {
        return pruneTerminalLogsOlderThan(cutoff, batchSize, Integer.MAX_VALUE);
    }

    public long pruneTerminalLogsOlderThan(Instant cutoff, int batchSize, int maxBatches) {
        Objects.requireNonNull(cutoff, "cutoff must not be null");
        if (batchSize < 1) {
            throw new IllegalArgumentException("batchSize must be >= 1");
        }
        if (maxBatches < 1) {
            throw new IllegalArgumentException("maxBatches must be >= 1");
        }
        return pruneInBatches(cutoff, batchSize, maxBatches);
    }

    private long pruneInBatches(Instant cutoff, int batchSize, int maxBatches) {
        OffsetDateTime cutoffOdt = OffsetDateTime.ofInstant(cutoff, ZoneOffset.UTC);
        long totalDeleted = 0L;
        for (int batch = 0; batch < maxBatches; batch++) {
            int deleted = jdbcTemplate.update(DELETE_TERMINAL_LOGS_BATCH_SQL, cutoffOdt, batchSize);
            if (deleted <= 0) {
                break;
            }
            if (metrics != null) {
                metrics.incrementRetentionDeleted(deleted);
            }
            totalDeleted += deleted;
            if (deleted < batchSize) {
                break;
            }
        }
        return totalDeleted;
    }
}
