package com.example.UrlMonitor.result;

import com.example.UrlMonitor.common.ProcessRoleProperties;
import com.example.UrlMonitor.observability.ResultProcessorMetrics;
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
import java.util.function.IntConsumer;

/**
 * Scheduled batched retention cleanup for {@code monitor_request_results} (R-4) and published
 * {@code incident_notification_outbox} rows.
 */
@Component
@Profile("!test")
public class ResultRetentionJob {

    private static final Logger log = LoggerFactory.getLogger(ResultRetentionJob.class);

    public static final int DEFAULT_MAX_CLEANUP_BATCHES = 50;

    static final String DELETE_RESULTS_BATCH_SQL = """
            DELETE FROM monitor_request_results
            WHERE id IN (
                SELECT id FROM monitor_request_results
                WHERE checked_at < ?
                ORDER BY checked_at ASC
                LIMIT ?
                FOR UPDATE SKIP LOCKED
            )
            """;

    static final String DELETE_OUTBOX_BATCH_SQL = """
            DELETE FROM incident_notification_outbox
            WHERE id IN (
                SELECT id FROM incident_notification_outbox
                WHERE published_at IS NOT NULL
                  AND published_at < ?
                ORDER BY published_at ASC
                LIMIT ?
                FOR UPDATE SKIP LOCKED
            )
            """;

    private final JdbcTemplate jdbcTemplate;
    private final ResultProperties resultProperties;
    private final ProcessRoleProperties processRoleProperties;
    private final ResultProcessorMetrics metrics;
    private final Clock clock;

    @Autowired
    public ResultRetentionJob(
            JdbcTemplate jdbcTemplate,
            ResultProperties resultProperties,
            ProcessRoleProperties processRoleProperties,
            ObjectProvider<ResultProcessorMetrics> metricsProvider) {
        this(
                jdbcTemplate,
                resultProperties,
                processRoleProperties,
                metricsProvider.getIfAvailable(),
                Clock.systemUTC()
        );
    }

    public ResultRetentionJob(
            JdbcTemplate jdbcTemplate,
            ResultProperties resultProperties,
            ProcessRoleProperties processRoleProperties,
            ResultProcessorMetrics metrics,
            Clock clock) {
        this.jdbcTemplate = Objects.requireNonNull(jdbcTemplate, "jdbcTemplate must not be null");
        this.resultProperties = Objects.requireNonNull(resultProperties, "resultProperties must not be null");
        this.processRoleProperties = Objects.requireNonNull(
                processRoleProperties, "processRoleProperties must not be null");
        this.metrics = metrics;
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
    }

    @Scheduled(
            fixedDelayString = "${monitor.result.retention-cleanup-interval-ms:3600000}",
            initialDelayString = "${monitor.result.retention-initial-delay-ms:60000}"
    )
    public void runRetentionCleanup() {
        if (!processRoleProperties.isResultEnabled()) {
            return;
        }
        Instant now = clock.instant();
        int deleteBatchSize = resultProperties.getRetentionDeleteBatchSize();

        Instant resultsCutoff = now.minus(Duration.ofDays(resultProperties.getRetentionDays()));
        long deletedResults = 0L;
        try {
            deletedResults = pruneResultsOlderThan(resultsCutoff, deleteBatchSize, DEFAULT_MAX_CLEANUP_BATCHES);
        } catch (Exception ex) {
            log.warn("Retention cleanup failed while pruning check results (cutoff={}): {}",
                    resultsCutoff, ex.getMessage(), ex);
        }

        Instant outboxCutoff = now.minus(Duration.ofDays(resultProperties.getOutboxRetentionDays()));
        long deletedOutbox = 0L;
        try {
            deletedOutbox = pruneOutboxOlderThan(outboxCutoff, deleteBatchSize, DEFAULT_MAX_CLEANUP_BATCHES);
        } catch (Exception ex) {
            log.warn("Retention cleanup failed while pruning notification outbox rows (cutoff={}): {}",
                    outboxCutoff, ex.getMessage(), ex);
        }

        if (deletedResults > 0 || deletedOutbox > 0) {
            log.info("Retention cleanup pruned {} check results (cutoff={}) and {} published notification outbox rows (cutoff={})",
                    deletedResults, resultsCutoff, deletedOutbox, outboxCutoff);
        }
    }

    public long pruneResultsOlderThan(Instant cutoff, int batchSize) {
        return pruneResultsOlderThan(cutoff, batchSize, Integer.MAX_VALUE);
    }

    public long pruneResultsOlderThan(Instant cutoff, int batchSize, int maxBatches) {
        Objects.requireNonNull(cutoff, "cutoff must not be null");
        if (batchSize < 1) {
            throw new IllegalArgumentException("batchSize must be >= 1");
        }
        if (maxBatches < 1) {
            throw new IllegalArgumentException("maxBatches must be >= 1");
        }
        return pruneInBatches(
                DELETE_RESULTS_BATCH_SQL,
                cutoff,
                batchSize,
                maxBatches,
                deleted -> {
                    if (metrics != null) {
                        metrics.incrementRetentionDeleted(deleted);
                    }
                }
        );
    }

    public long pruneOutboxOlderThan(Instant cutoff, int batchSize) {
        return pruneOutboxOlderThan(cutoff, batchSize, Integer.MAX_VALUE);
    }

    public long pruneOutboxOlderThan(Instant cutoff, int batchSize, int maxBatches) {
        Objects.requireNonNull(cutoff, "cutoff must not be null");
        if (batchSize < 1) {
            throw new IllegalArgumentException("batchSize must be >= 1");
        }
        if (maxBatches < 1) {
            throw new IllegalArgumentException("maxBatches must be >= 1");
        }
        return pruneInBatches(DELETE_OUTBOX_BATCH_SQL, cutoff, batchSize, maxBatches, null);
    }

    private long pruneInBatches(
            String sql,
            Instant cutoff,
            int batchSize,
            int maxBatches,
            IntConsumer onBatchDeleted) {
        OffsetDateTime cutoffOdt = OffsetDateTime.ofInstant(cutoff, ZoneOffset.UTC);
        long totalDeleted = 0L;
        for (int batch = 0; batch < maxBatches; batch++) {
            int deleted = jdbcTemplate.update(sql, cutoffOdt, batchSize);
            if (deleted <= 0) {
                break;
            }
            if (onBatchDeleted != null) {
                onBatchDeleted.accept(deleted);
            }
            totalDeleted += deleted;
            if (deleted < batchSize) {
                break;
            }
        }
        return totalDeleted;
    }
}
