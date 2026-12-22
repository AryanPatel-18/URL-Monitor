package com.example.UrlMonitor.notification;

import com.example.UrlMonitor.messaging.NotificationEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Clock;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * Short-transaction {@link JdbcTemplate} persistence and idempotency claim store for
 * {@code notification_logs} (Phase 6: N-2, N-3, N-5, N-6, N-7).
 *
 * <p>All database locks and mutations run inside bounded read-write {@link TransactionTemplate}
 * transactions that complete strictly before SMTP network I/O begins.
 */
@Component
@Profile("!test")
public class NotificationLogStore {

    private static final Logger log = LoggerFactory.getLogger(NotificationLogStore.class);
    private static final String SQLSTATE_FOREIGN_KEY_VIOLATION = "23503";
    private static final String UNVERIFIED_SKIP_MESSAGE = "Recipient email is not verified";
    private static final Set<String> TERMINAL_STATUSES = Set.of(
            NotificationLog.STATUS_SENT,
            NotificationLog.STATUS_DEAD_LETTER,
            NotificationLog.STATUS_SKIPPED
    );

    static final String LOAD_CONTEXT_SQL = """
            SELECT u.email,
                   u.email_verified,
                   m.user_id AS owner_user_id,
                   m.name AS monitor_name,
                   m.url AS monitor_url,
                   mr.id AS monitor_request_id,
                   mr.name AS request_name,
                   mr.path AS request_path,
                   mr.request_method,
                   i.started_at,
                   i.resolved_at,
                   i.failure_count
            FROM incidents i
            JOIN monitor_requests mr ON mr.id = i.monitor_request_id
            JOIN monitors m ON m.id = mr.monitor_id
            JOIN users u ON u.id = m.user_id
            WHERE i.id = ?
            """;

    static final String FIND_DELIVERY_STATUS_SQL = """
            SELECT delivery_status
            FROM notification_logs
            WHERE incident_id = ?
              AND notification_type = ?
            """;

    static final String INSERT_CLAIM_SQL = """
            INSERT INTO notification_logs (
                id, event_id, incident_id, user_id, notification_type,
                delivery_status, attempt_count, next_attempt_at
            ) VALUES (?, ?, ?, ?, ?, 'PENDING', 1, now() + (? * interval '1 second'))
            ON CONFLICT DO NOTHING
            RETURNING id, attempt_count
            """;

    static final String FIND_BY_EVENT_ID_SQL = """
            SELECT id, incident_id, notification_type, delivery_status
            FROM notification_logs
            WHERE event_id = ?
            """;

    static final String RECLAIM_FOR_DELIVERY_SQL = """
            UPDATE notification_logs
            SET delivery_status = 'PENDING',
                attempt_count = attempt_count + 1,
                next_attempt_at = now() + (? * interval '1 second'),
                error_message = NULL
            WHERE incident_id = ?
              AND notification_type = ?
              AND (delivery_status = 'FAILED_RETRYABLE'
                   OR (delivery_status = 'PENDING' AND next_attempt_at <= now()))
            RETURNING id, attempt_count
            """;

    static final String INSERT_SKIPPED_UNVERIFIED_SQL = """
            INSERT INTO notification_logs (
                id, event_id, incident_id, user_id, notification_type,
                delivery_status, attempt_count, error_message, next_attempt_at
            ) VALUES (?, ?, ?, ?, ?, 'SKIPPED', 0, ?, NULL)
            ON CONFLICT DO NOTHING
            RETURNING id
            """;

    static final String UPDATE_SKIPPED_UNVERIFIED_SQL = """
            UPDATE notification_logs
            SET delivery_status = 'SKIPPED',
                error_message = ?,
                next_attempt_at = NULL
            WHERE incident_id = ?
              AND notification_type = ?
              AND delivery_status IN ('PENDING', 'FAILED_RETRYABLE')
            RETURNING id
            """;

    static final String MARK_SENT_SQL = """
            UPDATE notification_logs
            SET delivery_status = 'SENT',
                sent_at = ?,
                next_attempt_at = NULL,
                error_message = NULL
            WHERE id = ?
              AND delivery_status = 'PENDING'
              AND attempt_count = ?
            """;

    static final String MARK_FAILED_RETRYABLE_SQL = """
            UPDATE notification_logs
            SET delivery_status = 'FAILED_RETRYABLE',
                next_attempt_at = ?,
                error_message = ?
            WHERE id = ?
              AND delivery_status = 'PENDING'
              AND attempt_count = ?
            """;

    static final String MARK_DEAD_LETTER_SQL = """
            UPDATE notification_logs
            SET delivery_status = 'DEAD_LETTER',
                next_attempt_at = NULL,
                error_message = ?
            WHERE id = ?
              AND delivery_status = 'PENDING'
              AND attempt_count = ?
            """;

    public enum ClaimStatus {
        CLAIMED,
        ALREADY_TERMINAL,
        ACTIVE_LEASE_IN_FLIGHT,
        CONFLICTING_EVENT_ID,
        DELETED_ENTITY
    }

    public record ClaimResult(
            ClaimStatus status,
            UUID logId,
            int attemptCount,
            String terminalStatus
    ) {
        public static ClaimResult claimed(UUID logId, int attemptCount) {
            return new ClaimResult(ClaimStatus.CLAIMED, logId, attemptCount, null);
        }

        public static ClaimResult alreadyTerminal(String terminalStatus) {
            return new ClaimResult(ClaimStatus.ALREADY_TERMINAL, null, 0, terminalStatus);
        }

        public static ClaimResult activeLeaseInFlight() {
            return new ClaimResult(ClaimStatus.ACTIVE_LEASE_IN_FLIGHT, null, 0, null);
        }

        public static ClaimResult conflictingEventId() {
            return new ClaimResult(ClaimStatus.CONFLICTING_EVENT_ID, null, 0, null);
        }

        public static ClaimResult deletedEntity() {
            return new ClaimResult(ClaimStatus.DELETED_ENTITY, null, 0, null);
        }
    }

    public enum SkipOutcome {
        SKIPPED,
        ALREADY_TERMINAL,
        CONFLICTING_EVENT_ID,
        DELETED_ENTITY
    }

    private record ClaimedRow(UUID id, int attemptCount) {
    }

    private record EventIdMatch(UUID id, UUID incidentId, String notificationType, String deliveryStatus) {
    }

    private final JdbcTemplate jdbcTemplate;
    private final TransactionTemplate transactionTemplate;
    private final Clock clock;

    @Autowired
    public NotificationLogStore(
            JdbcTemplate jdbcTemplate,
            PlatformTransactionManager transactionManager) {
        this(
                jdbcTemplate,
                createTransactionTemplate(Objects.requireNonNull(
                        transactionManager, "transactionManager must not be null")),
                Clock.systemUTC()
        );
    }

    NotificationLogStore(
            JdbcTemplate jdbcTemplate,
            TransactionTemplate transactionTemplate,
            Clock clock) {
        this.jdbcTemplate = Objects.requireNonNull(jdbcTemplate, "jdbcTemplate must not be null");
        this.transactionTemplate = transactionTemplate;
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
    }

    private static TransactionTemplate createTransactionTemplate(PlatformTransactionManager transactionManager) {
        // Never set readOnly=true: PostgreSQL rejects mutations/locks inside read-only transactions.
        return new TransactionTemplate(transactionManager);
    }

    /**
     * Loads email recipient, monitor/request metadata, and incident details by joining
     * {@code incidents -> monitor_requests -> monitors -> users}.
     */
    public Optional<EmailSender.NotificationContext> loadContext(NotificationEvent event) {
        Objects.requireNonNull(event, "event must not be null");
        List<EmailSender.NotificationContext> rows = jdbcTemplate.query(
                LOAD_CONTEXT_SQL,
                (rs, rowNum) -> mapNotificationContext(rs, event),
                event.incidentId()
        );
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.getFirst());
    }

    /**
     * Fast non-mutating delivery status lookup used by {@link NotificationRetryConsumer} before
     * waiting on retry backoff.
     */
    public Optional<String> findDeliveryStatus(UUID incidentId, String notificationType) {
        if (incidentId == null || notificationType == null || notificationType.isBlank()) {
            return Optional.empty();
        }
        List<String> rows = jdbcTemplate.query(
                FIND_DELIVERY_STATUS_SQL,
                (rs, rowNum) -> rs.getString("delivery_status"),
                incidentId,
                notificationType
        );
        return rows.isEmpty() ? Optional.empty() : Optional.ofNullable(rows.getFirst());
    }

    /**
     * Atomically claims or reclaims a {@code notification_logs} row inside a short read-write
     * transaction, guarding against dual unique constraints, FK cascades, and {@code READ COMMITTED}
     * concurrent transitions.
     */
    public ClaimResult claimForDelivery(NotificationEvent event, long claimLeaseSeconds) {
        Objects.requireNonNull(event, "event must not be null");
        long effectiveLeaseSeconds = Math.max(1L, claimLeaseSeconds);

        return inTransaction(txStatus -> {
            List<ClaimedRow> inserted;
            try {
                inserted = jdbcTemplate.query(
                        INSERT_CLAIM_SQL,
                        (rs, rowNum) -> new ClaimedRow(
                                getUuid(rs, "id"),
                                rs.getInt("attempt_count")
                        ),
                        UUID.randomUUID(),
                        event.eventId(),
                        event.incidentId(),
                        event.userId(),
                        event.notificationType(),
                        effectiveLeaseSeconds
                );
            } catch (DataIntegrityViolationException ex) {
                if (isForeignKeyViolation(ex)) {
                    markRollbackOnly(txStatus);
                    return ClaimResult.deletedEntity();
                }
                throw ex;
            }

            if (!inserted.isEmpty()) {
                ClaimedRow row = inserted.getFirst();
                return ClaimResult.claimed(row.id(), row.attemptCount());
            }

            Optional<EventIdMatch> eventConflict = findByEventId(event.eventId());
            if (eventConflict.isPresent()) {
                EventIdMatch match = eventConflict.get();
                if (!event.incidentId().equals(match.incidentId())
                        || !event.notificationType().equals(match.notificationType())) {
                    return ClaimResult.conflictingEventId();
                }
            }

            List<ClaimedRow> reclaimed = jdbcTemplate.query(
                    RECLAIM_FOR_DELIVERY_SQL,
                    (rs, rowNum) -> new ClaimedRow(
                            getUuid(rs, "id"),
                            rs.getInt("attempt_count")
                    ),
                    effectiveLeaseSeconds,
                    event.incidentId(),
                    event.notificationType()
            );

            if (!reclaimed.isEmpty()) {
                ClaimedRow row = reclaimed.getFirst();
                return ClaimResult.claimed(row.id(), row.attemptCount());
            }

            Optional<String> currentStatusOpt = findDeliveryStatus(event.incidentId(), event.notificationType());
            if (currentStatusOpt.isEmpty()) {
                return ClaimResult.deletedEntity();
            }

            String currentStatus = currentStatusOpt.get();
            if (TERMINAL_STATUSES.contains(currentStatus)) {
                return ClaimResult.alreadyTerminal(currentStatus);
            }

            // Under PostgreSQL READ COMMITTED, a concurrent worker may transition PENDING -> FAILED_RETRYABLE
            // between Step 3 and Step 4; treat both PENDING and FAILED_RETRYABLE here as active/in-flight
            // contention so the caller retries cleanly instead of dropping.
            return ClaimResult.activeLeaseInFlight();
        });
    }

    /**
     * Records a {@code SKIPPED} row with {@code attempt_count = 0} when the recipient email is unverified.
     */
    public SkipOutcome recordSkippedUnverified(NotificationEvent event) {
        Objects.requireNonNull(event, "event must not be null");
        return inTransaction(txStatus -> {
            List<UUID> inserted;
            try {
                inserted = jdbcTemplate.query(
                        INSERT_SKIPPED_UNVERIFIED_SQL,
                        (rs, rowNum) -> getUuid(rs, "id"),
                        UUID.randomUUID(),
                        event.eventId(),
                        event.incidentId(),
                        event.userId(),
                        event.notificationType(),
                        UNVERIFIED_SKIP_MESSAGE
                );
            } catch (DataIntegrityViolationException ex) {
                if (isForeignKeyViolation(ex)) {
                    markRollbackOnly(txStatus);
                    return SkipOutcome.DELETED_ENTITY;
                }
                throw ex;
            }

            if (!inserted.isEmpty()) {
                return SkipOutcome.SKIPPED;
            }

            Optional<EventIdMatch> eventConflict = findByEventId(event.eventId());
            if (eventConflict.isPresent()) {
                EventIdMatch match = eventConflict.get();
                if (!event.incidentId().equals(match.incidentId())
                        || !event.notificationType().equals(match.notificationType())) {
                    return SkipOutcome.CONFLICTING_EVENT_ID;
                }
            }

            List<UUID> updated = jdbcTemplate.query(
                    UPDATE_SKIPPED_UNVERIFIED_SQL,
                    (rs, rowNum) -> getUuid(rs, "id"),
                    UNVERIFIED_SKIP_MESSAGE,
                    event.incidentId(),
                    event.notificationType()
            );
            if (!updated.isEmpty()) {
                return SkipOutcome.SKIPPED;
            }

            Optional<String> currentStatusOpt = findDeliveryStatus(event.incidentId(), event.notificationType());
            if (currentStatusOpt.isEmpty()) {
                return SkipOutcome.DELETED_ENTITY;
            }
            return SkipOutcome.ALREADY_TERMINAL;
        });
    }

    public boolean markSent(UUID logId, int expectedAttemptCount) {
        Objects.requireNonNull(logId, "logId must not be null");
        OffsetDateTime sentAt = OffsetDateTime.ofInstant(clock.instant(), ZoneOffset.UTC);
        int updated = inTransaction(txStatus -> jdbcTemplate.update(MARK_SENT_SQL, ps -> {
            ps.setObject(1, sentAt, Types.TIMESTAMP_WITH_TIMEZONE);
            ps.setObject(2, logId);
            ps.setInt(3, expectedAttemptCount);
        }));
        if (updated == 0) {
            log.warn("Skipped markSent for logId={} expectedAttemptCount={} because row was no longer in PENDING state or lease was superseded",
                    logId, expectedAttemptCount);
            return false;
        }
        return true;
    }

    public boolean markFailedRetryable(UUID logId, int expectedAttemptCount, Instant nextAttemptAt, String sanitizedError) {
        Objects.requireNonNull(logId, "logId must not be null");
        Instant effectiveNext = nextAttemptAt != null ? nextAttemptAt : clock.instant();
        OffsetDateTime nextAttemptOdt = OffsetDateTime.ofInstant(effectiveNext, ZoneOffset.UTC);
        String cleanError = stripNul(sanitizedError);
        int updated = inTransaction(txStatus -> jdbcTemplate.update(MARK_FAILED_RETRYABLE_SQL, ps -> {
            ps.setObject(1, nextAttemptOdt, Types.TIMESTAMP_WITH_TIMEZONE);
            ps.setObject(2, cleanError, Types.VARCHAR);
            ps.setObject(3, logId);
            ps.setInt(4, expectedAttemptCount);
        }));
        if (updated == 0) {
            log.warn("Skipped markFailedRetryable for logId={} expectedAttemptCount={} because row was no longer in PENDING state or lease was superseded",
                    logId, expectedAttemptCount);
            return false;
        }
        return true;
    }

    public boolean markDeadLetter(UUID logId, int expectedAttemptCount, String sanitizedError) {
        Objects.requireNonNull(logId, "logId must not be null");
        String cleanError = stripNul(sanitizedError);
        int updated = inTransaction(txStatus -> jdbcTemplate.update(MARK_DEAD_LETTER_SQL, ps -> {
            ps.setObject(1, cleanError, Types.VARCHAR);
            ps.setObject(2, logId);
            ps.setInt(3, expectedAttemptCount);
        }));
        if (updated == 0) {
            log.warn("Skipped markDeadLetter for logId={} expectedAttemptCount={} because row was no longer in PENDING state or lease was superseded",
                    logId, expectedAttemptCount);
            return false;
        }
        return true;
    }

    private Optional<EventIdMatch> findByEventId(UUID eventId) {
        List<EventIdMatch> rows = jdbcTemplate.query(
                FIND_BY_EVENT_ID_SQL,
                (rs, rowNum) -> new EventIdMatch(
                        getUuid(rs, "id"),
                        getUuid(rs, "incident_id"),
                        rs.getString("notification_type"),
                        rs.getString("delivery_status")
                ),
                eventId
        );
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.getFirst());
    }

    private <T> T inTransaction(TransactionCallback<T> callback) {
        if (transactionTemplate != null) {
            return transactionTemplate.execute(callback);
        }
        return callback.doInTransaction(null);
    }

    private static void markRollbackOnly(TransactionStatus txStatus) {
        if (txStatus != null) {
            txStatus.setRollbackOnly();
        }
    }

    private static EmailSender.NotificationContext mapNotificationContext(ResultSet rs, NotificationEvent event)
            throws SQLException {
        int incidentFailureCount = Math.max(0, rs.getInt("failure_count"));
        Integer effectiveFailureCount = event.failureCount() != null
                ? event.failureCount()
                : incidentFailureCount;

        return new EmailSender.NotificationContext(
                event.eventId(),
                event.incidentId(),
                getUuid(rs, "monitor_request_id"),
                getUuid(rs, "owner_user_id"),
                event.notificationType(),
                event.occurredAt(),
                effectiveFailureCount,
                rs.getString("email"),
                rs.getBoolean("email_verified"),
                rs.getString("monitor_name"),
                rs.getString("monitor_url"),
                rs.getString("request_name"),
                rs.getString("request_path"),
                rs.getString("request_method"),
                getInstant(rs, "started_at"),
                getInstant(rs, "resolved_at"),
                incidentFailureCount
        );
    }

    private static UUID getUuid(ResultSet rs, String column) throws SQLException {
        return rs.getObject(column, UUID.class);
    }

    private static Instant getInstant(ResultSet rs, String column) throws SQLException {
        OffsetDateTime odt = rs.getObject(column, OffsetDateTime.class);
        if (odt != null) {
            return odt.toInstant();
        }
        Timestamp ts = rs.getTimestamp(column);
        return ts != null ? ts.toInstant() : null;
    }

    private static String stripNul(String value) {
        return value == null ? null : value.replace("\0", "");
    }

    static boolean isForeignKeyViolation(Throwable ex) {
        Throwable current = ex;
        int depth = 0;
        while (current != null && depth < 32) {
            if (current instanceof SQLException sqlEx) {
                if (SQLSTATE_FOREIGN_KEY_VIOLATION.equals(sqlEx.getSQLState())) {
                    return true;
                }
                SQLException next = sqlEx.getNextException();
                while (next != null && depth < 32) {
                    if (SQLSTATE_FOREIGN_KEY_VIOLATION.equals(next.getSQLState())) {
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
}
