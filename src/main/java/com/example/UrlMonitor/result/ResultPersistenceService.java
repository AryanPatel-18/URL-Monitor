package com.example.UrlMonitor.result;

import com.example.UrlMonitor.incident.IncidentNotificationOutboxEntry;
import com.example.UrlMonitor.incident.IncidentStateMachine;
import com.example.UrlMonitor.incident.IncidentStateMachine.ActiveIncident;
import com.example.UrlMonitor.incident.IncidentStateMachine.NotificationDecision;
import com.example.UrlMonitor.incident.IncidentStateMachine.RequestIncidentState;
import com.example.UrlMonitor.incident.IncidentStateMachine.TransitionOutcome;
import com.example.UrlMonitor.incident.NotificationEventProducer;
import com.example.UrlMonitor.messaging.CheckResultEvent;
import com.example.UrlMonitor.observability.ResultProcessorMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.BatchPreparedStatementSetter;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.PreparedStatementSetter;
import org.springframework.jdbc.core.RowCallbackHandler;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * Transactional batch persistence and chronological incident state evaluator for
 * {@link CheckResultEvent} batches (R-1, R-2, R-3, R-6, R-7).
 *
 * <p>Database locks and batch JDBC writes execute inside a bounded {@link TransactionTemplate}
 * transaction; Kafka notification publishing runs strictly post-commit so database connections
 * are never held across broker network I/O.
 */
@Service
@Profile("!test")
public class ResultPersistenceService {

    private static final Logger log = LoggerFactory.getLogger(ResultPersistenceService.class);
    private static final int MAX_ERROR_TYPE_LENGTH = 50;

    static final String LOCK_REQUEST_CONFIGS_SQL = """
            SELECT mr.id, mr.failure_threshold, mr.recovery_threshold, m.user_id
            FROM monitor_requests mr
            JOIN monitors m ON m.id = mr.monitor_id
            WHERE mr.id = ANY(?)
            ORDER BY mr.id
            FOR KEY SHARE OF mr
            """;

    static final String INSERT_RESULT_SQL = """
            INSERT INTO monitor_request_results (
                id, execution_id, monitor_request_id, is_success,
                http_status_code, response_time_ms, error_type, error_message,
                checked_at, completed_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (execution_id) DO NOTHING
            """;

    static final String UPSERT_INCIDENT_STATE_SQL = """
            INSERT INTO monitor_request_incident_state (monitor_request_id)
            VALUES (?)
            ON CONFLICT (monitor_request_id) DO NOTHING
            """;

    static final String LOCK_INCIDENT_STATE_SQL = """
            SELECT monitor_request_id, consecutive_failures, consecutive_successes, last_checked_at
            FROM monitor_request_incident_state
            WHERE monitor_request_id = ANY(?)
            ORDER BY monitor_request_id
            FOR UPDATE
            """;

    static final String LOCK_OPEN_INCIDENTS_SQL = """
            SELECT id, monitor_request_id, started_at, failure_count
            FROM incidents
            WHERE monitor_request_id = ANY(?)
              AND is_resolved = FALSE
            ORDER BY monitor_request_id
            FOR UPDATE
            """;

    static final String UPDATE_EXISTING_INCIDENT_SQL = """
            UPDATE incidents
            SET resolved_at = ?, is_resolved = ?, failure_count = ?
            WHERE id = ?
            """;

    static final String INSERT_NEW_INCIDENT_SQL = """
            INSERT INTO incidents (
                id, monitor_request_id, started_at, resolved_at, is_resolved, failure_count
            ) VALUES (?, ?, ?, ?, ?, ?)
            """;

    static final String UPDATE_INCIDENT_STATE_SQL = """
            UPDATE monitor_request_incident_state
            SET consecutive_failures = ?, consecutive_successes = ?, last_checked_at = ?
            WHERE monitor_request_id = ?
            """;

    static final String INSERT_NOTIFICATION_OUTBOX_SQL = """
            INSERT INTO incident_notification_outbox (
                id, incident_id, monitor_request_id, user_id,
                notification_type, occurred_at, failure_count, next_attempt_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, now() + interval '15 seconds')
            ON CONFLICT (id) DO NOTHING
            """;

    // Lowercase UUID string order matches PostgreSQL unsigned 128-bit uuid ordering.
    private static final Comparator<UUID> POSTGRES_UUID_ORDER = Comparator.comparing(UUID::toString);

    private static final Comparator<CheckResultEvent> CHRONOLOGICAL_EVENT_ORDER = Comparator
            .comparing(CheckResultEvent::checkedAt)
            .thenComparing(CheckResultEvent::completedAt, Comparator.nullsLast(Comparator.naturalOrder()))
            .thenComparing(CheckResultEvent::executionId);

    private final JdbcTemplate jdbcTemplate;
    private final TransactionTemplate transactionTemplate;
    private final IncidentStateMachine incidentStateMachine;
    private final NotificationEventProducer notificationEventProducer;
    private final ResultProperties resultProperties;
    private final ResultProcessorMetrics metrics;

    @Autowired
    public ResultPersistenceService(
            JdbcTemplate jdbcTemplate,
            PlatformTransactionManager transactionManager,
            IncidentStateMachine incidentStateMachine,
            NotificationEventProducer notificationEventProducer,
            ResultProperties resultProperties,
            ObjectProvider<ResultProcessorMetrics> metricsProvider) {
        this(
                jdbcTemplate,
                new TransactionTemplate(Objects.requireNonNull(
                        transactionManager, "transactionManager must not be null")),
                incidentStateMachine,
                notificationEventProducer,
                resultProperties,
                metricsProvider.getIfAvailable()
        );
    }

    public ResultPersistenceService(
            JdbcTemplate jdbcTemplate,
            TransactionTemplate transactionTemplate,
            IncidentStateMachine incidentStateMachine,
            NotificationEventProducer notificationEventProducer,
            ResultProperties resultProperties,
            ResultProcessorMetrics metrics) {
        this.jdbcTemplate = Objects.requireNonNull(jdbcTemplate, "jdbcTemplate must not be null");
        this.transactionTemplate = Objects.requireNonNull(
                transactionTemplate, "transactionTemplate must not be null");
        this.incidentStateMachine = Objects.requireNonNull(
                incidentStateMachine, "incidentStateMachine must not be null");
        this.notificationEventProducer = Objects.requireNonNull(
                notificationEventProducer, "notificationEventProducer must not be null");
        this.resultProperties = Objects.requireNonNull(resultProperties, "resultProperties must not be null");
        this.metrics = metrics;
    }

    public void processBatch(List<CheckResultEvent> events) {
        if (events == null || events.isEmpty()) {
            return;
        }

        BatchCommitOutcome commitOutcome = transactionTemplate.execute(status -> persistBatchInTx(events));
        if (commitOutcome == null) {
            return;
        }

        if (metrics != null) {
            metrics.incrementInserted(commitOutcome.insertedCount());
            metrics.incrementDuplicates(commitOutcome.duplicateCount());
            metrics.incrementOutOfOrderSkipped(commitOutcome.outOfOrderSkippedCount());
            for (int i = 0; i < commitOutcome.incidentsOpened(); i++) {
                metrics.incrementIncidentOpened();
            }
            for (int i = 0; i < commitOutcome.incidentsResolved(); i++) {
                metrics.incrementIncidentResolved();
            }
        }

        if (!commitOutcome.outboxEntries().isEmpty()) {
            notificationEventProducer.publishOutboxEntries(commitOutcome.outboxEntries());
        }
    }

    private BatchCommitOutcome persistBatchInTx(List<CheckResultEvent> events) {
        Map<UUID, CheckResultEvent> uniqueByExecutionId = new LinkedHashMap<>();
        long intraBatchDuplicates = 0L;

        for (CheckResultEvent event : events) {
            if (event == null || event.executionId() == null
                    || event.monitorRequestId() == null || event.checkedAt() == null) {
                continue;
            }
            CheckResultEvent normalized = normalizeTimestamps(event);
            if (uniqueByExecutionId.putIfAbsent(normalized.executionId(), normalized) != null) {
                intraBatchDuplicates++;
            }
        }

        if (uniqueByExecutionId.isEmpty()) {
            return new BatchCommitOutcome(0L, intraBatchDuplicates, 0L, 0, 0, List.of());
        }

        List<UUID> sortedRequestIds = uniqueByExecutionId.values().stream()
                .map(CheckResultEvent::monitorRequestId)
                .distinct()
                .sorted(POSTGRES_UUID_ORDER)
                .toList();

        Map<UUID, RequestConfigRow> activeRequests = lockAndLoadRequestConfigs(sortedRequestIds);
        if (activeRequests.isEmpty()) {
            log.debug("Skipping {} check results targeting unknown/deleted monitor_requests",
                    uniqueByExecutionId.size());
            return new BatchCommitOutcome(0L, intraBatchDuplicates, 0L, 0, 0, List.of());
        }

        List<CheckResultEvent> validForExistingRequests = new ArrayList<>(uniqueByExecutionId.size());
        int unknownRequestCount = 0;
        for (CheckResultEvent event : uniqueByExecutionId.values()) {
            if (activeRequests.containsKey(event.monitorRequestId())) {
                validForExistingRequests.add(event);
            } else {
                unknownRequestCount++;
            }
        }
        if (unknownRequestCount > 0) {
            log.debug("Skipped {} check results targeting deleted/unknown monitor_requests", unknownRequestCount);
        }
        if (validForExistingRequests.isEmpty()) {
            return new BatchCommitOutcome(0L, intraBatchDuplicates, 0L, 0, 0, List.of());
        }

        validForExistingRequests.sort(Comparator.comparing(e -> e.executionId().toString()));
        BatchInsertResult insertResult = batchInsertResults(validForExistingRequests);
        long totalDuplicates = intraBatchDuplicates + insertResult.dbDuplicates();

        if (insertResult.newlyInsertedEvents().isEmpty()) {
            return new BatchCommitOutcome(0L, totalDuplicates, 0L, 0, 0, List.of());
        }

        Map<UUID, List<CheckResultEvent>> groupedByRequest = new HashMap<>();
        for (CheckResultEvent inserted : insertResult.newlyInsertedEvents()) {
            groupedByRequest.computeIfAbsent(inserted.monitorRequestId(), ignored -> new ArrayList<>())
                    .add(inserted);
        }

        List<UUID> requestsWithNewResults = groupedByRequest.keySet().stream()
                .sorted(POSTGRES_UUID_ORDER)
                .toList();

        for (UUID reqId : requestsWithNewResults) {
            groupedByRequest.get(reqId).sort(CHRONOLOGICAL_EVENT_ORDER);
        }

        upsertIncidentStates(requestsWithNewResults);
        Map<UUID, RequestIncidentState> lockedStates = lockIncidentStates(requestsWithNewResults);
        Map<UUID, ActiveIncident> lockedOpenIncidents = lockOpenIncidents(requestsWithNewResults);

        Map<UUID, IncidentMutation> existingIncidentUpdates = new LinkedHashMap<>();
        Map<UUID, IncidentMutation> newIncidentInserts = new LinkedHashMap<>();
        List<RequestIncidentState> statesToUpdate = new ArrayList<>(requestsWithNewResults.size());
        List<IncidentNotificationOutboxEntry> outboxEntries = new ArrayList<>();
        long outOfOrderSkipped = 0L;
        int incidentsOpened = 0;
        int incidentsResolved = 0;

        for (UUID reqId : requestsWithNewResults) {
            RequestConfigRow config = activeRequests.get(reqId);
            RequestIncidentState currentState = lockedStates.getOrDefault(
                    reqId, new RequestIncidentState(reqId, 0, 0, null));
            ActiveIncident activeIncident = lockedOpenIncidents.get(reqId);
            boolean preExistingOpenIncident = activeIncident != null;
            UUID preExistingIncidentId = preExistingOpenIncident ? activeIncident.id() : null;
            boolean stateChanged = false;

            for (CheckResultEvent event : groupedByRequest.get(reqId)) {
                ActiveIncident beforeIncident = activeIncident;
                TransitionOutcome outcome = incidentStateMachine.apply(
                        currentState,
                        activeIncident,
                        event,
                        config.failureThreshold(),
                        config.recoveryThreshold()
                );

                if (outcome.outOfOrderSkipped()) {
                    outOfOrderSkipped++;
                    continue;
                }

                stateChanged = true;
                currentState = outcome.updatedState();
                activeIncident = outcome.updatedIncident();

                if (outcome.opened()) {
                    incidentsOpened++;
                    IncidentMutation openedMutation = IncidentMutation.opened(
                            activeIncident.id(),
                            reqId,
                            activeIncident.startedAt(),
                            activeIncident.failureCount()
                    );
                    newIncidentInserts.put(activeIncident.id(), openedMutation);
                } else if (outcome.resolved() && beforeIncident != null) {
                    incidentsResolved++;
                    if (preExistingOpenIncident && beforeIncident.id().equals(preExistingIncidentId)) {
                        existingIncidentUpdates.put(beforeIncident.id(), IncidentMutation.resolved(
                                beforeIncident.id(),
                                reqId,
                                beforeIncident.startedAt(),
                                event.checkedAt(),
                                beforeIncident.failureCount()
                        ));
                    } else {
                        IncidentMutation newMut = newIncidentInserts.get(beforeIncident.id());
                        if (newMut != null) {
                            newMut.markResolved(event.checkedAt(), beforeIncident.failureCount());
                        }
                    }
                } else if (activeIncident != null && beforeIncident != null
                        && activeIncident.failureCount() != beforeIncident.failureCount()) {
                    if (preExistingOpenIncident && activeIncident.id().equals(preExistingIncidentId)) {
                        existingIncidentUpdates.put(activeIncident.id(), IncidentMutation.openUpdated(
                                activeIncident.id(),
                                reqId,
                                activeIncident.startedAt(),
                                activeIncident.failureCount()
                        ));
                    } else {
                        IncidentMutation newMut = newIncidentInserts.get(activeIncident.id());
                        if (newMut != null) {
                            newMut.updateFailureCount(activeIncident.failureCount());
                        }
                    }
                }

                for (NotificationDecision decision : outcome.notifications()) {
                    UUID outboxId = IncidentNotificationOutboxEntry.deterministicId(
                            decision.incidentId(), decision.notificationType());
                    outboxEntries.add(new IncidentNotificationOutboxEntry(
                            outboxId,
                            decision.incidentId(),
                            decision.monitorRequestId(),
                            config.userId(),
                            decision.notificationType(),
                            decision.occurredAt(),
                            decision.failureCount()
                    ));
                }
            }

            if (stateChanged) {
                statesToUpdate.add(currentState);
            }
        }

        // Update existing incidents first so resolved rows free the partial unique index
        // one_open_incident_per_request before any new open incident in the same batch is inserted.
        if (!existingIncidentUpdates.isEmpty()) {
            batchUpdateExistingIncidents(new ArrayList<>(existingIncidentUpdates.values()));
        }
        if (!newIncidentInserts.isEmpty()) {
            batchInsertNewIncidents(new ArrayList<>(newIncidentInserts.values()));
        }
        if (!statesToUpdate.isEmpty()) {
            batchUpdateIncidentStates(statesToUpdate);
        }
        if (!outboxEntries.isEmpty()) {
            batchInsertNotificationOutbox(outboxEntries);
        }

        return new BatchCommitOutcome(
                insertResult.newlyInsertedEvents().size(),
                totalDuplicates,
                outOfOrderSkipped,
                incidentsOpened,
                incidentsResolved,
                outboxEntries
        );
    }

    private Map<UUID, RequestConfigRow> lockAndLoadRequestConfigs(List<UUID> sortedRequestIds) {
        Map<UUID, RequestConfigRow> configs = new HashMap<>();
        jdbcTemplate.query(
                LOCK_REQUEST_CONFIGS_SQL,
                uuidArraySetter(sortedRequestIds),
                (RowCallbackHandler) rs -> {
                    UUID id = rs.getObject("id", UUID.class);
                    int failureThreshold = rs.getInt("failure_threshold");
                    int recoveryThreshold = rs.getInt("recovery_threshold");
                    UUID userId = rs.getObject("user_id", UUID.class);
                    configs.put(id, new RequestConfigRow(id, failureThreshold, recoveryThreshold, userId));
                }
        );
        return configs;
    }

    private BatchInsertResult batchInsertResults(List<CheckResultEvent> events) {
        int chunkSize = Math.max(1, resultProperties.getBatchSize());
        List<CheckResultEvent> newlyInserted = new ArrayList<>(events.size());
        long dbDuplicates = 0L;

        for (int start = 0; start < events.size(); start += chunkSize) {
            int end = Math.min(start + chunkSize, events.size());
            List<CheckResultEvent> chunk = events.subList(start, end);
            int[] counts = jdbcTemplate.batchUpdate(INSERT_RESULT_SQL, new BatchPreparedStatementSetter() {
                @Override
                public void setValues(PreparedStatement ps, int i) throws SQLException {
                    CheckResultEvent ev = chunk.get(i);
                    ps.setObject(1, UUID.randomUUID());
                    ps.setObject(2, ev.executionId());
                    ps.setObject(3, ev.monitorRequestId());
                    ps.setBoolean(4, ev.isSuccess());
                    ps.setObject(5, ev.httpStatusCode(), Types.INTEGER);
                    ps.setObject(6, ev.responseTimeMs(), Types.BIGINT);
                    ps.setObject(7, truncateErrorType(ev.errorType()), Types.VARCHAR);
                    ps.setObject(8, sanitizeDbText(ev.errorMessage()), Types.VARCHAR);
                    ps.setObject(9, toUtcOffsetDateTime(ev.checkedAt()), Types.TIMESTAMP_WITH_TIMEZONE);
                    ps.setObject(10, toUtcOffsetDateTime(ev.completedAt()), Types.TIMESTAMP_WITH_TIMEZONE);
                }

                @Override
                public int getBatchSize() {
                    return chunk.size();
                }
            });

            for (int i = 0; i < chunk.size(); i++) {
                int updated = (counts != null && i < counts.length) ? counts[i] : 0;
                if (updated == Statement.SUCCESS_NO_INFO) {
                    throw new IllegalStateException(
                            "PostgreSQL JDBC batch insert returned SUCCESS_NO_INFO; ensure reWriteBatchedInserts is disabled");
                }
                if (updated > 0) {
                    newlyInserted.add(chunk.get(i));
                } else {
                    dbDuplicates++;
                }
            }
        }
        return new BatchInsertResult(newlyInserted, dbDuplicates);
    }

    private void upsertIncidentStates(List<UUID> sortedRequestIds) {
        jdbcTemplate.batchUpdate(UPSERT_INCIDENT_STATE_SQL, new BatchPreparedStatementSetter() {
            @Override
            public void setValues(PreparedStatement ps, int i) throws SQLException {
                ps.setObject(1, sortedRequestIds.get(i));
            }

            @Override
            public int getBatchSize() {
                return sortedRequestIds.size();
            }
        });
    }

    private Map<UUID, RequestIncidentState> lockIncidentStates(List<UUID> sortedRequestIds) {
        Map<UUID, RequestIncidentState> states = new HashMap<>();
        jdbcTemplate.query(
                LOCK_INCIDENT_STATE_SQL,
                uuidArraySetter(sortedRequestIds),
                (RowCallbackHandler) rs -> {
                    UUID reqId = rs.getObject("monitor_request_id", UUID.class);
                    int failures = rs.getInt("consecutive_failures");
                    int successes = rs.getInt("consecutive_successes");
                    OffsetDateTime lastCheckedOdt = rs.getObject("last_checked_at", OffsetDateTime.class);
                    Instant lastCheckedAt = lastCheckedOdt != null ? lastCheckedOdt.toInstant() : null;
                    states.put(reqId, new RequestIncidentState(reqId, failures, successes, lastCheckedAt));
                }
        );
        return states;
    }

    private Map<UUID, ActiveIncident> lockOpenIncidents(List<UUID> sortedRequestIds) {
        Map<UUID, ActiveIncident> openIncidents = new HashMap<>();
        jdbcTemplate.query(
                LOCK_OPEN_INCIDENTS_SQL,
                uuidArraySetter(sortedRequestIds),
                (RowCallbackHandler) rs -> {
                    UUID id = rs.getObject("id", UUID.class);
                    UUID reqId = rs.getObject("monitor_request_id", UUID.class);
                    OffsetDateTime startedOdt = rs.getObject("started_at", OffsetDateTime.class);
                    Instant startedAt = startedOdt != null ? startedOdt.toInstant() : Instant.now();
                    int failureCount = rs.getInt("failure_count");
                    openIncidents.put(reqId, new ActiveIncident(id, startedAt, failureCount));
                }
        );
        return openIncidents;
    }

    private void batchUpdateExistingIncidents(List<IncidentMutation> updates) {
        jdbcTemplate.batchUpdate(UPDATE_EXISTING_INCIDENT_SQL, new BatchPreparedStatementSetter() {
            @Override
            public void setValues(PreparedStatement ps, int i) throws SQLException {
                IncidentMutation m = updates.get(i);
                ps.setObject(1, toUtcOffsetDateTime(m.resolvedAt), Types.TIMESTAMP_WITH_TIMEZONE);
                ps.setBoolean(2, m.resolved);
                ps.setInt(3, m.failureCount);
                ps.setObject(4, m.id);
            }

            @Override
            public int getBatchSize() {
                return updates.size();
            }
        });
    }

    private void batchInsertNewIncidents(List<IncidentMutation> inserts) {
        jdbcTemplate.batchUpdate(INSERT_NEW_INCIDENT_SQL, new BatchPreparedStatementSetter() {
            @Override
            public void setValues(PreparedStatement ps, int i) throws SQLException {
                IncidentMutation m = inserts.get(i);
                ps.setObject(1, m.id);
                ps.setObject(2, m.monitorRequestId);
                ps.setObject(3, toUtcOffsetDateTime(m.startedAt), Types.TIMESTAMP_WITH_TIMEZONE);
                ps.setObject(4, toUtcOffsetDateTime(m.resolvedAt), Types.TIMESTAMP_WITH_TIMEZONE);
                ps.setBoolean(5, m.resolved);
                ps.setInt(6, m.failureCount);
            }

            @Override
            public int getBatchSize() {
                return inserts.size();
            }
        });
    }

    private void batchUpdateIncidentStates(List<RequestIncidentState> states) {
        jdbcTemplate.batchUpdate(UPDATE_INCIDENT_STATE_SQL, new BatchPreparedStatementSetter() {
            @Override
            public void setValues(PreparedStatement ps, int i) throws SQLException {
                RequestIncidentState state = states.get(i);
                ps.setInt(1, state.consecutiveFailures());
                ps.setInt(2, state.consecutiveSuccesses());
                ps.setObject(3, toUtcOffsetDateTime(state.lastCheckedAt()), Types.TIMESTAMP_WITH_TIMEZONE);
                ps.setObject(4, state.monitorRequestId());
            }

            @Override
            public int getBatchSize() {
                return states.size();
            }
        });
    }

    private void batchInsertNotificationOutbox(List<IncidentNotificationOutboxEntry> entries) {
        jdbcTemplate.batchUpdate(INSERT_NOTIFICATION_OUTBOX_SQL, new BatchPreparedStatementSetter() {
            @Override
            public void setValues(PreparedStatement ps, int i) throws SQLException {
                IncidentNotificationOutboxEntry entry = entries.get(i);
                ps.setObject(1, entry.id());
                ps.setObject(2, entry.incidentId());
                ps.setObject(3, entry.monitorRequestId());
                ps.setObject(4, entry.userId());
                ps.setString(5, entry.notificationType());
                ps.setObject(6, toUtcOffsetDateTime(entry.occurredAt()), Types.TIMESTAMP_WITH_TIMEZONE);
                ps.setInt(7, entry.failureCount());
            }

            @Override
            public int getBatchSize() {
                return entries.size();
            }
        });
    }

    private static OffsetDateTime toUtcOffsetDateTime(Instant instant) {
        return instant != null ? OffsetDateTime.ofInstant(instant, ZoneOffset.UTC) : null;
    }

    private static PreparedStatementSetter uuidArraySetter(List<UUID> uuids) {
        UUID[] array = uuids.toArray(UUID[]::new);
        return ps -> ps.setArray(1, ps.getConnection().createArrayOf("uuid", array));
    }

    private static CheckResultEvent normalizeTimestamps(CheckResultEvent event) {
        Instant truncatedCheckedAt = event.checkedAt().truncatedTo(ChronoUnit.MICROS);
        Instant truncatedCompletedAt = event.completedAt() != null
                ? event.completedAt().truncatedTo(ChronoUnit.MICROS)
                : null;
        if (truncatedCheckedAt.equals(event.checkedAt())
                && Objects.equals(truncatedCompletedAt, event.completedAt())) {
            return event;
        }
        return new CheckResultEvent(
                event.executionId(),
                event.monitorRequestId(),
                event.isSuccess(),
                event.httpStatusCode(),
                event.responseTimeMs(),
                event.errorType(),
                event.errorMessage(),
                truncatedCheckedAt,
                truncatedCompletedAt
        );
    }

    static String sanitizeDbText(String value) {
        if (value == null) {
            return null;
        }
        return value.indexOf('\0') >= 0 ? value.replace("\0", "") : value;
    }

    private static String truncateErrorType(String errorType) {
        String cleaned = sanitizeDbText(errorType);
        if (cleaned == null) {
            return null;
        }
        return cleaned.length() <= MAX_ERROR_TYPE_LENGTH
                ? cleaned
                : cleaned.substring(0, MAX_ERROR_TYPE_LENGTH);
    }

    private record RequestConfigRow(UUID id, int failureThreshold, int recoveryThreshold, UUID userId) {
    }

    private record BatchInsertResult(List<CheckResultEvent> newlyInsertedEvents, long dbDuplicates) {
    }

    private record BatchCommitOutcome(
            long insertedCount,
            long duplicateCount,
            long outOfOrderSkippedCount,
            int incidentsOpened,
            int incidentsResolved,
            List<IncidentNotificationOutboxEntry> outboxEntries
    ) {
    }

    private static final class IncidentMutation {
        private final UUID id;
        private final UUID monitorRequestId;
        private final Instant startedAt;
        private Instant resolvedAt;
        private boolean resolved;
        private int failureCount;

        private IncidentMutation(
                UUID id,
                UUID monitorRequestId,
                Instant startedAt,
                Instant resolvedAt,
                boolean resolved,
                int failureCount) {
            this.id = id;
            this.monitorRequestId = monitorRequestId;
            this.startedAt = startedAt;
            this.resolvedAt = resolvedAt;
            this.resolved = resolved;
            this.failureCount = failureCount;
        }

        private static IncidentMutation opened(
                UUID id,
                UUID monitorRequestId,
                Instant startedAt,
                int failureCount) {
            return new IncidentMutation(id, monitorRequestId, startedAt, null, false, failureCount);
        }

        private static IncidentMutation openUpdated(
                UUID id,
                UUID monitorRequestId,
                Instant startedAt,
                int failureCount) {
            return new IncidentMutation(id, monitorRequestId, startedAt, null, false, failureCount);
        }

        private static IncidentMutation resolved(
                UUID id,
                UUID monitorRequestId,
                Instant startedAt,
                Instant resolvedAt,
                int failureCount) {
            return new IncidentMutation(id, monitorRequestId, startedAt, resolvedAt, true, failureCount);
        }

        private void updateFailureCount(int failureCount) {
            this.failureCount = failureCount;
        }

        private void markResolved(Instant resolvedAt, int failureCount) {
            this.resolved = true;
            this.resolvedAt = resolvedAt;
            this.failureCount = failureCount;
        }
    }
}
