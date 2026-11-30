package com.example.UrlMonitor.scheduler;

import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.BatchPreparedStatementSetter;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * JDBC repository for durable per-request dispatch cursors in {@code scheduler_checkpoints} (S-5).
 */
@Repository
@Profile("!test")
public class SchedulerCheckpointRepository {

    private static final String SELECT_ALL_SQL = """
            SELECT monitor_request_id, last_dispatched_scheduled_at
            FROM scheduler_checkpoints
            """;

    private static final String UPSERT_SQL = """
            INSERT INTO scheduler_checkpoints (monitor_request_id, last_dispatched_scheduled_at, updated_at)
            VALUES (?, ?, now())
            ON CONFLICT (monitor_request_id) DO UPDATE
            SET last_dispatched_scheduled_at = GREATEST(
                    scheduler_checkpoints.last_dispatched_scheduled_at,
                    EXCLUDED.last_dispatched_scheduled_at
                ),
                updated_at = now()
            """;

    private final JdbcTemplate jdbcTemplate;

    public SchedulerCheckpointRepository(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = Objects.requireNonNull(jdbcTemplate, "jdbcTemplate must not be null");
    }

    public Map<UUID, Instant> findAllCheckpoints() {
        Map<UUID, Instant> checkpoints = new HashMap<>();
        jdbcTemplate.query(SELECT_ALL_SQL, rs -> {
            UUID monitorRequestId = rs.getObject("monitor_request_id", UUID.class);
            Timestamp ts = rs.getTimestamp("last_dispatched_scheduled_at");
            if (monitorRequestId != null && ts != null) {
                checkpoints.put(monitorRequestId, ts.toInstant());
            }
        });
        return checkpoints;
    }

    public void batchUpsert(Map<UUID, Instant> checkpoints) {
        if (checkpoints == null || checkpoints.isEmpty()) {
            return;
        }
        List<Map.Entry<UUID, Instant>> entries = new ArrayList<>(checkpoints.entrySet());
        jdbcTemplate.batchUpdate(UPSERT_SQL, new BatchPreparedStatementSetter() {
            @Override
            public void setValues(PreparedStatement ps, int i) throws SQLException {
                Map.Entry<UUID, Instant> entry = entries.get(i);
                ps.setObject(1, entry.getKey());
                ps.setObject(2, OffsetDateTime.ofInstant(entry.getValue(), ZoneOffset.UTC));
            }

            @Override
            public int getBatchSize() {
                return entries.size();
            }
        });
    }
}
