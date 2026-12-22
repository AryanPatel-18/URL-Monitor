package com.example.UrlMonitor.outbox;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public interface OutboxEventRepository extends JpaRepository<OutboxEvent, UUID> {

    @Query(value = """
            SELECT * FROM outbox_events e
            WHERE e.status = 'PENDING'
              AND e.next_attempt_at <= :now
              AND NOT EXISTS (
                  SELECT 1 FROM outbox_events earlier
                  WHERE earlier.aggregate_id = e.aggregate_id
                    AND earlier.status IN ('PENDING', 'FAILED')
                    AND earlier.aggregate_version < e.aggregate_version
              )
            ORDER BY e.created_at ASC, e.aggregate_version ASC, e.id ASC
            LIMIT :batchSize
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<OutboxEvent> claimPendingBatch(@Param("now") Instant now, @Param("batchSize") int batchSize);

    long countByStatus(String status);

    @Modifying
    @Query(value = """
            DELETE FROM outbox_events
            WHERE id IN (
                SELECT id FROM outbox_events
                WHERE status = 'PUBLISHED' AND published_at < :cutoff
                ORDER BY published_at ASC
                LIMIT :batchSize
            )
            """, nativeQuery = true)
    int deletePublishedOlderThan(@Param("cutoff") Instant cutoff, @Param("batchSize") int batchSize);
}
