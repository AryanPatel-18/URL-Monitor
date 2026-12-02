package com.example.UrlMonitor.incident;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.Optional;
import java.util.UUID;

/**
 * Repository for reading {@link Incident} records with monitor ownership verification.
 */
public interface IncidentRepository extends JpaRepository<Incident, UUID> {

    Page<Incident> findByMonitorRequestIdOrderByStartedAtDescIdDesc(UUID monitorRequestId, Pageable pageable);

    Page<Incident> findByMonitorRequestIdAndResolvedOrderByStartedAtDescIdDesc(
            UUID monitorRequestId,
            boolean resolved,
            Pageable pageable);

    @Query("""
            SELECT i FROM Incident i
            JOIN MonitorRequest mr ON i.monitorRequestId = mr.id
            WHERE mr.monitorId = :monitorId
            ORDER BY i.startedAt DESC, i.id DESC
            """)
    Page<Incident> findByMonitorId(@Param("monitorId") UUID monitorId, Pageable pageable);

    @Query("""
            SELECT i FROM Incident i
            JOIN MonitorRequest mr ON i.monitorRequestId = mr.id
            WHERE mr.monitorId = :monitorId AND i.resolved = :resolved
            ORDER BY i.startedAt DESC, i.id DESC
            """)
    Page<Incident> findByMonitorIdAndResolved(
            @Param("monitorId") UUID monitorId,
            @Param("resolved") boolean resolved,
            Pageable pageable);

    @Query("""
            SELECT i FROM Incident i
            JOIN MonitorRequest mr ON i.monitorRequestId = mr.id
            JOIN Monitor m ON mr.monitorId = m.id
            WHERE i.id = :incidentId AND m.userId = :userId
            """)
    Optional<Incident> findOwnedById(@Param("incidentId") UUID incidentId, @Param("userId") UUID userId);
}
