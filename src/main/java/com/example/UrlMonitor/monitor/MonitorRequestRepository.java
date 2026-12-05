package com.example.UrlMonitor.monitor;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface MonitorRequestRepository extends JpaRepository<MonitorRequest, UUID> {

    long countByMonitorId(UUID monitorId);

    List<MonitorRequest> findAllByMonitorIdOrderByCreatedAtAsc(UUID monitorId);

    List<MonitorRequest> findAllByMonitorIdInOrderByCreatedAtAsc(Collection<UUID> monitorIds);

    Optional<MonitorRequest> findByIdAndMonitorId(UUID id, UUID monitorId);

    @Query("""
            SELECT new com.example.UrlMonitor.monitor.MonitorRequestScheduleSnapshot(
                mr.id,
                mr.monitorId,
                mr.intervalSeconds,
                mr.timeoutMs,
                mr.scheduleAnchorAt,
                mr.version,
                CASE WHEN (m.active = true AND mr.active = true) THEN true ELSE false END
            )
            FROM MonitorRequest mr
            JOIN Monitor m ON mr.monitorId = m.id
            """)
    List<MonitorRequestScheduleSnapshot> findAllScheduleSnapshots();

    @Query("""
            select new com.example.UrlMonitor.monitor.MonitorExecutionTarget(
                mr.id,
                mr.monitorId,
                m.url,
                mr.path,
                mr.requestMethod,
                mr.intervalSeconds,
                mr.timeoutMs,
                mr.expectedStatusCode,
                mr.expectedResponseTimeMs,
                mr.requestConfig,
                mr.version,
                m.active,
                mr.active,
                m.updatedAt,
                m.defaultRequestConfig,
                mr.inheritsMonitorDefaults
            )
            from MonitorRequest mr
            join Monitor m on mr.monitorId = m.id
            where mr.id = :monitorRequestId
            """)
    Optional<MonitorExecutionTarget> findExecutionTargetById(@Param("monitorRequestId") UUID monitorRequestId);
}
