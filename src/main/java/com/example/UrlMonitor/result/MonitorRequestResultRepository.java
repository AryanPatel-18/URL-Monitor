package com.example.UrlMonitor.result;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;

import java.time.Instant;
import java.util.UUID;

/**
 * Repository for reading persisted {@link MonitorRequestResult} history (R-5, R-6).
 */
public interface MonitorRequestResultRepository extends JpaRepository<MonitorRequestResult, UUID> {

    Page<MonitorRequestResult> findByMonitorRequestId(UUID monitorRequestId, Pageable pageable);

    Page<MonitorRequestResult> findByMonitorRequestIdAndCheckedAtGreaterThanEqual(
            UUID monitorRequestId,
            Instant from,
            Pageable pageable);

    Page<MonitorRequestResult> findByMonitorRequestIdAndCheckedAtLessThanEqual(
            UUID monitorRequestId,
            Instant to,
            Pageable pageable);

    Page<MonitorRequestResult> findByMonitorRequestIdAndCheckedAtBetween(
            UUID monitorRequestId,
            Instant from,
            Instant to,
            Pageable pageable);
}
