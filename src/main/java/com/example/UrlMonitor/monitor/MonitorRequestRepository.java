package com.example.UrlMonitor.monitor;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface MonitorRequestRepository extends JpaRepository<MonitorRequest, UUID> {

    long countByMonitorId(UUID monitorId);

    List<MonitorRequest> findAllByMonitorIdOrderByCreatedAtAsc(UUID monitorId);

    Optional<MonitorRequest> findByIdAndMonitorId(UUID id, UUID monitorId);
}
