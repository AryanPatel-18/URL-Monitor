package com.example.UrlMonitor.incident;

import com.example.UrlMonitor.monitor.Monitor;
import com.example.UrlMonitor.monitor.MonitorRepository;
import com.example.UrlMonitor.monitor.MonitorRequestRepository;
import com.example.UrlMonitor.result.MonitorRequestResult;
import com.example.UrlMonitor.result.MonitorRequestResultRepository;
import org.springframework.context.annotation.Profile;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * Read-only query service for monitor incidents and historical check results with tenant ownership checks.
 */
@Service
@Profile("!test")
public class IncidentQueryService {

    public static final int MAX_INCIDENT_PAGE_SIZE = 100;
    public static final int MAX_RESULT_PAGE_SIZE = 200;

    private static final Sort RESULT_SORT = Sort.by(
            Sort.Order.desc("checkedAt"),
            Sort.Order.desc("completedAt"),
            Sort.Order.desc("id")
    );

    private final MonitorRepository monitorRepository;
    private final MonitorRequestRepository monitorRequestRepository;
    private final IncidentRepository incidentRepository;
    private final MonitorRequestResultRepository resultRepository;

    public IncidentQueryService(
            MonitorRepository monitorRepository,
            MonitorRequestRepository monitorRequestRepository,
            IncidentRepository incidentRepository,
            MonitorRequestResultRepository resultRepository) {
        this.monitorRepository = Objects.requireNonNull(monitorRepository, "monitorRepository must not be null");
        this.monitorRequestRepository = Objects.requireNonNull(
                monitorRequestRepository, "monitorRequestRepository must not be null");
        this.incidentRepository = Objects.requireNonNull(incidentRepository, "incidentRepository must not be null");
        this.resultRepository = Objects.requireNonNull(resultRepository, "resultRepository must not be null");
    }

    @Transactional(readOnly = true)
    public PagedResponse<IncidentResponse> listMonitorIncidents(
            UUID userId,
            UUID monitorId,
            UUID requestId,
            Boolean resolved,
            int page,
            int size) {
        validatePagination(page, size, MAX_INCIDENT_PAGE_SIZE);
        requireOwnedMonitor(userId, monitorId);

        Pageable pageable = PageRequest.of(page, size);
        final Page<Incident> incidentPage;
        if (requestId != null) {
            requireMonitorRequest(monitorId, requestId);
            incidentPage = resolved == null
                    ? incidentRepository.findByMonitorRequestIdOrderByStartedAtDescIdDesc(requestId, pageable)
                    : incidentRepository.findByMonitorRequestIdAndResolvedOrderByStartedAtDescIdDesc(
                            requestId, resolved, pageable);
        } else {
            incidentPage = resolved == null
                    ? incidentRepository.findByMonitorId(monitorId, pageable)
                    : incidentRepository.findByMonitorIdAndResolved(monitorId, resolved, pageable);
        }
        return PagedResponse.from(incidentPage.map(IncidentResponse::from));
    }

    @Transactional(readOnly = true)
    public IncidentResponse getIncident(UUID userId, UUID incidentId) {
        Incident incident = incidentRepository.findOwnedById(incidentId, userId)
                .orElseThrow(() -> new IncidentResourceNotFoundException("Incident not found: " + incidentId));
        return IncidentResponse.from(incident);
    }

    @Transactional(readOnly = true)
    public PagedResponse<CheckResultResponse> listRequestResults(
            UUID userId,
            UUID monitorId,
            UUID requestId,
            Instant from,
            Instant to,
            int page,
            int size) {
        validatePagination(page, size, MAX_RESULT_PAGE_SIZE);
        if (from != null && to != null && from.isAfter(to)) {
            throw new IllegalArgumentException("from must not be after to");
        }
        requireOwnedMonitor(userId, monitorId);
        requireMonitorRequest(monitorId, requestId);

        Pageable pageable = PageRequest.of(page, size, RESULT_SORT);
        final Page<MonitorRequestResult> resultPage;
        if (from != null && to != null) {
            resultPage = resultRepository.findByMonitorRequestIdAndCheckedAtBetween(
                    requestId, from, to, pageable);
        } else if (from != null) {
            resultPage = resultRepository.findByMonitorRequestIdAndCheckedAtGreaterThanEqual(
                    requestId, from, pageable);
        } else if (to != null) {
            resultPage = resultRepository.findByMonitorRequestIdAndCheckedAtLessThanEqual(
                    requestId, to, pageable);
        } else {
            resultPage = resultRepository.findByMonitorRequestId(requestId, pageable);
        }
        return PagedResponse.from(resultPage.map(CheckResultResponse::from));
    }

    private Monitor requireOwnedMonitor(UUID userId, UUID monitorId) {
        Monitor monitor = monitorRepository.findById(monitorId)
                .orElseThrow(() -> new IncidentResourceNotFoundException("Monitor not found: " + monitorId));
        if (!monitor.getUserId().equals(userId)) {
            throw new IncidentResourceNotFoundException("Monitor not found: " + monitorId);
        }
        return monitor;
    }

    private void requireMonitorRequest(UUID monitorId, UUID requestId) {
        monitorRequestRepository.findByIdAndMonitorId(requestId, monitorId)
                .orElseThrow(() -> new IncidentResourceNotFoundException(
                        "Monitor request not found: " + requestId));
    }

    private static void validatePagination(int page, int size, int maxSize) {
        if (page < 0) {
            throw new IllegalArgumentException("page must be >= 0");
        }
        if (size < 1 || size > maxSize) {
            throw new IllegalArgumentException("size must be between 1 and " + maxSize);
        }
        if ((long) page * size > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("Requested page offset exceeds maximum supported range");
        }
    }
}
