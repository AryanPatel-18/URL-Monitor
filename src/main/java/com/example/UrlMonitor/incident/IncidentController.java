package com.example.UrlMonitor.incident;

import com.example.UrlMonitor.common.SecurityPrincipalUtils;
import org.springframework.context.annotation.Profile;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.Authentication;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * REST endpoints for querying monitor incidents and persisted HTTP check results.
 */
@RestController
@RequestMapping("/api/v1")
@Profile("!test")
public class IncidentController {

    private final IncidentQueryService incidentQueryService;

    public IncidentController(IncidentQueryService incidentQueryService) {
        this.incidentQueryService = Objects.requireNonNull(
                incidentQueryService, "incidentQueryService must not be null");
    }

    @GetMapping("/monitors/{monitorId}/incidents")
    public ResponseEntity<PagedResponse<IncidentResponse>> listMonitorIncidents(
            @PathVariable UUID monitorId,
            @RequestParam(required = false) UUID requestId,
            @RequestParam(required = false) Boolean resolved,
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "20") int size,
            Authentication authentication) {
        UUID userId = extractUserId(authentication);
        return ResponseEntity.ok(incidentQueryService.listMonitorIncidents(
                userId, monitorId, requestId, resolved, page, size));
    }

    @GetMapping("/incidents/{incidentId}")
    public ResponseEntity<IncidentResponse> getIncident(
            @PathVariable UUID incidentId,
            Authentication authentication) {
        UUID userId = extractUserId(authentication);
        return ResponseEntity.ok(incidentQueryService.getIncident(userId, incidentId));
    }

    @GetMapping("/monitors/{monitorId}/requests/{requestId}/results")
    public ResponseEntity<PagedResponse<CheckResultResponse>> listRequestResults(
            @PathVariable UUID monitorId,
            @PathVariable UUID requestId,
            @RequestParam(required = false) Instant from,
            @RequestParam(required = false) Instant to,
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "50") int size,
            Authentication authentication) {
        UUID userId = extractUserId(authentication);
        return ResponseEntity.ok(incidentQueryService.listRequestResults(
                userId, monitorId, requestId, from, to, page, size));
    }

    private static UUID extractUserId(Authentication authentication) {
        return SecurityPrincipalUtils.extractUserId(authentication, IncidentUnauthenticatedException::new);
    }
}
