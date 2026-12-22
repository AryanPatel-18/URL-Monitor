package com.example.UrlMonitor.monitor;

import jakarta.validation.Valid;
import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.Authentication;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * REST endpoints for individual scheduled {@link MonitorRequest} checks under a parent {@link Monitor}.
 */
@RestController
@RequestMapping("/api/v1/monitors/{monitorId}/requests")
@Profile("!test")
public class MonitorRequestController {

    private final MonitorRequestService monitorRequestService;

    public MonitorRequestController(MonitorRequestService monitorRequestService) {
        this.monitorRequestService = Objects.requireNonNull(
                monitorRequestService,
                "monitorRequestService must not be null");
    }

    @PostMapping
    public ResponseEntity<MonitorRequestResponse> createRequest(
            @PathVariable UUID monitorId,
            @Valid @RequestBody CreateMonitorRequestDto request,
            Authentication authentication) {
        UUID userId = MonitorController.extractUserId(authentication);
        return ResponseEntity.status(HttpStatus.CREATED)
                .body(monitorRequestService.createRequest(userId, monitorId, request));
    }

    @PostMapping("/batch")
    public ResponseEntity<List<MonitorRequestResponse>> createRequestsBatch(
            @PathVariable UUID monitorId,
            @Valid @RequestBody BatchCreateMonitorRequestsDto request,
            Authentication authentication) {
        UUID userId = MonitorController.extractUserId(authentication);
        return ResponseEntity.status(HttpStatus.CREATED)
                .body(monitorRequestService.createRequestsBatch(userId, monitorId, request));
    }

    @GetMapping
    public ResponseEntity<List<MonitorRequestResponse>> listRequests(
            @PathVariable UUID monitorId,
            Authentication authentication) {
        UUID userId = MonitorController.extractUserId(authentication);
        return ResponseEntity.ok(monitorRequestService.listRequests(userId, monitorId));
    }

    @GetMapping("/{requestId}")
    public ResponseEntity<MonitorRequestResponse> getRequest(
            @PathVariable UUID monitorId,
            @PathVariable UUID requestId,
            Authentication authentication) {
        UUID userId = MonitorController.extractUserId(authentication);
        return ResponseEntity.ok(monitorRequestService.getRequest(userId, monitorId, requestId));
    }

    @PutMapping("/{requestId}")
    public ResponseEntity<MonitorRequestResponse> updateRequest(
            @PathVariable UUID monitorId,
            @PathVariable UUID requestId,
            @Valid @RequestBody UpdateMonitorRequestDto request,
            Authentication authentication) {
        UUID userId = MonitorController.extractUserId(authentication);
        return ResponseEntity.ok(monitorRequestService.updateRequest(userId, monitorId, requestId, request));
    }

    @DeleteMapping("/{requestId}")
    public ResponseEntity<Void> deleteRequest(
            @PathVariable UUID monitorId,
            @PathVariable UUID requestId,
            Authentication authentication) {
        UUID userId = MonitorController.extractUserId(authentication);
        monitorRequestService.deleteRequest(userId, monitorId, requestId);
        return ResponseEntity.noContent().build();
    }
}

