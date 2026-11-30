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
 * REST endpoints for parent {@link Monitor} resources (base URL / service).
 */
@RestController
@RequestMapping("/api/v1/monitors")
@Profile("!test")
public class MonitorController {

    private final MonitorService monitorService;

    public MonitorController(MonitorService monitorService) {
        this.monitorService = Objects.requireNonNull(monitorService, "monitorService must not be null");
    }

    @PostMapping
    public ResponseEntity<MonitorResponse> createMonitor(
            @Valid @RequestBody CreateMonitorRequest request,
            Authentication authentication) {
        UUID userId = extractUserId(authentication);
        return ResponseEntity.status(HttpStatus.CREATED)
                .body(monitorService.createMonitor(userId, request));
    }

    @GetMapping
    public ResponseEntity<List<MonitorResponse>> listMonitors(Authentication authentication) {
        UUID userId = extractUserId(authentication);
        return ResponseEntity.ok(monitorService.listMonitors(userId));
    }

    @GetMapping("/{monitorId}")
    public ResponseEntity<MonitorResponse> getMonitor(
            @PathVariable UUID monitorId,
            Authentication authentication) {
        UUID userId = extractUserId(authentication);
        return ResponseEntity.ok(monitorService.getMonitor(userId, monitorId));
    }

    @PutMapping("/{monitorId}")
    public ResponseEntity<MonitorResponse> updateMonitor(
            @PathVariable UUID monitorId,
            @Valid @RequestBody UpdateMonitorRequest request,
            Authentication authentication) {
        UUID userId = extractUserId(authentication);
        return ResponseEntity.ok(monitorService.updateMonitor(userId, monitorId, request));
    }

    @DeleteMapping("/{monitorId}")
    public ResponseEntity<Void> deleteMonitor(
            @PathVariable UUID monitorId,
            Authentication authentication) {
        UUID userId = extractUserId(authentication);
        monitorService.deleteMonitor(userId, monitorId);
        return ResponseEntity.noContent().build();
    }

    static UUID extractUserId(Authentication authentication) {
        if (authentication == null || !authentication.isAuthenticated()
                || authentication.getName() == null || authentication.getName().isBlank()) {
            throw new MonitorUnauthenticatedException("Authentication required");
        }
        try {
            return UUID.fromString(authentication.getName());
        } catch (IllegalArgumentException ex) {
            throw new MonitorUnauthenticatedException("Authenticated principal is not a valid user UUID");
        }
    }
}

