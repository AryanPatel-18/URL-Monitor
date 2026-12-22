package com.example.UrlMonitor.monitor;

import com.fasterxml.jackson.annotation.JsonAlias;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;

import java.util.List;

/**
 * Batch creation request wrapper for {@code POST /api/v1/monitors/{monitorId}/requests/batch} (A1).
 */
public record BatchCreateMonitorRequestsDto(
        @NotEmpty(message = "endpoints must not be empty")
        @JsonAlias("requests")
        List<@NotNull(message = "Endpoint item must not be null") @Valid CreateMonitorRequestDto> endpoints
) {
}
