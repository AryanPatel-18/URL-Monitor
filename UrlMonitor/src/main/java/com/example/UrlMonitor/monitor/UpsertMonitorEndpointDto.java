package com.example.UrlMonitor.monitor;

import com.fasterxml.jackson.annotation.JsonAlias;
import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.Size;

import java.util.UUID;

/**
 * Inline endpoint upsert item for {@code PUT /api/v1/monitors/{monitorId}} (Decision M-2).
 * {@code name} omits {@code @NotBlank} so partial updates targeting an existing {@code id}
 * may omit unchanged fields; new creations ({@code id == null}) require a non-blank name
 * enforced in {@code MonitorService}.
 */
public record UpsertMonitorEndpointDto(
        UUID id,

        @Size(max = 255, message = "Request name must not exceed 255 characters")
        String name,

        @Size(max = 2048, message = "Request path must not exceed 2048 characters")
        String path,

        String requestMethod,

        Integer intervalSeconds,

        Integer timeoutMs,

        Integer expectedStatusCode,

        Integer expectedResponseTimeMs,

        Integer failureThreshold,

        Integer recoveryThreshold,

        RequestConfigInput requestConfig,

        @JsonProperty("isActive")
        @JsonAlias("active")
        Boolean isActive,

        Boolean inheritsMonitorDefaults
) {
}
