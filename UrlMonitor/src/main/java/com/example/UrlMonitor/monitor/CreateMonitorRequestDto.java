package com.example.UrlMonitor.monitor;

import com.fasterxml.jackson.annotation.JsonAlias;
import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

public record CreateMonitorRequestDto(
        @NotBlank(message = "Request name is required")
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
    public CreateMonitorRequestDto(
            String name,
            String path,
            String requestMethod,
            Integer intervalSeconds,
            Integer timeoutMs,
            Integer expectedStatusCode,
            Integer expectedResponseTimeMs,
            Integer failureThreshold,
            Integer recoveryThreshold,
            RequestConfigInput requestConfig,
            Boolean isActive) {
        this(
                name,
                path,
                requestMethod,
                intervalSeconds,
                timeoutMs,
                expectedStatusCode,
                expectedResponseTimeMs,
                failureThreshold,
                recoveryThreshold,
                requestConfig,
                isActive,
                null
        );
    }
}
