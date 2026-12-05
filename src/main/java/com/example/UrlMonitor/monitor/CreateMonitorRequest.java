package com.example.UrlMonitor.monitor;

import com.fasterxml.jackson.annotation.JsonAlias;
import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

import java.util.List;

public record CreateMonitorRequest(
        @NotBlank(message = "Monitor name is required")
        @Size(max = 255, message = "Monitor name must not exceed 255 characters")
        String name,

        @NotBlank(message = "Monitor URL is required")
        @Size(max = 2048, message = "Monitor URL must not exceed 2048 characters")
        String url,

        @JsonProperty("isActive")
        @JsonAlias("active")
        Boolean isActive,

        Integer defaultIntervalSeconds,

        Integer defaultTimeoutMs,

        RequestConfigInput defaultRequestConfig,

        Boolean syncScheduleAnchor,

        @JsonAlias("requests")
        List<@NotNull(message = "Endpoint item must not be null") @Valid CreateMonitorRequestDto> endpoints
) {
    public CreateMonitorRequest(String name, String url, Boolean isActive) {
        this(name, url, isActive, null, null, null, null, null);
    }
}
