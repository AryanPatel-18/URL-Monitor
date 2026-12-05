package com.example.UrlMonitor.monitor;

import com.fasterxml.jackson.annotation.JsonAlias;
import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

import java.util.List;

public record UpdateMonitorRequest(
        @Size(max = 255, message = "Monitor name must not exceed 255 characters")
        String name,

        @Size(max = 2048, message = "Monitor URL must not exceed 2048 characters")
        String url,

        @JsonProperty("isActive")
        @JsonAlias("active")
        Boolean isActive,

        Integer defaultIntervalSeconds,

        Integer defaultTimeoutMs,

        RequestConfigInput defaultRequestConfig,

        Boolean syncScheduleAnchor,

        Boolean clearDefaultIntervalSeconds,

        Boolean clearDefaultTimeoutMs,

        @JsonAlias("requests")
        List<@NotNull(message = "Endpoint item must not be null") @Valid UpsertMonitorEndpointDto> endpoints
) {
    public UpdateMonitorRequest(String name, String url, Boolean isActive) {
        this(name, url, isActive, null, null, null, null, null, null, null);
    }
}
