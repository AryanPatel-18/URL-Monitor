package com.example.UrlMonitor.monitor;

import com.fasterxml.jackson.annotation.JsonAlias;
import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.Size;

public record UpdateMonitorRequest(
        @Size(max = 255, message = "Monitor name must not exceed 255 characters")
        String name,

        @Size(max = 2048, message = "Monitor URL must not exceed 2048 characters")
        String url,

        @JsonProperty("isActive")
        @JsonAlias("active")
        Boolean isActive
) {
}
