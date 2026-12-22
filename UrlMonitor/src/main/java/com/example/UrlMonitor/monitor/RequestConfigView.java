package com.example.UrlMonitor.monitor;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.List;

/**
 * Redacted API response representation of {@code monitor_requests.request_config}.
 * Never includes plaintext secrets or raw encryption envelope ciphertext/IVs.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record RequestConfigView(
        int schemaVersion,
        List<HeaderView> headers,
        BodyView body,
        AuthView auth,
        RequestConfig.AssertionsConfig assertions
) {
    public static final String REDACTED_VALUE = "********";

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record HeaderView(
            String name,
            String value,
            @JsonProperty("isSecret") boolean isSecret
    ) {
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record BodyView(
            String contentType,
            String content,
            @JsonProperty("isSecret") boolean isSecret
    ) {
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record AuthView(
            RequestConfig.AuthType type,
            boolean hasCredentials,
            String apiKeyName,
            RequestConfig.ApiKeyLocation apiKeyIn,
            String maskedCredential
    ) {
    }
}
