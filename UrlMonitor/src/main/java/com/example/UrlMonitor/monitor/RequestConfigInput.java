package com.example.UrlMonitor.monitor;

import com.fasterxml.jackson.annotation.JsonAlias;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.List;

/**
 * Plaintext API input contract for {@code monitor_requests.request_config} (D-JSONB).
 * Sensitive values are encrypted before persistence and never stored or logged in plaintext.
 */
public record RequestConfigInput(
        Integer schemaVersion,
        List<HeaderInput> headers,
        BodyInput body,
        AuthInput auth,
        RequestConfig.AssertionsConfig assertions
) {
    public record HeaderInput(
            String name,
            String value,
            @JsonProperty("isSecret") @JsonAlias("secret") Boolean isSecret
    ) {
        @Override
        public String toString() {
            return "HeaderInput[name=" + name + ", isSecret=" + isSecret + ", value=[REDACTED]]";
        }
    }

    public record BodyInput(
            String contentType,
            String content,
            @JsonProperty("isSecret") @JsonAlias("secret") Boolean isSecret
    ) {
        @Override
        public String toString() {
            return "BodyInput[contentType=" + contentType + ", isSecret=" + isSecret + ", content=[REDACTED]]";
        }
    }

    public record AuthInput(
            RequestConfig.AuthType type,
            String token,
            String username,
            String password,
            String apiKeyName,
            RequestConfig.ApiKeyLocation apiKeyIn,
            String apiKeyValue
    ) {
        @Override
        public String toString() {
            return "AuthInput[type=" + type + ", credentials=[REDACTED]]";
        }
    }
}
