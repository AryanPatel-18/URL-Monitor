package com.example.UrlMonitor.monitor;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.List;
import java.util.Map;

/**
 * Stored JSONB contract for {@code monitor_requests.request_config} (D-JSONB).
 * Secret values are stored exclusively inside AES-256-GCM {@link EncryptedEnvelope}s.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record RequestConfig(
        int schemaVersion,
        List<HeaderEntry> headers,
        BodyConfig body,
        AuthConfig auth,
        AssertionsConfig assertions
) {
    public static final int CURRENT_SCHEMA_VERSION = 1;

    public RequestConfig {
        if (schemaVersion <= 0) {
            schemaVersion = CURRENT_SCHEMA_VERSION;
        }
        headers = headers == null ? List.of() : List.copyOf(headers);
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record EncryptedEnvelope(
            int keyVersion,
            String iv,
            String ciphertext
    ) {
        @Override
        public String toString() {
            return "EncryptedEnvelope[keyVersion=" + keyVersion + ", ciphertext=[REDACTED]]";
        }
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record HeaderEntry(
            String name,
            String value,
            @JsonProperty("isSecret") boolean isSecret,
            EncryptedEnvelope encryptedValue
    ) {
        @Override
        public String toString() {
            return "HeaderEntry[name=" + name + ", isSecret=" + isSecret + ", value=" + (isSecret ? "[REDACTED]" : value) + "]";
        }
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record BodyConfig(
            String contentType,
            String content,
            @JsonProperty("isSecret") boolean isSecret,
            EncryptedEnvelope encryptedContent
    ) {
        @Override
        public String toString() {
            return "BodyConfig[contentType=" + contentType + ", isSecret=" + isSecret + ", content=" + (isSecret ? "[REDACTED]" : "<text>") + "]";
        }
    }

    public enum AuthType {
        NONE,
        BEARER,
        BASIC,
        API_KEY
    }

    public enum ApiKeyLocation {
        HEADER,
        QUERY
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record AuthConfig(
            AuthType type,
            EncryptedEnvelope token,
            EncryptedEnvelope username,
            EncryptedEnvelope password,
            String apiKeyName,
            ApiKeyLocation apiKeyIn,
            EncryptedEnvelope apiKeyValue
    ) {
        public static AuthConfig none() {
            return new AuthConfig(AuthType.NONE, null, null, null, null, null, null);
        }

        @Override
        public String toString() {
            return "AuthConfig[type=" + type + ", credentials=[REDACTED]]";
        }
    }

    public enum JsonPathOperator {
        EQUALS,
        NOT_EQUALS,
        CONTAINS,
        EXISTS,
        NOT_EXISTS,
        GT,
        GTE,
        LT,
        LTE,
        IN
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record JsonPathAssertion(
            String path,
            JsonPathOperator op,
            Object expected
    ) {
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record AssertionsConfig(
            List<Integer> acceptedStatusCodes,
            List<String> bodyContains,
            Map<String, String> headerEquals,
            List<JsonPathAssertion> jsonPath
    ) {
        public AssertionsConfig {
            acceptedStatusCodes = acceptedStatusCodes == null ? List.of() : List.copyOf(acceptedStatusCodes);
            bodyContains = bodyContains == null ? List.of() : List.copyOf(bodyContains);
            headerEquals = headerEquals == null ? Map.of() : Map.copyOf(headerEquals);
            jsonPath = jsonPath == null ? List.of() : List.copyOf(jsonPath);
        }
    }
}
