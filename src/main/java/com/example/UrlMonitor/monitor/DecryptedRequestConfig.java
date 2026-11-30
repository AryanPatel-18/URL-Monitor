package com.example.UrlMonitor.monitor;

import java.util.List;

/**
 * Decrypted runtime representation of {@link RequestConfig} for worker execution and verification.
 * {@code toString()} never emits secret values.
 */
public record DecryptedRequestConfig(
        int schemaVersion,
        List<DecryptedHeader> headers,
        DecryptedBody body,
        DecryptedAuth auth,
        RequestConfig.AssertionsConfig assertions
) {
    @Override
    public String toString() {
        return "DecryptedRequestConfig[schemaVersion=" + schemaVersion + ", secrets=[REDACTED]]";
    }

    public record DecryptedHeader(
            String name,
            String value,
            boolean isSecret
    ) {
        @Override
        public String toString() {
            return "DecryptedHeader[name=" + name + ", isSecret=" + isSecret + ", value=" + (isSecret ? "[REDACTED]" : value) + "]";
        }
    }

    public record DecryptedBody(
            String contentType,
            String content,
            boolean isSecret
    ) {
        @Override
        public String toString() {
            return "DecryptedBody[contentType=" + contentType + ", isSecret=" + isSecret + ", content=[REDACTED]]";
        }
    }

    public record DecryptedAuth(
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
            return "DecryptedAuth[type=" + type + ", credentials=[REDACTED]]";
        }
    }
}
