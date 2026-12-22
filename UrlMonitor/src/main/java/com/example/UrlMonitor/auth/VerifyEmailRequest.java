package com.example.UrlMonitor.auth;

/**
 * Optional JSON request body for {@code POST /api/v1/auth/verify-email}.
 */
public record VerifyEmailRequest(String token) {
    @Override
    public String toString() {
        return "VerifyEmailRequest[token=***]";
    }
}
