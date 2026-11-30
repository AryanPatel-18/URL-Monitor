package com.example.UrlMonitor.auth;

import java.util.UUID;

/**
 * Response payload for {@code POST /api/v1/auth/login}.
 */
public record LoginResponse(
        String accessToken,
        String tokenType,
        long expiresInSeconds,
        UUID userId,
        String email
) {
    @Override
    public String toString() {
        return "LoginResponse[tokenType=" + tokenType + ", expiresInSeconds=" + expiresInSeconds
                + ", userId=" + userId + ", email=" + email + ", accessToken=***]";
    }
}
