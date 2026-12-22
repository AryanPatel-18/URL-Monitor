package com.example.UrlMonitor.auth;

import java.util.UUID;

/**
 * Response payload for {@code GET/POST /api/v1/auth/verify-email}.
 */
public record VerifyEmailResponse(
        UUID userId,
        String email,
        boolean emailVerified,
        String message
) {
}
