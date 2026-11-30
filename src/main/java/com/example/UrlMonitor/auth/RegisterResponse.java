package com.example.UrlMonitor.auth;

import java.util.UUID;

/**
 * Response payload for {@code POST /api/v1/auth/register}.
 */
public record RegisterResponse(
        UUID userId,
        String email,
        boolean emailVerified,
        String message
) {
}
