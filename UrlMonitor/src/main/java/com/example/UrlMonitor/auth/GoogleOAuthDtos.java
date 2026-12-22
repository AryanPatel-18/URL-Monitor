package com.example.UrlMonitor.auth;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

/**
 * Request and response DTOs for Google OAuth 2.0 Authorization Code + PKCE endpoints.
 */
public final class GoogleOAuthDtos {

    private GoogleOAuthDtos() {
    }

    /**
     * Request payload for {@code POST /api/v1/auth/google}.
     * Redacts {@code code} and {@code codeVerifier} in {@link #toString()}.
     */
    public record GoogleLoginRequest(
            @NotBlank @Size(max = 2048) String code,
            @NotBlank @Size(max = 2048) String redirectUri,
            @NotBlank @Size(min = 43, max = 128) String codeVerifier
    ) {
        @Override
        public String toString() {
            return "GoogleLoginRequest[code=***, redirectUri=" + redirectUri + ", codeVerifier=***]";
        }
    }

    /**
     * Public Google OAuth provider metadata exposed to clients. Never includes {@code clientSecret}.
     */
    public record GoogleProviderInfo(boolean enabled, String clientId) {
    }

    /**
     * Response payload for {@code GET /api/v1/auth/providers}.
     */
    public record AuthProvidersResponse(boolean emailPasswordEnabled, GoogleProviderInfo google) {
    }
}
