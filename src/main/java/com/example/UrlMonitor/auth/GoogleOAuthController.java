package com.example.UrlMonitor.auth;

import jakarta.validation.Valid;
import org.springframework.context.annotation.Profile;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Objects;

/**
 * REST endpoints for discovering enabled auth providers and signing in with Google OAuth 2.0 + PKCE.
 * Isolated from {@link AuthController} while sharing {@link AuthExceptionHandler} via package scope.
 */
@RestController
@RequestMapping("/api/v1/auth")
@Profile("!test")
public class GoogleOAuthController {

    private final GoogleOAuthService googleOAuthService;

    public GoogleOAuthController(GoogleOAuthService googleOAuthService) {
        this.googleOAuthService = Objects.requireNonNull(googleOAuthService, "googleOAuthService must not be null");
    }

    @GetMapping("/providers")
    public ResponseEntity<GoogleOAuthDtos.AuthProvidersResponse> providers() {
        return ResponseEntity.ok(googleOAuthService.getProviders());
    }

    @PostMapping("/google")
    public ResponseEntity<LoginResponse> authenticateWithGoogle(
            @Valid @RequestBody GoogleOAuthDtos.GoogleLoginRequest request) {
        return ResponseEntity.ok(googleOAuthService.authenticateWithGoogle(request));
    }
}
