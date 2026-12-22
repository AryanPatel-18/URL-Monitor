package com.example.UrlMonitor.auth;

import java.time.Instant;
import java.util.UUID;

/**
 * Abstraction for delivering account verification instructions without coupling auth to a specific mail provider.
 */
public interface EmailVerificationSender {

    void sendVerificationEmail(UUID userId, String email, String verificationToken, Instant expiresAt);
}
