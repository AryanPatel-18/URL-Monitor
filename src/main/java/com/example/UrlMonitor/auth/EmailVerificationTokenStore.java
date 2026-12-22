package com.example.UrlMonitor.auth;

import java.time.Duration;
import java.util.Optional;
import java.util.UUID;

/**
 * Temporary single-use store for email verification tokens.
 */
public interface EmailVerificationTokenStore {

    /**
     * Generates a cryptographically random token for {@code userId} and stores it with the given TTL.
     */
    String createToken(UUID userId, Duration ttl);

    /**
     * Atomically consumes (reads and deletes) the token, returning the associated user ID if valid and unexpired.
     */
    Optional<UUID> consumeToken(String token);

    /**
     * Revokes any pending email verification tokens associated with {@code userId}.
     * Default no-op for backward compatibility with existing test stubs.
     */
    default void revokeTokensForUser(UUID userId) {
    }
}
