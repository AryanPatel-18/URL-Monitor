package com.example.UrlMonitor.common;

import org.springframework.security.core.Authentication;

import java.util.Objects;
import java.util.UUID;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Shared helper for extracting the authenticated user's {@link UUID} from {@link Authentication}.
 */
public final class SecurityPrincipalUtils {

    private SecurityPrincipalUtils() {
    }

    public static <X extends RuntimeException> UUID extractUserId(
            Authentication authentication,
            Function<String, X> exceptionFactory) {
        Objects.requireNonNull(exceptionFactory, "exceptionFactory must not be null");
        if (authentication == null || !authentication.isAuthenticated()
                || authentication.getName() == null || authentication.getName().isBlank()) {
            throw exceptionFactory.apply("Authentication required");
        }
        try {
            return UUID.fromString(authentication.getName());
        } catch (IllegalArgumentException ex) {
            throw exceptionFactory.apply("Authenticated principal is not a valid user UUID");
        }
    }

    public static <X extends RuntimeException> UUID extractUserId(
            Authentication authentication,
            Supplier<X> exceptionSupplier) {
        Objects.requireNonNull(exceptionSupplier, "exceptionSupplier must not be null");
        return extractUserId(authentication, ignoredMessage -> exceptionSupplier.get());
    }
}
