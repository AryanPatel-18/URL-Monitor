package com.example.UrlMonitor.auth;

import org.springframework.http.HttpStatus;

import java.util.Objects;

/**
 * Domain exception for authentication and email-verification errors mapped to HTTP statuses by {@link AuthExceptionHandler}.
 */
public class AuthException extends RuntimeException {

    private final HttpStatus status;

    public AuthException(HttpStatus status, String message) {
        super(message);
        this.status = Objects.requireNonNull(status, "status must not be null");
    }

    public HttpStatus getStatus() {
        return status;
    }

    public static AuthException emailAlreadyExists() {
        return new AuthException(HttpStatus.CONFLICT, "An account with this email already exists");
    }

    public static AuthException emailAlreadyVerified() {
        return new AuthException(HttpStatus.CONFLICT, "Email address is already verified");
    }

    public static AuthException invalidCredentials() {
        return new AuthException(HttpStatus.UNAUTHORIZED, "Invalid email or password");
    }

    public static AuthException emailNotVerified() {
        return new AuthException(HttpStatus.FORBIDDEN, "Email address is not verified");
    }

    public static AuthException invalidVerificationToken() {
        return new AuthException(HttpStatus.BAD_REQUEST, "Invalid or expired verification token");
    }
}
