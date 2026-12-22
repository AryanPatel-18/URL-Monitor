package com.example.UrlMonitor.common;

import java.time.Instant;
import java.util.List;

/**
 * Standardized safe HTTP error payload returned by {@link GlobalExceptionHandler}.
 */
public record ApiErrorResponse(
        Instant timestamp,
        int status,
        String error,
        String message,
        String path,
        List<FieldValidationError> fieldErrors
) {
    public ApiErrorResponse(int status, String error, String message, String path) {
        this(Instant.now(), status, error, message, path, List.of());
    }

    public ApiErrorResponse(
            int status,
            String error,
            String message,
            String path,
            List<FieldValidationError> fieldErrors) {
        this(Instant.now(), status, error, message, path, fieldErrors == null ? List.of() : List.copyOf(fieldErrors));
    }

    public record FieldValidationError(String field, String message) {
    }
}
