package com.example.UrlMonitor.incident;

/**
 * Thrown when an incident or check-result API call lacks valid authentication.
 */
public class IncidentUnauthenticatedException extends RuntimeException {
    public IncidentUnauthenticatedException(String message) {
        super(message);
    }
}
