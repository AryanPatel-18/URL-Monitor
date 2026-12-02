package com.example.UrlMonitor.incident;

/**
 * Thrown when a requested monitor, request, or incident does not exist or is not owned by the caller.
 */
public class IncidentResourceNotFoundException extends RuntimeException {
    public IncidentResourceNotFoundException(String message) {
        super(message);
    }
}
