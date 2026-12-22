package com.example.UrlMonitor.worker;

/**
 * Thrown when an outbound monitoring target fails SSRF policy validation (scheme, host, port, or IP range).
 */
public class SsrfBlockedException extends RuntimeException {

    public SsrfBlockedException(String message) {
        super(message);
    }

    public SsrfBlockedException(String message, Throwable cause) {
        super(message, cause);
    }
}
