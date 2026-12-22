package com.example.UrlMonitor.worker;

/**
 * Thrown when an upstream HTTP response body exceeds the configured byte cap ({@code maxResponseBodyBytes}).
 */
public class ResponseTooLargeException extends RuntimeException {

    public ResponseTooLargeException(String message) {
        super(message);
    }
}
