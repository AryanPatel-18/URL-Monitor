package com.example.UrlMonitor.worker;

/**
 * Thrown when DNS resolution for an outbound monitoring target fails with an unknown/unresolvable host.
 */
public class DnsResolutionException extends RuntimeException {

    public DnsResolutionException(String message, Throwable cause) {
        super(message, cause);
    }
}
