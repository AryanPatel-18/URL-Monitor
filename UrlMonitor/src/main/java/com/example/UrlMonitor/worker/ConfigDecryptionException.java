package com.example.UrlMonitor.worker;

/**
 * Thrown when encrypted {@code request_config} credentials cannot be decrypted for execution.
 * Routed to {@code checks.due.dlq} with reason {@code decrypt_error}.
 */
public class ConfigDecryptionException extends RuntimeException {

    public ConfigDecryptionException(String message, Throwable cause) {
        super(message, cause);
    }
}
