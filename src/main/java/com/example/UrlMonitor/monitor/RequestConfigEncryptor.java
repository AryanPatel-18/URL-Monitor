package com.example.UrlMonitor.monitor;

/**
 * Encrypts sensitive fields in {@link RequestConfigInput} using AES-256-GCM envelopes,
 * decrypts by key version for execution/rotation, and redacts secrets for API responses (D-JSONB).
 */
public interface RequestConfigEncryptor {

    RequestConfig.EncryptedEnvelope encrypt(String plaintext);

    String decrypt(RequestConfig.EncryptedEnvelope envelope);

    RequestConfig encryptForStorage(RequestConfigInput input);

    RequestConfig encryptForUpdate(
            RequestConfigInput input,
            RequestConfig existingStored,
            RequestConfig inheritedDefaults);

    RequestConfig encryptForMonitorDefaults(
            RequestConfigInput input,
            RequestConfig existingDefaults);

    DecryptedRequestConfig decryptForExecution(RequestConfig stored);

    RequestConfigView redactForApi(RequestConfig stored);
}
