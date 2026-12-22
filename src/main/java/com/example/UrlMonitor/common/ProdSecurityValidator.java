package com.example.UrlMonitor.common;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.core.env.Environment;
import org.springframework.core.env.Profiles;
import org.springframework.stereotype.Component;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.HashSet;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;

/**
 * Fail-fast startup validator active under {@code prod} or {@code production} Spring profiles.
 *
 * <p>Rejects co-activation with {@code loadtest}, blank or placeholder database/Redis passwords,
 * weak or missing HS256 JWT secrets, malformed or missing AES-256-GCM encryption keys, and
 * incomplete or non-HTTPS Google OAuth configuration when Google OAuth is enabled before
 * the application serves traffic. Never logs or echoes secret material in exception messages.
 */
@Component
@Profile("prod | production")
public class ProdSecurityValidator {

    private static final int MIN_JWT_SECRET_BYTES = 32;
    private static final int AES_KEY_BYTES = 32;
    private static final String PLACEHOLDER_PREFIX = "replace_with_";

    @Autowired
    public ProdSecurityValidator(
            Environment environment,
            @Value("${spring.datasource.password:}") String postgresPassword,
            @Value("${spring.data.redis.password:}") String redisPassword,
            @Value("${monitor.auth.jwt.secret:}") String jwtSecret,
            @Value("${monitor.encryption.active-key-version:1}") int activeKeyVersion,
            @Value("${monitor.encryption.keys:}") String encryptionKeys,
            @Value("${monitor.auth.google.enabled:false}") boolean googleEnabled,
            @Value("${monitor.auth.google.client-id:}") String googleClientId,
            @Value("${monitor.auth.google.client-secret:}") String googleClientSecret,
            @Value("${monitor.auth.google.allowed-redirect-uris:}") String googleAllowedRedirectUris,
            @Value("${monitor.auth.google.token-uri:}") String googleTokenUri,
            @Value("${monitor.auth.google.jwks-uri:}") String googleJwksUri) {
        Objects.requireNonNull(environment, "environment must not be null");
        if (environment.acceptsProfiles(Profiles.of("loadtest"))) {
            throw new IllegalStateException(
                    "loadtest profile must never be active alongside prod or production");
        }

        validateRequiredSecret(postgresPassword, "spring.datasource.password");
        validateRequiredSecret(redisPassword, "spring.data.redis.password");
        validateJwtSecret(jwtSecret);
        validateEncryptionKeys(activeKeyVersion, encryptionKeys);
        if (googleEnabled) {
            validateGoogleOAuth(
                    googleClientId,
                    googleClientSecret,
                    googleAllowedRedirectUris,
                    googleTokenUri,
                    googleJwksUri);
        }
    }

    private static void validateRequiredSecret(String value, String propertyName) {
        if (value == null || value.isBlank()) {
            throw new IllegalStateException(propertyName + " must be configured in prod/production");
        }
        if (isPlaceholder(value)) {
            throw new IllegalStateException(
                    propertyName + " must not use a placeholder value in prod/production");
        }
    }

    private static void validateJwtSecret(String jwtSecret) {
        validateRequiredSecret(jwtSecret, "monitor.auth.jwt.secret");

        byte[] keyBytes;
        if (jwtSecret.startsWith("base64:")) {
            String encoded = jwtSecret.substring("base64:".length()).trim();
            if (encoded.isEmpty() || isPlaceholder(encoded)) {
                throw new IllegalStateException(
                        "monitor.auth.jwt.secret must not be blank or use a placeholder value in prod/production");
            }
            try {
                keyBytes = Base64.getDecoder().decode(encoded);
            } catch (IllegalArgumentException ex) {
                throw new IllegalStateException(
                        "monitor.auth.jwt.secret contains invalid base64 encoding");
            }
        } else {
            keyBytes = jwtSecret.getBytes(StandardCharsets.UTF_8);
        }

        if (keyBytes.length < MIN_JWT_SECRET_BYTES) {
            throw new IllegalStateException(
                    "monitor.auth.jwt.secret must be at least " + MIN_JWT_SECRET_BYTES + " bytes for HS256");
        }
    }

    private static void validateEncryptionKeys(int activeKeyVersion, String encryptionKeys) {
        if (activeKeyVersion < 1) {
            throw new IllegalStateException("monitor.encryption.active-key-version must be >= 1");
        }
        if (encryptionKeys == null || encryptionKeys.isBlank()) {
            throw new IllegalStateException(
                    "monitor.encryption.keys must be configured in prod/production");
        }

        Set<Integer> versions = new HashSet<>();
        String[] entries = encryptionKeys.split(",");
        for (String rawEntry : entries) {
            String entry = rawEntry.trim();
            if (entry.isEmpty()) {
                continue;
            }
            int colonIdx = entry.indexOf(':');
            if (colonIdx <= 0 || colonIdx == entry.length() - 1) {
                throw new IllegalStateException(
                        "monitor.encryption.keys entries must use <version>:<base64-32-byte-key> format");
            }

            int version;
            try {
                version = Integer.parseInt(entry.substring(0, colonIdx).trim());
            } catch (NumberFormatException ex) {
                throw new IllegalStateException(
                        "monitor.encryption.keys contains a non-numeric key version");
            }
            if (version < 1) {
                throw new IllegalStateException("monitor.encryption.keys version must be >= 1");
            }

            String encodedKey = entry.substring(colonIdx + 1).trim();
            if (encodedKey.isEmpty() || isPlaceholder(encodedKey)) {
                throw new IllegalStateException(
                        "monitor.encryption.keys must not use a placeholder value in prod/production");
            }

            byte[] keyBytes;
            try {
                keyBytes = Base64.getDecoder().decode(encodedKey);
            } catch (IllegalArgumentException ex) {
                throw new IllegalStateException(
                        "monitor.encryption.keys contains invalid base64 key material for version " + version);
            }
            if (keyBytes.length != AES_KEY_BYTES) {
                throw new IllegalStateException(
                        "monitor.encryption.keys entry for version " + version + " must decode to 32 bytes (256 bits)");
            }
            if (!versions.add(version)) {
                throw new IllegalStateException(
                        "Duplicate encryption key version in monitor.encryption.keys: " + version);
            }
        }

        if (versions.isEmpty() || !versions.contains(activeKeyVersion)) {
            throw new IllegalStateException(
                    "monitor.encryption.keys must contain a valid key for activeKeyVersion=" + activeKeyVersion);
        }
    }

    private static void validateGoogleOAuth(
            String googleClientId,
            String googleClientSecret,
            String googleAllowedRedirectUris,
            String googleTokenUri,
            String googleJwksUri) {
        validateRequiredSecret(googleClientId, "monitor.auth.google.client-id");
        validateRequiredSecret(googleClientSecret, "monitor.auth.google.client-secret");

        if (googleAllowedRedirectUris == null || googleAllowedRedirectUris.isBlank()) {
            throw new IllegalStateException(
                    "monitor.auth.google.allowed-redirect-uris must be configured when Google OAuth is enabled in prod/production");
        }

        int uriCount = 0;
        for (String rawUri : googleAllowedRedirectUris.split(",")) {
            String uri = rawUri.trim();
            if (uri.isEmpty()) {
                continue;
            }
            validateHttpsUri(uri, "monitor.auth.google.allowed-redirect-uris", true);
            uriCount++;
        }

        if (uriCount == 0) {
            throw new IllegalStateException(
                    "monitor.auth.google.allowed-redirect-uris must contain at least one https:// URI in prod/production");
        }

        if (googleTokenUri != null && !googleTokenUri.isBlank()) {
            validateHttpsUri(googleTokenUri.trim(), "monitor.auth.google.token-uri", false);
        }
        if (googleJwksUri != null && !googleJwksUri.isBlank()) {
            validateHttpsUri(googleJwksUri.trim(), "monitor.auth.google.jwks-uri", false);
        }
    }

    private static void validateHttpsUri(String rawUri, String propertyName, boolean forbidFragmentAndUserInfo) {
        if (isPlaceholder(rawUri)) {
            throw new IllegalStateException(
                    propertyName + " must not use a placeholder value in prod/production");
        }
        URI parsed;
        try {
            parsed = URI.create(rawUri);
        } catch (IllegalArgumentException ex) {
            throw new IllegalStateException(
                    propertyName + " contains an invalid URI in prod/production");
        }
        if (!"https".equalsIgnoreCase(parsed.getScheme())
                || parsed.getHost() == null
                || parsed.getHost().isBlank()) {
            throw new IllegalStateException(
                    propertyName + " entries must be valid https:// URIs in prod/production");
        }
        if (forbidFragmentAndUserInfo
                && (parsed.getRawFragment() != null || parsed.getRawUserInfo() != null)) {
            throw new IllegalStateException(
                    propertyName + " must not contain userinfo or fragments in prod/production");
        }
    }

    private static boolean isPlaceholder(String value) {
        return value.trim().toLowerCase(Locale.ROOT).startsWith(PLACEHOLDER_PREFIX);
    }
}
