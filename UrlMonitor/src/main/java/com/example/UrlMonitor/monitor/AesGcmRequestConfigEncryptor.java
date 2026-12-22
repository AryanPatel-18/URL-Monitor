package com.example.UrlMonitor.monitor;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import javax.crypto.Cipher;
import javax.crypto.SecretKey;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * AES-256-GCM implementation of {@link RequestConfigEncryptor} supporting versioned key rotation (D-JSONB).
 */
@Component
public class AesGcmRequestConfigEncryptor implements RequestConfigEncryptor {

    public static final int MAX_BODY_BYTES = 64 * 1024;
    private static final int AES_KEY_BYTES = 32;
    private static final int GCM_IV_BYTES = 12;
    private static final int GCM_TAG_BITS = 128;
    private static final String AES_GCM_TRANSFORMATION = "AES/GCM/NoPadding";

    private static final Set<String> AUTO_SECRET_HEADERS = Set.of(
            "authorization",
            "cookie",
            "x-api-key"
    );

    private static final int MAX_HEADERS = 50;
    private static final int MAX_HEADER_NAME_LENGTH = 256;
    private static final int MAX_HEADER_VALUE_LENGTH = 8192;
    private static final int MAX_AUTH_CREDENTIAL_LENGTH = 8192;
    private static final int MAX_API_KEY_NAME_LENGTH = 256;
    private static final int MAX_ASSERTION_ITEMS = 20;
    private static final int MAX_JSON_PATH_LENGTH = 256;
    private static final Pattern STRICT_JSON_PATH_PATTERN =
            Pattern.compile("^\\$(?:\\.[A-Za-z0-9_-]+|\\[\\d+\\])+$");

    private final int activeKeyVersion;
    private final Map<Integer, SecretKey> keysByVersion;
    private final SecureRandom secureRandom = new SecureRandom();

    @Autowired
    public AesGcmRequestConfigEncryptor(
            @Value("${monitor.encryption.active-key-version:1}") int activeKeyVersion,
            @Value("${monitor.encryption.keys:}") String keysSpec) {
        if (activeKeyVersion < 1) {
            throw new IllegalArgumentException("monitor.encryption.active-key-version must be >= 1");
        }
        this.activeKeyVersion = activeKeyVersion;
        this.keysByVersion = parseKeys(keysSpec);
    }

    @Override
    public RequestConfig.EncryptedEnvelope encrypt(String plaintext) {
        if (plaintext == null) {
            return null;
        }
        SecretKey key = keysByVersion.get(activeKeyVersion);
        if (key == null) {
            throw new IllegalStateException(
                    "No AES-256 encryption key configured for active keyVersion=" + activeKeyVersion);
        }
        try {
            byte[] iv = new byte[GCM_IV_BYTES];
            secureRandom.nextBytes(iv);

            Cipher cipher = Cipher.getInstance(AES_GCM_TRANSFORMATION);
            cipher.init(Cipher.ENCRYPT_MODE, key, new GCMParameterSpec(GCM_TAG_BITS, iv));
            byte[] ciphertext = cipher.doFinal(plaintext.getBytes(StandardCharsets.UTF_8));

            return new RequestConfig.EncryptedEnvelope(
                    activeKeyVersion,
                    Base64.getEncoder().encodeToString(iv),
                    Base64.getEncoder().encodeToString(ciphertext)
            );
        } catch (GeneralSecurityException ex) {
            throw new IllegalStateException("Failed to encrypt secret value", ex);
        }
    }

    @Override
    public String decrypt(RequestConfig.EncryptedEnvelope envelope) {
        if (envelope == null) {
            return null;
        }
        SecretKey key = keysByVersion.get(envelope.keyVersion());
        if (key == null) {
            throw new IllegalStateException(
                    "No AES-256 decryption key configured for keyVersion=" + envelope.keyVersion());
        }
        try {
            byte[] iv = Base64.getDecoder().decode(envelope.iv());
            if (iv.length != GCM_IV_BYTES) {
                throw new IllegalArgumentException("Invalid AES-GCM IV length");
            }
            byte[] ciphertext = Base64.getDecoder().decode(envelope.ciphertext());

            Cipher cipher = Cipher.getInstance(AES_GCM_TRANSFORMATION);
            cipher.init(Cipher.DECRYPT_MODE, key, new GCMParameterSpec(GCM_TAG_BITS, iv));
            byte[] plaintextBytes = cipher.doFinal(ciphertext);
            return new String(plaintextBytes, StandardCharsets.UTF_8);
        } catch (GeneralSecurityException | IllegalArgumentException ex) {
            throw new IllegalStateException("Failed to decrypt secret envelope for keyVersion=" + envelope.keyVersion(), ex);
        }
    }

    @Override
    public RequestConfig encryptForStorage(RequestConfigInput input) {
        if (input == null) {
            return null;
        }
        int schemaVersion = resolveSchemaVersion(input);

        List<RequestConfig.HeaderEntry> storedHeaders = encryptHeaders(input.headers(), null, null, false);
        RequestConfig.BodyConfig storedBody = encryptBody(input.body(), null, false);
        RequestConfig.AuthConfig storedAuth = encryptAuth(input.auth());
        RequestConfig.AssertionsConfig validatedAssertions = validateAssertions(input.assertions());

        return new RequestConfig(
                schemaVersion,
                storedHeaders,
                storedBody,
                storedAuth,
                validatedAssertions
        );
    }

    @Override
    public RequestConfig encryptForUpdate(
            RequestConfigInput input,
            RequestConfig existingStored,
            RequestConfig inheritedDefaults) {
        if (input == null) {
            return null;
        }
        int schemaVersion = resolveSchemaVersion(input);

        List<RequestConfig.HeaderEntry> storedHeaders = encryptHeaders(
                input.headers(), existingStored, inheritedDefaults, true);
        RequestConfig.BodyConfig storedBody = encryptBody(input.body(), existingStored, true);
        RequestConfig.AuthConfig storedAuth = encryptAuthForUpdate(
                input.auth(), existingStored, inheritedDefaults);
        RequestConfig.AssertionsConfig validatedAssertions = validateAssertions(input.assertions());

        return new RequestConfig(
                schemaVersion,
                storedHeaders,
                storedBody,
                storedAuth,
                validatedAssertions
        );
    }

    @Override
    public RequestConfig encryptForMonitorDefaults(
            RequestConfigInput input,
            RequestConfig existingDefaults) {
        if (input == null) {
            return null;
        }
        if (input.body() != null || input.assertions() != null) {
            throw new MonitorValidationException(
                    "Monitor defaultRequestConfig only supports headers and auth");
        }
        int schemaVersion = resolveSchemaVersion(input);

        List<RequestConfig.HeaderEntry> storedHeaders = encryptHeaders(
                input.headers(), existingDefaults, null, true);
        RequestConfig.AuthConfig storedAuth = (input.auth() == null
                || input.auth().type() == null
                || input.auth().type() == RequestConfig.AuthType.NONE)
                ? null
                : encryptAuthForUpdate(input.auth(), existingDefaults, null);

        return new RequestConfig(
                schemaVersion,
                storedHeaders,
                null,
                storedAuth,
                null
        );
    }

    @Override
    public DecryptedRequestConfig decryptForExecution(RequestConfig stored) {
        if (stored == null) {
            return null;
        }
        List<DecryptedRequestConfig.DecryptedHeader> headers = new ArrayList<>();
        if (stored.headers() != null) {
            for (RequestConfig.HeaderEntry entry : stored.headers()) {
                String value = entry.isSecret()
                        ? decrypt(entry.encryptedValue())
                        : entry.value();
                headers.add(new DecryptedRequestConfig.DecryptedHeader(entry.name(), value, entry.isSecret()));
            }
        }

        DecryptedRequestConfig.DecryptedBody body = null;
        if (stored.body() != null) {
            RequestConfig.BodyConfig b = stored.body();
            String content = b.isSecret()
                    ? decrypt(b.encryptedContent())
                    : b.content();
            body = new DecryptedRequestConfig.DecryptedBody(b.contentType(), content, b.isSecret());
        }

        DecryptedRequestConfig.DecryptedAuth auth = null;
        if (stored.auth() != null) {
            RequestConfig.AuthConfig a = stored.auth();
            auth = new DecryptedRequestConfig.DecryptedAuth(
                    a.type(),
                    decrypt(a.token()),
                    decrypt(a.username()),
                    decrypt(a.password()),
                    a.apiKeyName(),
                    a.apiKeyIn(),
                    decrypt(a.apiKeyValue())
            );
        }

        return new DecryptedRequestConfig(
                stored.schemaVersion(),
                List.copyOf(headers),
                body,
                auth,
                stored.assertions()
        );
    }

    @Override
    public RequestConfigView redactForApi(RequestConfig stored) {
        if (stored == null) {
            return null;
        }
        List<RequestConfigView.HeaderView> headerViews = stored.headers() == null
                ? List.of()
                : stored.headers().stream()
                .map(h -> new RequestConfigView.HeaderView(
                        h.name(),
                        h.isSecret() ? RequestConfigView.REDACTED_VALUE : h.value(),
                        h.isSecret()))
                .toList();

        RequestConfigView.BodyView bodyView = null;
        if (stored.body() != null) {
            RequestConfig.BodyConfig b = stored.body();
            bodyView = new RequestConfigView.BodyView(
                    b.contentType(),
                    b.isSecret() ? RequestConfigView.REDACTED_VALUE : b.content(),
                    b.isSecret()
            );
        }

        RequestConfigView.AuthView authView = null;
        if (stored.auth() != null) {
            RequestConfig.AuthConfig a = stored.auth();
            boolean hasCreds = a.type() != null && a.type() != RequestConfig.AuthType.NONE
                    && (a.token() != null || a.password() != null || a.username() != null || a.apiKeyValue() != null);
            authView = new RequestConfigView.AuthView(
                    a.type(),
                    hasCreds,
                    a.apiKeyName(),
                    a.apiKeyIn(),
                    hasCreds ? RequestConfigView.REDACTED_VALUE : null
            );
        }

        return new RequestConfigView(
                stored.schemaVersion(),
                headerViews,
                bodyView,
                authView,
                stored.assertions()
        );
    }

    public static boolean isSensitiveHeaderName(String name) {
        if (name == null) {
            return false;
        }
        return AUTO_SECRET_HEADERS.contains(name.trim().toLowerCase(Locale.ROOT));
    }

    private static int resolveSchemaVersion(RequestConfigInput input) {
        int schemaVersion = input.schemaVersion() == null
                ? RequestConfig.CURRENT_SCHEMA_VERSION
                : input.schemaVersion();
        if (schemaVersion != RequestConfig.CURRENT_SCHEMA_VERSION) {
            throw new MonitorValidationException("Unsupported requestConfig schemaVersion: " + schemaVersion);
        }
        return schemaVersion;
    }

    private static Map<String, RequestConfig.HeaderEntry> indexHeadersByName(RequestConfig config) {
        if (config == null || config.headers() == null || config.headers().isEmpty()) {
            return Map.of();
        }
        Map<String, RequestConfig.HeaderEntry> indexed = new HashMap<>();
        for (RequestConfig.HeaderEntry entry : config.headers()) {
            if (entry != null && entry.name() != null) {
                indexed.put(entry.name().trim().toLowerCase(Locale.ROOT), entry);
            }
        }
        return indexed;
    }

    private List<RequestConfig.HeaderEntry> encryptHeaders(
            List<RequestConfigInput.HeaderInput> inputs,
            RequestConfig existingStored,
            RequestConfig inheritedDefaults,
            boolean allowUpdate) {
        if (inputs == null || inputs.isEmpty()) {
            return List.of();
        }
        if (inputs.size() > MAX_HEADERS) {
            throw new MonitorValidationException("Too many headers; maximum allowed is " + MAX_HEADERS);
        }
        Map<String, RequestConfig.HeaderEntry> existingByName = allowUpdate
                ? indexHeadersByName(existingStored)
                : Map.of();
        Map<String, RequestConfig.HeaderEntry> defaultsByName = allowUpdate
                ? indexHeadersByName(inheritedDefaults)
                : Map.of();

        List<RequestConfig.HeaderEntry> entries = new ArrayList<>(inputs.size());
        for (RequestConfigInput.HeaderInput input : inputs) {
            if (input == null || input.name() == null || input.name().isBlank()) {
                throw new MonitorValidationException("Header name must not be blank");
            }
            if (containsCrlfOrNull(input.name())) {
                throw new MonitorValidationException("Header name must not contain CR, LF, or NUL characters");
            }
            String trimmedName = input.name().trim();
            if (trimmedName.length() > MAX_HEADER_NAME_LENGTH) {
                throw new MonitorValidationException("Header name exceeds " + MAX_HEADER_NAME_LENGTH + " characters");
            }
            String normalizedName = trimmedName.toLowerCase(Locale.ROOT);
            boolean isSecret = Boolean.TRUE.equals(input.isSecret()) || isSensitiveHeaderName(trimmedName);

            if (!isSecret) {
                if (input.value() == null) {
                    throw new MonitorValidationException("Header value must not be null for header: " + trimmedName);
                }
                validateBoundedSingleLine(input.value(), MAX_HEADER_VALUE_LENGTH, "Header value for header: " + trimmedName);
                if (allowUpdate && RequestConfigView.REDACTED_VALUE.equals(input.value())) {
                    RequestConfig.HeaderEntry existingEntry = existingByName.get(normalizedName);
                    RequestConfig.HeaderEntry defaultEntry = defaultsByName.get(normalizedName);
                    if ((existingEntry != null && existingEntry.isSecret())
                            || (defaultEntry != null && defaultEntry.isSecret())) {
                        throw new MonitorValidationException(
                                "Cannot clear secret flag while submitting redacted placeholder for header: " + trimmedName);
                    }
                }
                entries.add(new RequestConfig.HeaderEntry(trimmedName, input.value(), false, null));
                continue;
            }

            if (!allowUpdate) {
                if (input.value() == null) {
                    throw new MonitorValidationException("Header value must not be null for header: " + trimmedName);
                }
                if (RequestConfigView.REDACTED_VALUE.equals(input.value())) {
                    throw new MonitorValidationException(
                            "Secret header value must not use redacted placeholder on creation: " + trimmedName);
                }
                validateBoundedSingleLine(input.value(), MAX_HEADER_VALUE_LENGTH, "Header value for header: " + trimmedName);
                entries.add(new RequestConfig.HeaderEntry(trimmedName, null, true, encrypt(input.value())));
            } else if (input.value() == null || RequestConfigView.REDACTED_VALUE.equals(input.value())) {
                RequestConfig.HeaderEntry existingEntry = existingByName.get(normalizedName);
                RequestConfig.HeaderEntry defaultEntry = defaultsByName.get(normalizedName);
                if (existingEntry != null && existingEntry.isSecret() && existingEntry.encryptedValue() != null) {
                    entries.add(new RequestConfig.HeaderEntry(
                            trimmedName, null, true, existingEntry.encryptedValue()));
                } else if (existingEntry == null
                        && defaultEntry != null
                        && defaultEntry.isSecret()
                        && defaultEntry.encryptedValue() != null) {
                    // Preserve monitor-level secret header inheritance without copying encrypted envelope into child.
                    continue;
                } else {
                    throw new MonitorValidationException(
                            "Secret header value must not be null or redacted placeholder without an existing secret: " + trimmedName);
                }
            } else {
                validateBoundedSingleLine(input.value(), MAX_HEADER_VALUE_LENGTH, "Header value for header: " + trimmedName);
                entries.add(new RequestConfig.HeaderEntry(trimmedName, null, true, encrypt(input.value())));
            }
        }
        return entries;
    }

    private RequestConfig.BodyConfig encryptBody(
            RequestConfigInput.BodyInput input,
            RequestConfig existingStored,
            boolean allowUpdate) {
        if (input == null) {
            return null;
        }
        if (input.contentType() != null && containsCrlfOrNull(input.contentType())) {
            throw new MonitorValidationException("Body contentType must not contain CR, LF, or NUL characters");
        }
        String contentType = input.contentType() == null ? null : input.contentType().trim();
        if (contentType != null && contentType.length() > 255) {
            throw new MonitorValidationException("Body contentType exceeds 255 characters");
        }
        String content = input.content();
        boolean isSecret = Boolean.TRUE.equals(input.isSecret());

        if (isSecret) {
            if (!allowUpdate) {
                if (RequestConfigView.REDACTED_VALUE.equals(content)) {
                    throw new MonitorValidationException(
                            "Secret body content must not use redacted placeholder on creation");
                }
                if (content != null) {
                    validateBodyLength(content);
                    return new RequestConfig.BodyConfig(contentType, null, true, encrypt(content));
                }
                return new RequestConfig.BodyConfig(contentType, null, true, null);
            }
            if (content == null || RequestConfigView.REDACTED_VALUE.equals(content)) {
                if (existingStored != null
                        && existingStored.body() != null
                        && existingStored.body().isSecret()
                        && existingStored.body().encryptedContent() != null) {
                    return new RequestConfig.BodyConfig(
                            contentType, null, true, existingStored.body().encryptedContent());
                }
                throw new MonitorValidationException(
                        "Secret body content must not be null or redacted placeholder without an existing secret body");
            }
            validateBodyLength(content);
            return new RequestConfig.BodyConfig(contentType, null, true, encrypt(content));
        }

        if (allowUpdate
                && existingStored != null
                && existingStored.body() != null
                && existingStored.body().isSecret()
                && RequestConfigView.REDACTED_VALUE.equals(content)) {
            throw new MonitorValidationException(
                    "Cannot clear secret flag while submitting redacted placeholder for body");
        }
        if (content != null) {
            validateBodyLength(content);
        }
        return new RequestConfig.BodyConfig(contentType, content, false, null);
    }

    private static void validateBodyLength(String content) {
        if (content.getBytes(StandardCharsets.UTF_8).length > MAX_BODY_BYTES) {
            throw new MonitorValidationException("Request body exceeds maximum allowed size of 64 KB");
        }
    }

    private RequestConfig.AuthConfig encryptAuth(RequestConfigInput.AuthInput input) {
        if (input == null || input.type() == null) {
            return null;
        }
        return switch (input.type()) {
            case NONE -> RequestConfig.AuthConfig.none();
            case BEARER -> {
                if (isBlankOrRedacted(input.token())) {
                    throw new MonitorValidationException("BEARER auth requires a non-blank, non-redacted token");
                }
                validateBoundedSingleLine(input.token(), MAX_AUTH_CREDENTIAL_LENGTH, "BEARER token");
                yield new RequestConfig.AuthConfig(
                        RequestConfig.AuthType.BEARER,
                        encrypt(input.token()),
                        null,
                        null,
                        null,
                        null,
                        null
                );
            }
            case BASIC -> {
                if (isBlankOrRedacted(input.username()) || isBlankOrRedacted(input.password())) {
                    throw new MonitorValidationException("BASIC auth requires non-blank, non-redacted username and password");
                }
                validateBoundedSingleLine(input.username(), MAX_AUTH_CREDENTIAL_LENGTH, "BASIC username");
                validateBoundedSingleLine(input.password(), MAX_AUTH_CREDENTIAL_LENGTH, "BASIC password");
                yield new RequestConfig.AuthConfig(
                        RequestConfig.AuthType.BASIC,
                        null,
                        encrypt(input.username()),
                        encrypt(input.password()),
                        null,
                        null,
                        null
                );
            }
            case API_KEY -> {
                if (input.apiKeyName() == null || input.apiKeyName().isBlank()
                        || isBlankOrRedacted(input.apiKeyValue())) {
                    throw new MonitorValidationException("API_KEY auth requires apiKeyName and non-redacted apiKeyValue");
                }
                String trimmedKeyName = validateApiKeyName(input.apiKeyName());
                validateBoundedSingleLine(input.apiKeyValue(), MAX_AUTH_CREDENTIAL_LENGTH, "apiKeyValue");
                RequestConfig.ApiKeyLocation location = input.apiKeyIn() == null
                        ? RequestConfig.ApiKeyLocation.HEADER
                        : input.apiKeyIn();
                yield new RequestConfig.AuthConfig(
                        RequestConfig.AuthType.API_KEY,
                        null,
                        null,
                        null,
                        trimmedKeyName,
                        location,
                        encrypt(input.apiKeyValue())
                );
            }
        };
    }

    private RequestConfig.AuthConfig encryptAuthForUpdate(
            RequestConfigInput.AuthInput input,
            RequestConfig existingStored,
            RequestConfig inheritedDefaults) {
        if (input == null || input.type() == null) {
            return null;
        }
        if (existingStored != null
                && existingStored.auth() != null
                && existingStored.auth().type() == input.type()) {
            RequestConfig.AuthConfig existingAuth = existingStored.auth();
            return switch (input.type()) {
                case NONE -> RequestConfig.AuthConfig.none();
                case BEARER -> new RequestConfig.AuthConfig(
                        RequestConfig.AuthType.BEARER,
                        resolveUpdatedSecretEnvelope(input.token(), existingAuth.token(), "BEARER token"),
                        null,
                        null,
                        null,
                        null,
                        null
                );
                case BASIC -> new RequestConfig.AuthConfig(
                        RequestConfig.AuthType.BASIC,
                        null,
                        resolveUpdatedSecretEnvelope(input.username(), existingAuth.username(), "BASIC username"),
                        resolveUpdatedSecretEnvelope(input.password(), existingAuth.password(), "BASIC password"),
                        null,
                        null,
                        null
                );
                case API_KEY -> {
                    String trimmedKeyName = (input.apiKeyName() == null || input.apiKeyName().isBlank())
                            ? existingAuth.apiKeyName()
                            : validateApiKeyName(input.apiKeyName());
                    if (trimmedKeyName == null || trimmedKeyName.isBlank()) {
                        throw new MonitorValidationException("API_KEY auth requires apiKeyName and apiKeyValue");
                    }
                    RequestConfig.ApiKeyLocation location = input.apiKeyIn() != null
                            ? input.apiKeyIn()
                            : (existingAuth.apiKeyIn() != null
                                    ? existingAuth.apiKeyIn()
                                    : RequestConfig.ApiKeyLocation.HEADER);
                    yield new RequestConfig.AuthConfig(
                            RequestConfig.AuthType.API_KEY,
                            null,
                            null,
                            null,
                            trimmedKeyName,
                            location,
                            resolveUpdatedSecretEnvelope(input.apiKeyValue(), existingAuth.apiKeyValue(), "apiKeyValue")
                    );
                }
            };
        }

        if ((existingStored == null || existingStored.auth() == null)
                && inheritedDefaults != null
                && inheritedDefaults.auth() != null
                && inheritedDefaults.auth().type() == input.type()
                && isUniformRedactedInheritedAuth(input, inheritedDefaults.auth())) {
            return null;
        }

        return encryptAuth(input);
    }

    private RequestConfig.EncryptedEnvelope resolveUpdatedSecretEnvelope(
            String supplied,
            RequestConfig.EncryptedEnvelope existingEnvelope,
            String fieldName) {
        if (isBlankOrRedacted(supplied)) {
            if (existingEnvelope == null) {
                throw new MonitorValidationException(fieldName + " is required");
            }
            return existingEnvelope;
        }
        validateBoundedSingleLine(supplied, MAX_AUTH_CREDENTIAL_LENGTH, fieldName);
        return encrypt(supplied);
    }

    private static boolean isUniformRedactedInheritedAuth(
            RequestConfigInput.AuthInput input,
            RequestConfig.AuthConfig defaultAuth) {
        return switch (input.type()) {
            case NONE -> false;
            case BEARER -> isBlankOrRedacted(input.token());
            case BASIC -> isBlankOrRedacted(input.username()) && isBlankOrRedacted(input.password());
            case API_KEY -> isBlankOrRedacted(input.apiKeyValue())
                    && (input.apiKeyName() == null || input.apiKeyName().trim().equals(defaultAuth.apiKeyName()))
                    && (input.apiKeyIn() == null || input.apiKeyIn() == defaultAuth.apiKeyIn());
        };
    }

    private static String validateApiKeyName(String apiKeyName) {
        if (containsCrlfOrNull(apiKeyName)) {
            throw new MonitorValidationException("apiKeyName must not contain CR, LF, or NUL characters");
        }
        String trimmedKeyName = apiKeyName.trim();
        validateBoundedSingleLine(trimmedKeyName, MAX_API_KEY_NAME_LENGTH, "apiKeyName");
        return trimmedKeyName;
    }

    private static boolean isBlankOrRedacted(String value) {
        return value == null || value.isBlank() || RequestConfigView.REDACTED_VALUE.equals(value);
    }

    private RequestConfig.AssertionsConfig validateAssertions(RequestConfig.AssertionsConfig assertions) {
        if (assertions == null) {
            return null;
        }
        if (assertions.acceptedStatusCodes() != null) {
            if (assertions.acceptedStatusCodes().size() > MAX_ASSERTION_ITEMS) {
                throw new MonitorValidationException("Too many acceptedStatusCodes assertions");
            }
            for (Integer code : assertions.acceptedStatusCodes()) {
                if (code == null || code < 100 || code > 599) {
                    throw new MonitorValidationException("Accepted HTTP status code must be between 100 and 599");
                }
            }
        }
        if (assertions.bodyContains() != null) {
            if (assertions.bodyContains().size() > MAX_ASSERTION_ITEMS) {
                throw new MonitorValidationException("Too many bodyContains assertions");
            }
            for (String fragment : assertions.bodyContains()) {
                if (fragment == null || fragment.length() > 1024) {
                    throw new MonitorValidationException("bodyContains assertion must be non-null and <= 1024 characters");
                }
            }
        }
        if (assertions.headerEquals() != null) {
            if (assertions.headerEquals().size() > MAX_ASSERTION_ITEMS) {
                throw new MonitorValidationException("Too many headerEquals assertions");
            }
            for (Map.Entry<String, String> entry : assertions.headerEquals().entrySet()) {
                if (entry.getKey() == null || entry.getKey().isBlank() || entry.getValue() == null) {
                    throw new MonitorValidationException("headerEquals entries require non-blank header name and non-null value");
                }
                if (containsCrlfOrNull(entry.getKey())) {
                    throw new MonitorValidationException("headerEquals header name must not contain CR, LF, or NUL characters");
                }
                String trimmedHeader = entry.getKey().trim();
                if (trimmedHeader.length() > MAX_HEADER_NAME_LENGTH) {
                    throw new MonitorValidationException("headerEquals header name exceeds " + MAX_HEADER_NAME_LENGTH + " characters");
                }
                validateBoundedSingleLine(
                        entry.getValue(),
                        MAX_HEADER_VALUE_LENGTH,
                        "headerEquals value for header: " + trimmedHeader);
            }
        }
        if (assertions.jsonPath() != null) {
            if (assertions.jsonPath().size() > MAX_ASSERTION_ITEMS) {
                throw new MonitorValidationException("Too many jsonPath assertions");
            }
            for (RequestConfig.JsonPathAssertion jp : assertions.jsonPath()) {
                if (jp == null || jp.path() == null || jp.path().isBlank()) {
                    throw new MonitorValidationException("jsonPath assertion path must not be blank");
                }
                if (jp.path().length() > MAX_JSON_PATH_LENGTH) {
                    throw new MonitorValidationException("jsonPath assertion path exceeds " + MAX_JSON_PATH_LENGTH + " characters");
                }
                if (!STRICT_JSON_PATH_PATTERN.matcher(jp.path()).matches()) {
                    throw new MonitorValidationException(
                            "jsonPath assertion path must use bounded dot/index syntax (e.g. $.data.items[0].status)");
                }
                if (jp.op() == null) {
                    throw new MonitorValidationException("jsonPath assertion operator is required");
                }
                if (jp.op() != RequestConfig.JsonPathOperator.EXISTS
                        && jp.op() != RequestConfig.JsonPathOperator.NOT_EXISTS
                        && jp.expected() == null) {
                    throw new MonitorValidationException("jsonPath assertion requires expected value for op " + jp.op());
                }
            }
        }
        return assertions;
    }

    private static void validateBoundedSingleLine(String value, int maxLength, String fieldName) {
        if (value.length() > maxLength) {
            throw new MonitorValidationException(fieldName + " exceeds " + maxLength + " characters");
        }
        if (containsCrlfOrNull(value)) {
            throw new MonitorValidationException(fieldName + " must not contain CR, LF, or NUL characters");
        }
    }

    private static boolean containsCrlfOrNull(String value) {
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c == '\r' || c == '\n' || c == '\0') {
                return true;
            }
        }
        return false;
    }

    private static Map<Integer, SecretKey> parseKeys(String keysSpec) {
        if (keysSpec == null || keysSpec.isBlank()) {
            return Map.of();
        }
        Map<Integer, SecretKey> parsed = new HashMap<>();
        String[] entries = keysSpec.split(",");
        for (String rawEntry : entries) {
            String entry = rawEntry.trim();
            if (entry.isEmpty()) {
                continue;
            }
            int colonIdx = entry.indexOf(':');
            if (colonIdx <= 0 || colonIdx == entry.length() - 1) {
                throw new IllegalArgumentException(
                        "Invalid monitor.encryption.keys entry; expected <version>:<base64-32-byte-key>");
            }
            int version = Integer.parseInt(entry.substring(0, colonIdx).trim());
            if (version < 1) {
                throw new IllegalArgumentException("Encryption key version must be >= 1");
            }
            byte[] keyBytes = Base64.getDecoder().decode(entry.substring(colonIdx + 1).trim());
            if (keyBytes.length != AES_KEY_BYTES) {
                throw new IllegalArgumentException(
                        "Encryption key for version " + version + " must decode to 32 bytes (256 bits)");
            }
            if (parsed.containsKey(version)) {
                throw new IllegalArgumentException("Duplicate encryption key version: " + version);
            }
            parsed.put(version, new SecretKeySpec(keyBytes, "AES"));
        }
        return Collections.unmodifiableMap(parsed);
    }
}
