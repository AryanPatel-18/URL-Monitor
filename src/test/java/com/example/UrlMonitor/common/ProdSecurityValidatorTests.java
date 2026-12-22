package com.example.UrlMonitor.common;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.ConfigDataApplicationContextInitializer;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class ProdSecurityValidatorTests {

    private static final String VALID_AES_KEY_V1 =
            Base64.getEncoder().encodeToString("0123456789abcdef0123456789abcdef".getBytes(StandardCharsets.UTF_8));
    private static final String VALID_AES_KEY_V2 =
            Base64.getEncoder().encodeToString("fedcba9876543210fedcba9876543210".getBytes(StandardCharsets.UTF_8));
    private static final String VALID_RAW_JWT = "0123456789abcdef0123456789abcdef";
    private static final String VALID_BASE64_JWT =
            "base64:" + Base64.getEncoder().encodeToString(VALID_RAW_JWT.getBytes(StandardCharsets.UTF_8));

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withInitializer(new ConfigDataApplicationContextInitializer())
            .withUserConfiguration(CommonConfig.class, ProdSecurityValidator.class);

    @Test
    void doesNotActivateOutsideProdProfiles() {
        for (String profile : List.of("", "test", "local", "docker")) {
            ApplicationContextRunner configured = runner;
            if (!profile.isEmpty()) {
                configured = configured.withPropertyValues("spring.profiles.active=" + profile);
            }
            configured.run(ctx -> {
                assertThat(ctx).hasNotFailed();
                assertThat(ctx).doesNotHaveBean(ProdSecurityValidator.class);
            });
        }
    }

    @Test
    void passesUnderProdAndProductionProfilesWithValidSecretsAndProdProperties() {
        for (String profile : List.of("prod", "production")) {
            runner.withPropertyValues(
                            "spring.profiles.active=" + profile,
                            "spring.datasource.password=strong-postgres-secret",
                            "spring.data.redis.password=strong-redis-secret",
                            "monitor.auth.jwt.secret=" + VALID_RAW_JWT,
                            "monitor.encryption.active-key-version=1",
                            "monitor.encryption.keys=1:" + VALID_AES_KEY_V1
                    )
                    .run(ctx -> {
                        assertThat(ctx).hasNotFailed();
                        assertThat(ctx).hasSingleBean(ProdSecurityValidator.class);
                        assertThat(ctx.getEnvironment().getProperty("management.server.port"))
                                .isEqualTo("9091");
                        assertThat(ctx.getEnvironment().getProperty("server.forward-headers-strategy"))
                                .isEqualTo("framework");
                        assertThat(ctx.getEnvironment().getProperty("management.health.mail.enabled"))
                                .isEqualTo("false");
                        assertThat(ctx.getEnvironment().getProperty("server.shutdown"))
                                .isEqualTo("graceful");
                    });
        }

        // Base64-prefixed JWT secret & rotated active key version 2
        runner.withPropertyValues(
                        "spring.profiles.active=prod",
                        "spring.datasource.password=strong-postgres-secret",
                        "spring.data.redis.password=strong-redis-secret",
                        "monitor.auth.jwt.secret=" + VALID_BASE64_JWT,
                        "monitor.encryption.active-key-version=2",
                        "monitor.encryption.keys=1:" + VALID_AES_KEY_V1 + ",2:" + VALID_AES_KEY_V2
                )
                .run(ctx -> {
                    assertThat(ctx).hasNotFailed();
                    assertThat(ctx).hasSingleBean(ProdSecurityValidator.class);
                });
    }

    @Test
    void rejectsLoadtestProfileCoActivation() {
        for (String profiles : List.of("prod,loadtest", "production,loadtest")) {
            runner.withPropertyValues(
                            "spring.profiles.active=" + profiles,
                            "spring.datasource.password=strong-postgres-secret",
                            "spring.data.redis.password=strong-redis-secret",
                            "monitor.auth.jwt.secret=" + VALID_RAW_JWT,
                            "monitor.encryption.active-key-version=1",
                            "monitor.encryption.keys=1:" + VALID_AES_KEY_V1
                    )
                    .run(ctx -> {
                        assertThat(ctx).hasFailed();
                        assertThat(ctx.getStartupFailure()).hasRootCauseInstanceOf(IllegalStateException.class);
                    });
        }
    }

    @Test
    void rejectsBlankOrPlaceholderDbAndRedisPasswordsWithoutEchoingSecrets() {
        String dbPlaceholder = "replace_with_postgres_password_secret_marker";
        String redisPlaceholder = "replace_with_redis_password_secret_marker";

        assertFailureWithoutSecretEcho(
                dbPlaceholder,
                "spring.datasource.password=",
                "spring.data.redis.password=strong-redis-secret",
                "monitor.auth.jwt.secret=" + VALID_RAW_JWT,
                "monitor.encryption.keys=1:" + VALID_AES_KEY_V1
        );
        assertFailureWithoutSecretEcho(
                dbPlaceholder,
                "spring.datasource.password=" + dbPlaceholder,
                "spring.data.redis.password=strong-redis-secret",
                "monitor.auth.jwt.secret=" + VALID_RAW_JWT,
                "monitor.encryption.keys=1:" + VALID_AES_KEY_V1
        );
        assertFailureWithoutSecretEcho(
                redisPlaceholder,
                "spring.datasource.password=strong-postgres-secret",
                "spring.data.redis.password=",
                "monitor.auth.jwt.secret=" + VALID_RAW_JWT,
                "monitor.encryption.keys=1:" + VALID_AES_KEY_V1
        );
        assertFailureWithoutSecretEcho(
                redisPlaceholder,
                "spring.datasource.password=strong-postgres-secret",
                "spring.data.redis.password=" + redisPlaceholder,
                "monitor.auth.jwt.secret=" + VALID_RAW_JWT,
                "monitor.encryption.keys=1:" + VALID_AES_KEY_V1
        );
    }

    @Test
    void rejectsInvalidJwtSecretsWithoutEchoingSecretValue() {
        String shortRawJwt = "too-short-raw-jwt-secret-value";
        String shortBase64Jwt = "base64:" + Base64.getEncoder()
                .encodeToString("short-16-byte-k".getBytes(StandardCharsets.UTF_8));
        String invalidBase64Jwt = "base64:not!valid!base64!secret";
        String placeholderJwt = "replace_with_at_least_32_byte_random_secret_key";

        for (String badJwt : List.of("", shortRawJwt, shortBase64Jwt, invalidBase64Jwt, placeholderJwt)) {
            assertFailureWithoutSecretEcho(
                    badJwt,
                    "spring.datasource.password=strong-postgres-secret",
                    "spring.data.redis.password=strong-redis-secret",
                    "monitor.auth.jwt.secret=" + badJwt,
                    "monitor.encryption.keys=1:" + VALID_AES_KEY_V1
            );
        }
    }

    @Test
    void rejectsMalformedOrMissingEncryptionKeysWithoutEchoingKeyMaterial() {
        String shortAesKey = Base64.getEncoder()
                .encodeToString("only-16-bytes-ok".getBytes(StandardCharsets.UTF_8));
        String badKeySpec1 = "not_a_colon_pair_secret_marker";
        String badKeySpec2 = "abc:" + VALID_AES_KEY_V1;
        String badKeySpec3 = "1:replace_with_base64_encoded_32_byte_aes256_key";
        String badKeySpec4 = "1:" + shortAesKey;
        String badKeySpec5 = "1:invalid!base64!aes!secret";
        String duplicateVersionSpec = "1:" + VALID_AES_KEY_V1 + ",1:" + VALID_AES_KEY_V2;

        for (String badSpec : List.of(
                "",
                badKeySpec1,
                badKeySpec2,
                badKeySpec3,
                badKeySpec4,
                badKeySpec5,
                duplicateVersionSpec
        )) {
            assertFailureWithoutSecretEcho(
                    badSpec,
                    "spring.datasource.password=strong-postgres-secret",
                    "spring.data.redis.password=strong-redis-secret",
                    "monitor.auth.jwt.secret=" + VALID_RAW_JWT,
                    "monitor.encryption.active-key-version=1",
                    "monitor.encryption.keys=" + badSpec
            );
        }

        // Active key version missing from configured key map
        assertFailureWithoutSecretEcho(
                VALID_AES_KEY_V1,
                "spring.datasource.password=strong-postgres-secret",
                "spring.data.redis.password=strong-redis-secret",
                "monitor.auth.jwt.secret=" + VALID_RAW_JWT,
                "monitor.encryption.active-key-version=2",
                "monitor.encryption.keys=1:" + VALID_AES_KEY_V1
        );
    }

    @Test
    void allowsProdStartupWhenGoogleOAuthIsDisabledWithDefaultsOrPlaceholders() {
        runner.withPropertyValues(
                        "spring.profiles.active=prod",
                        "spring.datasource.password=strong-postgres-secret",
                        "spring.data.redis.password=strong-redis-secret",
                        "monitor.auth.jwt.secret=" + VALID_RAW_JWT,
                        "monitor.encryption.active-key-version=1",
                        "monitor.encryption.keys=1:" + VALID_AES_KEY_V1,
                        "monitor.auth.google.enabled=false",
                        "monitor.auth.google.client-id=",
                        "monitor.auth.google.client-secret=replace_with_google_secret",
                        "monitor.auth.google.allowed-redirect-uris=http://localhost:5173/auth/google/callback"
                )
                .run(ctx -> {
                    assertThat(ctx).hasNotFailed();
                    assertThat(ctx).hasSingleBean(ProdSecurityValidator.class);
                });
    }

    @Test
    void allowsProdAndProductionStartupWhenGoogleOAuthIsEnabledWithValidHttpsConfig() {
        for (String profile : List.of("prod", "production")) {
            runner.withPropertyValues(
                            "spring.profiles.active=" + profile,
                            "spring.datasource.password=strong-postgres-secret",
                            "spring.data.redis.password=strong-redis-secret",
                            "monitor.auth.jwt.secret=" + VALID_RAW_JWT,
                            "monitor.encryption.active-key-version=1",
                            "monitor.encryption.keys=1:" + VALID_AES_KEY_V1,
                            "monitor.auth.google.enabled=true",
                            "monitor.auth.google.client-id=1234567890-abc.apps.googleusercontent.com",
                            "monitor.auth.google.client-secret=strong-google-oauth-secret",
                            "monitor.auth.google.allowed-redirect-uris=https://app.example.com/auth/google/callback,HTTPS://admin.example.com/auth/google/callback",
                            "monitor.auth.google.token-uri=https://oauth2.googleapis.com/token",
                            "monitor.auth.google.jwks-uri=https://www.googleapis.com/oauth2/v3/certs"
                    )
                    .run(ctx -> {
                        assertThat(ctx).hasNotFailed();
                        assertThat(ctx).hasSingleBean(ProdSecurityValidator.class);
                    });
        }
    }

    @Test
    void rejectsInvalidGoogleOAuthConfigWhenEnabledWithoutEchoingSecrets() {
        String placeholderClientId = "replace_with_google_client_id_marker";
        String placeholderSecret = "replace_with_google_client_secret_marker";
        String validSecret = "super-sensitive-google-client-secret-marker";

        assertFailureWithoutSecretEcho(
                validSecret,
                "spring.datasource.password=strong-postgres-secret",
                "spring.data.redis.password=strong-redis-secret",
                "monitor.auth.jwt.secret=" + VALID_RAW_JWT,
                "monitor.encryption.keys=1:" + VALID_AES_KEY_V1,
                "monitor.auth.google.enabled=true",
                "monitor.auth.google.client-id=",
                "monitor.auth.google.client-secret=" + validSecret,
                "monitor.auth.google.allowed-redirect-uris=https://app.example.com/auth/google/callback"
        );
        assertFailureWithoutSecretEcho(
                placeholderClientId,
                "spring.datasource.password=strong-postgres-secret",
                "spring.data.redis.password=strong-redis-secret",
                "monitor.auth.jwt.secret=" + VALID_RAW_JWT,
                "monitor.encryption.keys=1:" + VALID_AES_KEY_V1,
                "monitor.auth.google.enabled=true",
                "monitor.auth.google.client-id=" + placeholderClientId,
                "monitor.auth.google.client-secret=" + validSecret,
                "monitor.auth.google.allowed-redirect-uris=https://app.example.com/auth/google/callback"
        );
        assertFailureWithoutSecretEcho(
                placeholderSecret,
                "spring.datasource.password=strong-postgres-secret",
                "spring.data.redis.password=strong-redis-secret",
                "monitor.auth.jwt.secret=" + VALID_RAW_JWT,
                "monitor.encryption.keys=1:" + VALID_AES_KEY_V1,
                "monitor.auth.google.enabled=true",
                "monitor.auth.google.client-id=1234567890-abc.apps.googleusercontent.com",
                "monitor.auth.google.client-secret=" + placeholderSecret,
                "monitor.auth.google.allowed-redirect-uris=https://app.example.com/auth/google/callback"
        );
        assertFailureWithoutSecretEcho(
                validSecret,
                "spring.datasource.password=strong-postgres-secret",
                "spring.data.redis.password=strong-redis-secret",
                "monitor.auth.jwt.secret=" + VALID_RAW_JWT,
                "monitor.encryption.keys=1:" + VALID_AES_KEY_V1,
                "monitor.auth.google.enabled=true",
                "monitor.auth.google.client-id=1234567890-abc.apps.googleusercontent.com",
                "monitor.auth.google.client-secret=",
                "monitor.auth.google.allowed-redirect-uris=https://app.example.com/auth/google/callback"
        );
        for (String badRedirectUris : List.of(
                "",
                "   ,  ",
                "replace_with_redirect_uri",
                "http://localhost:5173/auth/google/callback",
                "https://app.example.com/auth/google/callback,http://insecure.example.com/callback",
                "https://",
                "https://app.example.com/callback#fragment",
                "https://user:pass@app.example.com/callback",
                "not a valid uri"
        )) {
            assertFailureWithoutSecretEcho(
                    validSecret,
                    "spring.datasource.password=strong-postgres-secret",
                    "spring.data.redis.password=strong-redis-secret",
                    "monitor.auth.jwt.secret=" + VALID_RAW_JWT,
                    "monitor.encryption.keys=1:" + VALID_AES_KEY_V1,
                    "monitor.auth.google.enabled=true",
                    "monitor.auth.google.client-id=1234567890-abc.apps.googleusercontent.com",
                    "monitor.auth.google.client-secret=" + validSecret,
                    "monitor.auth.google.allowed-redirect-uris=" + badRedirectUris
            );
        }
        for (String badTokenUri : List.of(
                "http://oauth2.googleapis.com/token",
                "replace_with_token_uri",
                "https://",
                "not a valid uri"
        )) {
            assertFailureWithoutSecretEcho(
                    validSecret,
                    "spring.datasource.password=strong-postgres-secret",
                    "spring.data.redis.password=strong-redis-secret",
                    "monitor.auth.jwt.secret=" + VALID_RAW_JWT,
                    "monitor.encryption.keys=1:" + VALID_AES_KEY_V1,
                    "monitor.auth.google.enabled=true",
                    "monitor.auth.google.client-id=1234567890-abc.apps.googleusercontent.com",
                    "monitor.auth.google.client-secret=" + validSecret,
                    "monitor.auth.google.allowed-redirect-uris=https://app.example.com/auth/google/callback",
                    "monitor.auth.google.token-uri=" + badTokenUri
            );
        }
        for (String badJwksUri : List.of(
                "http://www.googleapis.com/oauth2/v3/certs",
                "replace_with_jwks_uri",
                "https://",
                "not a valid uri"
        )) {
            assertFailureWithoutSecretEcho(
                    validSecret,
                    "spring.datasource.password=strong-postgres-secret",
                    "spring.data.redis.password=strong-redis-secret",
                    "monitor.auth.jwt.secret=" + VALID_RAW_JWT,
                    "monitor.encryption.keys=1:" + VALID_AES_KEY_V1,
                    "monitor.auth.google.enabled=true",
                    "monitor.auth.google.client-id=1234567890-abc.apps.googleusercontent.com",
                    "monitor.auth.google.client-secret=" + validSecret,
                    "monitor.auth.google.allowed-redirect-uris=https://app.example.com/auth/google/callback",
                    "monitor.auth.google.jwks-uri=" + badJwksUri
            );
        }
    }

    private void assertFailureWithoutSecretEcho(String secretToCheckAbsent, String... propertyValues) {
        ApplicationContextRunner testRunner = runner.withPropertyValues("spring.profiles.active=prod")
                .withPropertyValues(propertyValues);
        testRunner.run(ctx -> {
            assertThat(ctx).hasFailed();
            Throwable startupFailure = ctx.getStartupFailure();
            assertThat(startupFailure).hasRootCauseInstanceOf(IllegalStateException.class);
            if (secretToCheckAbsent != null && !secretToCheckAbsent.isEmpty()) {
                for (Throwable t = startupFailure; t != null; t = t.getCause()) {
                    if (t.getMessage() != null) {
                        assertThat(t.getMessage()).doesNotContain(secretToCheckAbsent);
                    }
                }
            }
        });
    }
}
