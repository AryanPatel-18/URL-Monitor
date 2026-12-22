package com.example.UrlMonitor.api;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class GoogleOAuthIntegrationTests {

    private static final String REDIS_VERIFICATION_PREFIX = "auth:email-verification:";

    @LocalServerPort
    private int port;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private StringRedisTemplate redisTemplate;

    @Autowired
    private ObjectMapper objectMapper;

    private final List<UUID> createdUserIds = new ArrayList<>();

    private final HttpClient httpClient = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(10))
            .build();

    @DynamicPropertySource
    static void registerDotEnvFallbackProperties(DynamicPropertyRegistry registry) throws IOException {
        Path envPath = Files.exists(Path.of(".env"))
                ? Path.of(".env")
                : Path.of("UrlMonitor/.env");
        if (Files.exists(envPath)) {
            for (String rawLine : Files.readAllLines(envPath)) {
                String line = rawLine.trim();
                if (line.isEmpty() || line.startsWith("#")) {
                    continue;
                }
                int eqIdx = line.indexOf('=');
                if (eqIdx <= 0) {
                    continue;
                }
                String key = line.substring(0, eqIdx).trim();
                if ("SERVER_PORT".equals(key)
                        || "SPRING_PROFILES_ACTIVE".equals(key)
                        || key.startsWith("MAIL_")) {
                    continue;
                }
                String value = stripQuotes(line.substring(eqIdx + 1).trim());
                if (System.getenv(key) == null && System.getProperty(key) == null) {
                    registry.add(key, () -> value);
                }
            }
        }
        // Keep automated integration tests on LoggingEmailVerificationSender so real SMTP never mails synthetic test addresses
        registry.add("spring.mail.host", () -> "");
        registry.add("spring.mail.username", () -> "");
        registry.add("spring.mail.password", () -> "");
        registry.add("MAIL_USERNAME", () -> "");
        registry.add("MAIL_PASSWORD", () -> "");
        registry.add("management.health.mail.enabled", () -> "false");
        registry.add("monitor.outbox.poll-interval-ms", () -> "200");
    }

    private static String stripQuotes(String value) {
        if (value.length() >= 2) {
            char first = value.charAt(0);
            char last = value.charAt(value.length() - 1);
            if ((first == '"' && last == '"') || (first == '\'' && last == '\'')) {
                return value.substring(1, value.length() - 1);
            }
        }
        return value;
    }

    @AfterEach
    void cleanupTestData() {
        for (UUID userId : createdUserIds) {
            Set<String> keys = redisTemplate.keys(REDIS_VERIFICATION_PREFIX + "*");
            if (keys != null) {
                for (String key : keys) {
                    String val = redisTemplate.opsForValue().get(key);
                    if (userId.toString().equals(val)) {
                        redisTemplate.delete(key);
                    }
                }
            }
            jdbcTemplate.update("DELETE FROM users WHERE id = ?", userId);
        }
        createdUserIds.clear();
    }

    @Test
    void flywayV8AndConstraintsEnforced() {
        Integer v8SuccessCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM flyway_schema_history WHERE version = '8' AND success = TRUE",
                Integer.class);
        assertThat(v8SuccessCount).isEqualTo(1);

        String duplicateSub = "it-google-dup-" + UUID.randomUUID();
        UUID firstUserId = UUID.randomUUID();
        UUID duplicateUserId = UUID.randomUUID();
        createdUserIds.add(firstUserId);
        createdUserIds.add(duplicateUserId);

        jdbcTemplate.update(
                """
                INSERT INTO users (id, email, password_hash, google_sub, auth_provider, email_verified)
                VALUES (?, ?, NULL, ?, 'GOOGLE', TRUE)
                """,
                firstUserId,
                "google-it-dup1-" + UUID.randomUUID() + "@example.com",
                duplicateSub);

        assertThatThrownBy(() -> jdbcTemplate.update(
                """
                INSERT INTO users (id, email, password_hash, google_sub, auth_provider, email_verified)
                VALUES (?, ?, NULL, ?, 'GOOGLE', TRUE)
                """,
                duplicateUserId,
                "google-it-dup2-" + UUID.randomUUID() + "@example.com",
                duplicateSub))
                .isInstanceOf(DataIntegrityViolationException.class)
                .hasMessageContaining("uq_users_google_sub");

        UUID invalidProviderUserId = UUID.randomUUID();
        createdUserIds.add(invalidProviderUserId);
        assertThatThrownBy(() -> jdbcTemplate.update(
                """
                INSERT INTO users (id, email, password_hash, google_sub, auth_provider, email_verified)
                VALUES (?, ?, '$2a$10$placeholderhashplaceholderhashplaceholderhashplace', NULL, 'INVALID', FALSE)
                """,
                invalidProviderUserId,
                "google-it-badprov-" + UUID.randomUUID() + "@example.com"))
                .isInstanceOf(DataIntegrityViolationException.class)
                .hasMessageContaining("chk_users_auth_provider");

        UUID noCredentialUserId = UUID.randomUUID();
        createdUserIds.add(noCredentialUserId);
        assertThatThrownBy(() -> jdbcTemplate.update(
                """
                INSERT INTO users (id, email, password_hash, google_sub, auth_provider, email_verified)
                VALUES (?, ?, NULL, NULL, 'LOCAL', FALSE)
                """,
                noCredentialUserId,
                "google-it-nocred-" + UUID.randomUUID() + "@example.com"))
                .isInstanceOf(DataIntegrityViolationException.class)
                .hasMessageContaining("chk_users_password_or_google");
    }

    @Test
    void providersAndDisabledGoogleEndpoint() throws Exception {
        HttpResponse<String> providersResp = send("GET", "/api/v1/auth/providers", null);
        assertThat(providersResp.statusCode()).isEqualTo(200);
        assertThat(providersResp.body()).doesNotContain("clientSecret");

        JsonNode providersJson = objectMapper.readTree(providersResp.body());
        assertThat(providersJson.path("emailPasswordEnabled").asBoolean()).isTrue();
        assertThat(providersJson.path("google").path("enabled").asBoolean()).isFalse();
        assertThat(providersJson.has("clientSecret")).isFalse();
        assertThat(providersJson.path("google").has("clientSecret")).isFalse();

        Map<String, String> payload = Map.of(
                "code", "synthetic-auth-code",
                "redirectUri", "http://localhost:5173/auth/google/callback",
                "codeVerifier", "a".repeat(43)
        );
        HttpResponse<String> googleResp = send("POST", "/api/v1/auth/google", payload);
        assertThat(googleResp.statusCode()).isEqualTo(503);
    }

    @Test
    void googleOnlyUserRejectsManualPasswordLogin() throws Exception {
        UUID userId = UUID.randomUUID();
        String email = "google-it-only-" + UUID.randomUUID() + "@example.com";
        String googleSub = "it-google-sub-" + UUID.randomUUID();
        createdUserIds.add(userId);

        jdbcTemplate.update(
                """
                INSERT INTO users (id, email, password_hash, google_sub, auth_provider, email_verified)
                VALUES (?, ?, NULL, ?, 'GOOGLE', TRUE)
                """,
                userId,
                email,
                googleSub);

        Map<String, String> loginPayload = Map.of(
                "email", email,
                "password", "AnyArbitraryPassword123!"
        );
        HttpResponse<String> loginResp = send("POST", "/api/v1/auth/login", loginPayload);
        assertThat(loginResp.statusCode()).isEqualTo(401);
        assertThat(loginResp.body()).contains("Invalid email or password");
    }

    private HttpResponse<String> send(String method, String path, Object body) throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + port + path))
                .timeout(Duration.ofSeconds(10));

        if (body == null) {
            builder.method(method, HttpRequest.BodyPublishers.noBody());
        } else {
            String json = objectMapper.writeValueAsString(body);
            builder.header("Content-Type", MediaType.APPLICATION_JSON_VALUE);
            builder.method(method, HttpRequest.BodyPublishers.ofString(json));
        }
        return httpClient.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }
}
