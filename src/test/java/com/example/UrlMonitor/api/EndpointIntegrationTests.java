package com.example.UrlMonitor.api;

import com.example.UrlMonitor.auth.EmailVerificationSender;
import com.example.UrlMonitor.auth.JwtTokenProvider;
import com.example.UrlMonitor.auth.LoggingEmailVerificationSender;
import com.example.UrlMonitor.messaging.KafkaTopics;
import com.example.UrlMonitor.messaging.MonitorConfigEvent;
import com.example.UrlMonitor.messaging.MonitorConfigEventType;
import com.example.UrlMonitor.monitor.DecryptedRequestConfig;
import com.example.UrlMonitor.monitor.MonitorProperties;
import com.example.UrlMonitor.monitor.RequestConfig;
import com.example.UrlMonitor.monitor.RequestConfigEncryptor;
import com.example.UrlMonitor.outbox.OutboxEvent;
import com.example.UrlMonitor.outbox.OutboxEventRepository;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.core.env.Environment;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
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
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class EndpointIntegrationTests {

    private static final String REDIS_VERIFICATION_PREFIX = "auth:email-verification:";

    @LocalServerPort
    private int port;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private StringRedisTemplate redisTemplate;

    @Autowired
    private Environment environment;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private JwtTokenProvider jwtTokenProvider;

    @Autowired
    private OutboxEventRepository outboxEventRepository;

    @Autowired
    private PlatformTransactionManager transactionManager;

    @Autowired
    private MonitorProperties monitorProperties;

    @Autowired
    private RequestConfigEncryptor requestConfigEncryptor;

    @Autowired
    private EmailVerificationSender emailVerificationSender;

    @org.junit.jupiter.api.BeforeEach
    void ensureLoggingEmailSenderActive() {
        assertThat(emailVerificationSender).isInstanceOf(LoggingEmailVerificationSender.class);
    }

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

    @Test
    void actuatorHealthAndPrometheusExposeMonitorUrlsMetrics() throws Exception {
        HttpResponse<String> healthResp = send("GET", "/actuator/health", null, null);
        assertThat(healthResp.statusCode()).isEqualTo(200);
        JsonNode healthJson = objectMapper.readTree(healthResp.body());
        assertThat(healthJson.path("status").asString()).isEqualTo("UP");

        HttpResponse<String> unauthPromResp = send("GET", "/actuator/prometheus", null, null);
        assertThat(unauthPromResp.statusCode()).isEqualTo(401);

        HttpResponse<String> unauthInfoResp = send("GET", "/actuator/info", null, null);
        assertThat(unauthInfoResp.statusCode()).isEqualTo(401);

        String metricsJwt = jwtTokenProvider.generateToken(UUID.randomUUID(), "metrics-scraper@example.com");
        HttpResponse<String> promResp = send("GET", "/actuator/prometheus", null, metricsJwt);
        assertThat(promResp.statusCode()).isEqualTo(200);
        assertThat(promResp.body())
                .contains("monitor_urls_scheduler_tick_lag_ms")
                .contains("monitor_urls_outbox_backlog")
                .contains("monitor_urls_outbox_publish_total")
                .contains("monitor_urls_worker_request_duration")
                .contains("monitor_urls_result_inserted_total")
                .contains("monitor_urls_notification_emails_sent_total")
                .contains("process_role=\"all\"");
    }

    @Test
    void unauthenticatedAndInvalidJwtCallsToMonitorsReturn401() throws Exception {
        HttpResponse<String> noAuthResp = send("GET", "/api/v1/monitors", null, null);
        assertThat(noAuthResp.statusCode()).isEqualTo(401);
        JsonNode noAuthJson = objectMapper.readTree(noAuthResp.body());
        assertThat(noAuthJson.path("status").asInt()).isEqualTo(401);

        HttpResponse<String> badJwtResp = send("GET", "/api/v1/monitors", null, "invalid.jwt.token");
        assertThat(badJwtResp.statusCode()).isEqualTo(401);
    }

    @Test
    void endToEndAuthMonitorCrudEncryptionOutboxAndKafkaFlow() throws Exception {
        String email = "it-e2e-" + UUID.randomUUID() + "@example.com";
        String password = "IntegrationTestPass!2026";
        UUID userId = null;
        List<UUID> createdRequestIds = new ArrayList<>();

        try (KafkaConsumer<String, String> consumer = createConfigEventsConsumer()) {
            // 1. Register user -> 201, DB email_verified = false, Redis verification token with TTL
            HttpResponse<String> registerResp = send(
                    "POST",
                    "/api/v1/auth/register",
                    Map.of("email", email, "password", password),
                    null
            );
            assertThat(registerResp.statusCode()).isEqualTo(201);
            JsonNode registerJson = objectMapper.readTree(registerResp.body());
            userId = UUID.fromString(registerJson.path("userId").asString());
            assertThat(registerJson.path("email").asString()).isEqualTo(email);
            assertThat(registerJson.path("emailVerified").asBoolean()).isFalse();

            Boolean dbVerifiedBefore = jdbcTemplate.queryForObject(
                    "SELECT email_verified FROM users WHERE id = ?",
                    Boolean.class,
                    userId
            );
            assertThat(dbVerifiedBefore).isFalse();

            String initialToken = findSingleVerificationTokenForUser(userId, Set.of());
            assertThat(initialToken).isNotBlank();
            Long initialTtl = redisTemplate.getExpire(REDIS_VERIFICATION_PREFIX + initialToken, TimeUnit.SECONDS);
            assertThat(initialTtl).isNotNull().isPositive().isLessThanOrEqualTo(3600L);

            // 2. Login before verification -> 403 Forbidden
            HttpResponse<String> unverifiedLoginResp = send(
                    "POST",
                    "/api/v1/auth/login",
                    Map.of("email", email, "password", password),
                    null
            );
            assertThat(unverifiedLoginResp.statusCode()).isEqualTo(403);

            // 3. Resend verification -> 200 and issues fresh Redis token with TTL
            HttpResponse<String> resendResp = send(
                    "POST",
                    "/api/v1/auth/resend-verification",
                    Map.of("email", email),
                    null
            );
            assertThat(resendResp.statusCode()).isEqualTo(200);
            String resentToken = findSingleVerificationTokenForUser(userId, Set.of(initialToken));
            assertThat(resentToken).isNotBlank().isNotEqualTo(initialToken);
            Long resentTtl = redisTemplate.getExpire(REDIS_VERIFICATION_PREFIX + resentToken, TimeUnit.SECONDS);
            assertThat(resentTtl).isNotNull().isPositive().isLessThanOrEqualTo(3600L);

            // 4. Verify email via POST using resent token -> 200, Redis key deleted, DB email_verified = true
            HttpResponse<String> verifyPostResp = send(
                    "POST",
                    "/api/v1/auth/verify-email",
                    Map.of("token", resentToken),
                    null
            );
            assertThat(verifyPostResp.statusCode()).isEqualTo(200);
            JsonNode verifyJson = objectMapper.readTree(verifyPostResp.body());
            assertThat(verifyJson.path("emailVerified").asBoolean()).isTrue();
            assertThat(redisTemplate.hasKey(REDIS_VERIFICATION_PREFIX + resentToken)).isFalse();

            Boolean dbVerifiedAfter = jdbcTemplate.queryForObject(
                    "SELECT email_verified FROM users WHERE id = ?",
                    Boolean.class,
                    userId
            );
            assertThat(dbVerifiedAfter).isTrue();

            // 5. Reusing consumed token -> 400 Bad Request
            HttpResponse<String> reuseResp = send(
                    "POST",
                    "/api/v1/auth/verify-email",
                    Map.of("token", resentToken),
                    null
            );
            assertThat(reuseResp.statusCode()).isEqualTo(400);

            // Initial token was revoked when resend-verification issued a fresh token -> 400 Bad Request
            HttpResponse<String> revokedInitialResp = send(
                    "GET",
                    "/api/v1/auth/verify-email?token=" + initialToken,
                    null,
                    null
            );
            assertThat(revokedInitialResp.statusCode()).isEqualTo(400);

            // Also verify GET /api/v1/auth/verify-email consumes a fresh active token cleanly
            String getVerifyEmail = "it-get-verify-" + UUID.randomUUID() + "@example.com";
            UUID getVerifyUserId = null;
            try {
                HttpResponse<String> getRegResp = send(
                        "POST",
                        "/api/v1/auth/register",
                        Map.of("email", getVerifyEmail, "password", password),
                        null
                );
                assertThat(getRegResp.statusCode()).isEqualTo(201);
                getVerifyUserId = UUID.fromString(objectMapper.readTree(getRegResp.body()).path("userId").asString());
                String getVerifyToken = findSingleVerificationTokenForUser(getVerifyUserId, Set.of());
                HttpResponse<String> verifyGetResp = send(
                        "GET",
                        "/api/v1/auth/verify-email?token=" + getVerifyToken,
                        null,
                        null
                );
                assertThat(verifyGetResp.statusCode()).isEqualTo(200);
                assertThat(objectMapper.readTree(verifyGetResp.body()).path("emailVerified").asBoolean()).isTrue();
                assertThat(redisTemplate.hasKey(REDIS_VERIFICATION_PREFIX + getVerifyToken)).isFalse();
            } finally {
                cleanupTestData(getVerifyUserId, List.of());
            }

            // 6. Login -> 200 with Bearer JWT (expiresInSeconds = 1800)
            HttpResponse<String> loginResp = send(
                    "POST",
                    "/api/v1/auth/login",
                    Map.of("email", email, "password", password),
                    null
            );
            assertThat(loginResp.statusCode()).isEqualTo(200);
            JsonNode loginJson = objectMapper.readTree(loginResp.body());
            assertThat(loginJson.path("tokenType").asString()).isEqualTo("Bearer");
            assertThat(loginJson.path("expiresInSeconds").asLong()).isEqualTo(1800L);
            String jwt = loginJson.path("accessToken").asString();
            assertThat(jwt).isNotBlank();

            // 7. Create & list monitors
            HttpResponse<String> createMonitorResp = send(
                    "POST",
                    "/api/v1/monitors",
                    Map.of("name", "E2E API", "url", "https://httpbin.org", "isActive", true),
                    jwt
            );
            assertThat(createMonitorResp.statusCode()).isEqualTo(201);
            JsonNode monitorJson = objectMapper.readTree(createMonitorResp.body());
            UUID monitorId = UUID.fromString(monitorJson.path("id").asString());
            assertThat(monitorJson.path("isActive").asBoolean()).isTrue();

            HttpResponse<String> listMonitorsResp = send("GET", "/api/v1/monitors", null, jwt);
            assertThat(listMonitorsResp.statusCode()).isEqualTo(200);
            assertThat(listMonitorsResp.body()).contains(monitorId.toString());

            // 8. Create request #1 with POST (non-idempotent warning) + secret headers/body/auth
            String secretAuthHeader = "Bearer super-secret-header-token-xyz";
            String secretApiKeyHeader = "ak-secret-header-987";
            String secretBody = "{\"apiSecret\":\"top-secret-body-value\"}";
            String secretBearerCred = "bearer-auth-secret-456";

            Map<String, Object> req1Payload = new HashMap<>();
            req1Payload.put("name", "Charge Endpoint");
            req1Payload.put("path", "/anything/charge");
            req1Payload.put("requestMethod", "POST");
            req1Payload.put("intervalSeconds", 60);
            req1Payload.put("timeoutMs", 4000);
            req1Payload.put("expectedStatusCode", 200);
            req1Payload.put("requestConfig", Map.of(
                    "schemaVersion", 1,
                    "headers", List.of(
                            Map.of("name", "Authorization", "value", secretAuthHeader, "isSecret", false),
                            Map.of("name", "X-Api-Key", "value", secretApiKeyHeader, "isSecret", false),
                            Map.of("name", "Accept", "value", "application/json", "isSecret", false)
                    ),
                    "body", Map.of(
                            "contentType", "application/json",
                            "content", secretBody,
                            "isSecret", true
                    ),
                    "auth", Map.of(
                            "type", "BEARER",
                            "token", secretBearerCred
                    ),
                    "assertions", Map.of(
                            "acceptedStatusCodes", List.of(200, 201)
                    )
            ));

            HttpResponse<String> createReq1Resp = send(
                    "POST",
                    "/api/v1/monitors/" + monitorId + "/requests",
                    req1Payload,
                    jwt
            );
            assertThat(createReq1Resp.statusCode()).isEqualTo(201);
            assertThat(createReq1Resp.body())
                    .doesNotContain(secretAuthHeader, secretApiKeyHeader, secretBody, secretBearerCred);

            JsonNode req1Json = objectMapper.readTree(createReq1Resp.body());
            UUID req1Id = UUID.fromString(req1Json.path("id").asString());
            createdRequestIds.add(req1Id);
            Instant req1Anchor = Instant.parse(req1Json.path("scheduleAnchorAt").asString());
            assertThat(req1Json.path("version").asLong()).isEqualTo(1L);
            assertThat(req1Json.path("effectiveActive").asBoolean()).isTrue();
            assertThat(req1Json.path("warnings")).isNotEmpty();
            assertThat(req1Json.path("warnings").get(0).asString()).contains("non-idempotent");

            JsonNode req1ConfigView = req1Json.path("requestConfig");
            assertThat(req1ConfigView.path("headers").get(0).path("isSecret").asBoolean()).isTrue();
            assertThat(req1ConfigView.path("headers").get(0).path("value").asString()).isEqualTo("********");
            assertThat(req1ConfigView.path("headers").get(1).path("isSecret").asBoolean()).isTrue();
            assertThat(req1ConfigView.path("headers").get(1).path("value").asString()).isEqualTo("********");
            assertThat(req1ConfigView.path("headers").get(2).path("isSecret").asBoolean()).isFalse();
            assertThat(req1ConfigView.path("headers").get(2).path("value").asString()).isEqualTo("application/json");
            assertThat(req1ConfigView.path("body").path("content").asString()).isEqualTo("********");
            assertThat(req1ConfigView.path("auth").path("type").asString()).isEqualTo("BEARER");
            assertThat(req1ConfigView.path("auth").path("hasCredentials").asBoolean()).isTrue();
            assertThat(req1ConfigView.path("auth").path("maskedCredential").asString()).isEqualTo("********");

            // Verify PostgreSQL stores AES-256-GCM encrypted envelopes and zero plaintext secrets
            String storedRequestConfigText = jdbcTemplate.queryForObject(
                    "SELECT request_config::text FROM monitor_requests WHERE id = ?",
                    String.class,
                    req1Id
            );
            assertThat(storedRequestConfigText)
                    .isNotBlank()
                    .doesNotContain(secretAuthHeader, secretApiKeyHeader, secretBody, secretBearerCred);

            JsonNode storedConfigJson = objectMapper.readTree(storedRequestConfigText);
            JsonNode authHeaderEnv = storedConfigJson.path("headers").get(0).path("encryptedValue");
            assertThat(authHeaderEnv.path("keyVersion").asInt()).isGreaterThanOrEqualTo(1);
            assertThat(authHeaderEnv.path("iv").asString()).isNotBlank();
            assertThat(authHeaderEnv.path("ciphertext").asString()).isNotBlank();
            assertThat(storedConfigJson.path("body").path("encryptedContent").path("ciphertext").asString()).isNotBlank();
            assertThat(storedConfigJson.path("auth").path("token").path("ciphertext").asString()).isNotBlank();

            // Verify outbox_events row has non-secret payload and gets PUBLISHED to Kafka
            awaitOutboxPublished(req1Id, 1L);
            String outboxPayload1 = jdbcTemplate.queryForObject(
                    "SELECT payload::text FROM outbox_events WHERE aggregate_id = ? AND aggregate_version = 1",
                    String.class,
                    req1Id
            );
            assertThat(outboxPayload1)
                    .doesNotContain(secretAuthHeader, secretApiKeyHeader, secretBody, secretBearerCred);

            MonitorConfigEvent kafkaEvent1 = awaitKafkaConfigEvent(
                    consumer, req1Id, 1L, MonitorConfigEventType.REQUEST_CREATED);
            assertThat(kafkaEvent1.effectiveActive()).isTrue();
            assertThat(kafkaEvent1.scheduleAnchorAt()).isEqualTo(req1Anchor);

            // 9. Parent monitor metadata edit preserves child scheduleAnchorAt & isActive
            HttpResponse<String> editMonitorResp = send(
                    "PUT",
                    "/api/v1/monitors/" + monitorId,
                    Map.of("name", "E2E API Renamed", "url", "https://example.org"),
                    jwt
            );
            assertThat(editMonitorResp.statusCode()).isEqualTo(200);
            HttpResponse<String> getReqAfterMetaResp = send(
                    "GET",
                    "/api/v1/monitors/" + monitorId + "/requests/" + req1Id,
                    null,
                    jwt
            );
            assertThat(getReqAfterMetaResp.statusCode()).isEqualTo(200);
            JsonNode reqAfterMeta = objectMapper.readTree(getReqAfterMetaResp.body());
            assertThat(reqAfterMeta.path("version").asLong()).isEqualTo(1L);
            assertThat(reqAfterMeta.path("isActive").asBoolean()).isTrue();
            assertThat(Instant.parse(reqAfterMeta.path("scheduleAnchorAt").asString())).isEqualTo(req1Anchor);

            // Parent pause -> child isActive stays true, effectiveActive becomes false, anchor preserved, outbox/Kafka emitted
            HttpResponse<String> pauseMonitorResp = send(
                    "PUT",
                    "/api/v1/monitors/" + monitorId,
                    Map.of("isActive", false),
                    jwt
            );
            assertThat(pauseMonitorResp.statusCode()).isEqualTo(200);
            JsonNode reqAfterPause = objectMapper.readTree(
                    send("GET", "/api/v1/monitors/" + monitorId + "/requests/" + req1Id, null, jwt).body());
            assertThat(reqAfterPause.path("isActive").asBoolean()).isTrue();
            assertThat(reqAfterPause.path("effectiveActive").asBoolean()).isFalse();
            assertThat(reqAfterPause.path("version").asLong()).isEqualTo(2L);
            assertThat(Instant.parse(reqAfterPause.path("scheduleAnchorAt").asString())).isEqualTo(req1Anchor);
            awaitOutboxPublished(req1Id, 2L);
            MonitorConfigEvent pauseEvent = awaitKafkaConfigEvent(
                    consumer, req1Id, 2L, MonitorConfigEventType.REQUEST_PAUSED);
            assertThat(pauseEvent.effectiveActive()).isFalse();

            // Parent resume -> effectiveActive becomes true, anchor still preserved
            HttpResponse<String> resumeMonitorResp = send(
                    "PUT",
                    "/api/v1/monitors/" + monitorId,
                    Map.of("isActive", true),
                    jwt
            );
            assertThat(resumeMonitorResp.statusCode()).isEqualTo(200);
            JsonNode reqAfterResume = objectMapper.readTree(
                    send("GET", "/api/v1/monitors/" + monitorId + "/requests/" + req1Id, null, jwt).body());
            assertThat(reqAfterResume.path("effectiveActive").asBoolean()).isTrue();
            assertThat(reqAfterResume.path("version").asLong()).isEqualTo(3L);
            assertThat(Instant.parse(reqAfterResume.path("scheduleAnchorAt").asString())).isEqualTo(req1Anchor);
            awaitOutboxPublished(req1Id, 3L);
            MonitorConfigEvent resumeEvent = awaitKafkaConfigEvent(
                    consumer, req1Id, 3L, MonitorConfigEventType.REQUEST_ACTIVATED);
            assertThat(resumeEvent.effectiveActive()).isTrue();

            // 10. Update request #1 (same interval -> anchor preserved, version -> 4, REQUEST_UPDATED)
            HttpResponse<String> updateReq1Resp = send(
                    "PUT",
                    "/api/v1/monitors/" + monitorId + "/requests/" + req1Id,
                    Map.of("path", "/anything/charge-v2", "timeoutMs", 4500),
                    jwt
            );
            assertThat(updateReq1Resp.statusCode()).isEqualTo(200);
            JsonNode updatedReq1 = objectMapper.readTree(updateReq1Resp.body());
            assertThat(updatedReq1.path("path").asString()).isEqualTo("/anything/charge-v2");
            assertThat(updatedReq1.path("version").asLong()).isEqualTo(4L);
            assertThat(Instant.parse(updatedReq1.path("scheduleAnchorAt").asString())).isEqualTo(req1Anchor);
            awaitOutboxPublished(req1Id, 4L);
            awaitKafkaConfigEvent(consumer, req1Id, 4L, MonitorConfigEventType.REQUEST_UPDATED);

            // 11. Create requests #2..#(max-1) via POST /requests/batch and #max via single POST /requests;
            //     #(max+1) -> 409 Conflict; delete #max -> 204
            int maxRequestsPerMonitor = monitorProperties.getMaxRequestsPerMonitor();
            assertThat(maxRequestsPerMonitor).isEqualTo(20);

            List<Map<String, Object>> batchEndpoints = new ArrayList<>();
            for (int i = 2; i < maxRequestsPerMonitor; i++) {
                batchEndpoints.add(Map.of(
                        "name", "Check " + i,
                        "path", "/status/20" + i,
                        "requestMethod", "GET",
                        "intervalSeconds", 60,
                        "timeoutMs", 3000,
                        "expectedStatusCode", 200
                ));
            }
            HttpResponse<String> batchCreateResp = send(
                    "POST",
                    "/api/v1/monitors/" + monitorId + "/requests/batch",
                    Map.of("endpoints", batchEndpoints),
                    jwt
            );
            assertThat(batchCreateResp.statusCode()).isEqualTo(201);
            JsonNode batchCreatedJson = objectMapper.readTree(batchCreateResp.body());
            assertThat(batchCreatedJson.isArray()).isTrue();
            assertThat(batchCreatedJson).hasSize(maxRequestsPerMonitor - 2);
            for (JsonNode item : batchCreatedJson) {
                UUID extraId = UUID.fromString(item.path("id").asString());
                createdRequestIds.add(extraId);
                awaitOutboxPublished(extraId, 1L);
            }

            HttpResponse<String> twentiethReqResp = send(
                    "POST",
                    "/api/v1/monitors/" + monitorId + "/requests",
                    Map.of(
                            "name", "Check " + maxRequestsPerMonitor,
                            "path", "/status/2" + maxRequestsPerMonitor,
                            "requestMethod", "GET",
                            "intervalSeconds", 60,
                            "timeoutMs", 3000,
                            "expectedStatusCode", 200
                    ),
                    jwt
            );
            assertThat(twentiethReqResp.statusCode()).isEqualTo(201);
            UUID req20Id = UUID.fromString(objectMapper.readTree(twentiethReqResp.body()).path("id").asString());
            createdRequestIds.add(req20Id);
            awaitOutboxPublished(req20Id, 1L);

            HttpResponse<String> twentyFirstReqResp = send(
                    "POST",
                    "/api/v1/monitors/" + monitorId + "/requests",
                    Map.of("name", "Overflow Check", "path", "/overflow-check", "requestMethod", "GET"),
                    jwt
            );
            assertThat(twentyFirstReqResp.statusCode()).isEqualTo(409);

            HttpResponse<String> deleteReq20Resp = send(
                    "DELETE",
                    "/api/v1/monitors/" + monitorId + "/requests/" + req20Id,
                    null,
                    jwt
            );
            assertThat(deleteReq20Resp.statusCode()).isEqualTo(204);
            awaitOutboxPublished(req20Id, 2L);
            awaitKafkaConfigEvent(consumer, req20Id, 2L, MonitorConfigEventType.REQUEST_DELETED);

            // 12. Delete parent monitor -> 204, writes REQUEST_DELETED outbox events before cascade delete
            HttpResponse<String> deleteMonitorResp = send(
                    "DELETE",
                    "/api/v1/monitors/" + monitorId,
                    null,
                    jwt
            );
            assertThat(deleteMonitorResp.statusCode()).isEqualTo(204);

            Integer remainingMonitors = jdbcTemplate.queryForObject(
                    "SELECT count(*) FROM monitors WHERE id = ?",
                    Integer.class,
                    monitorId
            );
            Integer remainingRequests = jdbcTemplate.queryForObject(
                    "SELECT count(*) FROM monitor_requests WHERE monitor_id = ?",
                    Integer.class,
                    monitorId
            );
            assertThat(remainingMonitors).isZero();
            assertThat(remainingRequests).isZero();

            // Request #1 was at version 4 before delete -> delete event has version 5
            awaitOutboxPublished(req1Id, 5L);
            MonitorConfigEvent deletedEvent = awaitKafkaConfigEvent(
                    consumer, req1Id, 5L, MonitorConfigEventType.REQUEST_DELETED);
            assertThat(deletedEvent.effectiveActive()).isFalse();

            // Resend verification for already-verified user returns uniform 200 without revealing status
            HttpResponse<String> resendVerifiedResp = send(
                    "POST",
                    "/api/v1/auth/resend-verification",
                    Map.of("email", email),
                    null
            );
            assertThat(resendVerifiedResp.statusCode()).isEqualTo(200);
        } finally {
            cleanupTestData(userId, createdRequestIds);
        }
    }

    @Test
    void crossUserAccessReturns403IdorAndConcurrentTwentyRequestLimitIsEnforced() throws Exception {
        UUID userA = null;
        UUID userB = null;
        List<UUID> createdRequestIds = new ArrayList<>();

        try {
            UserSession sessionA = registerVerifyAndLogin("it-idor-a-" + UUID.randomUUID() + "@example.com");
            userA = sessionA.userId();
            UserSession sessionB = registerVerifyAndLogin("it-idor-b-" + UUID.randomUUID() + "@example.com");
            userB = sessionB.userId();

            HttpResponse<String> createMonitorResp = send(
                    "POST",
                    "/api/v1/monitors",
                    Map.of("name", "Owner Monitor", "url", "https://example.com", "isActive", true),
                    sessionA.jwt()
            );
            assertThat(createMonitorResp.statusCode()).isEqualTo(201);
            UUID monitorId = UUID.fromString(objectMapper.readTree(createMonitorResp.body()).path("id").asString());

            // Cross-user IDOR attempts by User B must all return 403 Forbidden
            assertThat(send("GET", "/api/v1/monitors/" + monitorId, null, sessionB.jwt()).statusCode()).isEqualTo(403);
            assertThat(send("PUT", "/api/v1/monitors/" + monitorId, Map.of("name", "Hijacked"), sessionB.jwt()).statusCode())
                    .isEqualTo(403);
            assertThat(send("DELETE", "/api/v1/monitors/" + monitorId, null, sessionB.jwt()).statusCode()).isEqualTo(403);
            assertThat(send("GET", "/api/v1/monitors/" + monitorId + "/requests", null, sessionB.jwt()).statusCode())
                    .isEqualTo(403);
            assertThat(send(
                    "POST",
                    "/api/v1/monitors/" + monitorId + "/requests",
                    Map.of("name", "Injected", "path", "/health", "requestMethod", "GET"),
                    sessionB.jwt()
            ).statusCode()).isEqualTo(403);
            assertThat(send(
                    "POST",
                    "/api/v1/monitors/" + monitorId + "/requests/batch",
                    Map.of("endpoints", List.of(Map.of("name", "Injected Batch", "path", "/health-batch", "requestMethod", "GET"))),
                    sessionB.jwt()
            ).statusCode()).isEqualTo(403);
            assertThat(send(
                    "POST",
                    "/api/v1/monitors/" + monitorId + "/test-all",
                    null,
                    sessionB.jwt()
            ).statusCode()).isEqualTo(403);

            // Seed 16 requests via batch, then race 8 concurrent POST /requests against the configurable 20-request limit
            int maxRequestsPerMonitor = monitorProperties.getMaxRequestsPerMonitor();
            assertThat(maxRequestsPerMonitor).isEqualTo(20);
            int seedCount = maxRequestsPerMonitor - 4;
            List<Map<String, Object>> seedEndpoints = new ArrayList<>(seedCount);
            for (int i = 0; i < seedCount; i++) {
                seedEndpoints.add(Map.of("name", "Seed Check " + i, "path", "/seed-" + i, "requestMethod", "GET"));
            }
            HttpResponse<String> seedResp = send(
                    "POST",
                    "/api/v1/monitors/" + monitorId + "/requests/batch",
                    Map.of("endpoints", seedEndpoints),
                    sessionA.jwt()
            );
            assertThat(seedResp.statusCode()).isEqualTo(201);
            JsonNode seedJson = objectMapper.readTree(seedResp.body());
            assertThat(seedJson).hasSize(seedCount);
            for (JsonNode item : seedJson) {
                createdRequestIds.add(UUID.fromString(item.path("id").asString()));
            }

            int threads = 8;
            CountDownLatch ready = new CountDownLatch(threads);
            CountDownLatch start = new CountDownLatch(1);
            List<Future<HttpResponse<String>>> futures;
            try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
                List<Callable<HttpResponse<String>>> tasks = new ArrayList<>();
                for (int i = 0; i < threads; i++) {
                    final int idx = i;
                    tasks.add(() -> {
                        ready.countDown();
                        start.await(10, TimeUnit.SECONDS);
                        return send(
                                "POST",
                                "/api/v1/monitors/" + monitorId + "/requests",
                                Map.of("name", "Race-" + idx, "path", "/race-" + idx, "requestMethod", "GET"),
                                sessionA.jwt()
                        );
                    });
                }
                futures = tasks.stream().map(pool::submit).toList();
                assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
                start.countDown();

                int createdCount = 0;
                int conflictCount = 0;
                for (Future<HttpResponse<String>> future : futures) {
                    HttpResponse<String> resp = future.get(15, TimeUnit.SECONDS);
                    if (resp.statusCode() == 201) {
                        createdCount++;
                        createdRequestIds.add(UUID.fromString(objectMapper.readTree(resp.body()).path("id").asString()));
                    } else if (resp.statusCode() == 409) {
                        conflictCount++;
                    } else {
                        throw new AssertionError("Unexpected status during 20-request race: " + resp.statusCode() + " body=" + resp.body());
                    }
                }
                assertThat(createdCount).isEqualTo(4);
                assertThat(conflictCount).isEqualTo(4);
            }

            Integer dbCount = jdbcTemplate.queryForObject(
                    "SELECT count(*) FROM monitor_requests WHERE monitor_id = ?",
                    Integer.class,
                    monitorId
            );
            assertThat(dbCount).isEqualTo(maxRequestsPerMonitor);
        } finally {
            cleanupTestData(userA, createdRequestIds);
            cleanupTestData(userB, List.of());
        }
    }

    @Test
    void atomicCreateMonitorDefaultsNonDestructivePutUpsertAndOutboxPropagation() throws Exception {
        UUID userId = null;
        List<UUID> createdRequestIds = new ArrayList<>();

        String defaultHeaderSecret = "default-header-secret-051";
        String defaultBearerSecret = "default-bearer-secret-051";
        String updatedDefaultHeaderSecret = "updated-default-header-051";
        String basicUserSecret = "basic-user-secret-051";
        String basicPassSecret = "basic-pass-secret-051";

        try (KafkaConsumer<String, String> consumer = createConfigEventsConsumer()) {
            UserSession session = registerVerifyAndLogin("it-phase51-upsert-" + UUID.randomUUID() + "@example.com");
            userId = session.userId();

            // Secondary monitor used to verify cross-monitor endpoint id rejection (404)
            HttpResponse<String> otherMonitorResp = send(
                    "POST",
                    "/api/v1/monitors",
                    Map.of(
                            "name", "Other Monitor",
                            "url", "https://example.org",
                            "endpoints", List.of(Map.of(
                                    "name", "Other Endpoint",
                                    "path", "/other-health",
                                    "requestMethod", "GET"
                            ))
                    ),
                    session.jwt()
            );
            assertThat(otherMonitorResp.statusCode()).isEqualTo(201);
            JsonNode otherMonitorJson = objectMapper.readTree(otherMonitorResp.body());
            UUID otherEndpointId = UUID.fromString(
                    otherMonitorJson.path("endpoints").get(0).path("id").asString());
            createdRequestIds.add(otherEndpointId);

            // (a) Atomic POST /api/v1/monitors with defaults + syncScheduleAnchor=true + inline endpoints[]
            Map<String, Object> createPayload = new LinkedHashMap<>();
            createPayload.put("name", "Atomic Defaults Monitor");
            createPayload.put("url", "https://example.com");
            createPayload.put("isActive", true);
            createPayload.put("defaultIntervalSeconds", 120);
            createPayload.put("defaultTimeoutMs", 3500);
            createPayload.put("syncScheduleAnchor", true);
            createPayload.put("defaultRequestConfig", Map.of(
                    "schemaVersion", 1,
                    "headers", List.of(
                            Map.of("name", "X-Default-Secret", "value", defaultHeaderSecret, "isSecret", true),
                            Map.of("name", "X-Default-Plain", "value", "default-plain-val", "isSecret", false)
                    ),
                    "auth", Map.of(
                            "type", "BEARER",
                            "token", defaultBearerSecret
                    )
            ));
            createPayload.put("endpoints", List.of(
                    Map.of(
                            "name", "Inherited Check",
                            "path", "/api/inherited",
                            "requestMethod", "GET"
                    ),
                    Map.of(
                            "name", "OptOut Check",
                            "path", "/api/optout",
                            "requestMethod", "POST",
                            "intervalSeconds", 180,
                            "timeoutMs", 2500,
                            "inheritsMonitorDefaults", false,
                            "requestConfig", Map.of(
                                    "schemaVersion", 1,
                                    "auth", Map.of(
                                            "type", "BASIC",
                                            "username", basicUserSecret,
                                            "password", basicPassSecret
                                    )
                            )
                    )
            ));

            HttpResponse<String> createResp = send("POST", "/api/v1/monitors", createPayload, session.jwt());
            assertThat(createResp.statusCode()).isEqualTo(201);
            assertThat(createResp.body()).doesNotContain(
                    defaultHeaderSecret, defaultBearerSecret, basicUserSecret, basicPassSecret);

            JsonNode createJson = objectMapper.readTree(createResp.body());
            UUID monitorId = UUID.fromString(createJson.path("id").asString());
            assertThat(createJson.path("defaultIntervalSeconds").asInt()).isEqualTo(120);
            assertThat(createJson.path("defaultTimeoutMs").asInt()).isEqualTo(3500);
            assertThat(createJson.path("syncScheduleAnchor").asBoolean()).isTrue();
            Instant sharedAnchor = Instant.parse(createJson.path("sharedAnchorAt").asString());

            JsonNode defaultCfgView = createJson.path("defaultRequestConfig");
            assertThat(defaultCfgView.path("headers").get(0).path("value").asString()).isEqualTo("********");
            assertThat(defaultCfgView.path("headers").get(1).path("value").asString()).isEqualTo("default-plain-val");
            assertThat(defaultCfgView.path("auth").path("type").asString()).isEqualTo("BEARER");
            assertThat(defaultCfgView.path("auth").path("maskedCredential").asString()).isEqualTo("********");

            JsonNode createdEndpoints = createJson.path("endpoints");
            assertThat(createdEndpoints).hasSize(2);
            JsonNode ep1Json = findEndpointNodeByPath(createdEndpoints, "/api/inherited");
            JsonNode ep2Json = findEndpointNodeByPath(createdEndpoints, "/api/optout");
            UUID ep1Id = UUID.fromString(ep1Json.path("id").asString());
            UUID ep2Id = UUID.fromString(ep2Json.path("id").asString());
            createdRequestIds.add(ep1Id);
            createdRequestIds.add(ep2Id);

            assertThat(ep1Json.path("intervalSeconds").asInt()).isEqualTo(120);
            assertThat(ep1Json.path("timeoutMs").asInt()).isEqualTo(3500);
            assertThat(ep1Json.path("inheritsMonitorDefaults").asBoolean()).isTrue();
            assertThat(ep1Json.path("inheritsDefaultInterval").asBoolean()).isTrue();
            assertThat(ep1Json.path("inheritsDefaultTimeout").asBoolean()).isTrue();
            assertThat(Instant.parse(ep1Json.path("scheduleAnchorAt").asString())).isEqualTo(sharedAnchor);
            assertThat(ep1Json.path("requestConfig").path("auth").path("type").asString()).isEqualTo("BEARER");

            assertThat(ep2Json.path("intervalSeconds").asInt()).isEqualTo(180);
            assertThat(ep2Json.path("timeoutMs").asInt()).isEqualTo(2500);
            assertThat(ep2Json.path("inheritsMonitorDefaults").asBoolean()).isFalse();
            assertThat(Instant.parse(ep2Json.path("scheduleAnchorAt").asString())).isEqualTo(sharedAnchor);

            // Verify PostgreSQL monitors.default_request_config stores AES-256-GCM envelopes and zero plaintext
            String storedDefaultCfgText = jdbcTemplate.queryForObject(
                    "SELECT default_request_config::text FROM monitors WHERE id = ?",
                    String.class,
                    monitorId
            );
            assertThat(storedDefaultCfgText)
                    .isNotBlank()
                    .doesNotContain(defaultHeaderSecret, defaultBearerSecret);
            JsonNode storedDefaultCfgJson = objectMapper.readTree(storedDefaultCfgText);
            JsonNode defaultHdrEnv = storedDefaultCfgJson.path("headers").get(0).path("encryptedValue");
            assertThat(defaultHdrEnv.path("keyVersion").asInt()).isGreaterThanOrEqualTo(1);
            assertThat(defaultHdrEnv.path("iv").asString()).isNotBlank();
            assertThat(defaultHdrEnv.path("ciphertext").asString()).isNotBlank();
            assertThat(storedDefaultCfgJson.path("auth").path("token").path("ciphertext").asString()).isNotBlank();

            awaitOutboxPublished(ep1Id, 1L);
            awaitOutboxPublished(ep2Id, 1L);
            Map<ExpectedConfigEvent, MonitorConfigEvent> createEvents = awaitKafkaConfigEvents(
                    consumer,
                    List.of(
                            new ExpectedConfigEvent(ep1Id, 1L, MonitorConfigEventType.REQUEST_CREATED),
                            new ExpectedConfigEvent(ep2Id, 1L, MonitorConfigEventType.REQUEST_CREATED)
                    ),
                    defaultHeaderSecret, defaultBearerSecret, basicUserSecret, basicPassSecret
            );
            assertThat(createEvents.get(new ExpectedConfigEvent(ep1Id, 1L, MonitorConfigEventType.REQUEST_CREATED))
                    .scheduleAnchorAt()).isEqualTo(sharedAnchor);
            assertThat(createEvents.get(new ExpectedConfigEvent(ep2Id, 1L, MonitorConfigEventType.REQUEST_CREATED))
                    .scheduleAnchorAt()).isEqualTo(sharedAnchor);

            // (b) PUT /api/v1/monitors/{id} non-destructive upsert & validation guards
            // b1. endpoints == null preserves children without bumping versions
            HttpResponse<String> metaPutResp = send(
                    "PUT",
                    "/api/v1/monitors/" + monitorId,
                    Map.of("name", "Atomic Defaults Monitor Renamed"),
                    session.jwt()
            );
            assertThat(metaPutResp.statusCode()).isEqualTo(200);
            JsonNode metaPutJson = objectMapper.readTree(metaPutResp.body());
            assertThat(metaPutJson.path("endpoints")).hasSize(2);
            assertThat(findEndpointNodeById(metaPutJson.path("endpoints"), ep1Id).path("version").asLong()).isEqualTo(1L);
            assertThat(findEndpointNodeById(metaPutJson.path("endpoints"), ep2Id).path("version").asLong()).isEqualTo(1L);

            // b2. Reject "********" placeholder with 422 on new secret creation
            HttpResponse<String> redactedNewSecretPostResp = send(
                    "POST",
                    "/api/v1/monitors/" + monitorId + "/requests",
                    Map.of(
                            "name", "Redacted New Post",
                            "path", "/bad-redacted-post",
                            "requestMethod", "GET",
                            "requestConfig", Map.of(
                                    "schemaVersion", 1,
                                    "headers", List.of(Map.of(
                                            "name", "Authorization",
                                            "value", "********",
                                            "isSecret", true
                                    ))
                            )
                    ),
                    session.jwt()
            );
            assertThat(redactedNewSecretPostResp.statusCode()).isEqualTo(422);

            HttpResponse<String> redactedNewSecretPutResp = send(
                    "PUT",
                    "/api/v1/monitors/" + monitorId,
                    Map.of("endpoints", List.of(Map.of(
                            "name", "Redacted New Put",
                            "path", "/bad-redacted-put",
                            "requestMethod", "GET",
                            "requestConfig", Map.of(
                                    "schemaVersion", 1,
                                    "auth", Map.of(
                                            "type", "BASIC",
                                            "username", "********",
                                            "password", "plain-pass"
                                    )
                            )
                    ))),
                    session.jwt()
            );
            assertThat(redactedNewSecretPutResp.statusCode()).isEqualTo(422);

            // b3. Reject duplicate id (422), cross-monitor id (404), and missing-id duplicate (normalizedPath, normalizedMethod) (422)
            HttpResponse<String> duplicateIdPutResp = send(
                    "PUT",
                    "/api/v1/monitors/" + monitorId,
                    Map.of("endpoints", List.of(
                            Map.of("id", ep1Id, "name", "Dup 1"),
                            Map.of("id", ep1Id, "name", "Dup 2")
                    )),
                    session.jwt()
            );
            assertThat(duplicateIdPutResp.statusCode()).isEqualTo(422);

            HttpResponse<String> crossMonitorIdPutResp = send(
                    "PUT",
                    "/api/v1/monitors/" + monitorId,
                    Map.of("endpoints", List.of(
                            Map.of("id", otherEndpointId, "name", "Cross Monitor")
                    )),
                    session.jwt()
            );
            assertThat(crossMonitorIdPutResp.statusCode()).isEqualTo(404);

            HttpResponse<String> duplicatePathMethodPutResp = send(
                    "PUT",
                    "/api/v1/monitors/" + monitorId,
                    Map.of("endpoints", List.of(
                            Map.of("name", "Duplicate Endpoint", "path", "/api/inherited", "requestMethod", "get")
                    )),
                    session.jwt()
            );
            assertThat(duplicatePathMethodPutResp.statusCode()).isEqualTo(422);

            // b4. Non-destructive upsert: omit ep1 (preserved + receives updated defaultIntervalSeconds=240),
            //     update ep2 by id preserving "********" BASIC username & password, create ep3 (id == null)
            Map<String, Object> upsertPayload = new LinkedHashMap<>();
            upsertPayload.put("defaultIntervalSeconds", 240);
            upsertPayload.put("endpoints", List.of(
                    Map.of(
                            "id", ep2Id,
                            "name", "OptOut Check Updated",
                            "requestConfig", Map.of(
                                    "schemaVersion", 1,
                                    "auth", Map.of(
                                            "type", "BASIC",
                                            "username", "********",
                                            "password", "********"
                                    )
                            )
                    ),
                    Map.of(
                            "name", "Added Via Put",
                            "path", "/api/added-via-put",
                            "requestMethod", "GET"
                    )
            ));

            HttpResponse<String> upsertResp = send(
                    "PUT",
                    "/api/v1/monitors/" + monitorId,
                    upsertPayload,
                    session.jwt()
            );
            assertThat(upsertResp.statusCode()).isEqualTo(200);
            assertThat(upsertResp.body()).doesNotContain(
                    defaultHeaderSecret, defaultBearerSecret, basicUserSecret, basicPassSecret);

            JsonNode upsertJson = objectMapper.readTree(upsertResp.body());
            JsonNode upsertedEndpoints = upsertJson.path("endpoints");
            assertThat(upsertedEndpoints).hasSize(3);

            JsonNode ep1AfterUpsert = findEndpointNodeById(upsertedEndpoints, ep1Id);
            JsonNode ep2AfterUpsert = findEndpointNodeById(upsertedEndpoints, ep2Id);
            JsonNode ep3AfterUpsert = findEndpointNodeByPath(upsertedEndpoints, "/api/added-via-put");
            UUID ep3Id = UUID.fromString(ep3AfterUpsert.path("id").asString());
            createdRequestIds.add(ep3Id);

            assertThat(UUID.fromString(ep1AfterUpsert.path("id").asString())).isEqualTo(ep1Id);
            assertThat(ep1AfterUpsert.path("intervalSeconds").asInt()).isEqualTo(240);
            assertThat(ep1AfterUpsert.path("version").asLong()).isEqualTo(2L);

            assertThat(UUID.fromString(ep2AfterUpsert.path("id").asString())).isEqualTo(ep2Id);
            assertThat(ep2AfterUpsert.path("name").asString()).isEqualTo("OptOut Check Updated");
            assertThat(ep2AfterUpsert.path("version").asLong()).isEqualTo(2L);

            assertThat(ep3AfterUpsert.path("name").asString()).isEqualTo("Added Via Put");
            assertThat(ep3AfterUpsert.path("intervalSeconds").asInt()).isEqualTo(240);
            assertThat(ep3AfterUpsert.path("version").asLong()).isEqualTo(1L);

            // Verify BASIC username & password encrypted envelopes were preserved in DB (never overwritten with "********")
            String ep2StoredCfgText = jdbcTemplate.queryForObject(
                    "SELECT request_config::text FROM monitor_requests WHERE id = ?",
                    String.class,
                    ep2Id
            );
            assertThat(ep2StoredCfgText).isNotBlank().doesNotContain("********", basicUserSecret, basicPassSecret);
            RequestConfig ep2StoredCfg = objectMapper.readValue(ep2StoredCfgText, RequestConfig.class);
            DecryptedRequestConfig ep2Decrypted = requestConfigEncryptor.decryptForExecution(ep2StoredCfg);
            assertThat(ep2Decrypted.auth().username()).isEqualTo(basicUserSecret);
            assertThat(ep2Decrypted.auth().password()).isEqualTo(basicPassSecret);

            awaitOutboxPublished(ep1Id, 2L);
            awaitOutboxPublished(ep2Id, 2L);
            awaitOutboxPublished(ep3Id, 1L);
            awaitKafkaConfigEvents(
                    consumer,
                    List.of(
                            new ExpectedConfigEvent(ep1Id, 2L, MonitorConfigEventType.REQUEST_UPDATED),
                            new ExpectedConfigEvent(ep2Id, 2L, MonitorConfigEventType.REQUEST_UPDATED),
                            new ExpectedConfigEvent(ep3Id, 1L, MonitorConfigEventType.REQUEST_CREATED)
                    ),
                    defaultHeaderSecret, defaultBearerSecret, basicUserSecret, basicPassSecret
            );

            // b5. Multi-mutation PUT emits exactly ONE consolidated version++ outbox event per affected child
            Map<String, Object> consolidatedPutPayload = new LinkedHashMap<>();
            consolidatedPutPayload.put("isActive", false);
            consolidatedPutPayload.put("defaultIntervalSeconds", 300);
            consolidatedPutPayload.put("defaultRequestConfig", Map.of(
                    "schemaVersion", 1,
                    "headers", List.of(
                            Map.of("name", "X-Default-Secret", "value", updatedDefaultHeaderSecret, "isSecret", true)
                    ),
                    "auth", Map.of(
                            "type", "BEARER",
                            "token", "********"
                    )
            ));
            consolidatedPutPayload.put("endpoints", List.of(
                    Map.of(
                            "id", ep1Id,
                            "name", "Inherited Check Consolidated"
                    )
            ));

            HttpResponse<String> consolidatedPutResp = send(
                    "PUT",
                    "/api/v1/monitors/" + monitorId,
                    consolidatedPutPayload,
                    session.jwt()
            );
            assertThat(consolidatedPutResp.statusCode()).isEqualTo(200);
            JsonNode consolidatedJson = objectMapper.readTree(consolidatedPutResp.body());
            JsonNode ep1AfterConsolidated = findEndpointNodeById(consolidatedJson.path("endpoints"), ep1Id);
            assertThat(ep1AfterConsolidated.path("version").asLong()).isEqualTo(3L);
            assertThat(ep1AfterConsolidated.path("intervalSeconds").asInt()).isEqualTo(300);
            assertThat(ep1AfterConsolidated.path("effectiveActive").asBoolean()).isFalse();

            Integer ep1Version3OutboxCount = jdbcTemplate.queryForObject(
                    "SELECT count(*) FROM outbox_events WHERE aggregate_id = ? AND aggregate_version = 3",
                    Integer.class,
                    ep1Id
            );
            assertThat(ep1Version3OutboxCount).isEqualTo(1);
            Integer ep1Above3OutboxCount = jdbcTemplate.queryForObject(
                    "SELECT count(*) FROM outbox_events WHERE aggregate_id = ? AND aggregate_version > 3",
                    Integer.class,
                    ep1Id
            );
            assertThat(ep1Above3OutboxCount).isZero();

            awaitOutboxPublished(ep1Id, 3L);
            awaitKafkaConfigEvents(
                    consumer,
                    List.of(new ExpectedConfigEvent(ep1Id, 3L, MonitorConfigEventType.REQUEST_PAUSED)),
                    defaultHeaderSecret, updatedDefaultHeaderSecret, defaultBearerSecret, basicUserSecret, basicPassSecret
            );
        } finally {
            cleanupTestData(userId, createdRequestIds);
        }
    }

    @Test
    void testAllEndpointsEnforcesSsrfScrubsSecretsAndLeavesMonitoringTablesUntouched() throws Exception {
        UUID userId = null;
        List<UUID> createdRequestIds = new ArrayList<>();

        String defaultBearerSecret = "test-all-default-bearer-secret-999";
        String childHeaderSecret = "test-all-child-header-secret-888";

        try {
            UserSession session = registerVerifyAndLogin("it-test-all-" + UUID.randomUUID() + "@example.com");
            userId = session.userId();

            // Create dedicated monitor with intervalSeconds = 3600 so background MONITOR_ROLE=all scheduler ticks
            // never fire on these endpoints during the test window.
            Map<String, Object> createPayload = new LinkedHashMap<>();
            createPayload.put("name", "Test-All Isolation Monitor");
            createPayload.put("url", "https://example.com");
            createPayload.put("isActive", true);
            createPayload.put("defaultIntervalSeconds", 3600);
            createPayload.put("defaultRequestConfig", Map.of(
                    "schemaVersion", 1,
                    "auth", Map.of(
                            "type", "BEARER",
                            "token", defaultBearerSecret
                    )
            ));
            createPayload.put("endpoints", List.of(
                    Map.of(
                            "name", "Active POST Endpoint",
                            "path", "/active-check",
                            "requestMethod", "POST",
                            "intervalSeconds", 3600,
                            "isActive", true,
                            "inheritsMonitorDefaults", true,
                            "requestConfig", Map.of(
                                    "schemaVersion", 1,
                                    "headers", List.of(Map.of(
                                            "name", "X-Child-Secret",
                                            "value", childHeaderSecret,
                                            "isSecret", true
                                    ))
                            )
                    ),
                    Map.of(
                            "name", "Inactive GET Endpoint",
                            "path", "/inactive-check",
                            "requestMethod", "GET",
                            "intervalSeconds", 3600,
                            "isActive", false,
                            "inheritsMonitorDefaults", true
                    )
            ));

            HttpResponse<String> createResp = send("POST", "/api/v1/monitors", createPayload, session.jwt());
            assertThat(createResp.statusCode()).isEqualTo(201);
            JsonNode createJson = objectMapper.readTree(createResp.body());
            UUID monitorId = UUID.fromString(createJson.path("id").asString());
            UUID activeEndpointId = UUID.fromString(
                    findEndpointNodeByPath(createJson.path("endpoints"), "/active-check").path("id").asString());
            UUID inactiveEndpointId = UUID.fromString(
                    findEndpointNodeByPath(createJson.path("endpoints"), "/inactive-check").path("id").asString());
            List<UUID> endpointIds = List.of(activeEndpointId, inactiveEndpointId);
            createdRequestIds.addAll(endpointIds);

            awaitOutboxPublished(activeEndpointId, 1L);
            awaitOutboxPublished(inactiveEndpointId, 1L);
            int preTestAllOutboxCount = countRowsByEndpointIds("outbox_events", "aggregate_id", endpointIds);
            assertThat(preTestAllOutboxCount).isEqualTo(2);

            // Point monitor URL directly to loopback in PostgreSQL to verify testAllHttpCheckExecutor SsrfValidator
            jdbcTemplate.update("UPDATE monitors SET url = ? WHERE id = ?", "http://127.0.0.1/test-all", monitorId);

            // Default ?includeInactive=false runs only the active endpoint
            HttpResponse<String> activeOnlyResp = send(
                    "POST",
                    "/api/v1/monitors/" + monitorId + "/test-all",
                    null,
                    session.jwt()
            );
            assertThat(activeOnlyResp.statusCode()).isEqualTo(200);
            assertThat(activeOnlyResp.body()).doesNotContain(defaultBearerSecret, childHeaderSecret);

            JsonNode activeOnlyJson = objectMapper.readTree(activeOnlyResp.body());
            assertThat(UUID.fromString(activeOnlyJson.path("monitorId").asString())).isEqualTo(monitorId);
            assertThat(activeOnlyJson.path("totalEndpoints").asInt()).isEqualTo(1);
            assertThat(activeOnlyJson.path("passedCount").asInt()).isZero();
            assertThat(activeOnlyJson.path("failedCount").asInt()).isEqualTo(1);
            assertThat(activeOnlyJson.path("results")).hasSize(1);
            JsonNode activeResult = activeOnlyJson.path("results").get(0);
            assertThat(UUID.fromString(activeResult.path("monitorRequestId").asString())).isEqualTo(activeEndpointId);
            assertThat(activeResult.path("isSuccess").asBoolean()).isFalse();
            assertThat(activeResult.path("errorType").asString()).isEqualTo("SSRF_BLOCKED");
            assertThat(activeResult.path("errorMessage").asString()).doesNotContain(defaultBearerSecret, childHeaderSecret);
            assertThat(activeResult.path("warnings")).isNotEmpty();
            assertThat(activeResult.path("warnings").get(0).asString()).contains("non-idempotent");

            // ?includeInactive=true runs both active and inactive endpoints
            HttpResponse<String> includeInactiveResp = send(
                    "POST",
                    "/api/v1/monitors/" + monitorId + "/test-all?includeInactive=true",
                    null,
                    session.jwt()
            );
            assertThat(includeInactiveResp.statusCode()).isEqualTo(200);
            assertThat(includeInactiveResp.body()).doesNotContain(defaultBearerSecret, childHeaderSecret);

            JsonNode includeInactiveJson = objectMapper.readTree(includeInactiveResp.body());
            assertThat(includeInactiveJson.path("totalEndpoints").asInt()).isEqualTo(2);
            assertThat(includeInactiveJson.path("passedCount").asInt()).isZero();
            assertThat(includeInactiveJson.path("failedCount").asInt()).isEqualTo(2);
            assertThat(includeInactiveJson.path("results")).hasSize(2);
            for (JsonNode res : includeInactiveJson.path("results")) {
                assertThat(res.path("isSuccess").asBoolean()).isFalse();
                assertThat(res.path("errorType").asString()).isEqualTo("SSRF_BLOCKED");
                assertThat(res.path("errorMessage").asString()).doesNotContain(defaultBearerSecret, childHeaderSecret);
            }

            // Verify zero mutations scoped strictly to this monitor's monitor_request_ids
            assertThat(countRowsByEndpointIds("monitor_request_results", "monitor_request_id", endpointIds)).isZero();
            assertThat(countRowsByEndpointIds("incidents", "monitor_request_id", endpointIds)).isZero();
            assertThat(countRowsByEndpointIds("monitor_request_incident_state", "monitor_request_id", endpointIds)).isZero();
            assertThat(countRowsByEndpointIds("scheduler_checkpoints", "monitor_request_id", endpointIds)).isZero();
            assertThat(countRowsByEndpointIds("outbox_events", "aggregate_id", endpointIds))
                    .isEqualTo(preTestAllOutboxCount);
        } finally {
            cleanupTestData(userId, createdRequestIds);
        }
    }

    @Test
    void outboxEventRepositoryEnforcesOrderingFailedBlockingAndRetentionCleanupAgainstPostgres() {
        TransactionTemplate txTemplate = new TransactionTemplate(transactionManager);
        UUID aggA = UUID.randomUUID();
        UUID aggB = UUID.randomUUID();
        UUID monitorId = UUID.randomUUID();

        // Schedule 1 hour in the future so the background OutboxPublisher never races these rows.
        Instant futureAttemptAt = Instant.now().plusSeconds(3600).truncatedTo(ChronoUnit.MICROS);
        Instant pollNow = futureAttemptAt.plusSeconds(60);

        try {
            OutboxEvent aV1 = OutboxEvent.forMonitorConfig(
                    KafkaTopics.MONITOR_CONFIG_EVENTS,
                    new MonitorConfigEvent(UUID.randomUUID(), MonitorConfigEventType.REQUEST_CREATED,
                            aggA, monitorId, 1L, futureAttemptAt, 60, 5000, futureAttemptAt, true),
                    futureAttemptAt);
            OutboxEvent aV2 = OutboxEvent.forMonitorConfig(
                    KafkaTopics.MONITOR_CONFIG_EVENTS,
                    new MonitorConfigEvent(UUID.randomUUID(), MonitorConfigEventType.REQUEST_UPDATED,
                            aggA, monitorId, 2L, futureAttemptAt.plusMillis(10), 120, 5000, futureAttemptAt, true),
                    futureAttemptAt.plusMillis(10));
            OutboxEvent bV1 = OutboxEvent.forMonitorConfig(
                    KafkaTopics.MONITOR_CONFIG_EVENTS,
                    new MonitorConfigEvent(UUID.randomUUID(), MonitorConfigEventType.REQUEST_CREATED,
                            aggB, monitorId, 1L, futureAttemptAt.plusMillis(20), 60, 5000, futureAttemptAt, true),
                    futureAttemptAt.plusMillis(20));

            txTemplate.executeWithoutResult(status -> outboxEventRepository.saveAll(List.of(aV1, aV2, bV1)));

            // 1. Only earliest PENDING event per aggregate (aV1, bV1) is claimed; aV2 is blocked by PENDING aV1
            List<OutboxEvent> firstClaim = txTemplate.execute(
                    status -> outboxEventRepository.claimPendingBatch(pollNow, 100));
            assertThat(firstClaim).extracting(OutboxEvent::getId).contains(aV1.getId(), bV1.getId());
            assertThat(firstClaim).extracting(OutboxEvent::getId).doesNotContain(aV2.getId());

            // 2. Marking aV1 FAILED still blocks aV2 from being claimed out of order
            aV1.markFailed(10, "Permanent failure");
            txTemplate.executeWithoutResult(status -> outboxEventRepository.save(aV1));

            List<OutboxEvent> secondClaim = txTemplate.execute(
                    status -> outboxEventRepository.claimPendingBatch(pollNow, 100));
            assertThat(secondClaim).extracting(OutboxEvent::getId).contains(bV1.getId());
            assertThat(secondClaim).extracting(OutboxEvent::getId).doesNotContain(aV2.getId());

            // 3. Once aV1 is PUBLISHED, aV2 becomes claimable
            Instant tenDaysAgo = Instant.now().minus(Duration.ofDays(10)).truncatedTo(ChronoUnit.MICROS);
            Instant oneDayAgo = Instant.now().minus(Duration.ofDays(1)).truncatedTo(ChronoUnit.MICROS);
            aV1.markPublished(tenDaysAgo);
            bV1.markPublished(oneDayAgo);
            txTemplate.executeWithoutResult(status -> outboxEventRepository.saveAll(List.of(aV1, bV1)));

            List<OutboxEvent> thirdClaim = txTemplate.execute(
                    status -> outboxEventRepository.claimPendingBatch(pollNow, 100));
            assertThat(thirdClaim).extracting(OutboxEvent::getId).contains(aV2.getId());

            // 4. 7-day retention cleanup deletes aV1 (10 days old) and keeps bV1 (1 day old)
            Instant cutoff = Instant.now().minus(Duration.ofDays(7)).truncatedTo(ChronoUnit.MICROS);
            Integer deleted = txTemplate.execute(
                    status -> outboxEventRepository.deletePublishedOlderThan(cutoff, 500));
            assertThat(deleted).isNotNull().isGreaterThanOrEqualTo(1);
            assertThat(outboxEventRepository.findById(aV1.getId())).isEmpty();
            assertThat(outboxEventRepository.findById(bV1.getId())).isPresent();
        } finally {
            jdbcTemplate.update("DELETE FROM outbox_events WHERE aggregate_id IN (?, ?)", aggA, aggB);
        }
    }

    private UserSession registerVerifyAndLogin(String email) throws Exception {
        String password = "IntegrationTestPass!2026";
        HttpResponse<String> registerResp = send(
                "POST",
                "/api/v1/auth/register",
                Map.of("email", email, "password", password),
                null
        );
        assertThat(registerResp.statusCode()).isEqualTo(201);
        UUID userId = UUID.fromString(objectMapper.readTree(registerResp.body()).path("userId").asString());
        String token = findSingleVerificationTokenForUser(userId, Set.of());

        HttpResponse<String> verifyResp = send(
                "POST",
                "/api/v1/auth/verify-email",
                Map.of("token", token),
                null
        );
        assertThat(verifyResp.statusCode()).isEqualTo(200);

        HttpResponse<String> loginResp = send(
                "POST",
                "/api/v1/auth/login",
                Map.of("email", email, "password", password),
                null
        );
        assertThat(loginResp.statusCode()).isEqualTo(200);
        String jwt = objectMapper.readTree(loginResp.body()).path("accessToken").asString();
        return new UserSession(userId, jwt);
    }

    private record UserSession(UUID userId, String jwt) {
    }

    private void cleanupTestData(UUID userId, List<UUID> requestIds) {
        for (UUID reqId : requestIds) {
            jdbcTemplate.update("DELETE FROM outbox_events WHERE aggregate_id = ?", reqId);
        }
        if (userId != null) {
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
    }

    private String findSingleVerificationTokenForUser(UUID userId, Set<String> excludedTokens) {
        Set<String> keys = redisTemplate.keys(REDIS_VERIFICATION_PREFIX + "*");
        assertThat(keys).isNotNull().isNotEmpty();
        for (String key : keys) {
            String token = key.substring(REDIS_VERIFICATION_PREFIX.length());
            if (excludedTokens.contains(token)) {
                continue;
            }
            String storedUserId = redisTemplate.opsForValue().get(key);
            if (userId.toString().equals(storedUserId)) {
                return token;
            }
        }
        throw new AssertionError("No Redis verification token found for userId=" + userId);
    }

    private void awaitOutboxPublished(UUID aggregateId, long version) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(12);
        while (System.nanoTime() < deadline) {
            List<Map<String, Object>> rows = jdbcTemplate.queryForList(
                    "SELECT status, published_at FROM outbox_events WHERE aggregate_id = ? AND aggregate_version = ?",
                    aggregateId,
                    version
            );
            if (!rows.isEmpty()
                    && "PUBLISHED".equals(rows.getFirst().get("status"))
                    && rows.getFirst().get("published_at") != null) {
                return;
            }
            Thread.sleep(100);
        }
        List<Map<String, Object>> lastRows = jdbcTemplate.queryForList(
                "SELECT status, retry_count, last_error FROM outbox_events WHERE aggregate_id = ? AND aggregate_version = ?",
                aggregateId,
                version
        );
        throw new AssertionError("Timed out waiting for outbox_events PUBLISHED for aggregateId="
                + aggregateId + ", version=" + version + ", rows=" + lastRows);
    }

    private KafkaConsumer<String, String> createConfigEventsConsumer() {
        String bootstrapServers = environment.getProperty("spring.kafka.bootstrap-servers", "localhost:9092");
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "endpoint-it-" + UUID.randomUUID());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        List<PartitionInfo> partitions = consumer.partitionsFor(KafkaTopics.MONITOR_CONFIG_EVENTS, Duration.ofSeconds(10));
        assertThat(partitions).hasSize(KafkaTopics.MONITOR_CONFIG_EVENTS_PARTITIONS);
        List<TopicPartition> topicPartitions = partitions.stream()
                .map(p -> new TopicPartition(p.topic(), p.partition()))
                .toList();
        consumer.assign(topicPartitions);
        consumer.seekToEnd(topicPartitions);
        for (TopicPartition tp : topicPartitions) {
            consumer.position(tp);
        }
        return consumer;
    }

    private MonitorConfigEvent awaitKafkaConfigEvent(
            KafkaConsumer<String, String> consumer,
            UUID monitorRequestId,
            long expectedVersion,
            MonitorConfigEventType expectedType) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(12);
        while (System.nanoTime() < deadline) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(250));
            for (ConsumerRecord<String, String> record : records) {
                if (!monitorRequestId.toString().equals(record.key())) {
                    continue;
                }
                assertThat(record.value()).doesNotContain("super-secret-header-token-xyz", "ak-secret-header-987",
                        "top-secret-body-value", "bearer-auth-secret-456");
                MonitorConfigEvent event = objectMapper.readValue(record.value(), MonitorConfigEvent.class);
                if (event.version() == expectedVersion && event.eventType() == expectedType) {
                    return event;
                }
            }
        }
        throw new AssertionError("Timed out waiting for Kafka MonitorConfigEvent monitorRequestId="
                + monitorRequestId + ", version=" + expectedVersion + ", type=" + expectedType);
    }

    private record ExpectedConfigEvent(UUID monitorRequestId, long version, MonitorConfigEventType type) {
    }

    private Map<ExpectedConfigEvent, MonitorConfigEvent> awaitKafkaConfigEvents(
            KafkaConsumer<String, String> consumer,
            List<ExpectedConfigEvent> expected,
            String... forbiddenSecrets) throws Exception {
        Set<UUID> watchedIds = Set.copyOf(expected.stream().map(ExpectedConfigEvent::monitorRequestId).toList());
        Map<ExpectedConfigEvent, MonitorConfigEvent> matched = new HashMap<>();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(12);
        while (System.nanoTime() < deadline && matched.size() < expected.size()) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(250));
            for (ConsumerRecord<String, String> record : records) {
                UUID keyId;
                try {
                    keyId = UUID.fromString(record.key());
                } catch (IllegalArgumentException ignored) {
                    continue;
                }
                if (!watchedIds.contains(keyId)) {
                    continue;
                }
                for (String secret : forbiddenSecrets) {
                    assertThat(record.value()).doesNotContain(secret);
                }
                MonitorConfigEvent event = objectMapper.readValue(record.value(), MonitorConfigEvent.class);
                ExpectedConfigEvent candidate = new ExpectedConfigEvent(keyId, event.version(), event.eventType());
                if (expected.contains(candidate)) {
                    matched.put(candidate, event);
                }
            }
        }
        assertThat(matched.keySet()).containsAll(expected);
        return matched;
    }

    private int countRowsByEndpointIds(String tableName, String idColumn, List<UUID> endpointIds) {
        UUID[] uuidArray = endpointIds.toArray(UUID[]::new);
        Integer count = jdbcTemplate.query(
                "SELECT count(*) FROM " + tableName + " WHERE " + idColumn + " = ANY(?)",
                ps -> ps.setArray(1, ps.getConnection().createArrayOf("uuid", uuidArray)),
                rs -> rs.next() ? rs.getInt(1) : 0
        );
        return count != null ? count : 0;
    }

    private static JsonNode findEndpointNodeById(JsonNode endpointsArray, UUID id) {
        for (JsonNode node : endpointsArray) {
            if (id.toString().equals(node.path("id").asString())) {
                return node;
            }
        }
        throw new AssertionError("Endpoint node not found for id=" + id + " in " + endpointsArray);
    }

    private static JsonNode findEndpointNodeByPath(JsonNode endpointsArray, String path) {
        for (JsonNode node : endpointsArray) {
            if (path.equals(node.path("path").asString())) {
                return node;
            }
        }
        throw new AssertionError("Endpoint node not found for path=" + path + " in " + endpointsArray);
    }

    private HttpResponse<String> send(String method, String path, Object body, String bearerToken) throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + port + path))
                .timeout(Duration.ofSeconds(10));

        if (bearerToken != null && !bearerToken.isBlank()) {
            builder.header(HttpHeaders.AUTHORIZATION, "Bearer " + bearerToken);
        }

        if (body == null) {
            builder.method(method, HttpRequest.BodyPublishers.noBody());
        } else {
            String json = objectMapper.writeValueAsString(body);
            builder.header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE);
            builder.method(method, HttpRequest.BodyPublishers.ofString(json));
        }
        return httpClient.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }
}
