package com.example.UrlMonitor.api;

import com.example.UrlMonitor.auth.JwtTokenProvider;
import com.example.UrlMonitor.messaging.KafkaTopics;
import com.example.UrlMonitor.messaging.MonitorConfigEvent;
import com.example.UrlMonitor.messaging.MonitorConfigEventType;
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
                if ("SERVER_PORT".equals(key) || "SPRING_PROFILES_ACTIVE".equals(key)) {
                    continue;
                }
                String value = stripQuotes(line.substring(eqIdx + 1).trim());
                if (System.getenv(key) == null && System.getProperty(key) == null) {
                    registry.add(key, () -> value);
                }
            }
        }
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

            // Also verify GET /api/v1/auth/verify-email consumes the initial token cleanly
            HttpResponse<String> verifyGetResp = send(
                    "GET",
                    "/api/v1/auth/verify-email?token=" + initialToken,
                    null,
                    null
            );
            assertThat(verifyGetResp.statusCode()).isEqualTo(200);
            assertThat(redisTemplate.hasKey(REDIS_VERIFICATION_PREFIX + initialToken)).isFalse();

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

            // 11. Create requests #2..#5 -> 201; 6th request -> 409 Conflict; delete request #5 -> 204
            UUID req5Id = null;
            for (int i = 2; i <= 5; i++) {
                HttpResponse<String> createExtraResp = send(
                        "POST",
                        "/api/v1/monitors/" + monitorId + "/requests",
                        Map.of(
                                "name", "Check " + i,
                                "path", "/status/20" + i,
                                "requestMethod", "GET",
                                "intervalSeconds", 60,
                                "timeoutMs", 3000,
                                "expectedStatusCode", 200
                        ),
                        jwt
                );
                assertThat(createExtraResp.statusCode()).isEqualTo(201);
                UUID extraId = UUID.fromString(objectMapper.readTree(createExtraResp.body()).path("id").asString());
                createdRequestIds.add(extraId);
                if (i == 5) {
                    req5Id = extraId;
                }
                awaitOutboxPublished(extraId, 1L);
            }

            HttpResponse<String> sixthReqResp = send(
                    "POST",
                    "/api/v1/monitors/" + monitorId + "/requests",
                    Map.of("name", "Sixth Check", "path", "/sixth", "requestMethod", "GET"),
                    jwt
            );
            assertThat(sixthReqResp.statusCode()).isEqualTo(409);

            HttpResponse<String> deleteReq5Resp = send(
                    "DELETE",
                    "/api/v1/monitors/" + monitorId + "/requests/" + req5Id,
                    null,
                    jwt
            );
            assertThat(deleteReq5Resp.statusCode()).isEqualTo(204);
            awaitOutboxPublished(req5Id, 2L);
            awaitKafkaConfigEvent(consumer, req5Id, 2L, MonitorConfigEventType.REQUEST_DELETED);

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
    void crossUserAccessReturns403IdorAndConcurrentFiveRequestLimitIsEnforced() throws Exception {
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

            // Seed 1 request, then race 8 concurrent POST /requests against the 5-request limit
            HttpResponse<String> seedResp = send(
                    "POST",
                    "/api/v1/monitors/" + monitorId + "/requests",
                    Map.of("name", "Seed Check", "path", "/seed", "requestMethod", "GET"),
                    sessionA.jwt()
            );
            assertThat(seedResp.statusCode()).isEqualTo(201);
            createdRequestIds.add(UUID.fromString(objectMapper.readTree(seedResp.body()).path("id").asString()));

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
                        throw new AssertionError("Unexpected status during 5-request race: " + resp.statusCode() + " body=" + resp.body());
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
            assertThat(dbCount).isEqualTo(5);
        } finally {
            cleanupTestData(userA, createdRequestIds);
            cleanupTestData(userB, List.of());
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
