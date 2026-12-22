package com.example.UrlMonitor.api;

import com.example.UrlMonitor.auth.EmailVerificationSender;
import com.example.UrlMonitor.auth.JwtTokenProvider;
import com.example.UrlMonitor.auth.LoggingEmailVerificationSender;
import com.example.UrlMonitor.common.LoadtestTargetAllowlist;
import com.example.UrlMonitor.common.ProcessRoleProperties;
import com.example.UrlMonitor.monitor.MonitorRequestRepository;
import com.example.UrlMonitor.monitor.MonitorRequestScheduleSnapshot;
import com.example.UrlMonitor.notification.EmailSender;
import com.example.UrlMonitor.notification.LoggingEmailSender;
import com.example.UrlMonitor.scheduler.SchedulerCheckpointRepository;
import com.example.UrlMonitor.scheduler.SchedulerCoordinator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.net.InetAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ObservabilityIntegrationTests {

    private static final String REDIS_VERIFICATION_PREFIX = "auth:email-verification:";

    @LocalServerPort
    private int port;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private StringRedisTemplate redisTemplate;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private JwtTokenProvider jwtTokenProvider;

    @Autowired
    private PlatformTransactionManager transactionManager;

    @Autowired
    private MonitorRequestRepository monitorRequestRepository;

    @Autowired
    private SchedulerCheckpointRepository checkpointRepository;

    @Autowired
    private SchedulerCoordinator schedulerCoordinator;

    @Autowired
    private ProcessRoleProperties processRoleProperties;

    @Autowired
    private LoadtestTargetAllowlist loadtestTargetAllowlist;

    @Autowired
    private EmailSender emailSender;

    @Autowired
    private EmailVerificationSender emailVerificationSender;

    private final List<UUID> createdUserIds = new ArrayList<>();
    private final List<UUID> createdRequestIds = new ArrayList<>();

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
        for (UUID reqId : createdRequestIds) {
            jdbcTemplate.update("DELETE FROM outbox_events WHERE aggregate_id = ?", reqId);
        }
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
            jdbcTemplate.update("DELETE FROM monitors WHERE user_id = ?", userId);
            jdbcTemplate.update("DELETE FROM users WHERE id = ?", userId);
        }
        createdRequestIds.clear();
        createdUserIds.clear();
        resyncCoordinatorToCurrentTime();
    }

    @Test
    void prometheusEndpointExposesPipelineHttpKafkaAndRoleMetrics() throws Exception {
        assertThat(processRoleProperties.getActive()).isEqualTo(ProcessRoleProperties.Role.ALL);
        assertThat(emailSender).isInstanceOf(LoggingEmailSender.class);
        assertThat(emailVerificationSender).isInstanceOf(LoggingEmailVerificationSender.class);

        UserSession session = registerVerifyAndLogin("obs-it-prom-" + UUID.randomUUID() + "@example.com");
        UUID monitorId = createMonitor(
                session.jwt(),
                "Observability IT Monitor " + UUID.randomUUID(),
                "https://example.com"
        );
        UUID requestId = createMonitorRequest(session.jwt(), monitorId, "Obs Health Check", "/health");
        awaitOutboxPublished(requestId, 1L);

        HttpResponse<String> listResp = send("GET", "/api/v1/monitors", null, session.jwt());
        assertThat(listResp.statusCode()).isEqualTo(200);

        HttpResponse<String> testAllResp = send(
                "POST",
                "/api/v1/monitors/" + monitorId + "/test-all",
                null,
                session.jwt()
        );
        assertThat(testAllResp.statusCode()).isEqualTo(200);

        HttpResponse<String> unauthPromResp = send("GET", "/actuator/prometheus", null, null);
        assertThat(unauthPromResp.statusCode()).isEqualTo(401);

        String metricsJwt = jwtTokenProvider.generateToken(UUID.randomUUID(), "obs-scraper@example.com");
        awaitCondition(
                () -> {
                    try {
                        HttpResponse<String> resp = send("GET", "/actuator/prometheus", null, metricsJwt);
                        if (resp.statusCode() != 200) {
                            return false;
                        }
                        String body = resp.body();
                        return body.contains("kafka_consumer_fetch_manager_records_lag_max")
                                && body.contains("kafka_producer_record_send_total");
                    } catch (Exception ex) {
                        return false;
                    }
                },
                "Expected /actuator/prometheus to expose Kafka consumer lag and producer send metrics"
        );

        HttpResponse<String> promResp = send("GET", "/actuator/prometheus", null, metricsJwt);
        assertThat(promResp.statusCode()).isEqualTo(200);
        String body = promResp.body();
        assertThat(body)
                .contains("http_server_requests_seconds_bucket")
                .contains("monitor_urls_scheduler_")
                .contains("monitor_urls_outbox_")
                .contains("monitor_urls_worker_")
                .contains("monitor_urls_result_")
                .contains("monitor_urls_notification_")
                .contains("monitor_urls_notification_skipped_total")
                .contains("monitor_urls_testall_")
                .contains("kafka_consumer_fetch_manager_records_lag_max")
                .contains("kafka_producer_record_send_total")
                .contains("hikaricp_connections_active")
                .contains("process_role=\"all\"");
    }

    @Test
    void defaultProfileLoadtestAllowlistFailsClosedAndBlocksMockTargetWithSsrfBlocked() throws Exception {
        InetAddress dockerBridgeIp = InetAddress.getByName("172.20.0.10");
        assertThat(loadtestTargetAllowlist.isAllowed("mock-target", 8089, null)).isFalse();
        assertThat(loadtestTargetAllowlist.isAllowed("mock-target", 8089, dockerBridgeIp)).isFalse();

        UserSession session = registerVerifyAndLogin("obs-it-ssrf-" + UUID.randomUUID() + "@example.com");
        UUID monitorId = createMonitor(
                session.jwt(),
                "Default Profile Mock Target " + UUID.randomUUID(),
                "http://mock-target:8089"
        );
        UUID requestId = createMonitorRequest(session.jwt(), monitorId, "Mock Health", "/health");
        awaitOutboxPublished(requestId, 1L);

        HttpResponse<String> testAllResp = send(
                "POST",
                "/api/v1/monitors/" + monitorId + "/test-all",
                null,
                session.jwt()
        );
        assertThat(testAllResp.statusCode()).isEqualTo(200);

        JsonNode json = objectMapper.readTree(testAllResp.body());
        assertThat(json.path("totalEndpoints").asInt()).isEqualTo(1);
        assertThat(json.path("passedCount").asInt()).isZero();
        assertThat(json.path("failedCount").asInt()).isEqualTo(1);
        assertThat(json.path("results")).hasSize(1);
        JsonNode result = json.path("results").get(0);
        assertThat(result.path("isSuccess").asBoolean()).isFalse();
        assertThat(result.path("errorType").asString()).isEqualTo("SSRF_BLOCKED");
    }

    private SnapshotData loadSnapshotInRepeatableReadTx() {
        TransactionTemplate readTx = new TransactionTemplate(transactionManager);
        readTx.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
        readTx.setReadOnly(true);
        SnapshotData result = readTx.execute(status -> new SnapshotData(
                monitorRequestRepository.findAllScheduleSnapshots(),
                checkpointRepository.findAllCheckpoints()
        ));
        return result != null ? result : new SnapshotData(List.of(), Map.of());
    }

    private void resyncCoordinatorToCurrentTime() {
        SnapshotData snapshotData = loadSnapshotInRepeatableReadTx();
        schedulerCoordinator.initializeFromSnapshot(
                snapshotData.snapshots(),
                snapshotData.checkpoints(),
                Instant.now()
        );
    }

    private UUID createMonitor(String jwt, String name, String url) throws Exception {
        HttpResponse<String> resp = send(
                "POST",
                "/api/v1/monitors",
                Map.of("name", name, "url", url, "isActive", true),
                jwt
        );
        assertThat(resp.statusCode()).isEqualTo(201);
        return UUID.fromString(objectMapper.readTree(resp.body()).path("id").asString());
    }

    private UUID createMonitorRequest(String jwt, UUID monitorId, String name, String path) throws Exception {
        Map<String, Object> body = new HashMap<>();
        body.put("name", name);
        body.put("path", path);
        body.put("requestMethod", "GET");
        body.put("intervalSeconds", 3600);
        body.put("timeoutMs", 2000);
        body.put("expectedStatusCode", 200);
        body.put("failureThreshold", 2);
        body.put("recoveryThreshold", 2);

        HttpResponse<String> resp = send(
                "POST",
                "/api/v1/monitors/" + monitorId + "/requests",
                body,
                jwt
        );
        assertThat(resp.statusCode()).isEqualTo(201);
        UUID requestId = UUID.fromString(objectMapper.readTree(resp.body()).path("id").asString());
        createdRequestIds.add(requestId);
        return requestId;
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
        createdUserIds.add(userId);
        String token = findSingleVerificationTokenForUser(userId);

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
        return new UserSession(userId, email, jwt);
    }

    private String findSingleVerificationTokenForUser(UUID userId) {
        Set<String> keys = redisTemplate.keys(REDIS_VERIFICATION_PREFIX + "*");
        assertThat(keys).isNotNull().isNotEmpty();
        for (String key : keys) {
            String storedUserId = redisTemplate.opsForValue().get(key);
            if (userId.toString().equals(storedUserId)) {
                return key.substring(REDIS_VERIFICATION_PREFIX.length());
            }
        }
        throw new AssertionError("No Redis verification token found for userId=" + userId);
    }

    private void awaitOutboxPublished(UUID aggregateId, long version) throws InterruptedException {
        awaitCondition(
                () -> {
                    List<Map<String, Object>> rows = jdbcTemplate.queryForList(
                            "SELECT status, published_at FROM outbox_events WHERE aggregate_id = ? AND aggregate_version = ?",
                            aggregateId,
                            version
                    );
                    return !rows.isEmpty()
                            && "PUBLISHED".equals(rows.getFirst().get("status"))
                            && rows.getFirst().get("published_at") != null;
                },
                "Timed out waiting for outbox_events PUBLISHED for aggregateId=" + aggregateId + ", version=" + version
        );
    }

    private void awaitCondition(BooleanSupplier condition, String failureMessage) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(100);
        }
        throw new AssertionError(failureMessage);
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

    private record UserSession(UUID userId, String email, String jwt) {
    }

    private record SnapshotData(
            List<MonitorRequestScheduleSnapshot> snapshots,
            Map<UUID, Instant> checkpoints) {
    }
}
