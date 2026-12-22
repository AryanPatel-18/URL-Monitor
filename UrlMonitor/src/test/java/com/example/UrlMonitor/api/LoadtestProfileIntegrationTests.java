package com.example.UrlMonitor.api;

import com.example.UrlMonitor.auth.EmailVerificationSender;
import com.example.UrlMonitor.auth.LoggingEmailVerificationSender;
import com.example.UrlMonitor.common.LoadtestTargetAllowlist;
import com.example.UrlMonitor.common.ProcessRoleProperties;
import com.example.UrlMonitor.notification.EmailSender;
import com.example.UrlMonitor.notification.LoggingEmailSender;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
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
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {"monitor.role.active=api"}
)
@ActiveProfiles("loadtest")
class LoadtestProfileIntegrationTests {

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
    }

    @Test
    void loadtestProfileIsolatesMailersAndRestrictsAllowlistToMockTarget() throws Exception {
        assertThat(processRoleProperties.getActive()).isEqualTo(ProcessRoleProperties.Role.API);
        assertThat(processRoleProperties.isApiEnabled()).isTrue();
        assertThat(processRoleProperties.isOutboxEnabled()).isFalse();
        assertThat(processRoleProperties.isSchedulerEnabled()).isFalse();
        assertThat(processRoleProperties.isWorkerEnabled()).isFalse();
        assertThat(processRoleProperties.isResultEnabled()).isFalse();
        assertThat(processRoleProperties.isNotificationEnabled()).isFalse();

        assertThat(emailSender).isInstanceOf(LoggingEmailSender.class);
        assertThat(emailVerificationSender).isInstanceOf(LoggingEmailVerificationSender.class);

        InetAddress dockerBridgeIp = InetAddress.getByName("172.20.0.10");
        assertThat(loadtestTargetAllowlist.isAllowed("mock-target", 8089, null)).isTrue();
        assertThat(loadtestTargetAllowlist.isAllowed("mock-target", 8089, dockerBridgeIp)).isTrue();

        assertThat(loadtestTargetAllowlist.isAllowed("127.0.0.1", 8089, InetAddress.getByName("127.0.0.1"))).isFalse();
        assertThat(loadtestTargetAllowlist.isAllowed("mock-target", 8089, InetAddress.getByName("127.0.0.1"))).isFalse();
        assertThat(loadtestTargetAllowlist.isAllowed("169.254.169.254", 80, InetAddress.getByName("169.254.169.254"))).isFalse();
        assertThat(loadtestTargetAllowlist.isAllowed("mock-target", 8089, InetAddress.getByName("169.254.169.254"))).isFalse();
        assertThat(loadtestTargetAllowlist.isAllowed("postgres", 5432, dockerBridgeIp)).isFalse();
        assertThat(loadtestTargetAllowlist.isAllowed("kafka", 29092, dockerBridgeIp)).isFalse();
    }

    @Test
    void monitorApiAndTestAllPermitMockTargetWhileBlockingLoopbackAndMetadataIps() throws Exception {
        UserSession session = registerVerifyAndLogin("loadtest-it-" + UUID.randomUUID() + "@example.com");

        HttpResponse<String> loopbackResp = send(
                "POST",
                "/api/v1/monitors",
                Map.of("name", "Blocked Loopback", "url", "http://127.0.0.1:8089", "isActive", true),
                session.jwt()
        );
        assertThat(loopbackResp.statusCode()).isIn(400, 422);

        HttpResponse<String> metadataResp = send(
                "POST",
                "/api/v1/monitors",
                Map.of("name", "Blocked Metadata", "url", "http://169.254.169.254", "isActive", true),
                session.jwt()
        );
        assertThat(metadataResp.statusCode()).isIn(400, 422);

        HttpResponse<String> createResp = send(
                "POST",
                "/api/v1/monitors",
                Map.of("name", "Allowed Mock Target", "url", "http://mock-target:8089", "isActive", true),
                session.jwt()
        );
        assertThat(createResp.statusCode()).isEqualTo(201);
        UUID monitorId = UUID.fromString(objectMapper.readTree(createResp.body()).path("id").asString());
        createMonitorRequest(session.jwt(), monitorId, "Mock Target Health", "/health");

        HttpResponse<String> testAllResp = send(
                "POST",
                "/api/v1/monitors/" + monitorId + "/test-all",
                null,
                session.jwt()
        );
        assertThat(testAllResp.statusCode()).isEqualTo(200);

        JsonNode json = objectMapper.readTree(testAllResp.body());
        assertThat(json.path("totalEndpoints").asInt()).isEqualTo(1);
        assertThat(json.path("results")).hasSize(1);
        JsonNode result = json.path("results").get(0);
        assertThat(result.path("errorType").asString()).isNotEqualTo("SSRF_BLOCKED");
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
}
