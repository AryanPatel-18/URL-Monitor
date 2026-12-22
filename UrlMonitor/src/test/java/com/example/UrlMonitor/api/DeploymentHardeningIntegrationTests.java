package com.example.UrlMonitor.api;

import com.example.UrlMonitor.auth.JwtTokenProvider;
import com.example.UrlMonitor.messaging.KafkaTopicConfig;
import com.example.UrlMonitor.messaging.KafkaTopics;
import com.example.UrlMonitor.monitor.MonitorRequestRepository;
import com.example.UrlMonitor.monitor.MonitorRequestScheduleSnapshot;
import com.example.UrlMonitor.notification.NotificationLog;
import com.example.UrlMonitor.notification.NotificationRetentionJob;
import com.example.UrlMonitor.scheduler.SchedulerCheckpointRepository;
import com.example.UrlMonitor.scheduler.SchedulerCoordinator;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.config.TopicConfig;
import org.junit.jupiter.api.AfterEach;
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
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;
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
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class DeploymentHardeningIntegrationTests {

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
    private PlatformTransactionManager transactionManager;

    @Autowired
    private MonitorRequestRepository monitorRequestRepository;

    @Autowired
    private SchedulerCheckpointRepository checkpointRepository;

    @Autowired
    private SchedulerCoordinator schedulerCoordinator;

    @Autowired
    private NotificationRetentionJob notificationRetentionJob;

    @Autowired
    private MeterRegistry meterRegistry;

    @Autowired
    private List<NewTopic> newTopicBeans;

    private final List<UUID> createdNotificationLogIds = new ArrayList<>();
    private final List<UUID> createdIncidentIds = new ArrayList<>();
    private final List<UUID> createdRequestIds = new ArrayList<>();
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
        for (UUID logId : createdNotificationLogIds) {
            jdbcTemplate.update("DELETE FROM notification_logs WHERE id = ?", logId);
        }
        for (UUID incidentId : createdIncidentIds) {
            jdbcTemplate.update("DELETE FROM incidents WHERE id = ?", incidentId);
        }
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
        createdNotificationLogIds.clear();
        createdIncidentIds.clear();
        createdRequestIds.clear();
        createdUserIds.clear();
        resyncCoordinatorToCurrentTime();
    }

    @Test
    void flywayV7AppliesTerminalRetentionIndexAndNotificationRetentionJobPrunesSafely() throws Exception {
        Boolean v7Applied = jdbcTemplate.queryForObject(
                "SELECT success FROM flyway_schema_history WHERE version = '7'",
                Boolean.class
        );
        assertThat(v7Applied).isTrue();

        String retentionIndexDef = jdbcTemplate.queryForObject(
                """
                SELECT indexdef FROM pg_indexes
                WHERE schemaname = current_schema()
                  AND tablename = 'notification_logs'
                  AND indexname = 'idx_notification_logs_terminal_retention'
                """,
                String.class
        );
        assertThat(retentionIndexDef)
                .isNotNull()
                .contains("updated_at")
                .contains("SENT")
                .contains("SKIPPED")
                .contains("DEAD_LETTER");

        UserSession session = registerVerifyAndLogin("deploy-hardening-it-" + UUID.randomUUID() + "@example.com");
        UUID monitorId = createMonitor(
                session.jwt(),
                "Hardening Retention Monitor " + UUID.randomUUID(),
                "https://api.example.com"
        );
        UUID requestId = createMonitorRequest(session.jwt(), monitorId, "Retention Check", "/health");
        awaitOutboxPublished(requestId, 1L);

        Instant now = Instant.now().truncatedTo(ChronoUnit.SECONDS);
        Instant agedAt = now.minus(95, ChronoUnit.DAYS);
        Instant recentAt = now.minus(10, ChronoUnit.DAYS);
        Instant cutoff = now.minus(90, ChronoUnit.DAYS);

        UUID incidentOne = insertIncidentRow(requestId, agedAt, false, 2);
        UUID incidentTwo = insertIncidentRow(requestId, agedAt, true, 1);
        UUID incidentThree = insertIncidentRow(requestId, recentAt, true, 1);

        UUID agedSentLogId = insertNotificationLogRow(
                incidentOne, session.userId(), NotificationLog.TYPE_INCIDENT_OPENED,
                NotificationLog.STATUS_SENT, 1, agedAt, agedAt, null);
        UUID agedSkippedLogId = insertNotificationLogRow(
                incidentOne, session.userId(), NotificationLog.TYPE_INCIDENT_RESOLVED,
                NotificationLog.STATUS_SKIPPED, 0, agedAt, null, null);
        UUID agedDeadLetterLogId = insertNotificationLogRow(
                incidentTwo, session.userId(), NotificationLog.TYPE_INCIDENT_OPENED,
                NotificationLog.STATUS_DEAD_LETTER, 4, agedAt, null, null);
        UUID agedPendingLogId = insertNotificationLogRow(
                incidentTwo, session.userId(), NotificationLog.TYPE_INCIDENT_RESOLVED,
                NotificationLog.STATUS_PENDING, 1, agedAt, null, now.plusSeconds(300));
        UUID agedFailedRetryableLogId = insertNotificationLogRow(
                incidentThree, session.userId(), NotificationLog.TYPE_INCIDENT_OPENED,
                NotificationLog.STATUS_FAILED_RETRYABLE, 2, agedAt, null, now.plusSeconds(60));
        UUID recentSentLogId = insertNotificationLogRow(
                incidentThree, session.userId(), NotificationLog.TYPE_INCIDENT_RESOLVED,
                NotificationLog.STATUS_SENT, 1, recentAt, recentAt, null);

        double baseRetentionDeleted = retentionDeletedCount();

        long deleted = notificationRetentionJob.pruneTerminalLogsOlderThan(cutoff, 2);
        assertThat(deleted).isEqualTo(3L);

        assertThat(notificationLogExists(agedSentLogId)).isFalse();
        assertThat(notificationLogExists(agedSkippedLogId)).isFalse();
        assertThat(notificationLogExists(agedDeadLetterLogId)).isFalse();

        assertThat(notificationLogExists(agedPendingLogId)).isTrue();
        assertThat(notificationLogExists(agedFailedRetryableLogId)).isTrue();
        assertThat(notificationLogExists(recentSentLogId)).isTrue();

        assertThat(countIncidentsForRequest(requestId)).isEqualTo(3L);
        assertThat(retentionDeletedCount()).isEqualTo(baseRetentionDeleted + 3.0);

        String metricsJwt = jwtTokenProvider.generateToken(UUID.randomUUID(), "hardening-metrics@example.com");
        HttpResponse<String> promResp = send("GET", "/actuator/prometheus", null, metricsJwt);
        assertThat(promResp.statusCode()).isEqualTo(200);
        assertThat(promResp.body()).contains("monitor_urls_notification_retention_deleted_total");
    }

    @Test
    void kafkaTopicConfigAndAdminMetadataMatchK1K2K9Contracts() throws Exception {
        Map<String, TopicContract> expectedContracts = Map.of(
                KafkaTopics.MONITOR_CONFIG_EVENTS, new TopicContract(
                        KafkaTopics.MONITOR_CONFIG_EVENTS_PARTITIONS, KafkaTopicConfig.RETENTION_7D_MS),
                KafkaTopics.CHECKS_DUE, new TopicContract(
                        KafkaTopics.CHECKS_DUE_PARTITIONS, KafkaTopicConfig.RETENTION_24H_MS),
                KafkaTopics.CHECKS_DUE_RETRY, new TopicContract(
                        KafkaTopics.CHECKS_DUE_RETRY_PARTITIONS, KafkaTopicConfig.RETENTION_24H_MS),
                KafkaTopics.CHECKS_DUE_DLQ, new TopicContract(
                        KafkaTopics.CHECKS_DUE_DLQ_PARTITIONS, KafkaTopicConfig.RETENTION_30D_MS),
                KafkaTopics.CHECKS_RESULTS, new TopicContract(
                        KafkaTopics.CHECKS_RESULTS_PARTITIONS, KafkaTopicConfig.RETENTION_24H_MS),
                KafkaTopics.CHECKS_RESULTS_DLQ, new TopicContract(
                        KafkaTopics.CHECKS_RESULTS_DLQ_PARTITIONS, KafkaTopicConfig.RETENTION_30D_MS),
                KafkaTopics.NOTIFICATIONS, new TopicContract(
                        KafkaTopics.NOTIFICATIONS_PARTITIONS, KafkaTopicConfig.RETENTION_7D_MS),
                KafkaTopics.NOTIFICATIONS_RETRY, new TopicContract(
                        KafkaTopics.NOTIFICATIONS_RETRY_PARTITIONS, KafkaTopicConfig.RETENTION_7D_MS),
                KafkaTopics.NOTIFICATIONS_DLQ, new TopicContract(
                        KafkaTopics.NOTIFICATIONS_DLQ_PARTITIONS, KafkaTopicConfig.RETENTION_30D_MS)
        );

        String expectedMinIsr = environment.getProperty("monitor.kafka.min-insync-replicas", "1");

        Map<String, NewTopic> beansByName = newTopicBeans.stream()
                .collect(Collectors.toMap(NewTopic::name, Function.identity()));
        assertThat(beansByName).hasSize(9);
        assertThat(beansByName.keySet()).containsExactlyInAnyOrderElementsOf(expectedContracts.keySet());

        for (Map.Entry<String, TopicContract> entry : expectedContracts.entrySet()) {
            String topicName = entry.getKey();
            TopicContract contract = entry.getValue();
            NewTopic bean = beansByName.get(topicName);
            assertThat(bean).isNotNull();
            assertThat(bean.numPartitions())
                    .as("Partition count for NewTopic bean %s", topicName)
                    .isEqualTo(contract.partitions());
            assertThat(bean.configs())
                    .containsEntry(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_DELETE)
                    .containsEntry(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(contract.retentionMs()))
                    .containsEntry(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, expectedMinIsr);
        }

        String bootstrapServers = environment.getProperty("spring.kafka.bootstrap-servers", "localhost:9092");
        try (AdminClient admin = AdminClient.create(
                Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers))) {
            Map<String, TopicDescription> described = admin
                    .describeTopics(expectedContracts.keySet())
                    .allTopicNames()
                    .get(10, TimeUnit.SECONDS);

            assertThat(described.keySet()).containsExactlyInAnyOrderElementsOf(expectedContracts.keySet());
            for (Map.Entry<String, TopicContract> entry : expectedContracts.entrySet()) {
                String topicName = entry.getKey();
                int expectedPartitions = entry.getValue().partitions();
                assertThat(described.get(topicName).partitions())
                        .as("Live Kafka broker partitions for %s", topicName)
                        .hasSize(expectedPartitions);
            }
        }
    }

    private UUID insertIncidentRow(UUID requestId, Instant startedAt, boolean isResolved, int failureCount) {
        UUID incidentId = UUID.randomUUID();
        OffsetDateTime startedOdt = OffsetDateTime.ofInstant(startedAt, ZoneOffset.UTC);
        OffsetDateTime resolvedOdt = isResolved ? startedOdt.plusMinutes(5) : null;
        jdbcTemplate.update(
                """
                INSERT INTO incidents (id, monitor_request_id, started_at, resolved_at, is_resolved, failure_count)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                incidentId,
                requestId,
                startedOdt,
                resolvedOdt,
                isResolved,
                failureCount
        );
        createdIncidentIds.add(incidentId);
        return incidentId;
    }

    private UUID insertNotificationLogRow(
            UUID incidentId,
            UUID userId,
            String notificationType,
            String deliveryStatus,
            int attemptCount,
            Instant timestamp,
            Instant sentAt,
            Instant nextAttemptAt) {
        UUID logId = UUID.randomUUID();
        OffsetDateTime tsOdt = OffsetDateTime.ofInstant(timestamp, ZoneOffset.UTC);
        OffsetDateTime sentOdt = sentAt != null ? OffsetDateTime.ofInstant(sentAt, ZoneOffset.UTC) : null;
        OffsetDateTime nextOdt = nextAttemptAt != null
                ? OffsetDateTime.ofInstant(nextAttemptAt, ZoneOffset.UTC)
                : null;
        jdbcTemplate.update(
                """
                INSERT INTO notification_logs (
                    id, event_id, incident_id, user_id, notification_type,
                    delivery_status, attempt_count, next_attempt_at, created_at, updated_at, sent_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                logId,
                UUID.randomUUID(),
                incidentId,
                userId,
                notificationType,
                deliveryStatus,
                attemptCount,
                nextOdt,
                tsOdt,
                tsOdt,
                sentOdt
        );
        createdNotificationLogIds.add(logId);
        return logId;
    }

    private boolean notificationLogExists(UUID logId) {
        Integer count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM notification_logs WHERE id = ?",
                Integer.class,
                logId
        );
        return count != null && count > 0;
    }

    private long countIncidentsForRequest(UUID requestId) {
        Long count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM incidents WHERE monitor_request_id = ?",
                Long.class,
                requestId
        );
        return count != null ? count : 0L;
    }

    private double retentionDeletedCount() {
        Counter counter = meterRegistry.find("monitor.urls.notification.retention.deleted").counter();
        return counter != null ? counter.count() : 0.0;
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
        body.put("timeoutMs", 4000);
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

    private record TopicContract(int partitions, long retentionMs) {
    }

    private record UserSession(UUID userId, String email, String jwt) {
    }

    private record SnapshotData(
            List<MonitorRequestScheduleSnapshot> snapshots,
            Map<UUID, Instant> checkpoints) {
    }
}
