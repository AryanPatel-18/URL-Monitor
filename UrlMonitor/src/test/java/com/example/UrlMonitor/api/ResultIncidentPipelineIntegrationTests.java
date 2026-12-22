package com.example.UrlMonitor.api;

import com.example.UrlMonitor.auth.JwtTokenProvider;
import com.example.UrlMonitor.incident.IncidentNotificationOutboxEntry;
import com.example.UrlMonitor.incident.IncidentStateMachine;
import com.example.UrlMonitor.incident.NotificationEventProducer;
import com.example.UrlMonitor.messaging.CheckResultEvent;
import com.example.UrlMonitor.messaging.KafkaTopics;
import com.example.UrlMonitor.messaging.NotificationEvent;
import com.example.UrlMonitor.monitor.MonitorRequestRepository;
import com.example.UrlMonitor.monitor.MonitorRequestScheduleSnapshot;
import com.example.UrlMonitor.result.CheckResultConsumer;
import com.example.UrlMonitor.result.ResultKafkaClients;
import com.example.UrlMonitor.result.ResultLifecycle;
import com.example.UrlMonitor.result.ResultRetentionJob;
import com.example.UrlMonitor.scheduler.SchedulerCheckpointRepository;
import com.example.UrlMonitor.scheduler.SchedulerCoordinator;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;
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
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ResultIncidentPipelineIntegrationTests {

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
    private ResultLifecycle resultLifecycle;

    @Autowired
    private ResultRetentionJob resultRetentionJob;

    @Autowired
    private NotificationEventProducer notificationEventProducer;

    @Autowired
    private ResultKafkaClients resultKafkaClients;

    @Autowired
    private MeterRegistry meterRegistry;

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
            jdbcTemplate.update("DELETE FROM users WHERE id = ?", userId);
        }
        createdRequestIds.clear();
        createdUserIds.clear();
        resyncCoordinatorToCurrentTime();
    }

    @Test
    void checksResultsBatchIdempotencyOutOfOrderIncidentLifecycleAndNotifications() throws Exception {
        assertThat(resultLifecycle.isRunning()).isTrue();

        try (KafkaConsumer<String, String> notificationsConsumer =
                     createTopicConsumerAtEnd(KafkaTopics.NOTIFICATIONS, KafkaTopics.NOTIFICATIONS_PARTITIONS)) {
            UserSession session = registerVerifyAndLogin("result-it-lifecycle-" + UUID.randomUUID() + "@example.com");
            UUID monitorId = createMonitor(
                    session.jwt(),
                    "Result Lifecycle Monitor " + UUID.randomUUID(),
                    "https://api.example.com"
            );
            UUID requestId = createMonitorRequest(
                    session.jwt(),
                    monitorId,
                    "Health Check " + UUID.randomUUID(),
                    "/health",
                    2,
                    2
            );
            awaitOutboxPublished(requestId, 1L);

            double baseInserted = resultInsertedCount();
            double baseDuplicates = resultDuplicatesCount();
            double baseOutOfOrder = resultOutOfOrderCount();
            double baseOpened = incidentTransitionCount("open");
            double baseResolved = incidentTransitionCount("resolve");
            double baseNotifSuccess = notificationPublishedCount("success");

            Instant baseTime = Instant.now().minusSeconds(600).truncatedTo(ChronoUnit.SECONDS);
            Instant t0Late = baseTime;
            Instant t1 = baseTime.plusSeconds(60);
            Instant t2 = baseTime.plusSeconds(120);
            Instant t3 = baseTime.plusSeconds(180);
            Instant t4 = baseTime.plusSeconds(240);
            Instant t5 = baseTime.plusSeconds(300);

            KafkaTemplate<String, String> kafkaTemplate = resultKafkaClients.kafkaTemplate();

            // Step 1: Publish intra-batch duplicate execution_id + 2 chronological failures (t1, t2) -> open incident
            UUID f1ExecId = UUID.randomUUID();
            UUID f2ExecId = UUID.randomUUID();
            sendCheckResult(kafkaTemplate, failureResult(f1ExecId, requestId, 503, t1));
            sendCheckResult(kafkaTemplate, failureResult(f1ExecId, requestId, 503, t1));
            sendCheckResult(kafkaTemplate, failureResult(f2ExecId, requestId, 503, t2));

            awaitCondition(
                    () -> countResultsForRequest(requestId) == 2L
                            && countIncidentsForRequest(requestId) == 1L,
                    "Expected 2 persisted results and 1 open incident after 2 failures"
            );

            IncidentRow openedRow = loadSingleIncidentForRequest(requestId);
            UUID incidentId = openedRow.id();
            assertThat(openedRow.resolved()).isFalse();
            assertThat(openedRow.failureCount()).isEqualTo(2);
            assertThat(openedRow.startedAt()).isEqualTo(t2);
            assertThat(openedRow.resolvedAt()).isNull();
            assertThat(countResultsByExecutionId(f1ExecId)).isEqualTo(1L);
            assertThat(countResultsByExecutionId(f2ExecId)).isEqualTo(1L);

            IncidentStateRow stateAfterOpen = loadIncidentState(requestId);
            assertThat(stateAfterOpen.consecutiveFailures()).isEqualTo(2);
            assertThat(stateAfterOpen.consecutiveSuccesses()).isEqualTo(0);
            assertThat(stateAfterOpen.lastCheckedAt()).isEqualTo(t2);

            List<ConsumerRecord<String, String>> openedNotifRecords = pollRecordsByKey(
                    notificationsConsumer, Set.of(incidentId.toString()), 1, Duration.ofSeconds(20));
            assertThat(openedNotifRecords).hasSize(1);
            NotificationEvent openedNotif = objectMapper.readValue(
                    openedNotifRecords.getFirst().value(), NotificationEvent.class);
            assertThat(openedNotif.eventId())
                    .isEqualTo(IncidentNotificationOutboxEntry.deterministicId(
                            incidentId, IncidentStateMachine.NOTIFICATION_INCIDENT_OPENED));
            assertThat(openedNotif.incidentId()).isEqualTo(incidentId);
            assertThat(openedNotif.monitorRequestId()).isEqualTo(requestId);
            assertThat(openedNotif.userId()).isEqualTo(session.userId());
            assertThat(openedNotif.notificationType()).isEqualTo(IncidentStateMachine.NOTIFICATION_INCIDENT_OPENED);
            assertThat(openedNotif.occurredAt()).isEqualTo(t2);
            assertThat(openedNotif.failureCount()).isEqualTo(2);

            awaitCondition(
                    () -> countPublishedOutbox(incidentId, IncidentStateMachine.NOTIFICATION_INCIDENT_OPENED) == 1L,
                    "Expected INCIDENT_OPENED outbox row to be marked published_at != null"
            );

            assertThat(resultInsertedCount()).isGreaterThanOrEqualTo(baseInserted + 2.0);
            assertThat(resultDuplicatesCount()).isGreaterThanOrEqualTo(baseDuplicates + 1.0);
            assertThat(incidentTransitionCount("open")).isGreaterThanOrEqualTo(baseOpened + 1.0);
            assertThat(notificationPublishedCount("success")).isGreaterThanOrEqualTo(baseNotifSuccess + 1.0);

            // Step 2: Cross-batch duplicate execution_id (ON CONFLICT DO NOTHING) + out-of-order late success t0 < t2
            double duplicatesBeforeStep2 = resultDuplicatesCount();
            double outOfOrderBeforeStep2 = resultOutOfOrderCount();

            UUID s0ExecId = UUID.randomUUID();
            sendCheckResult(kafkaTemplate, failureResult(f2ExecId, requestId, 503, t2));
            sendCheckResult(kafkaTemplate, successResult(s0ExecId, requestId, 200, t0Late));

            awaitCondition(
                    () -> countResultsForRequest(requestId) == 3L
                            && resultDuplicatesCount() >= duplicatesBeforeStep2 + 1.0
                            && resultOutOfOrderCount() >= outOfOrderBeforeStep2 + 1.0,
                    "Expected out-of-order late success stored for auditability and cross-batch duplicate skipped"
            );

            // R-1: late success persisted in monitor_request_results, but open incident and counters unchanged
            assertThat(countResultsByExecutionId(s0ExecId)).isEqualTo(1L);
            assertThat(countResultsByExecutionId(f2ExecId)).isEqualTo(1L);
            IncidentRow afterLateArrival = loadSingleIncidentForRequest(requestId);
            assertThat(afterLateArrival.id()).isEqualTo(incidentId);
            assertThat(afterLateArrival.resolved()).isFalse();
            assertThat(afterLateArrival.failureCount()).isEqualTo(2);
            assertThat(afterLateArrival.resolvedAt()).isNull();

            IncidentStateRow stateAfterLateArrival = loadIncidentState(requestId);
            assertThat(stateAfterLateArrival.consecutiveFailures()).isEqualTo(2);
            assertThat(stateAfterLateArrival.consecutiveSuccesses()).isEqualTo(0);
            assertThat(stateAfterLateArrival.lastCheckedAt()).isEqualTo(t2);

            // Step 3: 3rd chronological failure t3 > t2 -> increments open incident failure_count to 3 (R-3)
            UUID f3ExecId = UUID.randomUUID();
            sendCheckResult(kafkaTemplate, failureResult(f3ExecId, requestId, 502, t3));

            awaitCondition(
                    () -> countResultsForRequest(requestId) == 4L
                            && loadSingleIncidentForRequest(requestId).failureCount() == 3,
                    "Expected 3rd failure at t3 to increment open incident failure_count to 3"
            );

            IncidentRow afterThirdFailure = loadSingleIncidentForRequest(requestId);
            assertThat(afterThirdFailure.resolved()).isFalse();
            assertThat(afterThirdFailure.resolvedAt()).isNull();

            // Step 4: 2 chronological recoveries (t4, t5) -> resolves incident at t5 and emits INCIDENT_RESOLVED
            UUID r1ExecId = UUID.randomUUID();
            UUID r2ExecId = UUID.randomUUID();
            sendCheckResult(kafkaTemplate, successResult(r1ExecId, requestId, 200, t4));
            sendCheckResult(kafkaTemplate, successResult(r2ExecId, requestId, 200, t5));

            awaitCondition(
                    () -> countResultsForRequest(requestId) == 6L
                            && loadSingleIncidentForRequest(requestId).resolved(),
                    "Expected 2 recoveries at t4 and t5 to resolve the incident"
            );

            IncidentRow resolvedRow = loadSingleIncidentForRequest(requestId);
            assertThat(resolvedRow.id()).isEqualTo(incidentId);
            assertThat(resolvedRow.resolved()).isTrue();
            assertThat(resolvedRow.failureCount()).isEqualTo(3);
            assertThat(resolvedRow.startedAt()).isEqualTo(t2);
            assertThat(resolvedRow.resolvedAt()).isEqualTo(t5);

            IncidentStateRow finalState = loadIncidentState(requestId);
            assertThat(finalState.consecutiveFailures()).isEqualTo(0);
            assertThat(finalState.consecutiveSuccesses()).isEqualTo(0);
            assertThat(finalState.lastCheckedAt()).isEqualTo(t5);

            List<ConsumerRecord<String, String>> resolvedNotifRecords = pollRecordsByKey(
                    notificationsConsumer, Set.of(incidentId.toString()), 1, Duration.ofSeconds(20));
            assertThat(resolvedNotifRecords).hasSize(1);
            NotificationEvent resolvedNotif = objectMapper.readValue(
                    resolvedNotifRecords.getFirst().value(), NotificationEvent.class);
            assertThat(resolvedNotif.eventId())
                    .isEqualTo(IncidentNotificationOutboxEntry.deterministicId(
                            incidentId, IncidentStateMachine.NOTIFICATION_INCIDENT_RESOLVED));
            assertThat(resolvedNotif.incidentId()).isEqualTo(incidentId);
            assertThat(resolvedNotif.monitorRequestId()).isEqualTo(requestId);
            assertThat(resolvedNotif.userId()).isEqualTo(session.userId());
            assertThat(resolvedNotif.notificationType()).isEqualTo(IncidentStateMachine.NOTIFICATION_INCIDENT_RESOLVED);
            assertThat(resolvedNotif.occurredAt()).isEqualTo(t5);
            assertThat(resolvedNotif.failureCount()).isEqualTo(3);

            awaitCondition(
                    () -> countPublishedOutbox(incidentId, IncidentStateMachine.NOTIFICATION_INCIDENT_RESOLVED) == 1L,
                    "Expected INCIDENT_RESOLVED outbox row to be marked published_at != null"
            );

            assertThat(resultInsertedCount()).isGreaterThanOrEqualTo(baseInserted + 6.0);
            assertThat(resultDuplicatesCount()).isGreaterThanOrEqualTo(baseDuplicates + 2.0);
            assertThat(resultOutOfOrderCount()).isGreaterThanOrEqualTo(baseOutOfOrder + 1.0);
            assertThat(incidentTransitionCount("resolve")).isGreaterThanOrEqualTo(baseResolved + 1.0);
            assertThat(notificationPublishedCount("success")).isGreaterThanOrEqualTo(baseNotifSuccess + 2.0);
        }
    }

    @Test
    void incidentAndResultRestEndpointsEnforceFilteringPaginationNoBodyAndOwnership() throws Exception {
        UserSession owner = registerVerifyAndLogin("result-it-owner-" + UUID.randomUUID() + "@example.com");
        UserSession otherUser = registerVerifyAndLogin("result-it-other-" + UUID.randomUUID() + "@example.com");

        UUID monitorId = createMonitor(
                owner.jwt(),
                "Incident REST Monitor " + UUID.randomUUID(),
                "https://api.example.com"
        );
        UUID reqResolved = createMonitorRequest(
                owner.jwt(), monitorId, "Resolved Check", "/resolved", 2, 2);
        UUID reqOpen = createMonitorRequest(
                owner.jwt(), monitorId, "Open Check", "/open", 1, 1);
        awaitOutboxPublished(reqResolved, 1L);
        awaitOutboxPublished(reqOpen, 1L);

        Instant base = Instant.now().minusSeconds(600).truncatedTo(ChronoUnit.SECONDS);
        Instant t1 = base.plusSeconds(60);
        Instant t2 = base.plusSeconds(120);
        Instant t3 = base.plusSeconds(180);
        Instant t4 = base.plusSeconds(240);
        Instant t5 = base.plusSeconds(300);

        KafkaTemplate<String, String> kafkaTemplate = resultKafkaClients.kafkaTemplate();
        sendCheckResult(kafkaTemplate, failureResult(UUID.randomUUID(), reqResolved, 500, t1));
        sendCheckResult(kafkaTemplate, failureResult(UUID.randomUUID(), reqResolved, 500, t2));
        sendCheckResult(kafkaTemplate, successResult(UUID.randomUUID(), reqResolved, 200, t3));
        sendCheckResult(kafkaTemplate, successResult(UUID.randomUUID(), reqResolved, 200, t4));
        sendCheckResult(kafkaTemplate, failureResult(UUID.randomUUID(), reqOpen, 504, t5));

        awaitCondition(
                () -> countResultsForRequest(reqResolved) == 4L
                        && countResultsForRequest(reqOpen) == 1L
                        && countIncidentsForRequest(reqResolved) == 1L
                        && countIncidentsForRequest(reqOpen) == 1L
                        && loadSingleIncidentForRequest(reqResolved).resolved()
                        && !loadSingleIncidentForRequest(reqOpen).resolved(),
                "Expected resolved and open incidents + all 5 results to be persisted"
        );

        UUID resolvedIncidentId = loadSingleIncidentForRequest(reqResolved).id();
        UUID openIncidentId = loadSingleIncidentForRequest(reqOpen).id();

        // 1. GET /api/v1/monitors/{monitorId}/incidents (all, filtered, paginated, ownership)
        HttpResponse<String> allIncidentsResp = send(
                "GET", "/api/v1/monitors/" + monitorId + "/incidents", null, owner.jwt());
        assertThat(allIncidentsResp.statusCode()).isEqualTo(200);
        JsonNode allIncidentsJson = objectMapper.readTree(allIncidentsResp.body());
        assertThat(allIncidentsJson.path("totalElements").asLong()).isEqualTo(2L);
        assertThat(allIncidentsJson.path("items").size()).isEqualTo(2);

        HttpResponse<String> openOnlyResp = send(
                "GET", "/api/v1/monitors/" + monitorId + "/incidents?resolved=false", null, owner.jwt());
        assertThat(openOnlyResp.statusCode()).isEqualTo(200);
        JsonNode openOnlyJson = objectMapper.readTree(openOnlyResp.body());
        assertThat(openOnlyJson.path("totalElements").asLong()).isEqualTo(1L);
        assertThat(openOnlyJson.path("items").get(0).path("id").asString()).isEqualTo(openIncidentId.toString());
        assertThat(openOnlyJson.path("items").get(0).path("isResolved").asBoolean()).isFalse();

        HttpResponse<String> resolvedOnlyResp = send(
                "GET", "/api/v1/monitors/" + monitorId + "/incidents?resolved=true", null, owner.jwt());
        assertThat(resolvedOnlyResp.statusCode()).isEqualTo(200);
        JsonNode resolvedOnlyJson = objectMapper.readTree(resolvedOnlyResp.body());
        assertThat(resolvedOnlyJson.path("totalElements").asLong()).isEqualTo(1L);
        assertThat(resolvedOnlyJson.path("items").get(0).path("id").asString()).isEqualTo(resolvedIncidentId.toString());
        assertThat(resolvedOnlyJson.path("items").get(0).path("isResolved").asBoolean()).isTrue();

        HttpResponse<String> requestFilteredResp = send(
                "GET", "/api/v1/monitors/" + monitorId + "/incidents?requestId=" + reqOpen, null, owner.jwt());
        assertThat(requestFilteredResp.statusCode()).isEqualTo(200);
        JsonNode requestFilteredJson = objectMapper.readTree(requestFilteredResp.body());
        assertThat(requestFilteredJson.path("totalElements").asLong()).isEqualTo(1L);
        assertThat(requestFilteredJson.path("items").get(0).path("id").asString()).isEqualTo(openIncidentId.toString());
        assertThat(requestFilteredJson.path("items").get(0).path("monitorRequestId").asString())
                .isEqualTo(reqOpen.toString());

        HttpResponse<String> emptyComboResp = send(
                "GET",
                "/api/v1/monitors/" + monitorId + "/incidents?requestId=" + reqResolved + "&resolved=false",
                null,
                owner.jwt());
        assertThat(emptyComboResp.statusCode()).isEqualTo(200);
        assertThat(objectMapper.readTree(emptyComboResp.body()).path("totalElements").asLong()).isZero();

        HttpResponse<String> unknownReqFilterResp = send(
                "GET", "/api/v1/monitors/" + monitorId + "/incidents?requestId=" + UUID.randomUUID(), null, owner.jwt());
        assertThat(unknownReqFilterResp.statusCode()).isEqualTo(404);

        HttpResponse<String> page0Incidents = send(
                "GET", "/api/v1/monitors/" + monitorId + "/incidents?page=0&size=1", null, owner.jwt());
        assertThat(page0Incidents.statusCode()).isEqualTo(200);
        JsonNode page0Json = objectMapper.readTree(page0Incidents.body());
        assertThat(page0Json.path("totalElements").asLong()).isEqualTo(2L);
        assertThat(page0Json.path("totalPages").asInt()).isEqualTo(2);
        assertThat(page0Json.path("hasNext").asBoolean()).isTrue();
        assertThat(page0Json.path("items").size()).isEqualTo(1);

        HttpResponse<String> page1Incidents = send(
                "GET", "/api/v1/monitors/" + monitorId + "/incidents?page=1&size=1", null, owner.jwt());
        assertThat(page1Incidents.statusCode()).isEqualTo(200);
        JsonNode page1Json = objectMapper.readTree(page1Incidents.body());
        assertThat(page1Json.path("hasNext").asBoolean()).isFalse();
        assertThat(page1Json.path("items").size()).isEqualTo(1);
        assertThat(page1Json.path("items").get(0).path("id").asString())
                .isNotEqualTo(page0Json.path("items").get(0).path("id").asString());

        HttpResponse<String> otherMonitorIncidents = send(
                "GET", "/api/v1/monitors/" + monitorId + "/incidents", null, otherUser.jwt());
        assertThat(otherMonitorIncidents.statusCode()).isEqualTo(404);

        HttpResponse<String> unauthMonitorIncidents = send(
                "GET", "/api/v1/monitors/" + monitorId + "/incidents", null, null);
        assertThat(unauthMonitorIncidents.statusCode()).isIn(401, 403);

        // 2. GET /api/v1/incidents/{incidentId}
        HttpResponse<String> getResolvedResp = send(
                "GET", "/api/v1/incidents/" + resolvedIncidentId, null, owner.jwt());
        assertThat(getResolvedResp.statusCode()).isEqualTo(200);
        JsonNode getResolvedJson = objectMapper.readTree(getResolvedResp.body());
        assertThat(getResolvedJson.path("id").asString()).isEqualTo(resolvedIncidentId.toString());
        assertThat(getResolvedJson.path("monitorRequestId").asString()).isEqualTo(reqResolved.toString());
        assertThat(getResolvedJson.path("isResolved").asBoolean()).isTrue();
        assertThat(getResolvedJson.path("failureCount").asInt()).isEqualTo(2);
        assertThat(Instant.parse(getResolvedJson.path("startedAt").asString())).isEqualTo(t2);
        assertThat(Instant.parse(getResolvedJson.path("resolvedAt").asString())).isEqualTo(t4);

        HttpResponse<String> getIncidentOtherUser = send(
                "GET", "/api/v1/incidents/" + openIncidentId, null, otherUser.jwt());
        assertThat(getIncidentOtherUser.statusCode()).isEqualTo(404);

        HttpResponse<String> getIncidentUnauth = send(
                "GET", "/api/v1/incidents/" + openIncidentId, null, null);
        assertThat(getIncidentUnauth.statusCode()).isIn(401, 403);

        // 3. GET /api/v1/monitors/{monitorId}/requests/{requestId}/results
        String fromParam = URLEncoder.encode(t2.toString(), StandardCharsets.UTF_8);
        String toParam = URLEncoder.encode(t3.toString(), StandardCharsets.UTF_8);
        HttpResponse<String> windowResultsResp = send(
                "GET",
                "/api/v1/monitors/" + monitorId + "/requests/" + reqResolved + "/results?from=" + fromParam + "&to=" + toParam,
                null,
                owner.jwt()
        );
        assertThat(windowResultsResp.statusCode()).isEqualTo(200);
        JsonNode windowJson = objectMapper.readTree(windowResultsResp.body());
        assertThat(windowJson.path("totalElements").asLong()).isEqualTo(2L);
        assertThat(windowJson.path("items").size()).isEqualTo(2);
        assertThat(Instant.parse(windowJson.path("items").get(0).path("checkedAt").asString())).isEqualTo(t3);
        assertThat(Instant.parse(windowJson.path("items").get(1).path("checkedAt").asString())).isEqualTo(t2);

        // R-6: Verify response body snippets are never exposed
        for (JsonNode item : windowJson.path("items")) {
            assertThat(item.has("responseBody")).isFalse();
            assertThat(item.has("response_body")).isFalse();
            assertThat(item.has("body")).isFalse();
            assertThat(item.has("responseSnippet")).isFalse();
            assertThat(item.has("executionId")).isTrue();
            assertThat(item.has("isSuccess")).isTrue();
        }

        // Paginated results check
        HttpResponse<String> pagedResultsResp = send(
                "GET",
                "/api/v1/monitors/" + monitorId + "/requests/" + reqResolved + "/results?page=0&size=2",
                null,
                owner.jwt()
        );
        assertThat(pagedResultsResp.statusCode()).isEqualTo(200);
        JsonNode pagedResultsJson = objectMapper.readTree(pagedResultsResp.body());
        assertThat(pagedResultsJson.path("totalElements").asLong()).isEqualTo(4L);
        assertThat(pagedResultsJson.path("totalPages").asInt()).isEqualTo(2);
        assertThat(pagedResultsJson.path("hasNext").asBoolean()).isTrue();
        assertThat(pagedResultsJson.path("items").size()).isEqualTo(2);

        // Invalid from > to -> 400 Bad Request
        HttpResponse<String> invalidWindowResp = send(
                "GET",
                "/api/v1/monitors/" + monitorId + "/requests/" + reqResolved + "/results?from=" + toParam + "&to=" + fromParam,
                null,
                owner.jwt()
        );
        assertThat(invalidWindowResp.statusCode()).isEqualTo(400);

        // Other user JWT -> 404
        HttpResponse<String> otherUserResultsResp = send(
                "GET",
                "/api/v1/monitors/" + monitorId + "/requests/" + reqResolved + "/results",
                null,
                otherUser.jwt()
        );
        assertThat(otherUserResultsResp.statusCode()).isEqualTo(404);

        // Unauthenticated -> 401/403
        HttpResponse<String> unauthResultsResp = send(
                "GET",
                "/api/v1/monitors/" + monitorId + "/requests/" + reqResolved + "/results",
                null,
                null
        );
        assertThat(unauthResultsResp.statusCode()).isIn(401, 403);
    }

    @Test
    void malformedPayloadRoutesToChecksResultsDlqWithoutBlockingValidEvent() throws Exception {
        assertThat(resultLifecycle.isRunning()).isTrue();

        try (KafkaConsumer<String, String> dlqConsumer =
                     createTopicConsumerAtEnd(KafkaTopics.CHECKS_RESULTS_DLQ, KafkaTopics.CHECKS_RESULTS_DLQ_PARTITIONS)) {
            UserSession session = registerVerifyAndLogin("result-it-dlq-" + UUID.randomUUID() + "@example.com");
            UUID monitorId = createMonitor(
                    session.jwt(),
                    "Result DLQ Monitor " + UUID.randomUUID(),
                    "https://api.example.com"
            );
            UUID validReqId = createMonitorRequest(
                    session.jwt(), monitorId, "Healthy Sibling", "/healthy", 3, 2);
            awaitOutboxPublished(validReqId, 1L);

            double baselineDlq = resultDlqCount();
            double baselineInserted = resultInsertedCount();

            KafkaTemplate<String, String> kafkaTemplate = resultKafkaClients.kafkaTemplate();
            String malformedPayload = "{malformed-check-result-json";
            kafkaTemplate.send(KafkaTopics.CHECKS_RESULTS, validReqId.toString(), malformedPayload)
                    .get(10, TimeUnit.SECONDS);

            UUID validExecId = UUID.randomUUID();
            Instant checkedAt = Instant.now().minusSeconds(10).truncatedTo(ChronoUnit.SECONDS);
            sendCheckResult(kafkaTemplate, successResult(validExecId, validReqId, 200, checkedAt));

            List<ConsumerRecord<String, String>> dlqRecords = pollRecordsByKey(
                    dlqConsumer, Set.of(validReqId.toString()), 1, Duration.ofSeconds(20));
            assertThat(dlqRecords).hasSize(1);

            ConsumerRecord<String, String> dlqRecord = dlqRecords.getFirst();
            assertThat(dlqRecord.value()).isEqualTo(malformedPayload);
            assertThat(headerValue(dlqRecord, CheckResultConsumer.HEADER_DLQ_REASON)).isEqualTo("malformed_json");
            assertThat(headerValue(dlqRecord, CheckResultConsumer.HEADER_ORIGINAL_TOPIC))
                    .isEqualTo(KafkaTopics.CHECKS_RESULTS);
            assertThat(headerValue(dlqRecord, CheckResultConsumer.HEADER_ORIGINAL_PARTITION))
                    .isNotBlank()
                    .matches("\\d+");
            assertThat(headerValue(dlqRecord, CheckResultConsumer.HEADER_ORIGINAL_OFFSET))
                    .isNotBlank()
                    .matches("\\d+");

            awaitCondition(
                    () -> countResultsByExecutionId(validExecId) == 1L,
                    "Expected valid CheckResultEvent to persist despite malformed message in checks.results"
            );

            assertThat(resultDlqCount()).isGreaterThanOrEqualTo(baselineDlq + 1.0);
            assertThat(resultInsertedCount()).isGreaterThanOrEqualTo(baselineInserted + 1.0);
        }
    }

    @Test
    void retentionJobPrunesAgedResultsInSmallBatchesAndKeepsRecentRows() throws Exception {
        UserSession session = registerVerifyAndLogin("result-it-retention-" + UUID.randomUUID() + "@example.com");
        UUID monitorId = createMonitor(
                session.jwt(),
                "Retention Monitor " + UUID.randomUUID(),
                "https://api.example.com"
        );
        UUID requestId = createMonitorRequest(
                session.jwt(), monitorId, "Retention Check", "/retention", 3, 2);
        awaitOutboxPublished(requestId, 1L);

        Instant now = Instant.now().truncatedTo(ChronoUnit.SECONDS);
        Instant agedBase = now.minus(Duration.ofDays(20));
        Instant recentBase = now.minus(Duration.ofDays(1));
        Instant cutoff = now.minus(Duration.ofDays(14));

        for (int i = 0; i < 5; i++) {
            insertRawResultRow(UUID.randomUUID(), requestId, true, 200, 25L, agedBase.plusSeconds(i));
        }
        List<UUID> recentExecutionIds = new ArrayList<>();
        for (int i = 0; i < 2; i++) {
            UUID execId = UUID.randomUUID();
            recentExecutionIds.add(execId);
            insertRawResultRow(execId, requestId, true, 200, 30L, recentBase.plusSeconds(i));
        }

        assertThat(countResultsForRequest(requestId)).isEqualTo(7L);

        double baselineRetentionDeleted = retentionDeletedCount();
        long deleted = resultRetentionJob.pruneResultsOlderThan(cutoff, 2);

        assertThat(deleted).isGreaterThanOrEqualTo(5L);
        assertThat(countAgedResultsForRequest(requestId, cutoff)).isZero();
        assertThat(countResultsForRequest(requestId)).isEqualTo(2L);
        for (UUID recentExecId : recentExecutionIds) {
            assertThat(countResultsByExecutionId(recentExecId)).isEqualTo(1L);
        }
        assertThat(retentionDeletedCount()).isGreaterThanOrEqualTo(baselineRetentionDeleted + deleted);
    }

    @Test
    void actuatorPrometheusExposesPhase5ResultAndIncidentMetrics() throws Exception {
        String metricsJwt = jwtTokenProvider.generateToken(UUID.randomUUID(), "result-metrics@example.com");
        HttpResponse<String> promResp = send("GET", "/actuator/prometheus", null, metricsJwt);
        assertThat(promResp.statusCode()).isEqualTo(200);
        assertThat(promResp.body())
                .contains("monitor_urls_result_inserted_total")
                .contains("monitor_urls_result_duplicates_total")
                .contains("monitor_urls_result_out_of_order_skipped_total")
                .contains("monitor_urls_incident_transitions_total")
                .contains("monitor_urls_result_retention_deleted_total")
                .contains("monitor_urls_result_dlq_total")
                .contains("monitor_urls_result_notifications_total")
                .contains("monitor_urls_result_processing_latency_seconds")
                .contains("monitor_urls_result_backlog");
    }

    @Test
    void sweepsStrandedOutboxRowPrunesAgedOutboxRowsAndSanitizesNulBytesAgainstPostgres() throws Exception {
        assertThat(resultLifecycle.isRunning()).isTrue();

        try (KafkaConsumer<String, String> notificationsConsumer =
                     createTopicConsumerAtEnd(KafkaTopics.NOTIFICATIONS, KafkaTopics.NOTIFICATIONS_PARTITIONS)) {
            UserSession session = registerVerifyAndLogin("result-it-sweeper-" + UUID.randomUUID() + "@example.com");
            UUID monitorId = createMonitor(
                    session.jwt(),
                    "Sweeper And NUL Monitor " + UUID.randomUUID(),
                    "https://api.example.com"
            );
            UUID requestId = createMonitorRequest(
                    session.jwt(), monitorId, "Sweeper Check", "/sweeper", 3, 2);
            awaitOutboxPublished(requestId, 1L);

            // 1. NUL-byte persistence: CheckResultEvent containing \u0000 in errorType and errorMessage
            //    must persist cleanly into PostgreSQL with NUL bytes stripped instead of hitting SQLState 22021.
            UUID nulExecId = UUID.randomUUID();
            Instant checkedAt = Instant.now().minusSeconds(120).truncatedTo(ChronoUnit.SECONDS);
            CheckResultEvent nulEvent = new CheckResultEvent(
                    nulExecId,
                    requestId,
                    false,
                    502,
                    88L,
                    "ERR\u0000_BAD_GATEWAY",
                    "Upstream returned \u0000 nul byte\u0000 payload",
                    checkedAt,
                    checkedAt.plusMillis(88)
            );
            sendCheckResult(resultKafkaClients.kafkaTemplate(), nulEvent);

            awaitCondition(
                    () -> countResultsByExecutionId(nulExecId) == 1L,
                    "Expected CheckResultEvent with NUL bytes to be sanitized and persisted"
            );
            Map<String, Object> storedRow = jdbcTemplate.queryForMap(
                    "SELECT error_type, error_message FROM monitor_request_results WHERE execution_id = ?",
                    nulExecId
            );
            assertThat(storedRow.get("error_type")).isEqualTo("ERR_BAD_GATEWAY");
            assertThat(storedRow.get("error_message")).isEqualTo("Upstream returned  nul byte payload");

            // 2. Stranded incident_notification_outbox recovery via live NotificationEventProducer.sweepUnpublishedNotifications()
            UUID strandedIncidentId = UUID.randomUUID();
            Instant incidentStarted = Instant.now().minusSeconds(90).truncatedTo(ChronoUnit.SECONDS);
            jdbcTemplate.update(
                    """
                    INSERT INTO incidents (id, monitor_request_id, started_at, resolved_at, is_resolved, failure_count)
                    VALUES (?, ?, ?, NULL, FALSE, 3)
                    """,
                    strandedIncidentId,
                    requestId,
                    OffsetDateTime.ofInstant(incidentStarted, ZoneOffset.UTC)
            );
            UUID strandedOutboxId = IncidentNotificationOutboxEntry.deterministicId(
                    strandedIncidentId, IncidentStateMachine.NOTIFICATION_INCIDENT_OPENED);
            jdbcTemplate.update(
                    """
                    INSERT INTO incident_notification_outbox (
                        id, incident_id, monitor_request_id, user_id,
                        notification_type, occurred_at, failure_count, next_attempt_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, now() - interval '1 second')
                    """,
                    strandedOutboxId,
                    strandedIncidentId,
                    requestId,
                    session.userId(),
                    IncidentStateMachine.NOTIFICATION_INCIDENT_OPENED,
                    OffsetDateTime.ofInstant(incidentStarted, ZoneOffset.UTC),
                    3
            );

            int swept = notificationEventProducer.sweepUnpublishedNotifications();
            assertThat(swept).isGreaterThanOrEqualTo(1);

            List<ConsumerRecord<String, String>> notifRecords = pollRecordsByKey(
                    notificationsConsumer, Set.of(strandedIncidentId.toString()), 1, Duration.ofSeconds(20));
            assertThat(notifRecords).hasSize(1);
            NotificationEvent notif = objectMapper.readValue(
                    notifRecords.getFirst().value(), NotificationEvent.class);
            assertThat(notif.eventId()).isEqualTo(strandedOutboxId);
            assertThat(notif.incidentId()).isEqualTo(strandedIncidentId);
            assertThat(countPublishedOutbox(strandedIncidentId, IncidentStateMachine.NOTIFICATION_INCIDENT_OPENED))
                    .isEqualTo(1L);

            // 3. Live ResultRetentionJob.pruneOutboxOlderThan(...) deletes aged published rows and retains recent ones
            UUID agedIncidentId = UUID.randomUUID();
            jdbcTemplate.update(
                    """
                    INSERT INTO incidents (id, monitor_request_id, started_at, resolved_at, is_resolved, failure_count)
                    VALUES (?, ?, ?, ?, TRUE, 3)
                    """,
                    agedIncidentId,
                    requestId,
                    OffsetDateTime.ofInstant(incidentStarted.minus(Duration.ofDays(12)), ZoneOffset.UTC),
                    OffsetDateTime.ofInstant(incidentStarted.minus(Duration.ofDays(11)), ZoneOffset.UTC)
            );
            Instant agedPublishedAt = Instant.now().minus(Duration.ofDays(10)).truncatedTo(ChronoUnit.SECONDS);
            UUID agedOutbox1 = UUID.randomUUID();
            UUID agedOutbox2 = UUID.randomUUID();
            UUID agedOutbox3 = UUID.randomUUID();
            for (UUID outboxId : List.of(agedOutbox1, agedOutbox2, agedOutbox3)) {
                jdbcTemplate.update(
                        """
                        INSERT INTO incident_notification_outbox (
                            id, incident_id, monitor_request_id, user_id,
                            notification_type, occurred_at, failure_count, published_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        outboxId,
                        agedIncidentId,
                        requestId,
                        session.userId(),
                        IncidentStateMachine.NOTIFICATION_INCIDENT_RESOLVED,
                        OffsetDateTime.ofInstant(agedPublishedAt, ZoneOffset.UTC),
                        3,
                        OffsetDateTime.ofInstant(agedPublishedAt, ZoneOffset.UTC)
                );
            }

            Instant outboxCutoff = Instant.now().minus(Duration.ofDays(7));
            long deletedOutbox = resultRetentionJob.pruneOutboxOlderThan(outboxCutoff, 2);
            assertThat(deletedOutbox).isGreaterThanOrEqualTo(3L);
            Long remainingAged = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM incident_notification_outbox WHERE id IN (?, ?, ?)",
                    Long.class,
                    agedOutbox1,
                    agedOutbox2,
                    agedOutbox3
            );
            assertThat(remainingAged).isZero();
            assertThat(countPublishedOutbox(strandedIncidentId, IncidentStateMachine.NOTIFICATION_INCIDENT_OPENED))
                    .isEqualTo(1L);
        }
    }

    private void insertRawResultRow(
            UUID executionId,
            UUID monitorRequestId,
            boolean isSuccess,
            int statusCode,
            long responseTimeMs,
            Instant checkedAt) {
        jdbcTemplate.update(
                """
                INSERT INTO monitor_request_results (
                    id, execution_id, monitor_request_id, is_success,
                    http_status_code, response_time_ms, checked_at, completed_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                UUID.randomUUID(),
                executionId,
                monitorRequestId,
                isSuccess,
                statusCode,
                responseTimeMs,
                OffsetDateTime.ofInstant(checkedAt, ZoneOffset.UTC),
                OffsetDateTime.ofInstant(checkedAt.plusMillis(responseTimeMs), ZoneOffset.UTC)
        );
    }

    private void sendCheckResult(KafkaTemplate<String, String> kafkaTemplate, CheckResultEvent event) throws Exception {
        kafkaTemplate.send(
                KafkaTopics.CHECKS_RESULTS,
                event.monitorRequestId().toString(),
                objectMapper.writeValueAsString(event)
        ).get(10, TimeUnit.SECONDS);
    }

    private static CheckResultEvent failureResult(
            UUID executionId, UUID requestId, int statusCode, Instant checkedAt) {
        return new CheckResultEvent(
                executionId,
                requestId,
                false,
                statusCode,
                120L,
                "HTTP_STATUS_MISMATCH",
                "Expected 200 but received " + statusCode,
                checkedAt,
                checkedAt.plusMillis(120)
        );
    }

    private static CheckResultEvent successResult(
            UUID executionId, UUID requestId, int statusCode, Instant checkedAt) {
        return new CheckResultEvent(
                executionId,
                requestId,
                true,
                statusCode,
                35L,
                null,
                null,
                checkedAt,
                checkedAt.plusMillis(35)
        );
    }

    private long countResultsForRequest(UUID requestId) {
        Long count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM monitor_request_results WHERE monitor_request_id = ?",
                Long.class,
                requestId
        );
        return count != null ? count : 0L;
    }

    private long countAgedResultsForRequest(UUID requestId, Instant cutoff) {
        Long count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM monitor_request_results WHERE monitor_request_id = ? AND checked_at < ?",
                Long.class,
                requestId,
                OffsetDateTime.ofInstant(cutoff, ZoneOffset.UTC)
        );
        return count != null ? count : 0L;
    }

    private long countResultsByExecutionId(UUID executionId) {
        Long count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM monitor_request_results WHERE execution_id = ?",
                Long.class,
                executionId
        );
        return count != null ? count : 0L;
    }

    private long countIncidentsForRequest(UUID requestId) {
        Long count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM incidents WHERE monitor_request_id = ?",
                Long.class,
                requestId
        );
        return count != null ? count : 0L;
    }

    private IncidentRow loadSingleIncidentForRequest(UUID requestId) {
        List<IncidentRow> rows = jdbcTemplate.query(
                """
                SELECT id, started_at, resolved_at, is_resolved, failure_count
                FROM incidents
                WHERE monitor_request_id = ?
                """,
                (rs, rowNum) -> {
                    Timestamp startedTs = rs.getTimestamp("started_at");
                    Timestamp resolvedTs = rs.getTimestamp("resolved_at");
                    return new IncidentRow(
                            rs.getObject("id", UUID.class),
                            startedTs != null ? startedTs.toInstant() : null,
                            resolvedTs != null ? resolvedTs.toInstant() : null,
                            rs.getBoolean("is_resolved"),
                            rs.getInt("failure_count")
                    );
                },
                requestId
        );
        assertThat(rows).hasSize(1);
        return rows.getFirst();
    }

    private IncidentStateRow loadIncidentState(UUID requestId) {
        List<IncidentStateRow> rows = jdbcTemplate.query(
                """
                SELECT consecutive_failures, consecutive_successes, last_checked_at
                FROM monitor_request_incident_state
                WHERE monitor_request_id = ?
                """,
                (rs, rowNum) -> {
                    Timestamp lastCheckedTs = rs.getTimestamp("last_checked_at");
                    return new IncidentStateRow(
                            rs.getInt("consecutive_failures"),
                            rs.getInt("consecutive_successes"),
                            lastCheckedTs != null ? lastCheckedTs.toInstant() : null
                    );
                },
                requestId
        );
        assertThat(rows).hasSize(1);
        return rows.getFirst();
    }

    private long countPublishedOutbox(UUID incidentId, String notificationType) {
        Long count = jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM incident_notification_outbox
                WHERE incident_id = ?
                  AND notification_type = ?
                  AND published_at IS NOT NULL
                """,
                Long.class,
                incidentId,
                notificationType
        );
        return count != null ? count : 0L;
    }

    private double resultInsertedCount() {
        Counter counter = meterRegistry.find("monitor.urls.result.inserted").counter();
        return counter != null ? counter.count() : 0.0;
    }

    private double resultDuplicatesCount() {
        Counter counter = meterRegistry.find("monitor.urls.result.duplicates").counter();
        return counter != null ? counter.count() : 0.0;
    }

    private double resultOutOfOrderCount() {
        Counter counter = meterRegistry.find("monitor.urls.result.out_of_order_skipped").counter();
        return counter != null ? counter.count() : 0.0;
    }

    private double retentionDeletedCount() {
        Counter counter = meterRegistry.find("monitor.urls.result.retention.deleted").counter();
        return counter != null ? counter.count() : 0.0;
    }

    private double resultDlqCount() {
        Counter counter = meterRegistry.find("monitor.urls.result.dlq").counter();
        return counter != null ? counter.count() : 0.0;
    }

    private double incidentTransitionCount(String transition) {
        Counter counter = meterRegistry.find("monitor.urls.incident.transitions")
                .tag("transition", transition)
                .counter();
        return counter != null ? counter.count() : 0.0;
    }

    private double notificationPublishedCount(String outcome) {
        Counter counter = meterRegistry.find("monitor.urls.result.notifications")
                .tag("outcome", outcome)
                .counter();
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

    private UUID createMonitorRequest(
            String jwt,
            UUID monitorId,
            String name,
            String path,
            int failureThreshold,
            int recoveryThreshold) throws Exception {
        Map<String, Object> body = new HashMap<>();
        body.put("name", name);
        body.put("path", path);
        body.put("requestMethod", "GET");
        body.put("intervalSeconds", 3600);
        body.put("timeoutMs", 4000);
        body.put("expectedStatusCode", 200);
        body.put("failureThreshold", failureThreshold);
        body.put("recoveryThreshold", recoveryThreshold);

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
        return new UserSession(userId, jwt);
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

    private KafkaConsumer<String, String> createTopicConsumerAtEnd(String topic, int expectedPartitions) {
        String bootstrapServers = environment.getProperty("spring.kafka.bootstrap-servers", "localhost:9092");
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "result-incident-it-" + UUID.randomUUID());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        List<PartitionInfo> partitions = consumer.partitionsFor(topic, Duration.ofSeconds(10));
        assertThat(partitions).hasSize(expectedPartitions);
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

    private List<ConsumerRecord<String, String>> pollRecordsByKey(
            KafkaConsumer<String, String> consumer,
            Set<String> targetKeys,
            int expectedCount,
            Duration timeout) {
        List<ConsumerRecord<String, String>> matched = new ArrayList<>();
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline && matched.size() < expectedCount) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(250));
            for (ConsumerRecord<String, String> record : records) {
                if (record.key() != null && targetKeys.contains(record.key())) {
                    matched.add(record);
                }
            }
        }
        return matched;
    }

    private static String headerValue(ConsumerRecord<String, String> record, String headerName) {
        Header header = record.headers().lastHeader(headerName);
        return header == null || header.value() == null
                ? null
                : new String(header.value(), StandardCharsets.UTF_8);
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

    private record UserSession(UUID userId, String jwt) {
    }

    private record IncidentRow(
            UUID id,
            Instant startedAt,
            Instant resolvedAt,
            boolean resolved,
            int failureCount) {
    }

    private record IncidentStateRow(
            int consecutiveFailures,
            int consecutiveSuccesses,
            Instant lastCheckedAt) {
    }

    private record SnapshotData(
            List<MonitorRequestScheduleSnapshot> snapshots,
            Map<UUID, Instant> checkpoints) {
    }
}
