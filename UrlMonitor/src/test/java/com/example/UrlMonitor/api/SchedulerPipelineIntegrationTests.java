package com.example.UrlMonitor.api;

import com.example.UrlMonitor.auth.JwtTokenProvider;
import com.example.UrlMonitor.messaging.CheckDueEvent;
import com.example.UrlMonitor.messaging.KafkaTopics;
import com.example.UrlMonitor.messaging.MonitorConfigEvent;
import com.example.UrlMonitor.messaging.MonitorConfigEventType;
import com.example.UrlMonitor.monitor.MonitorRequestRepository;
import com.example.UrlMonitor.monitor.MonitorRequestScheduleSnapshot;
import com.example.UrlMonitor.scheduler.ScheduleCalculator;
import com.example.UrlMonitor.scheduler.SchedulerCheckpointRepository;
import com.example.UrlMonitor.scheduler.SchedulerCoordinator;
import com.example.UrlMonitor.scheduler.SchedulerStartupRecovery;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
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
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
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
class SchedulerPipelineIntegrationTests {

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
    private SchedulerStartupRecovery schedulerStartupRecovery;

    @Autowired
    private MeterRegistry meterRegistry;

    private final HttpClient httpClient = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(10))
            .build();

    private final List<UUID> trackedUserIds = new ArrayList<>();
    private final List<UUID> trackedRequestIds = new ArrayList<>();

    @AfterEach
    void tearDownTrackedTestData() {
        if (trackedRequestIds.isEmpty() && trackedUserIds.isEmpty()) {
            return;
        }
        for (UUID reqId : new ArrayList<>(trackedRequestIds)) {
            jdbcTemplate.update("DELETE FROM outbox_events WHERE aggregate_id = ?", reqId);
        }
        for (UUID uid : new ArrayList<>(trackedUserIds)) {
            cleanupTestData(uid, List.of());
        }
        trackedRequestIds.clear();
        trackedUserIds.clear();
        resyncCoordinatorToCurrentTime();
    }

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
    void apiOutboxConfigEventConsumerAndPauseResumeDeleteLifecycle() throws Exception {
        UUID userId = null;
        List<UUID> createdRequestIds = new ArrayList<>();

        try (KafkaConsumer<String, String> configConsumer =
                     createTopicConsumerAtEnd(KafkaTopics.MONITOR_CONFIG_EVENTS, KafkaTopics.MONITOR_CONFIG_EVENTS_PARTITIONS)) {
            assertThat(schedulerStartupRecovery.isRunning()).isTrue();

            UserSession session = registerVerifyAndLogin("sched-it-lifecycle-" + UUID.randomUUID() + "@example.com");
            userId = session.userId();

            UUID monitorId = createMonitor(session.jwt(), "Scheduler Lifecycle Monitor", "https://api.example.com");

            double baselineApplied = configEventAppliedCount();
            long baselineWheelEntries = currentWheelEntries();

            // 1. Create request -> Outbox -> monitor.config-events -> ConfigEventConsumer -> TimingWheel (+1)
            CreatedMonitorRequest created = createRequest(
                    session.jwt(), monitorId, "Health Check", "/health", 60, 4000);
            UUID requestId = created.id();
            createdRequestIds.add(requestId);

            awaitOutboxPublished(requestId, 1L);
            MonitorConfigEvent createdEvent = awaitKafkaConfigEvent(
                    configConsumer, requestId, 1L, MonitorConfigEventType.REQUEST_CREATED);
            assertThat(createdEvent.effectiveActive()).isTrue();

            awaitCondition(
                    () -> configEventAppliedCount() >= baselineApplied + 1.0
                            && currentWheelEntries() == baselineWheelEntries + 1L,
                    "ConfigEventConsumer should schedule newly created request in TimingWheel"
            );

            // 2. Pause parent monitor -> REQUEST_PAUSED -> ConfigEventConsumer removes from TimingWheel (-1)
            double afterCreateApplied = configEventAppliedCount();
            HttpResponse<String> pauseResp = send(
                    "PUT",
                    "/api/v1/monitors/" + monitorId,
                    Map.of("isActive", false),
                    session.jwt()
            );
            assertThat(pauseResp.statusCode()).isEqualTo(200);

            awaitOutboxPublished(requestId, 2L);
            MonitorConfigEvent pausedEvent = awaitKafkaConfigEvent(
                    configConsumer, requestId, 2L, MonitorConfigEventType.REQUEST_PAUSED);
            assertThat(pausedEvent.effectiveActive()).isFalse();

            awaitCondition(
                    () -> configEventAppliedCount() >= afterCreateApplied + 1.0
                            && currentWheelEntries() == baselineWheelEntries,
                    "ConfigEventConsumer should remove paused request from TimingWheel"
            );

            // 3. Resume parent monitor -> REQUEST_ACTIVATED -> ConfigEventConsumer re-adds to TimingWheel (+1)
            double afterPauseApplied = configEventAppliedCount();
            HttpResponse<String> resumeResp = send(
                    "PUT",
                    "/api/v1/monitors/" + monitorId,
                    Map.of("isActive", true),
                    session.jwt()
            );
            assertThat(resumeResp.statusCode()).isEqualTo(200);

            awaitOutboxPublished(requestId, 3L);
            MonitorConfigEvent resumedEvent = awaitKafkaConfigEvent(
                    configConsumer, requestId, 3L, MonitorConfigEventType.REQUEST_ACTIVATED);
            assertThat(resumedEvent.effectiveActive()).isTrue();

            awaitCondition(
                    () -> configEventAppliedCount() >= afterPauseApplied + 1.0
                            && currentWheelEntries() == baselineWheelEntries + 1L,
                    "ConfigEventConsumer should re-schedule resumed request in TimingWheel"
            );

            // 4. Delete parent monitor -> REQUEST_DELETED -> ConfigEventConsumer removes cleanly (-1)
            double afterResumeApplied = configEventAppliedCount();
            HttpResponse<String> deleteResp = send(
                    "DELETE",
                    "/api/v1/monitors/" + monitorId,
                    null,
                    session.jwt()
            );
            assertThat(deleteResp.statusCode()).isEqualTo(204);

            awaitOutboxPublished(requestId, 4L);
            MonitorConfigEvent deletedEvent = awaitKafkaConfigEvent(
                    configConsumer, requestId, 4L, MonitorConfigEventType.REQUEST_DELETED);
            assertThat(deletedEvent.effectiveActive()).isFalse();

            awaitCondition(
                    () -> configEventAppliedCount() >= afterResumeApplied + 1.0
                            && currentWheelEntries() == baselineWheelEntries,
                    "ConfigEventConsumer should remove deleted request from TimingWheel"
            );
        } finally {
            cleanupTestData(userId, createdRequestIds);
        }
    }

    @Test
    void dueCheckDispatchPublishesToChecksDueKafkaAndPersistsCheckpointInPostgres() throws Exception {
        UUID userId = null;
        List<UUID> createdRequestIds = new ArrayList<>();

        try (KafkaConsumer<String, String> dueConsumer =
                     createTopicConsumerAtEnd(KafkaTopics.CHECKS_DUE, KafkaTopics.CHECKS_DUE_PARTITIONS)) {
            UserSession session = registerVerifyAndLogin("sched-it-dispatch-" + UUID.randomUUID() + "@example.com");
            userId = session.userId();

            UUID monitorId = createMonitor(session.jwt(), "Dispatch Monitor", "https://api.example.com");
            double baselineApplied = configEventAppliedCount();

            CreatedMonitorRequest created = createRequest(
                    session.jwt(), monitorId, "Due Dispatch Check", "/status", 60, 4500);
            UUID requestId = created.id();
            createdRequestIds.add(requestId);

            awaitOutboxPublished(requestId, 1L);
            awaitCondition(
                    () -> configEventAppliedCount() >= baselineApplied + 1.0,
                    "ConfigEventConsumer did not apply REQUEST_CREATED in time"
            );

            Instant expectedScheduledAt = created.scheduleAnchorAt().plusSeconds(60);
            Instant tickInstant = Instant.ofEpochSecond(
                    ScheduleCalculator.wheelTargetEpochSecond(expectedScheduledAt));
            schedulerCoordinator.tick(tickInstant);

            List<ConsumerRecord<String, String>> records =
                    pollCheckDueRecords(dueConsumer, Set.of(requestId), 1, Duration.ofSeconds(12));
            assertThat(records).hasSize(1);

            ConsumerRecord<String, String> record = records.getFirst();
            assertThat(record.key()).isEqualTo(requestId.toString());

            CheckDueEvent dueEvent = objectMapper.readValue(record.value(), CheckDueEvent.class);
            assertThat(dueEvent.executionId())
                    .isEqualTo(ScheduleCalculator.executionId(requestId, expectedScheduledAt));
            assertThat(dueEvent.monitorRequestId()).isEqualTo(requestId);
            assertThat(dueEvent.scheduledAt()).isEqualTo(expectedScheduledAt);
            assertThat(dueEvent.timeoutMs()).isEqualTo(4500);
            assertThat(dueEvent.configVersion()).isEqualTo(1L);

            awaitCondition(
                    () -> expectedScheduledAt.equals(findCheckpointTimestamp(requestId)),
                    "scheduler_checkpoints should persist last_dispatched_scheduled_at=" + expectedScheduledAt
            );
        } finally {
            cleanupTestData(userId, createdRequestIds);
            resyncCoordinatorToCurrentTime();
        }
    }

    @Test
    void startupRecoveryEnforcesBounded30sCatchupCheckpointDeduplicationAndDowntimeSkip() throws Exception {
        UUID userId = null;
        List<UUID> createdRequestIds = new ArrayList<>();

        try (KafkaConsumer<String, String> dueConsumer =
                     createTopicConsumerAtEnd(KafkaTopics.CHECKS_DUE, KafkaTopics.CHECKS_DUE_PARTITIONS)) {
            UserSession session = registerVerifyAndLogin("sched-it-recovery-" + UUID.randomUUID() + "@example.com");
            userId = session.userId();

            UUID monitorId = createMonitor(session.jwt(), "Recovery Monitor", "https://api.example.com");
            double baselineApplied = configEventAppliedCount();

            CreatedMonitorRequest req1 = createRequest(
                    session.jwt(), monitorId, "Catchup Eligible", "/catchup", 60, 3500);
            CreatedMonitorRequest req2 = createRequest(
                    session.jwt(), monitorId, "Outside Window", "/skip", 120, 3500);
            CreatedMonitorRequest req3 = createRequest(
                    session.jwt(), monitorId, "Already Checkpointed", "/dedup", 60, 3500);
            createdRequestIds.addAll(List.of(req1.id(), req2.id(), req3.id()));

            awaitOutboxPublished(req1.id(), 1L);
            awaitOutboxPublished(req2.id(), 1L);
            awaitOutboxPublished(req3.id(), 1L);
            awaitCondition(
                    () -> configEventAppliedCount() >= baselineApplied + 3.0,
                    "ConfigEventConsumer did not apply all 3 created requests"
            );

            Instant recoveryNow = Instant.now().truncatedTo(ChronoUnit.SECONDS);
            Instant anchor1 = recoveryNow.minusSeconds(70);  // interval=60 -> latestExpected = now - 10s (within 30s)
            Instant anchor2 = recoveryNow.minusSeconds(200); // interval=120 -> latestExpected = now - 80s (outside 30s)
            Instant anchor3 = recoveryNow.minusSeconds(70);  // interval=60 -> latestExpected = now - 10s (checkpointed)

            Instant latestExpected1 = recoveryNow.minusSeconds(10);
            Instant latestExpected3 = recoveryNow.minusSeconds(10);

            updateScheduleAnchorInDb(req1.id(), anchor1);
            updateScheduleAnchorInDb(req2.id(), anchor2);
            updateScheduleAnchorInDb(req3.id(), anchor3);
            upsertCheckpointInDb(req3.id(), latestExpected3);

            // Drain any unrelated records before recovery
            dueConsumer.poll(Duration.ofMillis(200));

            double recoveredBefore = missedExecutionsCount("recovered");
            double skippedBefore = missedExecutionsCount("skipped");

            SnapshotData snapshotData = loadSnapshotInRepeatableReadTx();
            schedulerCoordinator.initializeFromSnapshot(
                    snapshotData.snapshots(),
                    snapshotData.checkpoints(),
                    recoveryNow
            );

            // Poll for at least 2.5s after receiving req1 to verify req2 and req3 do NOT emit catch-up events
            List<ConsumerRecord<String, String>> captured = collectCheckDueRecordsForWindow(
                    dueConsumer,
                    Set.of(req1.id(), req2.id(), req3.id()),
                    Duration.ofSeconds(3)
            );

            List<ConsumerRecord<String, String>> req1Records = captured.stream()
                    .filter(r -> req1.id().toString().equals(r.key()))
                    .toList();
            List<ConsumerRecord<String, String>> req2Records = captured.stream()
                    .filter(r -> req2.id().toString().equals(r.key()))
                    .toList();
            List<ConsumerRecord<String, String>> req3Records = captured.stream()
                    .filter(r -> req3.id().toString().equals(r.key()))
                    .toList();

            assertThat(req1Records).hasSize(1);
            CheckDueEvent catchupEvent = objectMapper.readValue(req1Records.getFirst().value(), CheckDueEvent.class);
            assertThat(catchupEvent.executionId())
                    .isEqualTo(ScheduleCalculator.executionId(req1.id(), latestExpected1));
            assertThat(catchupEvent.monitorRequestId()).isEqualTo(req1.id());
            assertThat(catchupEvent.scheduledAt()).isEqualTo(latestExpected1);
            assertThat(catchupEvent.timeoutMs()).isEqualTo(3500);
            assertThat(catchupEvent.configVersion()).isEqualTo(1L);

            assertThat(req2Records).isEmpty();
            assertThat(req3Records).isEmpty();

            awaitCondition(
                    () -> latestExpected1.equals(findCheckpointTimestamp(req1.id())),
                    "Catch-up dispatch for req1 should persist checkpoint in PostgreSQL"
            );

            assertThat(missedExecutionsCount("recovered")).isGreaterThanOrEqualTo(recoveredBefore + 1.0);
            assertThat(missedExecutionsCount("skipped")).isGreaterThanOrEqualTo(skippedBefore + 1.0);
        } finally {
            cleanupTestData(userId, createdRequestIds);
            resyncCoordinatorToCurrentTime();
        }
    }

    @Test
    void syncScheduleAnchorAlignsConfigEventsAndTimingWheelTicksWithoutBreakingIndependentExecution() throws Exception {
        try (KafkaConsumer<String, String> configConsumer = createTopicConsumerAtEnd(
                KafkaTopics.MONITOR_CONFIG_EVENTS, KafkaTopics.MONITOR_CONFIG_EVENTS_PARTITIONS);
             KafkaConsumer<String, String> dueConsumer = createTopicConsumerAtEnd(
                     KafkaTopics.CHECKS_DUE, KafkaTopics.CHECKS_DUE_PARTITIONS)) {
            UserSession session = registerVerifyAndLogin(
                    "sched-it-sync-anchor-" + UUID.randomUUID() + "@example.com");
            trackedUserIds.add(session.userId());

            double baselineApplied = configEventAppliedCount();

            Map<String, Object> createMonitorPayload = new HashMap<>();
            createMonitorPayload.put("name", "Synced Anchor Monitor");
            createMonitorPayload.put("url", "https://api.example.com");
            createMonitorPayload.put("isActive", true);
            createMonitorPayload.put("syncScheduleAnchor", true);
            createMonitorPayload.put("endpoints", List.of(
                    Map.of(
                            "name", "Alpha 60s",
                            "path", "/alpha",
                            "requestMethod", "GET",
                            "intervalSeconds", 60,
                            "timeoutMs", 3000,
                            "expectedStatusCode", 200,
                            "isActive", true
                    ),
                    Map.of(
                            "name", "Beta 120s",
                            "path", "/beta",
                            "requestMethod", "GET",
                            "intervalSeconds", 120,
                            "timeoutMs", 3000,
                            "expectedStatusCode", 200,
                            "isActive", true
                    )
            ));

            HttpResponse<String> createResp = send("POST", "/api/v1/monitors", createMonitorPayload, session.jwt());
            assertThat(createResp.statusCode()).isEqualTo(201);
            JsonNode monitorJson = objectMapper.readTree(createResp.body());
            UUID monitorId = UUID.fromString(monitorJson.path("id").asString());
            Instant sharedAnchor = Instant.parse(monitorJson.path("sharedAnchorAt").asString());
            UUID alphaId = UUID.fromString(monitorJson.path("endpoints").get(0).path("id").asString());
            UUID betaId = UUID.fromString(monitorJson.path("endpoints").get(1).path("id").asString());
            trackedRequestIds.addAll(List.of(alphaId, betaId));

            // Add a 3rd endpoint later via batch endpoint; syncScheduleAnchor=true pins its anchor to sharedAnchor
            Thread.sleep(50);
            HttpResponse<String> batchResp = send(
                    "POST",
                    "/api/v1/monitors/" + monitorId + "/requests/batch",
                    Map.of("endpoints", List.of(Map.of(
                            "name", "Gamma 60s",
                            "path", "/gamma",
                            "requestMethod", "GET",
                            "intervalSeconds", 60,
                            "timeoutMs", 3000,
                            "expectedStatusCode", 200,
                            "isActive", true
                    ))),
                    session.jwt()
            );
            assertThat(batchResp.statusCode()).isEqualTo(201);
            UUID gammaId = UUID.fromString(objectMapper.readTree(batchResp.body()).get(0).path("id").asString());
            trackedRequestIds.add(gammaId);

            awaitOutboxPublished(alphaId, 1L);
            awaitOutboxPublished(betaId, 1L);
            awaitOutboxPublished(gammaId, 1L);

            Map<UUID, MonitorConfigEvent> createdEvents = awaitKafkaConfigEvents(
                    configConsumer, Set.of(alphaId, betaId, gammaId), 1L, MonitorConfigEventType.REQUEST_CREATED);
            MonitorConfigEvent alphaCreated = createdEvents.get(alphaId);
            MonitorConfigEvent betaCreated = createdEvents.get(betaId);
            MonitorConfigEvent gammaCreated = createdEvents.get(gammaId);

            assertThat(alphaCreated.scheduleAnchorAt()).isEqualTo(sharedAnchor);
            assertThat(betaCreated.scheduleAnchorAt()).isEqualTo(sharedAnchor);
            assertThat(gammaCreated.scheduleAnchorAt()).isEqualTo(sharedAnchor);

            Instant firstTick60 = sharedAnchor.plusSeconds(60);
            long alphaSlot = ScheduleCalculator.wheelTargetEpochSecond(
                    alphaCreated.scheduleAnchorAt().plusSeconds(alphaCreated.intervalSeconds()));
            long gammaSlot = ScheduleCalculator.wheelTargetEpochSecond(
                    gammaCreated.scheduleAnchorAt().plusSeconds(gammaCreated.intervalSeconds()));
            assertThat(alphaSlot).isEqualTo(gammaSlot)
                    .isEqualTo(ScheduleCalculator.wheelTargetEpochSecond(firstTick60));

            awaitCondition(
                    () -> configEventAppliedCount() >= baselineApplied + 3.0,
                    "ConfigEventConsumer did not apply all 3 synced-anchor requests in time"
            );

            // Tick +60s -> alpha and gamma fire on the exact same slot while beta (120s) stays scheduled for +120s
            schedulerCoordinator.tick(Instant.ofEpochSecond(alphaSlot));
            List<ConsumerRecord<String, String>> tick60Records = collectCheckDueRecordsForWindow(
                    dueConsumer, Set.of(alphaId, betaId, gammaId), Duration.ofSeconds(3));
            List<UUID> tick60Ids = tick60Records.stream()
                    .map(r -> UUID.fromString(r.key()))
                    .toList();
            assertThat(tick60Ids).containsExactlyInAnyOrder(alphaId, gammaId);
            for (ConsumerRecord<String, String> rec : tick60Records) {
                CheckDueEvent due = objectMapper.readValue(rec.value(), CheckDueEvent.class);
                assertThat(due.scheduledAt()).isEqualTo(firstTick60);
            }

            // Tick +120s -> alpha, beta (independent 120s interval), and gamma all fire on the aligned slot
            Instant secondTick120 = sharedAnchor.plusSeconds(120);
            schedulerCoordinator.tick(Instant.ofEpochSecond(
                    ScheduleCalculator.wheelTargetEpochSecond(secondTick120)));
            List<ConsumerRecord<String, String>> tick120Records = pollCheckDueRecords(
                    dueConsumer, Set.of(alphaId, betaId, gammaId), 3, Duration.ofSeconds(12));
            assertThat(tick120Records.stream().map(r -> UUID.fromString(r.key())).toList())
                    .containsExactlyInAnyOrder(alphaId, betaId, gammaId);
            for (ConsumerRecord<String, String> rec : tick120Records) {
                CheckDueEvent due = objectMapper.readValue(rec.value(), CheckDueEvent.class);
                assertThat(due.scheduledAt()).isEqualTo(secondTick120);
            }

            // Independently pause gamma -> alpha still executes on +180s while gamma does not
            double beforePauseApplied = configEventAppliedCount();
            HttpResponse<String> pauseGammaResp = send(
                    "PUT",
                    "/api/v1/monitors/" + monitorId + "/requests/" + gammaId,
                    Map.of("isActive", false),
                    session.jwt()
            );
            assertThat(pauseGammaResp.statusCode()).isEqualTo(200);
            awaitOutboxPublished(gammaId, 2L);
            awaitKafkaConfigEvent(configConsumer, gammaId, 2L, MonitorConfigEventType.REQUEST_PAUSED);
            awaitCondition(
                    () -> configEventAppliedCount() >= beforePauseApplied + 1.0,
                    "ConfigEventConsumer did not apply REQUEST_PAUSED for gamma"
            );

            Instant thirdTick180 = sharedAnchor.plusSeconds(180);
            schedulerCoordinator.tick(Instant.ofEpochSecond(
                    ScheduleCalculator.wheelTargetEpochSecond(thirdTick180)));
            List<ConsumerRecord<String, String>> tick180Records = collectCheckDueRecordsForWindow(
                    dueConsumer, Set.of(alphaId, betaId, gammaId), Duration.ofSeconds(3));
            assertThat(tick180Records.stream().map(r -> UUID.fromString(r.key())).toList())
                    .containsExactly(alphaId);
            CheckDueEvent alpha180 = objectMapper.readValue(
                    tick180Records.getFirst().value(), CheckDueEvent.class);
            assertThat(alpha180.scheduledAt()).isEqualTo(thirdTick180);
        }
    }

    @Test
    void actuatorPrometheusExposesPhase3SchedulerMetrics() throws Exception {
        // Ensure at least one tick duration has been recorded in this context
        schedulerCoordinator.tick(Instant.now());

        String metricsJwt = jwtTokenProvider.generateToken(UUID.randomUUID(), "scheduler-metrics@example.com");
        HttpResponse<String> promResp = send("GET", "/actuator/prometheus", null, metricsJwt);
        assertThat(promResp.statusCode()).isEqualTo(200);
        assertThat(promResp.body())
                .contains("monitor_urls_scheduler_tick_duration_seconds")
                .contains("monitor_urls_scheduler_in_flight_dispatches")
                .contains("monitor_urls_scheduler_startup_recovery_duration_seconds");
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

    private void updateScheduleAnchorInDb(UUID monitorRequestId, Instant anchor) {
        jdbcTemplate.update(
                "UPDATE monitor_requests SET schedule_anchor_at = ? WHERE id = ?",
                OffsetDateTime.ofInstant(anchor, ZoneOffset.UTC),
                monitorRequestId
        );
    }

    private void upsertCheckpointInDb(UUID monitorRequestId, Instant scheduledAt) {
        jdbcTemplate.update(
                """
                INSERT INTO scheduler_checkpoints (monitor_request_id, last_dispatched_scheduled_at, updated_at)
                VALUES (?, ?, now())
                ON CONFLICT (monitor_request_id) DO UPDATE
                SET last_dispatched_scheduled_at = EXCLUDED.last_dispatched_scheduled_at,
                    updated_at = now()
                """,
                monitorRequestId,
                OffsetDateTime.ofInstant(scheduledAt, ZoneOffset.UTC)
        );
    }

    private Instant findCheckpointTimestamp(UUID monitorRequestId) {
        List<Timestamp> timestamps = jdbcTemplate.query(
                "SELECT last_dispatched_scheduled_at FROM scheduler_checkpoints WHERE monitor_request_id = ?",
                (rs, rowNum) -> rs.getTimestamp("last_dispatched_scheduled_at"),
                monitorRequestId
        );
        return timestamps.isEmpty() || timestamps.getFirst() == null
                ? null
                : timestamps.getFirst().toInstant();
    }

    private double configEventAppliedCount() {
        Counter counter = meterRegistry.find("monitor.urls.scheduler.config.events")
                .tag("outcome", "applied")
                .counter();
        return counter != null ? counter.count() : 0.0;
    }

    private double missedExecutionsCount(String action) {
        Counter counter = meterRegistry.find("monitor.urls.scheduler.missed.executions")
                .tag("action", action)
                .counter();
        return counter != null ? counter.count() : 0.0;
    }

    private long currentWheelEntries() {
        Gauge gauge = meterRegistry.find("monitor.urls.scheduler.timing.wheel.entries").gauge();
        return gauge != null ? Math.round(gauge.value()) : 0L;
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

    private CreatedMonitorRequest createRequest(
            String jwt,
            UUID monitorId,
            String name,
            String path,
            int intervalSeconds,
            int timeoutMs) throws Exception {
        HttpResponse<String> resp = send(
                "POST",
                "/api/v1/monitors/" + monitorId + "/requests",
                Map.of(
                        "name", name,
                        "path", path,
                        "requestMethod", "GET",
                        "intervalSeconds", intervalSeconds,
                        "timeoutMs", timeoutMs,
                        "expectedStatusCode", 200
                ),
                jwt
        );
        assertThat(resp.statusCode()).isEqualTo(201);
        JsonNode json = objectMapper.readTree(resp.body());
        return new CreatedMonitorRequest(
                UUID.fromString(json.path("id").asString()),
                Instant.parse(json.path("scheduleAnchorAt").asString())
        );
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
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(12);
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
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "scheduler-pipeline-it-" + UUID.randomUUID());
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
                MonitorConfigEvent event = objectMapper.readValue(record.value(), MonitorConfigEvent.class);
                if (event.version() == expectedVersion && event.eventType() == expectedType) {
                    return event;
                }
            }
        }
        throw new AssertionError("Timed out waiting for Kafka MonitorConfigEvent monitorRequestId="
                + monitorRequestId + ", version=" + expectedVersion + ", type=" + expectedType);
    }

    private Map<UUID, MonitorConfigEvent> awaitKafkaConfigEvents(
            KafkaConsumer<String, String> consumer,
            Set<UUID> monitorRequestIds,
            long expectedVersion,
            MonitorConfigEventType expectedType) throws Exception {
        Map<UUID, MonitorConfigEvent> matched = new java.util.HashMap<>();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(12);
        while (System.nanoTime() < deadline && matched.size() < monitorRequestIds.size()) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(250));
            for (ConsumerRecord<String, String> record : records) {
                if (record.key() == null) {
                    continue;
                }
                UUID keyId = UUID.fromString(record.key());
                if (!monitorRequestIds.contains(keyId)) {
                    continue;
                }
                MonitorConfigEvent event = objectMapper.readValue(record.value(), MonitorConfigEvent.class);
                if (event.version() == expectedVersion && event.eventType() == expectedType) {
                    matched.put(keyId, event);
                }
            }
        }
        if (matched.size() < monitorRequestIds.size()) {
            throw new AssertionError("Timed out waiting for Kafka MonitorConfigEvents remaining="
                    + monitorRequestIds.stream().filter(id -> !matched.containsKey(id)).toList()
                    + ", version=" + expectedVersion + ", type=" + expectedType);
        }
        return matched;
    }

    private List<ConsumerRecord<String, String>> pollCheckDueRecords(
            KafkaConsumer<String, String> consumer,
            Set<UUID> targetRequestIds,
            int expectedCount,
            Duration timeout) {
        List<ConsumerRecord<String, String>> matched = new ArrayList<>();
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline && matched.size() < expectedCount) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(250));
            for (ConsumerRecord<String, String> record : records) {
                if (record.key() != null && targetRequestIds.contains(UUID.fromString(record.key()))) {
                    matched.add(record);
                }
            }
        }
        return matched;
    }

    private List<ConsumerRecord<String, String>> collectCheckDueRecordsForWindow(
            KafkaConsumer<String, String> consumer,
            Set<UUID> targetRequestIds,
            Duration window) {
        List<ConsumerRecord<String, String>> matched = new ArrayList<>();
        long deadline = System.nanoTime() + window.toNanos();
        while (System.nanoTime() < deadline) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(250));
            for (ConsumerRecord<String, String> record : records) {
                if (record.key() != null && targetRequestIds.contains(UUID.fromString(record.key()))) {
                    matched.add(record);
                }
            }
        }
        return matched;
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

    private record CreatedMonitorRequest(UUID id, Instant scheduleAnchorAt) {
    }

    private record SnapshotData(
            List<MonitorRequestScheduleSnapshot> snapshots,
            Map<UUID, Instant> checkpoints) {
    }
}
