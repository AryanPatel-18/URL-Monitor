package com.example.UrlMonitor.api;

import com.example.UrlMonitor.auth.JwtTokenProvider;
import com.example.UrlMonitor.messaging.CheckDueEvent;
import com.example.UrlMonitor.messaging.CheckResultEvent;
import com.example.UrlMonitor.messaging.KafkaTopics;
import com.example.UrlMonitor.monitor.MonitorRequestRepository;
import com.example.UrlMonitor.monitor.MonitorRequestScheduleSnapshot;
import com.example.UrlMonitor.scheduler.ScheduleCalculator;
import com.example.UrlMonitor.scheduler.SchedulerCheckpointRepository;
import com.example.UrlMonitor.scheduler.SchedulerCoordinator;
import com.example.UrlMonitor.worker.CheckResultProducer;
import com.example.UrlMonitor.worker.WorkerConfigCache;
import com.example.UrlMonitor.worker.WorkerLifecycle;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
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
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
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
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class WorkerPipelineIntegrationTests {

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
    private WorkerLifecycle workerLifecycle;

    @Autowired
    private WorkerConfigCache workerConfigCache;

    @Autowired
    @Qualifier("schedulerKafkaTemplate")
    private KafkaTemplate<String, String> kafkaTemplate;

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
            workerConfigCache.invalidate(reqId);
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
    void apiSchedulerToWorkerEndToEndBlocksSsrfAndUsesConfigCache() throws Exception {
        UUID userId = null;
        List<UUID> createdRequestIds = new ArrayList<>();

        try (KafkaConsumer<String, String> resultsConsumer =
                     createTopicConsumerAtEnd(KafkaTopics.CHECKS_RESULTS, KafkaTopics.CHECKS_RESULTS_PARTITIONS)) {
            assertThat(workerLifecycle.isRunning()).isTrue();

            UserSession session = registerVerifyAndLogin("worker-it-ssrf-" + UUID.randomUUID() + "@example.com");
            userId = session.userId();

            UUID monitorId = createMonitor(session.jwt(), "Worker SSRF Monitor", "https://api.example.com");

            String secretHeader = "Bearer super-secret-worker-token-2026";
            String secretBearerCred = "secret-bearer-cred-2026";

            double baselineApplied = configEventAppliedCount();
            Map<String, Object> requestConfig = Map.of(
                    "schemaVersion", 1,
                    "headers", List.of(
                            Map.of("name", "Authorization", "value", secretHeader, "isSecret", false)
                    ),
                    "auth", Map.of(
                            "type", "BEARER",
                            "token", secretBearerCred
                    )
            );
            CreatedMonitorRequest created = createRequest(
                    session.jwt(), monitorId, "SSRF Guarded Check", "/internal-secret", 60, 4000, requestConfig);
            UUID requestId = created.id();
            createdRequestIds.add(requestId);

            awaitOutboxPublished(requestId, 1L);
            awaitCondition(
                    () -> configEventAppliedCount() >= baselineApplied + 1.0,
                    "ConfigEventConsumer did not apply REQUEST_CREATED in time"
            );

            // Simulate bypassing API validation / DNS resolution to loopback in PostgreSQL
            jdbcTemplate.update(
                    "UPDATE monitors SET url = 'http://127.0.0.1/internal-secret', updated_at = now() WHERE id = ?",
                    monitorId
            );
            workerConfigCache.invalidate(requestId);

            double baselineMiss = configCacheCount("miss");
            double baselineHit = configCacheCount("hit");
            double baselinePublishedSuccess = resultsPublishedCount("success");
            double baselineNetworkErrors = networkErrorCount();

            Instant expectedScheduledAt = created.scheduleAnchorAt().plusSeconds(60);
            Instant tickInstant = Instant.ofEpochSecond(
                    ScheduleCalculator.wheelTargetEpochSecond(expectedScheduledAt));
            schedulerCoordinator.tick(tickInstant);

            List<ConsumerRecord<String, String>> records = pollRecordsByKey(
                    resultsConsumer, Set.of(requestId.toString()), 1, Duration.ofSeconds(20));
            assertThat(records).hasSize(1);

            CheckResultEvent result = objectMapper.readValue(records.getFirst().value(), CheckResultEvent.class);
            assertThat(result.executionId())
                    .isEqualTo(ScheduleCalculator.executionId(requestId, expectedScheduledAt));
            assertThat(result.monitorRequestId()).isEqualTo(requestId);
            assertThat(result.isSuccess()).isFalse();
            assertThat(result.errorType()).isEqualTo("SSRF_BLOCKED");
            assertThat(result.checkedAt()).isEqualTo(expectedScheduledAt);
            assertThat(result.completedAt()).isNotNull();
            assertThat(result.errorMessage())
                    .isNotBlank()
                    .doesNotContain(secretHeader, secretBearerCred);

            assertThat(configCacheCount("miss")).isGreaterThanOrEqualTo(baselineMiss + 1.0);
            assertThat(resultsPublishedCount("success")).isGreaterThanOrEqualTo(baselinePublishedSuccess + 1.0);
            assertThat(networkErrorCount()).isGreaterThanOrEqualTo(baselineNetworkErrors + 1.0);

            // Second execution within cache TTL exercises WorkerConfigCache hit path (zero DB/internet calls)
            UUID secondExecutionId = UUID.randomUUID();
            Instant secondScheduledAt = Instant.now().truncatedTo(ChronoUnit.SECONDS);
            CheckDueEvent cachedDueEvent = new CheckDueEvent(
                    secondExecutionId, requestId, secondScheduledAt, 4000, 1L);
            kafkaTemplate.send(
                    KafkaTopics.CHECKS_DUE,
                    requestId.toString(),
                    objectMapper.writeValueAsString(cachedDueEvent)
            ).get(10, TimeUnit.SECONDS);

            List<ConsumerRecord<String, String>> secondRecords = pollRecordsByKey(
                    resultsConsumer, Set.of(requestId.toString()), 1, Duration.ofSeconds(20));
            assertThat(secondRecords).hasSize(1);

            CheckResultEvent secondResult = objectMapper.readValue(
                    secondRecords.getFirst().value(), CheckResultEvent.class);
            assertThat(secondResult.executionId()).isEqualTo(secondExecutionId);
            assertThat(secondResult.monitorRequestId()).isEqualTo(requestId);
            assertThat(secondResult.isSuccess()).isFalse();
            assertThat(secondResult.errorType()).isEqualTo("SSRF_BLOCKED");
            assertThat(secondResult.checkedAt()).isEqualTo(secondScheduledAt);
            assertThat(configCacheCount("hit")).isGreaterThanOrEqualTo(baselineHit + 1.0);
        } finally {
            cleanupTestData(userId, createdRequestIds);
            resyncCoordinatorToCurrentTime();
        }
    }

    @Test
    void staleTimestampPausedRequestAndStaleVersionAreDiscardedWithoutEmittingResults() throws Exception {
        UUID userId = null;
        List<UUID> createdRequestIds = new ArrayList<>();

        try (KafkaConsumer<String, String> resultsConsumer =
                     createTopicConsumerAtEnd(KafkaTopics.CHECKS_RESULTS, KafkaTopics.CHECKS_RESULTS_PARTITIONS)) {
            assertThat(workerLifecycle.isRunning()).isTrue();

            UserSession session = registerVerifyAndLogin("worker-it-stale-" + UUID.randomUUID() + "@example.com");
            userId = session.userId();

            UUID monitorId = createMonitor(session.jwt(), "Worker Stale Monitor", "https://api.example.com");

            CreatedMonitorRequest reqStaleTime = createRequest(
                    session.jwt(), monitorId, "Stale Time Check", "/stale-time", 60, 4000, null);
            CreatedMonitorRequest reqPaused = createRequest(
                    session.jwt(), monitorId, "Paused Check", "/paused", 60, 4000, null);
            CreatedMonitorRequest reqStaleVersion = createRequest(
                    session.jwt(), monitorId, "Stale Version Check", "/stale-version", 60, 4000, null);
            createdRequestIds.addAll(List.of(reqStaleTime.id(), reqPaused.id(), reqStaleVersion.id()));

            awaitOutboxPublished(reqStaleTime.id(), 1L);
            awaitOutboxPublished(reqPaused.id(), 1L);
            awaitOutboxPublished(reqStaleVersion.id(), 1L);

            // Pause reqPaused -> version=2, is_active=false
            HttpResponse<String> pauseResp = send(
                    "PUT",
                    "/api/v1/monitors/" + monitorId + "/requests/" + reqPaused.id(),
                    Map.of("isActive", false),
                    session.jwt()
            );
            assertThat(pauseResp.statusCode()).isEqualTo(200);
            JsonNode pausedJson = objectMapper.readTree(pauseResp.body());
            assertThat(pausedJson.path("version").asLong()).isEqualTo(2L);
            assertThat(pausedJson.path("effectiveActive").asBoolean()).isFalse();
            awaitOutboxPublished(reqPaused.id(), 2L);

            // Bump reqStaleVersion -> version=2, is_active=true
            HttpResponse<String> updateResp = send(
                    "PUT",
                    "/api/v1/monitors/" + monitorId + "/requests/" + reqStaleVersion.id(),
                    Map.of("timeoutMs", 4500),
                    session.jwt()
            );
            assertThat(updateResp.statusCode()).isEqualTo(200);
            assertThat(objectMapper.readTree(updateResp.body()).path("version").asLong()).isEqualTo(2L);
            awaitOutboxPublished(reqStaleVersion.id(), 2L);

            double baselineStaleDiscarded = staleJobsDiscardedCount();

            CheckDueEvent staleTimeEvent = new CheckDueEvent(
                    UUID.randomUUID(),
                    reqStaleTime.id(),
                    Instant.now().minusSeconds(120).truncatedTo(ChronoUnit.SECONDS),
                    4000,
                    1L
            );
            CheckDueEvent pausedEvent = new CheckDueEvent(
                    UUID.randomUUID(),
                    reqPaused.id(),
                    Instant.now().truncatedTo(ChronoUnit.SECONDS),
                    4000,
                    2L
            );
            CheckDueEvent staleVersionEvent = new CheckDueEvent(
                    UUID.randomUUID(),
                    reqStaleVersion.id(),
                    Instant.now().truncatedTo(ChronoUnit.SECONDS),
                    4000,
                    1L
            );

            kafkaTemplate.send(
                    KafkaTopics.CHECKS_DUE,
                    reqStaleTime.id().toString(),
                    objectMapper.writeValueAsString(staleTimeEvent)
            ).get(10, TimeUnit.SECONDS);
            kafkaTemplate.send(
                    KafkaTopics.CHECKS_DUE,
                    reqPaused.id().toString(),
                    objectMapper.writeValueAsString(pausedEvent)
            ).get(10, TimeUnit.SECONDS);
            kafkaTemplate.send(
                    KafkaTopics.CHECKS_DUE,
                    reqStaleVersion.id().toString(),
                    objectMapper.writeValueAsString(staleVersionEvent)
            ).get(10, TimeUnit.SECONDS);

            awaitCondition(
                    () -> staleJobsDiscardedCount() >= baselineStaleDiscarded + 3.0,
                    "Expected monitor.urls.worker.stale.jobs.discarded to increment for stale, paused, and stale-version jobs"
            );

            List<ConsumerRecord<String, String>> emitted = collectRecordsForWindow(
                    resultsConsumer,
                    Set.of(reqStaleTime.id().toString(), reqPaused.id().toString(), reqStaleVersion.id().toString()),
                    Duration.ofSeconds(3)
            );
            assertThat(emitted).isEmpty();
        } finally {
            cleanupTestData(userId, createdRequestIds);
        }
    }

    @Test
    void malformedPayloadRoutesToDlqWithoutBlockingSubsequentValidChecks() throws Exception {
        UUID userId = null;
        List<UUID> createdRequestIds = new ArrayList<>();

        try (KafkaConsumer<String, String> dlqConsumer =
                     createTopicConsumerAtEnd(KafkaTopics.CHECKS_DUE_DLQ, KafkaTopics.CHECKS_DUE_DLQ_PARTITIONS);
             KafkaConsumer<String, String> resultsConsumer =
                     createTopicConsumerAtEnd(KafkaTopics.CHECKS_RESULTS, KafkaTopics.CHECKS_RESULTS_PARTITIONS)) {
            assertThat(workerLifecycle.isRunning()).isTrue();

            UserSession session = registerVerifyAndLogin("worker-it-malformed-" + UUID.randomUUID() + "@example.com");
            userId = session.userId();

            UUID monitorId = createMonitor(session.jwt(), "Worker Malformed Monitor", "https://api.example.com");
            CreatedMonitorRequest validReq = createRequest(
                    session.jwt(), monitorId, "Healthy After Poison", "/after-poison", 60, 4000, null);
            createdRequestIds.add(validReq.id());
            awaitOutboxPublished(validReq.id(), 1L);

            // Force loopback target in DB so valid follow-up message fails fast via SSRF with zero internet calls
            jdbcTemplate.update(
                    "UPDATE monitors SET url = 'http://127.0.0.1/after-poison', updated_at = now() WHERE id = ?",
                    monitorId
            );
            workerConfigCache.invalidate(validReq.id());

            double baselineMalformedDlq = dlqCount("malformed");
            UUID malformedKey = UUID.randomUUID();
            String malformedPayload = "{malformed-json";

            kafkaTemplate.send(KafkaTopics.CHECKS_DUE, malformedKey.toString(), malformedPayload)
                    .get(10, TimeUnit.SECONDS);

            UUID validExecId = UUID.randomUUID();
            CheckDueEvent validEvent = new CheckDueEvent(
                    validExecId,
                    validReq.id(),
                    Instant.now().truncatedTo(ChronoUnit.SECONDS),
                    4000,
                    1L
            );
            kafkaTemplate.send(
                    KafkaTopics.CHECKS_DUE,
                    validReq.id().toString(),
                    objectMapper.writeValueAsString(validEvent)
            ).get(10, TimeUnit.SECONDS);

            List<ConsumerRecord<String, String>> dlqRecords = pollRecordsByKey(
                    dlqConsumer, Set.of(malformedKey.toString()), 1, Duration.ofSeconds(20));
            assertThat(dlqRecords).hasSize(1);

            ConsumerRecord<String, String> dlqRecord = dlqRecords.getFirst();
            assertThat(dlqRecord.value()).isEqualTo(malformedPayload);
            assertThat(headerValue(dlqRecord, CheckResultProducer.HEADER_DLQ_REASON)).isEqualTo("malformed");
            assertThat(headerValue(dlqRecord, CheckResultProducer.HEADER_DLQ_ORIGINAL_TOPIC))
                    .isEqualTo(KafkaTopics.CHECKS_DUE);
            assertThat(dlqCount("malformed")).isGreaterThanOrEqualTo(baselineMalformedDlq + 1.0);

            List<ConsumerRecord<String, String>> resultRecords = pollRecordsByKey(
                    resultsConsumer, Set.of(validReq.id().toString()), 1, Duration.ofSeconds(20));
            assertThat(resultRecords).hasSize(1);
            CheckResultEvent validResult = objectMapper.readValue(
                    resultRecords.getFirst().value(), CheckResultEvent.class);
            assertThat(validResult.executionId()).isEqualTo(validExecId);
            assertThat(validResult.isSuccess()).isFalse();
            assertThat(validResult.errorType()).isEqualTo("SSRF_BLOCKED");
        } finally {
            cleanupTestData(userId, createdRequestIds);
        }
    }

    @Test
    void exhaustedRetryAndUnconfiguredKeyVersionRouteToDlqWithExpectedReasons() throws Exception {
        UUID userId = null;
        List<UUID> createdRequestIds = new ArrayList<>();

        try (KafkaConsumer<String, String> dlqConsumer =
                     createTopicConsumerAtEnd(KafkaTopics.CHECKS_DUE_DLQ, KafkaTopics.CHECKS_DUE_DLQ_PARTITIONS)) {
            assertThat(workerLifecycle.isRunning()).isTrue();

            UserSession session = registerVerifyAndLogin("worker-it-dlq-" + UUID.randomUUID() + "@example.com");
            userId = session.userId();

            // Part A: Delayed Retry -> Exhausted DLQ (x-retry-attempt = 3 >= retryMaxAttempts=3)
            UUID retryMonitorId = createMonitor(session.jwt(), "Worker Retry Monitor", "https://api.example.com");
            CreatedMonitorRequest retryReq = createRequest(
                    session.jwt(), retryMonitorId, "Retry Exhausted Check", "/retry", 60, 4000, null);
            createdRequestIds.add(retryReq.id());
            awaitOutboxPublished(retryReq.id(), 1L);

            double baselineRetryExhausted = retryCount("exhausted");
            double baselineDlqRetryExhausted = dlqCount("retry_exhausted");

            // configVersion=2 > DB version=1 triggers routeToRetryOrDlq before HTTP I/O
            CheckDueEvent retryEvent = new CheckDueEvent(
                    UUID.randomUUID(),
                    retryReq.id(),
                    Instant.now().truncatedTo(ChronoUnit.SECONDS),
                    4000,
                    2L
            );
            ProducerRecord<String, String> retryRecord = new ProducerRecord<>(
                    KafkaTopics.CHECKS_DUE_RETRY,
                    retryReq.id().toString(),
                    objectMapper.writeValueAsString(retryEvent)
            );
            retryRecord.headers().add(new RecordHeader(
                    CheckResultProducer.HEADER_RETRY_ATTEMPT, "3".getBytes(StandardCharsets.UTF_8)));
            retryRecord.headers().add(new RecordHeader(
                    CheckResultProducer.HEADER_RETRY_NOT_BEFORE_MS, "0".getBytes(StandardCharsets.UTF_8)));
            kafkaTemplate.send(retryRecord).get(10, TimeUnit.SECONDS);

            List<ConsumerRecord<String, String>> retryDlqRecords = pollRecordsByKey(
                    dlqConsumer, Set.of(retryReq.id().toString()), 1, Duration.ofSeconds(20));
            assertThat(retryDlqRecords).hasSize(1);
            ConsumerRecord<String, String> retryDlq = retryDlqRecords.getFirst();
            assertThat(headerValue(retryDlq, CheckResultProducer.HEADER_DLQ_REASON)).isEqualTo("retry_exhausted");
            assertThat(headerValue(retryDlq, CheckResultProducer.HEADER_DLQ_ORIGINAL_TOPIC))
                    .isEqualTo(KafkaTopics.CHECKS_DUE_RETRY);
            assertThat(headerValue(retryDlq, CheckResultProducer.HEADER_RETRY_ATTEMPT)).isEqualTo("3");
            assertThat(retryCount("exhausted")).isGreaterThanOrEqualTo(baselineRetryExhausted + 1.0);
            assertThat(dlqCount("retry_exhausted")).isGreaterThanOrEqualTo(baselineDlqRetryExhausted + 1.0);

            // Part B: Stored request_config with unconfigured AES keyVersion=99 -> immediate decrypt_error DLQ
            // Public IP literal avoids DNS lookups while passing SsrfValidator cleanly before decryption
            UUID decryptMonitorId = createMonitor(session.jwt(), "Worker Decrypt Error Monitor", "https://93.184.216.34");
            CreatedMonitorRequest decryptReq = createRequest(
                    session.jwt(), decryptMonitorId, "Decrypt Error Check", "/decrypt-fail", 60, 4000, null);
            createdRequestIds.add(decryptReq.id());
            awaitOutboxPublished(decryptReq.id(), 1L);

            String unknownKeyConfigJson = """
                    {
                      "schemaVersion": 1,
                      "headers": [
                        {
                          "name": "Authorization",
                          "isSecret": true,
                          "encryptedValue": {
                            "keyVersion": 99,
                            "iv": "AAAAAAAAAAAAAAAA",
                            "ciphertext": "AAAAAAAAAAAAAAAAAAAAAA=="
                          }
                        }
                      ]
                    }
                    """;
            jdbcTemplate.update(
                    "UPDATE monitor_requests SET request_config = ?::jsonb WHERE id = ?",
                    unknownKeyConfigJson,
                    decryptReq.id()
            );
            workerConfigCache.invalidate(decryptReq.id());

            double baselineDlqDecrypt = dlqCount("decrypt_error");
            CheckDueEvent decryptEvent = new CheckDueEvent(
                    UUID.randomUUID(),
                    decryptReq.id(),
                    Instant.now().truncatedTo(ChronoUnit.SECONDS),
                    4000,
                    1L
            );
            kafkaTemplate.send(
                    KafkaTopics.CHECKS_DUE,
                    decryptReq.id().toString(),
                    objectMapper.writeValueAsString(decryptEvent)
            ).get(10, TimeUnit.SECONDS);

            List<ConsumerRecord<String, String>> decryptDlqRecords = pollRecordsByKey(
                    dlqConsumer, Set.of(decryptReq.id().toString()), 1, Duration.ofSeconds(20));
            assertThat(decryptDlqRecords).hasSize(1);
            ConsumerRecord<String, String> decryptDlq = decryptDlqRecords.getFirst();
            assertThat(headerValue(decryptDlq, CheckResultProducer.HEADER_DLQ_REASON)).isEqualTo("decrypt_error");
            assertThat(headerValue(decryptDlq, CheckResultProducer.HEADER_DLQ_ORIGINAL_TOPIC))
                    .isEqualTo(KafkaTopics.CHECKS_DUE);
            assertThat(dlqCount("decrypt_error")).isGreaterThanOrEqualTo(baselineDlqDecrypt + 1.0);
        } finally {
            cleanupTestData(userId, createdRequestIds);
        }
    }

    @Test
    void scheduledWorkerMergesDefaultRequestConfigScrubsSecretsAndRoutesKeyVersion99DefaultsToDlq() throws Exception {
        try (KafkaConsumer<String, String> resultsConsumer =
                     createTopicConsumerAtEnd(KafkaTopics.CHECKS_RESULTS, KafkaTopics.CHECKS_RESULTS_PARTITIONS);
             KafkaConsumer<String, String> dlqConsumer =
                     createTopicConsumerAtEnd(KafkaTopics.CHECKS_DUE_DLQ, KafkaTopics.CHECKS_DUE_DLQ_PARTITIONS)) {
            assertThat(workerLifecycle.isRunning()).isTrue();

            UserSession session = registerVerifyAndLogin(
                    "worker-it-defaults-" + UUID.randomUUID() + "@example.com");
            trackedUserIds.add(session.userId());

            String defaultHeaderSecret = "Bearer default-header-secret-2026";
            String defaultApiKeySecret = "default-query-apikey-secret-2026";

            // Part A: Non-SSRF-blocked public IP literal (93.184.216.34) with encrypted defaultRequestConfig
            // and child inheritsMonitorDefaults=true + omitted requestConfig proceeds past SsrfValidator into
            // RequestConfigMerger.merge + decryptForExecution + collectSecrets.
            double baselineApplied = configEventAppliedCount();
            Map<String, Object> createMonitorPayload = new HashMap<>();
            createMonitorPayload.put("name", "Worker Defaults Public IP Monitor");
            createMonitorPayload.put("url", "https://93.184.216.34");
            createMonitorPayload.put("isActive", true);
            createMonitorPayload.put("defaultTimeoutMs", 1500);
            createMonitorPayload.put("defaultRequestConfig", Map.of(
                    "schemaVersion", 1,
                    "headers", List.of(
                            Map.of("name", "Authorization", "value", defaultHeaderSecret, "isSecret", true)
                    ),
                    "auth", Map.of(
                            "type", "API_KEY",
                            "apiKeyName", "api_key",
                            "apiKeyIn", "QUERY",
                            "apiKeyValue", defaultApiKeySecret
                    )
            ));
            createMonitorPayload.put("endpoints", List.of(Map.of(
                    "name", "Inherited Defaults Check",
                    "path", "/health",
                    "requestMethod", "GET",
                    "intervalSeconds", 60,
                    "timeoutMs", 1500,
                    "expectedStatusCode", 200,
                    "isActive", true,
                    "inheritsMonitorDefaults", true
            )));

            HttpResponse<String> createResp = send("POST", "/api/v1/monitors", createMonitorPayload, session.jwt());
            assertThat(createResp.statusCode()).isEqualTo(201);
            JsonNode createdMonitorJson = objectMapper.readTree(createResp.body());
            JsonNode createdEndpointJson = createdMonitorJson.path("endpoints").get(0);
            UUID requestId = UUID.fromString(createdEndpointJson.path("id").asString());
            Instant scheduleAnchorAt = Instant.parse(createdEndpointJson.path("scheduleAnchorAt").asString());
            trackedRequestIds.add(requestId);

            awaitOutboxPublished(requestId, 1L);
            awaitCondition(
                    () -> configEventAppliedCount() >= baselineApplied + 1.0,
                    "ConfigEventConsumer did not apply inline REQUEST_CREATED in time"
            );

            Instant expectedScheduledAt = scheduleAnchorAt.plusSeconds(60);
            Instant tickInstant = Instant.ofEpochSecond(
                    ScheduleCalculator.wheelTargetEpochSecond(expectedScheduledAt));
            schedulerCoordinator.tick(tickInstant);

            List<ConsumerRecord<String, String>> resultRecords = pollRecordsByKey(
                    resultsConsumer, Set.of(requestId.toString()), 1, Duration.ofSeconds(25));
            assertThat(resultRecords).hasSize(1);

            CheckResultEvent result = objectMapper.readValue(
                    resultRecords.getFirst().value(), CheckResultEvent.class);
            assertThat(result.executionId())
                    .isEqualTo(ScheduleCalculator.executionId(requestId, expectedScheduledAt));
            assertThat(result.monitorRequestId()).isEqualTo(requestId);
            assertThat(result.checkedAt()).isEqualTo(expectedScheduledAt);
            assertThat(result.completedAt()).isNotNull();
            assertThat(result.errorType()).isNotEqualTo("SSRF_BLOCKED");
            if (result.errorMessage() != null) {
                assertThat(result.errorMessage())
                        .doesNotContain(defaultHeaderSecret, defaultApiKeySecret);
            }

            // Part B: keyVersion=99 in monitors.default_request_config routes to checks.due.dlq with decrypt_error
            Map<String, Object> dlqMonitorPayload = Map.of(
                    "name", "Worker Defaults Decrypt Error Monitor",
                    "url", "https://93.184.216.34",
                    "isActive", true,
                    "defaultTimeoutMs", 1500,
                    "endpoints", List.of(Map.of(
                            "name", "Decrypt Defaults Error Check",
                            "path", "/defaults-decrypt-fail",
                            "requestMethod", "GET",
                            "intervalSeconds", 60,
                            "timeoutMs", 1500,
                            "expectedStatusCode", 200,
                            "isActive", true,
                            "inheritsMonitorDefaults", true
                    ))
            );
            HttpResponse<String> dlqMonitorResp = send("POST", "/api/v1/monitors", dlqMonitorPayload, session.jwt());
            assertThat(dlqMonitorResp.statusCode()).isEqualTo(201);
            JsonNode dlqMonitorJson = objectMapper.readTree(dlqMonitorResp.body());
            UUID dlqMonitorId = UUID.fromString(dlqMonitorJson.path("id").asString());
            UUID dlqRequestId = UUID.fromString(dlqMonitorJson.path("endpoints").get(0).path("id").asString());
            trackedRequestIds.add(dlqRequestId);
            awaitOutboxPublished(dlqRequestId, 1L);

            String unknownKeyDefaultsJson = """
                    {
                      "schemaVersion": 1,
                      "headers": [
                        {
                          "name": "Authorization",
                          "isSecret": true,
                          "encryptedValue": {
                            "keyVersion": 99,
                            "iv": "AAAAAAAAAAAAAAAA",
                            "ciphertext": "AAAAAAAAAAAAAAAAAAAAAA=="
                          }
                        }
                      ]
                    }
                    """;
            jdbcTemplate.update(
                    "UPDATE monitors SET default_request_config = ?::jsonb WHERE id = ?",
                    unknownKeyDefaultsJson,
                    dlqMonitorId
            );
            workerConfigCache.invalidate(dlqRequestId);

            double baselineDlqDecrypt = dlqCount("decrypt_error");
            CheckDueEvent decryptDefaultsEvent = new CheckDueEvent(
                    UUID.randomUUID(),
                    dlqRequestId,
                    Instant.now().truncatedTo(ChronoUnit.SECONDS),
                    1500,
                    1L
            );
            kafkaTemplate.send(
                    KafkaTopics.CHECKS_DUE,
                    dlqRequestId.toString(),
                    objectMapper.writeValueAsString(decryptDefaultsEvent)
            ).get(10, TimeUnit.SECONDS);

            List<ConsumerRecord<String, String>> decryptDlqRecords = pollRecordsByKey(
                    dlqConsumer, Set.of(dlqRequestId.toString()), 1, Duration.ofSeconds(20));
            assertThat(decryptDlqRecords).hasSize(1);
            ConsumerRecord<String, String> decryptDlq = decryptDlqRecords.getFirst();
            assertThat(headerValue(decryptDlq, CheckResultProducer.HEADER_DLQ_REASON)).isEqualTo("decrypt_error");
            assertThat(headerValue(decryptDlq, CheckResultProducer.HEADER_DLQ_ORIGINAL_TOPIC))
                    .isEqualTo(KafkaTopics.CHECKS_DUE);
            assertThat(dlqCount("decrypt_error")).isGreaterThanOrEqualTo(baselineDlqDecrypt + 1.0);
        }
    }

    @Test
    void actuatorPrometheusExposesPhase4WorkerMetrics() throws Exception {
        String metricsJwt = jwtTokenProvider.generateToken(UUID.randomUUID(), "worker-metrics@example.com");
        HttpResponse<String> promResp = send("GET", "/actuator/prometheus", null, metricsJwt);
        assertThat(promResp.statusCode()).isEqualTo(200);
        assertThat(promResp.body())
                .contains("monitor_urls_worker_active_concurrency")
                .contains("monitor_urls_worker_stale_jobs_discarded_total")
                .contains("monitor_urls_worker_results_published_total")
                .contains("monitor_urls_worker_dlq_total")
                .contains("monitor_urls_worker_config_cache_total");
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

    private double configEventAppliedCount() {
        Counter counter = meterRegistry.find("monitor.urls.scheduler.config.events")
                .tag("outcome", "applied")
                .counter();
        return counter != null ? counter.count() : 0.0;
    }

    private double staleJobsDiscardedCount() {
        Counter counter = meterRegistry.find("monitor.urls.worker.stale.jobs.discarded").counter();
        return counter != null ? counter.count() : 0.0;
    }

    private double resultsPublishedCount(String outcome) {
        Counter counter = meterRegistry.find("monitor.urls.worker.results.published")
                .tag("outcome", outcome)
                .counter();
        return counter != null ? counter.count() : 0.0;
    }

    private double dlqCount(String reason) {
        Counter counter = meterRegistry.find("monitor.urls.worker.dlq")
                .tag("reason", reason)
                .counter();
        return counter != null ? counter.count() : 0.0;
    }

    private double retryCount(String outcome) {
        Counter counter = meterRegistry.find("monitor.urls.worker.retries")
                .tag("outcome", outcome)
                .counter();
        return counter != null ? counter.count() : 0.0;
    }

    private double configCacheCount(String outcome) {
        Counter counter = meterRegistry.find("monitor.urls.worker.config.cache")
                .tag("outcome", outcome)
                .counter();
        return counter != null ? counter.count() : 0.0;
    }

    private double networkErrorCount() {
        Counter counter = meterRegistry.find("monitor.urls.worker.network.errors").counter();
        return counter != null ? counter.count() : 0.0;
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
            int timeoutMs,
            Map<String, Object> requestConfig) throws Exception {
        Map<String, Object> body = new HashMap<>();
        body.put("name", name);
        body.put("path", path);
        body.put("requestMethod", "GET");
        body.put("intervalSeconds", intervalSeconds);
        body.put("timeoutMs", timeoutMs);
        body.put("expectedStatusCode", 200);
        if (requestConfig != null) {
            body.put("requestConfig", requestConfig);
        }

        HttpResponse<String> resp = send(
                "POST",
                "/api/v1/monitors/" + monitorId + "/requests",
                body,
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
            workerConfigCache.invalidate(reqId);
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
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "worker-pipeline-it-" + UUID.randomUUID());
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

    private List<ConsumerRecord<String, String>> collectRecordsForWindow(
            KafkaConsumer<String, String> consumer,
            Set<String> targetKeys,
            Duration window) {
        List<ConsumerRecord<String, String>> matched = new ArrayList<>();
        long deadline = System.nanoTime() + window.toNanos();
        while (System.nanoTime() < deadline) {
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

    private record CreatedMonitorRequest(UUID id, Instant scheduleAnchorAt) {
    }

    private record SnapshotData(
            List<MonitorRequestScheduleSnapshot> snapshots,
            Map<UUID, Instant> checkpoints) {
    }
}
