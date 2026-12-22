package com.example.UrlMonitor.api;

import com.example.UrlMonitor.auth.JwtTokenProvider;
import com.example.UrlMonitor.incident.IncidentNotificationOutboxEntry;
import com.example.UrlMonitor.incident.IncidentStateMachine;
import com.example.UrlMonitor.messaging.CheckResultEvent;
import com.example.UrlMonitor.messaging.KafkaTopics;
import com.example.UrlMonitor.messaging.NotificationEvent;
import com.example.UrlMonitor.monitor.MonitorRequestRepository;
import com.example.UrlMonitor.monitor.MonitorRequestScheduleSnapshot;
import com.example.UrlMonitor.notification.EmailSender;
import com.example.UrlMonitor.notification.LoggingEmailSender;
import com.example.UrlMonitor.notification.NotificationKafkaClients;
import com.example.UrlMonitor.notification.NotificationLifecycle;
import com.example.UrlMonitor.notification.NotificationLog;
import com.example.UrlMonitor.notification.NotificationLogStore;
import com.example.UrlMonitor.notification.NotificationProperties;
import com.example.UrlMonitor.notification.NotificationRetryConsumer;
import com.example.UrlMonitor.notification.NotificationService;
import com.example.UrlMonitor.observability.NotificationMetrics;
import com.example.UrlMonitor.result.ResultKafkaClients;
import com.example.UrlMonitor.scheduler.SchedulerCheckpointRepository;
import com.example.UrlMonitor.scheduler.SchedulerCoordinator;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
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
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.SendResult;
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
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Timestamp;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class NotificationPipelineIntegrationTests {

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
    private NotificationLifecycle notificationLifecycle;

    @Autowired
    private KafkaListenerEndpointRegistry kafkaListenerEndpointRegistry;

    @Autowired
    private EmailSender emailSender;

    @Autowired
    private NotificationLogStore notificationLogStore;

    @Autowired
    private NotificationKafkaClients notificationKafkaClients;

    @Autowired
    private NotificationProperties notificationProperties;

    @Autowired
    private ResultKafkaClients resultKafkaClients;

    @Autowired
    private NotificationMetrics notificationMetrics;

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
    void smtpIsolationAndLifecycle() {
        assertThat(notificationLifecycle.isRunning()).isTrue();
        assertThat(emailSender).isInstanceOf(LoggingEmailSender.class);
    }

    @Test
    void endToEndIncidentOpenedAndResolvedAndMetrics() throws Exception {
        assertThat(notificationLifecycle.isRunning()).isTrue();
        assertThat(emailSender).isInstanceOf(LoggingEmailSender.class);

        UserSession session = registerVerifyAndLogin("notif-it-e2e-" + UUID.randomUUID() + "@example.com");
        UUID monitorId = createMonitor(
                session.jwt(),
                "Notif E2E Monitor " + UUID.randomUUID(),
                "https://api.example.com"
        );
        UUID requestId = createMonitorRequest(
                session.jwt(), monitorId, "Notif Check", "/health", 2, 2);
        awaitOutboxPublished(requestId, 1L);

        double baseEmailsSent = emailsSentCount();
        long baseLatencyCount = deliveryLatencyCount();

        Instant baseTime = Instant.now().minusSeconds(600).truncatedTo(ChronoUnit.SECONDS);
        Instant t1 = baseTime.plusSeconds(60);
        Instant t2 = baseTime.plusSeconds(120);
        Instant t3 = baseTime.plusSeconds(180);
        Instant t4 = baseTime.plusSeconds(240);

        KafkaTemplate<String, String> resultTemplate = resultKafkaClients.kafkaTemplate();
        sendCheckResult(resultTemplate, failureResult(UUID.randomUUID(), requestId, 503, t1));
        sendCheckResult(resultTemplate, failureResult(UUID.randomUUID(), requestId, 503, t2));

        awaitCondition(
                () -> countIncidentsForRequest(requestId) == 1L,
                "Expected incident to open after 2 failures"
        );
        UUID incidentId = loadSingleIncidentIdForRequest(requestId);

        awaitCondition(
                () -> {
                    NotificationLogRow row = findNotificationLog(incidentId, NotificationLog.TYPE_INCIDENT_OPENED);
                    return row != null && NotificationLog.STATUS_SENT.equals(row.deliveryStatus());
                },
                "Expected INCIDENT_OPENED notification_logs row to reach SENT"
        );

        NotificationLogRow openedLog = findNotificationLog(incidentId, NotificationLog.TYPE_INCIDENT_OPENED);
        assertThat(openedLog).isNotNull();
        assertThat(openedLog.eventId()).isEqualTo(
                IncidentNotificationOutboxEntry.deterministicId(incidentId, NotificationLog.TYPE_INCIDENT_OPENED));
        assertThat(openedLog.userId()).isEqualTo(session.userId());
        assertThat(openedLog.deliveryStatus()).isEqualTo(NotificationLog.STATUS_SENT);
        assertThat(openedLog.attemptCount()).isEqualTo(1);
        assertThat(openedLog.sentAt()).isNotNull();
        assertThat(openedLog.errorMessage()).isNull();
        assertThat(openedLog.nextAttemptAt()).isNull();

        sendCheckResult(resultTemplate, successResult(UUID.randomUUID(), requestId, 200, t3));
        sendCheckResult(resultTemplate, successResult(UUID.randomUUID(), requestId, 200, t4));

        awaitCondition(
                () -> {
                    NotificationLogRow row = findNotificationLog(incidentId, NotificationLog.TYPE_INCIDENT_RESOLVED);
                    return row != null && NotificationLog.STATUS_SENT.equals(row.deliveryStatus());
                },
                "Expected INCIDENT_RESOLVED notification_logs row to reach SENT"
        );

        NotificationLogRow resolvedLog = findNotificationLog(incidentId, NotificationLog.TYPE_INCIDENT_RESOLVED);
        assertThat(resolvedLog).isNotNull();
        assertThat(resolvedLog.eventId()).isEqualTo(
                IncidentNotificationOutboxEntry.deterministicId(incidentId, NotificationLog.TYPE_INCIDENT_RESOLVED));
        assertThat(resolvedLog.userId()).isEqualTo(session.userId());
        assertThat(resolvedLog.deliveryStatus()).isEqualTo(NotificationLog.STATUS_SENT);
        assertThat(resolvedLog.attemptCount()).isEqualTo(1);
        assertThat(resolvedLog.sentAt()).isNotNull();
        assertThat(resolvedLog.errorMessage()).isNull();
        assertThat(resolvedLog.nextAttemptAt()).isNull();

        assertThat(emailsSentCount()).isGreaterThanOrEqualTo(baseEmailsSent + 2.0);
        assertThat(deliveryLatencyCount()).isGreaterThanOrEqualTo(baseLatencyCount + 2L);

        String metricsJwt = jwtTokenProvider.generateToken(UUID.randomUUID(), "notif-metrics@example.com");
        HttpResponse<String> promResp = send("GET", "/actuator/prometheus", null, metricsJwt);
        assertThat(promResp.statusCode()).isEqualTo(200);
        assertThat(promResp.body())
                .contains("monitor_urls_notification_emails_sent_total")
                .contains("monitor_urls_notification_delivery_failures_total")
                .contains("monitor_urls_notification_retries_total")
                .contains("monitor_urls_notification_dead_letter_total")
                .contains("monitor_urls_notification_delivery_latency_seconds");
    }

    @Test
    void idempotentDuplicateEventAndIncidentType() throws Exception {
        assertThat(notificationLifecycle.isRunning()).isTrue();

        UserSession session = registerVerifyAndLogin("notif-it-idemp-" + UUID.randomUUID() + "@example.com");
        UUID monitorId = createMonitor(
                session.jwt(),
                "Notif Idempotency Monitor " + UUID.randomUUID(),
                "https://api.example.com"
        );
        UUID requestId = createMonitorRequest(
                session.jwt(), monitorId, "Idemp Check", "/idemp", 1, 1);
        awaitOutboxPublished(requestId, 1L);

        Instant t1 = Instant.now().minusSeconds(120).truncatedTo(ChronoUnit.SECONDS);
        sendCheckResult(resultKafkaClients.kafkaTemplate(), failureResult(UUID.randomUUID(), requestId, 500, t1));

        awaitCondition(
                () -> countIncidentsForRequest(requestId) == 1L,
                "Expected incident to open after 1 failure"
        );
        UUID incidentId = loadSingleIncidentIdForRequest(requestId);

        awaitCondition(
                () -> {
                    NotificationLogRow row = findNotificationLog(incidentId, NotificationLog.TYPE_INCIDENT_OPENED);
                    return row != null && NotificationLog.STATUS_SENT.equals(row.deliveryStatus());
                },
                "Expected initial INCIDENT_OPENED notification to reach SENT"
        );

        double emailsSentAfterInitial = emailsSentCount();
        UUID originalEventId = IncidentNotificationOutboxEntry.deterministicId(
                incidentId, NotificationLog.TYPE_INCIDENT_OPENED);

        NotificationEvent exactDuplicate = new NotificationEvent(
                originalEventId,
                incidentId,
                requestId,
                session.userId(),
                NotificationLog.TYPE_INCIDENT_OPENED,
                t1,
                1
        );
        NotificationEvent distinctEventIdSameType = new NotificationEvent(
                UUID.randomUUID(),
                incidentId,
                requestId,
                session.userId(),
                NotificationLog.TYPE_INCIDENT_OPENED,
                t1,
                1
        );

        KafkaTemplate<String, String> notifTemplate = notificationKafkaClients.kafkaTemplate();
        notifTemplate.send(
                KafkaTopics.NOTIFICATIONS,
                incidentId.toString(),
                objectMapper.writeValueAsString(exactDuplicate)
        ).get(10, TimeUnit.SECONDS);

        SendResult<String, String> secondSend = notifTemplate.send(
                KafkaTopics.NOTIFICATIONS,
                incidentId.toString(),
                objectMapper.writeValueAsString(distinctEventIdSameType)
        ).get(10, TimeUnit.SECONDS);

        TopicPartition partition = new TopicPartition(
                KafkaTopics.NOTIFICATIONS, secondSend.getRecordMetadata().partition());
        awaitConsumerGroupOffset(
                notificationProperties.getKafkaConsumerGroup(),
                partition,
                secondSend.getRecordMetadata().offset() + 1L
        );

        assertThat(countNotificationLogsForIncident(incidentId)).isEqualTo(1L);
        NotificationLogRow rowAfterReplays = findNotificationLog(incidentId, NotificationLog.TYPE_INCIDENT_OPENED);
        assertThat(rowAfterReplays).isNotNull();
        assertThat(rowAfterReplays.eventId()).isEqualTo(originalEventId);
        assertThat(rowAfterReplays.deliveryStatus()).isEqualTo(NotificationLog.STATUS_SENT);
        assertThat(rowAfterReplays.attemptCount()).isEqualTo(1);
        assertThat(emailsSentCount()).isEqualTo(emailsSentAfterInitial);
    }

    @Test
    void unverifiedUserSkippedAndDeletedEntityFkSkip() throws Exception {
        assertThat(notificationLifecycle.isRunning()).isTrue();

        // Part A: email_verified = false -> SKIPPED, attempt_count = 0, zero EmailSender invocations
        UserSession unverifiedSession = registerVerifyAndLogin("notif-it-unverified-" + UUID.randomUUID() + "@example.com");
        UUID unverifiedMonitorId = createMonitor(
                unverifiedSession.jwt(),
                "Notif Unverified Monitor " + UUID.randomUUID(),
                "https://api.example.com"
        );
        UUID unverifiedReqId = createMonitorRequest(
                unverifiedSession.jwt(), unverifiedMonitorId, "Unverified Check", "/unverified", 1, 1);
        awaitOutboxPublished(unverifiedReqId, 1L);

        jdbcTemplate.update("UPDATE users SET email_verified = FALSE WHERE id = ?", unverifiedSession.userId());
        double emailsSentBeforeUnverified = emailsSentCount();

        Instant t1 = Instant.now().minusSeconds(120).truncatedTo(ChronoUnit.SECONDS);
        sendCheckResult(resultKafkaClients.kafkaTemplate(), failureResult(UUID.randomUUID(), unverifiedReqId, 502, t1));

        awaitCondition(
                () -> countIncidentsForRequest(unverifiedReqId) == 1L,
                "Expected incident to open for unverified user's monitor request"
        );
        UUID unverifiedIncidentId = loadSingleIncidentIdForRequest(unverifiedReqId);

        awaitCondition(
                () -> {
                    NotificationLogRow row = findNotificationLog(unverifiedIncidentId, NotificationLog.TYPE_INCIDENT_OPENED);
                    return row != null && NotificationLog.STATUS_SKIPPED.equals(row.deliveryStatus());
                },
                "Expected SKIPPED notification_logs row for unverified user"
        );

        NotificationLogRow skippedRow = findNotificationLog(unverifiedIncidentId, NotificationLog.TYPE_INCIDENT_OPENED);
        assertThat(skippedRow).isNotNull();
        assertThat(skippedRow.deliveryStatus()).isEqualTo(NotificationLog.STATUS_SKIPPED);
        assertThat(skippedRow.attemptCount()).isZero();
        assertThat(skippedRow.sentAt()).isNull();
        assertThat(emailsSentCount()).isEqualTo(emailsSentBeforeUnverified);

        // Part B: Deleted user/monitor cascade + non-existent incidentId -> 0 notification_logs, 0 DLQ, 0 retry
        try (KafkaConsumer<String, String> dlqConsumer =
                     createTopicConsumerAtEnd(KafkaTopics.NOTIFICATIONS_DLQ, KafkaTopics.NOTIFICATIONS_DLQ_PARTITIONS);
             KafkaConsumer<String, String> retryConsumer =
                     createTopicConsumerAtEnd(KafkaTopics.NOTIFICATIONS_RETRY, KafkaTopics.NOTIFICATIONS_RETRY_PARTITIONS)) {

            UserSession deletedSession = registerVerifyAndLogin("notif-it-deleted-" + UUID.randomUUID() + "@example.com");
            UUID deletedMonitorId = createMonitor(
                    deletedSession.jwt(),
                    "Notif Deleted Monitor " + UUID.randomUUID(),
                    "https://api.example.com"
            );
            UUID deletedReqId = createMonitorRequest(
                    deletedSession.jwt(), deletedMonitorId, "Deleted Check", "/deleted", 1, 1);
            awaitOutboxPublished(deletedReqId, 1L);

            UUID deletedIncidentId = insertIncidentRow(deletedReqId, t1, false, 1);
            // Delete user -> ON DELETE CASCADE wipes monitor, monitor_request, and incident
            jdbcTemplate.update("DELETE FROM users WHERE id = ?", deletedSession.userId());

            NotificationEvent deletedEntityEvent = new NotificationEvent(
                    UUID.randomUUID(),
                    deletedIncidentId,
                    deletedReqId,
                    deletedSession.userId(),
                    NotificationLog.TYPE_INCIDENT_OPENED,
                    t1,
                    1
            );
            UUID nonexistentIncidentId = UUID.randomUUID();
            NotificationEvent nonexistentEvent = new NotificationEvent(
                    UUID.randomUUID(),
                    nonexistentIncidentId,
                    UUID.randomUUID(),
                    UUID.randomUUID(),
                    NotificationLog.TYPE_INCIDENT_OPENED,
                    t1,
                    1
            );

            KafkaTemplate<String, String> notifTemplate = notificationKafkaClients.kafkaTemplate();
            SendResult<String, String> deletedSend = notifTemplate.send(
                    KafkaTopics.NOTIFICATIONS,
                    deletedIncidentId.toString(),
                    objectMapper.writeValueAsString(deletedEntityEvent)
            ).get(10, TimeUnit.SECONDS);

            SendResult<String, String> nonexistentSend = notifTemplate.send(
                    KafkaTopics.NOTIFICATIONS,
                    nonexistentIncidentId.toString(),
                    objectMapper.writeValueAsString(nonexistentEvent)
            ).get(10, TimeUnit.SECONDS);

            awaitConsumerGroupOffset(
                    notificationProperties.getKafkaConsumerGroup(),
                    new TopicPartition(KafkaTopics.NOTIFICATIONS, deletedSend.getRecordMetadata().partition()),
                    deletedSend.getRecordMetadata().offset() + 1L
            );
            awaitConsumerGroupOffset(
                    notificationProperties.getKafkaConsumerGroup(),
                    new TopicPartition(KafkaTopics.NOTIFICATIONS, nonexistentSend.getRecordMetadata().partition()),
                    nonexistentSend.getRecordMetadata().offset() + 1L
            );

            assertThat(countNotificationLogsForIncident(deletedIncidentId)).isZero();
            assertThat(countNotificationLogsForIncident(nonexistentIncidentId)).isZero();

            Set<String> skipKeys = Set.of(deletedIncidentId.toString(), nonexistentIncidentId.toString());
            assertThat(collectRecordsForWindow(dlqConsumer, skipKeys, Duration.ofSeconds(2))).isEmpty();
            assertThat(collectRecordsForWindow(retryConsumer, skipKeys, Duration.ofSeconds(2))).isEmpty();
        }
    }

    @Test
    void malformedPayloadRoutesToDlqWithoutBlockingSibling() throws Exception {
        assertThat(notificationLifecycle.isRunning()).isTrue();

        try (KafkaConsumer<String, String> dlqConsumer =
                     createTopicConsumerAtEnd(KafkaTopics.NOTIFICATIONS_DLQ, KafkaTopics.NOTIFICATIONS_DLQ_PARTITIONS)) {

            UserSession session = registerVerifyAndLogin("notif-it-dlq-" + UUID.randomUUID() + "@example.com");
            UUID monitorId = createMonitor(
                    session.jwt(),
                    "Notif DLQ Monitor " + UUID.randomUUID(),
                    "https://api.example.com"
            );
            UUID requestId = createMonitorRequest(
                    session.jwt(), monitorId, "Healthy Sibling", "/sibling", 1, 1);
            awaitOutboxPublished(requestId, 1L);

            Instant occurredAt = Instant.now().minusSeconds(30).truncatedTo(ChronoUnit.SECONDS);
            UUID siblingIncidentId = insertIncidentRow(requestId, occurredAt, false, 2);

            double baseDlq = deadLetterCount();
            String malformedKey = UUID.randomUUID().toString();
            String malformedPayload = "{malformed-notification-json";
            String missingFieldsKey = UUID.randomUUID().toString();
            String missingFieldsPayload = "{\"eventId\":\"" + UUID.randomUUID() + "\"}";

            NotificationEvent siblingEvent = new NotificationEvent(
                    UUID.randomUUID(),
                    siblingIncidentId,
                    requestId,
                    session.userId(),
                    NotificationLog.TYPE_INCIDENT_OPENED,
                    occurredAt,
                    2
            );

            KafkaTemplate<String, String> notifTemplate = notificationKafkaClients.kafkaTemplate();
            notifTemplate.send(KafkaTopics.NOTIFICATIONS, malformedKey, malformedPayload)
                    .get(10, TimeUnit.SECONDS);
            notifTemplate.send(KafkaTopics.NOTIFICATIONS, missingFieldsKey, missingFieldsPayload)
                    .get(10, TimeUnit.SECONDS);
            notifTemplate.send(
                    KafkaTopics.NOTIFICATIONS,
                    siblingIncidentId.toString(),
                    objectMapper.writeValueAsString(siblingEvent)
            ).get(10, TimeUnit.SECONDS);

            List<ConsumerRecord<String, String>> dlqRecords = pollRecordsByKey(
                    dlqConsumer, Set.of(malformedKey, missingFieldsKey), 2, Duration.ofSeconds(20));
            assertThat(dlqRecords).hasSize(2);

            ConsumerRecord<String, String> malformedDlq = dlqRecords.stream()
                    .filter(r -> malformedKey.equals(r.key()))
                    .findFirst()
                    .orElseThrow();
            assertThat(malformedDlq.value()).isEqualTo(malformedPayload);
            assertThat(headerValue(malformedDlq, NotificationService.HEADER_DLQ_REASON)).isEqualTo("malformed_json");
            assertThat(headerValue(malformedDlq, NotificationService.HEADER_DLQ_ORIGINAL_TOPIC))
                    .isEqualTo(KafkaTopics.NOTIFICATIONS);
            assertThat(headerValue(malformedDlq, NotificationService.HEADER_DLQ_ORIGINAL_PARTITION))
                    .isNotBlank()
                    .matches("\\d+");
            assertThat(headerValue(malformedDlq, NotificationService.HEADER_DLQ_ORIGINAL_OFFSET))
                    .isNotBlank()
                    .matches("\\d+");

            ConsumerRecord<String, String> missingFieldsDlq = dlqRecords.stream()
                    .filter(r -> missingFieldsKey.equals(r.key()))
                    .findFirst()
                    .orElseThrow();
            assertThat(missingFieldsDlq.value()).isEqualTo(missingFieldsPayload);
            assertThat(headerValue(missingFieldsDlq, NotificationService.HEADER_DLQ_REASON))
                    .isEqualTo("missing_required_fields");
            assertThat(headerValue(missingFieldsDlq, NotificationService.HEADER_DLQ_ORIGINAL_TOPIC))
                    .isEqualTo(KafkaTopics.NOTIFICATIONS);

            awaitCondition(
                    () -> {
                        NotificationLogRow row = findNotificationLog(
                                siblingIncidentId, NotificationLog.TYPE_INCIDENT_OPENED);
                        return row != null && NotificationLog.STATUS_SENT.equals(row.deliveryStatus());
                    },
                    "Expected valid sibling NotificationEvent to reach SENT despite poison payloads"
            );

            NotificationLogRow siblingRow = findNotificationLog(
                    siblingIncidentId, NotificationLog.TYPE_INCIDENT_OPENED);
            assertThat(siblingRow).isNotNull();
            assertThat(siblingRow.attemptCount()).isEqualTo(1);
            assertThat(siblingRow.sentAt()).isNotNull();
            assertThat(deadLetterCount()).isGreaterThanOrEqualTo(baseDlq + 2.0);
        }
    }

    @Test
    void stalePendingLeaseTakeover() throws Exception {
        assertThat(notificationLifecycle.isRunning()).isTrue();

        UserSession session = registerVerifyAndLogin("notif-it-lease-" + UUID.randomUUID() + "@example.com");
        UUID monitorId = createMonitor(
                session.jwt(),
                "Notif Lease Monitor " + UUID.randomUUID(),
                "https://api.example.com"
        );
        UUID requestId = createMonitorRequest(
                session.jwt(), monitorId, "Lease Check", "/lease", 2, 1);
        awaitOutboxPublished(requestId, 1L);

        Instant occurredAt = Instant.now().minusSeconds(45).truncatedTo(ChronoUnit.SECONDS);
        UUID incidentId = insertIncidentRow(requestId, occurredAt, false, 2);
        UUID eventId = IncidentNotificationOutboxEntry.deterministicId(
                incidentId, NotificationLog.TYPE_INCIDENT_OPENED);

        jdbcTemplate.update(
                """
                INSERT INTO notification_logs (
                    id, event_id, incident_id, user_id, notification_type,
                    delivery_status, attempt_count, next_attempt_at
                ) VALUES (?, ?, ?, ?, ?, 'PENDING', 1, now() - interval '10 seconds')
                """,
                UUID.randomUUID(),
                eventId,
                incidentId,
                session.userId(),
                NotificationLog.TYPE_INCIDENT_OPENED
        );

        NotificationEvent event = new NotificationEvent(
                eventId,
                incidentId,
                requestId,
                session.userId(),
                NotificationLog.TYPE_INCIDENT_OPENED,
                occurredAt,
                2
        );
        notificationKafkaClients.kafkaTemplate().send(
                KafkaTopics.NOTIFICATIONS,
                incidentId.toString(),
                objectMapper.writeValueAsString(event)
        ).get(10, TimeUnit.SECONDS);

        awaitCondition(
                () -> {
                    NotificationLogRow row = findNotificationLog(incidentId, NotificationLog.TYPE_INCIDENT_OPENED);
                    return row != null && NotificationLog.STATUS_SENT.equals(row.deliveryStatus());
                },
                "Expected expired PENDING lease row to be reclaimed and marked SENT"
        );

        NotificationLogRow reclaimed = findNotificationLog(incidentId, NotificationLog.TYPE_INCIDENT_OPENED);
        assertThat(reclaimed).isNotNull();
        assertThat(reclaimed.deliveryStatus()).isEqualTo(NotificationLog.STATUS_SENT);
        assertThat(reclaimed.attemptCount()).isEqualTo(2);
        assertThat(reclaimed.sentAt()).isNotNull();
        assertThat(reclaimed.errorMessage()).isNull();
        assertThat(reclaimed.nextAttemptAt()).isNull();
    }

    @Test
    void simulatedRetryRecoveryExhaustionAndPermanentFailureAgainstLivePostgresAndKafka() throws Exception {
        UserSession session = registerVerifyAndLogin("notif-it-retry-" + UUID.randomUUID() + "@example.com");
        UUID monitorId = createMonitor(
                session.jwt(),
                "Notif Retry Monitor " + UUID.randomUUID(),
                "https://api.example.com"
        );
        UUID requestIdA = createMonitorRequest(
                session.jwt(), monitorId, "Retry Check A", "/retry-a", 2, 1);
        UUID requestIdB = createMonitorRequest(
                session.jwt(), monitorId, "Retry Check B", "/retry-b", 2, 1);
        UUID requestIdC = createMonitorRequest(
                session.jwt(), monitorId, "Retry Check C", "/retry-c", 2, 1);
        awaitOutboxPublished(requestIdA, 1L);
        awaitOutboxPublished(requestIdB, 1L);
        awaitOutboxPublished(requestIdC, 1L);

        AtomicReference<EmailSender> stubDelegate = new AtomicReference<>(
                ctx -> EmailSender.EmailDeliveryResult.success());
        EmailSender stubSender = ctx -> stubDelegate.get().send(ctx);

        NotificationService testService = new NotificationService(
                notificationLogStore,
                stubSender,
                notificationKafkaClients.kafkaTemplate(),
                notificationProperties,
                objectMapper,
                notificationMetrics,
                Clock.systemUTC()
        );
        List<Long> recordedSleeps = Collections.synchronizedList(new ArrayList<>());
        NotificationRetryConsumer testRetryConsumer = new NotificationRetryConsumer(
                testService,
                notificationProperties,
                Clock.systemUTC(),
                recordedSleeps::add
        );

        MessageListenerContainer retryListenerContainer =
                kafkaListenerEndpointRegistry.getListenerContainer(NotificationRetryConsumer.LISTENER_ID);
        boolean wasRetryRunning = retryListenerContainer != null && retryListenerContainer.isRunning();
        if (wasRetryRunning) {
            CountDownLatch stoppedLatch = new CountDownLatch(1);
            retryListenerContainer.stop(stoppedLatch::countDown);
            assertThat(stoppedLatch.await(15, TimeUnit.SECONDS)).isTrue();
        }

        try (KafkaConsumer<String, String> retryConsumer =
                     createTopicConsumerAtEnd(KafkaTopics.NOTIFICATIONS_RETRY, KafkaTopics.NOTIFICATIONS_RETRY_PARTITIONS);
             KafkaConsumer<String, String> dlqConsumer =
                     createTopicConsumerAtEnd(KafkaTopics.NOTIFICATIONS_DLQ, KafkaTopics.NOTIFICATIONS_DLQ_PARTITIONS)) {

            Instant now = Instant.now().truncatedTo(ChronoUnit.SECONDS);

            // (a) Transient failure -> notifications.retry (x-retry-attempt="1") -> attempt 1 recovery -> SENT
            UUID incidentA = insertIncidentRow(requestIdA, now.minusSeconds(60), false, 2);
            NotificationEvent eventA = new NotificationEvent(
                    UUID.randomUUID(),
                    incidentA,
                    requestIdA,
                    session.userId(),
                    NotificationLog.TYPE_INCIDENT_OPENED,
                    now.minusSeconds(60),
                    2
            );
            stubDelegate.set(ctx -> EmailSender.EmailDeliveryResult.retryableFailure(
                    "smtp_421", "421 Service temporarily unavailable"));

            AtomicBoolean ackA0 = new AtomicBoolean(false);
            testService.handleRecord(
                    new ConsumerRecord<>(
                            KafkaTopics.NOTIFICATIONS,
                            0,
                            0L,
                            incidentA.toString(),
                            objectMapper.writeValueAsString(eventA)
                    ),
                    0,
                    () -> ackA0.set(true)
            );
            assertThat(ackA0.get()).isTrue();

            NotificationLogRow rowAAfterAttempt0 = findNotificationLog(incidentA, NotificationLog.TYPE_INCIDENT_OPENED);
            assertThat(rowAAfterAttempt0).isNotNull();
            assertThat(rowAAfterAttempt0.deliveryStatus()).isEqualTo(NotificationLog.STATUS_FAILED_RETRYABLE);
            assertThat(rowAAfterAttempt0.attemptCount()).isEqualTo(1);
            assertThat(rowAAfterAttempt0.nextAttemptAt()).isNotNull();
            assertThat(rowAAfterAttempt0.errorMessage()).contains("421 Service temporarily unavailable");

            List<ConsumerRecord<String, String>> retryARecords = pollRecordsByKey(
                    retryConsumer, Set.of(incidentA.toString()), 1, Duration.ofSeconds(15));
            assertThat(retryARecords).hasSize(1);
            ConsumerRecord<String, String> retryARecord = retryARecords.getFirst();
            assertThat(headerValue(retryARecord, NotificationService.HEADER_RETRY_ATTEMPT)).isEqualTo("1");
            assertThat(headerValue(retryARecord, NotificationService.HEADER_RETRY_NOT_BEFORE_MS)).isNotBlank();

            stubDelegate.set(ctx -> EmailSender.EmailDeliveryResult.success());
            recordedSleeps.clear();
            AtomicBoolean ackA1 = new AtomicBoolean(false);
            testRetryConsumer.onRetryMessage(retryARecord, () -> ackA1.set(true));
            assertThat(ackA1.get()).isTrue();
            assertThat(recordedSleeps).hasSize(1);
            assertThat(recordedSleeps.getFirst()).isBetween(1L, 10_000L);

            NotificationLogRow rowARecovered = findNotificationLog(incidentA, NotificationLog.TYPE_INCIDENT_OPENED);
            assertThat(rowARecovered).isNotNull();
            assertThat(rowARecovered.deliveryStatus()).isEqualTo(NotificationLog.STATUS_SENT);
            assertThat(rowARecovered.attemptCount()).isEqualTo(2);
            assertThat(rowARecovered.sentAt()).isNotNull();
            assertThat(rowARecovered.errorMessage()).isNull();
            assertThat(rowARecovered.nextAttemptAt()).isNull();

            // (b) Transient exhaustion (0 -> 1 -> 2 -> 3) -> DEAD_LETTER (attempt_count=4) + retry_exhausted DLQ
            UUID incidentB = insertIncidentRow(requestIdB, now.minusSeconds(30), false, 3);
            NotificationEvent eventB = new NotificationEvent(
                    UUID.randomUUID(),
                    incidentB,
                    requestIdB,
                    session.userId(),
                    NotificationLog.TYPE_INCIDENT_OPENED,
                    now.minusSeconds(30),
                    3
            );
            stubDelegate.set(ctx -> EmailSender.EmailDeliveryResult.retryableFailure(
                    "smtp_timeout", "Timed out delivering to " + session.email()));

            recordedSleeps.clear();
            AtomicBoolean ackB0 = new AtomicBoolean(false);
            testService.handleRecord(
                    new ConsumerRecord<>(
                            KafkaTopics.NOTIFICATIONS,
                            0,
                            1L,
                            incidentB.toString(),
                            objectMapper.writeValueAsString(eventB)
                    ),
                    0,
                    () -> ackB0.set(true)
            );
            assertThat(ackB0.get()).isTrue();

            NotificationLogRow rowBAfter0 = findNotificationLog(incidentB, NotificationLog.TYPE_INCIDENT_OPENED);
            assertThat(rowBAfter0).isNotNull();
            assertThat(rowBAfter0.deliveryStatus()).isEqualTo(NotificationLog.STATUS_FAILED_RETRYABLE);
            assertThat(rowBAfter0.attemptCount()).isEqualTo(1);
            assertThat(rowBAfter0.errorMessage()).doesNotContain(session.email());

            for (int expectedAttempt = 1; expectedAttempt <= 3; expectedAttempt++) {
                List<ConsumerRecord<String, String>> retryBRecords = pollRecordsByKey(
                        retryConsumer, Set.of(incidentB.toString()), 1, Duration.ofSeconds(15));
                assertThat(retryBRecords).hasSize(1);
                ConsumerRecord<String, String> retryBRecord = retryBRecords.getFirst();
                assertThat(headerValue(retryBRecord, NotificationService.HEADER_RETRY_ATTEMPT))
                        .isEqualTo(Integer.toString(expectedAttempt));

                AtomicBoolean ackB = new AtomicBoolean(false);
                testRetryConsumer.onRetryMessage(retryBRecord, () -> ackB.set(true));
                assertThat(ackB.get()).isTrue();

                NotificationLogRow rowBAfterStep = findNotificationLog(incidentB, NotificationLog.TYPE_INCIDENT_OPENED);
                assertThat(rowBAfterStep).isNotNull();
                assertThat(rowBAfterStep.attemptCount()).isEqualTo(expectedAttempt + 1);
                if (expectedAttempt < 3) {
                    assertThat(rowBAfterStep.deliveryStatus()).isEqualTo(NotificationLog.STATUS_FAILED_RETRYABLE);
                } else {
                    assertThat(rowBAfterStep.deliveryStatus()).isEqualTo(NotificationLog.STATUS_DEAD_LETTER);
                    assertThat(rowBAfterStep.nextAttemptAt()).isNull();
                    assertThat(rowBAfterStep.errorMessage()).doesNotContain(session.email());
                }
            }
            assertThat(recordedSleeps).hasSize(3);

            List<ConsumerRecord<String, String>> dlqBRecords = pollRecordsByKey(
                    dlqConsumer, Set.of(incidentB.toString()), 1, Duration.ofSeconds(15));
            assertThat(dlqBRecords).hasSize(1);
            ConsumerRecord<String, String> dlqB = dlqBRecords.getFirst();
            assertThat(headerValue(dlqB, NotificationService.HEADER_DLQ_REASON)).isEqualTo("retry_exhausted");
            assertThat(headerValue(dlqB, NotificationService.HEADER_RETRY_ATTEMPT)).isEqualTo("3");
            assertThat(headerValue(dlqB, NotificationService.HEADER_DLQ_ORIGINAL_TOPIC))
                    .isEqualTo(KafkaTopics.NOTIFICATIONS_RETRY);
            assertThat(headerValue(dlqB, NotificationService.HEADER_DLQ_ERROR)).doesNotContain(session.email());

            // (c) Permanent SMTP 5xx failure -> immediate DEAD_LETTER (attempt_count=1) + DLQ without notifications.retry
            UUID incidentC = insertIncidentRow(requestIdC, now.minusSeconds(10), false, 1);
            NotificationEvent eventC = new NotificationEvent(
                    UUID.randomUUID(),
                    incidentC,
                    requestIdC,
                    session.userId(),
                    NotificationLog.TYPE_INCIDENT_OPENED,
                    now.minusSeconds(10),
                    1
            );
            stubDelegate.set(ctx -> EmailSender.EmailDeliveryResult.permanentFailure(
                    "smtp_5xx", "550 User unknown"));

            AtomicBoolean ackC = new AtomicBoolean(false);
            testService.handleRecord(
                    new ConsumerRecord<>(
                            KafkaTopics.NOTIFICATIONS,
                            0,
                            2L,
                            incidentC.toString(),
                            objectMapper.writeValueAsString(eventC)
                    ),
                    0,
                    () -> ackC.set(true)
            );
            assertThat(ackC.get()).isTrue();

            NotificationLogRow rowC = findNotificationLog(incidentC, NotificationLog.TYPE_INCIDENT_OPENED);
            assertThat(rowC).isNotNull();
            assertThat(rowC.deliveryStatus()).isEqualTo(NotificationLog.STATUS_DEAD_LETTER);
            assertThat(rowC.attemptCount()).isEqualTo(1);
            assertThat(rowC.sentAt()).isNull();
            assertThat(rowC.nextAttemptAt()).isNull();
            assertThat(rowC.errorMessage()).isEqualTo("550 User unknown");

            List<ConsumerRecord<String, String>> dlqCRecords = pollRecordsByKey(
                    dlqConsumer, Set.of(incidentC.toString()), 1, Duration.ofSeconds(15));
            assertThat(dlqCRecords).hasSize(1);
            ConsumerRecord<String, String> dlqC = dlqCRecords.getFirst();
            assertThat(headerValue(dlqC, NotificationService.HEADER_DLQ_REASON)).isEqualTo("smtp_5xx");
            assertThat(headerValue(dlqC, NotificationService.HEADER_DLQ_ORIGINAL_TOPIC))
                    .isEqualTo(KafkaTopics.NOTIFICATIONS);
            assertThat(headerValue(dlqC, NotificationService.HEADER_DLQ_ERROR)).isEqualTo("550 User unknown");

            assertThat(collectRecordsForWindow(retryConsumer, Set.of(incidentC.toString()), Duration.ofSeconds(1)))
                    .isEmpty();
        } finally {
            if (wasRetryRunning && !retryListenerContainer.isRunning()) {
                retryListenerContainer.start();
                awaitCondition(
                        retryListenerContainer::isRunning,
                        "Expected NotificationRetryConsumer listener container to restart"
                );
            }
        }
    }

    private UUID insertIncidentRow(UUID requestId, Instant startedAt, boolean isResolved, int failureCount) {
        UUID incidentId = UUID.randomUUID();
        jdbcTemplate.update(
                """
                INSERT INTO incidents (id, monitor_request_id, started_at, resolved_at, is_resolved, failure_count)
                VALUES (?, ?, ?, NULL, ?, ?)
                """,
                incidentId,
                requestId,
                OffsetDateTime.ofInstant(startedAt, ZoneOffset.UTC),
                isResolved,
                failureCount
        );
        return incidentId;
    }

    private NotificationLogRow findNotificationLog(UUID incidentId, String notificationType) {
        List<NotificationLogRow> rows = jdbcTemplate.query(
                """
                SELECT id, event_id, incident_id, user_id, notification_type,
                       delivery_status, attempt_count, error_message, next_attempt_at, sent_at
                FROM notification_logs
                WHERE incident_id = ? AND notification_type = ?
                """,
                (rs, rowNum) -> {
                    Timestamp nextTs = rs.getTimestamp("next_attempt_at");
                    Timestamp sentTs = rs.getTimestamp("sent_at");
                    return new NotificationLogRow(
                            rs.getObject("id", UUID.class),
                            rs.getObject("event_id", UUID.class),
                            rs.getObject("incident_id", UUID.class),
                            rs.getObject("user_id", UUID.class),
                            rs.getString("notification_type"),
                            rs.getString("delivery_status"),
                            rs.getInt("attempt_count"),
                            rs.getString("error_message"),
                            nextTs != null ? nextTs.toInstant() : null,
                            sentTs != null ? sentTs.toInstant() : null
                    );
                },
                incidentId,
                notificationType
        );
        return rows.isEmpty() ? null : rows.getFirst();
    }

    private long countNotificationLogsForIncident(UUID incidentId) {
        Long count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM notification_logs WHERE incident_id = ?",
                Long.class,
                incidentId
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

    private UUID loadSingleIncidentIdForRequest(UUID requestId) {
        List<UUID> ids = jdbcTemplate.queryForList(
                "SELECT id FROM incidents WHERE monitor_request_id = ?",
                UUID.class,
                requestId
        );
        assertThat(ids).hasSize(1);
        return ids.getFirst();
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

    private double emailsSentCount() {
        Counter counter = meterRegistry.find("monitor.urls.notification.emails.sent").counter();
        return counter != null ? counter.count() : 0.0;
    }

    private double deadLetterCount() {
        Counter counter = meterRegistry.find("monitor.urls.notification.dead.letter").counter();
        return counter != null ? counter.count() : 0.0;
    }

    private long deliveryLatencyCount() {
        Timer timer = meterRegistry.find("monitor.urls.notification.delivery.latency").timer();
        return timer != null ? timer.count() : 0L;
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

    private void awaitConsumerGroupOffset(String groupId, TopicPartition tp, long expectedMinOffset) throws Exception {
        String bootstrapServers = environment.getProperty("spring.kafka.bootstrap-servers", "localhost:9092");
        try (AdminClient admin = AdminClient.create(
                Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers))) {
            awaitCondition(
                    () -> {
                        try {
                            Map<TopicPartition, OffsetAndMetadata> offsets = admin
                                    .listConsumerGroupOffsets(groupId)
                                    .partitionsToOffsetAndMetadata()
                                    .get(5, TimeUnit.SECONDS);
                            OffsetAndMetadata meta = offsets.get(tp);
                            return meta != null && meta.offset() >= expectedMinOffset;
                        } catch (Exception ex) {
                            return false;
                        }
                    },
                    "Timed out waiting for consumer group " + groupId
                            + " to commit offset >= " + expectedMinOffset + " on " + tp
            );
        }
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
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "notification-it-" + UUID.randomUUID());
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
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(200));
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

    private record UserSession(UUID userId, String email, String jwt) {
    }

    private record NotificationLogRow(
            UUID id,
            UUID eventId,
            UUID incidentId,
            UUID userId,
            String notificationType,
            String deliveryStatus,
            int attemptCount,
            String errorMessage,
            Instant nextAttemptAt,
            Instant sentAt) {
    }

    private record SnapshotData(
            List<MonitorRequestScheduleSnapshot> snapshots,
            Map<UUID, Instant> checkpoints) {
    }
}
