package com.example.UrlMonitor.messaging;

import com.example.UrlMonitor.common.ProcessRoleProperties;
import com.example.UrlMonitor.monitor.AesGcmRequestConfigEncryptor;
import com.example.UrlMonitor.monitor.BatchCreateMonitorRequestsDto;
import com.example.UrlMonitor.monitor.CreateMonitorRequest;
import com.example.UrlMonitor.monitor.CreateMonitorRequestDto;
import com.example.UrlMonitor.monitor.Monitor;
import com.example.UrlMonitor.monitor.MonitorProperties;
import com.example.UrlMonitor.monitor.MonitorRepository;
import com.example.UrlMonitor.monitor.MonitorRequest;
import com.example.UrlMonitor.monitor.MonitorRequestRepository;
import com.example.UrlMonitor.monitor.MonitorRequestService;
import com.example.UrlMonitor.monitor.MonitorService;
import com.example.UrlMonitor.monitor.RequestConfig;
import com.example.UrlMonitor.monitor.RequestConfigInput;
import com.example.UrlMonitor.monitor.UpdateMonitorRequest;
import com.example.UrlMonitor.observability.SchedulerMetrics;
import com.example.UrlMonitor.outbox.OutboxEvent;
import com.example.UrlMonitor.outbox.OutboxEventRepository;
import com.example.UrlMonitor.outbox.OutboxPublisher;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.SimpleTransactionStatus;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class OutboxAndKafkaTests {

    private static final String TEST_KEY = Base64.getEncoder()
            .encodeToString("0123456789abcdef0123456789abcdef".getBytes(StandardCharsets.UTF_8));

    private OutboxEventRepository outboxEventRepository;
    private KafkaTemplate<String, String> kafkaTemplate;
    private ObjectMapper objectMapper;
    private ProcessRoleProperties roleProperties;
    private MutableClock clock;
    private OutboxPublisher publisher;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        outboxEventRepository = mock(OutboxEventRepository.class);
        kafkaTemplate = mock(KafkaTemplate.class);
        objectMapper = JsonMapper.builder().build();
        roleProperties = new ProcessRoleProperties();
        roleProperties.setActive(ProcessRoleProperties.Role.OUTBOX);
        clock = new MutableClock(Instant.parse("2026-11-28T22:00:00Z"));
        publisher = new OutboxPublisher(
                outboxEventRepository,
                kafkaTemplate,
                objectMapper,
                roleProperties,
                clock,
                100,
                10,
                1000L,
                60_000L,
                5000L,
                500,
                Duration.ofDays(7)
        );
    }

    @Test
    void transactionalOutboxWriteExcludesSecretsAndPropagatesRollbackOnFailure() {
        MonitorRepository monitorRepository = mock(MonitorRepository.class);
        MonitorRequestRepository monitorRequestRepository = mock(MonitorRequestRepository.class);
        AesGcmRequestConfigEncryptor encryptor = new AesGcmRequestConfigEncryptor(1, "1:" + TEST_KEY);
        MonitorRequestService service = new MonitorRequestService(
                monitorRepository, monitorRequestRepository, outboxEventRepository, encryptor);

        UUID userId = UUID.randomUUID();
        UUID monitorId = UUID.randomUUID();
        UUID requestId = UUID.randomUUID();
        Monitor monitor = new Monitor(userId, "Payments", "https://pay.example.com", true);
        monitor.setId(monitorId);

        when(monitorRepository.findByIdForUpdate(monitorId)).thenReturn(Optional.of(monitor));
        when(monitorRequestRepository.countByMonitorId(monitorId)).thenReturn(0L);
        when(monitorRequestRepository.saveAndFlush(any(MonitorRequest.class))).thenAnswer(inv -> {
            MonitorRequest req = inv.getArgument(0);
            req.setId(requestId);
            return req;
        });

        RequestConfigInput secretConfig = new RequestConfigInput(
                1,
                List.of(new RequestConfigInput.HeaderInput("Authorization", "Bearer super-secret-xyz", false)),
                new RequestConfigInput.BodyInput("application/json", "{\"secret\":\"body-secret-val\"}", true),
                new RequestConfigInput.AuthInput(RequestConfig.AuthType.BEARER, "token-secret", null, null, null, null, null),
                null
        );

        service.createRequest(
                userId,
                monitorId,
                new CreateMonitorRequestDto("Charge", "/charge", "POST", 60, 5000, 200, null, 3, 2, secretConfig, true));

        ArgumentCaptor<OutboxEvent> captor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxEventRepository).save(captor.capture());
        OutboxEvent savedOutbox = captor.getValue();

        assertThat(savedOutbox.getTopic()).isEqualTo(KafkaTopics.MONITOR_CONFIG_EVENTS);
        assertThat(savedOutbox.getAggregateId()).isEqualTo(requestId);
        assertThat(savedOutbox.getAggregateVersion()).isEqualTo(1L);
        assertThat(savedOutbox.getStatus()).isEqualTo(OutboxEvent.STATUS_PENDING);

        String serialized = objectMapper.writeValueAsString(savedOutbox.getPayload());
        assertThat(serialized).doesNotContain("super-secret-xyz", "token-secret", "body-secret-val");

        MonitorConfigEvent roundTripped = objectMapper.readValue(serialized, MonitorConfigEvent.class);
        assertThat(roundTripped.schemaVersion()).isEqualTo(MonitorConfigEvent.CURRENT_SCHEMA_VERSION);
        assertThat(roundTripped.monitorRequestId()).isEqualTo(requestId);
        assertThat(roundTripped.monitorId()).isEqualTo(monitorId);
        assertThat(roundTripped.version()).isEqualTo(1L);
        assertThat(roundTripped.effectiveActive()).isTrue();

        // Failure writing outbox row must propagate exception so Spring rolls back the DB transaction
        when(outboxEventRepository.save(any(OutboxEvent.class)))
                .thenThrow(new IllegalStateException("Simulated DB failure"));

        assertThatThrownBy(() -> service.createRequest(
                userId,
                monitorId,
                new CreateMonitorRequestDto("Charge 2", "/charge2", "GET", 60, 5000, 200, null, 3, 2, null, true)))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    @SuppressWarnings("unchecked")
    void publishesPendingEventsKeyedByMonitorRequestIdAndMarksPublished() {
        UUID reqId = UUID.randomUUID();
        OutboxEvent event = newOutboxEvent(reqId, 1L, MonitorConfigEventType.REQUEST_CREATED);

        when(outboxEventRepository.claimPendingBatch(clock.instant(), 100)).thenReturn(List.of(event));
        when(kafkaTemplate.send(eq(KafkaTopics.MONITOR_CONFIG_EVENTS), eq(reqId.toString()), anyString()))
                .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));

        int published = publisher.pollAndPublish();

        assertThat(published).isEqualTo(1);
        assertThat(event.getStatus()).isEqualTo(OutboxEvent.STATUS_PUBLISHED);
        assertThat(event.getPublishedAt()).isEqualTo(clock.instant());
        assertThat(event.getLastError()).isNull();

        ArgumentCaptor<String> jsonCaptor = ArgumentCaptor.forClass(String.class);
        verify(kafkaTemplate).send(eq(KafkaTopics.MONITOR_CONFIG_EVENTS), eq(reqId.toString()), jsonCaptor.capture());
        MonitorConfigEvent decoded = objectMapper.readValue(jsonCaptor.getValue(), MonitorConfigEvent.class);
        assertThat(decoded.monitorRequestId()).isEqualTo(reqId);
        assertThat(decoded.version()).isEqualTo(1L);
        verify(outboxEventRepository).saveAll(any());
    }

    @Test
    @SuppressWarnings("unchecked")
    void preservesPerAggregateOrderingOnFailureAppliesExponentialBackoffAndFailsAfterTenAttempts() {
        UUID aggA = UUID.randomUUID();
        UUID aggB = UUID.randomUUID();
        OutboxEvent aV1 = newOutboxEvent(aggA, 1L, MonitorConfigEventType.REQUEST_CREATED);
        OutboxEvent aV2 = newOutboxEvent(aggA, 2L, MonitorConfigEventType.REQUEST_UPDATED);
        OutboxEvent bV1 = newOutboxEvent(aggB, 1L, MonitorConfigEventType.REQUEST_CREATED);

        when(outboxEventRepository.claimPendingBatch(any(), anyInt()))
                .thenReturn(List.of(aV1, aV2, bV1));

        CompletableFuture<SendResult<String, String>> failedFuture = new CompletableFuture<>();
        failedFuture.completeExceptionally(new RuntimeException("Broker unavailable\nline2"));
        when(kafkaTemplate.send(eq(KafkaTopics.MONITOR_CONFIG_EVENTS), eq(aggA.toString()), anyString()))
                .thenReturn(failedFuture);
        when(kafkaTemplate.send(eq(KafkaTopics.MONITOR_CONFIG_EVENTS), eq(aggB.toString()), anyString()))
                .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));

        int published = publisher.pollAndPublish();

        // Only aggB is published; aV2 is skipped because aV1 failed
        assertThat(published).isEqualTo(1);
        assertThat(bV1.getStatus()).isEqualTo(OutboxEvent.STATUS_PUBLISHED);
        assertThat(aV2.getStatus()).isEqualTo(OutboxEvent.STATUS_PENDING);
        assertThat(aV2.getRetryCount()).isZero();
        verify(kafkaTemplate, times(1)).send(eq(KafkaTopics.MONITOR_CONFIG_EVENTS), eq(aggA.toString()), anyString());

        // aV1 retry 1: backoff = 1000ms, sanitized error has no newlines
        assertThat(aV1.getStatus()).isEqualTo(OutboxEvent.STATUS_PENDING);
        assertThat(aV1.getRetryCount()).isEqualTo(1);
        assertThat(aV1.getNextAttemptAt()).isEqualTo(clock.instant().plusMillis(1000L));
        assertThat(aV1.getLastError()).doesNotContain("\n").contains("Broker unavailable");

        // Attempts 2..9 stay PENDING with exponential backoff (2s, 4s, 8s, ... capped at 60s)
        for (int attempt = 2; attempt <= 9; attempt++) {
            clock.advanceSeconds(60);
            when(outboxEventRepository.claimPendingBatch(any(), anyInt())).thenReturn(List.of(aV1));
            publisher.pollAndPublish();
            assertThat(aV1.getRetryCount()).isEqualTo(attempt);
            assertThat(aV1.getStatus()).isEqualTo(OutboxEvent.STATUS_PENDING);
            long expectedBackoff = Math.min(1000L << (attempt - 1), 60_000L);
            assertThat(aV1.getNextAttemptAt()).isEqualTo(clock.instant().plusMillis(expectedBackoff));
        }

        // 10th attempt transitions to FAILED
        clock.advanceSeconds(60);
        when(outboxEventRepository.claimPendingBatch(any(), anyInt())).thenReturn(List.of(aV1));
        publisher.pollAndPublish();
        assertThat(aV1.getRetryCount()).isEqualTo(10);
        assertThat(aV1.getStatus()).isEqualTo(OutboxEvent.STATUS_FAILED);
        assertThat(aV1.getPublishedAt()).isNull();
    }

    @Test
    void respectsOutboxRoleSkipsNonPendingDuplicatesAndCleansUpPublishedOlderThanSevenDays() {
        // Non-outbox role skips polling and cleanup
        roleProperties.setActive(ProcessRoleProperties.Role.API);
        assertThat(publisher.pollAndPublish()).isZero();
        assertThat(publisher.cleanupPublishedEvents()).isZero();
        verify(outboxEventRepository, never()).claimPendingBatch(any(), anyInt());
        verify(outboxEventRepository, never()).deletePublishedOlderThan(any(), anyInt());

        // Outbox role skips non-PENDING rows safely
        roleProperties.setActive(ProcessRoleProperties.Role.OUTBOX);
        OutboxEvent alreadyPublished = newOutboxEvent(UUID.randomUUID(), 1L, MonitorConfigEventType.REQUEST_CREATED);
        alreadyPublished.markPublished(clock.instant().minusSeconds(10));
        when(outboxEventRepository.claimPendingBatch(clock.instant(), 100)).thenReturn(List.of(alreadyPublished));

        assertThat(publisher.pollAndPublish()).isZero();
        verify(kafkaTemplate, never()).send(anyString(), anyString(), anyString());

        // 7-day retention cleanup
        Instant expectedCutoff = clock.instant().minus(Duration.ofDays(7));
        when(outboxEventRepository.deletePublishedOlderThan(expectedCutoff, 500)).thenReturn(42);
        int deleted = publisher.cleanupPublishedEvents();
        assertThat(deleted).isEqualTo(42);
        verify(outboxEventRepository).deletePublishedOlderThan(expectedCutoff, 500);
    }

    @Test
    @SuppressWarnings("unchecked")
    void recordsSchedulerMetricsForBacklogSuccessRetryAndFailure() {
        SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
        SchedulerMetrics metrics = new SchedulerMetrics(meterRegistry);
        OutboxPublisher meteredPublisher = new OutboxPublisher(
                outboxEventRepository,
                kafkaTemplate,
                objectMapper,
                roleProperties,
                clock,
                100,
                2,
                1000L,
                60_000L,
                5000L,
                500,
                Duration.ofDays(7),
                null,
                metrics
        );

        UUID okAgg = UUID.randomUUID();
        UUID failAgg = UUID.randomUUID();
        OutboxEvent okEvent = newOutboxEvent(okAgg, 1L, MonitorConfigEventType.REQUEST_CREATED);
        OutboxEvent failEvent = newOutboxEvent(failAgg, 1L, MonitorConfigEventType.REQUEST_CREATED);

        when(outboxEventRepository.claimPendingBatch(any(), anyInt())).thenReturn(List.of(okEvent, failEvent));
        when(outboxEventRepository.countByStatus(OutboxEvent.STATUS_PENDING)).thenReturn(2L, 1L);
        when(kafkaTemplate.send(eq(KafkaTopics.MONITOR_CONFIG_EVENTS), eq(okAgg.toString()), anyString()))
                .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));
        CompletableFuture<SendResult<String, String>> failedFuture = new CompletableFuture<>();
        failedFuture.completeExceptionally(new RuntimeException("Broker down"));
        when(kafkaTemplate.send(eq(KafkaTopics.MONITOR_CONFIG_EVENTS), eq(failAgg.toString()), anyString()))
                .thenReturn(failedFuture);

        // First poll: okEvent -> success, failEvent -> retry
        assertThat(meteredPublisher.pollAndPublish()).isEqualTo(1);
        assertThat(meterRegistry.get("monitor.urls.outbox.publish").tag("outcome", "success").counter().count())
                .isEqualTo(1.0);
        assertThat(meterRegistry.get("monitor.urls.outbox.publish").tag("outcome", "retry").counter().count())
                .isEqualTo(1.0);
        assertThat(meterRegistry.get("monitor.urls.outbox.publish").tag("outcome", "failure").counter().count())
                .isZero();
        assertThat(meterRegistry.get("monitor.urls.outbox.backlog").gauge().value()).isEqualTo(1.0);

        // Second poll (maxAttempts=2): failEvent -> failure
        clock.advanceSeconds(10);
        when(outboxEventRepository.claimPendingBatch(any(), anyInt())).thenReturn(List.of(failEvent));
        when(outboxEventRepository.countByStatus(OutboxEvent.STATUS_PENDING)).thenReturn(1L, 0L);

        assertThat(meteredPublisher.pollAndPublish()).isZero();
        assertThat(meterRegistry.get("monitor.urls.outbox.publish").tag("outcome", "failure").counter().count())
                .isEqualTo(1.0);
        assertThat(meterRegistry.get("monitor.urls.outbox.backlog").gauge().value()).isZero();
    }

    @Test
    @SuppressWarnings("unchecked")
    void handlesInterruptedExceptionWithoutPenalizingRetryAndFlushesCompletedUpdates() throws Exception {
        UUID agg1 = UUID.randomUUID();
        UUID agg2 = UUID.randomUUID();
        UUID agg3 = UUID.randomUUID();
        OutboxEvent e1 = newOutboxEvent(agg1, 1L, MonitorConfigEventType.REQUEST_CREATED);
        OutboxEvent e2 = newOutboxEvent(agg2, 1L, MonitorConfigEventType.REQUEST_CREATED);
        OutboxEvent e3 = newOutboxEvent(agg3, 1L, MonitorConfigEventType.REQUEST_CREATED);

        when(outboxEventRepository.claimPendingBatch(any(), anyInt())).thenReturn(List.of(e1, e2, e3));
        when(kafkaTemplate.send(eq(KafkaTopics.MONITOR_CONFIG_EVENTS), eq(agg1.toString()), anyString()))
                .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));

        CompletableFuture<SendResult<String, String>> interruptedFuture = mock(CompletableFuture.class);
        when(interruptedFuture.get(5000L, java.util.concurrent.TimeUnit.MILLISECONDS))
                .thenThrow(new InterruptedException("Shutdown requested"));
        when(kafkaTemplate.send(eq(KafkaTopics.MONITOR_CONFIG_EVENTS), eq(agg2.toString()), anyString()))
                .thenReturn(interruptedFuture);

        try {
            int published = publisher.pollAndPublish();
            assertThat(published).isEqualTo(1);
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
            assertThat(e1.getStatus()).isEqualTo(OutboxEvent.STATUS_PUBLISHED);
            assertThat(e2.getStatus()).isEqualTo(OutboxEvent.STATUS_PENDING);
            assertThat(e2.getRetryCount()).isZero();
            assertThat(e3.getStatus()).isEqualTo(OutboxEvent.STATUS_PENDING);
            verify(kafkaTemplate, never()).send(eq(KafkaTopics.MONITOR_CONFIG_EVENTS), eq(agg3.toString()), anyString());

            @SuppressWarnings("rawtypes")
            ArgumentCaptor<List> savedCaptor = ArgumentCaptor.forClass(List.class);
            verify(outboxEventRepository).saveAll(savedCaptor.capture());
            assertThat(savedCaptor.getValue()).containsExactly(e1);
        } finally {
            // Clear interrupt flag so subsequent tests on this thread are not affected.
            Thread.interrupted();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void separatesClaimTransactionFromKafkaIoAndWriteTransaction() {
        List<String> timeline = new ArrayList<>();
        PlatformTransactionManager recordingTxManager = new PlatformTransactionManager() {
            @Override
            public TransactionStatus getTransaction(TransactionDefinition definition) {
                timeline.add(definition.isReadOnly() ? "tx-read-start" : "tx-write-start");
                return new SimpleTransactionStatus();
            }

            @Override
            public void commit(TransactionStatus status) {
                timeline.add("tx-commit");
            }

            @Override
            public void rollback(TransactionStatus status) {
                timeline.add("tx-rollback");
            }
        };

        OutboxPublisher txPublisher = new OutboxPublisher(
                outboxEventRepository,
                kafkaTemplate,
                objectMapper,
                roleProperties,
                clock,
                100,
                10,
                1000L,
                60_000L,
                5000L,
                500,
                Duration.ofDays(7),
                recordingTxManager,
                null
        );

        UUID reqId = UUID.randomUUID();
        OutboxEvent event = newOutboxEvent(reqId, 1L, MonitorConfigEventType.REQUEST_CREATED);
        when(outboxEventRepository.claimPendingBatch(any(), anyInt())).thenReturn(List.of(event));
        when(kafkaTemplate.send(eq(KafkaTopics.MONITOR_CONFIG_EVENTS), eq(reqId.toString()), anyString()))
                .thenAnswer(inv -> {
                    timeline.add("kafka-send");
                    return CompletableFuture.completedFuture(mock(SendResult.class));
                });

        txPublisher.pollAndPublish();

        // Claim TX uses read-write mode (PostgreSQL rejects SELECT ... FOR UPDATE in read-only TX),
        // commits before Kafka I/O, and persists publish results in a separate write TX.
        assertThat(timeline).containsExactly(
                "tx-write-start",
                "tx-commit",
                "kafka-send",
                "tx-write-start",
                "tx-commit"
        );
    }

    @Test
    void cleanupPublishedEventsLoopsInBatchesUpToPerRunCap() {
        Instant expectedCutoff = clock.instant().minus(Duration.ofDays(7));
        when(outboxEventRepository.deletePublishedOlderThan(expectedCutoff, 500))
                .thenReturn(500, 500, 17);

        int deleted = publisher.cleanupPublishedEvents();
        assertThat(deleted).isEqualTo(1017);
        verify(outboxEventRepository, times(3)).deletePublishedOlderThan(expectedCutoff, 500);

        // Verify cap of DEFAULT_MAX_CLEANUP_BATCHES (20) when table has huge backlog
        when(outboxEventRepository.deletePublishedOlderThan(expectedCutoff, 500)).thenReturn(500);
        int cappedDeleted = publisher.cleanupPublishedEvents();
        assertThat(cappedDeleted).isEqualTo(500 * OutboxPublisher.DEFAULT_MAX_CLEANUP_BATCHES);
        verify(outboxEventRepository, times(3 + OutboxPublisher.DEFAULT_MAX_CLEANUP_BATCHES))
                .deletePublishedOlderThan(expectedCutoff, 500);
    }

    @Test
    @SuppressWarnings("unchecked")
    void inlineCreateBatchCreateAndDefaultPropagationPersistNonSecretOutboxPayloads() {
        MonitorRepository monitorRepository = mock(MonitorRepository.class);
        MonitorRequestRepository monitorRequestRepository = mock(MonitorRequestRepository.class);
        AesGcmRequestConfigEncryptor encryptor = new AesGcmRequestConfigEncryptor(1, "1:" + TEST_KEY);
        MonitorProperties monitorProperties = new MonitorProperties();

        MonitorService monitorService = new MonitorService(
                monitorRepository, monitorRequestRepository, outboxEventRepository, encryptor, monitorProperties);
        MonitorRequestService requestService = new MonitorRequestService(
                monitorRepository, monitorRequestRepository, outboxEventRepository, encryptor, monitorProperties);

        UUID userId = UUID.randomUUID();
        UUID monitorId = UUID.randomUUID();
        Monitor persistedMonitor = new Monitor(userId, "Payments", "https://pay.example.com", true);
        persistedMonitor.setId(monitorId);

        when(monitorRepository.saveAndFlush(any(Monitor.class))).thenAnswer(inv -> {
            Monitor m = inv.getArgument(0);
            m.setId(monitorId);
            return m;
        });
        when(monitorRepository.findByIdForUpdate(monitorId)).thenReturn(Optional.of(persistedMonitor));
        when(monitorRepository.save(any(Monitor.class))).thenAnswer(inv -> inv.getArgument(0));
        when(monitorRequestRepository.saveAllAndFlush(any())).thenAnswer(inv -> {
            List<MonitorRequest> list = inv.getArgument(0);
            for (MonitorRequest req : list) {
                if (req.getId() == null) {
                    req.setId(UUID.randomUUID());
                }
            }
            return list;
        });

        RequestConfigInput defaultSecretConfig = new RequestConfigInput(
                1,
                List.of(new RequestConfigInput.HeaderInput("Authorization", "Bearer monitor-default-secret", false)),
                null,
                new RequestConfigInput.AuthInput(RequestConfig.AuthType.BEARER, "monitor-bearer-secret", null, null, null, null, null),
                null
        );
        RequestConfigInput childSecretConfig = new RequestConfigInput(
                1,
                List.of(new RequestConfigInput.HeaderInput("X-Api-Key", "child-api-key-secret", true)),
                new RequestConfigInput.BodyInput("application/json", "{\"secret\":\"child-body-secret\"}", true),
                null,
                null
        );

        // 1. Inline MonitorService.createMonitor
        monitorService.createMonitor(
                userId,
                new CreateMonitorRequest(
                        "Payments",
                        "https://pay.example.com",
                        true,
                        120,
                        4000,
                        defaultSecretConfig,
                        false,
                        List.of(new CreateMonitorRequestDto(
                                "Charge", "/charge", "POST", null, null, 200, null, 3, 2, childSecretConfig, true))
                )
        );

        // 2. Batch creation via MonitorRequestService.createRequestsBatch
        when(monitorRequestRepository.findAllByMonitorIdOrderByCreatedAtAsc(monitorId)).thenReturn(List.of());
        requestService.createRequestsBatch(
                userId,
                monitorId,
                new BatchCreateMonitorRequestsDto(List.of(
                        new CreateMonitorRequestDto(
                                "Refund", "/refund", "POST", null, null, 200, null, 3, 2, childSecretConfig, true)
                ))
        );

        // 3. Default propagation via MonitorService.updateMonitor
        MonitorRequest inheritingChild = new MonitorRequest();
        inheritingChild.setId(UUID.randomUUID());
        inheritingChild.setMonitorId(monitorId);
        inheritingChild.setName("Charge");
        inheritingChild.setPath("/charge");
        inheritingChild.setRequestMethod("POST");
        inheritingChild.setIntervalSeconds(120);
        inheritingChild.setTimeoutMs(4000);
        inheritingChild.setScheduleAnchorAt(clock.instant());
        inheritingChild.setVersion(1L);
        inheritingChild.setActive(true);
        inheritingChild.setInheritsMonitorDefaults(true);
        inheritingChild.setInheritsDefaultInterval(true);
        inheritingChild.setInheritsDefaultTimeout(true);
        when(monitorRequestRepository.findAllByMonitorIdOrderByCreatedAtAsc(monitorId))
                .thenReturn(List.of(inheritingChild));

        monitorService.updateMonitor(
                userId,
                monitorId,
                new UpdateMonitorRequest(
                        null,
                        null,
                        null,
                        180,
                        null,
                        new RequestConfigInput(
                                1,
                                List.of(new RequestConfigInput.HeaderInput("Authorization", "Bearer rotated-monitor-secret", false)),
                                null,
                                null,
                                null),
                        null,
                        null,
                        null,
                        null
                )
        );

        ArgumentCaptor<List<OutboxEvent>> batchCaptor = ArgumentCaptor.forClass(List.class);
        verify(outboxEventRepository, times(3)).saveAll(batchCaptor.capture());
        List<OutboxEvent> allSaved = batchCaptor.getAllValues().stream().flatMap(List::stream).toList();
        assertThat(allSaved).hasSize(3);
        for (OutboxEvent event : allSaved) {
            String json = objectMapper.writeValueAsString(event.getPayload());
            assertThat(json).doesNotContain(
                    "monitor-default-secret",
                    "monitor-bearer-secret",
                    "child-api-key-secret",
                    "child-body-secret",
                    "rotated-monitor-secret"
            );
            assertThat(event.getTopic()).isEqualTo(KafkaTopics.MONITOR_CONFIG_EVENTS);
        }
        assertThat(allSaved.get(0).getPayload().eventType()).isEqualTo(MonitorConfigEventType.REQUEST_CREATED);
        assertThat(allSaved.get(1).getPayload().eventType()).isEqualTo(MonitorConfigEventType.REQUEST_CREATED);
        assertThat(allSaved.get(2).getPayload().eventType()).isEqualTo(MonitorConfigEventType.REQUEST_UPDATED);
        assertThat(allSaved.get(2).getPayload().version()).isEqualTo(2L);
        assertThat(allSaved.get(2).getPayload().intervalSeconds()).isEqualTo(180);
    }

    private OutboxEvent newOutboxEvent(UUID monitorRequestId, long version, MonitorConfigEventType type) {
        MonitorConfigEvent payload = new MonitorConfigEvent(
                UUID.randomUUID(),
                type,
                monitorRequestId,
                UUID.randomUUID(),
                version,
                clock.instant(),
                60,
                5000,
                clock.instant(),
                type != MonitorConfigEventType.REQUEST_PAUSED && type != MonitorConfigEventType.REQUEST_DELETED
        );
        OutboxEvent event = OutboxEvent.forMonitorConfig(KafkaTopics.MONITOR_CONFIG_EVENTS, payload, clock.instant());
        event.setId(UUID.randomUUID());
        return event;
    }

    private static final class MutableClock extends Clock {
        private final AtomicReference<Instant> current;

        private MutableClock(Instant initial) {
            this.current = new AtomicReference<>(initial);
        }

        void advanceSeconds(long seconds) {
            current.updateAndGet(instant -> instant.plusSeconds(seconds));
        }

        @Override
        public ZoneOffset getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(java.time.ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return current.get();
        }
    }
}
