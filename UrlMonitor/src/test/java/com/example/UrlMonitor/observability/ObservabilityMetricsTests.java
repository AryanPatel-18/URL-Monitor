package com.example.UrlMonitor.observability;

import com.example.UrlMonitor.messaging.CheckDueEvent;
import com.example.UrlMonitor.messaging.CheckResultEvent;
import com.example.UrlMonitor.messaging.KafkaTopics;
import com.example.UrlMonitor.messaging.NotificationEvent;
import com.example.UrlMonitor.monitor.Monitor;
import com.example.UrlMonitor.monitor.MonitorExecutionTarget;
import com.example.UrlMonitor.monitor.MonitorProperties;
import com.example.UrlMonitor.monitor.MonitorRequest;
import com.example.UrlMonitor.monitor.MonitorRequestRepository;
import com.example.UrlMonitor.monitor.MonitorRepository;
import com.example.UrlMonitor.monitor.MonitorTestAllResponse;
import com.example.UrlMonitor.monitor.MonitorTestAllService;
import com.example.UrlMonitor.notification.EmailSender;
import com.example.UrlMonitor.notification.NotificationKafkaClients;
import com.example.UrlMonitor.notification.NotificationKafkaConfig;
import com.example.UrlMonitor.notification.NotificationLog;
import com.example.UrlMonitor.notification.NotificationLogStore;
import com.example.UrlMonitor.notification.NotificationProperties;
import com.example.UrlMonitor.notification.NotificationService;
import com.example.UrlMonitor.result.ResultKafkaClients;
import com.example.UrlMonitor.result.ResultKafkaConfig;
import com.example.UrlMonitor.result.ResultProperties;
import com.example.UrlMonitor.scheduler.SchedulerKafkaConfig;
import com.example.UrlMonitor.scheduler.SchedulerProperties;
import com.example.UrlMonitor.worker.HttpCheckExecutor;
import com.example.UrlMonitor.worker.WorkerKafkaClients;
import com.example.UrlMonitor.worker.WorkerKafkaConfig;
import com.example.UrlMonitor.worker.WorkerProperties;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.composite.CompositeMeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.MicrometerConsumerListener;
import org.springframework.kafka.core.MicrometerProducerListener;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.SendResult;
import tools.jackson.databind.ObjectMapper;

import java.lang.reflect.Method;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

class ObservabilityMetricsTests {

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
    private static final Set<String> FORBIDDEN_HIGH_CARDINALITY_TAGS = Set.of(
            "monitorId",
            "monitor_id",
            "monitorRequestId",
            "monitor_request_id",
            "url",
            "executionId",
            "execution_id",
            "userId",
            "user_id",
            "email"
    );

    @Test
    void kafkaConfigListenersBindConsumerAndProducerMicrometerListeners() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        @SuppressWarnings("unchecked")
        ObjectProvider<MeterRegistry> provider = mock(ObjectProvider.class);
        when(provider.getIfAvailable()).thenReturn(registry);

        // 1. SchedulerKafkaConfig (consumer + producer)
        SchedulerKafkaConfig schedulerConfig = new SchedulerKafkaConfig(provider);
        DefaultKafkaConsumerFactory<String, String> schedulerConsumer =
                (DefaultKafkaConsumerFactory<String, String>) schedulerConfig.schedulerConsumerFactory(
                        "localhost:9092", new SchedulerProperties());
        assertThat(schedulerConsumer.getListeners())
                .anySatisfy(l -> assertThat(l).isInstanceOf(MicrometerConsumerListener.class));

        DefaultKafkaProducerFactory<String, String> schedulerProducer =
                (DefaultKafkaProducerFactory<String, String>) schedulerConfig.schedulerProducerFactory(
                        "localhost:9092");
        assertThat(schedulerProducer.getListeners())
                .anySatisfy(l -> assertThat(l).isInstanceOf(MicrometerProducerListener.class));
        verifyProducerMetricsRegistered(schedulerProducer, registry, "scheduler");

        // 2. WorkerKafkaConfig (WR-01 isolation + producer + primary/retry consumers)
        assertWr01Isolation(WorkerKafkaConfig.class);
        WorkerKafkaConfig workerConfig = new WorkerKafkaConfig(provider);
        WorkerProperties workerProps = new WorkerProperties();
        WorkerKafkaClients workerClients = workerConfig.workerKafkaClients("localhost:9092");
        try {
            DefaultKafkaProducerFactory<?, ?> workerProducer =
                    (DefaultKafkaProducerFactory<?, ?>) workerClients.kafkaTemplate().getProducerFactory();
            assertThat(workerProducer.getListeners())
                    .anySatisfy(l -> assertThat(l).isInstanceOf(MicrometerProducerListener.class));
            verifyProducerMetricsRegistered(workerProducer, registry, "worker");
        } finally {
            workerClients.close();
        }
        ConcurrentKafkaListenerContainerFactory<String, String> workerListenerFactory =
                workerConfig.workerKafkaListenerContainerFactory("localhost:9092", workerProps);
        assertThat(((DefaultKafkaConsumerFactory<?, ?>) workerListenerFactory.getConsumerFactory()).getListeners())
                .anySatisfy(l -> assertThat(l).isInstanceOf(MicrometerConsumerListener.class));

        ConcurrentKafkaListenerContainerFactory<String, String> workerRetryFactory =
                workerConfig.workerRetryKafkaListenerContainerFactory("localhost:9092", workerProps);
        assertThat(((DefaultKafkaConsumerFactory<?, ?>) workerRetryFactory.getConsumerFactory()).getListeners())
                .anySatisfy(l -> assertThat(l).isInstanceOf(MicrometerConsumerListener.class));

        // 3. ResultKafkaConfig (WR-01 isolation + producer + consumer)
        assertWr01Isolation(ResultKafkaConfig.class);
        ResultKafkaConfig resultConfig = new ResultKafkaConfig(provider);
        ResultKafkaClients resultClients = resultConfig.resultKafkaClients("localhost:9092");
        try {
            DefaultKafkaProducerFactory<?, ?> resultProducer =
                    (DefaultKafkaProducerFactory<?, ?>) resultClients.kafkaTemplate().getProducerFactory();
            assertThat(resultProducer.getListeners())
                    .anySatisfy(l -> assertThat(l).isInstanceOf(MicrometerProducerListener.class));
            verifyProducerMetricsRegistered(resultProducer, registry, "result");
        } finally {
            resultClients.close();
        }
        ConcurrentKafkaListenerContainerFactory<String, String> resultListenerFactory =
                resultConfig.resultKafkaListenerContainerFactory("localhost:9092", new ResultProperties());
        assertThat(((DefaultKafkaConsumerFactory<?, ?>) resultListenerFactory.getConsumerFactory()).getListeners())
                .anySatisfy(l -> assertThat(l).isInstanceOf(MicrometerConsumerListener.class));

        // 4. NotificationKafkaConfig (WR-01 isolation + producer + primary/retry consumers)
        assertWr01Isolation(NotificationKafkaConfig.class);
        NotificationKafkaConfig notificationConfig = new NotificationKafkaConfig(provider);
        NotificationProperties notificationProps = new NotificationProperties();
        NotificationKafkaClients notificationClients =
                notificationConfig.notificationKafkaClients("localhost:9092");
        try {
            DefaultKafkaProducerFactory<?, ?> notificationProducer =
                    (DefaultKafkaProducerFactory<?, ?>) notificationClients.kafkaTemplate().getProducerFactory();
            assertThat(notificationProducer.getListeners())
                    .anySatisfy(l -> assertThat(l).isInstanceOf(MicrometerProducerListener.class));
            verifyProducerMetricsRegistered(notificationProducer, registry, "notification");
        } finally {
            notificationClients.close();
        }
        ConcurrentKafkaListenerContainerFactory<String, String> notificationListenerFactory =
                notificationConfig.notificationKafkaListenerContainerFactory("localhost:9092", notificationProps);
        assertThat(((DefaultKafkaConsumerFactory<?, ?>) notificationListenerFactory.getConsumerFactory())
                .getListeners())
                .anySatisfy(l -> assertThat(l).isInstanceOf(MicrometerConsumerListener.class));

        ConcurrentKafkaListenerContainerFactory<String, String> notificationRetryFactory =
                notificationConfig.notificationRetryKafkaListenerContainerFactory("localhost:9092", notificationProps);
        assertThat(((DefaultKafkaConsumerFactory<?, ?>) notificationRetryFactory.getConsumerFactory())
                .getListeners())
                .anySatisfy(l -> assertThat(l).isInstanceOf(MicrometerConsumerListener.class));

        // 5. Public no-arg constructors remain valid and attach zero listeners when MeterRegistry is absent
        SchedulerKafkaConfig noArgScheduler = new SchedulerKafkaConfig();
        assertThat(((DefaultKafkaConsumerFactory<?, ?>) noArgScheduler.schedulerConsumerFactory(
                "localhost:9092", new SchedulerProperties())).getListeners()).isEmpty();
        assertThat(((DefaultKafkaProducerFactory<?, ?>) noArgScheduler.schedulerProducerFactory(
                "localhost:9092")).getListeners()).isEmpty();
    }

    @Test
    void kafkaConfigPropagatesSaslSslPropertiesAndPreservesRoleOverrides() {
        String jaasConfig = "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"u\" password=\"p\";";
        KafkaProperties kafkaProperties = new KafkaProperties();
        kafkaProperties.setBootstrapServers(List.of("ignored-bootstrap:9092"));
        kafkaProperties.getSecurity().setProtocol("SASL_SSL");
        kafkaProperties.getProperties().put(SaslConfigs.SASL_MECHANISM, "PLAIN");
        kafkaProperties.getProperties().put(SaslConfigs.SASL_JAAS_CONFIG, jaasConfig);
        kafkaProperties.getProducer().setAcks("0");
        kafkaProperties.getConsumer().setEnableAutoCommit(true);
        kafkaProperties.getConsumer().setGroupId("global-group-must-not-override");

        @SuppressWarnings("unchecked")
        ObjectProvider<MeterRegistry> meterProvider = mock(ObjectProvider.class);
        when(meterProvider.getIfAvailable()).thenReturn(null);
        @SuppressWarnings("unchecked")
        ObjectProvider<KafkaProperties> kafkaPropsProvider = mock(ObjectProvider.class);
        when(kafkaPropsProvider.getIfAvailable()).thenReturn(kafkaProperties);

        String bootstrap = "managed-kafka:9093";

        // 1. SchedulerKafkaConfig (consumer + producer)
        SchedulerKafkaConfig schedulerConfig = new SchedulerKafkaConfig(meterProvider, kafkaPropsProvider);
        SchedulerProperties schedulerProps = new SchedulerProperties();
        assertSaslSslConsumerProps(
                schedulerConfig.schedulerConsumerFactory(bootstrap, schedulerProps).getConfigurationProperties(),
                bootstrap,
                schedulerProps.getKafkaConsumerGroup(),
                jaasConfig
        );
        assertSaslSslProducerProps(
                schedulerConfig.schedulerProducerFactory(bootstrap).getConfigurationProperties(),
                bootstrap,
                jaasConfig
        );

        // 2. WorkerKafkaConfig (WR-01 + producer + main consumer + retry consumer)
        assertWr01Isolation(WorkerKafkaConfig.class);
        WorkerKafkaConfig workerConfig = new WorkerKafkaConfig(meterProvider, kafkaPropsProvider);
        WorkerProperties workerProps = new WorkerProperties();
        WorkerKafkaClients workerClients = workerConfig.workerKafkaClients(bootstrap);
        try {
            assertSaslSslProducerProps(
                    workerClients.kafkaTemplate().getProducerFactory().getConfigurationProperties(),
                    bootstrap,
                    jaasConfig
            );
        } finally {
            workerClients.close();
        }
        Map<String, Object> workerMainConsumerProps = workerConfig
                .workerKafkaListenerContainerFactory(bootstrap, workerProps)
                .getConsumerFactory()
                .getConfigurationProperties();
        assertSaslSslConsumerProps(workerMainConsumerProps, bootstrap, workerProps.getKafkaConsumerGroup(), jaasConfig);
        assertThat(workerMainConsumerProps).containsEntry(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 50);

        Map<String, Object> workerRetryConsumerProps = workerConfig
                .workerRetryKafkaListenerContainerFactory(bootstrap, workerProps)
                .getConsumerFactory()
                .getConfigurationProperties();
        assertSaslSslConsumerProps(
                workerRetryConsumerProps, bootstrap, workerProps.getKafkaConsumerGroup() + "-retry", jaasConfig);
        assertThat(workerRetryConsumerProps).containsEntry(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 3);

        // 3. ResultKafkaConfig (WR-01 + producer + consumer)
        assertWr01Isolation(ResultKafkaConfig.class);
        ResultKafkaConfig resultConfig = new ResultKafkaConfig(meterProvider, kafkaPropsProvider);
        ResultProperties resultProps = new ResultProperties();
        ResultKafkaClients resultClients = resultConfig.resultKafkaClients(bootstrap);
        try {
            assertSaslSslProducerProps(
                    resultClients.kafkaTemplate().getProducerFactory().getConfigurationProperties(),
                    bootstrap,
                    jaasConfig
            );
        } finally {
            resultClients.close();
        }
        Map<String, Object> resultConsumerProps = resultConfig
                .resultKafkaListenerContainerFactory(bootstrap, resultProps)
                .getConsumerFactory()
                .getConfigurationProperties();
        assertSaslSslConsumerProps(resultConsumerProps, bootstrap, resultProps.getKafkaConsumerGroup(), jaasConfig);
        assertThat(resultConsumerProps).containsEntry(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, resultProps.getBatchSize());

        // 4. NotificationKafkaConfig (WR-01 + producer + main consumer + retry consumer)
        assertWr01Isolation(NotificationKafkaConfig.class);
        NotificationKafkaConfig notificationConfig = new NotificationKafkaConfig(meterProvider, kafkaPropsProvider);
        NotificationProperties notificationProps = new NotificationProperties();
        NotificationKafkaClients notificationClients = notificationConfig.notificationKafkaClients(bootstrap);
        try {
            assertSaslSslProducerProps(
                    notificationClients.kafkaTemplate().getProducerFactory().getConfigurationProperties(),
                    bootstrap,
                    jaasConfig
            );
        } finally {
            notificationClients.close();
        }
        Map<String, Object> notificationMainConsumerProps = notificationConfig
                .notificationKafkaListenerContainerFactory(bootstrap, notificationProps)
                .getConsumerFactory()
                .getConfigurationProperties();
        assertSaslSslConsumerProps(
                notificationMainConsumerProps, bootstrap, notificationProps.getKafkaConsumerGroup(), jaasConfig);
        assertThat(notificationMainConsumerProps)
                .containsEntry(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, notificationProps.getMaxPollRecords());

        Map<String, Object> notificationRetryConsumerProps = notificationConfig
                .notificationRetryKafkaListenerContainerFactory(bootstrap, notificationProps)
                .getConsumerFactory()
                .getConfigurationProperties();
        assertSaslSslConsumerProps(
                notificationRetryConsumerProps,
                bootstrap,
                notificationProps.getKafkaConsumerGroup() + "-retry",
                jaasConfig
        );
        assertThat(notificationRetryConsumerProps)
                .containsEntry(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, notificationProps.getRetryMaxPollRecords());

        // 5. Public no-arg constructors remain functional with zero KafkaProperties dependency
        assertThat(new WorkerKafkaConfig().workerKafkaListenerContainerFactory(bootstrap, workerProps)
                .getConsumerFactory().getConfigurationProperties())
                .doesNotContainKey(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG)
                .containsEntry(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        assertThat(new ResultKafkaConfig().resultKafkaListenerContainerFactory(bootstrap, resultProps)
                .getConsumerFactory().getConfigurationProperties())
                .doesNotContainKey(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG)
                .containsEntry(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        assertThat(new NotificationKafkaConfig().notificationKafkaListenerContainerFactory(bootstrap, notificationProps)
                .getConsumerFactory().getConfigurationProperties())
                .doesNotContainKey(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG)
                .containsEntry(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
    }

    @Test
    void notificationSkippedMetricIncrementsOnUnverifiedAndDeletedPathsOnly() throws Exception {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        NotificationMetrics metrics = new NotificationMetrics(registry);
        NotificationLogStore logStore = mock(NotificationLogStore.class);
        EmailSender emailSender = mock(EmailSender.class);
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, String> kafkaTemplate = mock(KafkaTemplate.class);
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));

        Clock fixedClock = Clock.fixed(Instant.parse("2026-12-08T00:00:00Z"), ZoneOffset.UTC);
        NotificationService service = new NotificationService(
                logStore,
                emailSender,
                kafkaTemplate,
                new NotificationProperties(),
                OBJECT_MAPPER,
                metrics,
                fixedClock
        );

        // 1. Unverified user -> SKIPPED (increments skipped to 1)
        NotificationEvent unverifiedSkipped = sampleEvent();
        when(logStore.loadContext(unverifiedSkipped))
                .thenReturn(Optional.of(sampleContext(unverifiedSkipped, false)));
        when(logStore.recordSkippedUnverified(unverifiedSkipped))
                .thenReturn(NotificationLogStore.SkipOutcome.SKIPPED);
        service.handleRecord(recordFor(unverifiedSkipped), 0, mock(Acknowledgment.class));
        assertThat(registry.get("monitor.urls.notification.skipped").counter().count()).isEqualTo(1.0);

        // 2. Unverified user -> DELETED_ENTITY (increments skipped to 2)
        NotificationEvent unverifiedDeleted = sampleEvent();
        when(logStore.loadContext(unverifiedDeleted))
                .thenReturn(Optional.of(sampleContext(unverifiedDeleted, false)));
        when(logStore.recordSkippedUnverified(unverifiedDeleted))
                .thenReturn(NotificationLogStore.SkipOutcome.DELETED_ENTITY);
        service.handleRecord(recordFor(unverifiedDeleted), 0, mock(Acknowledgment.class));
        assertThat(registry.get("monitor.urls.notification.skipped").counter().count()).isEqualTo(2.0);

        // 3. Missing/deleted incident context -> increments skipped to 3
        NotificationEvent missingCtx = sampleEvent();
        when(logStore.loadContext(missingCtx)).thenReturn(Optional.empty());
        service.handleRecord(recordFor(missingCtx), 0, mock(Acknowledgment.class));
        assertThat(registry.get("monitor.urls.notification.skipped").counter().count()).isEqualTo(3.0);

        // 4. Verified user but FK deleted during claim -> increments skipped to 4
        NotificationEvent fkDeleted = sampleEvent();
        when(logStore.loadContext(fkDeleted)).thenReturn(Optional.of(sampleContext(fkDeleted, true)));
        when(logStore.claimForDelivery(fkDeleted, 45L))
                .thenReturn(NotificationLogStore.ClaimResult.deletedEntity());
        service.handleRecord(recordFor(fkDeleted), 0, mock(Acknowledgment.class));
        assertThat(registry.get("monitor.urls.notification.skipped").counter().count()).isEqualTo(4.0);

        // 5. Idempotent ALREADY_TERMINAL replays (claim & unverified) MUST NOT increment skipped
        for (String terminal : List.of(
                NotificationLog.STATUS_SENT,
                NotificationLog.STATUS_DEAD_LETTER,
                NotificationLog.STATUS_SKIPPED)) {
            NotificationEvent duplicate = sampleEvent();
            when(logStore.loadContext(duplicate)).thenReturn(Optional.of(sampleContext(duplicate, true)));
            when(logStore.claimForDelivery(duplicate, 45L))
                    .thenReturn(NotificationLogStore.ClaimResult.alreadyTerminal(terminal));
            service.handleRecord(recordFor(duplicate), 0, mock(Acknowledgment.class));
        }
        NotificationEvent duplicateUnverified = sampleEvent();
        when(logStore.loadContext(duplicateUnverified))
                .thenReturn(Optional.of(sampleContext(duplicateUnverified, false)));
        when(logStore.recordSkippedUnverified(duplicateUnverified))
                .thenReturn(NotificationLogStore.SkipOutcome.ALREADY_TERMINAL);
        service.handleRecord(recordFor(duplicateUnverified), 0, mock(Acknowledgment.class));
        assertThat(registry.get("monitor.urls.notification.skipped").counter().count()).isEqualTo(4.0);

        // 6. Conflicting eventId routes to DLQ without incrementing skipped
        NotificationEvent conflicting = sampleEvent();
        when(logStore.loadContext(conflicting)).thenReturn(Optional.of(sampleContext(conflicting, false)));
        when(logStore.recordSkippedUnverified(conflicting))
                .thenReturn(NotificationLogStore.SkipOutcome.CONFLICTING_EVENT_ID);
        service.handleRecord(recordFor(conflicting), 0, mock(Acknowledgment.class));

        assertThat(registry.get("monitor.urls.notification.skipped").counter().count()).isEqualTo(4.0);
        assertThat(registry.get("monitor.urls.notification.dead.letter").counter().count()).isEqualTo(1.0);
        verify(emailSender, never()).send(any());
    }

    @Test
    void monitorTestAllServiceRecordsExecutionAndDurationMetrics() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        PrometheusMeterRegistry prometheusRegistry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        CompositeMeterRegistry compositeRegistry = new CompositeMeterRegistry();
        compositeRegistry.add(registry);
        compositeRegistry.add(prometheusRegistry);

        @SuppressWarnings("unchecked")
        ObjectProvider<MeterRegistry> provider = mock(ObjectProvider.class);
        when(provider.getIfAvailable()).thenReturn(compositeRegistry);

        MonitorRepository monitorRepository = mock(MonitorRepository.class);
        MonitorRequestRepository monitorRequestRepository = mock(MonitorRequestRepository.class);
        HttpCheckExecutor executor = mock(HttpCheckExecutor.class);
        MonitorProperties properties = new MonitorProperties();

        MonitorTestAllService service = new MonitorTestAllService(
                monitorRepository,
                monitorRequestRepository,
                null,
                executor,
                properties,
                provider
        );

        UUID userId = UUID.randomUUID();
        UUID monitorId = UUID.randomUUID();
        Monitor monitor = new Monitor(userId, "Core API", "https://api.example.com", true);
        monitor.setId(monitorId);
        monitor.setUpdatedAt(Instant.parse("2026-12-08T00:00:00Z"));

        when(monitorRepository.findById(monitorId)).thenReturn(Optional.of(monitor));

        // 1. Empty endpoint set -> outcome=empty
        when(monitorRequestRepository.findAllByMonitorIdOrderByCreatedAtAsc(monitorId)).thenReturn(List.of());
        MonitorTestAllResponse emptyResp = service.testAll(userId, monitorId, false);
        assertThat(emptyResp.totalEndpoints()).isZero();
        assertThat(registry.get("monitor.urls.testall.executions").tag("outcome", "empty").counter().count())
                .isEqualTo(1.0);
        assertThat(registry.get("monitor.urls.testall.duration").timer().count()).isEqualTo(1L);

        // 2. All endpoints succeed -> outcome=success
        MonitorRequest ep1 = buildRequest(monitorId, "Health", "/health");
        MonitorRequest ep2 = buildRequest(monitorId, "Ready", "/ready");
        when(monitorRequestRepository.findAllByMonitorIdOrderByCreatedAtAsc(monitorId))
                .thenReturn(List.of(ep1, ep2));
        when(executor.execute(any(CheckDueEvent.class), any(MonitorExecutionTarget.class)))
                .thenAnswer(inv -> {
                    CheckDueEvent ev = inv.getArgument(0);
                    return CompletableFuture.completedFuture(new CheckResultEvent(
                            ev.executionId(), ev.monitorRequestId(), true, 200, 12L, null, null,
                            Instant.now(), Instant.now()));
                });

        MonitorTestAllResponse successResp = service.testAll(userId, monitorId, false);
        assertThat(successResp.totalEndpoints()).isEqualTo(2);
        assertThat(successResp.passedCount()).isEqualTo(2);
        assertThat(successResp.failedCount()).isZero();
        assertThat(registry.get("monitor.urls.testall.executions").tag("outcome", "success").counter().count())
                .isEqualTo(1.0);
        assertThat(registry.get("monitor.urls.testall.duration").timer().count()).isEqualTo(2L);

        // 3. Partial failure -> outcome=partial_failure
        when(executor.execute(any(CheckDueEvent.class), any(MonitorExecutionTarget.class)))
                .thenAnswer(inv -> {
                    CheckDueEvent ev = inv.getArgument(0);
                    boolean ok = ev.monitorRequestId().equals(ep1.getId());
                    return CompletableFuture.completedFuture(new CheckResultEvent(
                            ev.executionId(), ev.monitorRequestId(), ok, ok ? 200 : 503, 18L,
                            ok ? null : "HTTP_STATUS", ok ? null : "Expected 200",
                            Instant.now(), Instant.now()));
                });

        MonitorTestAllResponse partialResp = service.testAll(userId, monitorId, false);
        assertThat(partialResp.totalEndpoints()).isEqualTo(2);
        assertThat(partialResp.passedCount()).isEqualTo(1);
        assertThat(partialResp.failedCount()).isEqualTo(1);
        assertThat(registry.get("monitor.urls.testall.executions").tag("outcome", "partial_failure").counter().count())
                .isEqualTo(1.0);

        Timer durationTimer = registry.get("monitor.urls.testall.duration").timer();
        assertThat(durationTimer.count()).isEqualTo(3L);
        assertThat(durationTimer.totalTime(TimeUnit.NANOSECONDS)).isPositive();
        assertThat(prometheusRegistry.scrape())
                .contains("monitor_urls_testall_duration_seconds_bucket");
        prometheusRegistry.close();

        // M-1 zero-persistence invariant: read-only repository queries only
        verify(monitorRepository, times(3)).findById(monitorId);
        verify(monitorRequestRepository, times(3)).findAllByMonitorIdOrderByCreatedAtAsc(monitorId);
        verifyNoMoreInteractions(monitorRepository, monitorRequestRepository);

        // Bounded tag verification
        for (Meter meter : registry.getMeters()) {
            assertThat(meter.getId().getName()).startsWith("monitor.urls.testall.");
            for (Tag tag : meter.getId().getTags()) {
                assertThat(FORBIDDEN_HIGH_CARDINALITY_TAGS).doesNotContain(tag.getKey());
            }
        }
    }

    private static void verifyProducerMetricsRegistered(
            DefaultKafkaProducerFactory<?, ?> producerFactory,
            SimpleMeterRegistry registry,
            String expectedRole) {
        try {
            try (Producer<?, ?> ignored = producerFactory.createProducer()) {
                assertThat(registry.find("kafka.producer.record.send.total")
                        .tag("kafka_role", expectedRole)
                        .meter()).isNotNull();
                assertThat(registry.find("kafka.producer.record.error.total")
                        .tag("kafka_role", expectedRole)
                        .meter()).isNotNull();
            }
        } finally {
            producerFactory.destroy();
        }
    }

    private static void assertWr01Isolation(Class<?> configClass) {
        List<Method> beanMethods = Arrays.stream(configClass.getDeclaredMethods())
                .filter(m -> m.isAnnotationPresent(Bean.class))
                .toList();
        assertThat(beanMethods)
                .extracting(Method::getReturnType)
                .doesNotContain(ProducerFactory.class, ConsumerFactory.class, KafkaTemplate.class);
    }

    private static void assertSaslSslProducerProps(
            Map<String, Object> props,
            String expectedBootstrap,
            String expectedJaasConfig) {
        assertThat(props)
                .containsEntry(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, expectedBootstrap)
                .containsEntry(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_SSL")
                .containsEntry(SaslConfigs.SASL_MECHANISM, "PLAIN")
                .containsEntry(SaslConfigs.SASL_JAAS_CONFIG, expectedJaasConfig)
                .containsEntry(ProducerConfig.ACKS_CONFIG, "all")
                .containsEntry(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true)
                .containsEntry(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class)
                .containsEntry(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
    }

    private static void assertSaslSslConsumerProps(
            Map<String, Object> props,
            String expectedBootstrap,
            String expectedGroupId,
            String expectedJaasConfig) {
        assertThat(props)
                .containsEntry(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, expectedBootstrap)
                .containsEntry(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_SSL")
                .containsEntry(SaslConfigs.SASL_MECHANISM, "PLAIN")
                .containsEntry(SaslConfigs.SASL_JAAS_CONFIG, expectedJaasConfig)
                .containsEntry(ConsumerConfig.GROUP_ID_CONFIG, expectedGroupId)
                .containsEntry(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false)
                .containsEntry(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class)
                .containsEntry(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
    }

    private static NotificationEvent sampleEvent() {
        return new NotificationEvent(
                UUID.randomUUID(),
                UUID.randomUUID(),
                UUID.randomUUID(),
                UUID.randomUUID(),
                NotificationLog.TYPE_INCIDENT_OPENED,
                Instant.parse("2026-12-08T00:00:00Z"),
                3
        );
    }

    private static EmailSender.NotificationContext sampleContext(NotificationEvent event, boolean emailVerified) {
        return new EmailSender.NotificationContext(
                event.eventId(),
                event.incidentId(),
                event.monitorRequestId(),
                event.userId(),
                event.notificationType(),
                event.occurredAt(),
                event.failureCount(),
                "owner@example.com",
                emailVerified,
                "Core API",
                "https://api.example.com",
                "Health",
                "/health",
                "GET",
                event.occurredAt(),
                null,
                3
        );
    }

    private static ConsumerRecord<String, String> recordFor(NotificationEvent event) throws Exception {
        return new ConsumerRecord<>(
                KafkaTopics.NOTIFICATIONS,
                0,
                1L,
                event.incidentId().toString(),
                OBJECT_MAPPER.writeValueAsString(event)
        );
    }

    private static MonitorRequest buildRequest(UUID monitorId, String name, String path) {
        MonitorRequest req = new MonitorRequest();
        req.setId(UUID.randomUUID());
        req.setMonitorId(monitorId);
        req.setName(name);
        req.setPath(path);
        req.setRequestMethod("GET");
        req.setIntervalSeconds(60);
        req.setTimeoutMs(2000);
        req.setExpectedStatusCode(200);
        req.setActive(true);
        req.setVersion(1L);
        return req;
    }
}
