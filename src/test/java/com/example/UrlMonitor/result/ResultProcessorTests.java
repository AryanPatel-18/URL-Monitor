package com.example.UrlMonitor.result;

import com.example.UrlMonitor.common.ProcessRoleProperties;
import com.example.UrlMonitor.incident.CheckResultResponse;
import com.example.UrlMonitor.incident.Incident;
import com.example.UrlMonitor.incident.IncidentController;
import com.example.UrlMonitor.incident.IncidentExceptionHandler;
import com.example.UrlMonitor.incident.IncidentNotificationOutboxEntry;
import com.example.UrlMonitor.incident.IncidentQueryService;
import com.example.UrlMonitor.incident.IncidentRepository;
import com.example.UrlMonitor.incident.IncidentResourceNotFoundException;
import com.example.UrlMonitor.incident.IncidentResponse;
import com.example.UrlMonitor.incident.IncidentStateMachine;
import com.example.UrlMonitor.incident.NotificationEventProducer;
import com.example.UrlMonitor.incident.PagedResponse;
import com.example.UrlMonitor.messaging.CheckResultEvent;
import com.example.UrlMonitor.messaging.KafkaTopics;
import com.example.UrlMonitor.messaging.NotificationEvent;
import com.example.UrlMonitor.monitor.Monitor;
import com.example.UrlMonitor.monitor.MonitorRepository;
import com.example.UrlMonitor.monitor.MonitorRequest;
import com.example.UrlMonitor.monitor.MonitorRequestRepository;
import com.example.UrlMonitor.observability.ResultProcessorMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.springframework.context.annotation.Bean;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.data.domain.PageImpl;
import org.springframework.data.domain.Pageable;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.BatchPreparedStatementSetter;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.PreparedStatementSetter;
import org.springframework.jdbc.core.RowCallbackHandler;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.SendResult;
import org.springframework.security.authentication.TestingAuthenticationToken;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.SimpleTransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.Clock;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class ResultProcessorTests {

    private static final ObjectMapper OBJECT_MAPPER = JsonMapper.builder().build();
    private static final Instant T0 = Instant.parse("2026-12-01T10:00:00Z");

    private static CheckResultEvent sampleResult(
            UUID executionId,
            UUID monitorRequestId,
            boolean success,
            Instant checkedAt) {
        return new CheckResultEvent(
                executionId,
                monitorRequestId,
                success,
                success ? 200 : 500,
                42L,
                success ? null : "HTTP_STATUS_MISMATCH",
                success ? null : "Unexpected 500",
                checkedAt,
                checkedAt.plusMillis(42)
        );
    }

    @SuppressWarnings("unchecked")
    private static KafkaTemplate<String, String> mockKafkaTemplate(
            List<ProducerRecord<String, String>> capturedRecords,
            boolean failTopicMatch,
            String failingTopic) {
        KafkaTemplate<String, String> template = mock(KafkaTemplate.class);
        when(template.send(anyString(), anyString(), anyString())).thenAnswer(inv -> {
            String topic = inv.getArgument(0);
            String key = inv.getArgument(1);
            String value = inv.getArgument(2);
            ProducerRecord<String, String> rec = new ProducerRecord<>(topic, key, value);
            if (failTopicMatch && topic.equals(failingTopic)) {
                return CompletableFuture.failedFuture(new RuntimeException("Simulated Kafka send failure"));
            }
            capturedRecords.add(rec);
            return CompletableFuture.completedFuture(new SendResult<>(
                    rec,
                    new RecordMetadata(new TopicPartition(topic, 0), 0L, 0, 0L, 0, 0)
            ));
        });
        when(template.send(any(ProducerRecord.class))).thenAnswer(inv -> {
            ProducerRecord<String, String> rec = inv.getArgument(0);
            if (failTopicMatch && rec.topic().equals(failingTopic)) {
                return CompletableFuture.failedFuture(new RuntimeException("Simulated Kafka send failure"));
            }
            capturedRecords.add(rec);
            return CompletableFuture.completedFuture(new SendResult<>(
                    rec,
                    new RecordMetadata(new TopicPartition(rec.topic(), 0), 0L, 0, 0L, 0, 0)
            ));
        });
        return template;
    }

    @Nested
    class ResultPropertiesTests {

        @Test
        void providesApprovedDefaultsAndValidatesBounds() {
            ResultProperties props = new ResultProperties();
            assertThat(props.getKafkaConsumerGroup()).isEqualTo("result-processor-group");
            assertThat(props.getBatchSize()).isEqualTo(100);
            assertThat(props.getFetchMaxWaitMs()).isEqualTo(300);
            assertThat(props.getConcurrency()).isEqualTo(3);
            assertThat(props.getRetentionDays()).isEqualTo(14);
            assertThat(props.getRetentionCleanupIntervalMs()).isEqualTo(3_600_000L);
            assertThat(props.getRetentionDeleteBatchSize()).isEqualTo(1000);
            assertThat(props.getSendTimeoutMs()).isEqualTo(5000L);
            assertThat(props.getOutboxSweepIntervalMs()).isEqualTo(5000L);
            assertThat(props.getOutboxRetentionDays()).isEqualTo(7);
            assertThat(props.getMaxPollIntervalMs()).isEqualTo(600_000);

            assertThatThrownBy(() -> props.setKafkaConsumerGroup("   "))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> props.setBatchSize(0))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> props.setFetchMaxWaitMs(-1))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> props.setConcurrency(0))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> props.setRetentionDays(0))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> props.setRetentionCleanupIntervalMs(0L))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> props.setRetentionDeleteBatchSize(0))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> props.setSendTimeoutMs(0L))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> props.setOutboxSweepIntervalMs(0L))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> props.setOutboxRetentionDays(0))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> props.setMaxPollIntervalMs(999))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Nested
    class ResultKafkaConfigTests {

        @Test
        void isolatesKafkaFactoriesAndConfiguresBatchManualAckWithBackoff() {
            // WR-01: Must NOT expose top-level ProducerFactory, ConsumerFactory, or KafkaTemplate @Beans
            List<Method> beanMethods = Arrays.stream(ResultKafkaConfig.class.getDeclaredMethods())
                    .filter(m -> m.isAnnotationPresent(Bean.class))
                    .toList();
            assertThat(beanMethods)
                    .extracting(Method::getReturnType)
                    .doesNotContain(ProducerFactory.class, ConsumerFactory.class, KafkaTemplate.class);

            ResultKafkaConfig config = new ResultKafkaConfig();
            ResultProperties props = new ResultProperties();
            props.setBatchSize(75);
            props.setFetchMaxWaitMs(250);
            props.setConcurrency(3);
            props.setMaxPollIntervalMs(720_000);
            props.setKafkaConsumerGroup("custom-result-group");

            ResultKafkaClients clients = config.resultKafkaClients("localhost:9092");
            try {
                MapAccessor producerProps = new MapAccessor(
                        clients.kafkaTemplate().getProducerFactory().getConfigurationProperties());
                assertThat(producerProps.get(ProducerConfig.ACKS_CONFIG)).isEqualTo("all");
                assertThat(producerProps.get(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG)).isEqualTo(true);
            } finally {
                clients.close();
            }

            ConcurrentKafkaListenerContainerFactory<String, String> factory =
                    config.resultKafkaListenerContainerFactory("localhost:9092", props);
            assertThat(factory.isBatchListener()).isTrue();
            assertThat(factory.getConsumerFactory().getConfigurationProperties())
                    .containsEntry(ConsumerConfig.GROUP_ID_CONFIG, "custom-result-group")
                    .containsEntry(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
                    .containsEntry(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false)
                    .containsEntry(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 75)
                    .containsEntry(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 720_000)
                    .containsEntry(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, 250);

            ConcurrentMessageListenerContainer<String, String> container =
                    factory.createContainer(KafkaTopics.CHECKS_RESULTS);
            assertThat(container.isAutoStartup()).isFalse();
            assertThat(container.getConcurrency()).isEqualTo(3);
            assertThat(container.getContainerProperties().getAckMode())
                    .isEqualTo(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
            assertThat(container.getCommonErrorHandler()).isInstanceOf(DefaultErrorHandler.class);
            assertThat(((DefaultErrorHandler) container.getCommonErrorHandler()).isAckAfterHandle()).isFalse();
        }
    }

    private record MapAccessor(java.util.Map<String, Object> props) {
        Object get(String key) {
            return props.get(key);
        }
    }

    @Nested
    class CheckResultConsumerTests {

        @Test
        void routesMalformedAndInvalidRecordsToDlqWithoutPoisoningValidSiblingsAndAcksAtEnd() throws Exception {
            ResultPersistenceService persistenceService = mock(ResultPersistenceService.class);
            List<ProducerRecord<String, String>> dlqSent = new ArrayList<>();
            KafkaTemplate<String, String> kafkaTemplate = mockKafkaTemplate(dlqSent, false, "");
            ResultProperties props = new ResultProperties();
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            ResultProcessorMetrics metrics = new ResultProcessorMetrics(registry);

            CheckResultConsumer consumer = new CheckResultConsumer(
                    persistenceService, kafkaTemplate, props, OBJECT_MAPPER, metrics);

            UUID reqId = UUID.randomUUID();
            CheckResultEvent valid1 = sampleResult(UUID.randomUUID(), reqId, true, T0);
            CheckResultEvent valid2 = sampleResult(UUID.randomUUID(), reqId, false, T0.plusSeconds(60));
            String missingFieldsJson = OBJECT_MAPPER.writeValueAsString(
                    new CheckResultEvent(null, reqId, true, 200, 10L, null, null, T0, T0));

            Acknowledgment ack = mock(Acknowledgment.class);
            consumer.onBatch(List.of(
                    new ConsumerRecord<>(KafkaTopics.CHECKS_RESULTS, 2, 10L, reqId.toString(),
                            OBJECT_MAPPER.writeValueAsString(valid1)),
                    new ConsumerRecord<>(KafkaTopics.CHECKS_RESULTS, 2, 11L, null, "{corrupt-json"),
                    new ConsumerRecord<>(KafkaTopics.CHECKS_RESULTS, 2, 12L, "k-missing", missingFieldsJson),
                    new ConsumerRecord<>(KafkaTopics.CHECKS_RESULTS, 2, 13L, reqId.toString(),
                            OBJECT_MAPPER.writeValueAsString(valid2))
            ), ack);

            verify(persistenceService, times(1)).processBatch(List.of(valid1, valid2));
            verify(ack, times(1)).acknowledge();

            assertThat(dlqSent).hasSize(2);
            ProducerRecord<String, String> corruptDlq = dlqSent.get(0);
            assertThat(corruptDlq.topic()).isEqualTo(KafkaTopics.CHECKS_RESULTS_DLQ);
            assertThat(corruptDlq.key()).isEqualTo("unknown");
            assertThat(header(corruptDlq, CheckResultConsumer.HEADER_DLQ_REASON)).isEqualTo("malformed_json");
            assertThat(header(corruptDlq, CheckResultConsumer.HEADER_ORIGINAL_TOPIC))
                    .isEqualTo(KafkaTopics.CHECKS_RESULTS);
            assertThat(header(corruptDlq, CheckResultConsumer.HEADER_ORIGINAL_PARTITION)).isEqualTo("2");
            assertThat(header(corruptDlq, CheckResultConsumer.HEADER_ORIGINAL_OFFSET)).isEqualTo("11");

            ProducerRecord<String, String> missingDlq = dlqSent.get(1);
            assertThat(missingDlq.key()).isEqualTo("k-missing");
            assertThat(header(missingDlq, CheckResultConsumer.HEADER_DLQ_REASON))
                    .isEqualTo("missing_required_fields");

            assertThat(registry.get("monitor.urls.result.dlq").counter().count()).isEqualTo(2.0);
            assertThat(registry.get("monitor.urls.result.backlog").gauge().value()).isZero();
            assertThat(registry.get("monitor.urls.result.processing.latency").timer().count()).isEqualTo(1L);
        }

        @Test
        void doesNotAckOffsetsWhenPersistenceOrDlqFailsAndResetsBacklogInFinally() throws Exception {
            ResultPersistenceService persistenceService = mock(ResultPersistenceService.class);
            List<ProducerRecord<String, String>> dlqSent = new ArrayList<>();
            KafkaTemplate<String, String> okTemplate = mockKafkaTemplate(dlqSent, false, "");
            ResultProperties props = new ResultProperties();
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            ResultProcessorMetrics metrics = new ResultProcessorMetrics(registry);

            UUID reqId = UUID.randomUUID();
            CheckResultEvent valid = sampleResult(UUID.randomUUID(), reqId, true, T0);
            doThrow(new RuntimeException("DB unavailable")).when(persistenceService).processBatch(any());

            CheckResultConsumer consumer = new CheckResultConsumer(
                    persistenceService, okTemplate, props, OBJECT_MAPPER, metrics);
            Acknowledgment ack = mock(Acknowledgment.class);
            ConsumerRecord<String, String> validRecord = new ConsumerRecord<>(
                    KafkaTopics.CHECKS_RESULTS, 0, 5L, reqId.toString(), OBJECT_MAPPER.writeValueAsString(valid));

            assertThatThrownBy(() -> consumer.onBatch(List.of(validRecord), ack))
                    .isInstanceOf(RuntimeException.class)
                    .hasMessageContaining("DB unavailable");
            verify(ack, never()).acknowledge();
            assertThat(registry.get("monitor.urls.result.backlog").gauge().value()).isZero();
            assertThat(registry.get("monitor.urls.result.processing.latency").timer().count()).isEqualTo(1L);

            // DLQ publish failure also prevents persistence, dlq metric increment, and offset ack
            ResultPersistenceService freshPersistence = mock(ResultPersistenceService.class);
            KafkaTemplate<String, String> failingDlqTemplate =
                    mockKafkaTemplate(new ArrayList<>(), true, KafkaTopics.CHECKS_RESULTS_DLQ);
            CheckResultConsumer dlqFailConsumer = new CheckResultConsumer(
                    freshPersistence, failingDlqTemplate, props, OBJECT_MAPPER, metrics);

            assertThatThrownBy(() -> dlqFailConsumer.onBatch(List.of(
                    new ConsumerRecord<>(KafkaTopics.CHECKS_RESULTS, 0, 6L, "bad", "{bad")
            ), ack))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("DLQ");
            verifyNoInteractions(freshPersistence);
            verify(ack, never()).acknowledge();
            assertThat(registry.get("monitor.urls.result.dlq").counter().count()).isZero();
            assertThat(registry.get("monitor.urls.result.backlog").gauge().value()).isZero();
        }

        @Test
        void isolatesSqlState22AndDataIntegrityPoisonRecordsToDlqWithoutDroppingValidSiblings() throws Exception {
            ResultPersistenceService persistenceService = mock(ResultPersistenceService.class);
            List<ProducerRecord<String, String>> dlqSent = new ArrayList<>();
            KafkaTemplate<String, String> kafkaTemplate = mockKafkaTemplate(dlqSent, false, "");
            ResultProperties props = new ResultProperties();
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            ResultProcessorMetrics metrics = new ResultProcessorMetrics(registry);

            UUID reqId = UUID.randomUUID();
            CheckResultEvent valid1 = sampleResult(UUID.randomUUID(), reqId, true, T0);
            CheckResultEvent poison = sampleResult(UUID.randomUUID(), reqId, false, T0.plusSeconds(30));
            CheckResultEvent valid2 = sampleResult(UUID.randomUUID(), reqId, true, T0.plusSeconds(60));

            doThrow(new DataIntegrityViolationException("simulated batch data error",
                    new SQLException("invalid byte sequence for encoding UTF8", "22021")))
                    .when(persistenceService).processBatch(List.of(valid1, poison, valid2));
            doThrow(new RuntimeException("wrapped", new SQLException("data exception", "22001")))
                    .when(persistenceService).processBatch(List.of(poison));

            CheckResultConsumer consumer = new CheckResultConsumer(
                    persistenceService, kafkaTemplate, props, OBJECT_MAPPER, metrics);
            Acknowledgment ack = mock(Acknowledgment.class);

            consumer.onBatch(List.of(
                    new ConsumerRecord<>(KafkaTopics.CHECKS_RESULTS, 1, 20L, reqId.toString(),
                            OBJECT_MAPPER.writeValueAsString(valid1)),
                    new ConsumerRecord<>(KafkaTopics.CHECKS_RESULTS, 1, 21L, reqId.toString(),
                            OBJECT_MAPPER.writeValueAsString(poison)),
                    new ConsumerRecord<>(KafkaTopics.CHECKS_RESULTS, 1, 22L, reqId.toString(),
                            OBJECT_MAPPER.writeValueAsString(valid2))
            ), ack);

            verify(persistenceService).processBatch(List.of(valid1));
            verify(persistenceService).processBatch(List.of(poison));
            verify(persistenceService).processBatch(List.of(valid2));
            verify(ack, times(1)).acknowledge();

            assertThat(dlqSent).hasSize(1);
            ProducerRecord<String, String> poisonDlq = dlqSent.getFirst();
            assertThat(poisonDlq.topic()).isEqualTo(KafkaTopics.CHECKS_RESULTS_DLQ);
            assertThat(header(poisonDlq, CheckResultConsumer.HEADER_DLQ_REASON))
                    .isEqualTo(CheckResultConsumer.DLQ_REASON_NON_TRANSIENT_PERSISTENCE);
            assertThat(header(poisonDlq, CheckResultConsumer.HEADER_ORIGINAL_OFFSET)).isEqualTo("21");
            assertThat(registry.get("monitor.urls.result.dlq").counter().count()).isEqualTo(1.0);
        }

        @Test
        void propagatesTransientSqlErrorsAndPipelinesMultipleDlqSendsBeforeAwaiting() throws Exception {
            ResultPersistenceService persistenceService = mock(ResultPersistenceService.class);
            UUID reqId = UUID.randomUUID();
            CheckResultEvent ev1 = sampleResult(UUID.randomUUID(), reqId, true, T0);
            CheckResultEvent ev2 = sampleResult(UUID.randomUUID(), reqId, false, T0.plusSeconds(30));

            // Transient SQLState 40001 must NOT trigger per-record fallback or ack
            doThrow(new QueryTimeoutException("serialization failure", new SQLException("retry", "40001")))
                    .when(persistenceService).processBatch(List.of(ev1, ev2));

            KafkaTemplate<String, String> okTemplate = mockKafkaTemplate(new ArrayList<>(), false, "");
            ResultProperties props = new ResultProperties();
            CheckResultConsumer consumer = new CheckResultConsumer(
                    persistenceService, okTemplate, props, OBJECT_MAPPER, null);
            Acknowledgment ack = mock(Acknowledgment.class);

            assertThatThrownBy(() -> consumer.onBatch(List.of(
                    new ConsumerRecord<>(KafkaTopics.CHECKS_RESULTS, 0, 1L, reqId.toString(),
                            OBJECT_MAPPER.writeValueAsString(ev1)),
                    new ConsumerRecord<>(KafkaTopics.CHECKS_RESULTS, 0, 2L, reqId.toString(),
                            OBJECT_MAPPER.writeValueAsString(ev2))
            ), ack))
                    .isInstanceOf(QueryTimeoutException.class);
            verify(persistenceService, times(1)).processBatch(any());
            verify(ack, never()).acknowledge();

            // Pipelined DLQ sends: both send() calls are initiated before either future completes
            @SuppressWarnings("unchecked")
            KafkaTemplate<String, String> pipelinedTemplate = mock(KafkaTemplate.class);
            List<CompletableFuture<SendResult<String, String>>> futures = new ArrayList<>();
            when(pipelinedTemplate.send(any(ProducerRecord.class))).thenAnswer(inv -> {
                CompletableFuture<SendResult<String, String>> f = new CompletableFuture<>();
                futures.add(f);
                if (futures.size() == 2) {
                    for (int i = 0; i < futures.size(); i++) {
                        ProducerRecord<String, String> rec = new ProducerRecord<>(KafkaTopics.CHECKS_RESULTS_DLQ, "k", "v");
                        futures.get(i).complete(new SendResult<>(
                                rec, new RecordMetadata(new TopicPartition(KafkaTopics.CHECKS_RESULTS_DLQ, 0), i, 0, 0L, 0, 0)));
                    }
                }
                return f;
            });

            CheckResultConsumer pipelinedConsumer = new CheckResultConsumer(
                    persistenceService, pipelinedTemplate, props, OBJECT_MAPPER, null);
            pipelinedConsumer.onBatch(List.of(
                    new ConsumerRecord<>(KafkaTopics.CHECKS_RESULTS, 0, 10L, "k1", "{bad1"),
                    new ConsumerRecord<>(KafkaTopics.CHECKS_RESULTS, 0, 11L, "k2", "{bad2")
            ), ack);
            assertThat(futures).hasSize(2);
            verify(ack, times(1)).acknowledge();
        }

        private static String header(ProducerRecord<String, String> record, String key) {
            return new String(record.headers().lastHeader(key).value(), StandardCharsets.UTF_8);
        }
    }

    @Nested
    class ResultLifecycleTests {

        @Test
        void startsAndStopsResultCheckConsumerOnlyWhenResultRoleIsEnabled() {
            KafkaListenerEndpointRegistry registry = mock(KafkaListenerEndpointRegistry.class);
            MessageListenerContainer container = mock(MessageListenerContainer.class);
            when(registry.getListenerContainer(CheckResultConsumer.LISTENER_ID)).thenReturn(container);

            ProcessRoleProperties workerRole = new ProcessRoleProperties();
            workerRole.setActive(ProcessRoleProperties.Role.WORKER);
            ResultLifecycle disabledLifecycle = new ResultLifecycle(workerRole, registry);
            assertThat(disabledLifecycle.isAutoStartup()).isFalse();
            disabledLifecycle.start();
            assertThat(disabledLifecycle.isRunning()).isFalse();
            verify(container, never()).start();

            ProcessRoleProperties resultRole = new ProcessRoleProperties();
            resultRole.setActive(ProcessRoleProperties.Role.RESULT);
            ResultLifecycle enabledLifecycle = new ResultLifecycle(resultRole, registry);
            assertThat(enabledLifecycle.isAutoStartup()).isTrue();
            enabledLifecycle.start();
            assertThat(enabledLifecycle.isRunning()).isTrue();
            verify(container, times(1)).start();

            when(container.isRunning()).thenReturn(true);
            enabledLifecycle.stop();
            assertThat(enabledLifecycle.isRunning()).isFalse();
            verify(container, times(1)).stop();
        }
    }

    @Nested
    class ResultPersistenceServiceTests {

        @Test
        void deduplicatesIntraBatchAndDbConflictsWithoutDoubleCountingOrNotifying() throws Exception {
            JdbcTemplate jdbcTemplate = mock(JdbcTemplate.class);
            PlatformTransactionManager txManager = mock(PlatformTransactionManager.class);
            when(txManager.getTransaction(any())).thenReturn(new SimpleTransactionStatus());
            NotificationEventProducer notificationProducer = mock(NotificationEventProducer.class);
            ResultProperties props = new ResultProperties();
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            ResultProcessorMetrics metrics = new ResultProcessorMetrics(registry);

            ResultPersistenceService service = new ResultPersistenceService(
                    jdbcTemplate,
                    new TransactionTemplate(txManager),
                    new IncidentStateMachine(),
                    notificationProducer,
                    props,
                    metrics
            );

            UUID reqId = UUID.randomUUID();
            UUID userId = UUID.randomUUID();
            UUID execDup = UUID.randomUUID();
            UUID execAlreadyInDb = UUID.randomUUID();

            stubRequestConfigs(jdbcTemplate, List.of(new ConfigData(reqId, 3, 2, userId)));
            // Both remaining executionIds conflict in DB (return 0 inserted rows)
            when(jdbcTemplate.batchUpdate(eq(ResultPersistenceService.INSERT_RESULT_SQL),
                    any(BatchPreparedStatementSetter.class)))
                    .thenAnswer(inv -> {
                        BatchPreparedStatementSetter setter = inv.getArgument(1);
                        int[] counts = new int[setter.getBatchSize()];
                        Arrays.fill(counts, 0);
                        return counts;
                    });

            service.processBatch(List.of(
                    sampleResult(execDup, reqId, false, T0),
                    sampleResult(execDup, reqId, false, T0), // intra-batch dup
                    sampleResult(execAlreadyInDb, reqId, false, T0.plusSeconds(60))
            ));

            assertThat(registry.get("monitor.urls.result.inserted").counter().count()).isZero();
            assertThat(registry.get("monitor.urls.result.duplicates").counter().count()).isEqualTo(3.0);
            verifyNoInteractions(notificationProducer);
            verify(jdbcTemplate, never()).batchUpdate(
                    eq(ResultPersistenceService.UPSERT_INCIDENT_STATE_SQL), any(BatchPreparedStatementSetter.class));
        }

        @Test
        void skipsUnknownMonitorRequestIdsGracefullyWithoutFailingBatch() throws Exception {
            JdbcTemplate jdbcTemplate = mock(JdbcTemplate.class);
            PlatformTransactionManager txManager = mock(PlatformTransactionManager.class);
            when(txManager.getTransaction(any())).thenReturn(new SimpleTransactionStatus());
            NotificationEventProducer notificationProducer = mock(NotificationEventProducer.class);
            ResultProperties props = new ResultProperties();
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            ResultProcessorMetrics metrics = new ResultProcessorMetrics(registry);

            ResultPersistenceService service = new ResultPersistenceService(
                    jdbcTemplate,
                    new TransactionTemplate(txManager),
                    new IncidentStateMachine(),
                    notificationProducer,
                    props,
                    metrics
            );

            UUID deletedReqId = UUID.randomUUID();
            stubRequestConfigs(jdbcTemplate, List.of());

            service.processBatch(List.of(sampleResult(UUID.randomUUID(), deletedReqId, false, T0)));

            verify(jdbcTemplate, never()).batchUpdate(
                    eq(ResultPersistenceService.INSERT_RESULT_SQL), any(BatchPreparedStatementSetter.class));
            verifyNoInteractions(notificationProducer);
            assertThat(registry.get("monitor.urls.result.inserted").counter().count()).isZero();
        }

        @Test
        void sortsNewlyInsertedChronologicallyOpensIncidentUpdatesMetricsAndPublishesPostCommit() throws Exception {
            JdbcTemplate jdbcTemplate = mock(JdbcTemplate.class);
            PlatformTransactionManager txManager = mock(PlatformTransactionManager.class);
            when(txManager.getTransaction(any())).thenReturn(new SimpleTransactionStatus());
            NotificationEventProducer notificationProducer = mock(NotificationEventProducer.class);
            ResultProperties props = new ResultProperties();
            props.setBatchSize(100);
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            ResultProcessorMetrics metrics = new ResultProcessorMetrics(registry);

            UUID incidentId = UUID.randomUUID();
            ResultPersistenceService service = new ResultPersistenceService(
                    jdbcTemplate,
                    new TransactionTemplate(txManager),
                    new IncidentStateMachine(() -> incidentId),
                    notificationProducer,
                    props,
                    metrics
            );

            UUID reqId = UUID.randomUUID();
            UUID userId = UUID.randomUUID();
            stubRequestConfigs(jdbcTemplate, List.of(new ConfigData(reqId, 3, 2, userId)));
            when(jdbcTemplate.batchUpdate(eq(ResultPersistenceService.INSERT_RESULT_SQL),
                    any(BatchPreparedStatementSetter.class)))
                    .thenAnswer(inv -> {
                        BatchPreparedStatementSetter setter = inv.getArgument(1);
                        int[] counts = new int[setter.getBatchSize()];
                        Arrays.fill(counts, 1);
                        return counts;
                    });
            when(jdbcTemplate.batchUpdate(eq(ResultPersistenceService.UPSERT_INCIDENT_STATE_SQL),
                    any(BatchPreparedStatementSetter.class)))
                    .thenReturn(new int[]{1});
            // Pre-existing state has lastCheckedAt = T0 + 180s with 2 consecutive failures
            stubIncidentStates(jdbcTemplate, List.of(new StateRow(reqId, 2, 0, T0.plusSeconds(180))));
            stubOpenIncidents(jdbcTemplate, List.of());

            List<List<Object>> insertedIncidentsParams = new ArrayList<>();
            when(jdbcTemplate.batchUpdate(eq(ResultPersistenceService.INSERT_NEW_INCIDENT_SQL),
                    any(BatchPreparedStatementSetter.class)))
                    .thenAnswer(inv -> {
                        BatchPreparedStatementSetter setter = inv.getArgument(1);
                        for (int i = 0; i < setter.getBatchSize(); i++) {
                            PreparedStatement ps = mock(PreparedStatement.class);
                            List<Object> captured = new ArrayList<>();
                            doAnswer(argInv -> {
                                captured.add(argInv.getArgument(1));
                                return null;
                            }).when(ps).setObject(anyInt(), any());
                            doAnswer(argInv -> {
                                captured.add(argInv.getArgument(1));
                                return null;
                            }).when(ps).setObject(anyInt(), any(), anyInt());
                            doAnswer(argInv -> {
                                captured.add(argInv.getArgument(1));
                                return null;
                            }).when(ps).setBoolean(anyInt(), any(Boolean.class));
                            doAnswer(argInv -> {
                                captured.add(argInv.getArgument(1));
                                return null;
                            }).when(ps).setInt(anyInt(), anyInt());
                            setter.setValues(ps, i);
                            insertedIncidentsParams.add(captured);
                        }
                        return new int[]{setter.getBatchSize()};
                    });
            when(jdbcTemplate.batchUpdate(eq(ResultPersistenceService.UPDATE_INCIDENT_STATE_SQL),
                    any(BatchPreparedStatementSetter.class)))
                    .thenReturn(new int[]{1});
            when(jdbcTemplate.batchUpdate(eq(ResultPersistenceService.INSERT_NOTIFICATION_OUTBOX_SQL),
                    any(BatchPreparedStatementSetter.class)))
                    .thenReturn(new int[]{1});

            // Batch has 1 out-of-order late event (T0 + 60s <= lastCheckedAt T0 + 180s)
            // and 2 chronological failures (T0 + 300s, T0 + 240s arriving out-of-order in poll)
            CheckResultEvent outOfOrderLate = sampleResult(UUID.randomUUID(), reqId, true, T0.plusSeconds(60));
            CheckResultEvent newerFail2 = sampleResult(UUID.randomUUID(), reqId, false, T0.plusSeconds(300));
            CheckResultEvent chronologicalFail1 = sampleResult(UUID.randomUUID(), reqId, false, T0.plusSeconds(240));

            service.processBatch(List.of(outOfOrderLate, newerFail2, chronologicalFail1));

            // Transaction MUST commit before Kafka notification publishing runs
            InOrder order = inOrder(txManager, notificationProducer);
            order.verify(txManager).commit(any());
            order.verify(notificationProducer).publishOutboxEntries(List.of(
                    new IncidentNotificationOutboxEntry(
                            IncidentNotificationOutboxEntry.deterministicId(
                                    incidentId, IncidentStateMachine.NOTIFICATION_INCIDENT_OPENED),
                            incidentId,
                            reqId,
                            userId,
                            IncidentStateMachine.NOTIFICATION_INCIDENT_OPENED,
                            T0.plusSeconds(240),
                            3
                    )
            ));

            assertThat(registry.get("monitor.urls.result.inserted").counter().count()).isEqualTo(3.0);
            assertThat(registry.get("monitor.urls.result.out_of_order_skipped").counter().count()).isEqualTo(1.0);
            assertThat(registry.get("monitor.urls.incident.transitions").tag("transition", "open").counter().count())
                    .isEqualTo(1.0);
            assertThat(insertedIncidentsParams).hasSize(1);
            // failure_count started at 3 on open (T0+240s) and incremented to 4 on T0+300s
            assertThat(insertedIncidentsParams.get(0)).contains(incidentId, reqId, false, 4);
        }

        @Test
        void resolvesExistingIncidentBeforeInsertingNewOpenIncidentInSameBatch() {
            JdbcTemplate jdbcTemplate = mock(JdbcTemplate.class);
            PlatformTransactionManager txManager = mock(PlatformTransactionManager.class);
            when(txManager.getTransaction(any())).thenReturn(new SimpleTransactionStatus());
            NotificationEventProducer notificationProducer = mock(NotificationEventProducer.class);
            ResultProperties props = new ResultProperties();
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            ResultProcessorMetrics metrics = new ResultProcessorMetrics(registry);

            UUID existingIncidentId = UUID.randomUUID();
            UUID newIncidentId = UUID.randomUUID();
            ResultPersistenceService service = new ResultPersistenceService(
                    jdbcTemplate,
                    new TransactionTemplate(txManager),
                    new IncidentStateMachine(() -> newIncidentId),
                    notificationProducer,
                    props,
                    metrics
            );

            UUID reqId = UUID.randomUUID();
            UUID userId = UUID.randomUUID();
            stubRequestConfigs(jdbcTemplate, List.of(new ConfigData(reqId, 2, 1, userId)));
            when(jdbcTemplate.batchUpdate(eq(ResultPersistenceService.INSERT_RESULT_SQL),
                    any(BatchPreparedStatementSetter.class)))
                    .thenAnswer(inv -> {
                        BatchPreparedStatementSetter setter = inv.getArgument(1);
                        int[] counts = new int[setter.getBatchSize()];
                        Arrays.fill(counts, 1);
                        return counts;
                    });
            when(jdbcTemplate.batchUpdate(eq(ResultPersistenceService.UPSERT_INCIDENT_STATE_SQL),
                    any(BatchPreparedStatementSetter.class)))
                    .thenReturn(new int[]{1});
            stubIncidentStates(jdbcTemplate, List.of(new StateRow(reqId, 2, 0, T0)));
            stubOpenIncidents(jdbcTemplate, List.of(new OpenIncidentRow(existingIncidentId, reqId, T0, 2)));
            when(jdbcTemplate.batchUpdate(eq(ResultPersistenceService.UPDATE_EXISTING_INCIDENT_SQL),
                    any(BatchPreparedStatementSetter.class)))
                    .thenReturn(new int[]{1});
            when(jdbcTemplate.batchUpdate(eq(ResultPersistenceService.INSERT_NEW_INCIDENT_SQL),
                    any(BatchPreparedStatementSetter.class)))
                    .thenReturn(new int[]{1});
            when(jdbcTemplate.batchUpdate(eq(ResultPersistenceService.UPDATE_INCIDENT_STATE_SQL),
                    any(BatchPreparedStatementSetter.class)))
                    .thenReturn(new int[]{1});
            when(jdbcTemplate.batchUpdate(eq(ResultPersistenceService.INSERT_NOTIFICATION_OUTBOX_SQL),
                    any(BatchPreparedStatementSetter.class)))
                    .thenReturn(new int[]{2});

            // Chronological: resolve existing at +60s, then 2 failures at +120s and +180s open new incident
            service.processBatch(List.of(
                    sampleResult(UUID.randomUUID(), reqId, true, T0.plusSeconds(60)),
                    sampleResult(UUID.randomUUID(), reqId, false, T0.plusSeconds(120)),
                    sampleResult(UUID.randomUUID(), reqId, false, T0.plusSeconds(180))
            ));

            InOrder dbOrder = inOrder(jdbcTemplate);
            dbOrder.verify(jdbcTemplate).batchUpdate(
                    eq(ResultPersistenceService.UPDATE_EXISTING_INCIDENT_SQL),
                    any(BatchPreparedStatementSetter.class));
            dbOrder.verify(jdbcTemplate).batchUpdate(
                    eq(ResultPersistenceService.INSERT_NEW_INCIDENT_SQL),
                    any(BatchPreparedStatementSetter.class));

            assertThat(registry.get("monitor.urls.incident.transitions").tag("transition", "resolve").counter().count())
                    .isEqualTo(1.0);
            assertThat(registry.get("monitor.urls.incident.transitions").tag("transition", "open").counter().count())
                    .isEqualTo(1.0);
        }

        @Test
        void failsFastOnSuccessNoInfoAndBindsNullableTimestampsWithExplicitSqlType() throws Exception {
            JdbcTemplate jdbcTemplate = mock(JdbcTemplate.class);
            PlatformTransactionManager txManager = mock(PlatformTransactionManager.class);
            when(txManager.getTransaction(any())).thenReturn(new SimpleTransactionStatus());
            NotificationEventProducer notificationProducer = mock(NotificationEventProducer.class);
            ResultProperties props = new ResultProperties();
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            ResultProcessorMetrics metrics = new ResultProcessorMetrics(registry);

            ResultPersistenceService service = new ResultPersistenceService(
                    jdbcTemplate,
                    new TransactionTemplate(txManager),
                    new IncidentStateMachine(),
                    notificationProducer,
                    props,
                    metrics
            );

            UUID reqId = UUID.randomUUID();
            UUID userId = UUID.randomUUID();
            stubRequestConfigs(jdbcTemplate, List.of(new ConfigData(reqId, 3, 2, userId)));

            PreparedStatement capturedPs = mock(PreparedStatement.class);
            when(jdbcTemplate.batchUpdate(eq(ResultPersistenceService.INSERT_RESULT_SQL),
                    any(BatchPreparedStatementSetter.class)))
                    .thenAnswer(inv -> {
                        BatchPreparedStatementSetter setter = inv.getArgument(1);
                        setter.setValues(capturedPs, 0);
                        return new int[]{Statement.SUCCESS_NO_INFO};
                    });

            CheckResultEvent nullCompletedAt = new CheckResultEvent(
                    UUID.randomUUID(), reqId, false, null, null, "TIMEOUT", "Timed out", T0, null);

            assertThatThrownBy(() -> service.processBatch(List.of(nullCompletedAt)))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("SUCCESS_NO_INFO")
                    .hasMessageContaining("reWriteBatchedInserts");

            verify(capturedPs).setObject(
                    9, OffsetDateTime.ofInstant(T0, ZoneOffset.UTC), Types.TIMESTAMP_WITH_TIMEZONE);
            verify(capturedPs).setObject(10, null, Types.TIMESTAMP_WITH_TIMEZONE);
            verifyNoInteractions(notificationProducer);
            assertThat(registry.get("monitor.urls.result.inserted").counter().count()).isZero();
            assertThat(registry.get("monitor.urls.result.duplicates").counter().count()).isZero();
        }

        @Test
        void sanitizesNulBytesAndTruncatesTimestampsToMicrosBeforeSortingEvaluatingAndStoring() throws Exception {
            assertThat(ResultPersistenceService.INSERT_NOTIFICATION_OUTBOX_SQL)
                    .contains("now() + interval '15 seconds'");

            JdbcTemplate jdbcTemplate = mock(JdbcTemplate.class);
            PlatformTransactionManager txManager = mock(PlatformTransactionManager.class);
            when(txManager.getTransaction(any())).thenReturn(new SimpleTransactionStatus());
            NotificationEventProducer notificationProducer = mock(NotificationEventProducer.class);
            ResultProperties props = new ResultProperties();
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            ResultProcessorMetrics metrics = new ResultProcessorMetrics(registry);

            ResultPersistenceService service = new ResultPersistenceService(
                    jdbcTemplate,
                    new TransactionTemplate(txManager),
                    new IncidentStateMachine(),
                    notificationProducer,
                    props,
                    metrics
            );

            UUID reqId = UUID.randomUUID();
            UUID userId = UUID.randomUUID();
            stubRequestConfigs(jdbcTemplate, List.of(new ConfigData(reqId, 3, 2, userId)));

            List<String> boundErrorTypes = new ArrayList<>();
            List<String> boundErrorMessages = new ArrayList<>();
            List<OffsetDateTime> boundCheckedAt = new ArrayList<>();
            List<OffsetDateTime> boundCompletedAt = new ArrayList<>();
            when(jdbcTemplate.batchUpdate(eq(ResultPersistenceService.INSERT_RESULT_SQL),
                    any(BatchPreparedStatementSetter.class)))
                    .thenAnswer(inv -> {
                        BatchPreparedStatementSetter setter = inv.getArgument(1);
                        for (int i = 0; i < setter.getBatchSize(); i++) {
                            PreparedStatement ps = mock(PreparedStatement.class);
                            doAnswer(argInv -> {
                                int idx = argInv.getArgument(0);
                                Object val = argInv.getArgument(1);
                                if (idx == 7) {
                                    boundErrorTypes.add((String) val);
                                } else if (idx == 8) {
                                    boundErrorMessages.add((String) val);
                                } else if (idx == 9) {
                                    boundCheckedAt.add((OffsetDateTime) val);
                                } else if (idx == 10) {
                                    boundCompletedAt.add((OffsetDateTime) val);
                                }
                                return null;
                            }).when(ps).setObject(anyInt(), any(), anyInt());
                            setter.setValues(ps, i);
                        }
                        int[] counts = new int[setter.getBatchSize()];
                        Arrays.fill(counts, 1);
                        return counts;
                    });
            when(jdbcTemplate.batchUpdate(eq(ResultPersistenceService.UPSERT_INCIDENT_STATE_SQL),
                    any(BatchPreparedStatementSetter.class)))
                    .thenReturn(new int[]{1});
            // Pre-existing DB last_checked_at has microsecond precision ...001000Z
            Instant microAlignedPrev = Instant.parse("2026-12-01T10:00:00.001000Z");
            stubIncidentStates(jdbcTemplate, List.of(new StateRow(reqId, 1, 0, microAlignedPrev)));
            stubOpenIncidents(jdbcTemplate, List.of());

            List<OffsetDateTime> storedStateLastChecked = new ArrayList<>();
            when(jdbcTemplate.batchUpdate(eq(ResultPersistenceService.UPDATE_INCIDENT_STATE_SQL),
                    any(BatchPreparedStatementSetter.class)))
                    .thenAnswer(inv -> {
                        BatchPreparedStatementSetter setter = inv.getArgument(1);
                        PreparedStatement ps = mock(PreparedStatement.class);
                        doAnswer(argInv -> {
                            if ((int) argInv.getArgument(0) == 3) {
                                storedStateLastChecked.add((OffsetDateTime) argInv.getArgument(1));
                            }
                            return null;
                        }).when(ps).setObject(anyInt(), any(), anyInt());
                        setter.setValues(ps, 0);
                        return new int[]{1};
                    });

            Instant nanoChecked = Instant.parse("2026-12-01T10:00:00.001999999Z");
            Instant nanoCompleted = Instant.parse("2026-12-01T10:00:00.002999999Z");
            CheckResultEvent nulAndNanoEvent = new CheckResultEvent(
                    UUID.randomUUID(),
                    reqId,
                    false,
                    500,
                    25L,
                    "ERR\u0000_" + "X".repeat(60),
                    "Body had \u0000 nul\0 bytes",
                    nanoChecked,
                    nanoCompleted
            );

            service.processBatch(List.of(nulAndNanoEvent));

            assertThat(boundErrorTypes).singleElement().satisfies(et -> {
                assertThat(et).doesNotContain("\0");
                assertThat(et).hasSize(50);
                assertThat(et).startsWith("ERR_");
            });
            assertThat(boundErrorMessages).containsExactly("Body had  nul bytes");
            assertThat(boundCheckedAt).containsExactly(
                    OffsetDateTime.ofInstant(nanoChecked.truncatedTo(ChronoUnit.MICROS), ZoneOffset.UTC));
            assertThat(boundCompletedAt).containsExactly(
                    OffsetDateTime.ofInstant(nanoCompleted.truncatedTo(ChronoUnit.MICROS), ZoneOffset.UTC));
            assertThat(storedStateLastChecked).containsExactly(
                    OffsetDateTime.ofInstant(nanoChecked.truncatedTo(ChronoUnit.MICROS), ZoneOffset.UTC));
        }

        private record ConfigData(UUID id, int failureThreshold, int recoveryThreshold, UUID userId) {
        }

        private record StateRow(UUID reqId, int failures, int successes, Instant lastCheckedAt) {
        }

        private record OpenIncidentRow(UUID id, UUID reqId, Instant startedAt, int failureCount) {
        }

        private static void stubRequestConfigs(JdbcTemplate jdbcTemplate, List<ConfigData> rows) {
            doAnswer(inv -> {
                RowCallbackHandler handler = inv.getArgument(2);
                for (ConfigData row : rows) {
                    ResultSet rs = mock(ResultSet.class);
                    when(rs.getObject("id", UUID.class)).thenReturn(row.id());
                    when(rs.getInt("failure_threshold")).thenReturn(row.failureThreshold());
                    when(rs.getInt("recovery_threshold")).thenReturn(row.recoveryThreshold());
                    when(rs.getObject("user_id", UUID.class)).thenReturn(row.userId());
                    handler.processRow(rs);
                }
                return null;
            }).when(jdbcTemplate).query(
                    eq(ResultPersistenceService.LOCK_REQUEST_CONFIGS_SQL),
                    any(PreparedStatementSetter.class),
                    any(RowCallbackHandler.class));
        }

        private static void stubIncidentStates(JdbcTemplate jdbcTemplate, List<StateRow> rows) {
            doAnswer(inv -> {
                RowCallbackHandler handler = inv.getArgument(2);
                for (StateRow row : rows) {
                    ResultSet rs = mock(ResultSet.class);
                    when(rs.getObject("monitor_request_id", UUID.class)).thenReturn(row.reqId());
                    when(rs.getInt("consecutive_failures")).thenReturn(row.failures());
                    when(rs.getInt("consecutive_successes")).thenReturn(row.successes());
                    when(rs.getObject("last_checked_at", OffsetDateTime.class)).thenReturn(
                            row.lastCheckedAt() != null
                                    ? OffsetDateTime.ofInstant(row.lastCheckedAt(), ZoneOffset.UTC)
                                    : null);
                    handler.processRow(rs);
                }
                return null;
            }).when(jdbcTemplate).query(
                    eq(ResultPersistenceService.LOCK_INCIDENT_STATE_SQL),
                    any(PreparedStatementSetter.class),
                    any(RowCallbackHandler.class));
        }

        private static void stubOpenIncidents(JdbcTemplate jdbcTemplate, List<OpenIncidentRow> rows) {
            doAnswer(inv -> {
                RowCallbackHandler handler = inv.getArgument(2);
                for (OpenIncidentRow row : rows) {
                    ResultSet rs = mock(ResultSet.class);
                    when(rs.getObject("id", UUID.class)).thenReturn(row.id());
                    when(rs.getObject("monitor_request_id", UUID.class)).thenReturn(row.reqId());
                    when(rs.getObject("started_at", OffsetDateTime.class)).thenReturn(
                            OffsetDateTime.ofInstant(row.startedAt(), ZoneOffset.UTC));
                    when(rs.getInt("failure_count")).thenReturn(row.failureCount());
                    handler.processRow(rs);
                }
                return null;
            }).when(jdbcTemplate).query(
                    eq(ResultPersistenceService.LOCK_OPEN_INCIDENTS_SQL),
                    any(PreparedStatementSetter.class),
                    any(RowCallbackHandler.class));
        }
    }

    @Nested
    class NotificationEventProducerTests {

        @Test
        void publishesKeyedByIncidentIdMarksPublishedAndSweepsStrandedRowsWithSkipLocked() throws Exception {
            assertThat(NotificationEventProducer.CLAIM_UNPUBLISHED_SQL)
                    .contains("FOR UPDATE SKIP LOCKED")
                    .contains("next_attempt_at <= now()")
                    .contains("ORDER BY next_attempt_at ASC, created_at ASC, occurred_at ASC, id ASC");

            List<ProducerRecord<String, String>> sent = new ArrayList<>();
            KafkaTemplate<String, String> kafkaTemplate = mockKafkaTemplate(sent, false, "");
            ResultProperties props = new ResultProperties();
            JdbcTemplate jdbcTemplate = mock(JdbcTemplate.class);
            ProcessRoleProperties roleProps = new ProcessRoleProperties();
            roleProps.setActive(ProcessRoleProperties.Role.RESULT);
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            ResultProcessorMetrics metrics = new ResultProcessorMetrics(registry);
            PlatformTransactionManager txManager = mock(PlatformTransactionManager.class);
            when(txManager.getTransaction(any())).thenReturn(new SimpleTransactionStatus());

            NotificationEventProducer producer = new NotificationEventProducer(
                    kafkaTemplate, props, jdbcTemplate, roleProps, OBJECT_MAPPER, metrics, txManager);

            UUID incidentId = UUID.randomUUID();
            UUID reqId = UUID.randomUUID();
            UUID userId = UUID.randomUUID();
            UUID outboxId = IncidentNotificationOutboxEntry.deterministicId(incidentId, "INCIDENT_OPENED");
            IncidentNotificationOutboxEntry entry = new IncidentNotificationOutboxEntry(
                    outboxId, incidentId, reqId, userId, "INCIDENT_OPENED", T0, 3);

            List<UUID[]> capturedPublishedArrays = new ArrayList<>();
            when(jdbcTemplate.update(eq(NotificationEventProducer.MARK_PUBLISHED_BATCH_SQL),
                    any(PreparedStatementSetter.class)))
                    .thenAnswer(inv -> {
                        PreparedStatementSetter setter = inv.getArgument(1);
                        PreparedStatement ps = mock(PreparedStatement.class);
                        Connection conn = mock(Connection.class);
                        Array sqlArray = mock(Array.class);
                        when(ps.getConnection()).thenReturn(conn);
                        when(conn.createArrayOf(eq("uuid"), any(Object[].class))).thenAnswer(arrInv -> {
                            Object[] raw = arrInv.getArgument(1);
                            capturedPublishedArrays.add(Arrays.copyOf(raw, raw.length, UUID[].class));
                            return sqlArray;
                        });
                        setter.setValues(ps);
                        verify(ps).setArray(1, sqlArray);
                        return 1;
                    });

            producer.publishOutboxEntries(List.of(entry));

            assertThat(sent).hasSize(1);
            assertThat(sent.get(0).topic()).isEqualTo(KafkaTopics.NOTIFICATIONS);
            assertThat(sent.get(0).key()).isEqualTo(incidentId.toString());
            NotificationEvent parsed = OBJECT_MAPPER.readValue(sent.get(0).value(), NotificationEvent.class);
            assertThat(parsed.eventId()).isEqualTo(outboxId);
            assertThat(parsed.incidentId()).isEqualTo(incidentId);
            assertThat(parsed.notificationType()).isEqualTo("INCIDENT_OPENED");
            assertThat(parsed.failureCount()).isEqualTo(3);

            assertThat(capturedPublishedArrays).hasSize(1);
            assertThat(capturedPublishedArrays.getFirst()).containsExactly(outboxId);
            assertThat(registry.get("monitor.urls.result.notifications").tag("outcome", "success").counter().count())
                    .isEqualTo(1.0);

            // Sweeper respects role gate
            roleProps.setActive(ProcessRoleProperties.Role.API);
            assertThat(producer.sweepUnpublishedNotifications()).isZero();

            // Sweeper atomically claims rows via TransactionTemplate + CLAIM_UNPUBLISHED_SQL and releases TX before Kafka I/O
            roleProps.setActive(ProcessRoleProperties.Role.RESULT);
            Class<?> claimedType = Arrays.stream(NotificationEventProducer.class.getDeclaredClasses())
                    .filter(c -> c.getSimpleName().equals("ClaimedNotificationEntry"))
                    .findFirst()
                    .orElseThrow();
            var ctor = claimedType.getDeclaredConstructor(IncidentNotificationOutboxEntry.class, int.class);
            ctor.setAccessible(true);
            Object claimedRow = ctor.newInstance(entry, 0);

            when(jdbcTemplate.query(
                    eq(NotificationEventProducer.CLAIM_UNPUBLISHED_SQL),
                    org.mockito.ArgumentMatchers.<RowMapper<Object>>any(),
                    eq(props.getBatchSize()),
                    eq(NotificationEventProducer.CLAIM_LEASE_SECONDS)))
                    .thenReturn(List.of(claimedRow));

            assertThat(producer.sweepUnpublishedNotifications()).isEqualTo(1);
            assertThat(sent).hasSize(2);
            verify(txManager, times(1)).commit(any());
        }

        @Test
        void recordsFailureMetricAndDoesNotMarkFailedEntryPublished() {
            List<ProducerRecord<String, String>> sent = new ArrayList<>();
            KafkaTemplate<String, String> failingTemplate =
                    mockKafkaTemplate(sent, true, KafkaTopics.NOTIFICATIONS);
            ResultProperties props = new ResultProperties();
            JdbcTemplate jdbcTemplate = mock(JdbcTemplate.class);
            ProcessRoleProperties roleProps = new ProcessRoleProperties();
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            ResultProcessorMetrics metrics = new ResultProcessorMetrics(registry);

            NotificationEventProducer producer = new NotificationEventProducer(
                    failingTemplate, props, jdbcTemplate, roleProps, OBJECT_MAPPER, metrics);

            UUID incidentId = UUID.randomUUID();
            IncidentNotificationOutboxEntry entry = new IncidentNotificationOutboxEntry(
                    UUID.randomUUID(), incidentId, UUID.randomUUID(), UUID.randomUUID(),
                    "INCIDENT_RESOLVED", T0, 4);

            assertThatThrownBy(() -> producer.publishOutboxEntries(List.of(entry)))
                    .isInstanceOf(IllegalStateException.class);
            verify(jdbcTemplate, never()).update(
                    eq(NotificationEventProducer.MARK_PUBLISHED_BATCH_SQL), any(PreparedStatementSetter.class));
            verify(jdbcTemplate, times(1)).update(
                    eq(NotificationEventProducer.RESET_NEXT_ATTEMPT_BATCH_SQL), any(PreparedStatementSetter.class));
            assertThat(registry.get("monitor.urls.result.notifications").tag("outcome", "failure").counter().count())
                    .isEqualTo(1.0);
        }

        @Test
        @SuppressWarnings("unchecked")
        void pipelinesBatchSendsAndIsolatesSingleSweeperFailureWithExponentialBackoff() throws Exception {
            assertThat(NotificationEventProducer.computeBackoffSeconds(0)).isEqualTo(5L);
            assertThat(NotificationEventProducer.computeBackoffSeconds(1)).isEqualTo(10L);
            assertThat(NotificationEventProducer.computeBackoffSeconds(2)).isEqualTo(20L);
            assertThat(NotificationEventProducer.computeBackoffSeconds(5)).isEqualTo(160L);
            assertThat(NotificationEventProducer.computeBackoffSeconds(6)).isEqualTo(300L);
            assertThat(NotificationEventProducer.computeBackoffSeconds(20)).isEqualTo(300L);

            UUID badIncidentId = UUID.randomUUID();
            UUID goodIncidentId = UUID.randomUUID();
            IncidentNotificationOutboxEntry badEntry = new IncidentNotificationOutboxEntry(
                    UUID.randomUUID(), badIncidentId, UUID.randomUUID(), UUID.randomUUID(),
                    "INCIDENT_OPENED", T0, 2);
            IncidentNotificationOutboxEntry goodEntry = new IncidentNotificationOutboxEntry(
                    UUID.randomUUID(), goodIncidentId, UUID.randomUUID(), UUID.randomUUID(),
                    "INCIDENT_RESOLVED", T0.plusSeconds(60), 2);

            KafkaTemplate<String, String> template = mock(KafkaTemplate.class);
            List<CompletableFuture<SendResult<String, String>>> submittedFutures = new ArrayList<>();
            when(template.send(eq(KafkaTopics.NOTIFICATIONS), anyString(), anyString())).thenAnswer(inv -> {
                String key = inv.getArgument(1);
                CompletableFuture<SendResult<String, String>> f = new CompletableFuture<>();
                submittedFutures.add(f);
                if (submittedFutures.size() == 2) {
                    // Complete only after both sends have been pipelined
                    submittedFutures.get(0).completeExceptionally(new RuntimeException("Partition leader unavailable"));
                    ProducerRecord<String, String> rec = new ProducerRecord<>(KafkaTopics.NOTIFICATIONS, key, "ok");
                    submittedFutures.get(1).complete(new SendResult<>(
                            rec, new RecordMetadata(new TopicPartition(KafkaTopics.NOTIFICATIONS, 0), 0, 0, 0L, 0, 0)));
                }
                return f;
            });

            ResultProperties props = new ResultProperties();
            JdbcTemplate jdbcTemplate = mock(JdbcTemplate.class);
            ProcessRoleProperties roleProps = new ProcessRoleProperties();
            roleProps.setActive(ProcessRoleProperties.Role.RESULT);
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            ResultProcessorMetrics metrics = new ResultProcessorMetrics(registry);

            NotificationEventProducer producer = new NotificationEventProducer(
                    template, props, jdbcTemplate, roleProps, OBJECT_MAPPER, metrics);

            Class<?> claimedType = Arrays.stream(NotificationEventProducer.class.getDeclaredClasses())
                    .filter(c -> c.getSimpleName().equals("ClaimedNotificationEntry"))
                    .findFirst()
                    .orElseThrow();
            var ctor = claimedType.getDeclaredConstructor(IncidentNotificationOutboxEntry.class, int.class);
            ctor.setAccessible(true);

            when(jdbcTemplate.query(
                    eq(NotificationEventProducer.CLAIM_UNPUBLISHED_SQL),
                    org.mockito.ArgumentMatchers.<RowMapper<Object>>any(),
                    eq(props.getBatchSize()),
                    eq(NotificationEventProducer.CLAIM_LEASE_SECONDS)))
                    .thenReturn(List.of(ctor.newInstance(badEntry, 2), ctor.newInstance(goodEntry, 0)));

            List<UUID[]> publishedBatches = new ArrayList<>();
            when(jdbcTemplate.update(eq(NotificationEventProducer.MARK_PUBLISHED_BATCH_SQL),
                    any(PreparedStatementSetter.class)))
                    .thenAnswer(inv -> {
                        PreparedStatementSetter setter = inv.getArgument(1);
                        PreparedStatement ps = mock(PreparedStatement.class);
                        Connection conn = mock(Connection.class);
                        Array sqlArray = mock(Array.class);
                        when(ps.getConnection()).thenReturn(conn);
                        when(conn.createArrayOf(eq("uuid"), any(Object[].class))).thenAnswer(arrInv -> {
                            Object[] raw = arrInv.getArgument(1);
                            publishedBatches.add(Arrays.copyOf(raw, raw.length, UUID[].class));
                            return sqlArray;
                        });
                        setter.setValues(ps);
                        return 1;
                    });

            List<Long> retryBackoffs = new ArrayList<>();
            List<UUID> retryIds = new ArrayList<>();
            when(jdbcTemplate.batchUpdate(eq(NotificationEventProducer.SCHEDULE_RETRY_SQL),
                    any(BatchPreparedStatementSetter.class)))
                    .thenAnswer(inv -> {
                        BatchPreparedStatementSetter setter = inv.getArgument(1);
                        for (int i = 0; i < setter.getBatchSize(); i++) {
                            PreparedStatement ps = mock(PreparedStatement.class);
                            doAnswer(a -> {
                                retryBackoffs.add(a.getArgument(1));
                                return null;
                            }).when(ps).setLong(eq(1), any(Long.class));
                            doAnswer(a -> {
                                retryIds.add(a.getArgument(1));
                                return null;
                            }).when(ps).setObject(eq(2), any());
                            setter.setValues(ps, i);
                        }
                        return new int[]{setter.getBatchSize()};
                    });

            int published = producer.sweepUnpublishedNotifications();

            assertThat(published).isEqualTo(1);
            assertThat(submittedFutures).hasSize(2);
            assertThat(publishedBatches).hasSize(1);
            assertThat(publishedBatches.getFirst()).containsExactly(goodEntry.id());
            assertThat(retryIds).containsExactly(badEntry.id());
            assertThat(retryBackoffs).containsExactly(20L);
            assertThat(registry.get("monitor.urls.result.notifications").tag("outcome", "success").counter().count())
                    .isEqualTo(1.0);
            assertThat(registry.get("monitor.urls.result.notifications").tag("outcome", "failure").counter().count())
                    .isEqualTo(1.0);
        }
    }

    @Nested
    class ResultRetentionJobTests {

        @Test
        void loopsBatchedDeletionUntilLessThanBatchSizeDeletedAndUpdatesMetric() {
            JdbcTemplate jdbcTemplate = mock(JdbcTemplate.class);
            ResultProperties props = new ResultProperties();
            props.setRetentionDays(14);
            props.setOutboxRetentionDays(7);
            props.setRetentionDeleteBatchSize(500);
            ProcessRoleProperties roleProps = new ProcessRoleProperties();
            roleProps.setActive(ProcessRoleProperties.Role.RESULT);
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            ResultProcessorMetrics metrics = new ResultProcessorMetrics(registry);
            Clock fixedClock = Clock.fixed(T0, ZoneOffset.UTC);

            ResultRetentionJob job = new ResultRetentionJob(jdbcTemplate, props, roleProps, metrics, fixedClock);

            AtomicInteger resultsCalls = new AtomicInteger(0);
            when(jdbcTemplate.update(eq(ResultRetentionJob.DELETE_RESULTS_BATCH_SQL), any(), eq(500)))
                    .thenAnswer(inv -> switch (resultsCalls.getAndIncrement()) {
                        case 0 -> 500;
                        case 1 -> 500;
                        default -> 125;
                    });

            AtomicInteger outboxCalls = new AtomicInteger(0);
            when(jdbcTemplate.update(eq(ResultRetentionJob.DELETE_OUTBOX_BATCH_SQL), any(), eq(500)))
                    .thenAnswer(inv -> outboxCalls.getAndIncrement() == 0 ? 40 : 0);

            job.runRetentionCleanup();

            verify(jdbcTemplate, times(3)).update(
                    eq(ResultRetentionJob.DELETE_RESULTS_BATCH_SQL),
                    eq(OffsetDateTime.ofInstant(T0.minusSeconds(14L * 86400L), ZoneOffset.UTC)),
                    eq(500));
            verify(jdbcTemplate, times(1)).update(
                    eq(ResultRetentionJob.DELETE_OUTBOX_BATCH_SQL),
                    eq(OffsetDateTime.ofInstant(T0.minusSeconds(7L * 86400L), ZoneOffset.UTC)),
                    eq(500));
            assertThat(registry.get("monitor.urls.result.retention.deleted").counter().count())
                    .isEqualTo(1125.0);

            // Role gate skips cleanup when RESULT is not enabled
            roleProps.setActive(ProcessRoleProperties.Role.API);
            job.runRetentionCleanup();
            verify(jdbcTemplate, times(3)).update(
                    eq(ResultRetentionJob.DELETE_RESULTS_BATCH_SQL), any(), anyInt());
        }

        @Test
        void capsScheduledCleanupAtMaxBatchesPerTickToPreventSchedulerStarvation() {
            JdbcTemplate jdbcTemplate = mock(JdbcTemplate.class);
            ResultProperties props = new ResultProperties();
            props.setRetentionDays(14);
            props.setOutboxRetentionDays(7);
            props.setRetentionDeleteBatchSize(100);
            ProcessRoleProperties roleProps = new ProcessRoleProperties();
            roleProps.setActive(ProcessRoleProperties.Role.RESULT);
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            ResultProcessorMetrics metrics = new ResultProcessorMetrics(registry);
            Clock fixedClock = Clock.fixed(T0, ZoneOffset.UTC);

            ResultRetentionJob job = new ResultRetentionJob(jdbcTemplate, props, roleProps, metrics, fixedClock);

            // Simulate unbounded aged backlog always returning full batchSize=100 rows
            when(jdbcTemplate.update(eq(ResultRetentionJob.DELETE_RESULTS_BATCH_SQL), any(), eq(100)))
                    .thenReturn(100);
            when(jdbcTemplate.update(eq(ResultRetentionJob.DELETE_OUTBOX_BATCH_SQL), any(), eq(100)))
                    .thenReturn(100);

            job.runRetentionCleanup();

            verify(jdbcTemplate, times(ResultRetentionJob.DEFAULT_MAX_CLEANUP_BATCHES)).update(
                    eq(ResultRetentionJob.DELETE_RESULTS_BATCH_SQL), any(), eq(100));
            verify(jdbcTemplate, times(ResultRetentionJob.DEFAULT_MAX_CLEANUP_BATCHES)).update(
                    eq(ResultRetentionJob.DELETE_OUTBOX_BATCH_SQL), any(), eq(100));
            assertThat(registry.get("monitor.urls.result.retention.deleted").counter().count())
                    .isEqualTo(ResultRetentionJob.DEFAULT_MAX_CLEANUP_BATCHES * 100.0);

            assertThatThrownBy(() -> job.pruneResultsOlderThan(T0, 100, 0))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> job.pruneOutboxOlderThan(T0, 100, 0))
                    .isInstanceOf(IllegalArgumentException.class);
        }

        @Test
        void usesSkipLockedUpdatesMetricsPerBatchAndIsolatesResultsVsOutboxErrors() {
            assertThat(ResultRetentionJob.DELETE_RESULTS_BATCH_SQL).contains("FOR UPDATE SKIP LOCKED");
            assertThat(ResultRetentionJob.DELETE_OUTBOX_BATCH_SQL).contains("FOR UPDATE SKIP LOCKED");

            JdbcTemplate jdbcTemplate = mock(JdbcTemplate.class);
            ResultProperties props = new ResultProperties();
            props.setRetentionDeleteBatchSize(100);
            ProcessRoleProperties roleProps = new ProcessRoleProperties();
            roleProps.setActive(ProcessRoleProperties.Role.RESULT);
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            ResultProcessorMetrics metrics = new ResultProcessorMetrics(registry);
            Clock fixedClock = Clock.fixed(T0, ZoneOffset.UTC);

            ResultRetentionJob job = new ResultRetentionJob(jdbcTemplate, props, roleProps, metrics, fixedClock);

            AtomicInteger resultsCalls = new AtomicInteger(0);
            when(jdbcTemplate.update(eq(ResultRetentionJob.DELETE_RESULTS_BATCH_SQL), any(), eq(100)))
                    .thenAnswer(inv -> {
                        if (resultsCalls.getAndIncrement() == 0) {
                            return 100;
                        }
                        throw new QueryTimeoutException("transient lock timeout");
                    });
            when(jdbcTemplate.update(eq(ResultRetentionJob.DELETE_OUTBOX_BATCH_SQL), any(), eq(100)))
                    .thenReturn(12);

            job.runRetentionCleanup();

            // Batch 1 committed 100 rows before batch 2 failed -> metric still incremented
            assertThat(registry.get("monitor.urls.result.retention.deleted").counter().count())
                    .isEqualTo(100.0);
            // Outbox pruning still ran independently despite results pruning error
            verify(jdbcTemplate, times(1)).update(
                    eq(ResultRetentionJob.DELETE_OUTBOX_BATCH_SQL), any(), eq(100));
        }
    }

    @Nested
    class IncidentQueryServiceTests {

        @Test
        void enforcesOwnershipPaginationAndDateRangeValidation() {
            MonitorRepository monitorRepo = mock(MonitorRepository.class);
            MonitorRequestRepository requestRepo = mock(MonitorRequestRepository.class);
            IncidentRepository incidentRepo = mock(IncidentRepository.class);
            MonitorRequestResultRepository resultRepo = mock(MonitorRequestResultRepository.class);

            IncidentQueryService service = new IncidentQueryService(
                    monitorRepo, requestRepo, incidentRepo, resultRepo);

            UUID ownerId = UUID.randomUUID();
            UUID otherUserId = UUID.randomUUID();
            UUID monitorId = UUID.randomUUID();
            UUID requestId = UUID.randomUUID();

            Monitor ownedMonitor = new Monitor(ownerId, "Prod API", "https://example.com", true);
            ownedMonitor.setId(monitorId);
            MonitorRequest ownedRequest = new MonitorRequest();
            ownedRequest.setId(requestId);
            ownedRequest.setMonitorId(monitorId);

            when(monitorRepo.findById(monitorId)).thenReturn(Optional.of(ownedMonitor));
            when(requestRepo.findByIdAndMonitorId(requestId, monitorId)).thenReturn(Optional.of(ownedRequest));

            // Non-owner receives 404 resource not found
            assertThatThrownBy(() -> service.listMonitorIncidents(otherUserId, monitorId, null, null, 0, 20))
                    .isInstanceOf(IncidentResourceNotFoundException.class);
            assertThatThrownBy(() -> service.listRequestResults(otherUserId, monitorId, requestId, null, null, 0, 50))
                    .isInstanceOf(IncidentResourceNotFoundException.class);

            // Invalid from > to or out-of-bounds pagination raises 400 IllegalArgumentException
            assertThatThrownBy(() -> service.listRequestResults(
                    ownerId, monitorId, requestId, T0.plusSeconds(60), T0, 0, 50))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("from must not be after to");
            assertThatThrownBy(() -> service.listMonitorIncidents(ownerId, monitorId, null, null, -1, 20))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> service.listMonitorIncidents(ownerId, monitorId, null, null, 0, 101))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> service.listRequestResults(ownerId, monitorId, requestId, null, null, 0, 201))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> service.listMonitorIncidents(ownerId, monitorId, null, null, 200_000_000, 20))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("offset");
            assertThatThrownBy(() -> service.listRequestResults(ownerId, monitorId, requestId, null, null, 20_000_000, 200))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("offset");

            // Bounded results query delegates cleanly
            MonitorRequestResult resultRow = new MonitorRequestResult(
                    UUID.randomUUID(), requestId, true, 200, 35L, null, null, T0, T0.plusMillis(35));
            resultRow.setId(UUID.randomUUID());
            when(resultRepo.findByMonitorRequestIdAndCheckedAtBetween(
                    eq(requestId), eq(T0.minusSeconds(60)), eq(T0.plusSeconds(60)), any(Pageable.class)))
                    .thenReturn(new PageImpl<>(List.of(resultRow)));

            PagedResponse<CheckResultResponse> page = service.listRequestResults(
                    ownerId, monitorId, requestId, T0.minusSeconds(60), T0.plusSeconds(60), 0, 50);
            assertThat(page.items()).hasSize(1);
            assertThat(page.items().get(0).httpStatusCode()).isEqualTo(200);
        }
    }

    @Nested
    class IncidentControllerStandaloneTests {

        private final IncidentQueryService queryService = mock(IncidentQueryService.class);
        private final MockMvc mockMvc = MockMvcBuilders
                .standaloneSetup(new IncidentController(queryService))
                .setControllerAdvice(new IncidentExceptionHandler())
                .build();

        @Test
        void listsIncidentsGetsIncidentAndListsResultsWithoutResponseBodySnippetField() throws Exception {
            UUID userId = UUID.randomUUID();
            UUID monitorId = UUID.randomUUID();
            UUID requestId = UUID.randomUUID();
            UUID incidentId = UUID.randomUUID();
            TestingAuthenticationToken auth = new TestingAuthenticationToken(
                    userId.toString(), null, "ROLE_USER");

            IncidentResponse incidentResp = new IncidentResponse(
                    incidentId, requestId, T0, null, false, 3, T0);
            when(queryService.listMonitorIncidents(userId, monitorId, requestId, false, 0, 20))
                    .thenReturn(new PagedResponse<>(List.of(incidentResp), 0, 20, 1L, 1, false));
            when(queryService.getIncident(userId, incidentId)).thenReturn(incidentResp);

            CheckResultResponse resultResp = new CheckResultResponse(
                    UUID.randomUUID(), UUID.randomUUID(), requestId, false, 503, 180L,
                    "HTTP_STATUS_MISMATCH", "Expected 200 but got 503", T0, T0.plusMillis(180));
            when(queryService.listRequestResults(userId, monitorId, requestId, T0, T0.plusSeconds(600), 0, 50))
                    .thenReturn(new PagedResponse<>(List.of(resultResp), 0, 50, 1L, 1, false));

            mockMvc.perform(get("/api/v1/monitors/{monitorId}/incidents", monitorId)
                            .param("requestId", requestId.toString())
                            .param("resolved", "false")
                            .principal(auth)
                            .accept(MediaType.APPLICATION_JSON))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.items[0].id").value(incidentId.toString()))
                    .andExpect(jsonPath("$.items[0].isResolved").value(false))
                    .andExpect(jsonPath("$.items[0].failureCount").value(3));

            mockMvc.perform(get("/api/v1/incidents/{incidentId}", incidentId)
                            .principal(auth)
                            .accept(MediaType.APPLICATION_JSON))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.id").value(incidentId.toString()))
                    .andExpect(jsonPath("$.failureCount").value(3));

            String resultsBody = mockMvc.perform(
                            get("/api/v1/monitors/{monitorId}/requests/{requestId}/results", monitorId, requestId)
                                    .param("from", T0.toString())
                                    .param("to", T0.plusSeconds(600).toString())
                                    .principal(auth)
                                    .accept(MediaType.APPLICATION_JSON))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.items[0].isSuccess").value(false))
                    .andExpect(jsonPath("$.items[0].httpStatusCode").value(503))
                    .andExpect(jsonPath("$.items[0].errorType").value("HTTP_STATUS_MISMATCH"))
                    .andReturn()
                    .getResponse()
                    .getContentAsString();

            JsonNode resultsTree = OBJECT_MAPPER.readTree(resultsBody);
            JsonNode firstItem = resultsTree.get("items").get(0);
            assertThat(firstItem.has("responseBody")).isFalse();
            assertThat(firstItem.has("bodySnippet")).isFalse();
            assertThat(firstItem.has("responseSnippet")).isFalse();
        }

        @Test
        void returns404OnOwnershipOrMissing400OnBadRangeOrPaginationAnd401WhenUnauthenticated() throws Exception {
            UUID userId = UUID.randomUUID();
            UUID monitorId = UUID.randomUUID();
            UUID requestId = UUID.randomUUID();
            UUID incidentId = UUID.randomUUID();
            TestingAuthenticationToken auth = new TestingAuthenticationToken(
                    userId.toString(), null, "ROLE_USER");

            when(queryService.getIncident(userId, incidentId))
                    .thenThrow(new IncidentResourceNotFoundException("Incident not found: " + incidentId));
            mockMvc.perform(get("/api/v1/incidents/{incidentId}", incidentId)
                            .principal(auth))
                    .andExpect(status().isNotFound())
                    .andExpect(jsonPath("$.status").value(404))
                    .andExpect(jsonPath("$.message").value("Incident not found: " + incidentId));

            when(queryService.listRequestResults(
                    userId, monitorId, requestId, T0.plusSeconds(60), T0, 0, 50))
                    .thenThrow(new IllegalArgumentException("from must not be after to"));
            mockMvc.perform(get("/api/v1/monitors/{monitorId}/requests/{requestId}/results", monitorId, requestId)
                            .param("from", T0.plusSeconds(60).toString())
                            .param("to", T0.toString())
                            .principal(auth))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.status").value(400))
                    .andExpect(jsonPath("$.message").value("from must not be after to"));

            when(queryService.listMonitorIncidents(userId, monitorId, null, null, -1, 20))
                    .thenThrow(new IllegalArgumentException("page must be >= 0"));
            mockMvc.perform(get("/api/v1/monitors/{monitorId}/incidents", monitorId)
                            .param("page", "-1")
                            .principal(auth))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.status").value(400))
                    .andExpect(jsonPath("$.message").value("page must be >= 0"));

            mockMvc.perform(get("/api/v1/incidents/{incidentId}", incidentId))
                    .andExpect(status().isUnauthorized())
                    .andExpect(jsonPath("$.status").value(401));

            TestingAuthenticationToken nonUuidAuth = new TestingAuthenticationToken(
                    "not-a-uuid", null, "ROLE_USER");
            mockMvc.perform(get("/api/v1/incidents/{incidentId}", incidentId)
                            .principal(nonUuidAuth))
                    .andExpect(status().isUnauthorized())
                    .andExpect(jsonPath("$.status").value(401));
        }
    }
}
