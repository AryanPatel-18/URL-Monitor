package com.example.UrlMonitor.scheduler;

import com.example.UrlMonitor.messaging.KafkaTopics;
import com.example.UrlMonitor.messaging.MonitorConfigEvent;
import com.example.UrlMonitor.messaging.MonitorConfigEventType;
import com.example.UrlMonitor.observability.SchedulerMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.listener.ConsumerSeekAware;
import org.springframework.kafka.support.Acknowledgment;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ConfigEventConsumerTests {

    private SchedulerCoordinator coordinator;
    private ObjectMapper objectMapper;
    private SimpleMeterRegistry meterRegistry;
    private ConfigEventConsumer consumer;

    @BeforeEach
    void setUp() {
        coordinator = mock(SchedulerCoordinator.class);
        objectMapper = JsonMapper.builder().build();
        meterRegistry = new SimpleMeterRegistry();
        SchedulerMetrics metrics = new SchedulerMetrics(meterRegistry);
        consumer = new ConfigEventConsumer(coordinator, objectMapper, 2000L, metrics);
    }

    @Test
    void seeksToInitialOffsetsOnlyOnceAcrossRebalances() {
        TopicPartition p0 = new TopicPartition(KafkaTopics.MONITOR_CONFIG_EVENTS, 0);
        TopicPartition p1 = new TopicPartition(KafkaTopics.MONITOR_CONFIG_EVENTS, 1);
        consumer.setInitialOffsets(Map.of(p0, 42L, p1, 7L));

        ConsumerSeekAware.ConsumerSeekCallback callback = mock(ConsumerSeekAware.ConsumerSeekCallback.class);
        consumer.onPartitionsAssigned(Map.of(p0, 0L, p1, 0L), callback);

        verify(callback, times(1)).seek(KafkaTopics.MONITOR_CONFIG_EVENTS, 0, 42L);
        verify(callback, times(1)).seek(KafkaTopics.MONITOR_CONFIG_EVENTS, 1, 7L);

        // Subsequent rebalance for p0 must NOT re-seek to stale startup offset
        consumer.onPartitionsAssigned(Map.of(p0, 100L), callback);
        verify(callback, times(1)).seek(KafkaTopics.MONITOR_CONFIG_EVENTS, 0, 42L);
    }

    @Test
    void acknowledgesOffsetOnlyAfterCoordinatorCompletes() {
        MonitorConfigEvent event = new MonitorConfigEvent(
                UUID.randomUUID(),
                MonitorConfigEventType.REQUEST_CREATED,
                UUID.randomUUID(),
                UUID.randomUUID(),
                1L,
                Instant.parse("2026-11-30T10:00:00Z"),
                60,
                5000,
                Instant.parse("2026-11-30T10:00:00Z"),
                true
        );
        String json = objectMapper.writeValueAsString(event);
        ConsumerRecord<String, String> record = new ConsumerRecord<>(
                KafkaTopics.MONITOR_CONFIG_EVENTS, 0, 10L, event.monitorRequestId().toString(), json);
        Acknowledgment ack = mock(Acknowledgment.class);

        when(coordinator.applyConfigEvent(event)).thenReturn(CompletableFuture.completedFuture(null));
        consumer.onMessage(record, ack);

        verify(coordinator, times(1)).applyConfigEvent(event);
        verify(ack, times(1)).acknowledge();
    }

    @Test
    void doesNotAcknowledgeWhenCoordinatorFails() {
        MonitorConfigEvent event = new MonitorConfigEvent(
                UUID.randomUUID(),
                MonitorConfigEventType.REQUEST_UPDATED,
                UUID.randomUUID(),
                UUID.randomUUID(),
                2L,
                Instant.parse("2026-11-30T10:01:00Z"),
                60,
                5000,
                Instant.parse("2026-11-30T10:01:00Z"),
                true
        );
        String json = objectMapper.writeValueAsString(event);
        ConsumerRecord<String, String> record = new ConsumerRecord<>(
                KafkaTopics.MONITOR_CONFIG_EVENTS, 0, 11L, event.monitorRequestId().toString(), json);
        Acknowledgment ack = mock(Acknowledgment.class);

        when(coordinator.applyConfigEvent(any()))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("apply error")));

        assertThatThrownBy(() -> consumer.onMessage(record, ack))
                .isInstanceOf(IllegalStateException.class);
        verify(ack, never()).acknowledge();
    }

    @Test
    void acknowledgesMalformedPayloadAndIncrementsMalformedMetric() {
        ConsumerRecord<String, String> record = new ConsumerRecord<>(
                KafkaTopics.MONITOR_CONFIG_EVENTS, 0, 12L, "bad-key", "{not-valid-json");
        Acknowledgment ack = mock(Acknowledgment.class);

        consumer.onMessage(record, ack);

        verify(coordinator, never()).applyConfigEvent(any());
        verify(ack, times(1)).acknowledge();
        assertThat(meterRegistry.get("monitor.urls.scheduler.config.events")
                .tag("outcome", "malformed").counter().count()).isEqualTo(1.0);
    }
}
