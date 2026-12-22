package com.example.UrlMonitor.scheduler;

import com.example.UrlMonitor.messaging.CheckDueEvent;
import com.example.UrlMonitor.messaging.KafkaTopics;
import com.example.UrlMonitor.observability.SchedulerMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CheckDueProducerTests {

    private KafkaTemplate<String, String> kafkaTemplate;
    private ObjectMapper objectMapper;
    private SimpleMeterRegistry meterRegistry;
    private CheckDueProducer producer;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        kafkaTemplate = mock(KafkaTemplate.class);
        objectMapper = JsonMapper.builder().build();
        meterRegistry = new SimpleMeterRegistry();
        SchedulerMetrics metrics = new SchedulerMetrics(meterRegistry);
        producer = new CheckDueProducer(kafkaTemplate, objectMapper, metrics);
    }

    @Test
    @SuppressWarnings("unchecked")
    void publishesThinCheckDueEventKeyedByMonitorRequestIdAndRecordsSuccessMetric() throws Exception {
        UUID executionId = UUID.randomUUID();
        UUID monitorRequestId = UUID.randomUUID();
        Instant scheduledAt = Instant.parse("2026-11-30T10:01:00Z");
        CheckDueEvent event = new CheckDueEvent(executionId, monitorRequestId, scheduledAt, 5000, 3L);

        when(kafkaTemplate.send(eq(KafkaTopics.CHECKS_DUE), eq(monitorRequestId.toString()), anyString()))
                .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));

        producer.publish(event).get();

        ArgumentCaptor<String> payloadCaptor = ArgumentCaptor.forClass(String.class);
        verify(kafkaTemplate).send(
                eq(KafkaTopics.CHECKS_DUE),
                eq(monitorRequestId.toString()),
                payloadCaptor.capture()
        );

        CheckDueEvent deserialized = objectMapper.readValue(payloadCaptor.getValue(), CheckDueEvent.class);
        assertThat(deserialized).isEqualTo(event);
        assertThat(meterRegistry.get("monitor.urls.scheduler.kafka.publish.latency")
                .tag("outcome", "success").timer().count()).isEqualTo(1L);
    }

    @Test
    void recordsFailureLatencyWhenKafkaSendFails() {
        UUID executionId = UUID.randomUUID();
        UUID monitorRequestId = UUID.randomUUID();
        CheckDueEvent event = new CheckDueEvent(
                executionId, monitorRequestId, Instant.parse("2026-11-30T10:02:00Z"), 5000, 1L);

        when(kafkaTemplate.send(eq(KafkaTopics.CHECKS_DUE), eq(monitorRequestId.toString()), anyString()))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("broker timeout")));

        CompletableFuture<SendResult<String, String>> result = producer.publish(event);
        assertThat(result).isCompletedExceptionally();
        assertThat(meterRegistry.get("monitor.urls.scheduler.kafka.publish.latency")
                .tag("outcome", "failure").timer().count()).isEqualTo(1L);
    }
}
