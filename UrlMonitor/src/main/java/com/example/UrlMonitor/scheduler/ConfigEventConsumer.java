package com.example.UrlMonitor.scheduler;

import com.example.UrlMonitor.messaging.KafkaTopics;
import com.example.UrlMonitor.messaging.MonitorConfigEvent;
import com.example.UrlMonitor.observability.SchedulerMetrics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.ConsumerSeekAware;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;

/**
 * Consumes {@link KafkaTopics#MONITOR_CONFIG_EVENTS} with manual offset acknowledgment and
 * one-time startup seek to pre-snapshot Kafka end offsets (S-4).
 */
@Component
@Profile("!test")
public class ConfigEventConsumer implements ConsumerSeekAware {

    public static final String LISTENER_ID = "schedulerConfigEventListener";

    private static final Logger log = LoggerFactory.getLogger(ConfigEventConsumer.class);

    private final SchedulerCoordinator coordinator;
    private final ObjectMapper objectMapper;
    private final SchedulerMetrics metrics;
    private final long applyTimeoutMs;

    private final ConcurrentMap<TopicPartition, Long> initialOffsets = new ConcurrentHashMap<>();
    private final Set<TopicPartition> initialSeekDone = ConcurrentHashMap.newKeySet();

    @Autowired
    public ConfigEventConsumer(
            SchedulerCoordinator coordinator,
            ObjectMapper objectMapper,
            SchedulerProperties properties,
            ObjectProvider<SchedulerMetrics> metricsProvider) {
        this(coordinator, objectMapper, properties.getSendTimeoutMs(), metricsProvider.getIfAvailable());
    }

    public ConfigEventConsumer(
            SchedulerCoordinator coordinator,
            ObjectMapper objectMapper,
            long applyTimeoutMs,
            SchedulerMetrics metrics) {
        this.coordinator = Objects.requireNonNull(coordinator, "coordinator must not be null");
        this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper must not be null");
        this.applyTimeoutMs = Math.max(100L, applyTimeoutMs);
        this.metrics = metrics;
    }

    /**
     * Registers startup offsets captured prior to the PostgreSQL snapshot transaction.
     */
    public void setInitialOffsets(Map<TopicPartition, Long> offsets) {
        initialOffsets.clear();
        initialSeekDone.clear();
        if (offsets != null) {
            initialOffsets.putAll(offsets);
        }
    }

    @Override
    public void onPartitionsAssigned(Map<TopicPartition, Long> assignments, ConsumerSeekCallback callback) {
        if (assignments == null || assignments.isEmpty() || callback == null) {
            return;
        }
        for (TopicPartition partition : assignments.keySet()) {
            if (initialSeekDone.add(partition)) {
                Long targetOffset = initialOffsets.get(partition);
                if (targetOffset != null) {
                    callback.seek(partition.topic(), partition.partition(), targetOffset);
                }
            }
        }
    }

    @KafkaListener(
            id = LISTENER_ID,
            topics = KafkaTopics.MONITOR_CONFIG_EVENTS,
            groupId = "${monitor.scheduler.kafka-consumer-group:scheduler-config-consumer}",
            containerFactory = "schedulerKafkaListenerContainerFactory"
    )
    public void onMessage(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        if (record == null || acknowledgment == null) {
            return;
        }

        final MonitorConfigEvent event;
        try {
            if (record.value() == null || record.value().isBlank()) {
                throw new IllegalArgumentException("Empty config event payload");
            }
            event = objectMapper.readValue(record.value(), MonitorConfigEvent.class);
            if (event == null || event.monitorRequestId() == null || event.eventType() == null || event.version() < 1L) {
                throw new IllegalArgumentException("Missing required MonitorConfigEvent fields");
            }
        } catch (Exception ex) {
            log.error("Ignoring malformed config event at {}-{} offset {}: {}",
                    record.topic(), record.partition(), record.offset(), ex.getMessage());
            if (metrics != null) {
                metrics.incrementConfigEvent("malformed");
            }
            acknowledgment.acknowledge();
            return;
        }

        try {
            coordinator.applyConfigEvent(event).get(applyTimeoutMs, TimeUnit.MILLISECONDS);
            acknowledgment.acknowledge();
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            log.warn("Interrupted while applying config event {} (version={}); leaving offset uncommitted",
                    event.monitorRequestId(), event.version());
        } catch (Exception ex) {
            throw new IllegalStateException(
                    "Failed to apply config event " + event.monitorRequestId() + " version=" + event.version(),
                    ex
            );
        }
    }
}
