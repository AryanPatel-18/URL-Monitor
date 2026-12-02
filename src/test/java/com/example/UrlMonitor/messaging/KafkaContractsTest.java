package com.example.UrlMonitor.messaging;

import org.apache.kafka.clients.admin.NewTopic;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

class KafkaContractsTest {

    @Test
    void topicBeansUseApprovedPartitionCounts() {
        KafkaTopicConfig config = new KafkaTopicConfig(1);

        NewTopic configEvents = config.monitorConfigEventsTopic();
        NewTopic checksDue = config.checksDueTopic();
        NewTopic checksDueRetry = config.checksDueRetryTopic();
        NewTopic checksDueDlq = config.checksDueDlqTopic();
        NewTopic checksResults = config.checksResultsTopic();
        NewTopic notifications = config.notificationsTopic();

        assertThat(configEvents.name()).isEqualTo(KafkaTopics.MONITOR_CONFIG_EVENTS);
        assertThat(configEvents.numPartitions()).isEqualTo(3);
        assertThat(configEvents.replicationFactor()).isEqualTo((short) 1);

        assertThat(checksDue.name()).isEqualTo(KafkaTopics.CHECKS_DUE);
        assertThat(checksDue.numPartitions()).isEqualTo(6);

        assertThat(checksDueRetry.name()).isEqualTo("checks.due.retry");
        assertThat(checksDueRetry.numPartitions()).isEqualTo(3);
        assertThat(checksDueRetry.replicationFactor()).isEqualTo((short) 1);

        assertThat(checksDueDlq.name()).isEqualTo("checks.due.dlq");
        assertThat(checksDueDlq.numPartitions()).isEqualTo(3);
        assertThat(checksDueDlq.replicationFactor()).isEqualTo((short) 1);

        assertThat(checksResults.name()).isEqualTo(KafkaTopics.CHECKS_RESULTS);
        assertThat(checksResults.numPartitions()).isEqualTo(6);

        assertThat(notifications.name()).isEqualTo(KafkaTopics.NOTIFICATIONS);
        assertThat(notifications.numPartitions()).isEqualTo(3);
    }

    @Test
    void topicConfigRejectsNonPositiveReplicationFactor() {
        assertThatIllegalArgumentException().isThrownBy(() -> new KafkaTopicConfig(0));
    }

    @Test
    void monitorConfigEventDefaultsSchemaVersionToOne() {
        Instant now = Instant.now();
        MonitorConfigEvent event = new MonitorConfigEvent(
                UUID.randomUUID(),
                MonitorConfigEventType.REQUEST_CREATED,
                UUID.randomUUID(),
                UUID.randomUUID(),
                1L,
                now,
                60,
                5000,
                now,
                true
        );

        assertThat(event.schemaVersion()).isEqualTo(MonitorConfigEvent.CURRENT_SCHEMA_VERSION);
        assertThat(event.effectiveActive()).isTrue();
    }

    @Test
    void checkDueEventAcceptsValidThinContract() {
        UUID executionId = UUID.randomUUID();
        UUID monitorRequestId = UUID.randomUUID();
        Instant scheduledAt = Instant.now();

        CheckDueEvent event = new CheckDueEvent(executionId, monitorRequestId, scheduledAt, 5000, 1L);

        assertThat(event.executionId()).isEqualTo(executionId);
        assertThat(event.monitorRequestId()).isEqualTo(monitorRequestId);
        assertThat(event.scheduledAt()).isEqualTo(scheduledAt);
        assertThat(event.timeoutMs()).isEqualTo(5000);
        assertThat(event.configVersion()).isEqualTo(1L);
    }

    @Test
    void checkDueEventRejectsInvalidFields() {
        UUID executionId = UUID.randomUUID();
        UUID monitorRequestId = UUID.randomUUID();
        Instant scheduledAt = Instant.now();

        assertThatIllegalArgumentException().isThrownBy(() ->
                new CheckDueEvent(null, monitorRequestId, scheduledAt, 5000, 1L));
        assertThatIllegalArgumentException().isThrownBy(() ->
                new CheckDueEvent(executionId, null, scheduledAt, 5000, 1L));
        assertThatIllegalArgumentException().isThrownBy(() ->
                new CheckDueEvent(executionId, monitorRequestId, null, 5000, 1L));
        assertThatIllegalArgumentException().isThrownBy(() ->
                new CheckDueEvent(executionId, monitorRequestId, scheduledAt, null, 1L));
        assertThatIllegalArgumentException().isThrownBy(() ->
                new CheckDueEvent(executionId, monitorRequestId, scheduledAt, 0, 1L));
        assertThatIllegalArgumentException().isThrownBy(() ->
                new CheckDueEvent(executionId, monitorRequestId, scheduledAt, -100, 1L));
        assertThatIllegalArgumentException().isThrownBy(() ->
                new CheckDueEvent(executionId, monitorRequestId, scheduledAt, 5000, null));
        assertThatIllegalArgumentException().isThrownBy(() ->
                new CheckDueEvent(executionId, monitorRequestId, scheduledAt, 5000, 0L));
    }
}
