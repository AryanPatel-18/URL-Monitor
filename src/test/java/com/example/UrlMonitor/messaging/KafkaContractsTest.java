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
        NewTopic checksResults = config.checksResultsTopic();
        NewTopic notifications = config.notificationsTopic();

        assertThat(configEvents.name()).isEqualTo(KafkaTopics.MONITOR_CONFIG_EVENTS);
        assertThat(configEvents.numPartitions()).isEqualTo(3);
        assertThat(configEvents.replicationFactor()).isEqualTo((short) 1);

        assertThat(checksDue.name()).isEqualTo(KafkaTopics.CHECKS_DUE);
        assertThat(checksDue.numPartitions()).isEqualTo(6);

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
}
