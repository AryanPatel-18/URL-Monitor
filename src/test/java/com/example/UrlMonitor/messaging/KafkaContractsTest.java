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
        NewTopic checksResultsDlq = config.checksResultsDlqTopic();
        NewTopic notifications = config.notificationsTopic();
        NewTopic notificationsRetry = config.notificationsRetryTopic();
        NewTopic notificationsDlq = config.notificationsDlqTopic();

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

        assertThat(checksResultsDlq.name()).isEqualTo(KafkaTopics.CHECKS_RESULTS_DLQ);
        assertThat(checksResultsDlq.name()).isEqualTo("checks.results.dlq");
        assertThat(checksResultsDlq.numPartitions()).isEqualTo(3);
        assertThat(checksResultsDlq.replicationFactor()).isEqualTo((short) 1);

        assertThat(notifications.name()).isEqualTo(KafkaTopics.NOTIFICATIONS);
        assertThat(notifications.numPartitions()).isEqualTo(3);

        assertThat(notificationsRetry.name()).isEqualTo(KafkaTopics.NOTIFICATIONS_RETRY);
        assertThat(notificationsRetry.name()).isEqualTo("notifications.retry");
        assertThat(notificationsRetry.numPartitions()).isEqualTo(3);
        assertThat(notificationsRetry.replicationFactor()).isEqualTo((short) 1);

        assertThat(notificationsDlq.name()).isEqualTo(KafkaTopics.NOTIFICATIONS_DLQ);
        assertThat(notificationsDlq.name()).isEqualTo("notifications.dlq");
        assertThat(notificationsDlq.numPartitions()).isEqualTo(3);
        assertThat(notificationsDlq.replicationFactor()).isEqualTo((short) 1);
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

    @Test
    void checkResultEventPreservesExecutionAndOutcomeFields() {
        UUID executionId = UUID.randomUUID();
        UUID monitorRequestId = UUID.randomUUID();
        Instant checkedAt = Instant.now();
        Instant completedAt = checkedAt.plusMillis(142);

        CheckResultEvent successEvent = new CheckResultEvent(
                executionId,
                monitorRequestId,
                true,
                200,
                142L,
                null,
                null,
                checkedAt,
                completedAt
        );

        assertThat(successEvent.executionId()).isEqualTo(executionId);
        assertThat(successEvent.monitorRequestId()).isEqualTo(monitorRequestId);
        assertThat(successEvent.isSuccess()).isTrue();
        assertThat(successEvent.httpStatusCode()).isEqualTo(200);
        assertThat(successEvent.responseTimeMs()).isEqualTo(142L);
        assertThat(successEvent.errorType()).isNull();
        assertThat(successEvent.errorMessage()).isNull();
        assertThat(successEvent.checkedAt()).isEqualTo(checkedAt);
        assertThat(successEvent.completedAt()).isEqualTo(completedAt);

        CheckResultEvent failureEvent = new CheckResultEvent(
                executionId,
                monitorRequestId,
                false,
                503,
                250L,
                "HTTP_STATUS",
                "Expected 200 but received 503",
                checkedAt,
                completedAt
        );

        assertThat(failureEvent.isSuccess()).isFalse();
        assertThat(failureEvent.httpStatusCode()).isEqualTo(503);
        assertThat(failureEvent.errorType()).isEqualTo("HTTP_STATUS");
        assertThat(failureEvent.errorMessage()).isEqualTo("Expected 200 but received 503");
    }

    @Test
    void notificationEventPreservesIncidentContractFields() {
        UUID eventId = UUID.randomUUID();
        UUID incidentId = UUID.randomUUID();
        UUID monitorRequestId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        Instant occurredAt = Instant.now();

        NotificationEvent openedEvent = new NotificationEvent(
                eventId,
                incidentId,
                monitorRequestId,
                userId,
                "INCIDENT_OPENED",
                occurredAt,
                3
        );

        assertThat(openedEvent.eventId()).isEqualTo(eventId);
        assertThat(openedEvent.incidentId()).isEqualTo(incidentId);
        assertThat(openedEvent.monitorRequestId()).isEqualTo(monitorRequestId);
        assertThat(openedEvent.userId()).isEqualTo(userId);
        assertThat(openedEvent.notificationType()).isEqualTo("INCIDENT_OPENED");
        assertThat(openedEvent.occurredAt()).isEqualTo(occurredAt);
        assertThat(openedEvent.failureCount()).isEqualTo(3);

        NotificationEvent resolvedEvent = new NotificationEvent(
                UUID.randomUUID(),
                incidentId,
                monitorRequestId,
                userId,
                "INCIDENT_RESOLVED",
                occurredAt.plusSeconds(120),
                4
        );

        assertThat(resolvedEvent.notificationType()).isEqualTo("INCIDENT_RESOLVED");
        assertThat(resolvedEvent.failureCount()).isEqualTo(4);
    }
}
