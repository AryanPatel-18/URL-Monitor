package com.example.UrlMonitor.messaging;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Explicit Kafka topic declarations enforcing K-1 partition counts (3/6/6/3).
 *
 * <p>Replication factor defaults to 1 for local single-broker development;
 * production replication factor (K-2) remains OPEN for Phase 8.
 */
@Configuration
public class KafkaTopicConfig {

    private final int replicationFactor;

    public KafkaTopicConfig(
            @Value("${monitor.kafka.topic-replication-factor:1}") int replicationFactor) {
        if (replicationFactor < 1) {
            throw new IllegalArgumentException("monitor.kafka.topic-replication-factor must be >= 1");
        }
        this.replicationFactor = replicationFactor;
    }

    @Bean
    public NewTopic monitorConfigEventsTopic() {
        return TopicBuilder.name(KafkaTopics.MONITOR_CONFIG_EVENTS)
                .partitions(KafkaTopics.MONITOR_CONFIG_EVENTS_PARTITIONS)
                .replicas(replicationFactor)
                .build();
    }

    @Bean
    public NewTopic checksDueTopic() {
        return TopicBuilder.name(KafkaTopics.CHECKS_DUE)
                .partitions(KafkaTopics.CHECKS_DUE_PARTITIONS)
                .replicas(replicationFactor)
                .build();
    }

    @Bean
    public NewTopic checksDueRetryTopic() {
        return TopicBuilder.name(KafkaTopics.CHECKS_DUE_RETRY)
                .partitions(KafkaTopics.CHECKS_DUE_RETRY_PARTITIONS)
                .replicas(replicationFactor)
                .build();
    }

    @Bean
    public NewTopic checksDueDlqTopic() {
        return TopicBuilder.name(KafkaTopics.CHECKS_DUE_DLQ)
                .partitions(KafkaTopics.CHECKS_DUE_DLQ_PARTITIONS)
                .replicas(replicationFactor)
                .build();
    }

    @Bean
    public NewTopic checksResultsTopic() {
        return TopicBuilder.name(KafkaTopics.CHECKS_RESULTS)
                .partitions(KafkaTopics.CHECKS_RESULTS_PARTITIONS)
                .replicas(replicationFactor)
                .build();
    }

    @Bean
    public NewTopic checksResultsDlqTopic() {
        return TopicBuilder.name(KafkaTopics.CHECKS_RESULTS_DLQ)
                .partitions(KafkaTopics.CHECKS_RESULTS_DLQ_PARTITIONS)
                .replicas(replicationFactor)
                .build();
    }

    @Bean
    public NewTopic notificationsTopic() {
        return TopicBuilder.name(KafkaTopics.NOTIFICATIONS)
                .partitions(KafkaTopics.NOTIFICATIONS_PARTITIONS)
                .replicas(replicationFactor)
                .build();
    }

    @Bean
    public NewTopic notificationsRetryTopic() {
        return TopicBuilder.name(KafkaTopics.NOTIFICATIONS_RETRY)
                .partitions(KafkaTopics.NOTIFICATIONS_RETRY_PARTITIONS)
                .replicas(replicationFactor)
                .build();
    }

    @Bean
    public NewTopic notificationsDlqTopic() {
        return TopicBuilder.name(KafkaTopics.NOTIFICATIONS_DLQ)
                .partitions(KafkaTopics.NOTIFICATIONS_DLQ_PARTITIONS)
                .replicas(replicationFactor)
                .build();
    }
}
