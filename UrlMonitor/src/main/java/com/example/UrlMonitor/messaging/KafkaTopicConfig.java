package com.example.UrlMonitor.messaging;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Explicit Kafka topic declarations enforcing K-1/C-2 partition counts (3/6/6/3 default),
 * K-2 replication / min.insync.replicas bounds, and K-9 tiered {@code cleanup.policy=delete}
 * {@code retention.ms} policies across all 9 topics.
 */
@Configuration
public class KafkaTopicConfig {

    public static final long RETENTION_24H_MS = 86_400_000L;
    public static final long RETENTION_7D_MS = 604_800_000L;
    public static final long RETENTION_30D_MS = 2_592_000_000L;

    private final int replicationFactor;
    private final int minInSyncReplicas;
    private final int configEventsPartitions;
    private final int checksDuePartitions;
    private final int checksDueRetryPartitions;
    private final int checksDueDlqPartitions;
    private final int checksResultsPartitions;
    private final int checksResultsDlqPartitions;
    private final int notificationsPartitions;
    private final int notificationsRetryPartitions;
    private final int notificationsDlqPartitions;
    private final long configEventsRetentionMs;
    private final long checksDueRetentionMs;
    private final long checksDueRetryRetentionMs;
    private final long checksDueDlqRetentionMs;
    private final long checksResultsRetentionMs;
    private final long checksResultsDlqRetentionMs;
    private final long notificationsRetentionMs;
    private final long notificationsRetryRetentionMs;
    private final long notificationsDlqRetentionMs;

    /**
     * Backward-compatible constructor using K-1 partition defaults, K-9 retention defaults,
     * and {@code min.insync.replicas=1}.
     */
    public KafkaTopicConfig(int replicationFactor) {
        this(
                replicationFactor,
                1,
                KafkaTopics.MONITOR_CONFIG_EVENTS_PARTITIONS,
                KafkaTopics.CHECKS_DUE_PARTITIONS,
                KafkaTopics.CHECKS_DUE_RETRY_PARTITIONS,
                KafkaTopics.CHECKS_DUE_DLQ_PARTITIONS,
                KafkaTopics.CHECKS_RESULTS_PARTITIONS,
                KafkaTopics.CHECKS_RESULTS_DLQ_PARTITIONS,
                KafkaTopics.NOTIFICATIONS_PARTITIONS,
                KafkaTopics.NOTIFICATIONS_RETRY_PARTITIONS,
                KafkaTopics.NOTIFICATIONS_DLQ_PARTITIONS,
                RETENTION_7D_MS,
                RETENTION_24H_MS,
                RETENTION_24H_MS,
                RETENTION_30D_MS,
                RETENTION_24H_MS,
                RETENTION_30D_MS,
                RETENTION_7D_MS,
                RETENTION_7D_MS,
                RETENTION_30D_MS
        );
    }

    @Autowired
    public KafkaTopicConfig(
            @Value("${monitor.kafka.topic-replication-factor:1}") int replicationFactor,
            @Value("${monitor.kafka.min-insync-replicas:1}") int minInSyncReplicas,
            @Value("${monitor.kafka.partitions.config-events:" + KafkaTopics.MONITOR_CONFIG_EVENTS_PARTITIONS + "}") int configEventsPartitions,
            @Value("${monitor.kafka.partitions.checks-due:" + KafkaTopics.CHECKS_DUE_PARTITIONS + "}") int checksDuePartitions,
            @Value("${monitor.kafka.partitions.checks-due-retry:" + KafkaTopics.CHECKS_DUE_RETRY_PARTITIONS + "}") int checksDueRetryPartitions,
            @Value("${monitor.kafka.partitions.checks-due-dlq:" + KafkaTopics.CHECKS_DUE_DLQ_PARTITIONS + "}") int checksDueDlqPartitions,
            @Value("${monitor.kafka.partitions.checks-results:" + KafkaTopics.CHECKS_RESULTS_PARTITIONS + "}") int checksResultsPartitions,
            @Value("${monitor.kafka.partitions.checks-results-dlq:" + KafkaTopics.CHECKS_RESULTS_DLQ_PARTITIONS + "}") int checksResultsDlqPartitions,
            @Value("${monitor.kafka.partitions.notifications:" + KafkaTopics.NOTIFICATIONS_PARTITIONS + "}") int notificationsPartitions,
            @Value("${monitor.kafka.partitions.notifications-retry:" + KafkaTopics.NOTIFICATIONS_RETRY_PARTITIONS + "}") int notificationsRetryPartitions,
            @Value("${monitor.kafka.partitions.notifications-dlq:" + KafkaTopics.NOTIFICATIONS_DLQ_PARTITIONS + "}") int notificationsDlqPartitions,
            @Value("${monitor.kafka.retention-ms.config-events:" + RETENTION_7D_MS + "}") long configEventsRetentionMs,
            @Value("${monitor.kafka.retention-ms.checks-due:" + RETENTION_24H_MS + "}") long checksDueRetentionMs,
            @Value("${monitor.kafka.retention-ms.checks-due-retry:" + RETENTION_24H_MS + "}") long checksDueRetryRetentionMs,
            @Value("${monitor.kafka.retention-ms.checks-due-dlq:" + RETENTION_30D_MS + "}") long checksDueDlqRetentionMs,
            @Value("${monitor.kafka.retention-ms.checks-results:" + RETENTION_24H_MS + "}") long checksResultsRetentionMs,
            @Value("${monitor.kafka.retention-ms.checks-results-dlq:" + RETENTION_30D_MS + "}") long checksResultsDlqRetentionMs,
            @Value("${monitor.kafka.retention-ms.notifications:" + RETENTION_7D_MS + "}") long notificationsRetentionMs,
            @Value("${monitor.kafka.retention-ms.notifications-retry:" + RETENTION_7D_MS + "}") long notificationsRetryRetentionMs,
            @Value("${monitor.kafka.retention-ms.notifications-dlq:" + RETENTION_30D_MS + "}") long notificationsDlqRetentionMs) {
        if (replicationFactor < 1) {
            throw new IllegalArgumentException("monitor.kafka.topic-replication-factor must be >= 1");
        }
        if (minInSyncReplicas < 1 || minInSyncReplicas > replicationFactor) {
            throw new IllegalArgumentException(
                    "monitor.kafka.min-insync-replicas must be between 1 and topic-replication-factor");
        }
        this.replicationFactor = replicationFactor;
        this.minInSyncReplicas = minInSyncReplicas;
        this.configEventsPartitions = requirePositivePartitions(configEventsPartitions, "config-events");
        this.checksDuePartitions = requirePositivePartitions(checksDuePartitions, "checks-due");
        this.checksDueRetryPartitions = requirePositivePartitions(checksDueRetryPartitions, "checks-due-retry");
        this.checksDueDlqPartitions = requirePositivePartitions(checksDueDlqPartitions, "checks-due-dlq");
        this.checksResultsPartitions = requirePositivePartitions(checksResultsPartitions, "checks-results");
        this.checksResultsDlqPartitions = requirePositivePartitions(checksResultsDlqPartitions, "checks-results-dlq");
        this.notificationsPartitions = requirePositivePartitions(notificationsPartitions, "notifications");
        this.notificationsRetryPartitions = requirePositivePartitions(notificationsRetryPartitions, "notifications-retry");
        this.notificationsDlqPartitions = requirePositivePartitions(notificationsDlqPartitions, "notifications-dlq");
        this.configEventsRetentionMs = requirePositiveRetention(configEventsRetentionMs, "config-events");
        this.checksDueRetentionMs = requirePositiveRetention(checksDueRetentionMs, "checks-due");
        this.checksDueRetryRetentionMs = requirePositiveRetention(checksDueRetryRetentionMs, "checks-due-retry");
        this.checksDueDlqRetentionMs = requirePositiveRetention(checksDueDlqRetentionMs, "checks-due-dlq");
        this.checksResultsRetentionMs = requirePositiveRetention(checksResultsRetentionMs, "checks-results");
        this.checksResultsDlqRetentionMs = requirePositiveRetention(checksResultsDlqRetentionMs, "checks-results-dlq");
        this.notificationsRetentionMs = requirePositiveRetention(notificationsRetentionMs, "notifications");
        this.notificationsRetryRetentionMs = requirePositiveRetention(notificationsRetryRetentionMs, "notifications-retry");
        this.notificationsDlqRetentionMs = requirePositiveRetention(notificationsDlqRetentionMs, "notifications-dlq");
    }

    @Bean
    public NewTopic monitorConfigEventsTopic() {
        return buildTopic(KafkaTopics.MONITOR_CONFIG_EVENTS, configEventsPartitions, configEventsRetentionMs);
    }

    @Bean
    public NewTopic checksDueTopic() {
        return buildTopic(KafkaTopics.CHECKS_DUE, checksDuePartitions, checksDueRetentionMs);
    }

    @Bean
    public NewTopic checksDueRetryTopic() {
        return buildTopic(KafkaTopics.CHECKS_DUE_RETRY, checksDueRetryPartitions, checksDueRetryRetentionMs);
    }

    @Bean
    public NewTopic checksDueDlqTopic() {
        return buildTopic(KafkaTopics.CHECKS_DUE_DLQ, checksDueDlqPartitions, checksDueDlqRetentionMs);
    }

    @Bean
    public NewTopic checksResultsTopic() {
        return buildTopic(KafkaTopics.CHECKS_RESULTS, checksResultsPartitions, checksResultsRetentionMs);
    }

    @Bean
    public NewTopic checksResultsDlqTopic() {
        return buildTopic(KafkaTopics.CHECKS_RESULTS_DLQ, checksResultsDlqPartitions, checksResultsDlqRetentionMs);
    }

    @Bean
    public NewTopic notificationsTopic() {
        return buildTopic(KafkaTopics.NOTIFICATIONS, notificationsPartitions, notificationsRetentionMs);
    }

    @Bean
    public NewTopic notificationsRetryTopic() {
        return buildTopic(KafkaTopics.NOTIFICATIONS_RETRY, notificationsRetryPartitions, notificationsRetryRetentionMs);
    }

    @Bean
    public NewTopic notificationsDlqTopic() {
        return buildTopic(KafkaTopics.NOTIFICATIONS_DLQ, notificationsDlqPartitions, notificationsDlqRetentionMs);
    }

    private NewTopic buildTopic(String name, int partitions, long retentionMs) {
        return TopicBuilder.name(name)
                .partitions(partitions)
                .replicas(replicationFactor)
                .config(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_DELETE)
                .config(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(retentionMs))
                .config(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, String.valueOf(minInSyncReplicas))
                .build();
    }

    private static int requirePositivePartitions(int partitions, String topicKey) {
        if (partitions < 1) {
            throw new IllegalArgumentException(
                    "monitor.kafka.partitions." + topicKey + " must be >= 1");
        }
        return partitions;
    }

    private static long requirePositiveRetention(long retentionMs, String topicKey) {
        if (retentionMs < 1L) {
            throw new IllegalArgumentException(
                    "monitor.kafka.retention-ms." + topicKey + " must be >= 1");
        }
        return retentionMs;
    }
}
