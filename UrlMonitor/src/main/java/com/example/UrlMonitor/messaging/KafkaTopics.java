package com.example.UrlMonitor.messaging;

/**
 * Approved Kafka topic names, initial partition counts (K-1), and partition-key contracts (K-7).
 */
public final class KafkaTopics {

    /** Configuration change projection events from API outbox to scheduler (key: monitor_request_id). */
    public static final String MONITOR_CONFIG_EVENTS = "monitor.config-events";

    /** Scheduled check jobs from scheduler to monitoring workers (key: monitor_request_id). */
    public static final String CHECKS_DUE = "checks.due";

    /** Delayed retry jobs for transient infrastructure failures in monitoring workers (key: monitor_request_id). */
    public static final String CHECKS_DUE_RETRY = "checks.due.retry";

    /** Dead-letter queue for exhausted retries or poison records from monitoring workers (key: monitor_request_id). */
    public static final String CHECKS_DUE_DLQ = "checks.due.dlq";

    /** Check execution outcomes from monitoring workers to result processor (key: monitor_request_id). */
    public static final String CHECKS_RESULTS = "checks.results";

    /** Dead-letter queue for malformed or unrecoverable check result records (key: monitor_request_id). */
    public static final String CHECKS_RESULTS_DLQ = "checks.results.dlq";

    /** Incident open/recovery notification jobs from result processor to notification workers (key: incident_id). */
    public static final String NOTIFICATIONS = "notifications";

    /** Delayed retry jobs for transient delivery failures in notification workers (key: incident_id). */
    public static final String NOTIFICATIONS_RETRY = "notifications.retry";

    /** Dead-letter queue for exhausted retries or poison records from notification workers (key: incident_id). */
    public static final String NOTIFICATIONS_DLQ = "notifications.dlq";

    /** K-1 / K-5 / K-6 / N-4 confirmed initial partition counts. */
    public static final int MONITOR_CONFIG_EVENTS_PARTITIONS = 3;
    public static final int CHECKS_DUE_PARTITIONS = 6;
    public static final int CHECKS_DUE_RETRY_PARTITIONS = 3;
    public static final int CHECKS_DUE_DLQ_PARTITIONS = 3;
    public static final int CHECKS_RESULTS_PARTITIONS = 6;
    public static final int CHECKS_RESULTS_DLQ_PARTITIONS = 3;
    public static final int NOTIFICATIONS_PARTITIONS = 3;
    public static final int NOTIFICATIONS_RETRY_PARTITIONS = 3;
    public static final int NOTIFICATIONS_DLQ_PARTITIONS = 3;

    /** K-7 confirmed partition-key field names. */
    public static final String KEY_MONITOR_REQUEST_ID = "monitor_request_id";
    public static final String KEY_INCIDENT_ID = "incident_id";

    private KafkaTopics() {
    }
}
