package com.example.UrlMonitor.messaging;

/**
 * Configuration lifecycle event types emitted to {@link KafkaTopics#MONITOR_CONFIG_EVENTS} (S-7).
 */
public enum MonitorConfigEventType {
    REQUEST_CREATED,
    REQUEST_UPDATED,
    REQUEST_PAUSED,
    REQUEST_ACTIVATED,
    REQUEST_DELETED
}
