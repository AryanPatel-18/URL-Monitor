package com.example.UrlMonitor.messaging;

import java.time.Instant;
import java.util.UUID;

/**
 * Confirmed non-secret scheduler configuration projection published to {@link KafkaTopics#MONITOR_CONFIG_EVENTS} (S-7).
 *
 * <p>Keyed by {@code monitorRequestId} (K-7). Authentication credentials, secret headers, and secret body
 * payloads from {@code request_config} must NEVER be included in this contract.
 */
public record MonitorConfigEvent(
        int schemaVersion,
        UUID eventId,
        MonitorConfigEventType eventType,
        UUID monitorRequestId,
        UUID monitorId,
        long version,
        Instant occurredAt,
        int intervalSeconds,
        int timeoutMs,
        Instant scheduleAnchorAt,
        boolean effectiveActive
) {
    public static final int CURRENT_SCHEMA_VERSION = 1;

    public MonitorConfigEvent {
        if (schemaVersion <= 0) {
            schemaVersion = CURRENT_SCHEMA_VERSION;
        }
    }

    public MonitorConfigEvent(
            UUID eventId,
            MonitorConfigEventType eventType,
            UUID monitorRequestId,
            UUID monitorId,
            long version,
            Instant occurredAt,
            int intervalSeconds,
            int timeoutMs,
            Instant scheduleAnchorAt,
            boolean effectiveActive) {
        this(
                CURRENT_SCHEMA_VERSION,
                eventId,
                eventType,
                monitorRequestId,
                monitorId,
                version,
                occurredAt,
                intervalSeconds,
                timeoutMs,
                scheduleAnchorAt,
                effectiveActive
        );
    }
}
