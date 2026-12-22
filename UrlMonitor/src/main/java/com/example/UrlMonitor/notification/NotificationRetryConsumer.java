package com.example.UrlMonitor.notification;

import com.example.UrlMonitor.messaging.KafkaTopics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.util.Objects;

/**
 * Delayed retry consumer for {@link KafkaTopics#NOTIFICATIONS_RETRY} (Phase 6: N-4).
 *
 * <p>Skips backoff sleep when the payload is invalid or already terminal/deleted in PostgreSQL,
 * bounds remaining sleep strictly to {@code [0, max(retryDelaysMs)]}, and preserves thread
 * interrupt status without acknowledging offsets on {@link InterruptedException}.
 */
@Component
@Profile("!test")
public class NotificationRetryConsumer {

    public static final String LISTENER_ID = "notificationRetryListener";

    private static final Logger log = LoggerFactory.getLogger(NotificationRetryConsumer.class);

    @FunctionalInterface
    public interface Sleeper {
        void sleep(long millis) throws InterruptedException;
    }

    private final NotificationService notificationService;
    private final NotificationProperties properties;
    private final Clock clock;
    private final Sleeper sleeper;

    @Autowired
    public NotificationRetryConsumer(
            NotificationService notificationService,
            NotificationProperties properties) {
        this(notificationService, properties, Clock.systemUTC(), Thread::sleep);
    }

    public NotificationRetryConsumer(
            NotificationService notificationService,
            NotificationProperties properties,
            Clock clock,
            Sleeper sleeper) {
        this.notificationService = Objects.requireNonNull(
                notificationService, "notificationService must not be null");
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
        this.sleeper = Objects.requireNonNull(sleeper, "sleeper must not be null");
    }

    @KafkaListener(
            id = LISTENER_ID,
            topics = KafkaTopics.NOTIFICATIONS_RETRY,
            groupId = "${monitor.notification.kafka-consumer-group:notification-worker-group}-retry",
            containerFactory = "notificationRetryKafkaListenerContainerFactory"
    )
    public void onRetryMessage(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        if (record == null) {
            if (acknowledgment != null) {
                acknowledgment.acknowledge();
            }
            return;
        }

        int attempt = Math.max(1, parseIntHeader(record, NotificationService.HEADER_RETRY_ATTEMPT, 1));
        long notBeforeMs = parseLongHeader(record, NotificationService.HEADER_RETRY_NOT_BEFORE_MS, 0L);

        NotificationService.ParseOutcome parsed = notificationService.parseAndValidate(record.value());
        if (parsed.event() == null || notificationService.shouldSkipRetrySleep(parsed.event())) {
            notificationService.handleRecord(record, attempt, acknowledgment);
            return;
        }

        long maxAllowedDelayMs = properties.getRetryDelaysMs().stream()
                .mapToLong(Long::longValue)
                .max()
                .orElse(90_000L);
        long remainingMs = Math.min(Math.max(0L, notBeforeMs - clock.millis()), maxAllowedDelayMs);

        if (remainingMs > 0L) {
            try {
                sleeper.sleep(remainingMs);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                log.warn("Interrupted during retry backoff sleep for incidentId={}; leaving offset uncommitted",
                        parsed.event().incidentId());
                return;
            }
        }

        notificationService.handleRecord(record, attempt, acknowledgment);
    }

    private static int parseIntHeader(ConsumerRecord<String, String> record, String headerName, int defaultValue) {
        Header header = record.headers().lastHeader(headerName);
        if (header == null || header.value() == null) {
            return defaultValue;
        }
        try {
            return Integer.parseInt(new String(header.value(), StandardCharsets.UTF_8).trim());
        } catch (NumberFormatException ex) {
            return defaultValue;
        }
    }

    private static long parseLongHeader(ConsumerRecord<String, String> record, String headerName, long defaultValue) {
        Header header = record.headers().lastHeader(headerName);
        if (header == null || header.value() == null) {
            return defaultValue;
        }
        try {
            return Long.parseLong(new String(header.value(), StandardCharsets.UTF_8).trim());
        } catch (NumberFormatException ex) {
            return defaultValue;
        }
    }
}
