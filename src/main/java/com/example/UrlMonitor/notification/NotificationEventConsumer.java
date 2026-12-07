package com.example.UrlMonitor.notification;

import com.example.UrlMonitor.messaging.KafkaTopics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.util.Objects;

/**
 * Primary manual-ack Kafka consumer for {@link KafkaTopics#NOTIFICATIONS} (Phase 6: N-4).
 */
@Component
@Profile("!test")
public class NotificationEventConsumer {

    public static final String LISTENER_ID = "notificationEventListener";

    private final NotificationService notificationService;

    public NotificationEventConsumer(NotificationService notificationService) {
        this.notificationService = Objects.requireNonNull(
                notificationService, "notificationService must not be null");
    }

    @KafkaListener(
            id = LISTENER_ID,
            topics = KafkaTopics.NOTIFICATIONS,
            groupId = "${monitor.notification.kafka-consumer-group:notification-worker-group}",
            containerFactory = "notificationKafkaListenerContainerFactory"
    )
    public void onNotificationEvent(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        notificationService.handleRecord(record, 0, acknowledgment);
    }
}
