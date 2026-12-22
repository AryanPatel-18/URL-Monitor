package com.example.UrlMonitor.notification;

import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.Objects;

/**
 * Dedicated wrapper for notification worker Kafka producer primitives so {@link NotificationKafkaConfig}
 * does not expose top-level {@code ProducerFactory} or {@code KafkaTemplate} beans that would collide
 * with scheduler or Boot auto-configured Kafka beans (WR-01).
 */
public class NotificationKafkaClients implements AutoCloseable {

    private final DefaultKafkaProducerFactory<String, String> producerFactory;
    private final KafkaTemplate<String, String> kafkaTemplate;

    public NotificationKafkaClients(
            DefaultKafkaProducerFactory<String, String> producerFactory,
            KafkaTemplate<String, String> kafkaTemplate) {
        this.producerFactory = Objects.requireNonNull(producerFactory, "producerFactory must not be null");
        this.kafkaTemplate = Objects.requireNonNull(kafkaTemplate, "kafkaTemplate must not be null");
    }

    public KafkaTemplate<String, String> kafkaTemplate() {
        return kafkaTemplate;
    }

    @Override
    public void close() {
        producerFactory.destroy();
    }
}
