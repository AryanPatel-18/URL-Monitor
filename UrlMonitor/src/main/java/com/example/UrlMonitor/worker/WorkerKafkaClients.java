package com.example.UrlMonitor.worker;

import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.Objects;

/**
 * Dedicated wrapper for worker Kafka producer primitives so {@link WorkerKafkaConfig} does not expose
 * top-level {@code ProducerFactory} or {@code KafkaTemplate} beans that would collide with scheduler
 * or Boot auto-configured Kafka beans.
 */
public class WorkerKafkaClients implements AutoCloseable {

    private final DefaultKafkaProducerFactory<String, String> producerFactory;
    private final KafkaTemplate<String, String> kafkaTemplate;

    public WorkerKafkaClients(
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
