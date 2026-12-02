package com.example.UrlMonitor.result;

import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.Objects;

/**
 * Dedicated wrapper for Result Processor Kafka producer primitives so {@link ResultKafkaConfig} does not
 * expose top-level {@code ProducerFactory} or {@code KafkaTemplate} beans that would collide with
 * other process-role Kafka configurations (WR-01 isolation pattern).
 */
public class ResultKafkaClients implements AutoCloseable {

    private final DefaultKafkaProducerFactory<String, String> producerFactory;
    private final KafkaTemplate<String, String> kafkaTemplate;

    public ResultKafkaClients(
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
