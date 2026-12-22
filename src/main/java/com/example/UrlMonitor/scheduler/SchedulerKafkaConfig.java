package com.example.UrlMonitor.scheduler;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tag;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.kafka.autoconfigure.KafkaConfigBuilder;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.MicrometerConsumerListener;
import org.springframework.kafka.core.MicrometerProducerListener;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.ContainerProperties;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * Kafka producer and manual-ack consumer configuration for the Single Scheduler (S-4, S-5).
 */
@Configuration
@Profile("!test")
@EnableKafka
@EnableConfigurationProperties(SchedulerProperties.class)
public class SchedulerKafkaConfig {

    private static final String KAFKA_ROLE_TAG = "kafka_role";
    private static final String ROLE_SCHEDULER = "scheduler";

    private final Supplier<MeterRegistry> meterRegistrySupplier;
    private final Supplier<KafkaProperties> kafkaPropertiesSupplier;

    public SchedulerKafkaConfig() {
        this(() -> null, () -> null);
    }

    public SchedulerKafkaConfig(ObjectProvider<MeterRegistry> meterRegistryProvider) {
        this(meterRegistryProvider != null ? meterRegistryProvider::getIfAvailable : () -> null, () -> null);
    }

    @Autowired
    public SchedulerKafkaConfig(
            ObjectProvider<MeterRegistry> meterRegistryProvider,
            ObjectProvider<KafkaProperties> kafkaPropertiesProvider) {
        this(
                meterRegistryProvider != null ? meterRegistryProvider::getIfAvailable : () -> null,
                kafkaPropertiesProvider != null ? kafkaPropertiesProvider::getIfAvailable : () -> null
        );
    }

    SchedulerKafkaConfig(MeterRegistry meterRegistry) {
        this(() -> meterRegistry, () -> null);
    }

    SchedulerKafkaConfig(MeterRegistry meterRegistry, KafkaProperties kafkaProperties) {
        this(() -> meterRegistry, () -> kafkaProperties);
    }

    private SchedulerKafkaConfig(
            Supplier<MeterRegistry> meterRegistrySupplier,
            Supplier<KafkaProperties> kafkaPropertiesSupplier) {
        this.meterRegistrySupplier = Objects.requireNonNull(
                meterRegistrySupplier, "meterRegistrySupplier must not be null");
        this.kafkaPropertiesSupplier = Objects.requireNonNull(
                kafkaPropertiesSupplier, "kafkaPropertiesSupplier must not be null");
    }

    @Bean
    public ConsumerFactory<String, String> schedulerConsumerFactory(
            @Value("${spring.kafka.bootstrap-servers:localhost:9092}") String bootstrapServers,
            SchedulerProperties properties) {
        KafkaProperties kafkaProperties = kafkaPropertiesSupplier.get();
        Map<String, Object> props = (kafkaProperties != null)
                ? new HashMap<>(KafkaConfigBuilder.of(kafkaProperties).consumer().build())
                : new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, properties.getKafkaConsumerGroup());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        DefaultKafkaConsumerFactory<String, String> factory = new DefaultKafkaConsumerFactory<>(props);
        MeterRegistry registry = meterRegistrySupplier.get();
        if (registry != null) {
            factory.addListener(new MicrometerConsumerListener<>(
                    registry, List.of(Tag.of(KAFKA_ROLE_TAG, ROLE_SCHEDULER))));
        }
        return factory;
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> schedulerKafkaListenerContainerFactory(
            ConsumerFactory<String, String> schedulerConsumerFactory) {
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(schedulerConsumerFactory);
        factory.setAutoStartup(false);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        return factory;
    }

    @Bean
    public ProducerFactory<String, String> schedulerProducerFactory(
            @Value("${spring.kafka.bootstrap-servers:localhost:9092}") String bootstrapServers) {
        KafkaProperties kafkaProperties = kafkaPropertiesSupplier.get();
        Map<String, Object> props = (kafkaProperties != null)
                ? new HashMap<>(KafkaConfigBuilder.of(kafkaProperties).producer().build())
                : new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 2000);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 10);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        DefaultKafkaProducerFactory<String, String> factory = new DefaultKafkaProducerFactory<>(props);
        MeterRegistry registry = meterRegistrySupplier.get();
        if (registry != null) {
            factory.addListener(new MicrometerProducerListener<>(
                    registry, List.of(Tag.of(KAFKA_ROLE_TAG, ROLE_SCHEDULER))));
        }
        return factory;
    }

    @Bean
    public KafkaTemplate<String, String> schedulerKafkaTemplate(
            ProducerFactory<String, String> schedulerProducerFactory) {
        return new KafkaTemplate<>(schedulerProducerFactory);
    }
}
