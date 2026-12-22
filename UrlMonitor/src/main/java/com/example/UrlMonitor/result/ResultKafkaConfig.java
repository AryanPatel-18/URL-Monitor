package com.example.UrlMonitor.result;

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
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.MicrometerConsumerListener;
import org.springframework.kafka.core.MicrometerProducerListener;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.ExponentialBackOff;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * Kafka producer and batch manual-ack consumer configuration for the Result Processor (R-7).
 *
 * <p>Uses private {@link DefaultKafkaProducerFactory} and {@link DefaultKafkaConsumerFactory} instances
 * to avoid colliding with scheduler/worker Kafka beans or suppressing Boot Kafka auto-configuration.
 */
@Configuration
@Profile("!test")
@EnableKafka
@EnableConfigurationProperties(ResultProperties.class)
public class ResultKafkaConfig {

    private static final String KAFKA_ROLE_TAG = "kafka_role";
    private static final String ROLE_RESULT = "result";

    private final Supplier<MeterRegistry> meterRegistrySupplier;
    private final Supplier<KafkaProperties> kafkaPropertiesSupplier;

    public ResultKafkaConfig() {
        this(() -> null, () -> null);
    }

    public ResultKafkaConfig(ObjectProvider<MeterRegistry> meterRegistryProvider) {
        this(meterRegistryProvider != null ? meterRegistryProvider::getIfAvailable : () -> null, () -> null);
    }

    @Autowired
    public ResultKafkaConfig(
            ObjectProvider<MeterRegistry> meterRegistryProvider,
            ObjectProvider<KafkaProperties> kafkaPropertiesProvider) {
        this(
                meterRegistryProvider != null ? meterRegistryProvider::getIfAvailable : () -> null,
                kafkaPropertiesProvider != null ? kafkaPropertiesProvider::getIfAvailable : () -> null
        );
    }

    ResultKafkaConfig(MeterRegistry meterRegistry) {
        this(() -> meterRegistry, () -> null);
    }

    ResultKafkaConfig(MeterRegistry meterRegistry, KafkaProperties kafkaProperties) {
        this(() -> meterRegistry, () -> kafkaProperties);
    }

    private ResultKafkaConfig(
            Supplier<MeterRegistry> meterRegistrySupplier,
            Supplier<KafkaProperties> kafkaPropertiesSupplier) {
        this.meterRegistrySupplier = Objects.requireNonNull(
                meterRegistrySupplier, "meterRegistrySupplier must not be null");
        this.kafkaPropertiesSupplier = Objects.requireNonNull(
                kafkaPropertiesSupplier, "kafkaPropertiesSupplier must not be null");
    }

    @Bean(destroyMethod = "close")
    public ResultKafkaClients resultKafkaClients(
            @Value("${spring.kafka.bootstrap-servers:localhost:9092}") String bootstrapServers) {
        KafkaProperties kafkaProperties = kafkaPropertiesSupplier.get();
        Map<String, Object> props = (kafkaProperties != null)
                ? new HashMap<>(KafkaConfigBuilder.of(kafkaProperties).producer().build())
                : new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 2000);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 5);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);

        DefaultKafkaProducerFactory<String, String> producerFactory = new DefaultKafkaProducerFactory<>(props);
        MeterRegistry registry = meterRegistrySupplier.get();
        if (registry != null) {
            producerFactory.addListener(new MicrometerProducerListener<>(
                    registry, List.of(Tag.of(KAFKA_ROLE_TAG, ROLE_RESULT))));
        }
        KafkaTemplate<String, String> template = new KafkaTemplate<>(producerFactory);
        return new ResultKafkaClients(producerFactory, template);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> resultKafkaListenerContainerFactory(
            @Value("${spring.kafka.bootstrap-servers:localhost:9092}") String bootstrapServers,
            ResultProperties properties) {
        KafkaProperties kafkaProperties = kafkaPropertiesSupplier.get();
        Map<String, Object> props = (kafkaProperties != null)
                ? new HashMap<>(KafkaConfigBuilder.of(kafkaProperties).consumer().build())
                : new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, properties.getKafkaConsumerGroup());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, properties.getBatchSize());
        props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, properties.getMaxPollIntervalMs());
        props.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, properties.getFetchMaxWaitMs());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        DefaultKafkaConsumerFactory<String, String> consumerFactory = new DefaultKafkaConsumerFactory<>(props);
        MeterRegistry registry = meterRegistrySupplier.get();
        if (registry != null) {
            consumerFactory.addListener(new MicrometerConsumerListener<>(
                    registry, List.of(Tag.of(KAFKA_ROLE_TAG, ROLE_RESULT))));
        }

        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.setBatchListener(true);
        factory.setAutoStartup(false);
        factory.setConcurrency(Math.max(1, properties.getConcurrency()));
        factory.setCommonErrorHandler(createResultErrorHandler());
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        return factory;
    }

    static DefaultErrorHandler createResultErrorHandler() {
        ExponentialBackOff backOff = new ExponentialBackOff(1000L, 2.0);
        backOff.setMaxInterval(15_000L);
        backOff.setMaxElapsedTime(Long.MAX_VALUE);
        backOff.setMaxAttempts(Integer.MAX_VALUE);
        DefaultErrorHandler errorHandler = new DefaultErrorHandler(backOff);
        errorHandler.setAckAfterHandle(false);
        return errorHandler;
    }
}
