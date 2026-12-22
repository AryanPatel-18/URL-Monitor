package com.example.UrlMonitor.scheduler;

import com.example.UrlMonitor.common.ProcessRoleProperties;
import com.example.UrlMonitor.messaging.KafkaTopics;
import com.example.UrlMonitor.monitor.MonitorRequestRepository;
import com.example.UrlMonitor.monitor.MonitorRequestScheduleSnapshot;
import com.example.UrlMonitor.observability.SchedulerMetrics;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Coordinates the S-4 startup sequence when the scheduler role is active:
 * <ol>
 *   <li>Capture Kafka end offsets for {@link KafkaTopics#MONITOR_CONFIG_EVENTS}.</li>
 *   <li>Load {@link MonitorRequestScheduleSnapshot} rows and {@code scheduler_checkpoints} in a
 *       {@code REPEATABLE READ}, read-only PostgreSQL transaction.</li>
 *   <li>Initialize {@link SchedulerCoordinator} and its timing wheel.</li>
 *   <li>Seek {@link ConfigEventConsumer} once to the captured offsets and start the listener container.</li>
 *   <li>Start {@link SchedulerTickLoop}.</li>
 * </ol>
 */
@Component
@Profile("!test")
public class SchedulerStartupRecovery implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(SchedulerStartupRecovery.class);

    private final ProcessRoleProperties processRoleProperties;
    private final SchedulerProperties properties;
    private final ConsumerFactory<String, String> consumerFactory;
    private final MonitorRequestRepository monitorRequestRepository;
    private final SchedulerCheckpointRepository checkpointRepository;
    private final PlatformTransactionManager transactionManager;
    private final SchedulerCoordinator coordinator;
    private final ConfigEventConsumer configEventConsumer;
    private final KafkaListenerEndpointRegistry kafkaListenerEndpointRegistry;
    private final SchedulerTickLoop tickLoop;
    private final SchedulerMetrics metrics;
    private final Clock clock;

    private final AtomicBoolean running = new AtomicBoolean(false);

    @Autowired
    public SchedulerStartupRecovery(
            ProcessRoleProperties processRoleProperties,
            SchedulerProperties properties,
            @Qualifier("schedulerConsumerFactory") ConsumerFactory<String, String> consumerFactory,
            MonitorRequestRepository monitorRequestRepository,
            SchedulerCheckpointRepository checkpointRepository,
            PlatformTransactionManager transactionManager,
            SchedulerCoordinator coordinator,
            ConfigEventConsumer configEventConsumer,
            KafkaListenerEndpointRegistry kafkaListenerEndpointRegistry,
            SchedulerTickLoop tickLoop,
            ObjectProvider<SchedulerMetrics> metricsProvider) {
        this(
                processRoleProperties,
                properties,
                consumerFactory,
                monitorRequestRepository,
                checkpointRepository,
                transactionManager,
                coordinator,
                configEventConsumer,
                kafkaListenerEndpointRegistry,
                tickLoop,
                metricsProvider.getIfAvailable(),
                Clock.systemUTC()
        );
    }

    public SchedulerStartupRecovery(
            ProcessRoleProperties processRoleProperties,
            SchedulerProperties properties,
            ConsumerFactory<String, String> consumerFactory,
            MonitorRequestRepository monitorRequestRepository,
            SchedulerCheckpointRepository checkpointRepository,
            PlatformTransactionManager transactionManager,
            SchedulerCoordinator coordinator,
            ConfigEventConsumer configEventConsumer,
            KafkaListenerEndpointRegistry kafkaListenerEndpointRegistry,
            SchedulerTickLoop tickLoop,
            SchedulerMetrics metrics,
            Clock clock) {
        this.processRoleProperties = Objects.requireNonNull(processRoleProperties, "processRoleProperties must not be null");
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
        this.consumerFactory = Objects.requireNonNull(consumerFactory, "consumerFactory must not be null");
        this.monitorRequestRepository = Objects.requireNonNull(monitorRequestRepository, "monitorRequestRepository must not be null");
        this.checkpointRepository = Objects.requireNonNull(checkpointRepository, "checkpointRepository must not be null");
        this.transactionManager = Objects.requireNonNull(transactionManager, "transactionManager must not be null");
        this.coordinator = Objects.requireNonNull(coordinator, "coordinator must not be null");
        this.configEventConsumer = Objects.requireNonNull(configEventConsumer, "configEventConsumer must not be null");
        this.kafkaListenerEndpointRegistry = Objects.requireNonNull(kafkaListenerEndpointRegistry, "kafkaListenerEndpointRegistry must not be null");
        this.tickLoop = Objects.requireNonNull(tickLoop, "tickLoop must not be null");
        this.metrics = metrics;
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
    }

    @Override
    public boolean isAutoStartup() {
        return processRoleProperties.isSchedulerEnabled();
    }

    @Override
    public int getPhase() {
        // Start after KafkaListenerEndpointRegistry creates containers; stop before DB/Kafka shutdown.
        return Integer.MAX_VALUE;
    }

    @Override
    public synchronized void start() {
        if (!processRoleProperties.isSchedulerEnabled() || running.get()) {
            return;
        }

        long startNanos = System.nanoTime();
        Map<TopicPartition, Long> endOffsets = fetchConfigTopicEndOffsets();

        SnapshotData snapshotData = loadSnapshotInRepeatableReadTx();
        Instant recoveryNow = clock.instant();
        coordinator.initializeFromSnapshot(snapshotData.snapshots(), snapshotData.checkpoints(), recoveryNow);

        if (metrics != null) {
            metrics.recordStartupRecoveryDuration(Duration.ofNanos(Math.max(0L, System.nanoTime() - startNanos)));
        }

        configEventConsumer.setInitialOffsets(endOffsets);
        MessageListenerContainer container =
                kafkaListenerEndpointRegistry.getListenerContainer(ConfigEventConsumer.LISTENER_ID);
        if (container != null && !container.isRunning()) {
            container.start();
        }

        tickLoop.start();
        running.set(true);
        log.info("Scheduler startup recovery completed: snapshots={}, checkpoints={}, partitions={}",
                snapshotData.snapshots().size(), snapshotData.checkpoints().size(), endOffsets.size());
    }

    @Override
    public synchronized void stop() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        tickLoop.stop();
        MessageListenerContainer container =
                kafkaListenerEndpointRegistry.getListenerContainer(ConfigEventConsumer.LISTENER_ID);
        if (container != null && container.isRunning()) {
            container.stop();
        }
        coordinator.shutdown();
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }

    private Map<TopicPartition, Long> fetchConfigTopicEndOffsets() {
        try (Consumer<String, String> consumer = consumerFactory.createConsumer()) {
            List<PartitionInfo> partitionInfos = consumer.partitionsFor(KafkaTopics.MONITOR_CONFIG_EVENTS);
            if (partitionInfos == null || partitionInfos.isEmpty()) {
                return Collections.emptyMap();
            }
            List<TopicPartition> partitions = new ArrayList<>(partitionInfos.size());
            for (PartitionInfo info : partitionInfos) {
                partitions.add(new TopicPartition(info.topic(), info.partition()));
            }
            return consumer.endOffsets(partitions);
        }
    }

    private SnapshotData loadSnapshotInRepeatableReadTx() {
        TransactionTemplate readTx = new TransactionTemplate(transactionManager);
        readTx.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
        readTx.setReadOnly(true);
        SnapshotData result = readTx.execute(status -> {
            List<MonitorRequestScheduleSnapshot> snapshots = monitorRequestRepository.findAllScheduleSnapshots();
            Map<UUID, Instant> checkpoints = properties.isCheckpointEnabled()
                    ? checkpointRepository.findAllCheckpoints()
                    : Collections.emptyMap();
            return new SnapshotData(snapshots, checkpoints);
        });
        return result != null ? result : new SnapshotData(List.of(), Map.of());
    }

    private record SnapshotData(
            List<MonitorRequestScheduleSnapshot> snapshots,
            Map<UUID, Instant> checkpoints) {
    }
}
