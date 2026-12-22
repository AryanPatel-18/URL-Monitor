package com.example.UrlMonitor.result;

import com.example.UrlMonitor.common.ProcessRoleProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.stereotype.Component;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Starts and stops the Result Processor Kafka listener container only when the {@code RESULT}
 * process role is enabled (Section 3.2).
 */
@Component
@Profile("!test")
public class ResultLifecycle implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(ResultLifecycle.class);

    private final ProcessRoleProperties processRoleProperties;
    private final KafkaListenerEndpointRegistry listenerRegistry;
    private final AtomicBoolean running = new AtomicBoolean(false);

    public ResultLifecycle(
            ProcessRoleProperties processRoleProperties,
            KafkaListenerEndpointRegistry listenerRegistry) {
        this.processRoleProperties = Objects.requireNonNull(
                processRoleProperties, "processRoleProperties must not be null");
        this.listenerRegistry = Objects.requireNonNull(
                listenerRegistry, "listenerRegistry must not be null");
    }

    @Override
    public boolean isAutoStartup() {
        return processRoleProperties.isResultEnabled();
    }

    @Override
    public int getPhase() {
        return Integer.MAX_VALUE - 1;
    }

    @Override
    public synchronized void start() {
        if (!processRoleProperties.isResultEnabled() || running.get()) {
            return;
        }
        MessageListenerContainer container =
                listenerRegistry.getListenerContainer(CheckResultConsumer.LISTENER_ID);
        if (container != null && !container.isRunning()) {
            container.start();
        }
        running.set(true);
        log.info("Result processor listener started");
    }

    @Override
    public synchronized void stop() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        MessageListenerContainer container =
                listenerRegistry.getListenerContainer(CheckResultConsumer.LISTENER_ID);
        if (container != null && container.isRunning()) {
            container.stop();
        }
        log.info("Result processor listener stopped");
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }
}
