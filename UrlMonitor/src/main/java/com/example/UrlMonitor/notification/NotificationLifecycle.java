package com.example.UrlMonitor.notification;

import com.example.UrlMonitor.common.ProcessRoleProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Starts and stops notification worker Kafka listener containers only when the {@code NOTIFICATION}
 * process role is enabled (Section 3.2).
 */
@Component
@Profile("!test")
public class NotificationLifecycle implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(NotificationLifecycle.class);

    static final List<String> NOTIFICATION_LISTENER_IDS = List.of(
            NotificationEventConsumer.LISTENER_ID,
            NotificationRetryConsumer.LISTENER_ID
    );

    private final ProcessRoleProperties processRoleProperties;
    private final KafkaListenerEndpointRegistry listenerRegistry;
    private final AtomicBoolean running = new AtomicBoolean(false);

    public NotificationLifecycle(
            ProcessRoleProperties processRoleProperties,
            KafkaListenerEndpointRegistry listenerRegistry) {
        this.processRoleProperties = Objects.requireNonNull(
                processRoleProperties, "processRoleProperties must not be null");
        this.listenerRegistry = Objects.requireNonNull(
                listenerRegistry, "listenerRegistry must not be null");
    }

    @Override
    public boolean isAutoStartup() {
        return processRoleProperties.isNotificationEnabled();
    }

    @Override
    public int getPhase() {
        return Integer.MAX_VALUE - 1;
    }

    @Override
    public synchronized void start() {
        if (!processRoleProperties.isNotificationEnabled() || running.get()) {
            return;
        }
        for (String listenerId : NOTIFICATION_LISTENER_IDS) {
            MessageListenerContainer container = listenerRegistry.getListenerContainer(listenerId);
            if (container != null && !container.isRunning()) {
                container.start();
            }
        }
        running.set(true);
        log.info("Notification worker listeners started");
    }

    @Override
    public synchronized void stop() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        for (String listenerId : NOTIFICATION_LISTENER_IDS) {
            MessageListenerContainer container = listenerRegistry.getListenerContainer(listenerId);
            if (container != null && container.isRunning()) {
                container.stop();
            }
        }
        log.info("Notification worker listeners stopped");
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }
}
