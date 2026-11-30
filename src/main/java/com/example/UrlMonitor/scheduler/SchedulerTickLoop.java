package com.example.UrlMonitor.scheduler;

import com.example.UrlMonitor.common.ProcessRoleProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import java.time.Clock;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 1-second fixed-rate tick driver forwarding UTC timestamps to {@link SchedulerCoordinator} (S-1).
 */
@Component
@Profile("!test")
public class SchedulerTickLoop {

    private static final Logger log = LoggerFactory.getLogger(SchedulerTickLoop.class);

    private final SchedulerCoordinator coordinator;
    private final SchedulerProperties properties;
    private final ProcessRoleProperties processRoleProperties;
    private final Clock clock;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private ScheduledExecutorService tickExecutor;

    @Autowired
    public SchedulerTickLoop(
            SchedulerCoordinator coordinator,
            SchedulerProperties properties,
            ProcessRoleProperties processRoleProperties) {
        this(coordinator, properties, processRoleProperties, Clock.systemUTC());
    }

    public SchedulerTickLoop(
            SchedulerCoordinator coordinator,
            SchedulerProperties properties,
            ProcessRoleProperties processRoleProperties,
            Clock clock) {
        this.coordinator = Objects.requireNonNull(coordinator, "coordinator must not be null");
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
        this.processRoleProperties = Objects.requireNonNull(processRoleProperties, "processRoleProperties must not be null");
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
    }

    public synchronized void start() {
        if (!processRoleProperties.isSchedulerEnabled() || !running.compareAndSet(false, true)) {
            return;
        }
        long periodMs = properties.getTickIntervalMs();
        this.tickExecutor = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "scheduler-tick-loop");
            thread.setDaemon(true);
            return thread;
        });
        this.tickExecutor.scheduleAtFixedRate(this::runTickSafely, periodMs, periodMs, TimeUnit.MILLISECONDS);
    }

    public synchronized void stop() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        if (tickExecutor != null) {
            tickExecutor.shutdown();
            try {
                if (!tickExecutor.awaitTermination(2, TimeUnit.SECONDS)) {
                    tickExecutor.shutdownNow();
                }
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                tickExecutor.shutdownNow();
            } finally {
                tickExecutor = null;
            }
        }
    }

    public boolean isRunning() {
        return running.get();
    }

    private void runTickSafely() {
        if (!running.get()) {
            return;
        }
        try {
            coordinator.tick(clock.instant());
        } catch (Throwable ex) {
            log.error("Unexpected error during scheduler tick", ex);
        }
    }
}
