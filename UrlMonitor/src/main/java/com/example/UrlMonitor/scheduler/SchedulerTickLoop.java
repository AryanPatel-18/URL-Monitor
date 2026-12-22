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
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/**
 * 1-second UTC epoch-aligned tick driver forwarding timestamps to {@link SchedulerCoordinator} (S-1).
 */
@Component
@Profile("!test")
public class SchedulerTickLoop {

    private static final Logger log = LoggerFactory.getLogger(SchedulerTickLoop.class);
    static final long ONE_SECOND_MS = 1000L;
    static final long EPOCH_ALIGNMENT_OFFSET_MS = 15L;

    private final SchedulerCoordinator coordinator;
    private final SchedulerProperties properties;
    private final ProcessRoleProperties processRoleProperties;
    private final Clock clock;
    private final Supplier<ScheduledExecutorService> executorFactory;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final Object scheduleLock = new Object();
    private ScheduledExecutorService tickExecutor;
    private ScheduledFuture<?> scheduledTickFuture;
    private volatile boolean epochAlignedMode;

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
        this(coordinator, properties, processRoleProperties, clock, SchedulerTickLoop::createDefaultExecutor);
    }

    SchedulerTickLoop(
            SchedulerCoordinator coordinator,
            SchedulerProperties properties,
            ProcessRoleProperties processRoleProperties,
            Clock clock,
            Supplier<ScheduledExecutorService> executorFactory) {
        this.coordinator = Objects.requireNonNull(coordinator, "coordinator must not be null");
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
        this.processRoleProperties = Objects.requireNonNull(processRoleProperties, "processRoleProperties must not be null");
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
        this.executorFactory = Objects.requireNonNull(executorFactory, "executorFactory must not be null");
    }

    private static ScheduledExecutorService createDefaultExecutor() {
        return Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "scheduler-tick-loop");
            thread.setDaemon(true);
            return thread;
        });
    }

    public synchronized void start() {
        if (!processRoleProperties.isSchedulerEnabled() || !running.compareAndSet(false, true)) {
            return;
        }
        ScheduledExecutorService executor = null;
        try {
            long periodMs = properties.getTickIntervalMs();
            if (periodMs <= 0L) {
                throw new IllegalArgumentException("tickIntervalMs must be positive: " + periodMs);
            }
            executor = Objects.requireNonNull(
                    executorFactory.get(), "tickExecutor must not be null");
            synchronized (scheduleLock) {
                this.tickExecutor = executor;
                this.epochAlignedMode = (periodMs == ONE_SECOND_MS);
                if (this.epochAlignedMode) {
                    scheduleNextEpochAlignedTickLocked(executor);
                } else {
                    this.scheduledTickFuture = executor.scheduleAtFixedRate(
                            this::runTickSafely, periodMs, periodMs, TimeUnit.MILLISECONDS);
                }
            }
        } catch (Throwable ex) {
            running.set(false);
            ScheduledExecutorService executorToShutdown;
            synchronized (scheduleLock) {
                if (scheduledTickFuture != null) {
                    scheduledTickFuture.cancel(false);
                    scheduledTickFuture = null;
                }
                executorToShutdown = this.tickExecutor != null ? this.tickExecutor : executor;
                this.tickExecutor = null;
                this.epochAlignedMode = false;
            }
            if (executorToShutdown != null) {
                executorToShutdown.shutdownNow();
            }
            throw ex;
        }
    }

    public synchronized void stop() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        ScheduledExecutorService executor;
        synchronized (scheduleLock) {
            if (scheduledTickFuture != null) {
                scheduledTickFuture.cancel(false);
                scheduledTickFuture = null;
            }
            executor = this.tickExecutor;
            this.tickExecutor = null;
            this.epochAlignedMode = false;
        }
        if (executor != null) {
            executor.shutdown();
            try {
                if (!executor.awaitTermination(2, TimeUnit.SECONDS)) {
                    executor.shutdownNow();
                }
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                executor.shutdownNow();
            }
        }
    }

    public boolean isRunning() {
        return running.get();
    }

    static long computeNextUtcSecondDelayMs(long nowMs) {
        long nextSecondTargetMs = (Math.floorDiv(nowMs, ONE_SECOND_MS) + 1L) * ONE_SECOND_MS + EPOCH_ALIGNMENT_OFFSET_MS;
        return Math.max(1L, nextSecondTargetMs - nowMs);
    }

    private void scheduleNextEpochAlignedTickLocked(ScheduledExecutorService executor) {
        long nowMs = clock.instant().toEpochMilli();
        long delayMs = computeNextUtcSecondDelayMs(nowMs);
        this.scheduledTickFuture = executor.schedule(this::runTickSafely, delayMs, TimeUnit.MILLISECONDS);
    }

    private void runTickSafely() {
        if (!running.get()) {
            return;
        }
        try {
            coordinator.tick(clock.instant());
        } catch (Throwable ex) {
            log.error("Unexpected error during scheduler tick", ex);
        } finally {
            if (epochAlignedMode && running.get()) {
                synchronized (scheduleLock) {
                    if (epochAlignedMode && running.get() && tickExecutor != null && !tickExecutor.isShutdown()) {
                        scheduleNextEpochAlignedTickLocked(tickExecutor);
                    }
                }
            }
        }
    }
}
