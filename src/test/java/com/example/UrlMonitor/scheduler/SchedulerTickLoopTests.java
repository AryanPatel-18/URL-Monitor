package com.example.UrlMonitor.scheduler;

import com.example.UrlMonitor.common.ProcessRoleProperties;
import com.example.UrlMonitor.messaging.CheckDueEvent;
import com.example.UrlMonitor.monitor.MonitorRequestScheduleSnapshot;
import com.example.UrlMonitor.observability.SchedulerMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.SendResult;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Delayed;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class SchedulerTickLoopTests {

    private CheckDueProducer checkDueProducer;
    private SchedulerCheckpointRepository checkpointRepository;
    private SchedulerProperties properties;
    private ProcessRoleProperties processRoleProperties;
    private SimpleMeterRegistry meterRegistry;
    private SchedulerMetrics metrics;
    private MutableClock clock;
    private SchedulerCoordinator coordinator;

    @BeforeEach
    void setUp() {
        checkDueProducer = mock(CheckDueProducer.class);
        when(checkDueProducer.publish(any(CheckDueEvent.class)))
                .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));
        checkpointRepository = mock(SchedulerCheckpointRepository.class);
        properties = new SchedulerProperties();
        processRoleProperties = new ProcessRoleProperties();
        processRoleProperties.setActive(ProcessRoleProperties.Role.SCHEDULER);
        meterRegistry = new SimpleMeterRegistry();
        metrics = new SchedulerMetrics(meterRegistry);
        clock = new MutableClock(Instant.parse("2026-11-30T10:00:00.850Z"));
        coordinator = new SchedulerCoordinator(checkDueProducer, checkpointRepository, properties, metrics, clock);
    }

    @AfterEach
    void tearDown() {
        coordinator.shutdown();
    }

    @Test
    void computeNextUtcSecondDelayMsAlignsSubSecondPhasesTo15msPastNextSecond() {
        assertThat(SchedulerTickLoop.computeNextUtcSecondDelayMs(
                Instant.parse("2026-11-30T10:00:00.850Z").toEpochMilli())).isEqualTo(165L);
        assertThat(SchedulerTickLoop.computeNextUtcSecondDelayMs(
                Instant.parse("2026-11-30T10:00:00.000Z").toEpochMilli())).isEqualTo(1015L);
        assertThat(SchedulerTickLoop.computeNextUtcSecondDelayMs(
                Instant.parse("2026-11-30T10:00:00.014Z").toEpochMilli())).isEqualTo(1001L);
        assertThat(SchedulerTickLoop.computeNextUtcSecondDelayMs(
                Instant.parse("2026-11-30T10:00:00.015Z").toEpochMilli())).isEqualTo(1000L);
        assertThat(SchedulerTickLoop.computeNextUtcSecondDelayMs(
                Instant.parse("2026-11-30T10:00:00.999Z").toEpochMilli())).isEqualTo(16L);
    }

    @Test
    void unalignedStartupTimestampFiresOnUtcSecondBoundaryWithLowTickLagAndSelfCorrects() {
        UUID reqId = UUID.randomUUID();
        UUID monitorId = UUID.randomUUID();
        Instant anchor = Instant.parse("2026-11-30T10:00:00Z");
        coordinator.initializeFromSnapshot(
                List.of(new MonitorRequestScheduleSnapshot(reqId, monitorId, 60, 5000, anchor, 1L, true)),
                Map.of(),
                clock.instant()
        );

        RecordingScheduledExecutor executor = new RecordingScheduledExecutor();
        SchedulerTickLoop tickLoop = new SchedulerTickLoop(
                coordinator, properties, processRoleProperties, clock, () -> executor);

        tickLoop.start();
        assertThat(tickLoop.isRunning()).isTrue();
        assertThat(executor.oneShotTasks).hasSize(1);
        assertThat(executor.fixedRateTasks).isEmpty();
        assertThat(executor.oneShotTasks.get(0).delayMs).isEqualTo(165L);

        // First tick fires at 10:00:01.015Z -> tickLag must be 15ms (not 850ms)
        clock.setInstant(Instant.parse("2026-11-30T10:00:01.015Z"));
        executor.oneShotTasks.get(0).command.run();

        assertThat(meterRegistry.get("monitor.urls.scheduler.tick.lag.ms").gauge().value()).isEqualTo(15.0);
        assertThat(meterRegistry.get("monitor.urls.scheduler.tick.lag").timer().count()).isEqualTo(1L);
        assertThat(executor.oneShotTasks).hasSize(2);
        assertThat(executor.oneShotTasks.get(1).delayMs).isEqualTo(1000L);

        // Simulate late OS wakeup on second tick (10:00:02.035Z, 20ms late):
        // next tick must self-correct with 980ms delay back to 10:00:03.015Z
        clock.setInstant(Instant.parse("2026-11-30T10:00:02.035Z"));
        executor.oneShotTasks.get(1).command.run();

        assertThat(meterRegistry.get("monitor.urls.scheduler.tick.lag.ms").gauge().value()).isEqualTo(35.0);
        assertThat(executor.oneShotTasks).hasSize(3);
        assertThat(executor.oneShotTasks.get(2).delayMs).isEqualTo(980L);

        // Third tick fires back on target at 10:00:03.015Z -> tickLag returns to 15ms
        clock.setInstant(Instant.parse("2026-11-30T10:00:03.015Z"));
        executor.oneShotTasks.get(2).command.run();

        assertThat(meterRegistry.get("monitor.urls.scheduler.tick.lag.ms").gauge().value()).isEqualTo(15.0);
        assertThat(executor.oneShotTasks).hasSize(4);
        assertThat(executor.oneShotTasks.get(3).delayMs).isEqualTo(1000L);

        tickLoop.stop();
        assertThat(tickLoop.isRunning()).isFalse();
        assertThat(executor.oneShotTasks.get(3).future.isCancelled()).isTrue();
        assertThat(executor.isShutdown()).isTrue();
    }

    @Test
    void nonOneSecondTickIntervalUsesScheduleAtFixedRate() {
        properties.setTickIntervalMs(250L);
        RecordingScheduledExecutor executor = new RecordingScheduledExecutor();
        SchedulerTickLoop tickLoop = new SchedulerTickLoop(
                coordinator, properties, processRoleProperties, clock, () -> executor);

        tickLoop.start();

        assertThat(executor.oneShotTasks).isEmpty();
        assertThat(executor.fixedRateTasks).hasSize(1);
        ScheduledFixedRateTask fixedRateTask = executor.fixedRateTasks.get(0);
        assertThat(fixedRateTask.initialDelayMs).isEqualTo(250L);
        assertThat(fixedRateTask.periodMs).isEqualTo(250L);

        clock.setInstant(Instant.parse("2026-11-30T10:00:01.100Z"));
        fixedRateTask.command.run();
        assertThat(executor.oneShotTasks).isEmpty();

        tickLoop.stop();
        assertThat(fixedRateTask.future.isCancelled()).isTrue();
        assertThat(executor.isShutdown()).isTrue();
    }

    @Test
    void stopDuringInFlightTickPreventsReschedulingNextTick() {
        SchedulerCoordinator mockCoordinator = mock(SchedulerCoordinator.class);
        RecordingScheduledExecutor executor = new RecordingScheduledExecutor();
        SchedulerTickLoop tickLoop = new SchedulerTickLoop(
                mockCoordinator, properties, processRoleProperties, clock, () -> executor);

        doAnswer(invocation -> {
            tickLoop.stop();
            return null;
        }).when(mockCoordinator).tick(any(Instant.class));

        tickLoop.start();
        assertThat(executor.oneShotTasks).hasSize(1);

        executor.oneShotTasks.get(0).command.run();

        assertThat(tickLoop.isRunning()).isFalse();
        assertThat(executor.oneShotTasks).hasSize(1);
        assertThat(executor.isShutdown()).isTrue();
    }

    @Test
    void respectsSchedulerRoleAndPublicConstructorsLifecycle() {
        processRoleProperties.setActive(ProcessRoleProperties.Role.API);
        SchedulerTickLoop disabledLoop = new SchedulerTickLoop(
                coordinator, properties, processRoleProperties, clock);
        disabledLoop.start();
        assertThat(disabledLoop.isRunning()).isFalse();

        processRoleProperties.setActive(ProcessRoleProperties.Role.SCHEDULER);
        properties.setTickIntervalMs(5000L);
        SchedulerTickLoop enabledLoop = new SchedulerTickLoop(
                coordinator, properties, processRoleProperties, clock);
        enabledLoop.start();
        enabledLoop.start();
        assertThat(enabledLoop.isRunning()).isTrue();

        enabledLoop.stop();
        enabledLoop.stop();
        assertThat(enabledLoop.isRunning()).isFalse();
    }

    @Test
    void startResetsRunningAndAllowsRetryWhenExecutorFactoryOrSchedulingFails() {
        RecordingScheduledExecutor fallbackExecutor = new RecordingScheduledExecutor();
        AtomicInteger attempts = new AtomicInteger(0);
        SchedulerTickLoop tickLoop = new SchedulerTickLoop(
                coordinator,
                properties,
                processRoleProperties,
                clock,
                () -> {
                    if (attempts.incrementAndGet() == 1) {
                        throw new IllegalStateException("executor creation failed");
                    }
                    return fallbackExecutor;
                }
        );

        assertThatThrownBy(tickLoop::start)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("executor creation failed");
        assertThat(tickLoop.isRunning()).isFalse();

        tickLoop.start();
        assertThat(tickLoop.isRunning()).isTrue();
        assertThat(fallbackExecutor.oneShotTasks).hasSize(1);
        tickLoop.stop();
        assertThat(tickLoop.isRunning()).isFalse();
        assertThat(fallbackExecutor.isShutdown()).isTrue();

        properties.setTickIntervalMs(500L);
        RecordingScheduledExecutor failingScheduleExecutor = new RecordingScheduledExecutor() {
            @Override
            public ScheduledFuture<?> scheduleAtFixedRate(
                    Runnable command, long initialDelay, long period, TimeUnit unit) {
                throw new IllegalStateException("schedule failed");
            }
        };
        RecordingScheduledExecutor recoveryExecutor = new RecordingScheduledExecutor();
        AtomicInteger scheduleAttempts = new AtomicInteger(0);
        SchedulerTickLoop scheduleFailLoop = new SchedulerTickLoop(
                coordinator,
                properties,
                processRoleProperties,
                clock,
                () -> scheduleAttempts.incrementAndGet() == 1 ? failingScheduleExecutor : recoveryExecutor
        );

        assertThatThrownBy(scheduleFailLoop::start)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("schedule failed");
        assertThat(scheduleFailLoop.isRunning()).isFalse();
        assertThat(failingScheduleExecutor.isShutdown()).isTrue();

        scheduleFailLoop.start();
        assertThat(scheduleFailLoop.isRunning()).isTrue();
        assertThat(recoveryExecutor.fixedRateTasks).hasSize(1);
        scheduleFailLoop.stop();
        assertThat(scheduleFailLoop.isRunning()).isFalse();
        assertThat(recoveryExecutor.isShutdown()).isTrue();
    }

    private record ScheduledOneShotTask(Runnable command, long delayMs, TestScheduledFuture future) {
    }

    private record ScheduledFixedRateTask(
            Runnable command, long initialDelayMs, long periodMs, TestScheduledFuture future) {
    }

    private static class RecordingScheduledExecutor implements ScheduledExecutorService {
        private final List<ScheduledOneShotTask> oneShotTasks = new ArrayList<>();
        private final List<ScheduledFixedRateTask> fixedRateTasks = new ArrayList<>();
        private final AtomicBoolean shutdown = new AtomicBoolean(false);

        @Override
        public ScheduledFuture<?> schedule(Runnable command, long delay, TimeUnit unit) {
            TestScheduledFuture future = new TestScheduledFuture();
            oneShotTasks.add(new ScheduledOneShotTask(command, unit.toMillis(delay), future));
            return future;
        }

        @Override
        public ScheduledFuture<?> scheduleAtFixedRate(
                Runnable command, long initialDelay, long period, TimeUnit unit) {
            TestScheduledFuture future = new TestScheduledFuture();
            fixedRateTasks.add(new ScheduledFixedRateTask(
                    command, unit.toMillis(initialDelay), unit.toMillis(period), future));
            return future;
        }

        @Override
        public void shutdown() {
            shutdown.set(true);
        }

        @Override
        public List<Runnable> shutdownNow() {
            shutdown.set(true);
            return List.of();
        }

        @Override
        public boolean isShutdown() {
            return shutdown.get();
        }

        @Override
        public boolean isTerminated() {
            return shutdown.get();
        }

        @Override
        public boolean awaitTermination(long timeout, TimeUnit unit) {
            return shutdown.get();
        }

        @Override
        public <V> ScheduledFuture<V> schedule(Callable<V> callable, long delay, TimeUnit unit) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ScheduledFuture<?> scheduleWithFixedDelay(
                Runnable command, long initialDelay, long delay, TimeUnit unit) {
            throw new UnsupportedOperationException();
        }

        @Override
        public <T> Future<T> submit(Callable<T> task) {
            throw new UnsupportedOperationException();
        }

        @Override
        public <T> Future<T> submit(Runnable task, T result) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Future<?> submit(Runnable task) {
            throw new UnsupportedOperationException();
        }

        @Override
        public <T> List<Future<T>> invokeAll(Collection<? extends Callable<T>> tasks) {
            throw new UnsupportedOperationException();
        }

        @Override
        public <T> List<Future<T>> invokeAll(
                Collection<? extends Callable<T>> tasks, long timeout, TimeUnit unit) {
            throw new UnsupportedOperationException();
        }

        @Override
        public <T> T invokeAny(Collection<? extends Callable<T>> tasks) {
            throw new UnsupportedOperationException();
        }

        @Override
        public <T> T invokeAny(Collection<? extends Callable<T>> tasks, long timeout, TimeUnit unit) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void execute(Runnable command) {
            command.run();
        }
    }

    private static final class TestScheduledFuture implements ScheduledFuture<Object> {
        private final AtomicBoolean cancelled = new AtomicBoolean(false);

        @Override
        public long getDelay(TimeUnit unit) {
            return 0;
        }

        @Override
        public int compareTo(Delayed other) {
            return 0;
        }

        @Override
        public boolean cancel(boolean mayInterruptIfRunning) {
            return cancelled.compareAndSet(false, true);
        }

        @Override
        public boolean isCancelled() {
            return cancelled.get();
        }

        @Override
        public boolean isDone() {
            return cancelled.get();
        }

        @Override
        public Object get() throws InterruptedException, ExecutionException {
            return null;
        }

        @Override
        public Object get(long timeout, TimeUnit unit)
                throws InterruptedException, ExecutionException, TimeoutException {
            return null;
        }
    }

    private static final class MutableClock extends Clock {
        private Instant instant;

        MutableClock(Instant initial) {
            this.instant = initial;
        }

        void setInstant(Instant instant) {
            this.instant = instant;
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return instant;
        }
    }
}
