package com.example.UrlMonitor.scheduler;

import com.example.UrlMonitor.messaging.CheckDueEvent;
import com.example.UrlMonitor.messaging.MonitorConfigEvent;
import com.example.UrlMonitor.messaging.MonitorConfigEventType;
import com.example.UrlMonitor.monitor.MonitorRequestScheduleSnapshot;
import com.example.UrlMonitor.observability.SchedulerMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Single-writer coordinator owning the in-memory {@link TimingWheel}, monotonic version map,
 * in-flight dispatch tracking, exponential backoff retries, and batched checkpoint persistence (S-1, S-4, S-5).
 */
@Component
@Profile("!test")
public class SchedulerCoordinator {

    private static final Logger log = LoggerFactory.getLogger(SchedulerCoordinator.class);

    private final CheckDueProducer checkDueProducer;
    private final SchedulerCheckpointRepository checkpointRepository;
    private final SchedulerProperties properties;
    private final SchedulerMetrics metrics;
    private final Clock clock;

    private final ExecutorService writerExecutor;
    private final ScheduledExecutorService retryExecutor;
    private final AtomicBoolean shutdown = new AtomicBoolean(false);

    // Owned exclusively by writerExecutor:
    private TimingWheel wheel;
    private final Map<UUID, Long> knownVersions = new HashMap<>();
    private final Map<UUID, InFlightState> inFlight = new HashMap<>();
    private final Map<UUID, Instant> pendingCheckpoints = new HashMap<>();
    private boolean checkpointFlushScheduled = false;

    @Autowired
    public SchedulerCoordinator(
            CheckDueProducer checkDueProducer,
            ObjectProvider<SchedulerCheckpointRepository> checkpointRepositoryProvider,
            SchedulerProperties properties,
            ObjectProvider<SchedulerMetrics> metricsProvider) {
        this(
                checkDueProducer,
                checkpointRepositoryProvider.getIfAvailable(),
                properties,
                metricsProvider.getIfAvailable(),
                Clock.systemUTC()
        );
    }

    public SchedulerCoordinator(
            CheckDueProducer checkDueProducer,
            SchedulerCheckpointRepository checkpointRepository,
            SchedulerProperties properties,
            SchedulerMetrics metrics,
            Clock clock) {
        this.checkDueProducer = Objects.requireNonNull(checkDueProducer, "checkDueProducer must not be null");
        this.checkpointRepository = checkpointRepository;
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
        this.metrics = metrics;
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
        this.wheel = new TimingWheel(properties.getWheelSize(), clock.instant().getEpochSecond());

        this.writerExecutor = Executors.newSingleThreadExecutor(runnable -> {
            Thread thread = new Thread(runnable, "scheduler-coordinator-writer");
            thread.setDaemon(true);
            return thread;
        });
        this.retryExecutor = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "scheduler-retry-timer");
            thread.setDaemon(true);
            return thread;
        });
    }

    /**
     * Initializes coordinator state from the repeatable-read startup DB snapshot and durable checkpoints (S-4, S-5).
     */
    public void initializeFromSnapshot(
            List<MonitorRequestScheduleSnapshot> snapshots,
            Map<UUID, Instant> checkpoints,
            Instant now) {
        Objects.requireNonNull(snapshots, "snapshots must not be null");
        Objects.requireNonNull(now, "now must not be null");
        if (shutdown.get()) {
            return;
        }
        CompletableFuture.runAsync(() -> doInitializeFromSnapshot(snapshots, checkpoints, now), writerExecutor)
                .join();
    }

    /**
     * Applies a {@link MonitorConfigEvent} idempotently on the single-writer thread (S-4, S-7).
     */
    public CompletableFuture<Void> applyConfigEvent(MonitorConfigEvent event) {
        Objects.requireNonNull(event, "event must not be null");
        if (shutdown.get()) {
            return CompletableFuture.completedFuture(null);
        }
        try {
            return CompletableFuture.runAsync(() -> doApplyConfigEvent(event), writerExecutor);
        } catch (RejectedExecutionException ex) {
            return CompletableFuture.failedFuture(ex);
        }
    }

    /**
     * Advances the timing wheel to {@code now.getEpochSecond()} and dispatches due checks.
     */
    public void tick(Instant now) {
        Objects.requireNonNull(now, "now must not be null");
        if (shutdown.get()) {
            return;
        }
        try {
            CompletableFuture.runAsync(() -> doTick(now), writerExecutor).join();
        } catch (RejectedExecutionException ex) {
            if (!shutdown.get()) {
                throw ex;
            }
        }
    }

    /**
     * Flushes any queued tasks on the single-writer thread (primarily useful for deterministic unit testing).
     */
    void awaitIdle() {
        if (shutdown.get()) {
            return;
        }
        try {
            CompletableFuture.runAsync(() -> {}, writerExecutor).join();
        } catch (RejectedExecutionException ignored) {
            // Shutdown raced with awaitIdle
        }
    }

    public void shutdown() {
        if (!shutdown.compareAndSet(false, true)) {
            return;
        }
        try {
            CompletableFuture.runAsync(() -> {
                for (InFlightState state : inFlight.values()) {
                    state.cancelled = true;
                    if (state.pendingRetryFuture != null) {
                        state.pendingRetryFuture.cancel(false);
                    }
                }
                inFlight.clear();
                updateInFlightGauge();
                flushPendingCheckpoints();
            }, writerExecutor).get(2, TimeUnit.SECONDS);
        } catch (Exception ex) {
            log.debug("Coordinator shutdown drain ended early: {}", ex.getMessage());
        }

        retryExecutor.shutdownNow();
        writerExecutor.shutdown();
        try {
            if (!writerExecutor.awaitTermination(3, TimeUnit.SECONDS)) {
                writerExecutor.shutdownNow();
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            writerExecutor.shutdownNow();
        }
    }

    private void doInitializeFromSnapshot(
            List<MonitorRequestScheduleSnapshot> snapshots,
            Map<UUID, Instant> checkpoints,
            Instant now) {
        cancelAllInFlight();
        this.wheel = new TimingWheel(properties.getWheelSize(), now.getEpochSecond());
        this.knownVersions.clear();
        this.pendingCheckpoints.clear();
        this.checkpointFlushScheduled = false;

        Duration maxCatchup = Duration.ofSeconds(properties.getCatchupWindowSeconds());

        for (MonitorRequestScheduleSnapshot snapshot : snapshots) {
            knownVersions.put(snapshot.id(), snapshot.version());
            if (!snapshot.effectiveActive()) {
                continue;
            }

            Optional<Instant> latestExpectedOpt = ScheduleCalculator.latestExpectedAtOrBefore(
                    snapshot.scheduleAnchorAt(),
                    snapshot.intervalSeconds(),
                    now
            );

            if (latestExpectedOpt.isEmpty()) {
                scheduleNextDue(
                        snapshot.id(),
                        snapshot.monitorId(),
                        snapshot.version(),
                        snapshot.intervalSeconds(),
                        snapshot.timeoutMs(),
                        snapshot.scheduleAnchorAt(),
                        now
                );
                continue;
            }

            Instant latestExpected = latestExpectedOpt.get();
            Instant lastDispatched = checkpoints != null ? checkpoints.get(snapshot.id()) : null;
            if (lastDispatched != null && !lastDispatched.isBefore(latestExpected)) {
                // Already dispatched before restart; schedule strictly future occurrence.
                scheduleNextDue(
                        snapshot.id(),
                        snapshot.monitorId(),
                        snapshot.version(),
                        snapshot.intervalSeconds(),
                        snapshot.timeoutMs(),
                        snapshot.scheduleAnchorAt(),
                        now
                );
                continue;
            }

            Duration missedAge = Duration.between(latestExpected, now);
            if (missedAge.compareTo(maxCatchup) <= 0) {
                if (metrics != null) {
                    metrics.incrementMissedExecutionsRecovered(1);
                }
                startDispatch(
                        snapshot.id(),
                        snapshot.monitorId(),
                        snapshot.version(),
                        snapshot.intervalSeconds(),
                        snapshot.timeoutMs(),
                        snapshot.scheduleAnchorAt(),
                        latestExpected,
                        now
                );
            } else {
                if (metrics != null) {
                    metrics.incrementMissedExecutionsSkipped(1);
                }
                scheduleNextDue(
                        snapshot.id(),
                        snapshot.monitorId(),
                        snapshot.version(),
                        snapshot.intervalSeconds(),
                        snapshot.timeoutMs(),
                        snapshot.scheduleAnchorAt(),
                        now
                );
            }
        }

        updateWheelGauge();
        updateInFlightGauge();
    }

    private void doApplyConfigEvent(MonitorConfigEvent event) {
        UUID monitorRequestId = event.monitorRequestId();
        long currentVersion = knownVersions.getOrDefault(monitorRequestId, 0L);

        if (event.version() == currentVersion) {
            if (metrics != null) {
                metrics.incrementConfigEvent("ignored_duplicate");
            }
            return;
        }
        if (event.version() < currentVersion) {
            if (metrics != null) {
                metrics.incrementConfigEvent("ignored_stale");
            }
            return;
        }

        knownVersions.put(monitorRequestId, event.version());
        if (metrics != null) {
            metrics.incrementConfigEvent("applied");
            if (event.occurredAt() != null) {
                Duration lag = Duration.between(event.occurredAt(), clock.instant());
                metrics.recordConfigEventLag(lag.isNegative() ? Duration.ZERO : lag);
            }
        }

        wheel.remove(monitorRequestId);
        cancelInFlight(monitorRequestId);

        if (event.effectiveActive() && event.eventType() != MonitorConfigEventType.REQUEST_DELETED) {
            Instant now = clock.instant();
            scheduleNextDue(
                    monitorRequestId,
                    event.monitorId(),
                    event.version(),
                    event.intervalSeconds(),
                    event.timeoutMs(),
                    event.scheduleAnchorAt(),
                    now
            );
        }

        updateWheelGauge();
        updateInFlightGauge();
    }

    private void doTick(Instant now) {
        long startNanos = System.nanoTime();
        long targetTickEpochSec = now.getEpochSecond();
        long currentTickEpochSec = wheel.getCurrentTickEpochSec();

        if (targetTickEpochSec <= currentTickEpochSec) {
            if (metrics != null) {
                metrics.recordTickLag(Duration.ZERO);
                metrics.recordTickDuration(Duration.ofNanos(Math.max(0L, System.nanoTime() - startNanos)));
            }
            return;
        }

        if (metrics != null) {
            Duration tickLag = Duration.between(Instant.ofEpochSecond(currentTickEpochSec + 1L), now);
            metrics.recordTickLag(tickLag.isNegative() ? Duration.ZERO : tickLag);
        }

        long ticksBehind = targetTickEpochSec - currentTickEpochSec;
        if (ticksBehind >= wheel.getWheelSize()) {
            TimingWheel.ResyncResult resync = wheel.resyncAfterLongPause(targetTickEpochSec, now);
            if (metrics != null && resync.skippedRequests() > 0) {
                metrics.incrementMissedExecutionsSkipped(resync.skippedRequests());
            }
        } else {
            while (wheel.getCurrentTickEpochSec() < targetTickEpochSec) {
                List<WheelEntry> dueEntries = wheel.advanceOneTick();
                for (WheelEntry entry : dueEntries) {
                    if (knownVersions.getOrDefault(entry.getMonitorRequestId(), 0L) != entry.getVersion()) {
                        continue;
                    }
                    if (inFlight.containsKey(entry.getMonitorRequestId())) {
                        continue;
                    }

                    Instant expiryDeadline = entry.getScheduledAt().plusSeconds(entry.getIntervalSeconds());
                    if (!now.isBefore(expiryDeadline)) {
                        if (metrics != null) {
                            metrics.incrementMissedExecutionsSkipped(1);
                        }
                        scheduleNextDue(
                                entry.getMonitorRequestId(),
                                entry.getMonitorId(),
                                entry.getVersion(),
                                entry.getIntervalSeconds(),
                                entry.getTimeoutMs(),
                                entry.getScheduleAnchorAt(),
                                now
                        );
                    } else {
                        startDispatch(
                                entry.getMonitorRequestId(),
                                entry.getMonitorId(),
                                entry.getVersion(),
                                entry.getIntervalSeconds(),
                                entry.getTimeoutMs(),
                                entry.getScheduleAnchorAt(),
                                entry.getScheduledAt(),
                                now
                        );
                    }
                }
            }
        }

        flushPendingCheckpoints();
        updateWheelGauge();
        updateInFlightGauge();

        if (metrics != null) {
            metrics.recordTickDuration(Duration.ofNanos(Math.max(0L, System.nanoTime() - startNanos)));
        }
    }

    private void startDispatch(
            UUID monitorRequestId,
            UUID monitorId,
            long configVersion,
            int intervalSeconds,
            int timeoutMs,
            Instant scheduleAnchorAt,
            Instant scheduledAt,
            Instant dispatchNow) {
        UUID executionId = ScheduleCalculator.executionId(monitorRequestId, scheduledAt);
        InFlightState state = new InFlightState(
                monitorRequestId,
                monitorId,
                configVersion,
                intervalSeconds,
                timeoutMs,
                scheduleAnchorAt,
                scheduledAt,
                executionId
        );
        inFlight.put(monitorRequestId, state);
        updateInFlightGauge();

        if (metrics != null) {
            metrics.incrementDueJobs();
            Duration schedulingDelay = Duration.between(scheduledAt, dispatchNow);
            metrics.recordSchedulingDelay(schedulingDelay.isNegative() ? Duration.ZERO : schedulingDelay);
        }

        publishAttempt(state);
    }

    private void retryDispatch(InFlightState state) {
        if (shutdown.get() || state.cancelled) {
            return;
        }
        InFlightState current = inFlight.get(state.monitorRequestId);
        if (current != state
                || !current.executionId.equals(state.executionId)
                || current.configVersion != state.configVersion
                || knownVersions.getOrDefault(state.monitorRequestId, 0L) != state.configVersion) {
            return;
        }
        state.pendingRetryFuture = null;
        publishAttempt(state);
    }

    private void publishAttempt(InFlightState state) {
        CheckDueEvent event = new CheckDueEvent(
                state.executionId,
                state.monitorRequestId,
                state.scheduledAt,
                state.timeoutMs,
                state.configVersion
        );

        checkDueProducer.publish(event).whenComplete((result, throwable) ->
                submitToWriter(() -> handlePublishOutcome(state, throwable)));
    }

    private void handlePublishOutcome(InFlightState state, Throwable throwable) {
        if (shutdown.get() || state.cancelled) {
            return;
        }
        InFlightState current = inFlight.get(state.monitorRequestId);
        if (current != state
                || !current.executionId.equals(state.executionId)
                || current.configVersion != state.configVersion
                || knownVersions.getOrDefault(state.monitorRequestId, 0L) != state.configVersion) {
            // Config changed/paused/deleted while publish was in flight; ignore stale outcome.
            return;
        }

        Instant now = clock.instant();
        if (throwable == null) {
            inFlight.remove(state.monitorRequestId);
            updateInFlightGauge();

            if (properties.isCheckpointEnabled() && checkpointRepository != null) {
                pendingCheckpoints.merge(
                        state.monitorRequestId,
                        state.scheduledAt,
                        (a, b) -> a.isAfter(b) ? a : b
                );
                scheduleCheckpointFlush();
            }

            Instant candidateNextDue = state.scheduledAt.plusSeconds(state.intervalSeconds);
            Instant nextDue = candidateNextDue.isAfter(now)
                    ? candidateNextDue
                    : ScheduleCalculator.nextDueAfter(state.scheduleAnchorAt, state.intervalSeconds, now);

            upsertWheelEntry(
                    state.monitorRequestId,
                    state.monitorId,
                    state.configVersion,
                    state.intervalSeconds,
                    state.timeoutMs,
                    state.scheduleAnchorAt,
                    nextDue
            );
            updateWheelGauge();
            return;
        }

        state.retryAttempt++;
        long backoffMs = computeBackoffMs(state.retryAttempt);
        Instant expiryDeadline = state.scheduledAt.plusSeconds(state.intervalSeconds);
        Instant nextAttemptAt = now.plusMillis(backoffMs);

        if (nextAttemptAt.isBefore(expiryDeadline)) {
            if (metrics != null) {
                metrics.incrementDispatchRetry();
            }
            if (!shutdown.get()) {
                try {
                    state.pendingRetryFuture = retryExecutor.schedule(
                            () -> submitToWriter(() -> retryDispatch(state)),
                            backoffMs,
                            TimeUnit.MILLISECONDS
                    );
                } catch (RejectedExecutionException ignored) {
                    // Shutting down
                }
            }
        } else {
            if (metrics != null) {
                metrics.incrementDispatchExpired();
            }
            inFlight.remove(state.monitorRequestId);
            updateInFlightGauge();

            scheduleNextDue(
                    state.monitorRequestId,
                    state.monitorId,
                    state.configVersion,
                    state.intervalSeconds,
                    state.timeoutMs,
                    state.scheduleAnchorAt,
                    now
            );
            updateWheelGauge();
        }
    }

    private void scheduleCheckpointFlush() {
        if (checkpointFlushScheduled || shutdown.get()) {
            return;
        }
        checkpointFlushScheduled = true;
        submitToWriter(this::flushPendingCheckpoints);
    }

    private void flushPendingCheckpoints() {
        checkpointFlushScheduled = false;
        if (pendingCheckpoints.isEmpty() || !properties.isCheckpointEnabled() || checkpointRepository == null) {
            return;
        }
        Map<UUID, Instant> batch = new HashMap<>(pendingCheckpoints);
        pendingCheckpoints.clear();
        try {
            checkpointRepository.batchUpsert(batch);
        } catch (Exception ex) {
            log.warn("Failed to persist {} scheduler checkpoint(s); continuing without halting timing wheel: {}",
                    batch.size(), ex.getMessage());
        }
    }

    private void scheduleNextDue(
            UUID monitorRequestId,
            UUID monitorId,
            long version,
            int intervalSeconds,
            int timeoutMs,
            Instant scheduleAnchorAt,
            Instant now) {
        Instant nextDue = ScheduleCalculator.nextDueAfter(scheduleAnchorAt, intervalSeconds, now);
        upsertWheelEntry(
                monitorRequestId,
                monitorId,
                version,
                intervalSeconds,
                timeoutMs,
                scheduleAnchorAt,
                nextDue
        );
    }

    private void upsertWheelEntry(
            UUID monitorRequestId,
            UUID monitorId,
            long version,
            int intervalSeconds,
            int timeoutMs,
            Instant scheduleAnchorAt,
            Instant scheduledAt) {
        long targetTick = ScheduleCalculator.wheelTargetEpochSecond(scheduledAt);
        WheelEntry entry = new WheelEntry(
                monitorRequestId,
                monitorId,
                version,
                intervalSeconds,
                timeoutMs,
                scheduleAnchorAt,
                scheduledAt,
                targetTick
        );
        wheel.upsert(entry);
    }

    private void cancelInFlight(UUID monitorRequestId) {
        InFlightState existing = inFlight.remove(monitorRequestId);
        if (existing != null) {
            existing.cancelled = true;
            if (existing.pendingRetryFuture != null) {
                existing.pendingRetryFuture.cancel(false);
            }
        }
    }

    private void cancelAllInFlight() {
        for (InFlightState state : inFlight.values()) {
            state.cancelled = true;
            if (state.pendingRetryFuture != null) {
                state.pendingRetryFuture.cancel(false);
            }
        }
        inFlight.clear();
    }

    private long computeBackoffMs(int attempt) {
        long base = properties.getRetryBaseBackoffMs();
        long max = Math.max(base, properties.getRetryMaxBackoffMs());
        int exponent = Math.max(0, Math.min(attempt - 1, 20));
        long multiplier = 1L << exponent;
        if (base > max / multiplier) {
            return max;
        }
        return base * multiplier;
    }

    private void submitToWriter(Runnable task) {
        if (shutdown.get()) {
            return;
        }
        try {
            writerExecutor.execute(task);
        } catch (RejectedExecutionException ignored) {
            // Shutting down
        }
    }

    private void updateWheelGauge() {
        if (metrics != null) {
            metrics.setTimingWheelEntries(wheel.size());
        }
    }

    private void updateInFlightGauge() {
        if (metrics != null) {
            metrics.setInFlightDispatches(inFlight.size());
        }
    }

    private static final class InFlightState {
        final UUID monitorRequestId;
        final UUID monitorId;
        final long configVersion;
        final int intervalSeconds;
        final int timeoutMs;
        final Instant scheduleAnchorAt;
        final Instant scheduledAt;
        final UUID executionId;
        int retryAttempt = 0;
        ScheduledFuture<?> pendingRetryFuture;
        boolean cancelled = false;

        InFlightState(
                UUID monitorRequestId,
                UUID monitorId,
                long configVersion,
                int intervalSeconds,
                int timeoutMs,
                Instant scheduleAnchorAt,
                Instant scheduledAt,
                UUID executionId) {
            this.monitorRequestId = monitorRequestId;
            this.monitorId = monitorId;
            this.configVersion = configVersion;
            this.intervalSeconds = intervalSeconds;
            this.timeoutMs = timeoutMs;
            this.scheduleAnchorAt = scheduleAnchorAt;
            this.scheduledAt = scheduledAt;
            this.executionId = executionId;
        }
    }
}
