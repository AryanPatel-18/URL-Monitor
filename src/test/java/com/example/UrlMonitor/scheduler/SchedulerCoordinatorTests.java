package com.example.UrlMonitor.scheduler;

import com.example.UrlMonitor.messaging.CheckDueEvent;
import com.example.UrlMonitor.messaging.MonitorConfigEvent;
import com.example.UrlMonitor.messaging.MonitorConfigEventType;
import com.example.UrlMonitor.monitor.MonitorRequestScheduleSnapshot;
import com.example.UrlMonitor.observability.SchedulerMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.support.SendResult;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class SchedulerCoordinatorTests {

    private static final Instant T0 = Instant.parse("2026-11-30T10:00:00Z");

    private CheckDueProducer checkDueProducer;
    private SchedulerCheckpointRepository checkpointRepository;
    private SchedulerProperties properties;
    private SimpleMeterRegistry meterRegistry;
    private SchedulerMetrics metrics;
    private MutableClock clock;
    private SchedulerCoordinator coordinator;

    @BeforeEach
    void setUp() {
        checkDueProducer = mock(CheckDueProducer.class);
        checkpointRepository = mock(SchedulerCheckpointRepository.class);
        properties = new SchedulerProperties();
        properties.setCatchupWindowSeconds(30L);
        properties.setRetryBaseBackoffMs(50L);
        properties.setRetryMaxBackoffMs(200L);
        meterRegistry = new SimpleMeterRegistry();
        metrics = new SchedulerMetrics(meterRegistry);
        clock = new MutableClock(T0);
        coordinator = new SchedulerCoordinator(checkDueProducer, checkpointRepository, properties, metrics, clock);
    }

    @AfterEach
    void tearDown() {
        coordinator.shutdown();
    }

    @Test
    @SuppressWarnings("unchecked")
    void brokerAckPersistsCheckpointAndSchedulesNextRunFromScheduledTime() {
        UUID reqId = UUID.randomUUID();
        UUID monitorId = UUID.randomUUID();
        when(checkDueProducer.publish(any(CheckDueEvent.class)))
                .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));

        coordinator.initializeFromSnapshot(
                List.of(new MonitorRequestScheduleSnapshot(reqId, monitorId, 60, 5000, T0, 1L, true)),
                Map.of(),
                T0
        );

        // Advance to T0 + 60s -> fires first check (ack simulated 3s late via clock, nextDue must still be T0 + 120s)
        clock.setInstant(T0.plusSeconds(60));
        coordinator.tick(clock.instant());
        clock.setInstant(T0.plusSeconds(63));
        coordinator.awaitIdle();

        ArgumentCaptor<CheckDueEvent> eventCaptor = ArgumentCaptor.forClass(CheckDueEvent.class);
        verify(checkDueProducer, times(1)).publish(eventCaptor.capture());
        CheckDueEvent firstEvent = eventCaptor.getValue();
        assertThat(firstEvent.scheduledAt()).isEqualTo(T0.plusSeconds(60));
        assertThat(firstEvent.executionId()).isEqualTo(ScheduleCalculator.executionId(reqId, T0.plusSeconds(60)));
        assertThat(firstEvent.configVersion()).isEqualTo(1L);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<Map<UUID, Instant>> checkpointCaptor = ArgumentCaptor.forClass(Map.class);
        verify(checkpointRepository, times(1)).batchUpsert(checkpointCaptor.capture());
        assertThat(checkpointCaptor.getValue()).containsEntry(reqId, T0.plusSeconds(60));

        // T0 + 119s must NOT fire yet (even though ack occurred at T0 + 63s)
        clock.setInstant(T0.plusSeconds(119));
        coordinator.tick(clock.instant());
        coordinator.awaitIdle();
        verify(checkDueProducer, times(1)).publish(any());

        // T0 + 120s MUST fire second check (anchor + 2 * 60s)
        clock.setInstant(T0.plusSeconds(120));
        coordinator.tick(clock.instant());
        coordinator.awaitIdle();
        verify(checkDueProducer, times(2)).publish(eventCaptor.capture());
        assertThat(eventCaptor.getValue().scheduledAt()).isEqualTo(T0.plusSeconds(120));
    }

    @Test
    @SuppressWarnings("unchecked")
    void failureRetriesKeepIdenticalExecutionIdAndExpirePastInterval() throws Exception {
        UUID reqId = UUID.randomUUID();
        UUID monitorId = UUID.randomUUID();
        properties.setRetryBaseBackoffMs(20L);
        properties.setRetryMaxBackoffMs(40L);

        CompletableFuture<SendResult<String, String>> fail1 = CompletableFuture.failedFuture(new RuntimeException("broker down"));
        CompletableFuture<SendResult<String, String>> fail2 = CompletableFuture.failedFuture(new RuntimeException("broker down"));
        CompletableFuture<SendResult<String, String>> success3 = CompletableFuture.completedFuture(mock(SendResult.class));
        when(checkDueProducer.publish(any(CheckDueEvent.class)))
                .thenReturn(fail1)
                .thenReturn(fail2)
                .thenReturn(success3);

        coordinator.initializeFromSnapshot(
                List.of(new MonitorRequestScheduleSnapshot(reqId, monitorId, 60, 5000, T0, 1L, true)),
                Map.of(),
                T0
        );

        clock.setInstant(T0.plusSeconds(60));
        coordinator.tick(clock.instant());

        // Wait briefly for 2 scheduled retries (20ms + 40ms)
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (System.nanoTime() < deadline &&
                meterRegistry.get("monitor.urls.scheduler.timing.wheel.entries").gauge().value() < 1.0) {
            Thread.sleep(15);
        }
        coordinator.awaitIdle();

        ArgumentCaptor<CheckDueEvent> captor = ArgumentCaptor.forClass(CheckDueEvent.class);
        verify(checkDueProducer, times(3)).publish(captor.capture());
        List<CheckDueEvent> attempts = captor.getAllValues();
        UUID expectedExecId = ScheduleCalculator.executionId(reqId, T0.plusSeconds(60));
        assertThat(attempts).extracting(CheckDueEvent::executionId)
                .containsExactly(expectedExecId, expectedExecId, expectedExecId);
        assertThat(meterRegistry.get("monitor.urls.scheduler.dispatch.retries")
                .tag("reason", "retry").counter().count()).isEqualTo(2.0);
    }

    @Test
    void dispatchExpiresWhenNextRetryExceedsIntervalDeadline() {
        UUID reqId = UUID.randomUUID();
        UUID monitorId = UUID.randomUUID();
        properties.setRetryBaseBackoffMs(5000L);
        properties.setRetryMaxBackoffMs(5000L);

        when(checkDueProducer.publish(any(CheckDueEvent.class)))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("kafka down")));

        coordinator.initializeFromSnapshot(
                List.of(new MonitorRequestScheduleSnapshot(reqId, monitorId, 60, 5000, T0, 1L, true)),
                Map.of(),
                T0
        );

        // Dispatch happens 56s late: scheduledAt=T0+60, deadline=T0+120, now=T0+116, backoff=5s -> T0+121 >= T0+120 -> expire
        clock.setInstant(T0.plusSeconds(116));
        coordinator.tick(clock.instant());
        coordinator.awaitIdle();

        assertThat(meterRegistry.get("monitor.urls.scheduler.dispatch.retries")
                .tag("reason", "expired").counter().count()).isEqualTo(1.0);
        assertThat(meterRegistry.get("monitor.urls.scheduler.in.flight.dispatches").gauge().value()).isZero();
        assertThat(meterRegistry.get("monitor.urls.scheduler.timing.wheel.entries").gauge().value()).isEqualTo(1.0);
    }

    @Test
    @SuppressWarnings("unchecked")
    void configPauseOrUpdateDuringInFlightIgnoresStaleBrokerAck() {
        UUID reqId = UUID.randomUUID();
        UUID monitorId = UUID.randomUUID();
        CompletableFuture<SendResult<String, String>> pendingPublish = new CompletableFuture<>();
        when(checkDueProducer.publish(any(CheckDueEvent.class))).thenReturn(pendingPublish);

        coordinator.initializeFromSnapshot(
                List.of(new MonitorRequestScheduleSnapshot(reqId, monitorId, 60, 5000, T0, 1L, true)),
                Map.of(),
                T0
        );

        clock.setInstant(T0.plusSeconds(60));
        coordinator.tick(clock.instant());
        assertThat(meterRegistry.get("monitor.urls.scheduler.in.flight.dispatches").gauge().value()).isEqualTo(1.0);

        // Request paused (version 2) while version 1 dispatch is still in flight
        coordinator.applyConfigEvent(new MonitorConfigEvent(
                UUID.randomUUID(),
                MonitorConfigEventType.REQUEST_PAUSED,
                reqId,
                monitorId,
                2L,
                clock.instant(),
                60,
                5000,
                T0,
                false
        )).join();

        // Stale ack completes later: must NOT re-add paused request to timing wheel or persist checkpoint
        pendingPublish.complete(mock(SendResult.class));
        coordinator.awaitIdle();

        assertThat(meterRegistry.get("monitor.urls.scheduler.timing.wheel.entries").gauge().value()).isZero();
        assertThat(meterRegistry.get("monitor.urls.scheduler.in.flight.dispatches").gauge().value()).isZero();
        verify(checkpointRepository, never()).batchUpsert(anyMap());
    }

    @Test
    void enforcesMonotonicVersionOrderingAndTombstonesDeletedRequests() {
        UUID reqId = UUID.randomUUID();
        UUID monitorId = UUID.randomUUID();

        coordinator.initializeFromSnapshot(
                List.of(new MonitorRequestScheduleSnapshot(reqId, monitorId, 60, 5000, T0, 5L, false)),
                Map.of(),
                T0
        );

        // Stale version (< 5) and duplicate (== 5) ignored
        coordinator.applyConfigEvent(new MonitorConfigEvent(
                UUID.randomUUID(), MonitorConfigEventType.REQUEST_ACTIVATED, reqId, monitorId,
                4L, T0, 60, 5000, T0, true
        )).join();
        coordinator.applyConfigEvent(new MonitorConfigEvent(
                UUID.randomUUID(), MonitorConfigEventType.REQUEST_ACTIVATED, reqId, monitorId,
                5L, T0, 60, 5000, T0, true
        )).join();

        assertThat(meterRegistry.get("monitor.urls.scheduler.config.events")
                .tag("outcome", "ignored_stale").counter().count()).isEqualTo(1.0);
        assertThat(meterRegistry.get("monitor.urls.scheduler.config.events")
                .tag("outcome", "ignored_duplicate").counter().count()).isEqualTo(1.0);
        assertThat(meterRegistry.get("monitor.urls.scheduler.timing.wheel.entries").gauge().value()).isZero();

        // Higher version activates -> added to wheel
        coordinator.applyConfigEvent(new MonitorConfigEvent(
                UUID.randomUUID(), MonitorConfigEventType.REQUEST_ACTIVATED, reqId, monitorId,
                6L, T0, 60, 5000, T0, true
        )).join();
        assertThat(meterRegistry.get("monitor.urls.scheduler.timing.wheel.entries").gauge().value()).isEqualTo(1.0);

        // Delete at version 7 -> removed and tombstoned; replay of version 6 ignored
        coordinator.applyConfigEvent(new MonitorConfigEvent(
                UUID.randomUUID(), MonitorConfigEventType.REQUEST_DELETED, reqId, monitorId,
                7L, T0, 60, 5000, T0, false
        )).join();
        coordinator.applyConfigEvent(new MonitorConfigEvent(
                UUID.randomUUID(), MonitorConfigEventType.REQUEST_ACTIVATED, reqId, monitorId,
                6L, T0, 60, 5000, T0, true
        )).join();

        assertThat(meterRegistry.get("monitor.urls.scheduler.timing.wheel.entries").gauge().value()).isZero();
        assertThat(meterRegistry.get("monitor.urls.scheduler.config.events")
                .tag("outcome", "ignored_stale").counter().count()).isEqualTo(2.0);
    }

    @Test
    @SuppressWarnings("unchecked")
    void checkpointPersistenceFailureDoesNotHaltWheelScheduling() {
        UUID reqId = UUID.randomUUID();
        UUID monitorId = UUID.randomUUID();
        when(checkDueProducer.publish(any(CheckDueEvent.class)))
                .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));
        doThrow(new RuntimeException("DB unavailable")).when(checkpointRepository).batchUpsert(anyMap());

        coordinator.initializeFromSnapshot(
                List.of(new MonitorRequestScheduleSnapshot(reqId, monitorId, 60, 5000, T0, 1L, true)),
                Map.of(),
                T0
        );

        clock.setInstant(T0.plusSeconds(60));
        coordinator.tick(clock.instant());
        coordinator.awaitIdle();

        // Next run at T0 + 120s is still scheduled and fires despite checkpoint DB failure
        assertThat(meterRegistry.get("monitor.urls.scheduler.timing.wheel.entries").gauge().value()).isEqualTo(1.0);
        clock.setInstant(T0.plusSeconds(120));
        coordinator.tick(clock.instant());
        coordinator.awaitIdle();
        verify(checkDueProducer, times(2)).publish(any());
    }

    @Test
    @SuppressWarnings("unchecked")
    void startupRecoveryAppliesBoundedCatchupCheckpointDedupAndDowntimeSkip() {
        UUID recoverId = UUID.randomUUID();
        UUID alreadyDispatchedId = UUID.randomUUID();
        UUID skipId = UUID.randomUUID();
        UUID monitorId = UUID.randomUUID();
        when(checkDueProducer.publish(any(CheckDueEvent.class)))
                .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));

        // Recovery at T0 + 80s:
        // - recoverId (interval 60s): latestExpected = T0 + 60s (20s old <= 30s) & no checkpoint -> recover 1
        // - alreadyDispatchedId (interval 60s): latestExpected = T0 + 60s & checkpoint == T0 + 60s -> no catchup
        // - skipId (interval 100s): anchor T0 -> no wait, let's use interval 70s & now=T0+115s?
        // Using T0 + 80s with interval=60s for recover/alreadyDispatched and anchor=T0-100s, interval=140s (expected T0+40s, 40s old > 30s) for skipId:
        Instant recoveryNow = T0.plusSeconds(80);
        clock.setInstant(recoveryNow);

        List<MonitorRequestScheduleSnapshot> snapshots = List.of(
                new MonitorRequestScheduleSnapshot(recoverId, monitorId, 60, 5000, T0, 1L, true),
                new MonitorRequestScheduleSnapshot(alreadyDispatchedId, monitorId, 60, 5000, T0, 1L, true),
                new MonitorRequestScheduleSnapshot(skipId, monitorId, 140, 5000, T0.minusSeconds(100), 1L, true)
        );
        Map<UUID, Instant> checkpoints = Map.of(alreadyDispatchedId, T0.plusSeconds(60));

        coordinator.initializeFromSnapshot(snapshots, checkpoints, recoveryNow);
        coordinator.awaitIdle();

        ArgumentCaptor<CheckDueEvent> captor = ArgumentCaptor.forClass(CheckDueEvent.class);
        verify(checkDueProducer, times(1)).publish(captor.capture());
        assertThat(captor.getValue().monitorRequestId()).isEqualTo(recoverId);
        assertThat(captor.getValue().scheduledAt()).isEqualTo(T0.plusSeconds(60));

        assertThat(meterRegistry.get("monitor.urls.scheduler.missed.executions")
                .tag("action", "recovered").counter().count()).isEqualTo(1.0);
        assertThat(meterRegistry.get("monitor.urls.scheduler.missed.executions")
                .tag("action", "skipped").counter().count()).isEqualTo(1.0);
        assertThat(meterRegistry.get("monitor.urls.scheduler.timing.wheel.entries").gauge().value()).isEqualTo(3.0);
    }

    @Test
    @SuppressWarnings("unchecked")
    void longPauseDuringTickResyncsWheelAndSkipsMissedIntervals() {
        UUID reqId = UUID.randomUUID();
        UUID monitorId = UUID.randomUUID();
        when(checkDueProducer.publish(any(CheckDueEvent.class)))
                .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));

        coordinator.initializeFromSnapshot(
                List.of(new MonitorRequestScheduleSnapshot(reqId, monitorId, 60, 5000, T0, 1L, true)),
                Map.of(),
                T0
        );

        // Jump 3700s (>= wheelSize 3600): skips missed executions, reschedules T0 + 3720s
        clock.setInstant(T0.plusSeconds(3700));
        coordinator.tick(clock.instant());
        coordinator.awaitIdle();

        verify(checkDueProducer, never()).publish(any());
        assertThat(meterRegistry.get("monitor.urls.scheduler.missed.executions")
                .tag("action", "skipped").counter().count()).isEqualTo(1.0);

        // Fires at T0 + 3720s
        clock.setInstant(T0.plusSeconds(3720));
        coordinator.tick(clock.instant());
        coordinator.awaitIdle();

        ArgumentCaptor<CheckDueEvent> captor = ArgumentCaptor.forClass(CheckDueEvent.class);
        verify(checkDueProducer, times(1)).publish(captor.capture());
        assertThat(captor.getValue().scheduledAt()).isEqualTo(T0.plusSeconds(3720));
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
