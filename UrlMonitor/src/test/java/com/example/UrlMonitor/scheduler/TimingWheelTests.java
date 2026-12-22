package com.example.UrlMonitor.scheduler;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class TimingWheelTests {

    private static final long START_EPOCH_SEC = 1_700_000_000L;

    @Test
    void firesIntervalsAcrossRotationBoundaries() {
        int[] intervals = {60, 67, 3599, 3600, 3601, 7200, 86400};
        for (int interval : intervals) {
            TimingWheel wheel = new TimingWheel(3600, START_EPOCH_SEC);
            UUID requestId = UUID.randomUUID();
            Instant scheduledAt = Instant.ofEpochSecond(START_EPOCH_SEC + interval);
            WheelEntry entry = new WheelEntry(
                    requestId,
                    UUID.randomUUID(),
                    1L,
                    interval,
                    5000,
                    Instant.ofEpochSecond(START_EPOCH_SEC),
                    scheduledAt,
                    scheduledAt.getEpochSecond()
            );
            wheel.upsert(entry);

            long expectedRotations = (interval - 1L) / 3600L;
            assertThat(entry.getRemainingRotations()).isEqualTo(expectedRotations);

            for (int tick = 1; tick < interval; tick++) {
                List<WheelEntry> due = wheel.advanceOneTick();
                assertThat(due).as("interval=%d tick=%d", interval, tick).isEmpty();
            }
            List<WheelEntry> dueAtTarget = wheel.advanceOneTick();
            assertThat(dueAtTarget).extracting(WheelEntry::getMonitorRequestId).containsExactly(requestId);
            assertThat(wheel.size()).isZero();
        }
    }

    @Test
    void sameSlotHandlesMultipleEntriesWithDifferentRotations() {
        TimingWheel wheel = new TimingWheel(3600, START_EPOCH_SEC);
        UUID shortReq = UUID.randomUUID();
        UUID longReq = UUID.randomUUID();

        // Both map to the same circular slot (START_EPOCH_SEC + 60) % 3600
        wheel.upsert(entry(shortReq, 60));
        wheel.upsert(entry(longReq, 3660));
        assertThat(wheel.size()).isEqualTo(2);

        for (int tick = 1; tick < 60; tick++) {
            assertThat(wheel.advanceOneTick()).isEmpty();
        }

        // Tick 60: shortReq fires, longReq decrements remainingRotations 1 -> 0
        List<WheelEntry> due60 = wheel.advanceOneTick();
        assertThat(due60).extracting(WheelEntry::getMonitorRequestId).containsExactly(shortReq);
        assertThat(wheel.size()).isEqualTo(1);
        assertThat(wheel.getEntry(longReq).getRemainingRotations()).isZero();

        for (int tick = 61; tick < 3660; tick++) {
            assertThat(wheel.advanceOneTick()).isEmpty();
        }

        List<WheelEntry> due3660 = wheel.advanceOneTick();
        assertThat(due3660).extracting(WheelEntry::getMonitorRequestId).containsExactly(longReq);
        assertThat(wheel.size()).isZero();
    }

    @Test
    void upsertMovesExistingEntryAndRemoveCancelsInO1() {
        TimingWheel wheel = new TimingWheel(3600, START_EPOCH_SEC);
        UUID reqA = UUID.randomUUID();
        UUID reqB = UUID.randomUUID();

        wheel.upsert(entry(reqA, 60));
        wheel.upsert(entry(reqB, 65));
        assertThat(wheel.size()).isEqualTo(2);

        // Update reqA from +60s to +120s
        WheelEntry updatedA = entry(reqA, 120);
        updatedA.setVersion(2L);
        wheel.upsert(updatedA);
        assertThat(wheel.size()).isEqualTo(2);

        // Cancel reqB
        WheelEntry removedB = wheel.remove(reqB);
        assertThat(removedB).isNotNull();
        assertThat(wheel.size()).isEqualTo(1);
        assertThat(wheel.contains(reqB)).isFalse();

        // Ticks 1..119 produce nothing (neither old reqA at +60 nor cancelled reqB at +65)
        for (int tick = 1; tick < 120; tick++) {
            assertThat(wheel.advanceOneTick()).isEmpty();
        }
        List<WheelEntry> due120 = wheel.advanceOneTick();
        assertThat(due120).extracting(WheelEntry::getMonitorRequestId).containsExactly(reqA);
        assertThat(due120.getFirst().getVersion()).isEqualTo(2L);
    }

    @Test
    void resyncAfterLongPauseSkipsMissedAndPreservesFutureEntries() {
        TimingWheel wheel = new TimingWheel(3600, START_EPOCH_SEC);
        UUID shortReq = UUID.randomUUID();
        UUID dayReq = UUID.randomUUID();

        wheel.upsert(entry(shortReq, 60));
        wheel.upsert(entry(dayReq, 86400));

        // Pause of 4000 seconds (>= wheelSize 3600)
        long newTickSec = START_EPOCH_SEC + 4000L;
        Instant now = Instant.ofEpochSecond(newTickSec);
        TimingWheel.ResyncResult result = wheel.resyncAfterLongPause(newTickSec, now);

        assertThat(result.skippedRequests()).isEqualTo(1L);
        assertThat(result.rebucketedEntries()).isEqualTo(2);
        assertThat(wheel.getCurrentTickEpochSec()).isEqualTo(newTickSec);
        assertThat(wheel.size()).isEqualTo(2);

        // shortReq (interval 60s, anchor T0): nextDueAfter(T0, 60, T0+4000) = T0 + 4020 (20s from now)
        WheelEntry shortResynced = wheel.getEntry(shortReq);
        assertThat(shortResynced.getScheduledAt()).isEqualTo(Instant.ofEpochSecond(START_EPOCH_SEC + 4020L));
        assertThat(shortResynced.getRemainingRotations()).isZero();

        // dayReq (interval 86400s): still scheduled at T0 + 86400 (82400s from now)
        WheelEntry dayResynced = wheel.getEntry(dayReq);
        assertThat(dayResynced.getScheduledAt()).isEqualTo(Instant.ofEpochSecond(START_EPOCH_SEC + 86400L));
        assertThat(dayResynced.getRemainingRotations()).isEqualTo((82400L - 1L) / 3600L);
    }

    @Test
    void clampsPastTargetTickToNextTickInsteadOfFullRotation() {
        TimingWheel wheel = new TimingWheel(3600, START_EPOCH_SEC);
        UUID pastReq = UUID.randomUUID();

        WheelEntry pastEntry = new WheelEntry(
                pastReq,
                UUID.randomUUID(),
                1L,
                60,
                5000,
                Instant.ofEpochSecond(START_EPOCH_SEC - 120L),
                Instant.ofEpochSecond(START_EPOCH_SEC - 10L),
                START_EPOCH_SEC - 10L
        );
        wheel.upsert(pastEntry);

        List<WheelEntry> due = wheel.advanceOneTick();
        assertThat(due).extracting(WheelEntry::getMonitorRequestId).containsExactly(pastReq);
    }

    private static WheelEntry entry(UUID requestId, int intervalSeconds) {
        Instant anchor = Instant.ofEpochSecond(START_EPOCH_SEC);
        Instant scheduledAt = anchor.plusSeconds(intervalSeconds);
        return new WheelEntry(
                requestId,
                UUID.randomUUID(),
                1L,
                intervalSeconds,
                5000,
                anchor,
                scheduledAt,
                scheduledAt.getEpochSecond()
        );
    }
}
