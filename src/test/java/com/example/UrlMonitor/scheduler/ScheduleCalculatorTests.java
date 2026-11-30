package com.example.UrlMonitor.scheduler;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

class ScheduleCalculatorTests {

    @Test
    void nextDueAfterHandlesExactBoundariesAndSubSecondAnchorsWithoutDrift() {
        Instant anchor = Instant.parse("2026-11-30T10:00:00.123456Z");
        int interval = 60;

        // Before anchor -> anchor + 1 * interval
        assertThat(ScheduleCalculator.nextDueAfter(anchor, interval, anchor.minusSeconds(10)))
                .isEqualTo(Instant.parse("2026-11-30T10:01:00.123456Z"));

        // Exactly at anchor -> anchor + 1 * interval
        assertThat(ScheduleCalculator.nextDueAfter(anchor, interval, anchor))
                .isEqualTo(Instant.parse("2026-11-30T10:01:00.123456Z"));

        // 1 nanosecond before first run -> still first run
        Instant firstRun = anchor.plusSeconds(60);
        assertThat(ScheduleCalculator.nextDueAfter(anchor, interval, firstRun.minusNanos(1)))
                .isEqualTo(firstRun);

        // Exactly at first run -> strictly future second run
        assertThat(ScheduleCalculator.nextDueAfter(anchor, interval, firstRun))
                .isEqualTo(anchor.plusSeconds(120));

        // 1 nanosecond after first run -> second run
        assertThat(ScheduleCalculator.nextDueAfter(anchor, interval, firstRun.plusNanos(1)))
                .isEqualTo(anchor.plusSeconds(120));

        // Large k preserves exact sub-second fractional nanos
        Instant farNow = anchor.plusSeconds(60L * 10_000L);
        assertThat(ScheduleCalculator.nextDueAfter(anchor, interval, farNow))
                .isEqualTo(anchor.plusSeconds(60L * 10_001L));
    }

    @Test
    void nextDueAfterSupportsArbitraryNon60Intervals() {
        Instant anchor = Instant.parse("2026-11-30T00:00:00Z");

        assertThat(ScheduleCalculator.nextDueAfter(anchor, 67, anchor.plusSeconds(134)))
                .isEqualTo(anchor.plusSeconds(201));
        assertThat(ScheduleCalculator.nextDueAfter(anchor, 3600, anchor.plusSeconds(3599)))
                .isEqualTo(anchor.plusSeconds(3600));
        assertThat(ScheduleCalculator.nextDueAfter(anchor, 7201, anchor.plusSeconds(7201)))
                .isEqualTo(anchor.plusSeconds(14402));
        assertThat(ScheduleCalculator.nextDueAfter(anchor, 86400, anchor.plusSeconds(86399)))
                .isEqualTo(anchor.plusSeconds(86400));
    }

    @Test
    void latestExpectedAtOrBeforeRespectsFirstIntervalAndCatchupBoundaries() {
        Instant anchor = Instant.parse("2026-11-30T12:00:00.500Z");
        int interval = 67;

        // Before first expected run -> empty
        assertThat(ScheduleCalculator.latestExpectedAtOrBefore(anchor, interval, anchor)).isEmpty();
        assertThat(ScheduleCalculator.latestExpectedAtOrBefore(anchor, interval, anchor.plusSeconds(67).minusNanos(1)))
                .isEmpty();

        // Exactly at k=1 -> returns k=1
        assertThat(ScheduleCalculator.latestExpectedAtOrBefore(anchor, interval, anchor.plusSeconds(67)))
                .contains(anchor.plusSeconds(67));

        // Just before k=2 -> returns k=1
        assertThat(ScheduleCalculator.latestExpectedAtOrBefore(anchor, interval, anchor.plusSeconds(134).minusNanos(1)))
                .contains(anchor.plusSeconds(67));

        // Just after k=2 -> returns k=2
        assertThat(ScheduleCalculator.latestExpectedAtOrBefore(anchor, interval, anchor.plusSeconds(134).plusNanos(5)))
                .contains(anchor.plusSeconds(134));
    }

    @Test
    void wheelTargetEpochSecondRoundsUpSubSecondScheduledTimes() {
        assertThat(ScheduleCalculator.wheelTargetEpochSecond(Instant.ofEpochSecond(1000L, 0)))
                .isEqualTo(1000L);
        assertThat(ScheduleCalculator.wheelTargetEpochSecond(Instant.ofEpochSecond(1000L, 1)))
                .isEqualTo(1001L);
        assertThat(ScheduleCalculator.wheelTargetEpochSecond(Instant.ofEpochSecond(1000L, 999_999_999)))
                .isEqualTo(1001L);
    }

    @Test
    void executionIdIsDeterministicPerRequestAndScheduledEpochSecond() {
        UUID reqA = UUID.fromString("11111111-1111-1111-1111-111111111111");
        UUID reqB = UUID.fromString("22222222-2222-2222-2222-222222222222");
        Instant t1 = Instant.ofEpochSecond(1_700_000_000L, 250_000_000L);
        Instant t1SameSec = Instant.ofEpochSecond(1_700_000_000L, 0L);
        Instant t2 = Instant.ofEpochSecond(1_700_000_060L, 0L);

        UUID id1 = ScheduleCalculator.executionId(reqA, t1);
        UUID id1Repeat = ScheduleCalculator.executionId(reqA, t1SameSec);
        UUID idDifferentTime = ScheduleCalculator.executionId(reqA, t2);
        UUID idDifferentRequest = ScheduleCalculator.executionId(reqB, t1);

        assertThat(id1).isEqualTo(id1Repeat);
        assertThat(id1).isNotEqualTo(idDifferentTime);
        assertThat(id1).isNotEqualTo(idDifferentRequest);
    }

    @Test
    void rotationCountAndSlotIndexHandleWheelBoundaries() {
        int wheelSize = 3600;

        assertThat(ScheduleCalculator.rotationCount(0L, wheelSize)).isEqualTo(0L);
        assertThat(ScheduleCalculator.rotationCount(1L, wheelSize)).isEqualTo(0L);
        assertThat(ScheduleCalculator.rotationCount(3600L, wheelSize)).isEqualTo(0L);
        assertThat(ScheduleCalculator.rotationCount(3601L, wheelSize)).isEqualTo(1L);
        assertThat(ScheduleCalculator.rotationCount(7200L, wheelSize)).isEqualTo(1L);
        assertThat(ScheduleCalculator.rotationCount(7201L, wheelSize)).isEqualTo(2L);
        assertThat(ScheduleCalculator.rotationCount(86400L, wheelSize)).isEqualTo(23L);

        assertThat(ScheduleCalculator.slotIndex(0L, wheelSize)).isEqualTo(0);
        assertThat(ScheduleCalculator.slotIndex(3599L, wheelSize)).isEqualTo(3599);
        assertThat(ScheduleCalculator.slotIndex(3600L, wheelSize)).isEqualTo(0);
        assertThat(ScheduleCalculator.slotIndex(3660L, wheelSize)).isEqualTo(60);
    }

    @Test
    void rejectsInvalidIntervalOrWheelSize() {
        Instant now = Instant.parse("2026-11-30T10:00:00Z");
        assertThatIllegalArgumentException()
                .isThrownBy(() -> ScheduleCalculator.nextDueAfter(now, 59, now));
        assertThatIllegalArgumentException()
                .isThrownBy(() -> ScheduleCalculator.latestExpectedAtOrBefore(now, 0, now));
        assertThatIllegalArgumentException()
                .isThrownBy(() -> ScheduleCalculator.rotationCount(10L, 0));
        assertThatIllegalArgumentException()
                .isThrownBy(() -> ScheduleCalculator.slotIndex(10L, 0));
    }
}
