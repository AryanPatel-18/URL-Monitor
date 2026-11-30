package com.example.UrlMonitor.scheduler;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Pure stateless schedule and timing-wheel math (S-1, S-2, S-5).
 *
 * <p>Uses exact integer second/nanosecond arithmetic so sub-second {@code schedule_anchor_at}
 * values never suffer floating-point drift and next runs always derive from {@code anchor + k * interval}.
 */
public final class ScheduleCalculator {

    public static final int MIN_INTERVAL_SECONDS = 60;

    private ScheduleCalculator() {
    }

    /**
     * Computes the earliest scheduled execution strictly after {@code now}:
     * {@code anchor + k * intervalSeconds} with {@code k >= 1}.
     */
    public static Instant nextDueAfter(Instant anchor, int intervalSeconds, Instant now) {
        Objects.requireNonNull(anchor, "anchor must not be null");
        Objects.requireNonNull(now, "now must not be null");
        validateIntervalSeconds(intervalSeconds);

        if (!now.isAfter(anchor)) {
            return anchor.plusSeconds(intervalSeconds);
        }

        Duration elapsed = Duration.between(anchor, now);
        long k = Math.addExact(elapsed.getSeconds() / intervalSeconds, 1L);
        return anchor.plusSeconds(Math.multiplyExact(k, (long) intervalSeconds));
    }

    /**
     * Computes the latest expected scheduled execution at or before {@code now} ({@code k >= 1}),
     * or {@link Optional#empty()} if {@code now < anchor + intervalSeconds}.
     */
    public static Optional<Instant> latestExpectedAtOrBefore(Instant anchor, int intervalSeconds, Instant now) {
        Objects.requireNonNull(anchor, "anchor must not be null");
        Objects.requireNonNull(now, "now must not be null");
        validateIntervalSeconds(intervalSeconds);

        Instant firstExpected = anchor.plusSeconds(intervalSeconds);
        if (now.isBefore(firstExpected)) {
            return Optional.empty();
        }

        Duration elapsed = Duration.between(anchor, now);
        long k = elapsed.getSeconds() / intervalSeconds;
        return Optional.of(anchor.plusSeconds(Math.multiplyExact(k, (long) intervalSeconds)));
    }

    /**
     * Maps an exact scheduled timestamp to the earliest 1-second UTC epoch tick at or after
     * {@code scheduledAt} so checks never fire early due to sub-second truncation.
     */
    public static long wheelTargetEpochSecond(Instant scheduledAt) {
        Objects.requireNonNull(scheduledAt, "scheduledAt must not be null");
        return scheduledAt.getNano() > 0
                ? Math.addExact(scheduledAt.getEpochSecond(), 1L)
                : scheduledAt.getEpochSecond();
    }

    /**
     * Generates the deterministic {@code execution_id} for a scheduled run (S-5).
     */
    public static UUID executionId(UUID monitorRequestId, Instant scheduledAt) {
        Objects.requireNonNull(monitorRequestId, "monitorRequestId must not be null");
        Objects.requireNonNull(scheduledAt, "scheduledAt must not be null");
        String seed = monitorRequestId + ":" + scheduledAt.getEpochSecond();
        return UUID.nameUUIDFromBytes(seed.getBytes(StandardCharsets.UTF_8));
    }

    /**
     * Computes the number of full wheel rotations remaining before firing.
     */
    public static long rotationCount(long deltaTicks, int wheelSize) {
        validateWheelSize(wheelSize);
        return deltaTicks <= 0L ? 0L : (deltaTicks - 1L) / wheelSize;
    }

    /**
     * Computes the circular slot index for a target tick epoch second.
     */
    public static int slotIndex(long targetTickEpochSec, int wheelSize) {
        validateWheelSize(wheelSize);
        return Math.floorMod(targetTickEpochSec, wheelSize);
    }

    private static void validateIntervalSeconds(int intervalSeconds) {
        if (intervalSeconds < MIN_INTERVAL_SECONDS) {
            throw new IllegalArgumentException("intervalSeconds must be >= " + MIN_INTERVAL_SECONDS);
        }
    }

    private static void validateWheelSize(int wheelSize) {
        if (wheelSize < 1) {
            throw new IllegalArgumentException("wheelSize must be >= 1");
        }
    }
}
