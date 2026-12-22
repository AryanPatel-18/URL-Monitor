package com.example.UrlMonitor.scheduler;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * Non-thread-safe circular timing wheel with 1-second UTC epoch ticks and a rotation counter (S-1).
 *
 * <p>Owned exclusively by the single-writer {@link SchedulerCoordinator} loop. Provides {@code O(1)}
 * insert/update/remove via a {@code HashMap<UUID, WheelEntry>} index and per-slot {@code LinkedHashSet} buckets.
 */
public class TimingWheel {

    public static final int DEFAULT_WHEEL_SIZE = 3600;

    private final int wheelSize;
    private final LinkedHashSet<WheelEntry>[] slots;
    private final Map<UUID, WheelEntry> index = new HashMap<>();
    private long currentTickEpochSec;

    public TimingWheel(long initialTickEpochSec) {
        this(DEFAULT_WHEEL_SIZE, initialTickEpochSec);
    }

    @SuppressWarnings("unchecked")
    public TimingWheel(int wheelSize, long initialTickEpochSec) {
        if (wheelSize < 1) {
            throw new IllegalArgumentException("wheelSize must be >= 1");
        }
        this.wheelSize = wheelSize;
        this.slots = new LinkedHashSet[wheelSize];
        for (int i = 0; i < wheelSize; i++) {
            this.slots[i] = new LinkedHashSet<>();
        }
        this.currentTickEpochSec = initialTickEpochSec;
    }

    /**
     * Inserts or replaces the wheel entry for {@code entry.getMonitorRequestId()} in {@code O(1)}.
     */
    public void upsert(WheelEntry entry) {
        Objects.requireNonNull(entry, "entry must not be null");

        WheelEntry existing = index.get(entry.getMonitorRequestId());
        if (existing != null) {
            slots[existing.getSlotIndex()].remove(existing);
        }

        // Clamp targets at or behind the current tick to the very next tick so they are never stranded for a full rotation.
        long effectiveTargetTick = Math.max(currentTickEpochSec + 1L, entry.getTargetTickEpochSec());
        long deltaTicks = effectiveTargetTick - currentTickEpochSec;
        int slot = ScheduleCalculator.slotIndex(effectiveTargetTick, wheelSize);
        long rotations = ScheduleCalculator.rotationCount(deltaTicks, wheelSize);

        entry.setSlotIndex(slot);
        entry.setRemainingRotations(rotations);
        slots[slot].add(entry);
        index.put(entry.getMonitorRequestId(), entry);
    }

    /**
     * Removes the entry for {@code monitorRequestId} in {@code O(1)}, returning it if present.
     */
    public WheelEntry remove(UUID monitorRequestId) {
        if (monitorRequestId == null) {
            return null;
        }
        WheelEntry existing = index.remove(monitorRequestId);
        if (existing != null) {
            slots[existing.getSlotIndex()].remove(existing);
        }
        return existing;
    }

    /**
     * Advances the wheel by one second, decrementing rotation counters for remaining rounds and
     * removing and returning all entries due at the new current tick.
     */
    public List<WheelEntry> advanceOneTick() {
        currentTickEpochSec++;
        int slotIdx = ScheduleCalculator.slotIndex(currentTickEpochSec, wheelSize);
        LinkedHashSet<WheelEntry> bucket = slots[slotIdx];
        if (bucket.isEmpty()) {
            return List.of();
        }

        List<WheelEntry> due = new ArrayList<>();
        Iterator<WheelEntry> iterator = bucket.iterator();
        while (iterator.hasNext()) {
            WheelEntry entry = iterator.next();
            if (entry.getRemainingRotations() > 0L) {
                entry.setRemainingRotations(entry.getRemainingRotations() - 1L);
            } else {
                iterator.remove();
                index.remove(entry.getMonitorRequestId());
                due.add(entry);
            }
        }
        return due;
    }

    /**
     * Re-buckets all active wheel entries in {@code O(N)} after a pause of {@code >= wheelSize} ticks,
     * advancing missed schedules forward using {@link ScheduleCalculator#nextDueAfter}.
     */
    public ResyncResult resyncAfterLongPause(long targetTickEpochSec, Instant now) {
        Objects.requireNonNull(now, "now must not be null");
        if (targetTickEpochSec <= currentTickEpochSec) {
            return new ResyncResult(0L, index.size());
        }

        List<WheelEntry> entries = new ArrayList<>(index.values());
        for (LinkedHashSet<WheelEntry> slot : slots) {
            slot.clear();
        }
        index.clear();
        this.currentTickEpochSec = targetTickEpochSec;

        long skippedRequests = 0L;
        for (WheelEntry entry : entries) {
            if (!entry.getScheduledAt().isAfter(now)) {
                skippedRequests++;
            }
            Instant nextDue = ScheduleCalculator.nextDueAfter(
                    entry.getScheduleAnchorAt(),
                    entry.getIntervalSeconds(),
                    now
            );
            entry.setScheduledAt(nextDue);
            entry.setTargetTickEpochSec(ScheduleCalculator.wheelTargetEpochSecond(nextDue));
            upsert(entry);
        }
        return new ResyncResult(skippedRequests, entries.size());
    }

    public int size() {
        return index.size();
    }

    public int getWheelSize() {
        return wheelSize;
    }

    public long getCurrentTickEpochSec() {
        return currentTickEpochSec;
    }

    public boolean contains(UUID monitorRequestId) {
        return monitorRequestId != null && index.containsKey(monitorRequestId);
    }

    public WheelEntry getEntry(UUID monitorRequestId) {
        return monitorRequestId == null ? null : index.get(monitorRequestId);
    }

    public record ResyncResult(long skippedRequests, int rebucketedEntries) {
    }
}
