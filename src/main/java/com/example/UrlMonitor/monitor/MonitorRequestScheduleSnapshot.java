package com.example.UrlMonitor.monitor;

import java.time.Instant;
import java.util.UUID;

/**
 * Lightweight scheduler startup snapshot projection for {@link MonitorRequest} joined with its parent {@link Monitor}
 * (Decision S-4). Includes both active and inactive checks so the scheduler can populate the timing wheel for active
 * checks and seed {@code knownVersions} for inactive ones.
 */
public record MonitorRequestScheduleSnapshot(
        UUID id,
        UUID monitorId,
        int intervalSeconds,
        int timeoutMs,
        Instant scheduleAnchorAt,
        long version,
        boolean effectiveActive
) {
}
