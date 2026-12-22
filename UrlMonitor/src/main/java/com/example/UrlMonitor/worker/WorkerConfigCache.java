package com.example.UrlMonitor.worker;

import com.example.UrlMonitor.monitor.MonitorExecutionTarget;
import com.example.UrlMonitor.monitor.MonitorRequestRepository;
import com.example.UrlMonitor.observability.WorkerMetrics;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import java.time.Clock;
import java.time.Instant;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Short-TTL bounded in-memory cache of encrypted {@link MonitorExecutionTarget} records (W-5, W-6 Option B).
 *
 * <p>Immediately refreshes from PostgreSQL when {@code event.configVersion() > cached.version()},
 * guards updates atomically against stale overwrites and concurrent invalidations, and propagates
 * DB exceptions instead of caching or swallowing transient infrastructure outages.
 */
@Component
@Profile("!test")
public class WorkerConfigCache {

    private record CachedTarget(MonitorExecutionTarget target, Instant expiresAt, long loadSeq) {
    }

    private final MonitorRequestRepository monitorRequestRepository;
    private final long ttlSeconds;
    private final int maxEntries;
    private final WorkerMetrics metrics;
    private final Clock clock;
    private final ConcurrentHashMap<UUID, CachedTarget> cache = new ConcurrentHashMap<>();
    private final Object writeLock = new Object();
    private final AtomicLong seqGenerator = new AtomicLong(0L);
    private final Map<UUID, Long> keyInvalidationSeq;

    @Autowired
    public WorkerConfigCache(
            MonitorRequestRepository monitorRequestRepository,
            WorkerProperties properties,
            ObjectProvider<WorkerMetrics> metricsProvider) {
        this(
                monitorRequestRepository,
                properties.getConfigCacheTtlSeconds(),
                properties.getConfigCacheMaxEntries(),
                metricsProvider.getIfAvailable(),
                Clock.systemUTC()
        );
    }

    public WorkerConfigCache(
            MonitorRequestRepository monitorRequestRepository,
            long ttlSeconds,
            int maxEntries,
            WorkerMetrics metrics,
            Clock clock) {
        this.monitorRequestRepository = Objects.requireNonNull(
                monitorRequestRepository, "monitorRequestRepository must not be null");
        if (ttlSeconds < 1L) {
            throw new IllegalArgumentException("ttlSeconds must be >= 1");
        }
        if (maxEntries < 1) {
            throw new IllegalArgumentException("maxEntries must be >= 1");
        }
        this.ttlSeconds = ttlSeconds;
        this.maxEntries = maxEntries;
        this.metrics = metrics;
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
        int maxTrackedInvalidations = (int) Math.min(Integer.MAX_VALUE, Math.max(1024L, (long) maxEntries * 2L));
        this.keyInvalidationSeq = new LinkedHashMap<>(64, 0.75f, true) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<UUID, Long> eldest) {
                return size() > maxTrackedInvalidations;
            }
        };
    }

    public Optional<MonitorExecutionTarget> getTarget(UUID monitorRequestId, long requiredConfigVersion) {
        Objects.requireNonNull(monitorRequestId, "monitorRequestId must not be null");
        Instant now = clock.instant();

        CachedTarget cached = cache.get(monitorRequestId);
        if (cached != null) {
            if (requiredConfigVersion > cached.target().version()) {
                if (cache.remove(monitorRequestId, cached) && metrics != null) {
                    metrics.incrementConfigCacheInvalidated();
                }
            } else if (!now.isBefore(cached.expiresAt())) {
                cache.remove(monitorRequestId, cached);
            } else {
                if (metrics != null) {
                    metrics.incrementConfigCacheHit();
                }
                return Optional.of(cached.target());
            }
        }

        if (metrics != null) {
            metrics.incrementConfigCacheMiss();
        }

        long loadStartSeq = seqGenerator.incrementAndGet();
        Optional<MonitorExecutionTarget> loaded = monitorRequestRepository.findExecutionTargetById(monitorRequestId);
        if (loaded.isEmpty()) {
            synchronized (writeLock) {
                cache.computeIfPresent(monitorRequestId, (id, existing) ->
                        existing.loadSeq() > loadStartSeq ? existing : null);
            }
            return Optional.empty();
        }

        MonitorExecutionTarget fresh = loaded.get();
        Instant storeNow = clock.instant();
        synchronized (writeLock) {
            Long lastInvalidated = keyInvalidationSeq.get(monitorRequestId);
            if (lastInvalidated != null && lastInvalidated > loadStartSeq) {
                CachedTarget newer = cache.get(monitorRequestId);
                if (newer != null
                        && storeNow.isBefore(newer.expiresAt())
                        && newer.target().version() > fresh.version()) {
                    return Optional.of(newer.target());
                }
                return loaded;
            }

            evictIfNeeded(monitorRequestId, storeNow);
            CachedTarget incoming = new CachedTarget(fresh, storeNow.plusSeconds(ttlSeconds), loadStartSeq);
            CachedTarget stored = cache.compute(monitorRequestId, (id, existing) -> {
                if (existing != null && storeNow.isBefore(existing.expiresAt())) {
                    if (existing.target().version() > fresh.version()) {
                        return existing;
                    }
                    if (existing.target().version() == fresh.version()
                            && isNewerInstant(existing.target().monitorUpdatedAt(), fresh.monitorUpdatedAt())) {
                        return existing;
                    }
                    if (existing.target().version() == fresh.version()
                            && Objects.equals(existing.target().monitorUpdatedAt(), fresh.monitorUpdatedAt())
                            && existing.loadSeq() > loadStartSeq) {
                        return existing;
                    }
                }
                return incoming;
            });
            return Optional.of(stored.target());
        }
    }

    public void invalidate(UUID monitorRequestId) {
        if (monitorRequestId == null) {
            return;
        }
        final boolean removed;
        synchronized (writeLock) {
            keyInvalidationSeq.put(monitorRequestId, seqGenerator.incrementAndGet());
            removed = cache.remove(monitorRequestId) != null;
        }
        if (removed && metrics != null) {
            metrics.incrementConfigCacheInvalidated();
        }
    }

    public int size() {
        return cache.size();
    }

    private void evictIfNeeded(UUID incomingKey, Instant now) {
        if (cache.size() < maxEntries || cache.containsKey(incomingKey)) {
            return;
        }
        // First prune expired entries
        Iterator<Map.Entry<UUID, CachedTarget>> it = cache.entrySet().iterator();
        while (it.hasNext()) {
            Map.Entry<UUID, CachedTarget> entry = it.next();
            if (!now.isBefore(entry.getValue().expiresAt())) {
                it.remove();
            }
        }
        // If still at capacity, evict oldest entries (lowest loadSeq) until space is available
        while (cache.size() >= maxEntries) {
            UUID oldestKey = null;
            long oldestSeq = Long.MAX_VALUE;
            for (Map.Entry<UUID, CachedTarget> entry : cache.entrySet()) {
                if (entry.getValue().loadSeq() < oldestSeq) {
                    oldestSeq = entry.getValue().loadSeq();
                    oldestKey = entry.getKey();
                }
            }
            if (oldestKey == null) {
                break;
            }
            cache.remove(oldestKey);
        }
    }

    private static boolean isNewerInstant(Instant candidate, Instant baseline) {
        return candidate != null && (baseline == null || candidate.isAfter(baseline));
    }
}
