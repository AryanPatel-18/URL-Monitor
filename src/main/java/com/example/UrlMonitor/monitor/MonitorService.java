package com.example.UrlMonitor.monitor;

import com.example.UrlMonitor.messaging.KafkaTopics;
import com.example.UrlMonitor.messaging.MonitorConfigEvent;
import com.example.UrlMonitor.messaging.MonitorConfigEventType;
import com.example.UrlMonitor.outbox.OutboxEvent;
import com.example.UrlMonitor.outbox.OutboxEventRepository;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.net.InetAddress;
import java.net.URI;
import java.net.URISyntaxException;
import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.UUID;

@Service
@Profile("!test")
public class MonitorService {

    private final MonitorRepository monitorRepository;
    private final MonitorRequestRepository monitorRequestRepository;
    private final OutboxEventRepository outboxEventRepository;
    private final Clock clock;

    @Autowired
    public MonitorService(
            MonitorRepository monitorRepository,
            MonitorRequestRepository monitorRequestRepository,
            OutboxEventRepository outboxEventRepository) {
        this(monitorRepository, monitorRequestRepository, outboxEventRepository, Clock.systemUTC());
    }

    MonitorService(
            MonitorRepository monitorRepository,
            MonitorRequestRepository monitorRequestRepository,
            OutboxEventRepository outboxEventRepository,
            Clock clock) {
        this.monitorRepository = monitorRepository;
        this.monitorRequestRepository = monitorRequestRepository;
        this.outboxEventRepository = outboxEventRepository;
        this.clock = clock;
    }

    @Transactional
    public MonitorResponse createMonitor(UUID userId, CreateMonitorRequest request) {
        String name = validateName(request.name());
        String normalizedUrl = validateAndNormalizeUrl(request.url());
        boolean active = request.isActive() == null || request.isActive();

        Monitor monitor = new Monitor(userId, name, normalizedUrl, active);
        Monitor saved = monitorRepository.save(monitor);
        return MonitorResponse.from(saved);
    }

    @Transactional(readOnly = true)
    public List<MonitorResponse> listMonitors(UUID userId) {
        return monitorRepository.findAllByUserIdOrderByCreatedAtDesc(userId)
                .stream()
                .map(MonitorResponse::from)
                .toList();
    }

    @Transactional(readOnly = true)
    public MonitorResponse getMonitor(UUID userId, UUID monitorId) {
        Monitor monitor = requireOwnedMonitor(userId, monitorId, false);
        return MonitorResponse.from(monitor);
    }

    @Transactional
    public MonitorResponse updateMonitor(UUID userId, UUID monitorId, UpdateMonitorRequest request) {
        Monitor monitor = requireOwnedMonitor(userId, monitorId, true);
        boolean wasActive = monitor.isActive();

        if (request.name() != null) {
            monitor.setName(validateName(request.name()));
        }
        if (request.url() != null) {
            monitor.setUrl(validateAndNormalizeUrl(request.url()));
        }
        if (request.isActive() != null) {
            monitor.setActive(request.isActive());
        }

        Monitor saved = monitorRepository.save(monitor);

        if (wasActive != saved.isActive()) {
            propagateEffectiveActiveChange(saved);
        }

        return MonitorResponse.from(saved);
    }

    @Transactional
    public void deleteMonitor(UUID userId, UUID monitorId) {
        Monitor monitor = requireOwnedMonitor(userId, monitorId, true);
        List<MonitorRequest> children = monitorRequestRepository.findAllByMonitorIdOrderByCreatedAtAsc(monitorId);
        if (!children.isEmpty()) {
            Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
            List<OutboxEvent> deletionEvents = new ArrayList<>(children.size());
            for (MonitorRequest child : children) {
                long nextVersion = child.getVersion() + 1L;
                MonitorConfigEvent event = new MonitorConfigEvent(
                        UUID.randomUUID(),
                        MonitorConfigEventType.REQUEST_DELETED,
                        child.getId(),
                        monitor.getId(),
                        nextVersion,
                        now,
                        child.getIntervalSeconds(),
                        child.getTimeoutMs(),
                        child.getScheduleAnchorAt(),
                        false
                );
                deletionEvents.add(OutboxEvent.forMonitorConfig(KafkaTopics.MONITOR_CONFIG_EVENTS, event, now));
            }
            outboxEventRepository.saveAll(deletionEvents);
            outboxEventRepository.flush();
        }
        monitorRepository.delete(monitor);
    }

    private void propagateEffectiveActiveChange(Monitor monitor) {
        List<MonitorRequest> children = monitorRequestRepository.findAllByMonitorIdOrderByCreatedAtAsc(monitor.getId());
        if (children.isEmpty()) {
            return;
        }
        Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
        MonitorConfigEventType eventType = monitor.isActive()
                ? MonitorConfigEventType.REQUEST_ACTIVATED
                : MonitorConfigEventType.REQUEST_PAUSED;

        List<MonitorRequest> updatedChildren = new ArrayList<>();
        List<OutboxEvent> outboxEvents = new ArrayList<>();
        for (MonitorRequest child : children) {
            // Only children whose own preference is active experience an effectiveActive flip.
            // Never modify child.active or child.scheduleAnchorAt on parent updates (S-2).
            if (!child.isActive()) {
                continue;
            }
            long nextVersion = child.incrementVersion();
            updatedChildren.add(child);
            MonitorConfigEvent event = new MonitorConfigEvent(
                    UUID.randomUUID(),
                    eventType,
                    child.getId(),
                    monitor.getId(),
                    nextVersion,
                    now,
                    child.getIntervalSeconds(),
                    child.getTimeoutMs(),
                    child.getScheduleAnchorAt(),
                    monitor.isActive()
            );
            outboxEvents.add(OutboxEvent.forMonitorConfig(KafkaTopics.MONITOR_CONFIG_EVENTS, event, now));
        }

        if (!updatedChildren.isEmpty()) {
            monitorRequestRepository.saveAll(updatedChildren);
            outboxEventRepository.saveAll(outboxEvents);
        }
    }

    private Monitor requireOwnedMonitor(UUID userId, UUID monitorId, boolean forUpdate) {
        Monitor monitor = (forUpdate
                ? monitorRepository.findByIdForUpdate(monitorId)
                : monitorRepository.findById(monitorId))
                .orElseThrow(() -> new MonitorNotFoundException("Monitor not found: " + monitorId));
        if (!monitor.getUserId().equals(userId)) {
            throw new MonitorAccessDeniedException("You do not have access to monitor: " + monitorId);
        }
        return monitor;
    }

    static String validateName(String rawName) {
        if (rawName == null || rawName.isBlank()) {
            throw new MonitorValidationException("Monitor name must not be blank");
        }
        String trimmed = rawName.trim();
        if (trimmed.length() > 255) {
            throw new MonitorValidationException("Monitor name must not exceed 255 characters");
        }
        return trimmed;
    }

    static String validateAndNormalizeUrl(String rawUrl) {
        if (rawUrl == null || rawUrl.isBlank()) {
            throw new MonitorValidationException("Monitor URL must not be blank");
        }
        String trimmed = rawUrl.trim();
        if (trimmed.length() > 2048) {
            throw new MonitorValidationException("Monitor URL must not exceed 2048 characters");
        }
        try {
            URI uri = new URI(trimmed);
            String scheme = uri.getScheme();
            if (scheme == null) {
                throw new MonitorValidationException("Monitor URL must include http or https scheme");
            }
            String lowerScheme = scheme.toLowerCase(Locale.ROOT);
            if (!"http".equals(lowerScheme) && !"https".equals(lowerScheme)) {
                throw new MonitorValidationException("Monitor URL scheme must be http or https");
            }
            if (uri.getRawUserInfo() != null || uri.getRawFragment() != null) {
                throw new MonitorValidationException("Monitor URL must not include credentials or fragments");
            }
            String host = uri.getHost();
            if (host == null || host.isBlank()) {
                throw new MonitorValidationException("Monitor URL must include a valid host");
            }
            validateHostAllowed(host);
            return trimmed;
        } catch (URISyntaxException ex) {
            throw new MonitorValidationException("Monitor URL is not a valid URI");
        }
    }

    private static void validateHostAllowed(String host) {
        String normalizedHost = host.toLowerCase(Locale.ROOT);
        while (normalizedHost.endsWith(".")) {
            normalizedHost = normalizedHost.substring(0, normalizedHost.length() - 1);
        }
        if (normalizedHost.isEmpty()
                || "localhost".equals(normalizedHost)
                || normalizedHost.endsWith(".localhost")
                || normalizedHost.endsWith(".internal")) {
            throw new MonitorValidationException("Monitor URL host is not allowed: " + host);
        }

        String ipCandidate = normalizedHost;
        if (ipCandidate.startsWith("[") && ipCandidate.endsWith("]")) {
            ipCandidate = ipCandidate.substring(1, ipCandidate.length() - 1);
        }
        if (ipCandidate.indexOf('%') >= 0) {
            throw new MonitorValidationException("Monitor URL host must not include an IPv6 zone identifier");
        }

        InetAddress literal = parseIpLiteralOrNull(ipCandidate);
        if (literal != null && isRestrictedIpAddress(literal)) {
            throw new MonitorValidationException("Monitor URL must not target loopback, private, link-local, or multicast IP addresses");
        }
    }

    private static InetAddress parseIpLiteralOrNull(String candidate) {
        try {
            return InetAddress.ofLiteral(candidate);
        } catch (IllegalArgumentException ex) {
            return null;
        }
    }

    private static boolean isRestrictedIpAddress(InetAddress address) {
        if (address.isAnyLocalAddress()
                || address.isLoopbackAddress()
                || address.isSiteLocalAddress()
                || address.isLinkLocalAddress()
                || address.isMulticastAddress()) {
            return true;
        }
        byte[] bytes = address.getAddress();
        if (bytes.length == 4) {
            int first = bytes[0] & 0xFF;
            int second = bytes[1] & 0xFF;
            // 0.0.0.0/8 ("this network") and 169.254.0.0/16 (link-local / cloud metadata)
            if (first == 0 || (first == 169 && second == 254)) {
                return true;
            }
        }
        // IPv6 Unique Local Address (fc00::/7)
        return bytes.length == 16 && (bytes[0] & 0xFE) == 0xFC;
    }
}
