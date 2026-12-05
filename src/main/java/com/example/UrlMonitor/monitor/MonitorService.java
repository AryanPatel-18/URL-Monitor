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
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

@Service
@Profile("!test")
public class MonitorService {

    private final MonitorRepository monitorRepository;
    private final MonitorRequestRepository monitorRequestRepository;
    private final OutboxEventRepository outboxEventRepository;
    private final RequestConfigEncryptor requestConfigEncryptor;
    private final MonitorProperties monitorProperties;
    private final Clock clock;

    @Autowired
    public MonitorService(
            MonitorRepository monitorRepository,
            MonitorRequestRepository monitorRequestRepository,
            OutboxEventRepository outboxEventRepository,
            RequestConfigEncryptor requestConfigEncryptor,
            MonitorProperties monitorProperties) {
        this(
                monitorRepository,
                monitorRequestRepository,
                outboxEventRepository,
                requestConfigEncryptor,
                monitorProperties,
                Clock.systemUTC()
        );
    }

    public MonitorService(
            MonitorRepository monitorRepository,
            MonitorRequestRepository monitorRequestRepository,
            OutboxEventRepository outboxEventRepository) {
        this(
                monitorRepository,
                monitorRequestRepository,
                outboxEventRepository,
                new AesGcmRequestConfigEncryptor(1, ""),
                new MonitorProperties(),
                Clock.systemUTC()
        );
    }

    MonitorService(
            MonitorRepository monitorRepository,
            MonitorRequestRepository monitorRequestRepository,
            OutboxEventRepository outboxEventRepository,
            Clock clock) {
        this(
                monitorRepository,
                monitorRequestRepository,
                outboxEventRepository,
                new AesGcmRequestConfigEncryptor(1, ""),
                new MonitorProperties(),
                clock
        );
    }

    MonitorService(
            MonitorRepository monitorRepository,
            MonitorRequestRepository monitorRequestRepository,
            OutboxEventRepository outboxEventRepository,
            RequestConfigEncryptor requestConfigEncryptor,
            MonitorProperties monitorProperties,
            Clock clock) {
        this.monitorRepository = Objects.requireNonNull(monitorRepository, "monitorRepository must not be null");
        this.monitorRequestRepository = Objects.requireNonNull(
                monitorRequestRepository, "monitorRequestRepository must not be null");
        this.outboxEventRepository = Objects.requireNonNull(
                outboxEventRepository, "outboxEventRepository must not be null");
        this.requestConfigEncryptor = Objects.requireNonNull(
                requestConfigEncryptor, "requestConfigEncryptor must not be null");
        this.monitorProperties = Objects.requireNonNull(
                monitorProperties, "monitorProperties must not be null");
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
    }

    @Transactional
    public MonitorResponse createMonitor(UUID userId, CreateMonitorRequest request) {
        String name = validateName(request.name());
        String normalizedUrl = validateAndNormalizeUrl(request.url());
        boolean active = request.isActive() == null || request.isActive();

        List<CreateMonitorRequestDto> inlineEndpoints = request.endpoints();
        if (inlineEndpoints != null && !inlineEndpoints.isEmpty()) {
            int maxRequests = monitorProperties.getMaxRequestsPerMonitor();
            if (inlineEndpoints.size() > maxRequests) {
                throw new RequestLimitExceededException(
                        "Monitor cannot exceed the maximum of " + maxRequests + " requests");
            }
            validateNoDuplicateEndpoints(inlineEndpoints);
        }

        Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
        Monitor monitor = new Monitor(userId, name, normalizedUrl, active);
        if (request.defaultIntervalSeconds() != null) {
            monitor.setDefaultIntervalSeconds(
                    MonitorRequestService.validateInterval(request.defaultIntervalSeconds()));
        }
        if (request.defaultTimeoutMs() != null) {
            monitor.setDefaultTimeoutMs(
                    MonitorRequestService.validatePositive("defaultTimeoutMs", request.defaultTimeoutMs()));
        }
        if (request.defaultRequestConfig() != null) {
            monitor.setDefaultRequestConfig(
                    requestConfigEncryptor.encryptForMonitorDefaults(request.defaultRequestConfig(), null));
        }
        boolean syncScheduleAnchor = Boolean.TRUE.equals(request.syncScheduleAnchor());
        monitor.setSyncScheduleAnchor(syncScheduleAnchor);
        if (syncScheduleAnchor) {
            monitor.setSharedAnchorAt(now);
        }

        Monitor saved = monitorRepository.saveAndFlush(monitor);

        List<MonitorRequestResponse> endpointResponses = List.of();
        if (inlineEndpoints != null && !inlineEndpoints.isEmpty()) {
            List<MonitorRequest> toCreate = new ArrayList<>(inlineEndpoints.size());
            for (CreateMonitorRequestDto dto : inlineEndpoints) {
                toCreate.add(MonitorRequestService.buildNewMonitorRequest(
                        saved, dto, now, requestConfigEncryptor));
            }
            List<MonitorRequest> savedChildren = monitorRequestRepository.saveAllAndFlush(toCreate);
            List<OutboxEvent> outboxEvents = new ArrayList<>(savedChildren.size());
            List<MonitorRequestResponse> responses = new ArrayList<>(savedChildren.size());
            for (MonitorRequest child : savedChildren) {
                boolean effectiveActive = saved.isActive() && child.isActive();
                MonitorConfigEvent event = MonitorRequestService.buildConfigEvent(
                        MonitorConfigEventType.REQUEST_CREATED,
                        child,
                        saved.getId(),
                        child.getVersion(),
                        now,
                        effectiveActive
                );
                outboxEvents.add(OutboxEvent.forMonitorConfig(KafkaTopics.MONITOR_CONFIG_EVENTS, event, now));
                responses.add(MonitorRequestService.toResponse(saved, child, requestConfigEncryptor));
            }
            outboxEventRepository.saveAll(outboxEvents);
            endpointResponses = List.copyOf(responses);
        }

        RequestConfigView redactedDefaults = requestConfigEncryptor.redactForApi(saved.getDefaultRequestConfig());
        return MonitorResponse.from(saved, endpointResponses, redactedDefaults);
    }

    @Transactional(readOnly = true)
    public List<MonitorResponse> listMonitors(UUID userId) {
        List<Monitor> monitors = monitorRepository.findAllByUserIdOrderByCreatedAtDesc(userId);
        if (monitors == null || monitors.isEmpty()) {
            return List.of();
        }
        List<UUID> monitorIds = monitors.stream().map(Monitor::getId).toList();
        List<MonitorRequest> allChildren = monitorRequestRepository.findAllByMonitorIdInOrderByCreatedAtAsc(monitorIds);
        Map<UUID, List<MonitorRequest>> childrenByMonitorId = new HashMap<>();
        if (allChildren != null) {
            for (MonitorRequest child : allChildren) {
                childrenByMonitorId
                        .computeIfAbsent(child.getMonitorId(), ignored -> new ArrayList<>())
                        .add(child);
            }
        }

        List<MonitorResponse> responses = new ArrayList<>(monitors.size());
        for (Monitor monitor : monitors) {
            List<MonitorRequest> children = childrenByMonitorId.getOrDefault(monitor.getId(), List.of());
            List<MonitorRequestResponse> endpointResponses = children.stream()
                    .map(child -> MonitorRequestService.toResponse(monitor, child, requestConfigEncryptor))
                    .toList();
            RequestConfigView redactedDefaults = requestConfigEncryptor.redactForApi(monitor.getDefaultRequestConfig());
            responses.add(MonitorResponse.from(monitor, endpointResponses, redactedDefaults));
        }
        return responses;
    }

    @Transactional(readOnly = true)
    public MonitorResponse getMonitor(UUID userId, UUID monitorId) {
        Monitor monitor = requireOwnedMonitor(userId, monitorId, false);
        List<MonitorRequest> children = monitorRequestRepository.findAllByMonitorIdOrderByCreatedAtAsc(monitorId);
        List<MonitorRequestResponse> endpointResponses = children == null
                ? List.of()
                : children.stream()
                .map(child -> MonitorRequestService.toResponse(monitor, child, requestConfigEncryptor))
                .toList();
        RequestConfigView redactedDefaults = requestConfigEncryptor.redactForApi(monitor.getDefaultRequestConfig());
        return MonitorResponse.from(monitor, endpointResponses, redactedDefaults);
    }

    @Transactional
    public MonitorResponse updateMonitor(UUID userId, UUID monitorId, UpdateMonitorRequest request) {
        Monitor monitor = requireOwnedMonitor(userId, monitorId, true);
        Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);

        boolean wasMonitorActive = monitor.isActive();
        boolean wasSyncScheduleAnchor = monitor.isSyncScheduleAnchor();
        RequestConfig oldDefaultRequestConfig = monitor.getDefaultRequestConfig();

        if (request.name() != null) {
            monitor.setName(validateName(request.name()));
        }
        if (request.url() != null) {
            monitor.setUrl(validateAndNormalizeUrl(request.url()));
        }
        if (request.isActive() != null) {
            monitor.setActive(request.isActive());
        }

        if (Boolean.TRUE.equals(request.clearDefaultIntervalSeconds())) {
            if (request.defaultIntervalSeconds() != null) {
                throw new MonitorValidationException(
                        "Cannot specify both defaultIntervalSeconds and clearDefaultIntervalSeconds=true");
            }
            monitor.setDefaultIntervalSeconds(null);
        } else if (request.defaultIntervalSeconds() != null) {
            monitor.setDefaultIntervalSeconds(
                    MonitorRequestService.validateInterval(request.defaultIntervalSeconds()));
        }

        if (Boolean.TRUE.equals(request.clearDefaultTimeoutMs())) {
            if (request.defaultTimeoutMs() != null) {
                throw new MonitorValidationException(
                        "Cannot specify both defaultTimeoutMs and clearDefaultTimeoutMs=true");
            }
            monitor.setDefaultTimeoutMs(null);
        } else if (request.defaultTimeoutMs() != null) {
            monitor.setDefaultTimeoutMs(
                    MonitorRequestService.validatePositive("defaultTimeoutMs", request.defaultTimeoutMs()));
        }

        if (request.defaultRequestConfig() != null) {
            monitor.setDefaultRequestConfig(
                    requestConfigEncryptor.encryptForMonitorDefaults(
                            request.defaultRequestConfig(), oldDefaultRequestConfig));
        }

        if (request.syncScheduleAnchor() != null) {
            monitor.setSyncScheduleAnchor(request.syncScheduleAnchor());
        }
        boolean syncActivated = !wasSyncScheduleAnchor && monitor.isSyncScheduleAnchor();
        if (syncActivated || (monitor.isSyncScheduleAnchor() && monitor.getSharedAnchorAt() == null)) {
            monitor.setSharedAnchorAt(now);
        } else if (Boolean.FALSE.equals(request.syncScheduleAnchor())) {
            monitor.setSharedAnchorAt(null);
        }

        List<MonitorRequest> loadedChildren = monitorRequestRepository.findAllByMonitorIdOrderByCreatedAtAsc(monitorId);
        List<MonitorRequest> existingChildren = loadedChildren == null ? List.of() : loadedChildren;
        Map<UUID, MonitorRequest> existingById = new LinkedHashMap<>(existingChildren.size());
        for (MonitorRequest child : existingChildren) {
            existingById.put(child.getId(), child);
        }

        Map<UUID, UpsertMonitorEndpointDto> updatesById = new LinkedHashMap<>();
        List<UpsertMonitorEndpointDto> newItems = new ArrayList<>();
        if (request.endpoints() != null) {
            Set<UUID> seenIds = new HashSet<>();
            for (UpsertMonitorEndpointDto item : request.endpoints()) {
                if (item == null) {
                    throw new MonitorValidationException("Endpoint item must not be null");
                }
                if (item.id() != null) {
                    if (!seenIds.add(item.id())) {
                        throw new MonitorValidationException(
                                "Duplicate endpoint id in update payload: " + item.id());
                    }
                    if (!existingById.containsKey(item.id())) {
                        throw new MonitorNotFoundException(
                                "Monitor request not found: " + item.id() + " under monitor " + monitorId);
                    }
                    updatesById.put(item.id(), item);
                } else {
                    newItems.add(item);
                }
            }

            int maxRequests = monitorProperties.getMaxRequestsPerMonitor();
            if (existingChildren.size() + newItems.size() > maxRequests) {
                throw new RequestLimitExceededException(
                        "Monitor " + monitorId + " cannot exceed the maximum of " + maxRequests + " requests");
            }
        }

        Monitor saved = monitorRepository.save(monitor);

        boolean defaultIntervalCleared = Boolean.TRUE.equals(request.clearDefaultIntervalSeconds());
        boolean defaultTimeoutCleared = Boolean.TRUE.equals(request.clearDefaultTimeoutMs());
        boolean defaultRequestConfigUpdated = request.defaultRequestConfig() != null;

        List<MonitorRequest> updatedChildren = new ArrayList<>();
        List<OutboxEvent> outboxEvents = new ArrayList<>();

        for (MonitorRequest child : existingChildren) {
            boolean wasChildActive = child.isActive();
            boolean wasEffectiveActive = wasMonitorActive && wasChildActive;
            int oldInterval = child.getIntervalSeconds();
            int oldTimeout = child.getTimeoutMs();
            Instant oldAnchor = child.getScheduleAnchorAt();

            UpsertMonitorEndpointDto explicitDto = updatesById.get(child.getId());
            boolean explicitlyUpdated = explicitDto != null;
            if (explicitDto != null) {
                MonitorRequestService.applyChildUpdate(
                        saved, child, toUpdateDto(explicitDto), now, requestConfigEncryptor);
            }

            if (child.isInheritsDefaultInterval()) {
                if (defaultIntervalCleared) {
                    child.setIntervalSeconds(MonitorRequestService.DEFAULT_INTERVAL_SECONDS);
                } else if (request.defaultIntervalSeconds() != null && saved.getDefaultIntervalSeconds() != null) {
                    child.setIntervalSeconds(saved.getDefaultIntervalSeconds());
                }
            }
            if (child.isInheritsDefaultTimeout()) {
                if (defaultTimeoutCleared) {
                    child.setTimeoutMs(MonitorRequestService.DEFAULT_TIMEOUT_MS);
                } else if (request.defaultTimeoutMs() != null && saved.getDefaultTimeoutMs() != null) {
                    child.setTimeoutMs(saved.getDefaultTimeoutMs());
                }
            }

            if (syncActivated) {
                child.setScheduleAnchorAt(saved.getSharedAnchorAt());
            } else if (child.getIntervalSeconds() != oldInterval || (!wasChildActive && child.isActive())) {
                Instant anchor = (saved.isSyncScheduleAnchor() && saved.getSharedAnchorAt() != null)
                        ? saved.getSharedAnchorAt()
                        : now;
                child.setScheduleAnchorAt(anchor);
            }

            if (child.isInheritsMonitorDefaults()) {
                RequestConfigMerger.merge(saved.getDefaultRequestConfig(), child.getRequestConfig(), true);
            }

            boolean newEffectiveActive = saved.isActive() && child.isActive();
            boolean effectiveActiveChanged = wasEffectiveActive != newEffectiveActive;
            boolean intervalChanged = child.getIntervalSeconds() != oldInterval;
            boolean timeoutChanged = child.getTimeoutMs() != oldTimeout;
            boolean anchorChanged = !Objects.equals(child.getScheduleAnchorAt(), oldAnchor);
            boolean defaultsConfigPropagated = defaultRequestConfigUpdated && child.isInheritsMonitorDefaults();

            if (explicitlyUpdated
                    || effectiveActiveChanged
                    || intervalChanged
                    || timeoutChanged
                    || anchorChanged
                    || defaultsConfigPropagated) {
                long nextVersion = child.incrementVersion();
                updatedChildren.add(child);
                MonitorConfigEventType eventType = MonitorRequestService.resolveUpdateEventType(
                        wasEffectiveActive, newEffectiveActive);
                MonitorConfigEvent event = MonitorRequestService.buildConfigEvent(
                        eventType,
                        child,
                        saved.getId(),
                        nextVersion,
                        now,
                        newEffectiveActive
                );
                outboxEvents.add(OutboxEvent.forMonitorConfig(KafkaTopics.MONITOR_CONFIG_EVENTS, event, now));
            }
        }

        List<MonitorRequest> createdChildren = List.of();
        if (!newItems.isEmpty()) {
            Set<MonitorRequestService.EndpointKey> occupiedKeys = new HashSet<>();
            for (MonitorRequest child : existingChildren) {
                occupiedKeys.add(MonitorRequestService.EndpointKey.of(
                        child.getPath(), child.getRequestMethod()));
            }
            List<MonitorRequest> toCreate = new ArrayList<>(newItems.size());
            for (UpsertMonitorEndpointDto item : newItems) {
                String normalizedPath = MonitorRequestService.normalizeAndValidatePath(item.path());
                String normalizedMethod = MonitorRequestService.normalizeAndValidateMethod(item.requestMethod());
                MonitorRequestService.EndpointKey key =
                        new MonitorRequestService.EndpointKey(normalizedPath, normalizedMethod);
                if (!occupiedKeys.add(key)) {
                    throw new MonitorValidationException(
                            "Duplicate endpoint (path=" + normalizedPath + ", method=" + normalizedMethod
                                    + ") in monitor " + monitorId);
                }
                toCreate.add(MonitorRequestService.buildNewMonitorRequest(
                        saved, toCreateDto(item), now, requestConfigEncryptor));
            }
            createdChildren = monitorRequestRepository.saveAllAndFlush(toCreate);
            for (MonitorRequest created : createdChildren) {
                boolean effectiveActive = saved.isActive() && created.isActive();
                MonitorConfigEvent event = MonitorRequestService.buildConfigEvent(
                        MonitorConfigEventType.REQUEST_CREATED,
                        created,
                        saved.getId(),
                        created.getVersion(),
                        now,
                        effectiveActive
                );
                outboxEvents.add(OutboxEvent.forMonitorConfig(KafkaTopics.MONITOR_CONFIG_EVENTS, event, now));
            }
        }

        if (!updatedChildren.isEmpty()) {
            monitorRequestRepository.saveAll(updatedChildren);
        }
        if (!outboxEvents.isEmpty()) {
            outboxEventRepository.saveAll(outboxEvents);
        }

        List<MonitorRequestResponse> allEndpointResponses =
                new ArrayList<>(existingChildren.size() + createdChildren.size());
        for (MonitorRequest child : existingChildren) {
            allEndpointResponses.add(MonitorRequestService.toResponse(saved, child, requestConfigEncryptor));
        }
        for (MonitorRequest created : createdChildren) {
            allEndpointResponses.add(MonitorRequestService.toResponse(saved, created, requestConfigEncryptor));
        }

        RequestConfigView redactedDefaults = requestConfigEncryptor.redactForApi(saved.getDefaultRequestConfig());
        return MonitorResponse.from(saved, List.copyOf(allEndpointResponses), redactedDefaults);
    }

    @Transactional
    public void deleteMonitor(UUID userId, UUID monitorId) {
        Monitor monitor = requireOwnedMonitor(userId, monitorId, true);
        List<MonitorRequest> children = monitorRequestRepository.findAllByMonitorIdOrderByCreatedAtAsc(monitorId);
        if (children != null && !children.isEmpty()) {
            Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
            List<OutboxEvent> deletionEvents = new ArrayList<>(children.size());
            for (MonitorRequest child : children) {
                long nextVersion = child.getVersion() + 1L;
                MonitorConfigEvent event = MonitorRequestService.buildConfigEvent(
                        MonitorConfigEventType.REQUEST_DELETED,
                        child,
                        monitor.getId(),
                        nextVersion,
                        now,
                        false
                );
                deletionEvents.add(OutboxEvent.forMonitorConfig(KafkaTopics.MONITOR_CONFIG_EVENTS, event, now));
            }
            outboxEventRepository.saveAll(deletionEvents);
            outboxEventRepository.flush();
        }
        monitorRepository.delete(monitor);
    }

    private static void validateNoDuplicateEndpoints(List<CreateMonitorRequestDto> endpoints) {
        Set<MonitorRequestService.EndpointKey> seenKeys = new HashSet<>();
        for (CreateMonitorRequestDto endpoint : endpoints) {
            if (endpoint == null) {
                throw new MonitorValidationException("Endpoint item must not be null");
            }
            String normalizedPath = MonitorRequestService.normalizeAndValidatePath(endpoint.path());
            String normalizedMethod = MonitorRequestService.normalizeAndValidateMethod(endpoint.requestMethod());
            MonitorRequestService.EndpointKey key =
                    new MonitorRequestService.EndpointKey(normalizedPath, normalizedMethod);
            if (!seenKeys.add(key)) {
                throw new MonitorValidationException(
                        "Duplicate endpoint (path=" + normalizedPath + ", method=" + normalizedMethod + ")");
            }
        }
    }

    private static UpdateMonitorRequestDto toUpdateDto(UpsertMonitorEndpointDto dto) {
        return new UpdateMonitorRequestDto(
                dto.name(),
                dto.path(),
                dto.requestMethod(),
                dto.intervalSeconds(),
                dto.timeoutMs(),
                dto.expectedStatusCode(),
                dto.expectedResponseTimeMs(),
                dto.failureThreshold(),
                dto.recoveryThreshold(),
                dto.requestConfig(),
                dto.isActive(),
                dto.inheritsMonitorDefaults()
        );
    }

    private static CreateMonitorRequestDto toCreateDto(UpsertMonitorEndpointDto dto) {
        return new CreateMonitorRequestDto(
                dto.name(),
                dto.path(),
                dto.requestMethod(),
                dto.intervalSeconds(),
                dto.timeoutMs(),
                dto.expectedStatusCode(),
                dto.expectedResponseTimeMs(),
                dto.failureThreshold(),
                dto.recoveryThreshold(),
                dto.requestConfig(),
                dto.isActive(),
                dto.inheritsMonitorDefaults()
        );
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
