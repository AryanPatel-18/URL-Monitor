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

import java.net.URI;
import java.net.URISyntaxException;
import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

@Service
@Profile("!test")
public class MonitorRequestService {

    public static final int DEFAULT_INTERVAL_SECONDS = 60;
    public static final int DEFAULT_TIMEOUT_MS = 5000;

    private static final Set<String> SUPPORTED_METHODS = Set.of(
            "GET", "HEAD", "POST", "PUT", "DELETE", "PATCH", "OPTIONS"
    );

    private static final Set<String> NON_IDEMPOTENT_METHODS = Set.of(
            "POST", "PUT", "DELETE", "PATCH"
    );

    private final MonitorRepository monitorRepository;
    private final MonitorRequestRepository monitorRequestRepository;
    private final OutboxEventRepository outboxEventRepository;
    private final RequestConfigEncryptor requestConfigEncryptor;
    private final MonitorProperties monitorProperties;
    private final Clock clock;

    @Autowired
    public MonitorRequestService(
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

    public MonitorRequestService(
            MonitorRepository monitorRepository,
            MonitorRequestRepository monitorRequestRepository,
            OutboxEventRepository outboxEventRepository,
            RequestConfigEncryptor requestConfigEncryptor) {
        this(
                monitorRepository,
                monitorRequestRepository,
                outboxEventRepository,
                requestConfigEncryptor,
                new MonitorProperties(),
                Clock.systemUTC()
        );
    }

    MonitorRequestService(
            MonitorRepository monitorRepository,
            MonitorRequestRepository monitorRequestRepository,
            OutboxEventRepository outboxEventRepository,
            RequestConfigEncryptor requestConfigEncryptor,
            Clock clock) {
        this(
                monitorRepository,
                monitorRequestRepository,
                outboxEventRepository,
                requestConfigEncryptor,
                new MonitorProperties(),
                clock
        );
    }

    MonitorRequestService(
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
    public MonitorRequestResponse createRequest(UUID userId, UUID monitorId, CreateMonitorRequestDto dto) {
        Monitor monitor = requireOwnedMonitor(userId, monitorId, true);

        int maxRequests = monitorProperties.getMaxRequestsPerMonitor();
        long existingCount = monitorRequestRepository.countByMonitorId(monitorId);
        if (existingCount >= maxRequests) {
            throw new RequestLimitExceededException(
                    "Monitor " + monitorId + " already has the maximum of " + maxRequests + " requests");
        }

        Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
        MonitorRequest entity = buildNewMonitorRequest(monitor, dto, now, requestConfigEncryptor);
        MonitorRequest saved = monitorRequestRepository.saveAndFlush(entity);

        boolean effectiveActive = monitor.isActive() && saved.isActive();
        MonitorConfigEvent event = buildConfigEvent(
                MonitorConfigEventType.REQUEST_CREATED,
                saved,
                monitorId,
                saved.getVersion(),
                now,
                effectiveActive
        );
        outboxEventRepository.save(OutboxEvent.forMonitorConfig(KafkaTopics.MONITOR_CONFIG_EVENTS, event, now));

        return toResponse(monitor, saved, requestConfigEncryptor);
    }

    @Transactional
    public List<MonitorRequestResponse> createRequestsBatch(
            UUID userId,
            UUID monitorId,
            BatchCreateMonitorRequestsDto batchDto) {
        if (batchDto == null || batchDto.endpoints() == null || batchDto.endpoints().isEmpty()) {
            throw new MonitorValidationException("endpoints must not be empty");
        }
        Monitor monitor = requireOwnedMonitor(userId, monitorId, true);

        List<MonitorRequest> existingChildren = monitorRequestRepository.findAllByMonitorIdOrderByCreatedAtAsc(monitorId);
        int maxRequests = monitorProperties.getMaxRequestsPerMonitor();
        if (existingChildren.size() + batchDto.endpoints().size() > maxRequests) {
            throw new RequestLimitExceededException(
                    "Monitor " + monitorId + " cannot exceed the maximum of " + maxRequests + " requests");
        }

        Set<EndpointKey> occupiedKeys = new HashSet<>();
        for (MonitorRequest existing : existingChildren) {
            occupiedKeys.add(EndpointKey.of(existing.getPath(), existing.getRequestMethod()));
        }

        Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
        List<MonitorRequest> toCreate = new ArrayList<>(batchDto.endpoints().size());
        for (CreateMonitorRequestDto item : batchDto.endpoints()) {
            if (item == null) {
                throw new MonitorValidationException("Endpoint item must not be null");
            }
            String normalizedPath = normalizeAndValidatePath(item.path());
            String normalizedMethod = normalizeAndValidateMethod(item.requestMethod());
            EndpointKey key = new EndpointKey(normalizedPath, normalizedMethod);
            if (!occupiedKeys.add(key)) {
                throw new MonitorValidationException(
                        "Duplicate endpoint (path=" + normalizedPath + ", method=" + normalizedMethod
                                + ") in monitor " + monitorId);
            }
            toCreate.add(buildNewMonitorRequest(monitor, item, now, requestConfigEncryptor));
        }

        List<MonitorRequest> savedChildren = monitorRequestRepository.saveAllAndFlush(toCreate);
        List<OutboxEvent> outboxEvents = new ArrayList<>(savedChildren.size());
        List<MonitorRequestResponse> responses = new ArrayList<>(savedChildren.size());
        for (MonitorRequest saved : savedChildren) {
            boolean effectiveActive = monitor.isActive() && saved.isActive();
            MonitorConfigEvent event = buildConfigEvent(
                    MonitorConfigEventType.REQUEST_CREATED,
                    saved,
                    monitorId,
                    saved.getVersion(),
                    now,
                    effectiveActive
            );
            outboxEvents.add(OutboxEvent.forMonitorConfig(KafkaTopics.MONITOR_CONFIG_EVENTS, event, now));
            responses.add(toResponse(monitor, saved, requestConfigEncryptor));
        }
        outboxEventRepository.saveAll(outboxEvents);
        return responses;
    }

    @Transactional(readOnly = true)
    public List<MonitorRequestResponse> listRequests(UUID userId, UUID monitorId) {
        Monitor monitor = requireOwnedMonitor(userId, monitorId, false);
        return monitorRequestRepository.findAllByMonitorIdOrderByCreatedAtAsc(monitorId)
                .stream()
                .map(req -> toResponse(monitor, req, requestConfigEncryptor))
                .toList();
    }

    @Transactional(readOnly = true)
    public MonitorRequestResponse getRequest(UUID userId, UUID monitorId, UUID requestId) {
        Monitor monitor = requireOwnedMonitor(userId, monitorId, false);
        MonitorRequest entity = requireRequest(monitorId, requestId);
        return toResponse(monitor, entity, requestConfigEncryptor);
    }

    @Transactional
    public MonitorRequestResponse updateRequest(
            UUID userId,
            UUID monitorId,
            UUID requestId,
            UpdateMonitorRequestDto dto) {
        Monitor monitor = requireOwnedMonitor(userId, monitorId, true);
        MonitorRequest entity = requireRequest(monitorId, requestId);

        Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
        boolean wasActive = entity.isActive();
        int oldInterval = entity.getIntervalSeconds();
        boolean wasEffectiveActive = monitor.isActive() && wasActive;

        applyChildUpdate(monitor, entity, dto, now, requestConfigEncryptor);

        // S-2 schedule anchor reset policy: reset ONLY on interval change or request false -> true reactivation.
        // When syncScheduleAnchor is enabled on the monitor, pin to sharedAnchorAt instead of drifting to now.
        boolean intervalChanged = entity.getIntervalSeconds() != oldInterval;
        boolean reactivated = !wasActive && entity.isActive();
        if (intervalChanged || reactivated) {
            Instant anchor = (monitor.isSyncScheduleAnchor() && monitor.getSharedAnchorAt() != null)
                    ? monitor.getSharedAnchorAt()
                    : now;
            entity.setScheduleAnchorAt(anchor);
        }

        long nextVersion = entity.incrementVersion();
        MonitorRequest saved = monitorRequestRepository.save(entity);

        boolean newEffectiveActive = monitor.isActive() && saved.isActive();
        MonitorConfigEventType eventType = resolveUpdateEventType(wasEffectiveActive, newEffectiveActive);
        MonitorConfigEvent event = buildConfigEvent(
                eventType,
                saved,
                monitorId,
                nextVersion,
                now,
                newEffectiveActive
        );
        outboxEventRepository.save(OutboxEvent.forMonitorConfig(KafkaTopics.MONITOR_CONFIG_EVENTS, event, now));

        return toResponse(monitor, saved, requestConfigEncryptor);
    }

    @Transactional
    public void deleteRequest(UUID userId, UUID monitorId, UUID requestId) {
        requireOwnedMonitor(userId, monitorId, true);
        MonitorRequest entity = requireRequest(monitorId, requestId);

        Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
        long nextVersion = entity.getVersion() + 1L;
        MonitorConfigEvent event = buildConfigEvent(
                MonitorConfigEventType.REQUEST_DELETED,
                entity,
                monitorId,
                nextVersion,
                now,
                false
        );
        outboxEventRepository.save(OutboxEvent.forMonitorConfig(KafkaTopics.MONITOR_CONFIG_EVENTS, event, now));
        monitorRequestRepository.delete(entity);
    }

    public static List<String> buildMethodWarnings(String method) {
        if (method != null && NON_IDEMPOTENT_METHODS.contains(method.toUpperCase(Locale.ROOT))) {
            return List.of("HTTP method " + method.toUpperCase(Locale.ROOT)
                    + " is non-idempotent; repeated monitoring executions may trigger side effects on the target service.");
        }
        return List.of();
    }

    static MonitorRequest buildNewMonitorRequest(
            Monitor monitor,
            CreateMonitorRequestDto dto,
            Instant now,
            RequestConfigEncryptor encryptor) {
        boolean inheritsDefaults = !Boolean.FALSE.equals(dto.inheritsMonitorDefaults());
        boolean inheritsInterval = (dto.intervalSeconds() == null) && inheritsDefaults;
        boolean inheritsTimeout = (dto.timeoutMs() == null) && inheritsDefaults;

        int resolvedInterval;
        if (dto.intervalSeconds() != null) {
            resolvedInterval = validateInterval(dto.intervalSeconds());
        } else if (inheritsInterval && monitor.getDefaultIntervalSeconds() != null) {
            resolvedInterval = validateInterval(monitor.getDefaultIntervalSeconds());
        } else {
            resolvedInterval = DEFAULT_INTERVAL_SECONDS;
        }

        int resolvedTimeout;
        if (dto.timeoutMs() != null) {
            resolvedTimeout = validatePositive("timeoutMs", dto.timeoutMs());
        } else if (inheritsTimeout && monitor.getDefaultTimeoutMs() != null) {
            resolvedTimeout = validatePositive("timeoutMs", monitor.getDefaultTimeoutMs());
        } else {
            resolvedTimeout = DEFAULT_TIMEOUT_MS;
        }

        MonitorRequest entity = new MonitorRequest();
        entity.setMonitorId(monitor.getId());
        entity.setName(validateRequestName(dto.name()));
        entity.setPath(normalizeAndValidatePath(dto.path()));
        entity.setRequestMethod(normalizeAndValidateMethod(dto.requestMethod()));
        entity.setIntervalSeconds(resolvedInterval);
        entity.setTimeoutMs(resolvedTimeout);
        entity.setExpectedStatusCode(validateStatusCode(dto.expectedStatusCode() == null ? 200 : dto.expectedStatusCode()));
        if (dto.expectedResponseTimeMs() != null) {
            entity.setExpectedResponseTimeMs(validatePositive("expectedResponseTimeMs", dto.expectedResponseTimeMs()));
        }
        entity.setFailureThreshold(validatePositive("failureThreshold", dto.failureThreshold() == null ? 3 : dto.failureThreshold()));
        entity.setRecoveryThreshold(validatePositive("recoveryThreshold", dto.recoveryThreshold() == null ? 2 : dto.recoveryThreshold()));
        if (dto.requestConfig() != null) {
            entity.setRequestConfig(encryptor.encryptForStorage(dto.requestConfig()));
        }
        entity.setInheritsMonitorDefaults(inheritsDefaults);
        entity.setInheritsDefaultInterval(inheritsInterval);
        entity.setInheritsDefaultTimeout(inheritsTimeout);
        entity.setVersion(1L);
        Instant anchor = (monitor.isSyncScheduleAnchor() && monitor.getSharedAnchorAt() != null)
                ? monitor.getSharedAnchorAt()
                : now;
        entity.setScheduleAnchorAt(anchor);
        entity.setActive(dto.isActive() == null || dto.isActive());

        if (inheritsDefaults) {
            RequestConfigMerger.merge(monitor.getDefaultRequestConfig(), entity.getRequestConfig(), true);
        }
        return entity;
    }

    static void applyChildUpdate(
            Monitor monitor,
            MonitorRequest entity,
            UpdateMonitorRequestDto dto,
            Instant now,
            RequestConfigEncryptor encryptor) {
        if (dto.name() != null) {
            entity.setName(validateRequestName(dto.name()));
        }
        if (dto.path() != null) {
            if (dto.path().isBlank()) {
                throw new MonitorValidationException("Request path must not be blank");
            }
            entity.setPath(normalizeAndValidatePath(dto.path()));
        }
        if (dto.requestMethod() != null) {
            if (dto.requestMethod().isBlank()) {
                throw new MonitorValidationException("Request method must not be blank");
            }
            entity.setRequestMethod(normalizeAndValidateMethod(dto.requestMethod()));
        }

        applyIntervalAndTimeoutUpdates(monitor, entity, dto);

        if (dto.expectedStatusCode() != null) {
            entity.setExpectedStatusCode(validateStatusCode(dto.expectedStatusCode()));
        }
        if (dto.expectedResponseTimeMs() != null) {
            entity.setExpectedResponseTimeMs(validatePositive("expectedResponseTimeMs", dto.expectedResponseTimeMs()));
        }
        if (dto.failureThreshold() != null) {
            entity.setFailureThreshold(validatePositive("failureThreshold", dto.failureThreshold()));
        }
        if (dto.recoveryThreshold() != null) {
            entity.setRecoveryThreshold(validatePositive("recoveryThreshold", dto.recoveryThreshold()));
        }
        if (dto.requestConfig() != null) {
            RequestConfig inheritedDefaults = entity.isInheritsMonitorDefaults()
                    ? monitor.getDefaultRequestConfig()
                    : null;
            entity.setRequestConfig(encryptor.encryptForUpdate(
                    dto.requestConfig(),
                    entity.getRequestConfig(),
                    inheritedDefaults));
        }
        if (entity.isInheritsMonitorDefaults()) {
            RequestConfigMerger.merge(monitor.getDefaultRequestConfig(), entity.getRequestConfig(), true);
        }
        if (dto.isActive() != null) {
            entity.setActive(dto.isActive());
        }
    }

    private static void applyIntervalAndTimeoutUpdates(
            Monitor monitor,
            MonitorRequest entity,
            UpdateMonitorRequestDto dto) {
        if (Boolean.FALSE.equals(dto.inheritsMonitorDefaults())) {
            if (dto.intervalSeconds() != null) {
                entity.setIntervalSeconds(validateInterval(dto.intervalSeconds()));
            }
            if (dto.timeoutMs() != null) {
                entity.setTimeoutMs(validatePositive("timeoutMs", dto.timeoutMs()));
            }
            entity.setInheritsMonitorDefaults(false);
            entity.setInheritsDefaultInterval(false);
            entity.setInheritsDefaultTimeout(false);
            return;
        }

        if (Boolean.TRUE.equals(dto.inheritsMonitorDefaults())) {
            entity.setInheritsMonitorDefaults(true);
            if (dto.intervalSeconds() != null) {
                entity.setIntervalSeconds(validateInterval(dto.intervalSeconds()));
                entity.setInheritsDefaultInterval(false);
            } else {
                int defaultInterval = monitor.getDefaultIntervalSeconds() != null
                        ? validateInterval(monitor.getDefaultIntervalSeconds())
                        : DEFAULT_INTERVAL_SECONDS;
                entity.setIntervalSeconds(defaultInterval);
                entity.setInheritsDefaultInterval(true);
            }
            if (dto.timeoutMs() != null) {
                entity.setTimeoutMs(validatePositive("timeoutMs", dto.timeoutMs()));
                entity.setInheritsDefaultTimeout(false);
            } else {
                int defaultTimeout = monitor.getDefaultTimeoutMs() != null
                        ? validatePositive("timeoutMs", monitor.getDefaultTimeoutMs())
                        : DEFAULT_TIMEOUT_MS;
                entity.setTimeoutMs(defaultTimeout);
                entity.setInheritsDefaultTimeout(true);
            }
            return;
        }

        if (dto.intervalSeconds() != null) {
            entity.setIntervalSeconds(validateInterval(dto.intervalSeconds()));
            entity.setInheritsDefaultInterval(false);
        }
        if (dto.timeoutMs() != null) {
            entity.setTimeoutMs(validatePositive("timeoutMs", dto.timeoutMs()));
            entity.setInheritsDefaultTimeout(false);
        }
    }

    static MonitorConfigEventType resolveUpdateEventType(boolean wasEffectiveActive, boolean newEffectiveActive) {
        if (wasEffectiveActive && !newEffectiveActive) {
            return MonitorConfigEventType.REQUEST_PAUSED;
        }
        if (!wasEffectiveActive && newEffectiveActive) {
            return MonitorConfigEventType.REQUEST_ACTIVATED;
        }
        return MonitorConfigEventType.REQUEST_UPDATED;
    }

    static MonitorConfigEvent buildConfigEvent(
            MonitorConfigEventType eventType,
            MonitorRequest entity,
            UUID monitorId,
            long version,
            Instant occurredAt,
            boolean effectiveActive) {
        return new MonitorConfigEvent(
                UUID.randomUUID(),
                eventType,
                entity.getId(),
                monitorId,
                version,
                occurredAt,
                entity.getIntervalSeconds(),
                entity.getTimeoutMs(),
                entity.getScheduleAnchorAt(),
                effectiveActive
        );
    }

    static MonitorRequestResponse toResponse(
            Monitor monitor,
            MonitorRequest entity,
            RequestConfigEncryptor encryptor) {
        RequestConfig effective = RequestConfigMerger.merge(
                monitor.getDefaultRequestConfig(),
                entity.getRequestConfig(),
                entity.isInheritsMonitorDefaults());
        RequestConfigView view = encryptor.redactForApi(effective);
        return new MonitorRequestResponse(
                entity.getId(),
                entity.getMonitorId(),
                entity.getName(),
                entity.getPath(),
                entity.getRequestMethod(),
                entity.getIntervalSeconds(),
                entity.getTimeoutMs(),
                entity.getExpectedStatusCode(),
                entity.getExpectedResponseTimeMs(),
                entity.getFailureThreshold(),
                entity.getRecoveryThreshold(),
                view,
                entity.getVersion(),
                entity.getScheduleAnchorAt(),
                entity.isActive(),
                monitor.isActive() && entity.isActive(),
                buildMethodWarnings(entity.getRequestMethod()),
                entity.getCreatedAt(),
                entity.getUpdatedAt(),
                entity.isInheritsMonitorDefaults(),
                entity.isInheritsDefaultInterval(),
                entity.isInheritsDefaultTimeout()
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

    private MonitorRequest requireRequest(UUID monitorId, UUID requestId) {
        return monitorRequestRepository.findByIdAndMonitorId(requestId, monitorId)
                .orElseThrow(() -> new MonitorNotFoundException(
                        "Monitor request not found: " + requestId + " under monitor " + monitorId));
    }

    static String validateRequestName(String rawName) {
        if (rawName == null || rawName.isBlank()) {
            throw new MonitorValidationException("Request name must not be blank");
        }
        String trimmed = rawName.trim();
        if (trimmed.length() > 255) {
            throw new MonitorValidationException("Request name must not exceed 255 characters");
        }
        return trimmed;
    }

    static String normalizeAndValidatePath(String rawPath) {
        if (rawPath == null || rawPath.isBlank()) {
            return "/";
        }
        String trimmed = rawPath.trim();
        if (trimmed.contains("://") || trimmed.contains("//") || trimmed.contains("\\") || trimmed.contains("#")) {
            throw new MonitorValidationException(
                    "Request path must be a relative endpoint path without scheme, '//', '\\', or '#'");
        }
        for (int i = 0; i < trimmed.length(); i++) {
            char c = trimmed.charAt(i);
            if (Character.isWhitespace(c) || Character.isISOControl(c)) {
                throw new MonitorValidationException("Request path must not contain whitespace or control characters");
            }
        }
        try {
            URI rawUri = new URI(trimmed);
            if (rawUri.isAbsolute() || rawUri.getRawAuthority() != null || rawUri.getScheme() != null) {
                throw new MonitorValidationException("Request path must not contain a scheme or host authority");
            }
        } catch (URISyntaxException ex) {
            throw new MonitorValidationException("Request path is not a valid relative URI");
        }
        String normalized = trimmed.startsWith("/") ? trimmed : "/" + trimmed;
        if (normalized.length() > 2048) {
            throw new MonitorValidationException("Request path must not exceed 2048 characters");
        }
        try {
            URI parsedPath = new URI(normalized);
            if (parsedPath.isAbsolute() || parsedPath.getRawAuthority() != null || parsedPath.getScheme() != null) {
                throw new MonitorValidationException("Request path must not contain a scheme or host authority");
            }
        } catch (URISyntaxException ex) {
            throw new MonitorValidationException("Request path is not a valid relative URI");
        }
        return normalized;
    }

    static String normalizeAndValidateMethod(String rawMethod) {
        if (rawMethod == null || rawMethod.isBlank()) {
            return "GET";
        }
        String normalized = rawMethod.trim().toUpperCase(Locale.ROOT);
        if (!SUPPORTED_METHODS.contains(normalized)) {
            throw new MonitorValidationException(
                    "Unsupported HTTP method: " + normalized + ". Supported methods: " + SUPPORTED_METHODS);
        }
        return normalized;
    }

    static int validateInterval(int intervalSeconds) {
        if (intervalSeconds < 60) {
            throw new MonitorValidationException("intervalSeconds must be >= 60");
        }
        return intervalSeconds;
    }

    static int validatePositive(String fieldName, int value) {
        if (value <= 0) {
            throw new MonitorValidationException(fieldName + " must be > 0");
        }
        return value;
    }

    static int validateStatusCode(int statusCode) {
        if (statusCode < 100 || statusCode > 599) {
            throw new MonitorValidationException("expectedStatusCode must be between 100 and 599");
        }
        return statusCode;
    }

    record EndpointKey(String path, String method) {
        static EndpointKey of(String path, String method) {
            String p = path == null || path.isBlank() ? "/" : path.trim();
            if (!p.startsWith("/")) {
                p = "/" + p;
            }
            String m = method == null || method.isBlank() ? "GET" : method.trim().toUpperCase(Locale.ROOT);
            return new EndpointKey(p, m);
        }
    }
}
