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
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.UUID;

@Service
@Profile("!test")
public class MonitorRequestService {

    public static final int MAX_REQUESTS_PER_MONITOR = 5;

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
    private final Clock clock;

    @Autowired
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
                Clock.systemUTC()
        );
    }

    MonitorRequestService(
            MonitorRepository monitorRepository,
            MonitorRequestRepository monitorRequestRepository,
            OutboxEventRepository outboxEventRepository,
            RequestConfigEncryptor requestConfigEncryptor,
            Clock clock) {
        this.monitorRepository = monitorRepository;
        this.monitorRequestRepository = monitorRequestRepository;
        this.outboxEventRepository = outboxEventRepository;
        this.requestConfigEncryptor = requestConfigEncryptor;
        this.clock = clock;
    }

    @Transactional
    public MonitorRequestResponse createRequest(UUID userId, UUID monitorId, CreateMonitorRequestDto dto) {
        Monitor monitor = requireOwnedMonitor(userId, monitorId, true);

        long existingCount = monitorRequestRepository.countByMonitorId(monitorId);
        if (existingCount >= MAX_REQUESTS_PER_MONITOR) {
            throw new RequestLimitExceededException(
                    "Monitor " + monitorId + " already has the maximum of " + MAX_REQUESTS_PER_MONITOR + " requests");
        }

        Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
        MonitorRequest entity = new MonitorRequest();
        entity.setMonitorId(monitorId);
        entity.setName(validateName(dto.name()));
        entity.setPath(normalizeAndValidatePath(dto.path()));
        entity.setRequestMethod(normalizeAndValidateMethod(dto.requestMethod()));
        entity.setIntervalSeconds(validateInterval(dto.intervalSeconds() == null ? 60 : dto.intervalSeconds()));
        entity.setTimeoutMs(validatePositive("timeoutMs", dto.timeoutMs() == null ? 5000 : dto.timeoutMs()));
        entity.setExpectedStatusCode(validateStatusCode(dto.expectedStatusCode() == null ? 200 : dto.expectedStatusCode()));
        if (dto.expectedResponseTimeMs() != null) {
            entity.setExpectedResponseTimeMs(validatePositive("expectedResponseTimeMs", dto.expectedResponseTimeMs()));
        }
        entity.setFailureThreshold(validatePositive("failureThreshold", dto.failureThreshold() == null ? 3 : dto.failureThreshold()));
        entity.setRecoveryThreshold(validatePositive("recoveryThreshold", dto.recoveryThreshold() == null ? 2 : dto.recoveryThreshold()));
        if (dto.requestConfig() != null) {
            entity.setRequestConfig(requestConfigEncryptor.encryptForStorage(dto.requestConfig()));
        }
        entity.setVersion(1L);
        entity.setScheduleAnchorAt(now);
        entity.setActive(dto.isActive() == null || dto.isActive());

        MonitorRequest saved = monitorRequestRepository.saveAndFlush(entity);

        boolean effectiveActive = monitor.isActive() && saved.isActive();
        MonitorConfigEvent event = new MonitorConfigEvent(
                UUID.randomUUID(),
                MonitorConfigEventType.REQUEST_CREATED,
                saved.getId(),
                monitorId,
                saved.getVersion(),
                now,
                saved.getIntervalSeconds(),
                saved.getTimeoutMs(),
                saved.getScheduleAnchorAt(),
                effectiveActive
        );
        outboxEventRepository.save(OutboxEvent.forMonitorConfig(KafkaTopics.MONITOR_CONFIG_EVENTS, event, now));

        return toResponse(monitor, saved);
    }

    @Transactional(readOnly = true)
    public List<MonitorRequestResponse> listRequests(UUID userId, UUID monitorId) {
        Monitor monitor = requireOwnedMonitor(userId, monitorId, false);
        return monitorRequestRepository.findAllByMonitorIdOrderByCreatedAtAsc(monitorId)
                .stream()
                .map(req -> toResponse(monitor, req))
                .toList();
    }

    @Transactional(readOnly = true)
    public MonitorRequestResponse getRequest(UUID userId, UUID monitorId, UUID requestId) {
        Monitor monitor = requireOwnedMonitor(userId, monitorId, false);
        MonitorRequest entity = requireRequest(monitorId, requestId);
        return toResponse(monitor, entity);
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

        if (dto.name() != null) {
            entity.setName(validateName(dto.name()));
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
        if (dto.intervalSeconds() != null) {
            entity.setIntervalSeconds(validateInterval(dto.intervalSeconds()));
        }
        if (dto.timeoutMs() != null) {
            entity.setTimeoutMs(validatePositive("timeoutMs", dto.timeoutMs()));
        }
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
            entity.setRequestConfig(requestConfigEncryptor.encryptForStorage(dto.requestConfig()));
        }
        if (dto.isActive() != null) {
            entity.setActive(dto.isActive());
        }

        // S-2 schedule anchor reset policy: reset ONLY on interval change or request false -> true reactivation.
        boolean intervalChanged = entity.getIntervalSeconds() != oldInterval;
        boolean reactivated = !wasActive && entity.isActive();
        if (intervalChanged || reactivated) {
            entity.setScheduleAnchorAt(now);
        }

        long nextVersion = entity.incrementVersion();
        MonitorRequest saved = monitorRequestRepository.save(entity);

        boolean newEffectiveActive = monitor.isActive() && saved.isActive();
        MonitorConfigEventType eventType;
        if (wasEffectiveActive && !newEffectiveActive) {
            eventType = MonitorConfigEventType.REQUEST_PAUSED;
        } else if (!wasEffectiveActive && newEffectiveActive) {
            eventType = MonitorConfigEventType.REQUEST_ACTIVATED;
        } else {
            eventType = MonitorConfigEventType.REQUEST_UPDATED;
        }

        MonitorConfigEvent event = new MonitorConfigEvent(
                UUID.randomUUID(),
                eventType,
                saved.getId(),
                monitorId,
                nextVersion,
                now,
                saved.getIntervalSeconds(),
                saved.getTimeoutMs(),
                saved.getScheduleAnchorAt(),
                newEffectiveActive
        );
        outboxEventRepository.save(OutboxEvent.forMonitorConfig(KafkaTopics.MONITOR_CONFIG_EVENTS, event, now));

        return toResponse(monitor, saved);
    }

    @Transactional
    public void deleteRequest(UUID userId, UUID monitorId, UUID requestId) {
        requireOwnedMonitor(userId, monitorId, true);
        MonitorRequest entity = requireRequest(monitorId, requestId);

        Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
        long nextVersion = entity.getVersion() + 1L;
        MonitorConfigEvent event = new MonitorConfigEvent(
                UUID.randomUUID(),
                MonitorConfigEventType.REQUEST_DELETED,
                entity.getId(),
                monitorId,
                nextVersion,
                now,
                entity.getIntervalSeconds(),
                entity.getTimeoutMs(),
                entity.getScheduleAnchorAt(),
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

    private MonitorRequestResponse toResponse(Monitor monitor, MonitorRequest entity) {
        RequestConfigView view = requestConfigEncryptor.redactForApi(entity.getRequestConfig());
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
                entity.getUpdatedAt()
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

    private static String validateName(String rawName) {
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

    private static int validateInterval(int intervalSeconds) {
        if (intervalSeconds < 60) {
            throw new MonitorValidationException("intervalSeconds must be >= 60");
        }
        return intervalSeconds;
    }

    private static int validatePositive(String fieldName, int value) {
        if (value <= 0) {
            throw new MonitorValidationException(fieldName + " must be > 0");
        }
        return value;
    }

    private static int validateStatusCode(int statusCode) {
        if (statusCode < 100 || statusCode > 599) {
            throw new MonitorValidationException("expectedStatusCode must be between 100 and 599");
        }
        return statusCode;
    }
}
