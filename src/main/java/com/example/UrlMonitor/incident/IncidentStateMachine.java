package com.example.UrlMonitor.incident;

import com.example.UrlMonitor.messaging.CheckResultEvent;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Supplier;

/**
 * Pure chronological incident state machine (R-1, R-2, R-3).
 *
 * <p>Evaluates check results strictly in ascending {@code checkedAt} order per {@code monitorRequestId}:
 * events with {@code checkedAt <= lastCheckedAt} are ignored by state counters and incident lifecycle.
 */
@Component
public class IncidentStateMachine {

    public static final String NOTIFICATION_INCIDENT_OPENED = "INCIDENT_OPENED";
    public static final String NOTIFICATION_INCIDENT_RESOLVED = "INCIDENT_RESOLVED";

    private final Supplier<UUID> incidentIdGenerator;

    @Autowired
    public IncidentStateMachine() {
        this(UUID::randomUUID);
    }

    public IncidentStateMachine(Supplier<UUID> incidentIdGenerator) {
        this.incidentIdGenerator = Objects.requireNonNull(
                incidentIdGenerator, "incidentIdGenerator must not be null");
    }

    public record RequestIncidentState(
            UUID monitorRequestId,
            int consecutiveFailures,
            int consecutiveSuccesses,
            Instant lastCheckedAt
    ) {
        public RequestIncidentState {
            Objects.requireNonNull(monitorRequestId, "monitorRequestId must not be null");
            if (consecutiveFailures < 0) {
                throw new IllegalArgumentException("consecutiveFailures must be >= 0");
            }
            if (consecutiveSuccesses < 0) {
                throw new IllegalArgumentException("consecutiveSuccesses must be >= 0");
            }
        }
    }

    public record ActiveIncident(
            UUID id,
            Instant startedAt,
            int failureCount
    ) {
        public ActiveIncident {
            Objects.requireNonNull(id, "id must not be null");
            Objects.requireNonNull(startedAt, "startedAt must not be null");
            if (failureCount < 0) {
                throw new IllegalArgumentException("failureCount must be >= 0");
            }
        }
    }

    public record NotificationDecision(
            UUID incidentId,
            UUID monitorRequestId,
            String notificationType,
            Instant occurredAt,
            int failureCount
    ) {
    }

    public record TransitionOutcome(
            RequestIncidentState updatedState,
            ActiveIncident updatedIncident,
            List<NotificationDecision> notifications,
            boolean outOfOrderSkipped,
            boolean opened,
            boolean resolved
    ) {
        public TransitionOutcome {
            notifications = notifications == null ? List.of() : List.copyOf(notifications);
        }
    }

    public TransitionOutcome apply(
            RequestIncidentState currentState,
            ActiveIncident activeIncident,
            CheckResultEvent event,
            int failureThreshold,
            int recoveryThreshold) {
        Objects.requireNonNull(currentState, "currentState must not be null");
        Objects.requireNonNull(event, "event must not be null");
        Objects.requireNonNull(event.checkedAt(), "event.checkedAt must not be null");
        if (event.monitorRequestId() != null
                && !currentState.monitorRequestId().equals(event.monitorRequestId())) {
            throw new IllegalArgumentException(
                    "Event monitorRequestId does not match state monitorRequestId");
        }
        if (failureThreshold < 1) {
            throw new IllegalArgumentException("failureThreshold must be >= 1");
        }
        if (recoveryThreshold < 1) {
            throw new IllegalArgumentException("recoveryThreshold must be >= 1");
        }

        Instant eventCheckedAt = event.checkedAt();
        if (currentState.lastCheckedAt() != null && !eventCheckedAt.isAfter(currentState.lastCheckedAt())) {
            return new TransitionOutcome(currentState, activeIncident, List.of(), true, false, false);
        }

        if (event.isSuccess()) {
            return applySuccess(currentState, activeIncident, eventCheckedAt, recoveryThreshold);
        }
        return applyFailure(currentState, activeIncident, eventCheckedAt, failureThreshold);
    }

    private TransitionOutcome applyFailure(
            RequestIncidentState currentState,
            ActiveIncident activeIncident,
            Instant eventCheckedAt,
            int failureThreshold) {
        int nextConsecutiveFailures = currentState.consecutiveFailures() + 1;
        RequestIncidentState nextState = new RequestIncidentState(
                currentState.monitorRequestId(),
                nextConsecutiveFailures,
                0,
                eventCheckedAt
        );

        if (activeIncident == null) {
            if (nextConsecutiveFailures >= failureThreshold) {
                UUID incidentId = incidentIdGenerator.get();
                ActiveIncident openedIncident = new ActiveIncident(
                        incidentId,
                        eventCheckedAt,
                        nextConsecutiveFailures
                );
                NotificationDecision openedNotification = new NotificationDecision(
                        incidentId,
                        currentState.monitorRequestId(),
                        NOTIFICATION_INCIDENT_OPENED,
                        eventCheckedAt,
                        nextConsecutiveFailures
                );
                return new TransitionOutcome(
                        nextState,
                        openedIncident,
                        List.of(openedNotification),
                        false,
                        true,
                        false
                );
            }
            return new TransitionOutcome(nextState, null, List.of(), false, false, false);
        }

        ActiveIncident updatedIncident = new ActiveIncident(
                activeIncident.id(),
                activeIncident.startedAt(),
                activeIncident.failureCount() + 1
        );
        return new TransitionOutcome(nextState, updatedIncident, List.of(), false, false, false);
    }

    private TransitionOutcome applySuccess(
            RequestIncidentState currentState,
            ActiveIncident activeIncident,
            Instant eventCheckedAt,
            int recoveryThreshold) {
        if (activeIncident == null) {
            RequestIncidentState nextState = new RequestIncidentState(
                    currentState.monitorRequestId(),
                    0,
                    0,
                    eventCheckedAt
            );
            return new TransitionOutcome(nextState, null, List.of(), false, false, false);
        }

        int nextConsecutiveSuccesses = currentState.consecutiveSuccesses() + 1;
        if (nextConsecutiveSuccesses >= recoveryThreshold) {
            RequestIncidentState nextState = new RequestIncidentState(
                    currentState.monitorRequestId(),
                    0,
                    0,
                    eventCheckedAt
            );
            NotificationDecision resolvedNotification = new NotificationDecision(
                    activeIncident.id(),
                    currentState.monitorRequestId(),
                    NOTIFICATION_INCIDENT_RESOLVED,
                    eventCheckedAt,
                    activeIncident.failureCount()
            );
            return new TransitionOutcome(
                    nextState,
                    null,
                    List.of(resolvedNotification),
                    false,
                    false,
                    true
            );
        }

        RequestIncidentState nextState = new RequestIncidentState(
                currentState.monitorRequestId(),
                0,
                nextConsecutiveSuccesses,
                eventCheckedAt
        );
        return new TransitionOutcome(nextState, activeIncident, List.of(), false, false, false);
    }
}
