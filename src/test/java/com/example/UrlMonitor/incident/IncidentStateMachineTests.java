package com.example.UrlMonitor.incident;

import com.example.UrlMonitor.incident.IncidentStateMachine.ActiveIncident;
import com.example.UrlMonitor.incident.IncidentStateMachine.RequestIncidentState;
import com.example.UrlMonitor.incident.IncidentStateMachine.TransitionOutcome;
import com.example.UrlMonitor.messaging.CheckResultEvent;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Queue;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IncidentStateMachineTests {

    private static final Instant T0 = Instant.parse("2026-12-01T10:00:00Z");

    private static CheckResultEvent event(UUID reqId, boolean success, Instant checkedAt) {
        return new CheckResultEvent(
                UUID.randomUUID(),
                reqId,
                success,
                success ? 200 : 503,
                120L,
                success ? null : "HTTP_STATUS_MISMATCH",
                success ? null : "Expected 200 but got 503",
                checkedAt,
                checkedAt.plusMillis(120)
        );
    }

    @Test
    void opensIncidentOnFailureThresholdAndInitializesFailureCountToThreshold() {
        UUID reqId = UUID.randomUUID();
        UUID expectedIncidentId = UUID.randomUUID();
        IncidentStateMachine machine = new IncidentStateMachine(() -> expectedIncidentId);

        RequestIncidentState state = new RequestIncidentState(reqId, 0, 0, null);
        ActiveIncident incident = null;

        // Failure 1 -> below threshold 3
        TransitionOutcome f1 = machine.apply(state, incident, event(reqId, false, T0), 3, 2);
        assertThat(f1.opened()).isFalse();
        assertThat(f1.resolved()).isFalse();
        assertThat(f1.outOfOrderSkipped()).isFalse();
        assertThat(f1.updatedIncident()).isNull();
        assertThat(f1.notifications()).isEmpty();
        assertThat(f1.updatedState().consecutiveFailures()).isEqualTo(1);
        assertThat(f1.updatedState().consecutiveSuccesses()).isZero();
        assertThat(f1.updatedState().lastCheckedAt()).isEqualTo(T0);

        // Failure 2 -> below threshold 3
        TransitionOutcome f2 = machine.apply(f1.updatedState(), null, event(reqId, false, T0.plusSeconds(60)), 3, 2);
        assertThat(f2.opened()).isFalse();
        assertThat(f2.updatedIncident()).isNull();
        assertThat(f2.notifications()).isEmpty();
        assertThat(f2.updatedState().consecutiveFailures()).isEqualTo(2);

        // Failure 3 -> opens incident with failure_count == 3 (R-3)
        Instant openedAt = T0.plusSeconds(120);
        TransitionOutcome f3 = machine.apply(f2.updatedState(), null, event(reqId, false, openedAt), 3, 2);
        assertThat(f3.opened()).isTrue();
        assertThat(f3.resolved()).isFalse();
        assertThat(f3.updatedState().consecutiveFailures()).isEqualTo(3);
        assertThat(f3.updatedState().consecutiveSuccesses()).isZero();
        assertThat(f3.updatedState().lastCheckedAt()).isEqualTo(openedAt);
        assertThat(f3.updatedIncident()).isEqualTo(new ActiveIncident(expectedIncidentId, openedAt, 3));
        assertThat(f3.notifications()).singleElement().satisfies(decision -> {
            assertThat(decision.incidentId()).isEqualTo(expectedIncidentId);
            assertThat(decision.monitorRequestId()).isEqualTo(reqId);
            assertThat(decision.notificationType()).isEqualTo(IncidentStateMachine.NOTIFICATION_INCIDENT_OPENED);
            assertThat(decision.occurredAt()).isEqualTo(openedAt);
            assertThat(decision.failureCount()).isEqualTo(3);
        });
    }

    @Test
    void successBeforeThresholdResetsConsecutiveFailures() {
        UUID reqId = UUID.randomUUID();
        IncidentStateMachine machine = new IncidentStateMachine();

        RequestIncidentState state = new RequestIncidentState(reqId, 0, 0, null);
        state = machine.apply(state, null, event(reqId, false, T0), 3, 2).updatedState();
        state = machine.apply(state, null, event(reqId, false, T0.plusSeconds(60)), 3, 2).updatedState();
        assertThat(state.consecutiveFailures()).isEqualTo(2);

        TransitionOutcome reset = machine.apply(state, null, event(reqId, true, T0.plusSeconds(120)), 3, 2);
        assertThat(reset.opened()).isFalse();
        assertThat(reset.updatedIncident()).isNull();
        assertThat(reset.updatedState().consecutiveFailures()).isZero();
        assertThat(reset.updatedState().consecutiveSuccesses()).isZero();

        // Two more failures do not open because streak was reset
        TransitionOutcome f1 = machine.apply(reset.updatedState(), null, event(reqId, false, T0.plusSeconds(180)), 3, 2);
        TransitionOutcome f2 = machine.apply(f1.updatedState(), null, event(reqId, false, T0.plusSeconds(240)), 3, 2);
        assertThat(f2.opened()).isFalse();
        assertThat(f2.updatedState().consecutiveFailures()).isEqualTo(2);

        // Third failure after reset opens incident
        TransitionOutcome f3 = machine.apply(f2.updatedState(), null, event(reqId, false, T0.plusSeconds(300)), 3, 2);
        assertThat(f3.opened()).isTrue();
        assertThat(f3.updatedIncident().failureCount()).isEqualTo(3);
    }

    @Test
    void repeatedFailuresWhileOpenIncrementFailureCountWithoutDuplicateIncidentOrAlert() {
        UUID reqId = UUID.randomUUID();
        UUID incidentId = UUID.randomUUID();
        IncidentStateMachine machine = new IncidentStateMachine(() -> incidentId);

        RequestIncidentState state = new RequestIncidentState(reqId, 3, 0, T0.plusSeconds(120));
        ActiveIncident open = new ActiveIncident(incidentId, T0.plusSeconds(120), 3);

        TransitionOutcome f4 = machine.apply(state, open, event(reqId, false, T0.plusSeconds(180)), 3, 2);
        assertThat(f4.opened()).isFalse();
        assertThat(f4.resolved()).isFalse();
        assertThat(f4.notifications()).isEmpty();
        assertThat(f4.updatedIncident()).isEqualTo(new ActiveIncident(incidentId, T0.plusSeconds(120), 4));
        assertThat(f4.updatedState().consecutiveFailures()).isEqualTo(4);

        TransitionOutcome f5 = machine.apply(
                f4.updatedState(), f4.updatedIncident(), event(reqId, false, T0.plusSeconds(240)), 3, 2);
        assertThat(f5.opened()).isFalse();
        assertThat(f5.resolved()).isFalse();
        assertThat(f5.notifications()).isEmpty();
        assertThat(f5.updatedIncident().id()).isEqualTo(incidentId);
        assertThat(f5.updatedIncident().failureCount()).isEqualTo(5);
    }

    @Test
    void failureDuringRecoveryResetsConsecutiveSuccessesAndReachesResolutionOnFullStreak() {
        UUID reqId = UUID.randomUUID();
        UUID firstIncidentId = UUID.randomUUID();
        UUID secondIncidentId = UUID.randomUUID();
        IncidentStateMachine machine = new IncidentStateMachine(() -> secondIncidentId);

        RequestIncidentState state = new RequestIncidentState(reqId, 3, 0, T0.plusSeconds(120));
        ActiveIncident open = new ActiveIncident(firstIncidentId, T0.plusSeconds(120), 3);

        // Success 1 (partial recovery)
        TransitionOutcome s1 = machine.apply(state, open, event(reqId, true, T0.plusSeconds(180)), 3, 2);
        assertThat(s1.resolved()).isFalse();
        assertThat(s1.notifications()).isEmpty();
        assertThat(s1.updatedIncident()).isEqualTo(open);
        assertThat(s1.updatedState().consecutiveSuccesses()).isEqualTo(1);
        assertThat(s1.updatedState().consecutiveFailures()).isZero();

        // Failure interrupts recovery -> consecutiveSuccesses resets to 0, failureCount becomes 4
        TransitionOutcome fMid = machine.apply(
                s1.updatedState(), s1.updatedIncident(), event(reqId, false, T0.plusSeconds(240)), 3, 2);
        assertThat(fMid.resolved()).isFalse();
        assertThat(fMid.opened()).isFalse();
        assertThat(fMid.notifications()).isEmpty();
        assertThat(fMid.updatedState().consecutiveSuccesses()).isZero();
        assertThat(fMid.updatedIncident().failureCount()).isEqualTo(4);

        // Two consecutive successes now resolve the incident
        TransitionOutcome r1 = machine.apply(
                fMid.updatedState(), fMid.updatedIncident(), event(reqId, true, T0.plusSeconds(300)), 3, 2);
        assertThat(r1.resolved()).isFalse();
        assertThat(r1.updatedState().consecutiveSuccesses()).isEqualTo(1);

        Instant resolvedAt = T0.plusSeconds(360);
        TransitionOutcome r2 = machine.apply(
                r1.updatedState(), r1.updatedIncident(), event(reqId, true, resolvedAt), 3, 2);
        assertThat(r2.resolved()).isTrue();
        assertThat(r2.opened()).isFalse();
        assertThat(r2.updatedIncident()).isNull();
        assertThat(r2.updatedState().consecutiveFailures()).isZero();
        assertThat(r2.updatedState().consecutiveSuccesses()).isZero();
        assertThat(r2.updatedState().lastCheckedAt()).isEqualTo(resolvedAt);
        assertThat(r2.notifications()).singleElement().satisfies(decision -> {
            assertThat(decision.incidentId()).isEqualTo(firstIncidentId);
            assertThat(decision.notificationType()).isEqualTo(IncidentStateMachine.NOTIFICATION_INCIDENT_RESOLVED);
            assertThat(decision.occurredAt()).isEqualTo(resolvedAt);
            assertThat(decision.failureCount()).isEqualTo(4);
        });

        // Reopen a brand new incident in the same sequence
        state = r2.updatedState();
        ActiveIncident incident = r2.updatedIncident();
        TransitionOutcome reopen1 = machine.apply(state, incident, event(reqId, false, T0.plusSeconds(420)), 3, 2);
        TransitionOutcome reopen2 = machine.apply(
                reopen1.updatedState(), reopen1.updatedIncident(), event(reqId, false, T0.plusSeconds(480)), 3, 2);
        TransitionOutcome reopen3 = machine.apply(
                reopen2.updatedState(), reopen2.updatedIncident(), event(reqId, false, T0.plusSeconds(540)), 3, 2);
        assertThat(reopen3.opened()).isTrue();
        assertThat(reopen3.updatedIncident().id()).isEqualTo(secondIncidentId);
        assertThat(reopen3.updatedIncident().failureCount()).isEqualTo(3);
    }

    @Test
    void thresholdBoundaryOneOpensAndResolvesOnSingleCheck() {
        UUID reqId = UUID.randomUUID();
        UUID inc1 = UUID.randomUUID();
        UUID inc2 = UUID.randomUUID();
        Queue<UUID> ids = new ArrayDeque<>(List.of(inc1, inc2));
        IncidentStateMachine machine = new IncidentStateMachine(ids::remove);

        RequestIncidentState initial = new RequestIncidentState(reqId, 0, 0, null);
        TransitionOutcome open1 = machine.apply(initial, null, event(reqId, false, T0), 1, 1);
        assertThat(open1.opened()).isTrue();
        assertThat(open1.updatedIncident()).isEqualTo(new ActiveIncident(inc1, T0, 1));

        TransitionOutcome resolve1 = machine.apply(
                open1.updatedState(), open1.updatedIncident(), event(reqId, true, T0.plusSeconds(60)), 1, 1);
        assertThat(resolve1.resolved()).isTrue();
        assertThat(resolve1.updatedIncident()).isNull();
        assertThat(resolve1.notifications().get(0).failureCount()).isEqualTo(1);

        TransitionOutcome open2 = machine.apply(
                resolve1.updatedState(), resolve1.updatedIncident(), event(reqId, false, T0.plusSeconds(120)), 1, 1);
        assertThat(open2.opened()).isTrue();
        assertThat(open2.updatedIncident().id()).isEqualTo(inc2);
        assertThat(open2.updatedIncident().failureCount()).isEqualTo(1);
    }

    @Test
    void outOfOrderEventsWithCheckedAtLessThanOrEqualToLastCheckedAtAreIgnored() {
        UUID reqId = UUID.randomUUID();
        UUID incidentId = UUID.randomUUID();
        IncidentStateMachine machine = new IncidentStateMachine(() -> incidentId);

        // Pre-threshold state at T0 + 120s with 2 consecutive failures
        RequestIncidentState preOpenState = new RequestIncidentState(reqId, 2, 0, T0.plusSeconds(120));
        TransitionOutcome olderSuccess = machine.apply(
                preOpenState, null, event(reqId, true, T0.plusSeconds(60)), 3, 2);
        assertThat(olderSuccess.outOfOrderSkipped()).isTrue();
        assertThat(olderSuccess.updatedState()).isEqualTo(preOpenState);
        assertThat(olderSuccess.notifications()).isEmpty();

        TransitionOutcome equalTimestampFail = machine.apply(
                preOpenState, null, event(reqId, false, T0.plusSeconds(120)), 3, 2);
        assertThat(equalTimestampFail.outOfOrderSkipped()).isTrue();
        assertThat(equalTimestampFail.opened()).isFalse();
        assertThat(equalTimestampFail.updatedState()).isEqualTo(preOpenState);

        // Open incident state during recovery (1 success)
        RequestIncidentState recoveryState = new RequestIncidentState(reqId, 0, 1, T0.plusSeconds(300));
        ActiveIncident open = new ActiveIncident(incidentId, T0.plusSeconds(180), 4);

        TransitionOutcome lateSuccess = machine.apply(
                recoveryState, open, event(reqId, true, T0.plusSeconds(240)), 3, 2);
        assertThat(lateSuccess.outOfOrderSkipped()).isTrue();
        assertThat(lateSuccess.resolved()).isFalse();
        assertThat(lateSuccess.updatedState()).isEqualTo(recoveryState);
        assertThat(lateSuccess.updatedIncident()).isEqualTo(open);

        TransitionOutcome lateFail = machine.apply(
                recoveryState, open, event(reqId, false, T0.plusSeconds(250)), 3, 2);
        assertThat(lateFail.outOfOrderSkipped()).isTrue();
        assertThat(lateFail.updatedState()).isEqualTo(recoveryState);
        assertThat(lateFail.updatedIncident().failureCount()).isEqualTo(4);
    }

    @Test
    void concurrentOutOfOrderArrivalsProduceDeterministicChronologicalOutcome() {
        UUID reqId = UUID.randomUUID();
        UUID incidentId = UUID.randomUUID();
        IncidentStateMachine machine = new IncidentStateMachine(() -> incidentId);

        // Three overlapping checks from concurrent workers (R-2):
        // T+0s: fail, T+5s: fail, T+10s: fail, T+15s: success, T+20s: success
        // Arriving in scrambled batch order: T+10, T+20, T+0, T+15, T+5
        List<CheckResultEvent> scrambled = new ArrayList<>(List.of(
                event(reqId, false, T0.plusSeconds(10)),
                event(reqId, true, T0.plusSeconds(20)),
                event(reqId, false, T0),
                event(reqId, true, T0.plusSeconds(15)),
                event(reqId, false, T0.plusSeconds(5))
        ));
        scrambled.sort(Comparator.comparing(CheckResultEvent::checkedAt));

        RequestIncidentState state = new RequestIncidentState(reqId, 0, 0, null);
        ActiveIncident active = null;
        List<String> emitted = new ArrayList<>();
        for (CheckResultEvent ev : scrambled) {
            TransitionOutcome out = machine.apply(state, active, ev, 3, 2);
            state = out.updatedState();
            active = out.updatedIncident();
            out.notifications().forEach(n -> emitted.add(n.notificationType()));
        }

        assertThat(emitted).containsExactly("INCIDENT_OPENED", "INCIDENT_RESOLVED");
        assertThat(active).isNull();
        assertThat(state.lastCheckedAt()).isEqualTo(T0.plusSeconds(20));

        // Now an even older late arrival (T+12s) arrives in a later poll -> ignored per R-1
        TransitionOutcome lateArrival = machine.apply(
                state, active, event(reqId, false, T0.plusSeconds(12)), 3, 2);
        assertThat(lateArrival.outOfOrderSkipped()).isTrue();
        assertThat(lateArrival.notifications()).isEmpty();
    }

    @Test
    void rejectsInvalidArgumentsAndMismatchedRequestIds() {
        UUID reqId = UUID.randomUUID();
        UUID otherReqId = UUID.randomUUID();
        IncidentStateMachine machine = new IncidentStateMachine();
        RequestIncidentState state = new RequestIncidentState(reqId, 0, 0, null);

        assertThatThrownBy(() -> machine.apply(state, null, event(otherReqId, false, T0), 3, 2))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> machine.apply(state, null, event(reqId, false, T0), 0, 2))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> machine.apply(state, null, event(reqId, false, T0), 3, 0))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
