package com.aegis.engine;

import com.aegis.model.enums.TaskStatus;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;

class StateMachineTest {

    @ParameterizedTest(name = "{0} -> {1} should be valid")
    @CsvSource({
        "PENDING, QUEUED",
        "PENDING, CANCELLED",
        "QUEUED, LEASED",
        "QUEUED, CANCELLED",
        "LEASED, RUNNING",
        "LEASED, QUEUED",
        "LEASED, CANCELLED",
        "RUNNING, SUCCEEDED",
        "RUNNING, FAILED",
        "RUNNING, TIMED_OUT",
        "RUNNING, QUEUED",
        "RUNNING, CANCELLED",
        "FAILED, QUEUED",
        "FAILED, DEAD_LETTERED",
        "TIMED_OUT, QUEUED",
        "TIMED_OUT, DEAD_LETTERED"
    })
    @DisplayName("Should accept all valid state transitions")
    void shouldAcceptAllValidTransitions(TaskStatus from, TaskStatus to) {
        assertThat(StateMachine.isValidTransition(from, to)).isTrue();
        assertDoesNotThrow(() -> StateMachine.validateTransition(from, to));
    }

    @Test
    @DisplayName("Should reject invalid transition QUEUED -> SUCCEEDED")
    void shouldRejectQueuedToSucceeded() {
        assertThat(StateMachine.isValidTransition(TaskStatus.QUEUED, TaskStatus.SUCCEEDED)).isFalse();
        assertThatThrownBy(() -> StateMachine.validateTransition(TaskStatus.QUEUED, TaskStatus.SUCCEEDED))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Invalid task state transition: QUEUED → SUCCEEDED");
    }

    @Test
    @DisplayName("Should reject invalid transition PENDING -> RUNNING")
    void shouldRejectPendingToRunning() {
        assertThat(StateMachine.isValidTransition(TaskStatus.PENDING, TaskStatus.RUNNING)).isFalse();
        assertThatThrownBy(() -> StateMachine.validateTransition(TaskStatus.PENDING, TaskStatus.RUNNING))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Invalid task state transition: PENDING → RUNNING");
    }

    @Test
    @DisplayName("Should reject invalid transition LEASED -> SUCCEEDED")
    void shouldRejectLeasedToSucceeded() {
        assertThat(StateMachine.isValidTransition(TaskStatus.LEASED, TaskStatus.SUCCEEDED)).isFalse();
        assertThatThrownBy(() -> StateMachine.validateTransition(TaskStatus.LEASED, TaskStatus.SUCCEEDED))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Invalid task state transition: LEASED → SUCCEEDED");
    }

    @ParameterizedTest
    @EnumSource(TaskStatus.class)
    @DisplayName("SUCCEEDED should be terminal and allow no transitions")
    void succeededShouldBeTerminal(TaskStatus to) {
        assertThat(StateMachine.isValidTransition(TaskStatus.SUCCEEDED, to)).isFalse();
        assertThatThrownBy(() -> StateMachine.validateTransition(TaskStatus.SUCCEEDED, to))
                .isInstanceOf(IllegalStateException.class);
    }

    @ParameterizedTest
    @EnumSource(TaskStatus.class)
    @DisplayName("DEAD_LETTERED should be terminal and allow no transitions")
    void deadLetteredShouldBeTerminal(TaskStatus to) {
        assertThat(StateMachine.isValidTransition(TaskStatus.DEAD_LETTERED, to)).isFalse();
        assertThatThrownBy(() -> StateMachine.validateTransition(TaskStatus.DEAD_LETTERED, to))
                .isInstanceOf(IllegalStateException.class);
    }

    @ParameterizedTest
    @EnumSource(TaskStatus.class)
    @DisplayName("CANCELLED should be terminal and allow no transitions")
    void cancelledShouldBeTerminal(TaskStatus to) {
        assertThat(StateMachine.isValidTransition(TaskStatus.CANCELLED, to)).isFalse();
        assertThatThrownBy(() -> StateMachine.validateTransition(TaskStatus.CANCELLED, to))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    @DisplayName("RUNNING -> QUEUED should be valid for lease recovery")
    void shouldAllowRunningToQueuedRecovery() {
        assertThat(StateMachine.isValidTransition(TaskStatus.RUNNING, TaskStatus.QUEUED)).isTrue();
        assertDoesNotThrow(() -> StateMachine.validateTransition(TaskStatus.RUNNING, TaskStatus.QUEUED));
    }

    @Test
    @DisplayName("FAILED -> QUEUED should be valid for retries")
    void shouldAllowFailedToQueuedRetry() {
        assertThat(StateMachine.isValidTransition(TaskStatus.FAILED, TaskStatus.QUEUED)).isTrue();
        assertDoesNotThrow(() -> StateMachine.validateTransition(TaskStatus.FAILED, TaskStatus.QUEUED));
    }

    @Test
    @DisplayName("TIMED_OUT -> QUEUED should be valid for retries")
    void shouldAllowTimedOutToQueuedRetry() {
        assertThat(StateMachine.isValidTransition(TaskStatus.TIMED_OUT, TaskStatus.QUEUED)).isTrue();
        assertDoesNotThrow(() -> StateMachine.validateTransition(TaskStatus.TIMED_OUT, TaskStatus.QUEUED));
    }

    @Test
    @DisplayName("validTransitionsFrom should return matching sets")
    void shouldReturnCorrectTransitionsFrom() {
        assertThat(StateMachine.validTransitionsFrom(TaskStatus.PENDING))
                .containsExactlyInAnyOrder(TaskStatus.QUEUED, TaskStatus.CANCELLED);
        assertThat(StateMachine.validTransitionsFrom(TaskStatus.QUEUED))
                .containsExactlyInAnyOrder(TaskStatus.LEASED, TaskStatus.CANCELLED);
        assertThat(StateMachine.validTransitionsFrom(TaskStatus.LEASED))
                .containsExactlyInAnyOrder(TaskStatus.RUNNING, TaskStatus.QUEUED, TaskStatus.CANCELLED);
        assertThat(StateMachine.validTransitionsFrom(TaskStatus.RUNNING))
                .containsExactlyInAnyOrder(TaskStatus.SUCCEEDED, TaskStatus.FAILED, TaskStatus.TIMED_OUT, TaskStatus.QUEUED, TaskStatus.CANCELLED);
        assertThat(StateMachine.validTransitionsFrom(TaskStatus.FAILED))
                .containsExactlyInAnyOrder(TaskStatus.QUEUED, TaskStatus.DEAD_LETTERED);
        assertThat(StateMachine.validTransitionsFrom(TaskStatus.TIMED_OUT))
                .containsExactlyInAnyOrder(TaskStatus.QUEUED, TaskStatus.DEAD_LETTERED);
        assertThat(StateMachine.validTransitionsFrom(TaskStatus.SUCCEEDED)).isEmpty();
        assertThat(StateMachine.validTransitionsFrom(TaskStatus.DEAD_LETTERED)).isEmpty();
        assertThat(StateMachine.validTransitionsFrom(TaskStatus.CANCELLED)).isEmpty();
    }

    @Test
    @DisplayName("Should handle null status safely")
    void shouldHandleNullStatusSafely() {
        assertThat(StateMachine.isValidTransition(null, TaskStatus.RUNNING)).isFalse();
        assertThat(StateMachine.isValidTransition(TaskStatus.RUNNING, null)).isFalse();
        assertThat(StateMachine.isValidTransition(null, null)).isFalse();

        assertThatThrownBy(() -> StateMachine.validateTransition(null, TaskStatus.RUNNING))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> StateMachine.validateTransition(TaskStatus.RUNNING, null))
                .isInstanceOf(IllegalStateException.class);

        assertThat(StateMachine.validTransitionsFrom(null)).isEmpty();
    }
}
