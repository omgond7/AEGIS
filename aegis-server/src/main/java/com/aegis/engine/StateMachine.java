package com.aegis.engine;

import com.aegis.model.enums.TaskStatus;

import java.util.Collections;
import java.util.Map;
import java.util.Set;

/**
 * Enforces valid task lifecycle state transitions across the AEGIS execution engine.
 * Prevents invalid or illegal transitions at the service layer prior to persistence.
 */
public final class StateMachine {

    private StateMachine() {
        // Utility class
    }

    private static final Map<TaskStatus, Set<TaskStatus>> VALID_TRANSITIONS = Map.of(
        TaskStatus.PENDING,       Set.of(TaskStatus.QUEUED, TaskStatus.CANCELLED),
        TaskStatus.QUEUED,        Set.of(TaskStatus.LEASED, TaskStatus.CANCELLED),
        TaskStatus.LEASED,        Set.of(TaskStatus.RUNNING, TaskStatus.QUEUED, TaskStatus.CANCELLED),  // QUEUED = lease expiry recovery, CANCELLED = workflow cancel
        TaskStatus.RUNNING,       Set.of(TaskStatus.SUCCEEDED, TaskStatus.FAILED, TaskStatus.TIMED_OUT, TaskStatus.QUEUED, TaskStatus.CANCELLED),
        TaskStatus.FAILED,        Set.of(TaskStatus.QUEUED, TaskStatus.DEAD_LETTERED),  // QUEUED = retry
        TaskStatus.TIMED_OUT,     Set.of(TaskStatus.QUEUED, TaskStatus.DEAD_LETTERED),  // QUEUED = retry
        TaskStatus.SUCCEEDED,     Collections.emptySet(),
        TaskStatus.DEAD_LETTERED, Collections.emptySet(),
        TaskStatus.CANCELLED,     Collections.emptySet()
    );

    /**
     * Checks whether a transition from one status to another is valid.
     *
     * @param from the source status
     * @param to the target status
     * @return true if the transition is allowed; false otherwise
     */
    public static boolean isValidTransition(TaskStatus from, TaskStatus to) {
        if (from == null || to == null) {
            return false;
        }
        return VALID_TRANSITIONS.getOrDefault(from, Collections.emptySet()).contains(to);
    }

    /**
     * Validates that a transition from one status to another is permitted.
     *
     * @param from the source status
     * @param to the target status
     * @throws IllegalStateException if the transition is not allowed
     */
    public static void validateTransition(TaskStatus from, TaskStatus to) {
        if (!isValidTransition(from, to)) {
            throw new IllegalStateException(
                "Invalid task state transition: " + from + " → " + to);
        }
    }

    /**
     * Returns the unmodifiable set of allowed next states for a given state.
     *
     * @param from the source status
     * @return set of valid target statuses
     */
    public static Set<TaskStatus> validTransitionsFrom(TaskStatus from) {
        if (from == null) {
            return Collections.emptySet();
        }
        return VALID_TRANSITIONS.getOrDefault(from, Collections.emptySet());
    }
}
