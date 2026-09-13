package com.aegis.model;

import com.aegis.model.enums.TaskStatus;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import static org.assertj.core.api.Assertions.assertThat;

class TaskStatusTest {

    @ParameterizedTest
    @EnumSource(value = TaskStatus.class, names = {
        "SUCCEEDED", "FAILED", "TIMED_OUT", "DEAD_LETTERED", "CANCELLED"
    })
    @DisplayName("Should return true for terminal task statuses")
    void shouldIdentifyTerminalStatuses(TaskStatus status) {
        assertThat(status.isTerminal()).isTrue();
    }

    @ParameterizedTest
    @EnumSource(value = TaskStatus.class, names = {
        "PENDING", "QUEUED", "LEASED", "RUNNING"
    })
    @DisplayName("Should return false for non-terminal task statuses")
    void shouldIdentifyNonTerminalStatuses(TaskStatus status) {
        assertThat(status.isTerminal()).isFalse();
    }

    @ParameterizedTest
    @EnumSource(value = TaskStatus.class, names = {
        "LEASED", "RUNNING"
    })
    @DisplayName("Should return true for active task statuses")
    void shouldIdentifyActiveStatuses(TaskStatus status) {
        assertThat(status.isActive()).isTrue();
    }

    @ParameterizedTest
    @EnumSource(value = TaskStatus.class, names = {
        "PENDING", "QUEUED", "SUCCEEDED", "FAILED", "TIMED_OUT", "DEAD_LETTERED", "CANCELLED"
    })
    @DisplayName("Should return false for non-active task statuses")
    void shouldIdentifyNonActiveStatuses(TaskStatus status) {
        assertThat(status.isActive()).isFalse();
    }

    @Test
    @DisplayName("Should have exactly 9 task status constants")
    void shouldHaveExpectedNumberOfStatuses() {
        assertThat(TaskStatus.values()).hasSize(9);
    }
}
