package com.aegis.model;

import com.aegis.model.enums.WorkflowStatus;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import static org.assertj.core.api.Assertions.assertThat;

class WorkflowStatusTest {

    @ParameterizedTest
    @EnumSource(value = WorkflowStatus.class, names = {
        "COMPLETED", "FAILED", "CANCELLED"
    })
    @DisplayName("Should return true for terminal workflow statuses")
    void shouldIdentifyTerminalStatuses(WorkflowStatus status) {
        assertThat(status.isTerminal()).isTrue();
    }

    @ParameterizedTest
    @EnumSource(value = WorkflowStatus.class, names = {
        "CREATED", "RUNNING"
    })
    @DisplayName("Should return false for non-terminal workflow statuses")
    void shouldIdentifyNonTerminalStatuses(WorkflowStatus status) {
        assertThat(status.isTerminal()).isFalse();
    }

    @Test
    @DisplayName("Should have exactly 5 workflow status constants")
    void shouldHaveExpectedNumberOfStatuses() {
        assertThat(WorkflowStatus.values()).hasSize(5);
    }
}
