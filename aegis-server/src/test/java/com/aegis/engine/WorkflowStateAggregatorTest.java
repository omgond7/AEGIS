package com.aegis.engine;

import com.aegis.model.enums.TaskStatus;
import com.aegis.model.enums.WorkflowStatus;
import com.aegis.repository.TaskRepository;
import com.aegis.repository.WorkflowRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class WorkflowStateAggregatorTest {

    @Mock
    private WorkflowRepository workflowRepository;

    @Mock
    private TaskRepository taskRepository;

    private WorkflowStateAggregator workflowStateAggregator;

    @BeforeEach
    void setUp() {
        workflowStateAggregator = new WorkflowStateAggregator(workflowRepository, taskRepository);
    }

    @Test
    @DisplayName("AC1: All tasks SUCCEEDED aggregates to WorkflowStatus.COMPLETED")
    void shouldAggregateAllSucceededToCompleted() {
        Map<String, Integer> counts = Map.of("SUCCEEDED", 5);
        WorkflowStatus status = workflowStateAggregator.aggregateStatus(counts);
        assertThat(status).isEqualTo(WorkflowStatus.COMPLETED);

        WorkflowStatus inMemoryStatus = workflowStateAggregator.aggregateTaskStatuses(
                List.of(TaskStatus.SUCCEEDED, TaskStatus.SUCCEEDED, TaskStatus.SUCCEEDED)
        );
        assertThat(inMemoryStatus).isEqualTo(WorkflowStatus.COMPLETED);
    }

    @Test
    @DisplayName("AC2: Any task DEAD_LETTERED aggregates to WorkflowStatus.FAILED")
    void shouldAggregateAnyDeadLetteredToFailed() {
        Map<String, Integer> counts = Map.of(
                "SUCCEEDED", 4,
                "DEAD_LETTERED", 1
        );
        WorkflowStatus status = workflowStateAggregator.aggregateStatus(counts);
        assertThat(status).isEqualTo(WorkflowStatus.FAILED);

        WorkflowStatus inMemoryStatus = workflowStateAggregator.aggregateTaskStatuses(
                List.of(TaskStatus.SUCCEEDED, TaskStatus.DEAD_LETTERED, TaskStatus.RUNNING)
        );
        assertThat(inMemoryStatus).isEqualTo(WorkflowStatus.FAILED);
    }

    @Test
    @DisplayName("Active or pending tasks without dead-letters aggregate to WorkflowStatus.RUNNING")
    void shouldAggregateActiveOrPendingTasksToRunning() {
        Map<String, Integer> counts = Map.of(
                "SUCCEEDED", 2,
                "RUNNING", 1,
                "PENDING", 2
        );
        WorkflowStatus status = workflowStateAggregator.aggregateStatus(counts);
        assertThat(status).isEqualTo(WorkflowStatus.RUNNING);

        WorkflowStatus inMemoryStatus = workflowStateAggregator.aggregateTaskStatuses(
                List.of(TaskStatus.SUCCEEDED, TaskStatus.QUEUED, TaskStatus.PENDING)
        );
        assertThat(inMemoryStatus).isEqualTo(WorkflowStatus.RUNNING);
    }

    @Test
    @DisplayName("Empty or null tasks aggregate to WorkflowStatus.RUNNING")
    void shouldHandleEmptyOrNullTasksAsRunning() {
        assertThat(workflowStateAggregator.aggregateStatus(Collections.emptyMap())).isEqualTo(WorkflowStatus.RUNNING);
        assertThat(workflowStateAggregator.aggregateStatus(null)).isEqualTo(WorkflowStatus.RUNNING);
        assertThat(workflowStateAggregator.aggregateTaskStatuses(Collections.emptyList())).isEqualTo(WorkflowStatus.RUNNING);
        assertThat(workflowStateAggregator.aggregateTaskStatuses(null)).isEqualTo(WorkflowStatus.RUNNING);
    }

    @Test
    @DisplayName("evaluateWorkflowCompletion updates repository to COMPLETED when all tasks succeeded")
    void evaluateWorkflowCompletionUpdatesCompletedInRepository() {
        UUID wfId = UUID.randomUUID();
        when(taskRepository.countByStatusForWorkflow(wfId)).thenReturn(List.of(
                Map.of("status", "SUCCEEDED", "cnt", 4)
        ));
        when(workflowRepository.setCompleted(wfId)).thenReturn(1);

        Optional<WorkflowStatus> result = workflowStateAggregator.evaluateWorkflowCompletion(wfId);

        assertThat(result).contains(WorkflowStatus.COMPLETED);
        verify(workflowRepository).setCompleted(wfId);
        verify(workflowRepository, never()).setFailed(any());
    }

    @Test
    @DisplayName("evaluateWorkflowCompletion updates repository to FAILED when any task is dead-lettered")
    void evaluateWorkflowCompletionUpdatesFailedInRepository() {
        UUID wfId = UUID.randomUUID();
        when(taskRepository.countByStatusForWorkflow(wfId)).thenReturn(List.of(
                Map.of("status", "SUCCEEDED", "cnt", 2),
                Map.of("status", "DEAD_LETTERED", "cnt", 1)
        ));
        when(workflowRepository.setFailed(wfId)).thenReturn(1);

        Optional<WorkflowStatus> result = workflowStateAggregator.evaluateWorkflowCompletion(wfId);

        assertThat(result).contains(WorkflowStatus.FAILED);
        verify(workflowRepository).setFailed(wfId);
        verify(workflowRepository, never()).setCompleted(any());
    }

    @Test
    @DisplayName("evaluateWorkflowCompletion leaves workflow RUNNING without calling setCompleted or setFailed")
    void evaluateWorkflowCompletionLeavesRunningWithoutUpdatingDatabase() {
        UUID wfId = UUID.randomUUID();
        when(taskRepository.countByStatusForWorkflow(wfId)).thenReturn(List.of(
                Map.of("status", "SUCCEEDED", "cnt", 1),
                Map.of("status", "RUNNING", "cnt", 1)
        ));

        Optional<WorkflowStatus> result = workflowStateAggregator.evaluateWorkflowCompletion(wfId);

        assertThat(result).contains(WorkflowStatus.RUNNING);
        verify(workflowRepository, never()).setCompleted(any());
        verify(workflowRepository, never()).setFailed(any());
    }

    @Test
    @DisplayName("evaluateWorkflowCompletion handles null workflow ID gracefully")
    void evaluateWorkflowCompletionHandlesNullWorkflowIdGracefully() {
        Optional<WorkflowStatus> result = workflowStateAggregator.evaluateWorkflowCompletion(null);
        assertThat(result).isEmpty();
        verifyNoInteractions(taskRepository);
        verifyNoInteractions(workflowRepository);
    }

    @Test
    @DisplayName("evaluateWorkflowCompletion catches exceptions and returns Optional.empty()")
    void evaluateWorkflowCompletionHandlesExceptionsGracefully() {
        UUID wfId = UUID.randomUUID();
        when(taskRepository.countByStatusForWorkflow(wfId)).thenThrow(new RuntimeException("DB Connection lost"));

        Optional<WorkflowStatus> result = workflowStateAggregator.evaluateWorkflowCompletion(wfId);
        assertThat(result).isEmpty();
    }
}
