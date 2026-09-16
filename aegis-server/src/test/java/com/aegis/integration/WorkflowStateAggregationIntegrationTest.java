package com.aegis.integration;

import com.aegis.engine.WorkflowStateAggregator;
import com.aegis.model.Task;
import com.aegis.model.Workflow;
import com.aegis.model.enums.TaskStatus;
import com.aegis.model.enums.TaskType;
import com.aegis.model.enums.WorkflowStatus;
import com.aegis.repository.TaskRepository;
import com.aegis.repository.WorkflowRepository;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class WorkflowStateAggregationIntegrationTest extends BaseIntegrationTest {

    @Autowired
    private WorkflowStateAggregator workflowStateAggregator;

    @Autowired
    private WorkflowRepository workflowRepository;

    @Autowired
    private TaskRepository taskRepository;

    private Workflow createRunningWorkflow(String name) {
        return workflowRepository.save(Workflow.builder()
                .name(name)
                .status(WorkflowStatus.RUNNING)
                .metadata(Map.of())
                .createdAt(Instant.now())
                .updatedAt(Instant.now())
                .build());
    }

    @Test
    @DisplayName("AC1: When all tasks are SUCCEEDED, workflow transitions to COMPLETED with completed_at timestamp")
    void shouldMarkWorkflowCompletedWhenAllTasksSucceeded() {
        Workflow wf = createRunningWorkflow("completed-agg-wf");
        UUID wfId = wf.getId();

        UUID t1 = UUID.randomUUID();
        UUID t2 = UUID.randomUUID();
        UUID t3 = UUID.randomUUID();

        taskRepository.createBatchWithDependencies(List.of(
                Task.builder().id(t1).workflowId(wfId).name("t1").type(TaskType.STANDARD).build(),
                Task.builder().id(t2).workflowId(wfId).name("t2").type(TaskType.STANDARD).build(),
                Task.builder().id(t3).workflowId(wfId).name("t3").type(TaskType.STANDARD).build()
        ), Map.of());

        // Mark all 3 tasks as SUCCEEDED
        taskRepository.updateStatus(t1, TaskStatus.SUCCEEDED.name());
        taskRepository.updateStatus(t2, TaskStatus.SUCCEEDED.name());
        taskRepository.updateStatus(t3, TaskStatus.SUCCEEDED.name());

        Optional<WorkflowStatus> evaluated = workflowStateAggregator.evaluateWorkflowCompletion(wfId);

        assertThat(evaluated).contains(WorkflowStatus.COMPLETED);

        Workflow updated = workflowRepository.findById(wfId).orElseThrow();
        assertThat(updated.getStatus()).isEqualTo(WorkflowStatus.COMPLETED);
        assertThat(updated.getCompletedAt()).isNotNull();
    }

    @Test
    @DisplayName("AC2: When any task is DEAD_LETTERED, workflow transitions to FAILED with completed_at timestamp")
    void shouldMarkWorkflowFailedWhenAnyTaskDeadLettered() {
        Workflow wf = createRunningWorkflow("failed-agg-wf");
        UUID wfId = wf.getId();

        UUID t1 = UUID.randomUUID();
        UUID t2 = UUID.randomUUID();
        UUID t3 = UUID.randomUUID();

        taskRepository.createBatchWithDependencies(List.of(
                Task.builder().id(t1).workflowId(wfId).name("t1").type(TaskType.STANDARD).build(),
                Task.builder().id(t2).workflowId(wfId).name("t2").type(TaskType.STANDARD).build(),
                Task.builder().id(t3).workflowId(wfId).name("t3").type(TaskType.STANDARD).build()
        ), Map.of());

        // 2 succeeded, 1 dead lettered
        taskRepository.updateStatus(t1, TaskStatus.SUCCEEDED.name());
        taskRepository.updateStatus(t2, TaskStatus.SUCCEEDED.name());
        taskRepository.updateStatus(t3, TaskStatus.DEAD_LETTERED.name());

        Optional<WorkflowStatus> evaluated = workflowStateAggregator.evaluateWorkflowCompletion(wfId);

        assertThat(evaluated).contains(WorkflowStatus.FAILED);

        Workflow updated = workflowRepository.findById(wfId).orElseThrow();
        assertThat(updated.getStatus()).isEqualTo(WorkflowStatus.FAILED);
        assertThat(updated.getCompletedAt()).isNotNull();
    }

    @Test
    @DisplayName("When tasks are still in-progress, workflow stays RUNNING with completed_at null")
    void shouldLeaveWorkflowRunningWhenTasksArePendingOrActive() {
        Workflow wf = createRunningWorkflow("running-agg-wf");
        UUID wfId = wf.getId();

        UUID t1 = UUID.randomUUID();
        UUID t2 = UUID.randomUUID();
        UUID t3 = UUID.randomUUID();

        taskRepository.createBatchWithDependencies(List.of(
                Task.builder().id(t1).workflowId(wfId).name("t1").type(TaskType.STANDARD).build(),
                Task.builder().id(t2).workflowId(wfId).name("t2").type(TaskType.STANDARD).build(),
                Task.builder().id(t3).workflowId(wfId).name("t3").type(TaskType.STANDARD).build()
        ), Map.of());

        // 1 succeeded, 1 running, 1 pending
        taskRepository.updateStatus(t1, TaskStatus.SUCCEEDED.name());
        taskRepository.updateStatus(t2, TaskStatus.RUNNING.name());

        Optional<WorkflowStatus> evaluated = workflowStateAggregator.evaluateWorkflowCompletion(wfId);

        assertThat(evaluated).contains(WorkflowStatus.RUNNING);

        Workflow updated = workflowRepository.findById(wfId).orElseThrow();
        assertThat(updated.getStatus()).isEqualTo(WorkflowStatus.RUNNING);
        assertThat(updated.getCompletedAt()).isNull();
    }

    @Test
    @DisplayName("Terminal workflow is idempotent and remains completed on repeated evaluations")
    void terminalWorkflowIsIdempotentOnRepeatedEvaluations() {
        Workflow wf = createRunningWorkflow("idempotent-agg-wf");
        UUID wfId = wf.getId();

        UUID t1 = UUID.randomUUID();
        taskRepository.createBatchWithDependencies(
                List.of(Task.builder().id(t1).workflowId(wfId).name("t1").type(TaskType.STANDARD).build()),
                Map.of()
        );
        taskRepository.updateStatus(t1, TaskStatus.SUCCEEDED.name());

        // First evaluation: marks COMPLETED
        Optional<WorkflowStatus> first = workflowStateAggregator.evaluateWorkflowCompletion(wfId);
        assertThat(first).contains(WorkflowStatus.COMPLETED);
        Workflow firstWf = workflowRepository.findById(wfId).orElseThrow();
        int versionAfterFirst = firstWf.getVersion();

        // Repeated evaluation
        Optional<WorkflowStatus> second = workflowStateAggregator.evaluateWorkflowCompletion(wfId);
        assertThat(second).contains(WorkflowStatus.COMPLETED);
        Workflow secondWf = workflowRepository.findById(wfId).orElseThrow();
        assertThat(secondWf.getStatus()).isEqualTo(WorkflowStatus.COMPLETED);
        assertThat(secondWf.getVersion()).isEqualTo(versionAfterFirst);
    }
}
