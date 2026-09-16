package com.aegis.integration;

import com.aegis.engine.SchedulerEngine;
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
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class SchedulerIntegrationTest extends BaseIntegrationTest {

    @Autowired
    private SchedulerEngine schedulerEngine;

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
    @DisplayName("AC1 & AC2: Scheduler transitions ready tasks PENDING -> QUEUED, while tasks with unmet deps stay PENDING")
    void shouldScheduleReadyTasksAndLeaveUnmetPending() {
        Workflow wf = createRunningWorkflow("scheduler-dag-wf");
        UUID wfId = wf.getId();

        UUID idA = UUID.randomUUID();
        UUID idB = UUID.randomUUID();

        Task taskA = Task.builder().id(idA).workflowId(wfId).name("step-A").type(TaskType.STANDARD).priority(10).build();
        Task taskB = Task.builder().id(idB).workflowId(wfId).name("step-B").type(TaskType.STANDARD).priority(10).build();

        // B depends on A
        taskRepository.createBatchWithDependencies(List.of(taskA, taskB), Map.of(idB, List.of(idA)));

        // Verify initial state: both PENDING
        assertThat(taskRepository.findById(idA).orElseThrow().getStatus()).isEqualTo(TaskStatus.PENDING);
        assertThat(taskRepository.findById(idB).orElseThrow().getStatus()).isEqualTo(TaskStatus.PENDING);

        // Run scheduler tick
        schedulerEngine.tick();

        // Root task A should now be QUEUED, queued_at populated
        Task queuedA = taskRepository.findById(idA).orElseThrow();
        assertThat(queuedA.getStatus()).isEqualTo(TaskStatus.QUEUED);
        assertThat(queuedA.getQueuedAt()).isNotNull();

        // Downstream task B must still be PENDING (A is not yet SUCCEEDED)
        Task pendingB = taskRepository.findById(idB).orElseThrow();
        assertThat(pendingB.getStatus()).isEqualTo(TaskStatus.PENDING);
        assertThat(pendingB.getQueuedAt()).isNull();

        // Simulate A completing successfully
        taskRepository.updateStatus(idA, TaskStatus.SUCCEEDED.name());

        // Run scheduler tick again
        schedulerEngine.tick();

        // Downstream task B should now be transitioned to QUEUED
        Task queuedB = taskRepository.findById(idB).orElseThrow();
        assertThat(queuedB.getStatus()).isEqualTo(TaskStatus.QUEUED);
        assertThat(queuedB.getQueuedAt()).isNotNull();
    }

    @Test
    @DisplayName("Scheduler detects all tasks SUCCEEDED and marks workflow COMPLETED with completed_at timestamp")
    void shouldTransitionWorkflowToCompletedWhenAllTasksSucceeded() {
        Workflow wf = createRunningWorkflow("completion-wf");
        UUID wfId = wf.getId();

        UUID id1 = UUID.randomUUID();
        UUID id2 = UUID.randomUUID();

        Task task1 = Task.builder().id(id1).workflowId(wfId).name("task-1").type(TaskType.STANDARD).build();
        Task task2 = Task.builder().id(id2).workflowId(wfId).name("task-2").type(TaskType.STANDARD).build();

        taskRepository.createBatchWithDependencies(List.of(task1, task2), Map.of());

        // Mark both tasks as SUCCEEDED
        taskRepository.updateStatus(id1, TaskStatus.SUCCEEDED.name());
        taskRepository.updateStatus(id2, TaskStatus.SUCCEEDED.name());

        // Run scheduler tick
        schedulerEngine.tick();

        // Verify workflow transitioned to COMPLETED
        Workflow updatedWf = workflowRepository.findById(wfId).orElseThrow();
        assertThat(updatedWf.getStatus()).isEqualTo(WorkflowStatus.COMPLETED);
        assertThat(updatedWf.getCompletedAt()).isNotNull();
    }

    @Test
    @DisplayName("Scheduler detects DEAD_LETTERED task and marks workflow FAILED")
    void shouldTransitionWorkflowToFailedWhenTaskIsDeadLettered() {
        Workflow wf = createRunningWorkflow("failed-wf");
        UUID wfId = wf.getId();

        UUID id1 = UUID.randomUUID();
        UUID id2 = UUID.randomUUID();

        Task task1 = Task.builder().id(id1).workflowId(wfId).name("task-1").type(TaskType.STANDARD).build();
        Task task2 = Task.builder().id(id2).workflowId(wfId).name("task-2").type(TaskType.STANDARD).build();

        taskRepository.createBatchWithDependencies(List.of(task1, task2), Map.of());

        // Mark task 1 as SUCCEEDED, task 2 as DEAD_LETTERED
        taskRepository.updateStatus(id1, TaskStatus.SUCCEEDED.name());
        taskRepository.updateStatus(id2, TaskStatus.DEAD_LETTERED.name());

        // Run scheduler tick
        schedulerEngine.tick();

        // Verify workflow transitioned to FAILED
        Workflow updatedWf = workflowRepository.findById(wfId).orElseThrow();
        assertThat(updatedWf.getStatus()).isEqualTo(WorkflowStatus.FAILED);
        assertThat(updatedWf.getCompletedAt()).isNotNull();
    }
}
