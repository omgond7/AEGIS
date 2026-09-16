package com.aegis.integration;

import com.aegis.dto.request.CompleteTaskRequest;
import com.aegis.dto.request.CreateTaskRequest;
import com.aegis.dto.request.CreateWorkflowRequest;
import com.aegis.dto.response.WorkflowDetailResponse;
import com.aegis.dto.response.WorkflowResponse;
import com.aegis.exception.ConflictException;
import com.aegis.model.Task;
import com.aegis.model.Workflow;
import com.aegis.model.enums.TaskStatus;
import com.aegis.model.enums.TaskType;
import com.aegis.model.enums.WorkflowStatus;
import com.aegis.repository.TaskRepository;
import com.aegis.repository.WorkflowRepository;
import com.aegis.service.TaskService;
import com.aegis.service.WorkflowService;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WorkflowCancellationIntegrationTest extends BaseIntegrationTest {

    @Autowired
    private WorkflowService workflowService;

    @Autowired
    private TaskService taskService;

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
    @DisplayName("AC1 & AC3: Cancelling a running workflow sets all non-terminal tasks to CANCELLED and workflow to CANCELLED with completed_at")
    void cancelRunningWorkflowSetsNonTerminalTasksToCancelled() {
        Workflow wf = createRunningWorkflow("cancel-running-wf");
        UUID wfId = wf.getId();

        UUID tPending = UUID.randomUUID();
        UUID tQueued = UUID.randomUUID();
        UUID tLeased = UUID.randomUUID();
        UUID tRunning = UUID.randomUUID();

        taskRepository.createBatchWithDependencies(List.of(
                Task.builder().id(tPending).workflowId(wfId).name("t-pending").type(TaskType.STANDARD).build(),
                Task.builder().id(tQueued).workflowId(wfId).name("t-queued").type(TaskType.STANDARD).build(),
                Task.builder().id(tLeased).workflowId(wfId).name("t-leased").type(TaskType.STANDARD).build(),
                Task.builder().id(tRunning).workflowId(wfId).name("t-running").type(TaskType.STANDARD).build()
        ), Map.of());

        // Set non-terminal statuses
        taskRepository.updateStatus(tQueued, TaskStatus.QUEUED.name());
        taskRepository.updateStatus(tLeased, TaskStatus.LEASED.name());
        taskRepository.updateStatus(tRunning, TaskStatus.RUNNING.name());
        // tPending remains PENDING

        // Execute workflow cancellation
        WorkflowResponse cancelResponse = workflowService.cancelWorkflow(wfId);

        // Verify workflow status and completed_at
        assertThat(cancelResponse.status()).isEqualTo(WorkflowStatus.CANCELLED.name());
        assertThat(cancelResponse.completedAt()).isNotNull();

        Workflow persistedWf = workflowRepository.findById(wfId).orElseThrow();
        assertThat(persistedWf.getStatus()).isEqualTo(WorkflowStatus.CANCELLED);
        assertThat(persistedWf.getCompletedAt()).isNotNull();
        assertThat(persistedWf.getCompletedAt()).isBeforeOrEqualTo(Instant.now());

        // Verify all non-terminal tasks transitioned to CANCELLED with completed_at populated
        List<Task> tasks = taskRepository.findByWorkflowId(wfId);
        assertThat(tasks).hasSize(4);
        for (Task task : tasks) {
            assertThat(task.getStatus())
                    .as("Task %s status should be CANCELLED", task.getName())
                    .isEqualTo(TaskStatus.CANCELLED);
            assertThat(task.getCompletedAt())
                    .as("Task %s completed_at should be populated", task.getName())
                    .isNotNull();
        }
    }

    @Test
    @DisplayName("AC2: Cancelling a workflow does not affect already-terminal tasks (SUCCEEDED, FAILED, TIMED_OUT, DEAD_LETTERED)")
    void cancelWorkflowPreservesAlreadyTerminalTasks() {
        Workflow wf = createRunningWorkflow("cancel-terminal-preservation-wf");
        UUID wfId = wf.getId();

        UUID tSucceeded = UUID.randomUUID();
        UUID tFailed = UUID.randomUUID();
        UUID tTimedOut = UUID.randomUUID();
        UUID tDeadLettered = UUID.randomUUID();
        UUID tPending = UUID.randomUUID();
        UUID tRunning = UUID.randomUUID();

        taskRepository.createBatchWithDependencies(List.of(
                Task.builder().id(tSucceeded).workflowId(wfId).name("t-succ").type(TaskType.STANDARD).build(),
                Task.builder().id(tFailed).workflowId(wfId).name("t-fail").type(TaskType.STANDARD).build(),
                Task.builder().id(tTimedOut).workflowId(wfId).name("t-timeout").type(TaskType.STANDARD).build(),
                Task.builder().id(tDeadLettered).workflowId(wfId).name("t-dlq").type(TaskType.STANDARD).build(),
                Task.builder().id(tPending).workflowId(wfId).name("t-pend").type(TaskType.STANDARD).build(),
                Task.builder().id(tRunning).workflowId(wfId).name("t-run").type(TaskType.STANDARD).build()
        ), Map.of());

        // Set initial statuses
        taskRepository.updateStatus(tSucceeded, TaskStatus.SUCCEEDED.name());
        taskRepository.updateStatus(tFailed, TaskStatus.FAILED.name());
        taskRepository.updateStatus(tTimedOut, TaskStatus.TIMED_OUT.name());
        taskRepository.updateStatus(tDeadLettered, TaskStatus.DEAD_LETTERED.name());
        taskRepository.updateStatus(tRunning, TaskStatus.RUNNING.name());

        Instant originalSucceededCompletedAt = taskRepository.findById(tSucceeded).orElseThrow().getCompletedAt();
        assertThat(originalSucceededCompletedAt).isNotNull();

        // Cancel workflow
        workflowService.cancelWorkflow(wfId);

        // Verify terminal tasks are unchanged
        Task taskSucc = taskRepository.findById(tSucceeded).orElseThrow();
        assertThat(taskSucc.getStatus()).isEqualTo(TaskStatus.SUCCEEDED);
        assertThat(taskSucc.getCompletedAt()).isEqualTo(originalSucceededCompletedAt);

        Task taskFail = taskRepository.findById(tFailed).orElseThrow();
        assertThat(taskFail.getStatus()).isEqualTo(TaskStatus.FAILED);

        Task taskTimeout = taskRepository.findById(tTimedOut).orElseThrow();
        assertThat(taskTimeout.getStatus()).isEqualTo(TaskStatus.TIMED_OUT);

        Task taskDlq = taskRepository.findById(tDeadLettered).orElseThrow();
        assertThat(taskDlq.getStatus()).isEqualTo(TaskStatus.DEAD_LETTERED);

        // Verify non-terminal tasks were cancelled
        Task taskPend = taskRepository.findById(tPending).orElseThrow();
        assertThat(taskPend.getStatus()).isEqualTo(TaskStatus.CANCELLED);
        assertThat(taskPend.getCompletedAt()).isNotNull();

        Task taskRun = taskRepository.findById(tRunning).orElseThrow();
        assertThat(taskRun.getStatus()).isEqualTo(TaskStatus.CANCELLED);
        assertThat(taskRun.getCompletedAt()).isNotNull();
    }

    @Test
    @DisplayName("Cancel workflow in CREATED status cancels the workflow and all pending tasks")
    void cancelCreatedWorkflowSetsPendingTasksToCancelled() {
        CreateWorkflowRequest request = new CreateWorkflowRequest(
                "created-cancel-wf",
                "Created workflow to be cancelled",
                10,
                null,
                List.of(
                        new CreateTaskRequest("step-1"),
                        new CreateTaskRequest("step-2", List.of("step-1"))
                )
        );
        WorkflowDetailResponse wfResp = workflowService.createWorkflow(request);
        UUID wfId = wfResp.workflow().id();

        // Verify CREATED state
        Workflow wf = workflowRepository.findById(wfId).orElseThrow();
        assertThat(wf.getStatus()).isEqualTo(WorkflowStatus.CREATED);

        // Cancel workflow directly from CREATED
        WorkflowResponse cancelResp = workflowService.cancelWorkflow(wfId);

        assertThat(cancelResp.status()).isEqualTo(WorkflowStatus.CANCELLED.name());
        assertThat(cancelResp.completedAt()).isNotNull();

        List<Task> tasks = taskRepository.findByWorkflowId(wfId);
        assertThat(tasks).allMatch(t -> t.getStatus() == TaskStatus.CANCELLED);
    }

    @Test
    @DisplayName("Cancelling an already-terminal workflow (COMPLETED, FAILED, CANCELLED) throws 409 Conflict")
    void cancellingTerminalWorkflowThrowsConflict() {
        // 1. Test COMPLETED workflow
        Workflow completedWf = createRunningWorkflow("already-completed-wf");
        workflowRepository.setCompleted(completedWf.getId());

        assertThatThrownBy(() -> workflowService.cancelWorkflow(completedWf.getId()))
                .isInstanceOf(ConflictException.class)
                .hasMessageContaining("Cannot cancel workflow in terminal status: COMPLETED");

        // 2. Test FAILED workflow
        Workflow failedWf = createRunningWorkflow("already-failed-wf");
        workflowRepository.setFailed(failedWf.getId());

        assertThatThrownBy(() -> workflowService.cancelWorkflow(failedWf.getId()))
                .isInstanceOf(ConflictException.class)
                .hasMessageContaining("Cannot cancel workflow in terminal status: FAILED");

        // 3. Test CANCELLED workflow (second cancel attempt)
        Workflow cancelledWf = createRunningWorkflow("already-cancelled-wf");
        workflowService.cancelWorkflow(cancelledWf.getId());

        assertThatThrownBy(() -> workflowService.cancelWorkflow(cancelledWf.getId()))
                .isInstanceOf(ConflictException.class)
                .hasMessageContaining("Cannot cancel workflow in terminal status: CANCELLED");
    }

    @Test
    @DisplayName("Cancelled tasks cannot be claimed by workers and reject completion attempts")
    void cancelledTasksCannotBeClaimedOrCompleted() {
        Workflow wf = createRunningWorkflow("rejection-after-cancel-wf");
        UUID wfId = wf.getId();

        UUID taskId = UUID.randomUUID();
        taskRepository.createBatchWithDependencies(List.of(
                Task.builder().id(taskId).workflowId(wfId).name("claim-cancel-task").type(TaskType.STANDARD).build()
        ), Map.of());

        // Queue task and claim it
        taskRepository.enqueueTasks(List.of(taskId));
        UUID workerId = UUID.randomUUID();
        Task claimed = taskRepository.claimTask(workerId, null).orElseThrow();
        UUID leaseId = claimed.getLeaseId();

        // Cancel workflow while task is LEASED
        workflowService.cancelWorkflow(wfId);

        Task cancelledTask = taskRepository.findById(taskId).orElseThrow();
        assertThat(cancelledTask.getStatus()).isEqualTo(TaskStatus.CANCELLED);

        // 1. Worker attempts to claim another task -> queue is empty
        assertThat(taskRepository.claimTask(workerId, null)).isEmpty();

        // 2. Worker attempts to complete the cancelled task with old lease ID -> rejected
        assertThatThrownBy(() -> taskService.completeTask(taskId, new CompleteTaskRequest(leaseId, Map.of("result", "ok"))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Invalid task state transition: CANCELLED → SUCCEEDED");
    }
}
