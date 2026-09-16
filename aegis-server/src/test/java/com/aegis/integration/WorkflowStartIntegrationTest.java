package com.aegis.integration;

import com.aegis.dto.request.CreateTaskRequest;
import com.aegis.dto.request.CreateWorkflowRequest;
import com.aegis.dto.response.WorkflowDetailResponse;
import com.aegis.dto.response.WorkflowResponse;
import com.aegis.exception.ConflictException;
import com.aegis.model.Task;
import com.aegis.model.enums.TaskStatus;
import com.aegis.model.enums.WorkflowStatus;
import com.aegis.repository.TaskRepository;
import com.aegis.service.WorkflowService;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

class WorkflowStartIntegrationTest extends BaseIntegrationTest {

    @Autowired
    private WorkflowService workflowService;

    @Autowired
    private TaskRepository taskRepository;

    @Test
    @DisplayName("AC1 & AC2: Linear DAG A -> B -> C: on start, root task A is QUEUED immediately; B & C remain PENDING")
    void linearDagStartEnqueuesOnlyRootTaskImmediately() {
        CreateWorkflowRequest request = new CreateWorkflowRequest(
                "linear-start-wf",
                "Testing immediate root task scheduling on start",
                10,
                null,
                List.of(
                        new CreateTaskRequest("step-A", "STANDARD", 10, null),
                        new CreateTaskRequest("step-B", "STANDARD", 10, List.of("step-A")),
                        new CreateTaskRequest("step-C", "STANDARD", 10, List.of("step-B"))
                )
        );

        WorkflowDetailResponse created = workflowService.createWorkflow(request);
        UUID wfId = created.workflow().id();

        // Start workflow
        WorkflowResponse started = workflowService.startWorkflow(wfId);
        assertThat(started.status()).isEqualTo(WorkflowStatus.RUNNING.name());

        List<Task> tasks = taskRepository.findByWorkflowId(wfId);
        Map<String, Task> taskMap = tasks.stream().collect(Collectors.toMap(Task::getName, t -> t));

        // Root task A must be QUEUED with non-null queued_at
        Task taskA = taskMap.get("step-A");
        assertThat(taskA.getStatus()).isEqualTo(TaskStatus.QUEUED);
        assertThat(taskA.getQueuedAt()).isNotNull();

        // Dependent tasks B and C must remain PENDING with null queued_at
        Task taskB = taskMap.get("step-B");
        assertThat(taskB.getStatus()).isEqualTo(TaskStatus.PENDING);
        assertThat(taskB.getQueuedAt()).isNull();

        Task taskC = taskMap.get("step-C");
        assertThat(taskC.getStatus()).isEqualTo(TaskStatus.PENDING);
        assertThat(taskC.getQueuedAt()).isNull();
    }

    @Test
    @DisplayName("Diamond DAG A -> (B, C) -> D: on start, only root task A is QUEUED immediately; B, C, D remain PENDING")
    void diamondDagStartEnqueuesOnlyRootTaskImmediately() {
        CreateWorkflowRequest request = new CreateWorkflowRequest(
                "diamond-start-wf",
                "Testing diamond DAG start",
                20,
                null,
                List.of(
                        new CreateTaskRequest("split-A", "STANDARD", 20, null),
                        new CreateTaskRequest("branch-B", "STANDARD", 15, List.of("split-A")),
                        new CreateTaskRequest("branch-C", "STANDARD", 15, List.of("split-A")),
                        new CreateTaskRequest("join-D", "STANDARD", 10, List.of("branch-B", "branch-C"))
                )
        );

        WorkflowDetailResponse created = workflowService.createWorkflow(request);
        UUID wfId = created.workflow().id();

        workflowService.startWorkflow(wfId);

        List<Task> tasks = taskRepository.findByWorkflowId(wfId);
        Map<String, Task> taskMap = tasks.stream().collect(Collectors.toMap(Task::getName, t -> t));

        // Only split-A is QUEUED
        assertThat(taskMap.get("split-A").getStatus()).isEqualTo(TaskStatus.QUEUED);
        assertThat(taskMap.get("split-A").getQueuedAt()).isNotNull();

        // Non-roots are PENDING
        assertThat(taskMap.get("branch-B").getStatus()).isEqualTo(TaskStatus.PENDING);
        assertThat(taskMap.get("branch-C").getStatus()).isEqualTo(TaskStatus.PENDING);
        assertThat(taskMap.get("join-D").getStatus()).isEqualTo(TaskStatus.PENDING);
    }

    @Test
    @DisplayName("Multiple independent roots: on start, all root tasks are QUEUED immediately; non-roots remain PENDING")
    void multipleRootsStartEnqueuesAllRootsImmediately() {
        CreateWorkflowRequest request = new CreateWorkflowRequest(
                "multi-root-start-wf",
                "Testing multiple roots start",
                50,
                null,
                List.of(
                        new CreateTaskRequest("root-1", "STANDARD", 80, null),
                        new CreateTaskRequest("root-2", "STANDARD", 40, null),
                        new CreateTaskRequest("child-1", "STANDARD", 10, List.of("root-1")),
                        new CreateTaskRequest("child-2", "STANDARD", 10, List.of("root-2"))
                )
        );

        WorkflowDetailResponse created = workflowService.createWorkflow(request);
        UUID wfId = created.workflow().id();

        workflowService.startWorkflow(wfId);

        List<Task> tasks = taskRepository.findByWorkflowId(wfId);
        Map<String, Task> taskMap = tasks.stream().collect(Collectors.toMap(Task::getName, t -> t));

        // Both roots are QUEUED
        assertThat(taskMap.get("root-1").getStatus()).isEqualTo(TaskStatus.QUEUED);
        assertThat(taskMap.get("root-2").getStatus()).isEqualTo(TaskStatus.QUEUED);

        // Children are PENDING
        assertThat(taskMap.get("child-1").getStatus()).isEqualTo(TaskStatus.PENDING);
        assertThat(taskMap.get("child-2").getStatus()).isEqualTo(TaskStatus.PENDING);
    }

    @Test
    @DisplayName("Disconnected parallel tasks (all are roots): all tasks are QUEUED immediately on start")
    void disconnectedParallelTasksEnqueuedImmediatelyOnStart() {
        CreateWorkflowRequest request = new CreateWorkflowRequest(
                "parallel-start-wf",
                "Testing parallel root tasks",
                5,
                null,
                List.of(
                        new CreateTaskRequest("par-1"),
                        new CreateTaskRequest("par-2"),
                        new CreateTaskRequest("par-3")
                )
        );

        WorkflowDetailResponse created = workflowService.createWorkflow(request);
        UUID wfId = created.workflow().id();

        workflowService.startWorkflow(wfId);

        List<Task> tasks = taskRepository.findByWorkflowId(wfId);
        assertThat(tasks).extracting(Task::getStatus).containsOnly(TaskStatus.QUEUED);
    }

    @Test
    @DisplayName("Starting already RUNNING or CANCELLED workflow rejects with ConflictException")
    void startingNonCreatedWorkflowRejectsWithConflict() {
        CreateWorkflowRequest request = new CreateWorkflowRequest(
                "conflict-start-wf",
                null,
                1,
                null,
                List.of(new CreateTaskRequest("t1"))
        );

        WorkflowDetailResponse created = workflowService.createWorkflow(request);
        UUID wfId = created.workflow().id();

        // First start succeeds
        workflowService.startWorkflow(wfId);

        // Second start fails with WORKFLOW_ALREADY_RUNNING
        ConflictException ex1 = assertThrows(ConflictException.class, () -> workflowService.startWorkflow(wfId));
        assertThat(ex1.getCode()).isEqualTo("WORKFLOW_ALREADY_RUNNING");

        // Cancel workflow
        workflowService.cancelWorkflow(wfId);

        // Third start fails with INVALID_STATE_TRANSITION
        ConflictException ex2 = assertThrows(ConflictException.class, () -> workflowService.startWorkflow(wfId));
        assertThat(ex2.getCode()).isEqualTo("INVALID_STATE_TRANSITION");
    }
}
