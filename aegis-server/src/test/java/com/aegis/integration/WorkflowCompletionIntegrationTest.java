package com.aegis.integration;

import com.aegis.dto.request.CreateTaskRequest;
import com.aegis.dto.request.CreateWorkflowRequest;
import com.aegis.dto.response.WorkflowDetailResponse;
import com.aegis.engine.SchedulerEngine;
import com.aegis.model.Task;
import com.aegis.model.Workflow;
import com.aegis.model.enums.TaskStatus;
import com.aegis.model.enums.TaskType;
import com.aegis.model.enums.WorkflowStatus;
import com.aegis.repository.TaskRepository;
import com.aegis.repository.WorkflowRepository;
import com.aegis.service.WorkflowService;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

class WorkflowCompletionIntegrationTest extends BaseIntegrationTest {

    @Autowired
    private SchedulerEngine schedulerEngine;

    @Autowired
    private WorkflowService workflowService;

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
    @DisplayName("AC1: All tasks SUCCEEDED -> scheduler detects completion and sets status COMPLETED with completed_at timestamp")
    void allTasksSucceededMarksWorkflowCompletedWithTimestamp() {
        // Create workflow with linear DAG: task-A -> task-B
        CreateWorkflowRequest request = new CreateWorkflowRequest(
                "linear-completion-wf",
                "Completion test workflow",
                10,
                null,
                List.of(
                        new CreateTaskRequest("task-A"),
                        new CreateTaskRequest("task-B", List.of("task-A"))
                )
        );
        WorkflowDetailResponse wfResp = workflowService.createWorkflow(request);
        UUID wfId = wfResp.workflow().id();

        // Start workflow: task-A becomes QUEUED, task-B remains PENDING
        workflowService.startWorkflow(wfId);

        List<Task> tasks = taskRepository.findByWorkflowId(wfId);
        Map<String, Task> taskMap = tasks.stream().collect(Collectors.toMap(Task::getName, t -> t));
        Task taskA = taskMap.get("task-A");
        Task taskB = taskMap.get("task-B");

        assertThat(taskA.getStatus()).isEqualTo(TaskStatus.QUEUED);
        assertThat(taskB.getStatus()).isEqualTo(TaskStatus.PENDING);

        // Step 1: Complete task-A
        taskRepository.updateStatus(taskA.getId(), TaskStatus.SUCCEEDED.name());

        // Trigger scheduler tick: should schedule task-B, but workflow stays RUNNING
        schedulerEngine.tick();

        Task updatedTaskB = taskRepository.findById(taskB.getId()).orElseThrow();
        assertThat(updatedTaskB.getStatus()).isEqualTo(TaskStatus.QUEUED);

        Workflow intermediateWf = workflowRepository.findById(wfId).orElseThrow();
        assertThat(intermediateWf.getStatus()).isEqualTo(WorkflowStatus.RUNNING);
        assertThat(intermediateWf.getCompletedAt()).isNull();

        // Step 2: Complete task-B
        taskRepository.updateStatus(taskB.getId(), TaskStatus.SUCCEEDED.name());

        // Trigger scheduler tick: all tasks now SUCCEEDED -> workflow transitions to COMPLETED
        schedulerEngine.tick();

        Workflow completedWf = workflowRepository.findById(wfId).orElseThrow();
        assertThat(completedWf.getStatus()).isEqualTo(WorkflowStatus.COMPLETED);
        assertThat(completedWf.getCompletedAt()).isNotNull();
        assertThat(completedWf.getCompletedAt()).isBeforeOrEqualTo(Instant.now());
    }

    @Test
    @DisplayName("AC2: Any task DEAD_LETTERED -> scheduler detects failure and sets status FAILED with completed_at timestamp")
    void anyTaskDeadLetteredMarksWorkflowFailedWithTimestamp() {
        // Create workflow with diamond DAG: root -> (branch-1, branch-2) -> join
        CreateWorkflowRequest request = new CreateWorkflowRequest(
                "failed-completion-wf",
                "Dead letter failure workflow",
                10,
                null,
                List.of(
                        new CreateTaskRequest("root"),
                        new CreateTaskRequest("branch-1", List.of("root")),
                        new CreateTaskRequest("branch-2", List.of("root")),
                        new CreateTaskRequest("join", List.of("branch-1", "branch-2"))
                )
        );
        WorkflowDetailResponse wfResp = workflowService.createWorkflow(request);
        UUID wfId = wfResp.workflow().id();

        workflowService.startWorkflow(wfId);

        List<Task> tasks = taskRepository.findByWorkflowId(wfId);
        Map<String, Task> taskMap = tasks.stream().collect(Collectors.toMap(Task::getName, t -> t));
        Task rootTask = taskMap.get("root");
        Task branch1 = taskMap.get("branch-1");
        Task branch2 = taskMap.get("branch-2");
        Task joinTask = taskMap.get("join");

        // Simulate root succeeding
        taskRepository.updateStatus(rootTask.getId(), TaskStatus.SUCCEEDED.name());

        // Scheduler schedules branch-1 and branch-2
        schedulerEngine.tick();
        assertThat(taskRepository.findById(branch1.getId()).orElseThrow().getStatus()).isEqualTo(TaskStatus.QUEUED);
        assertThat(taskRepository.findById(branch2.getId()).orElseThrow().getStatus()).isEqualTo(TaskStatus.QUEUED);

        // branch-1 succeeds, but branch-2 exhausts retries and transitions to DEAD_LETTERED
        taskRepository.updateStatus(branch1.getId(), TaskStatus.SUCCEEDED.name());
        taskRepository.updateStatus(branch2.getId(), TaskStatus.DEAD_LETTERED.name());

        // Scheduler tick detects DEAD_LETTERED task
        schedulerEngine.tick();

        Workflow failedWf = workflowRepository.findById(wfId).orElseThrow();
        assertThat(failedWf.getStatus()).isEqualTo(WorkflowStatus.FAILED);
        assertThat(failedWf.getCompletedAt()).isNotNull();
        assertThat(failedWf.getCompletedAt()).isBeforeOrEqualTo(Instant.now());

        // join task must remain PENDING because branch-2 never succeeded
        Task unexecutedJoin = taskRepository.findById(joinTask.getId()).orElseThrow();
        assertThat(unexecutedJoin.getStatus()).isEqualTo(TaskStatus.PENDING);
        assertThat(unexecutedJoin.getQueuedAt()).isNull();
    }

    @Test
    @DisplayName("AC3: Mixed in-progress tasks -> workflow stays in RUNNING status with completed_at null")
    void mixedInProgressTasksLeavesWorkflowRunning() {
        Workflow wf = createRunningWorkflow("mixed-states-wf");
        UUID wfId = wf.getId();

        UUID t1 = UUID.randomUUID();
        UUID t2 = UUID.randomUUID();
        UUID t3 = UUID.randomUUID();
        UUID t4 = UUID.randomUUID();

        taskRepository.createBatchWithDependencies(List.of(
                Task.builder().id(t1).workflowId(wfId).name("t1-succ").type(TaskType.STANDARD).build(),
                Task.builder().id(t2).workflowId(wfId).name("t2-run").type(TaskType.STANDARD).build(),
                Task.builder().id(t3).workflowId(wfId).name("t3-queued").type(TaskType.STANDARD).build(),
                Task.builder().id(t4).workflowId(wfId).name("t4-pend").type(TaskType.STANDARD).build()
        ), Map.of());

        // Mixed states: SUCCEEDED, RUNNING, QUEUED, PENDING
        taskRepository.updateStatus(t1, TaskStatus.SUCCEEDED.name());
        taskRepository.updateStatus(t2, TaskStatus.RUNNING.name());
        taskRepository.updateStatus(t3, TaskStatus.QUEUED.name());
        // t4 remains PENDING

        // Scheduler tick runs
        schedulerEngine.tick();

        Workflow stateAfterTick = workflowRepository.findById(wfId).orElseThrow();
        assertThat(stateAfterTick.getStatus()).isEqualTo(WorkflowStatus.RUNNING);
        assertThat(stateAfterTick.getCompletedAt()).isNull();
    }

    @Test
    @DisplayName("Batch evaluation: Multiple concurrent workflows (completed, failed, running) in a single tick")
    void batchEvaluationOfMultipleWorkflowsInSingleTick() {
        // Workflow 1: Will complete (all tasks SUCCEEDED)
        Workflow wf1 = createRunningWorkflow("batch-completed-wf");
        UUID id1A = UUID.randomUUID();
        UUID id1B = UUID.randomUUID();
        taskRepository.createBatchWithDependencies(List.of(
                Task.builder().id(id1A).workflowId(wf1.getId()).name("t1A").type(TaskType.STANDARD).build(),
                Task.builder().id(id1B).workflowId(wf1.getId()).name("t1B").type(TaskType.STANDARD).build()
        ), Map.of());
        taskRepository.updateStatus(id1A, TaskStatus.SUCCEEDED.name());
        taskRepository.updateStatus(id1B, TaskStatus.SUCCEEDED.name());

        // Workflow 2: Will fail (1 SUCCEEDED, 1 DEAD_LETTERED)
        Workflow wf2 = createRunningWorkflow("batch-failed-wf");
        UUID id2A = UUID.randomUUID();
        UUID id2B = UUID.randomUUID();
        taskRepository.createBatchWithDependencies(List.of(
                Task.builder().id(id2A).workflowId(wf2.getId()).name("t2A").type(TaskType.STANDARD).build(),
                Task.builder().id(id2B).workflowId(wf2.getId()).name("t2B").type(TaskType.STANDARD).build()
        ), Map.of());
        taskRepository.updateStatus(id2A, TaskStatus.SUCCEEDED.name());
        taskRepository.updateStatus(id2B, TaskStatus.DEAD_LETTERED.name());

        // Workflow 3: Will stay RUNNING (1 SUCCEEDED, 1 RUNNING)
        Workflow wf3 = createRunningWorkflow("batch-running-wf");
        UUID id3A = UUID.randomUUID();
        UUID id3B = UUID.randomUUID();
        taskRepository.createBatchWithDependencies(List.of(
                Task.builder().id(id3A).workflowId(wf3.getId()).name("t3A").type(TaskType.STANDARD).build(),
                Task.builder().id(id3B).workflowId(wf3.getId()).name("t3B").type(TaskType.STANDARD).build()
        ), Map.of());
        taskRepository.updateStatus(id3A, TaskStatus.SUCCEEDED.name());
        taskRepository.updateStatus(id3B, TaskStatus.RUNNING.name());

        // Execute a single scheduler tick
        schedulerEngine.tick();

        // Verify wf1 is COMPLETED
        Workflow res1 = workflowRepository.findById(wf1.getId()).orElseThrow();
        assertThat(res1.getStatus()).isEqualTo(WorkflowStatus.COMPLETED);
        assertThat(res1.getCompletedAt()).isNotNull();

        // Verify wf2 is FAILED
        Workflow res2 = workflowRepository.findById(wf2.getId()).orElseThrow();
        assertThat(res2.getStatus()).isEqualTo(WorkflowStatus.FAILED);
        assertThat(res2.getCompletedAt()).isNotNull();

        // Verify wf3 is still RUNNING
        Workflow res3 = workflowRepository.findById(wf3.getId()).orElseThrow();
        assertThat(res3.getStatus()).isEqualTo(WorkflowStatus.RUNNING);
        assertThat(res3.getCompletedAt()).isNull();
    }

    @Test
    @DisplayName("Idempotency: Terminal workflows are ignored by subsequent scheduler ticks without mutating state")
    void terminalWorkflowsAreIdempotentAndIgnored() {
        Workflow wf = createRunningWorkflow("terminal-idempotent-wf");
        UUID t1 = UUID.randomUUID();
        taskRepository.createBatchWithDependencies(List.of(
                Task.builder().id(t1).workflowId(wf.getId()).name("t1").type(TaskType.STANDARD).build()
        ), Map.of());
        taskRepository.updateStatus(t1, TaskStatus.SUCCEEDED.name());

        // First tick: marks COMPLETED
        schedulerEngine.tick();

        Workflow completedWf = workflowRepository.findById(wf.getId()).orElseThrow();
        assertThat(completedWf.getStatus()).isEqualTo(WorkflowStatus.COMPLETED);
        Instant firstCompletedAt = completedWf.getCompletedAt();
        int versionAfterCompletion = completedWf.getVersion();

        // Second tick: should not mutate the completed workflow
        schedulerEngine.tick();

        Workflow reCheckedWf = workflowRepository.findById(wf.getId()).orElseThrow();
        assertThat(reCheckedWf.getStatus()).isEqualTo(WorkflowStatus.COMPLETED);
        assertThat(reCheckedWf.getCompletedAt()).isEqualTo(firstCompletedAt);
        assertThat(reCheckedWf.getVersion()).isEqualTo(versionAfterCompletion);
    }
}
