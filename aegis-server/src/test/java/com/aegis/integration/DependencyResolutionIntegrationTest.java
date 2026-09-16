package com.aegis.integration;

import com.aegis.engine.DependencyResolver;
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

class DependencyResolutionIntegrationTest extends BaseIntegrationTest {

    @Autowired
    private DependencyResolver dependencyResolver;

    @Autowired
    private TaskRepository taskRepository;

    @Autowired
    private WorkflowRepository workflowRepository;

    private Workflow createWorkflow(String name, WorkflowStatus status) {
        return workflowRepository.save(Workflow.builder()
                .name(name)
                .status(status)
                .metadata(Map.of())
                .createdAt(Instant.now())
                .updatedAt(Instant.now())
                .build());
    }

    @Test
    @DisplayName("Linear DAG A -> B -> C transitions readiness sequentially as dependencies succeed")
    void linearPipelineReadinessProgression() {
        Workflow wf = createWorkflow("linear-wf", WorkflowStatus.RUNNING);
        UUID wfId = wf.getId();

        UUID idA = UUID.randomUUID();
        UUID idB = UUID.randomUUID();
        UUID idC = UUID.randomUUID();

        Task taskA = Task.builder().id(idA).workflowId(wfId).name("step-A").type(TaskType.STANDARD).priority(10).build();
        Task taskB = Task.builder().id(idB).workflowId(wfId).name("step-B").type(TaskType.STANDARD).priority(10).build();
        Task taskC = Task.builder().id(idC).workflowId(wfId).name("step-C").type(TaskType.STANDARD).priority(10).build();

        // Dependencies: B depends on A, C depends on B
        taskRepository.createBatchWithDependencies(
                List.of(taskA, taskB, taskC),
                Map.of(idB, List.of(idA), idC, List.of(idB))
        );

        // Stage 1: All PENDING -> Only Root Task A is ready
        List<Task> ready1 = dependencyResolver.findReadyTasks(wfId);
        assertThat(ready1).extracting(Task::getId).containsExactly(idA);

        // Transition A: PENDING -> QUEUED -> RUNNING -> SUCCEEDED
        taskRepository.updateStatus(idA, TaskStatus.SUCCEEDED.name());

        // Stage 2: A SUCCEEDED -> Task B is ready
        List<Task> ready2 = dependencyResolver.findReadyTasks(wfId);
        assertThat(ready2).extracting(Task::getId).containsExactly(idB);

        // Transition B -> SUCCEEDED
        taskRepository.updateStatus(idB, TaskStatus.SUCCEEDED.name());

        // Stage 3: B SUCCEEDED -> Task C is ready
        List<Task> ready3 = dependencyResolver.findReadyTasks(wfId);
        assertThat(ready3).extracting(Task::getId).containsExactly(idC);

        // Transition C -> SUCCEEDED
        taskRepository.updateStatus(idC, TaskStatus.SUCCEEDED.name());

        // Stage 4: All SUCCEEDED -> No tasks ready
        List<Task> ready4 = dependencyResolver.findReadyTasks(wfId);
        assertThat(ready4).isEmpty();
    }

    @Test
    @DisplayName("Diamond DAG A -> (B, C) -> D: join task D waits until ALL parents succeed")
    void diamondPipelineReadinessProgression() {
        Workflow wf = createWorkflow("diamond-wf", WorkflowStatus.RUNNING);
        UUID wfId = wf.getId();

        UUID idA = UUID.randomUUID();
        UUID idB = UUID.randomUUID();
        UUID idC = UUID.randomUUID();
        UUID idD = UUID.randomUUID();

        Task taskA = Task.builder().id(idA).workflowId(wfId).name("A-split").type(TaskType.STANDARD).priority(1).build();
        Task taskB = Task.builder().id(idB).workflowId(wfId).name("B-branch").type(TaskType.STANDARD).priority(5).build();
        Task taskC = Task.builder().id(idC).workflowId(wfId).name("C-branch").type(TaskType.STANDARD).priority(10).build();
        Task taskD = Task.builder().id(idD).workflowId(wfId).name("D-join").type(TaskType.STANDARD).priority(20).build();

        // Dependencies: B and C depend on A; D depends on B and C
        taskRepository.createBatchWithDependencies(
                List.of(taskA, taskB, taskC, taskD),
                Map.of(idB, List.of(idA), idC, List.of(idA), idD, List.of(idB, idC))
        );

        // Initially only A is ready
        List<Task> ready1 = dependencyResolver.findReadyTasks(wfId);
        assertThat(ready1).extracting(Task::getId).containsExactly(idA);

        // Complete A -> B and C become ready, ordered by priority DESC (C priority 10 before B priority 5)
        taskRepository.updateStatus(idA, TaskStatus.SUCCEEDED.name());
        List<Task> ready2 = dependencyResolver.findReadyTasks(wfId);
        assertThat(ready2).extracting(Task::getId).containsExactly(idC, idB);

        // Complete only B (C still PENDING/RUNNING) -> D is NOT ready
        taskRepository.updateStatus(idB, TaskStatus.SUCCEEDED.name());
        taskRepository.updateStatus(idC, TaskStatus.RUNNING.name());
        List<Task> ready3 = dependencyResolver.findReadyTasks(wfId);
        assertThat(ready3).isEmpty();

        // Complete C -> now both parents are SUCCEEDED, D becomes ready
        taskRepository.updateStatus(idC, TaskStatus.SUCCEEDED.name());
        List<Task> ready4 = dependencyResolver.findReadyTasks(wfId);
        assertThat(ready4).extracting(Task::getId).containsExactly(idD);
    }

    @Test
    @DisplayName("Multiple root tasks with descending priority order are all ready when PENDING")
    void multipleRootTasksImmediatelyReadyWithPriorityOrder() {
        Workflow wf = createWorkflow("multi-root-wf", WorkflowStatus.RUNNING);
        UUID wfId = wf.getId();

        UUID r1 = UUID.randomUUID();
        UUID r2 = UUID.randomUUID();
        UUID r3 = UUID.randomUUID();

        Task taskLow = Task.builder().id(r1).workflowId(wfId).name("root-low").type(TaskType.STANDARD).priority(1).build();
        Task taskMid = Task.builder().id(r2).workflowId(wfId).name("root-mid").type(TaskType.STANDARD).priority(50).build();
        Task taskHigh = Task.builder().id(r3).workflowId(wfId).name("root-high").type(TaskType.STANDARD).priority(100).build();

        taskRepository.createBatchWithDependencies(List.of(taskLow, taskMid, taskHigh), Map.of());

        List<Task> ready = dependencyResolver.findReadyTasks(wfId);
        assertThat(ready).extracting(Task::getId).containsExactly(r3, r2, r1);
    }

    @Test
    @DisplayName("Failed or Dead-Lettered parent prevents downstream task from becoming ready")
    void failedParentPreventsDownstreamReadiness() {
        Workflow wf = createWorkflow("failure-cascade-wf", WorkflowStatus.RUNNING);
        UUID wfId = wf.getId();

        UUID idA = UUID.randomUUID();
        UUID idB = UUID.randomUUID();

        Task taskA = Task.builder().id(idA).workflowId(wfId).name("step-A").type(TaskType.STANDARD).build();
        Task taskB = Task.builder().id(idB).workflowId(wfId).name("step-B").type(TaskType.STANDARD).build();

        taskRepository.createBatchWithDependencies(List.of(taskA, taskB), Map.of(idB, List.of(idA)));

        // Fail task A
        taskRepository.updateStatus(idA, TaskStatus.FAILED.name());

        // B remains PENDING, but cannot be ready because A is FAILED
        List<Task> ready = dependencyResolver.findReadyTasks(wfId);
        assertThat(ready).isEmpty();

        // Also test DEAD_LETTERED status
        taskRepository.updateStatus(idA, TaskStatus.DEAD_LETTERED.name());
        List<Task> readyDlq = dependencyResolver.findReadyTasks(wfId);
        assertThat(readyDlq).isEmpty();
    }

    @Test
    @DisplayName("findAllReadyTasks across workflows only picks tasks from RUNNING workflows")
    void findAllReadyTasksFiltersByRunningWorkflow() {
        Workflow wfRunning = createWorkflow("running-wf", WorkflowStatus.RUNNING);
        Workflow wfCreated = createWorkflow("created-wf", WorkflowStatus.CREATED);
        Workflow wfCompleted = createWorkflow("completed-wf", WorkflowStatus.COMPLETED);

        UUID t1 = UUID.randomUUID();
        UUID t2 = UUID.randomUUID();
        UUID t3 = UUID.randomUUID();

        Task task1 = Task.builder().id(t1).workflowId(wfRunning.getId()).name("task-running").type(TaskType.STANDARD).build();
        Task task2 = Task.builder().id(t2).workflowId(wfCreated.getId()).name("task-created").type(TaskType.STANDARD).build();
        Task task3 = Task.builder().id(t3).workflowId(wfCompleted.getId()).name("task-completed").type(TaskType.STANDARD).build();

        taskRepository.createBatchWithDependencies(List.of(task1, task2, task3), Map.of());

        List<Task> allReady = dependencyResolver.findAllReadyTasks();
        assertThat(allReady).extracting(Task::getId).contains(t1).doesNotContain(t2, t3);
    }
}
