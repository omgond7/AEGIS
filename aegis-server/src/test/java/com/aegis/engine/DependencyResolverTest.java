package com.aegis.engine;

import com.aegis.model.Task;
import com.aegis.model.enums.TaskStatus;
import com.aegis.model.enums.TaskType;
import com.aegis.repository.TaskRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class DependencyResolverTest {

    @Mock
    private TaskRepository taskRepository;

    private DependencyResolver dependencyResolver;

    @BeforeEach
    void setUp() {
        dependencyResolver = new DependencyResolver(taskRepository);
    }

    @Test
    @DisplayName("AC1: PENDING task with all dependencies SUCCEEDED is eligible for scheduling")
    void pendingTaskWithAllDepsSucceededIsReady() {
        boolean readySingle = dependencyResolver.isTaskReady(TaskStatus.PENDING, List.of(TaskStatus.SUCCEEDED));
        assertThat(readySingle).isTrue();

        boolean readyMultiple = dependencyResolver.isTaskReady(TaskStatus.PENDING,
                List.of(TaskStatus.SUCCEEDED, TaskStatus.SUCCEEDED, TaskStatus.SUCCEEDED));
        assertThat(readyMultiple).isTrue();
    }

    @ParameterizedTest
    @EnumSource(value = TaskStatus.class, names = {"SUCCEEDED"}, mode = EnumSource.Mode.EXCLUDE)
    @DisplayName("AC2: PENDING task with any dependency not SUCCEEDED is NOT eligible for scheduling")
    void pendingTaskWithAnyDepNotSucceededIsNotReady(TaskStatus nonSucceededStatus) {
        // Single non-succeeded dependency
        boolean readySingle = dependencyResolver.isTaskReady(TaskStatus.PENDING, List.of(nonSucceededStatus));
        assertThat(readySingle).isFalse();

        // Mixed dependencies where one is not SUCCEEDED
        boolean readyMixed = dependencyResolver.isTaskReady(TaskStatus.PENDING,
                List.of(TaskStatus.SUCCEEDED, nonSucceededStatus, TaskStatus.SUCCEEDED));
        assertThat(readyMixed).isFalse();
    }

    @Test
    @DisplayName("AC3: Root tasks (no dependencies) are always eligible when PENDING")
    void rootTaskWithNoDepsIsAlwaysReadyWhenPending() {
        boolean readyNullDeps = dependencyResolver.isTaskReady(TaskStatus.PENDING, null);
        assertThat(readyNullDeps).isTrue();

        boolean readyEmptyDeps = dependencyResolver.isTaskReady(TaskStatus.PENDING, Collections.emptyList());
        assertThat(readyEmptyDeps).isTrue();
    }

    @ParameterizedTest
    @EnumSource(value = TaskStatus.class, names = {"PENDING"}, mode = EnumSource.Mode.EXCLUDE)
    @DisplayName("Non-PENDING task is never eligible for scheduling regardless of dependency statuses")
    void nonPendingTaskIsNeverReady(TaskStatus nonPendingStatus) {
        boolean ready = dependencyResolver.isTaskReady(nonPendingStatus, List.of(TaskStatus.SUCCEEDED));
        assertThat(ready).isFalse();

        boolean readyRoot = dependencyResolver.isTaskReady(nonPendingStatus, Collections.emptyList());
        assertThat(readyRoot).isFalse();
    }

    @Test
    @DisplayName("In-memory resolution for linear DAG A -> B -> C")
    void resolveReadyTasksInMemoryLinearDag() {
        UUID idA = UUID.randomUUID();
        UUID idB = UUID.randomUUID();
        UUID idC = UUID.randomUUID();

        Task taskA = Task.builder().id(idA).name("A").status(TaskStatus.PENDING).build();
        Task taskB = Task.builder().id(idB).name("B").status(TaskStatus.PENDING).build();
        Task taskC = Task.builder().id(idC).name("C").status(TaskStatus.PENDING).build();

        Map<UUID, List<UUID>> deps = Map.of(
                idB, List.of(idA),
                idC, List.of(idB)
        );

        // Stage 1: All PENDING -> only A is ready
        List<Task> ready1 = dependencyResolver.resolveReadyTasks(List.of(taskA, taskB, taskC), deps);
        assertThat(ready1).extracting(Task::getId).containsExactly(idA);

        // Stage 2: A is SUCCEEDED, B & C are PENDING -> only B is ready
        Task taskASucceeded = Task.builder().id(idA).name("A").status(TaskStatus.SUCCEEDED).build();
        List<Task> ready2 = dependencyResolver.resolveReadyTasks(List.of(taskASucceeded, taskB, taskC), deps);
        assertThat(ready2).extracting(Task::getId).containsExactly(idB);

        // Stage 3: A & B are SUCCEEDED, C is PENDING -> only C is ready
        Task taskBSucceeded = Task.builder().id(idB).name("B").status(TaskStatus.SUCCEEDED).build();
        List<Task> ready3 = dependencyResolver.resolveReadyTasks(List.of(taskASucceeded, taskBSucceeded, taskC), deps);
        assertThat(ready3).extracting(Task::getId).containsExactly(idC);

        // Stage 4: All SUCCEEDED -> none ready
        Task taskCSucceeded = Task.builder().id(idC).name("C").status(TaskStatus.SUCCEEDED).build();
        List<Task> ready4 = dependencyResolver.resolveReadyTasks(List.of(taskASucceeded, taskBSucceeded, taskCSucceeded), deps);
        assertThat(ready4).isEmpty();
    }

    @Test
    @DisplayName("In-memory resolution for diamond DAG A -> (B, C) -> D")
    void resolveReadyTasksInMemoryDiamondDag() {
        UUID idA = UUID.randomUUID();
        UUID idB = UUID.randomUUID();
        UUID idC = UUID.randomUUID();
        UUID idD = UUID.randomUUID();

        Map<UUID, List<UUID>> deps = Map.of(
                idB, List.of(idA),
                idC, List.of(idA),
                idD, List.of(idB, idC)
        );

        // A succeeded, B & C pending, D pending -> both B and C ready, D not ready
        Task taskA = Task.builder().id(idA).name("A").status(TaskStatus.SUCCEEDED).build();
        Task taskB = Task.builder().id(idB).name("B").status(TaskStatus.PENDING).build();
        Task taskC = Task.builder().id(idC).name("C").status(TaskStatus.PENDING).build();
        Task taskD = Task.builder().id(idD).name("D").status(TaskStatus.PENDING).build();

        List<Task> ready = dependencyResolver.resolveReadyTasks(List.of(taskA, taskB, taskC, taskD), deps);
        assertThat(ready).extracting(Task::getId).containsExactlyInAnyOrder(idB, idC);

        // B succeeded, C still RUNNING -> D is NOT ready
        Task taskBSucceeded = Task.builder().id(idB).name("B").status(TaskStatus.SUCCEEDED).build();
        Task taskCRunning = Task.builder().id(idC).name("C").status(TaskStatus.RUNNING).build();
        List<Task> readyPartial = dependencyResolver.resolveReadyTasks(List.of(taskA, taskBSucceeded, taskCRunning, taskD), deps);
        assertThat(readyPartial).isEmpty();

        // Both B and C succeeded -> D is ready
        Task taskCSucceeded = Task.builder().id(idC).name("C").status(TaskStatus.SUCCEEDED).build();
        List<Task> readyFinal = dependencyResolver.resolveReadyTasks(List.of(taskA, taskBSucceeded, taskCSucceeded, taskD), deps);
        assertThat(readyFinal).extracting(Task::getId).containsExactly(idD);
    }

    @Test
    @DisplayName("Detect failed dependency when upstream task reaches terminal error state")
    void detectFailedDependency() {
        UUID idA = UUID.randomUUID();
        UUID idB = UUID.randomUUID();

        Map<UUID, List<UUID>> deps = Map.of(idB, List.of(idA));

        // Upstream running -> no failure
        boolean fail1 = dependencyResolver.hasFailedDependency(idB, deps, Map.of(idA, TaskStatus.RUNNING));
        assertThat(fail1).isFalse();

        // Upstream failed
        boolean fail2 = dependencyResolver.hasFailedDependency(idB, deps, Map.of(idA, TaskStatus.FAILED));
        assertThat(fail2).isTrue();

        // Upstream dead-lettered
        boolean fail3 = dependencyResolver.hasFailedDependency(idB, deps, Map.of(idA, TaskStatus.DEAD_LETTERED));
        assertThat(fail3).isTrue();

        // Upstream cancelled
        boolean fail4 = dependencyResolver.hasFailedDependency(idB, deps, Map.of(idA, TaskStatus.CANCELLED));
        assertThat(fail4).isTrue();

        // Upstream timed out
        boolean fail5 = dependencyResolver.hasFailedDependency(idB, deps, Map.of(idA, TaskStatus.TIMED_OUT));
        assertThat(fail5).isTrue();

        // Root task has no failed dependencies
        boolean failRoot = dependencyResolver.hasFailedDependency(idA, deps, Map.of(idA, TaskStatus.RUNNING));
        assertThat(failRoot).isFalse();
    }

    @Test
    @DisplayName("findReadyTasks delegates to TaskRepository and returns expected tasks")
    void findReadyTasksDelegation() {
        UUID workflowId = UUID.randomUUID();
        Task sampleTask = Task.builder().id(UUID.randomUUID()).workflowId(workflowId).type(TaskType.STANDARD).status(TaskStatus.PENDING).build();
        when(taskRepository.findReadyTasks(workflowId)).thenReturn(List.of(sampleTask));

        List<Task> results = dependencyResolver.findReadyTasks(workflowId);
        assertThat(results).containsExactly(sampleTask);
        verify(taskRepository).findReadyTasks(workflowId);

        // Null workflow ID returns empty list without calling repository
        List<Task> emptyResults = dependencyResolver.findReadyTasks(null);
        assertThat(emptyResults).isEmpty();
    }

    @Test
    @DisplayName("findAllReadyTasks delegates to TaskRepository")
    void findAllReadyTasksDelegation() {
        Task sampleTask = Task.builder().id(UUID.randomUUID()).type(TaskType.STANDARD).status(TaskStatus.PENDING).build();
        when(taskRepository.findAllReadyTasks()).thenReturn(List.of(sampleTask));

        List<Task> results = dependencyResolver.findAllReadyTasks();
        assertThat(results).containsExactly(sampleTask);
        verify(taskRepository).findAllReadyTasks();
    }
}
