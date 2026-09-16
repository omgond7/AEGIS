package com.aegis.engine;

import com.aegis.model.Task;
import com.aegis.model.Workflow;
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
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class SchedulerEngineTest {

    @Mock
    private WorkflowRepository workflowRepository;

    @Mock
    private TaskRepository taskRepository;

    private DependencyResolver dependencyResolver;
    private WorkflowStateAggregator workflowStateAggregator;
    private SchedulerEngine schedulerEngine;

    @BeforeEach
    void setUp() {
        dependencyResolver = new DependencyResolver(taskRepository);
        workflowStateAggregator = new WorkflowStateAggregator(workflowRepository, taskRepository);
        schedulerEngine = new SchedulerEngine(workflowRepository, taskRepository, dependencyResolver, workflowStateAggregator);
    }

    @Test
    @DisplayName("scheduleReadyTasks transitions ready tasks from PENDING to QUEUED")
    void shouldScheduleReadyTasksAndTransitionToQueued() {
        UUID wfId = UUID.randomUUID();
        UUID t1Id = UUID.randomUUID();
        UUID t2Id = UUID.randomUUID();

        Task t1 = Task.builder().id(t1Id).workflowId(wfId).status(TaskStatus.PENDING).build();
        Task t2 = Task.builder().id(t2Id).workflowId(wfId).status(TaskStatus.PENDING).build();

        when(taskRepository.findReadyTasks(wfId)).thenReturn(List.of(t1, t2));
        when(taskRepository.enqueueTasks(List.of(t1Id, t2Id))).thenReturn(2);

        List<Task> scheduled = schedulerEngine.scheduleReadyTasks(wfId);

        assertThat(scheduled).containsExactly(t1, t2);
        verify(taskRepository).enqueueTasks(List.of(t1Id, t2Id));
    }

    @Test
    @DisplayName("scheduleReadyTasks does not enqueue when no tasks are ready")
    void shouldNotEnqueueWhenNoTasksAreReady() {
        UUID wfId = UUID.randomUUID();
        when(taskRepository.findReadyTasks(wfId)).thenReturn(Collections.emptyList());

        List<Task> scheduled = schedulerEngine.scheduleReadyTasks(wfId);

        assertThat(scheduled).isEmpty();
        verify(taskRepository, never()).enqueueTasks(anyList());
    }

    @Test
    @DisplayName("scheduleReadyTasks handles null workflow ID gracefully")
    void shouldHandleNullWorkflowIdGracefully() {
        List<Task> scheduled = schedulerEngine.scheduleReadyTasks(null);
        assertThat(scheduled).isEmpty();
        verifyNoInteractions(taskRepository);
    }

    @Test
    @DisplayName("scheduleReadyTasks catches and logs exceptions without propagating")
    void shouldCatchExceptionsDuringScheduling() {
        UUID wfId = UUID.randomUUID();
        when(taskRepository.findReadyTasks(wfId)).thenThrow(new RuntimeException("DB Connection timeout"));

        List<Task> scheduled = schedulerEngine.scheduleReadyTasks(wfId);

        assertThat(scheduled).isEmpty();
    }

    @Test
    @DisplayName("tick iterates over all RUNNING workflows and schedules each")
    void tickShouldIterateOverAllRunningWorkflows() {
        UUID wf1 = UUID.randomUUID();
        UUID wf2 = UUID.randomUUID();

        Workflow w1 = Workflow.builder().id(wf1).status(WorkflowStatus.RUNNING).build();
        Workflow w2 = Workflow.builder().id(wf2).status(WorkflowStatus.RUNNING).build();

        when(workflowRepository.findByStatus("RUNNING")).thenReturn(List.of(w1, w2));
        when(taskRepository.findReadyTasks(any())).thenReturn(Collections.emptyList());
        when(taskRepository.countByStatusForWorkflow(any())).thenReturn(Collections.emptyList());

        schedulerEngine.tick();

        verify(taskRepository).findReadyTasks(wf1);
        verify(taskRepository).findReadyTasks(wf2);
        verify(taskRepository).countByStatusForWorkflow(wf1);
        verify(taskRepository).countByStatusForWorkflow(wf2);
    }

    @Test
    @DisplayName("tick isolates exceptions between workflows so failure in one does not stop others")
    void tickShouldIsolateExceptionsBetweenWorkflows() {
        UUID wf1 = UUID.randomUUID();
        UUID wf2 = UUID.randomUUID();

        Workflow w1 = Workflow.builder().id(wf1).status(WorkflowStatus.RUNNING).build();
        Workflow w2 = Workflow.builder().id(wf2).status(WorkflowStatus.RUNNING).build();

        when(workflowRepository.findByStatus("RUNNING")).thenReturn(List.of(w1, w2));
        when(taskRepository.findReadyTasks(wf1)).thenThrow(new RuntimeException("Crash on wf1"));
        when(taskRepository.findReadyTasks(wf2)).thenReturn(Collections.emptyList());
        when(taskRepository.countByStatusForWorkflow(wf2)).thenReturn(Collections.emptyList());

        schedulerEngine.tick();

        // wf2 should still be processed despite wf1 throwing exception
        verify(taskRepository).findReadyTasks(wf2);
        verify(taskRepository).countByStatusForWorkflow(wf2);
    }

    @Test
    @DisplayName("evaluateWorkflowCompletion marks workflow COMPLETED when all tasks are SUCCEEDED")
    void shouldMarkWorkflowCompletedWhenAllTasksSucceeded() {
        UUID wfId = UUID.randomUUID();
        List<Map<String, Object>> counts = List.of(
                Map.of("status", "SUCCEEDED", "cnt", 3)
        );
        when(taskRepository.countByStatusForWorkflow(wfId)).thenReturn(counts);
        when(workflowRepository.setCompleted(wfId)).thenReturn(1);

        boolean terminal = schedulerEngine.evaluateWorkflowCompletion(wfId);

        assertThat(terminal).isTrue();
        verify(workflowRepository).setCompleted(wfId);
        verify(workflowRepository, never()).setFailed(any());
    }

    @Test
    @DisplayName("evaluateWorkflowCompletion marks workflow FAILED when any task is DEAD_LETTERED")
    void shouldMarkWorkflowFailedWhenAnyTaskDeadLettered() {
        UUID wfId = UUID.randomUUID();
        List<Map<String, Object>> counts = List.of(
                Map.of("status", "SUCCEEDED", "cnt", 2),
                Map.of("status", "DEAD_LETTERED", "cnt", 1)
        );
        when(taskRepository.countByStatusForWorkflow(wfId)).thenReturn(counts);
        when(workflowRepository.setFailed(wfId)).thenReturn(1);

        boolean terminal = schedulerEngine.evaluateWorkflowCompletion(wfId);

        assertThat(terminal).isTrue();
        verify(workflowRepository).setFailed(wfId);
        verify(workflowRepository, never()).setCompleted(any());
    }

    @Test
    @DisplayName("evaluateWorkflowCompletion leaves workflow RUNNING when tasks are in-progress")
    void shouldLeaveWorkflowRunningWhenTasksAreInProgress() {
        UUID wfId = UUID.randomUUID();
        List<Map<String, Object>> counts = List.of(
                Map.of("status", "SUCCEEDED", "cnt", 1),
                Map.of("status", "RUNNING", "cnt", 1),
                Map.of("status", "PENDING", "cnt", 1)
        );
        when(taskRepository.countByStatusForWorkflow(wfId)).thenReturn(counts);

        boolean terminal = schedulerEngine.evaluateWorkflowCompletion(wfId);

        assertThat(terminal).isFalse();
        verify(workflowRepository, never()).setCompleted(any());
        verify(workflowRepository, never()).setFailed(any());
    }
}
