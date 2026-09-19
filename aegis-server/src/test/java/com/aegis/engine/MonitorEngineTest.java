package com.aegis.engine;

import com.aegis.config.AegisProperties;
import com.aegis.model.DeadLetterEntry;
import com.aegis.model.Task;
import com.aegis.model.TaskAttempt;
import com.aegis.model.enums.TaskStatus;
import com.aegis.repository.DeadLetterRepository;
import com.aegis.repository.IdempotencyRepository;
import com.aegis.repository.TaskAttemptRepository;
import com.aegis.repository.TaskRepository;
import com.aegis.repository.WorkerRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class MonitorEngineTest {

    @Mock
    private TaskRepository taskRepository;

    @Mock
    private WorkerRepository workerRepository;

    @Mock
    private TaskAttemptRepository taskAttemptRepository;

    @Mock
    private DeadLetterRepository deadLetterRepository;

    @Mock
    private IdempotencyRepository idempotencyRepository;

    private AegisProperties properties;
    private MonitorEngine monitorEngine;

    @BeforeEach
    void setUp() {
        properties = new AegisProperties(
                new AegisProperties.SchedulerProperties(5000L),
                new AegisProperties.MonitorProperties(10000L, 45000L)
        );
        monitorEngine = new MonitorEngine(taskRepository, workerRepository, taskAttemptRepository, deadLetterRepository, idempotencyRepository, properties);
    }

    @Test
    @DisplayName("tick should reclaim expired leases, timeout tasks, process retries, and mark stale workers offline")
    void tickShouldPerformFullMonitoringCycle() {
        UUID taskId = UUID.randomUUID();
        UUID workflowId = UUID.randomUUID();
        UUID workerId = UUID.randomUUID();

        Task task = Task.builder()
                .id(taskId)
                .workflowId(workflowId)
                .workerId(workerId)
                .build();

        when(taskRepository.reclaimExpiredLeases()).thenReturn(List.of(task));
        when(taskRepository.timeoutRunningTasks()).thenReturn(Collections.emptyList());
        when(taskRepository.findTimedOutTasks()).thenReturn(Collections.emptyList());
        when(workerRepository.markStaleOffline(45000L)).thenReturn(2);
        when(idempotencyRepository.deleteExpired()).thenReturn(1);

        assertDoesNotThrow(() -> monitorEngine.tick());

        verify(taskRepository, times(1)).reclaimExpiredLeases();
        verify(taskRepository, times(1)).timeoutRunningTasks();
        verify(taskRepository, times(1)).findTimedOutTasks();
        verify(workerRepository, times(1)).markStaleOffline(45000L);
        verify(idempotencyRepository, times(1)).deleteExpired();
    }

    @Test
    @DisplayName("timeoutRunningTasks should decrement worker tasks and record TIMED_OUT attempt audit")
    void timeoutRunningTasksShouldAuditAttemptAndDecrementWorker() {
        UUID taskId = UUID.randomUUID();
        UUID workflowId = UUID.randomUUID();
        UUID workerId = UUID.randomUUID();

        Task timedOutTask = Task.builder()
                .id(taskId)
                .workflowId(workflowId)
                .workerId(workerId)
                .timeoutSeconds(120)
                .status(TaskStatus.TIMED_OUT)
                .build();

        TaskAttempt attempt = TaskAttempt.builder()
                .taskId(taskId)
                .workerId(workerId)
                .attemptNumber(1)
                .status("RUNNING")
                .build();

        when(taskRepository.timeoutRunningTasks()).thenReturn(List.of(timedOutTask));
        when(taskAttemptRepository.findLatestByTaskId(taskId)).thenReturn(Optional.of(attempt));

        List<Task> result = monitorEngine.timeoutRunningTasks();

        assertThat(result).hasSize(1);
        verify(workerRepository, times(1)).updateCurrentTasks(workerId, -1);
        verify(taskAttemptRepository, times(1)).findLatestByTaskId(taskId);

        ArgumentCaptor<TaskAttempt> captor = ArgumentCaptor.forClass(TaskAttempt.class);
        verify(taskAttemptRepository, times(1)).save(captor.capture());
        TaskAttempt savedAttempt = captor.getValue();
        assertThat(savedAttempt.getStatus()).isEqualTo("TIMED_OUT");
        assertThat(savedAttempt.getCompletedAt()).isNotNull();
        assertThat(savedAttempt.getErrorMessage()).contains("Task execution timed out after 120 seconds");
    }

    @Test
    @DisplayName("processTimedOutTasks should re-queue task with backoff when retries remain")
    void processTimedOutTasksShouldRequeueWhenRetriesRemain() {
        UUID taskId = UUID.randomUUID();
        Task timedOutTask = Task.builder()
                .id(taskId)
                .workflowId(UUID.randomUUID())
                .name("test-task")
                .status(TaskStatus.TIMED_OUT)
                .maxRetries(3)
                .retryCount(1)
                .retryBackoffBaseSeconds(2)
                .timeoutSeconds(60)
                .errorMessage("Execution timeout")
                .build();

        when(taskRepository.findTimedOutTasks()).thenReturn(List.of(timedOutTask));
        when(taskRepository.retryTimedOutTask(eq(taskId), any(Instant.class), eq("Execution timeout"))).thenReturn(1);

        List<Task> processed = monitorEngine.processTimedOutTasks();

        assertThat(processed).hasSize(1);
        verify(taskRepository, times(1)).retryTimedOutTask(eq(taskId), any(Instant.class), eq("Execution timeout"));
        verify(taskRepository, never()).deadLetterTimedOutTask(any(), any());
        verify(deadLetterRepository, never()).save(any());
    }

    @Test
    @DisplayName("processTimedOutTasks should dead-letter task and insert DLQ record when retries exhausted")
    void processTimedOutTasksShouldDeadLetterWhenRetriesExhausted() {
        UUID taskId = UUID.randomUUID();
        UUID workflowId = UUID.randomUUID();
        Task timedOutTask = Task.builder()
                .id(taskId)
                .workflowId(workflowId)
                .name("failing-task")
                .status(TaskStatus.TIMED_OUT)
                .maxRetries(2)
                .retryCount(2) // 2 >= 2 -> exhausted
                .timeoutSeconds(30)
                .errorMessage("Task execution timed out after 30 seconds")
                .build();

        when(taskRepository.findTimedOutTasks()).thenReturn(List.of(timedOutTask));
        when(taskRepository.deadLetterTimedOutTask(taskId, "Task execution timed out after 30 seconds")).thenReturn(1);

        List<Task> processed = monitorEngine.processTimedOutTasks();

        assertThat(processed).hasSize(1);
        verify(taskRepository, times(1)).deadLetterTimedOutTask(taskId, "Task execution timed out after 30 seconds");
        verify(taskRepository, never()).retryTimedOutTask(any(), any(), any());

        ArgumentCaptor<DeadLetterEntry> dlqCaptor = ArgumentCaptor.forClass(DeadLetterEntry.class);
        verify(deadLetterRepository, times(1)).save(dlqCaptor.capture());
        DeadLetterEntry dlq = dlqCaptor.getValue();
        assertThat(dlq.getTaskId()).isEqualTo(taskId);
        assertThat(dlq.getWorkflowId()).isEqualTo(workflowId);
        assertThat(dlq.getReason()).isEqualTo("timeout exhaustion: 3/3");
        assertThat(dlq.getTotalAttempts()).isEqualTo(3);
    }

    @Test
    @DisplayName("tick should continue when lease reclamation throws DB exception")
    void tickShouldContinueWhenReclaimLeasesThrowsException() {
        when(taskRepository.reclaimExpiredLeases())
                .thenThrow(new RuntimeException("PostgreSQL connection failure"));
        when(taskRepository.timeoutRunningTasks()).thenReturn(Collections.emptyList());
        when(taskRepository.findTimedOutTasks()).thenReturn(Collections.emptyList());
        when(workerRepository.markStaleOffline(45000L)).thenReturn(1);

        assertDoesNotThrow(() -> monitorEngine.tick());

        verify(taskRepository, times(1)).reclaimExpiredLeases();
        verify(taskRepository, times(1)).timeoutRunningTasks();
        verify(workerRepository, times(1)).markStaleOffline(45000L);
    }

    @Test
    @DisplayName("tick should handle worker repository exception without propagating")
    void tickShouldHandleWorkerRepositoryExceptionGracefully() {
        when(taskRepository.reclaimExpiredLeases()).thenReturn(Collections.emptyList());
        when(taskRepository.timeoutRunningTasks()).thenReturn(Collections.emptyList());
        when(taskRepository.findTimedOutTasks()).thenReturn(Collections.emptyList());
        when(workerRepository.markStaleOffline(45000L))
                .thenThrow(new RuntimeException("Worker DB timeout"));
        when(idempotencyRepository.deleteExpired()).thenReturn(0);

        assertDoesNotThrow(() -> monitorEngine.tick());

        verify(taskRepository, times(1)).reclaimExpiredLeases();
        verify(taskRepository, times(1)).timeoutRunningTasks();
        verify(workerRepository, times(1)).markStaleOffline(45000L);
        verify(idempotencyRepository, times(1)).deleteExpired();
    }

    @Test
    @DisplayName("tick should use default threshold when monitor properties are null or zero")
    void tickShouldUseDefaultThresholdWhenPropertiesMissing() {
        MonitorEngine engineWithNullProps = new MonitorEngine(taskRepository, workerRepository, taskAttemptRepository, deadLetterRepository, idempotencyRepository, null);

        when(taskRepository.reclaimExpiredLeases()).thenReturn(Collections.emptyList());
        when(taskRepository.timeoutRunningTasks()).thenReturn(Collections.emptyList());
        when(taskRepository.findTimedOutTasks()).thenReturn(Collections.emptyList());
        when(workerRepository.markStaleOffline(60000L)).thenReturn(0);
        when(idempotencyRepository.deleteExpired()).thenReturn(0);

        assertDoesNotThrow(engineWithNullProps::tick);

        verify(workerRepository, times(1)).markStaleOffline(60000L);
        verify(idempotencyRepository, times(1)).deleteExpired();
    }

    @Test
    @DisplayName("cleanupExpiredIdempotencyKeys should call deleteExpired and handle exception gracefully")
    void cleanupExpiredIdempotencyKeysShouldHandleException() {
        when(idempotencyRepository.deleteExpired()).thenReturn(5);
        assertThat(monitorEngine.cleanupExpiredIdempotencyKeys()).isEqualTo(5);

        when(idempotencyRepository.deleteExpired()).thenThrow(new RuntimeException("DB error"));
        assertThat(monitorEngine.cleanupExpiredIdempotencyKeys()).isEqualTo(0);
    }
}
