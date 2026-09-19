package com.aegis.service;

import com.aegis.exception.LeaseExpiredException;
import com.aegis.exception.NotFoundException;
import com.aegis.integration.BaseIntegrationTest;
import com.aegis.model.Task;
import com.aegis.model.TaskAttempt;
import com.aegis.model.enums.TaskStatus;
import com.aegis.model.enums.TaskType;
import com.aegis.repository.TaskAttemptRepository;
import com.aegis.repository.TaskRepository;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import java.time.Instant;
import java.util.*;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DispatcherServiceTest extends BaseIntegrationTest {

    @Autowired
    private DispatcherService dispatcherService;

    @Autowired
    private TaskRepository taskRepository;

    @Autowired
    private TaskAttemptRepository taskAttemptRepository;

    @Autowired
    private com.aegis.repository.DeadLetterRepository deadLetterRepository;

    private UUID createWorkflow() {
        UUID wfId = UUID.randomUUID();
        jdbcTemplate.update("""
            INSERT INTO workflows (id, name, status, priority, created_at, updated_at)
            VALUES (?, 'dispatcher-wf', 'RUNNING', 10, NOW(), NOW())
            """, wfId);
        return wfId;
    }

    private Task createQueuedTask(UUID wfId, TaskType type) {
        return createQueuedTask(wfId, type, 3, 0);
    }

    private Task createQueuedTask(UUID wfId, TaskType type, int maxRetries, int retryCount) {
        UUID taskId = UUID.randomUUID();
        jdbcTemplate.update("""
            INSERT INTO tasks (id, workflow_id, name, type, status, priority, max_retries, retry_count,
                               retry_backoff_base_seconds, timeout_seconds, heartbeat_timeout_seconds,
                               queued_at, created_at, updated_at)
            VALUES (?, ?, ?, ?, 'QUEUED', 10, ?, ?, 2, 300, 30, NOW(), NOW(), NOW())
            """, taskId, wfId, "test-" + type.name().toLowerCase(), type.name(), maxRetries, retryCount);
        return taskRepository.findById(taskId).orElseThrow();
    }

    @Test
    @DisplayName("claimTask claims a queued task and sets workerId and leaseId")
    void shouldClaimTaskSuccessfully() {
        UUID wfId = createWorkflow();
        createQueuedTask(wfId, TaskType.AGENT);

        UUID workerId = UUID.randomUUID();
        Optional<Task> claimed = dispatcherService.claimTask(workerId, List.of(TaskType.AGENT));

        assertThat(claimed).isPresent();
        Task task = claimed.get();
        assertThat(task.getStatus()).isEqualTo(TaskStatus.LEASED);
        assertThat(task.getWorkerId()).isEqualTo(workerId);
        assertThat(task.getLeaseId()).isNotNull();
    }

    @Test
    @DisplayName("startTask transitions task to RUNNING and records an attempt audit record")
    void shouldStartTaskAndCreateAttemptAudit() {
        UUID wfId = createWorkflow();
        createQueuedTask(wfId, TaskType.STANDARD);

        UUID workerId = UUID.randomUUID();
        Task claimed = dispatcherService.claimTask(workerId).orElseThrow();

        dispatcherService.startTask(claimed.getId(), claimed.getLeaseId());

        Task updated = taskRepository.findById(claimed.getId()).orElseThrow();
        assertThat(updated.getStatus()).isEqualTo(TaskStatus.RUNNING);

        List<TaskAttempt> attempts = taskAttemptRepository.findByTaskIdOrderByAttemptNumber(claimed.getId());
        assertThat(attempts).hasSize(1);
        TaskAttempt attempt = attempts.get(0);
        assertThat(attempt.getAttemptNumber()).isEqualTo(1);
        assertThat(attempt.getStatus()).isEqualTo("RUNNING");
        assertThat(attempt.getWorkerId()).isEqualTo(workerId);
        assertThat(attempt.getStartedAt()).isNotNull();
        assertThat(attempt.getCompletedAt()).isNull();
    }

    @Test
    @DisplayName("startTask increments attempt number if prior attempts exist")
    void shouldIncrementAttemptNumberOnRetry() {
        UUID wfId = createWorkflow();
        createQueuedTask(wfId, TaskType.STANDARD);

        UUID workerId = UUID.randomUUID();
        Task claimed = dispatcherService.claimTask(workerId).orElseThrow();

        // Seed an initial attempt
        TaskAttempt firstAttempt = TaskAttempt.builder()
                .taskId(claimed.getId())
                .workerId(workerId)
                .attemptNumber(1)
                .status("FAILED")
                .startedAt(Instant.now().minusSeconds(10))
                .completedAt(Instant.now().minusSeconds(5))
                .errorMessage("OOM error")
                .build();
        taskAttemptRepository.save(firstAttempt);

        dispatcherService.startTask(claimed.getId(), claimed.getLeaseId());

        List<TaskAttempt> attempts = taskAttemptRepository.findByTaskIdOrderByAttemptNumber(claimed.getId());
        assertThat(attempts).hasSize(2);

        Optional<TaskAttempt> latest = taskAttemptRepository.findLatestByTaskId(claimed.getId());
        assertThat(latest).isPresent();
        assertThat(latest.get().getAttemptNumber()).isEqualTo(2);
        assertThat(latest.get().getStatus()).isEqualTo("RUNNING");
    }

    @Test
    @DisplayName("startTask throws LeaseExpiredException when leaseId does not match")
    void shouldRejectStartWithInvalidLease() {
        UUID wfId = createWorkflow();
        createQueuedTask(wfId, TaskType.STANDARD);

        UUID workerId = UUID.randomUUID();
        Task claimed = dispatcherService.claimTask(workerId).orElseThrow();
        UUID wrongLease = UUID.randomUUID();

        assertThatThrownBy(() -> dispatcherService.startTask(claimed.getId(), wrongLease))
                .isInstanceOf(LeaseExpiredException.class);
    }

    @Test
    @DisplayName("startTask throws NotFoundException if task does not exist")
    void shouldRejectStartIfTaskNotFound() {
        UUID nonExistent = UUID.randomUUID();
        UUID leaseId = UUID.randomUUID();

        assertThatThrownBy(() -> dispatcherService.startTask(nonExistent, leaseId))
                .isInstanceOf(NotFoundException.class);
    }

    @Test
    @DisplayName("startTask throws IllegalStateException if task is in illegal state")
    void shouldRejectStartIfTaskNotInLeasedState() {
        UUID wfId = createWorkflow();
        Task task = createQueuedTask(wfId, TaskType.STANDARD);

        // Task is QUEUED, not LEASED
        assertThatThrownBy(() -> dispatcherService.startTask(task.getId(), UUID.randomUUID()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Invalid task state transition: QUEUED → RUNNING");
    }

    @Test
    @DisplayName("completeTask transitions task to SUCCEEDED and updates latest attempt record")
    void shouldCompleteTaskAndAuditAttempt() {
        UUID wfId = createWorkflow();
        createQueuedTask(wfId, TaskType.STANDARD);

        UUID workerId = UUID.randomUUID();
        Task claimed = dispatcherService.claimTask(workerId).orElseThrow();
        dispatcherService.startTask(claimed.getId(), claimed.getLeaseId());

        Map<String, Object> resultPayload = Map.of("processedRecords", 42, "status", "OK");
        dispatcherService.completeTask(claimed.getId(), claimed.getLeaseId(), resultPayload);

        Task finished = taskRepository.findById(claimed.getId()).orElseThrow();
        assertThat(finished.getStatus()).isEqualTo(TaskStatus.SUCCEEDED);

        Optional<TaskAttempt> latestAttempt = taskAttemptRepository.findLatestByTaskId(claimed.getId());
        assertThat(latestAttempt).isPresent();
        assertThat(latestAttempt.get().getStatus()).isEqualTo("SUCCEEDED");
        assertThat(latestAttempt.get().getCompletedAt()).isNotNull();
        assertThat(latestAttempt.get().getResult()).containsEntry("processedRecords", 42);
    }

    @Test
    @DisplayName("failTask re-queues task with backoff delay when retries remain")
    void shouldRetryAndRequeueTaskWhenRetriesRemain() {
        UUID wfId = createWorkflow();
        createQueuedTask(wfId, TaskType.STANDARD, 3, 0);

        UUID workerId = UUID.randomUUID();
        Task claimed = dispatcherService.claimTask(workerId).orElseThrow();
        dispatcherService.startTask(claimed.getId(), claimed.getLeaseId());

        Instant beforeFail = Instant.now();
        dispatcherService.failTask(claimed.getId(), claimed.getLeaseId(), "Socket timeout after 30000ms");

        Task retried = taskRepository.findById(claimed.getId()).orElseThrow();
        assertThat(retried.getStatus()).isEqualTo(TaskStatus.QUEUED);
        assertThat(retried.getRetryCount()).isEqualTo(1);
        assertThat(retried.getQueuedAt()).isAfter(beforeFail);
        assertThat(retried.getWorkerId()).isNull();
        assertThat(retried.getLeaseId()).isNull();
        assertThat(retried.getErrorMessage()).isEqualTo("Socket timeout after 30000ms");

        Optional<TaskAttempt> latestAttempt = taskAttemptRepository.findLatestByTaskId(claimed.getId());
        assertThat(latestAttempt).isPresent();
        assertThat(latestAttempt.get().getStatus()).isEqualTo("FAILED");
        assertThat(latestAttempt.get().getCompletedAt()).isNotNull();
        assertThat(latestAttempt.get().getErrorMessage()).isEqualTo("Socket timeout after 30000ms");
    }

    @Test
    @DisplayName("failTask transitions task to DEAD_LETTERED and inserts DLQ record when retries exhausted")
    void shouldDeadLetterTaskWhenRetriesExhausted() {
        UUID wfId = createWorkflow();
        createQueuedTask(wfId, TaskType.STANDARD, 1, 1); // retry_count >= max_retries

        UUID workerId = UUID.randomUUID();
        Task claimed = dispatcherService.claimTask(workerId).orElseThrow();
        dispatcherService.startTask(claimed.getId(), claimed.getLeaseId());

        dispatcherService.failTask(claimed.getId(), claimed.getLeaseId(), "Fatal out-of-memory crash");

        Task deadLettered = taskRepository.findById(claimed.getId()).orElseThrow();
        assertThat(deadLettered.getStatus()).isEqualTo(TaskStatus.DEAD_LETTERED);
        assertThat(deadLettered.getRetryCount()).isEqualTo(2);
        assertThat(deadLettered.getCompletedAt()).isNotNull();
        assertThat(deadLettered.getWorkerId()).isNull();
        assertThat(deadLettered.getLeaseId()).isNull();
        assertThat(deadLettered.getErrorMessage()).isEqualTo("Fatal out-of-memory crash");

        List<com.aegis.model.DeadLetterEntry> dlqEntries = deadLetterRepository.findFiltered(wfId, 10, 0);
        assertThat(dlqEntries).hasSize(1);
        com.aegis.model.DeadLetterEntry dlq = dlqEntries.get(0);
        assertThat(dlq.getTaskId()).isEqualTo(claimed.getId());
        assertThat(dlq.getWorkflowId()).isEqualTo(wfId);
        assertThat(dlq.getReason()).isEqualTo("retry exhaustion: 2/2");
        assertThat(dlq.getLastError()).isEqualTo("Fatal out-of-memory crash");
        assertThat(dlq.getTotalAttempts()).isEqualTo(2);

        Optional<TaskAttempt> latestAttempt = taskAttemptRepository.findLatestByTaskId(claimed.getId());
        assertThat(latestAttempt).isPresent();
        assertThat(latestAttempt.get().getStatus()).isEqualTo("FAILED");
        assertThat(latestAttempt.get().getCompletedAt()).isNotNull();
        assertThat(latestAttempt.get().getErrorMessage()).isEqualTo("Fatal out-of-memory crash");
    }

    @Test
    @DisplayName("completeTask throws LeaseExpiredException if leaseId is invalid")
    void shouldRejectCompleteWithInvalidLease() {
        UUID wfId = createWorkflow();
        createQueuedTask(wfId, TaskType.STANDARD);

        UUID workerId = UUID.randomUUID();
        Task claimed = dispatcherService.claimTask(workerId).orElseThrow();
        dispatcherService.startTask(claimed.getId(), claimed.getLeaseId());

        UUID wrongLease = UUID.randomUUID();
        assertThatThrownBy(() -> dispatcherService.completeTask(claimed.getId(), wrongLease, Map.of()))
                .isInstanceOf(LeaseExpiredException.class);
    }

    @Test
    @DisplayName("failTask throws LeaseExpiredException if leaseId is invalid")
    void shouldRejectFailWithInvalidLease() {
        UUID wfId = createWorkflow();
        createQueuedTask(wfId, TaskType.STANDARD);

        UUID workerId = UUID.randomUUID();
        Task claimed = dispatcherService.claimTask(workerId).orElseThrow();
        dispatcherService.startTask(claimed.getId(), claimed.getLeaseId());

        UUID wrongLease = UUID.randomUUID();
        assertThatThrownBy(() -> dispatcherService.failTask(claimed.getId(), wrongLease, "Error"))
                .isInstanceOf(LeaseExpiredException.class);
    }
}
