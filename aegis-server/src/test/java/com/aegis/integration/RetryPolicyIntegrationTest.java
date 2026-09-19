package com.aegis.integration;

import com.aegis.model.DeadLetterEntry;
import com.aegis.model.Task;
import com.aegis.model.enums.TaskStatus;
import com.aegis.repository.DeadLetterRepository;
import com.aegis.repository.TaskRepository;
import com.aegis.service.DispatcherService;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class RetryPolicyIntegrationTest extends BaseIntegrationTest {

    @Autowired
    private DispatcherService dispatcherService;

    @Autowired
    private TaskRepository taskRepository;

    @Autowired
    private DeadLetterRepository deadLetterRepository;

    private UUID createWorkflow(String name) {
        UUID workflowId = UUID.randomUUID();
        jdbcTemplate.update("""
            INSERT INTO workflows (id, name, status, priority, created_at, updated_at)
            VALUES (?, ?, 'RUNNING', 10, NOW(), NOW())
            """, workflowId, name);
        return workflowId;
    }

    private Task createQueuedTask(UUID workflowId, String name, int maxRetries, int retryCount, int baseSeconds) {
        UUID taskId = UUID.randomUUID();
        jdbcTemplate.update("""
            INSERT INTO tasks (id, workflow_id, name, type, status, priority, max_retries, retry_count,
                               retry_backoff_base_seconds, timeout_seconds, heartbeat_timeout_seconds,
                               queued_at, created_at, updated_at)
            VALUES (?, ?, ?, 'STANDARD', 'QUEUED', 10, ?, ?, ?, 300, 30, NOW(), NOW(), NOW())
            """, taskId, workflowId, name, maxRetries, retryCount, baseSeconds);
        return taskRepository.findById(taskId).orElseThrow();
    }

    @Test
    @DisplayName("Failed task with remaining retries is re-queued with future queued_at and skipped by claimTask until queued_at passes")
    void failedTaskWithRetriesIsRequeuedAndSkippedUntilQueuedAt() {
        UUID workflowId = createWorkflow("retry-backoff-wf");
        Task task = createQueuedTask(workflowId, "flaky-task", 3, 0, 10);
        UUID workerId = UUID.randomUUID();

        // 1. Worker claims and starts task
        Task claimed = dispatcherService.claimTask(workerId).orElseThrow();
        assertThat(claimed.getId()).isEqualTo(task.getId());
        dispatcherService.startTask(claimed.getId(), claimed.getLeaseId());

        // 2. Task fails
        Instant beforeFail = Instant.now();
        dispatcherService.failTask(claimed.getId(), claimed.getLeaseId(), "Temporary 503 error");

        // 3. Task is now QUEUED with retry_count = 1 and future queued_at (approx 10s + jitter)
        Task retried = taskRepository.findById(task.getId()).orElseThrow();
        assertThat(retried.getStatus()).isEqualTo(TaskStatus.QUEUED);
        assertThat(retried.getRetryCount()).isEqualTo(1);
        assertThat(retried.getLeaseId()).isNull();
        assertThat(retried.getWorkerId()).isNull();
        assertThat(retried.getQueuedAt()).isAfter(beforeFail.plusSeconds(9));

        // 4. Claim query must skip this task because queued_at is in the future
        Optional<Task> cannotClaimYet = dispatcherService.claimTask(workerId);
        assertThat(cannotClaimYet).isEmpty();

        // 5. Fast-forward queued_at into the past
        jdbcTemplate.update("UPDATE tasks SET queued_at = NOW() - INTERVAL '1 second' WHERE id = ?", task.getId());

        // 6. Task can now be claimed again
        Optional<Task> claimedAgain = dispatcherService.claimTask(workerId);
        assertThat(claimedAgain).isPresent();
        assertThat(claimedAgain.get().getId()).isEqualTo(task.getId());
        assertThat(claimedAgain.get().getRetryCount()).isEqualTo(1);
    }

    @Test
    @DisplayName("Task exceeding max_retries transitions to DEAD_LETTERED and creates DLQ entry")
    void taskExceedingMaxRetriesTransitionsToDeadLetteredAndCreatesDlqEntry() {
        UUID workflowId = createWorkflow("dlq-wf");
        Task task = createQueuedTask(workflowId, "failing-task", 2, 2, 2);
        UUID workerId = UUID.randomUUID();

        // 1. Worker claims and starts task (attempt 3)
        Task claimed = dispatcherService.claimTask(workerId).orElseThrow();
        dispatcherService.startTask(claimed.getId(), claimed.getLeaseId());

        // 2. Task fails on final attempt
        dispatcherService.failTask(claimed.getId(), claimed.getLeaseId(), "Fatal unrecoverable error");

        // 3. Task transitions to DEAD_LETTERED
        Task deadLettered = taskRepository.findById(task.getId()).orElseThrow();
        assertThat(deadLettered.getStatus()).isEqualTo(TaskStatus.DEAD_LETTERED);
        assertThat(deadLettered.getRetryCount()).isEqualTo(3);
        assertThat(deadLettered.getCompletedAt()).isNotNull();
        assertThat(deadLettered.getLeaseId()).isNull();
        assertThat(deadLettered.getWorkerId()).isNull();
        assertThat(deadLettered.getErrorMessage()).isEqualTo("Fatal unrecoverable error");

        // 4. DLQ entry is created
        List<DeadLetterEntry> dlqEntries = deadLetterRepository.findFiltered(workflowId, 10, 0);
        assertThat(dlqEntries).hasSize(1);
        DeadLetterEntry dlq = dlqEntries.get(0);
        assertThat(dlq.getTaskId()).isEqualTo(task.getId());
        assertThat(dlq.getWorkflowId()).isEqualTo(workflowId);
        assertThat(dlq.getReason()).isEqualTo("retry exhaustion: 3/3");
        assertThat(dlq.getLastError()).isEqualTo("Fatal unrecoverable error");
        assertThat(dlq.getTotalAttempts()).isEqualTo(3);

        // 5. Cannot be claimed
        Optional<Task> cannotClaim = dispatcherService.claimTask(workerId);
        assertThat(cannotClaim).isEmpty();
    }

    @Test
    @DisplayName("Backoff delay increases exponentially with attempt count and caps at 300s")
    void backoffIncreasesExponentiallyAndCaps() {
        UUID workflowId = createWorkflow("exponential-growth-wf");
        UUID workerId = UUID.randomUUID();

        // Attempt 0 -> base 2s * 2^0 + jitter in [2, 3)
        Task task = createQueuedTask(workflowId, "exp-task", 15, 0, 2);
        Task c0 = dispatcherService.claimTask(workerId).orElseThrow();
        dispatcherService.startTask(c0.getId(), c0.getLeaseId());

        Instant t0 = Instant.now();
        dispatcherService.failTask(c0.getId(), c0.getLeaseId(), "err0");
        Task r0 = taskRepository.findById(task.getId()).orElseThrow();
        Duration delay0 = Duration.between(t0, r0.getQueuedAt());
        assertThat(delay0.toMillis()).isBetween(1800L, 3500L);

        // Attempt 1 -> base 2s * 2^1 + jitter in [4, 5)
        jdbcTemplate.update("UPDATE tasks SET queued_at = NOW() - INTERVAL '1 second' WHERE id = ?", task.getId());
        Task c1 = dispatcherService.claimTask(workerId).orElseThrow();
        dispatcherService.startTask(c1.getId(), c1.getLeaseId());

        Instant t1 = Instant.now();
        dispatcherService.failTask(c1.getId(), c1.getLeaseId(), "err1");
        Task r1 = taskRepository.findById(task.getId()).orElseThrow();
        Duration delay1 = Duration.between(t1, r1.getQueuedAt());
        assertThat(delay1.toMillis()).isBetween(3800L, 5500L);

        // Attempt 2 -> base 2s * 2^2 + jitter in [8, 9)
        jdbcTemplate.update("UPDATE tasks SET queued_at = NOW() - INTERVAL '1 second' WHERE id = ?", task.getId());
        Task c2 = dispatcherService.claimTask(workerId).orElseThrow();
        dispatcherService.startTask(c2.getId(), c2.getLeaseId());

        Instant t2 = Instant.now();
        dispatcherService.failTask(c2.getId(), c2.getLeaseId(), "err2");
        Task r2 = taskRepository.findById(task.getId()).orElseThrow();
        Duration delay2 = Duration.between(t2, r2.getQueuedAt());
        assertThat(delay2.toMillis()).isBetween(7800L, 9500L);

        // Large attempt -> test 300s ceiling
        jdbcTemplate.update("UPDATE tasks SET retry_count = 10, queued_at = NOW() - INTERVAL '1 second' WHERE id = ?", task.getId());
        Task c10 = dispatcherService.claimTask(workerId).orElseThrow();
        dispatcherService.startTask(c10.getId(), c10.getLeaseId());

        Instant t10 = Instant.now();
        dispatcherService.failTask(c10.getId(), c10.getLeaseId(), "err10");
        Task r10 = taskRepository.findById(task.getId()).orElseThrow();
        Duration delay10 = Duration.between(t10, r10.getQueuedAt());
        // 300s max + jitter [0, 1.0)
        assertThat(delay10.toMillis()).isBetween(299000L, 302000L);
    }
}
