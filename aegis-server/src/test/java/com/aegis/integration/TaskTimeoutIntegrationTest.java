package com.aegis.integration;

import com.aegis.exception.LeaseExpiredException;
import com.aegis.engine.MonitorEngine;
import com.aegis.model.DeadLetterEntry;
import com.aegis.model.Task;
import com.aegis.model.TaskAttempt;
import com.aegis.model.enums.TaskStatus;
import com.aegis.repository.DeadLetterRepository;
import com.aegis.repository.TaskAttemptRepository;
import com.aegis.repository.TaskRepository;
import com.aegis.repository.WorkerRepository;
import com.aegis.service.DispatcherService;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TaskTimeoutIntegrationTest extends BaseIntegrationTest {

    @Autowired
    private MonitorEngine monitorEngine;

    @Autowired
    private DispatcherService dispatcherService;

    @Autowired
    private TaskRepository taskRepository;

    @Autowired
    private TaskAttemptRepository taskAttemptRepository;

    @Autowired
    private DeadLetterRepository deadLetterRepository;

    @Autowired
    private WorkerRepository workerRepository;

    private UUID createWorkflow(String name) {
        UUID workflowId = UUID.randomUUID();
        jdbcTemplate.update("""
            INSERT INTO workflows (id, name, status, priority, created_at, updated_at)
            VALUES (?, ?, 'RUNNING', 10, NOW(), NOW())
            """, workflowId, name);
        return workflowId;
    }

    private Task createQueuedTask(UUID workflowId, String name, int maxRetries, int retryCount, int timeoutSeconds, int baseSeconds) {
        UUID taskId = UUID.randomUUID();
        jdbcTemplate.update("""
            INSERT INTO tasks (id, workflow_id, name, type, status, priority, max_retries, retry_count,
                               retry_backoff_base_seconds, timeout_seconds, heartbeat_timeout_seconds,
                               queued_at, created_at, updated_at)
            VALUES (?, ?, ?, 'STANDARD', 'QUEUED', 10, ?, ?, ?, ?, 30, NOW(), NOW(), NOW())
            """, taskId, workflowId, name, maxRetries, retryCount, baseSeconds, timeoutSeconds);
        return taskRepository.findById(taskId).orElseThrow();
    }

    private UUID createWorker(String name) {
        UUID workerId = UUID.randomUUID();
        jdbcTemplate.update("""
            INSERT INTO workers (id, name, status, capabilities, max_concurrency, current_tasks,
                                 last_heartbeat_at, registered_at)
            VALUES (?, ?, 'ACTIVE', '[]', 5, 0, NOW(), NOW())
            """, workerId, name);
        return workerId;
    }

    @Test
    @DisplayName("AC1: Running task exceeding timeout_seconds transitions to TIMED_OUT and audits attempt")
    void runningTaskExceedingTimeoutTransitionsToTimedOut() {
        UUID workflowId = createWorkflow("timeout-wf-ac1");
        Task task = createQueuedTask(workflowId, "timeout-task-1", 3, 0, 10, 2);
        UUID workerId = createWorker("worker-ac1");

        // Worker claims and starts task
        Task claimed = dispatcherService.claimTask(workerId).orElseThrow();
        dispatcherService.startTask(claimed.getId(), claimed.getLeaseId());
        int initialLeaseVersion = claimed.getLeaseVersion();

        // Simulate that the task has been RUNNING longer than timeout_seconds (10s)
        jdbcTemplate.update("UPDATE tasks SET started_at = NOW() - INTERVAL '15 seconds' WHERE id = ?", task.getId());

        // Create a sibling task that is RUNNING but within timeout (not expired)
        Task activeTask = createQueuedTask(workflowId, "still-running-task", 3, 0, 300, 2);
        Task activeClaimed = dispatcherService.claimTask(workerId).orElseThrow();
        dispatcherService.startTask(activeClaimed.getId(), activeClaimed.getLeaseId());

        // Trigger timeout detection
        List<Task> timedOutTasks = monitorEngine.timeoutRunningTasks();
        assertThat(timedOutTasks).extracting(Task::getId).contains(task.getId());
        assertThat(timedOutTasks).extracting(Task::getId).doesNotContain(activeTask.getId());

        // Verify task state in database
        Task afterTimeout = taskRepository.findById(task.getId()).orElseThrow();
        assertThat(afterTimeout.getStatus()).isEqualTo(TaskStatus.TIMED_OUT);
        assertThat(afterTimeout.getLeaseVersion()).isGreaterThan(initialLeaseVersion);
        assertThat(afterTimeout.getWorkerId()).isNull();
        assertThat(afterTimeout.getLeaseId()).isNull();
        assertThat(afterTimeout.getCompletedAt()).isNotNull();
        assertThat(afterTimeout.getErrorMessage()).contains("Task execution timed out after 10 seconds");

        // Verify attempt record was updated to TIMED_OUT
        Optional<TaskAttempt> attemptOpt = taskAttemptRepository.findLatestByTaskId(task.getId());
        assertThat(attemptOpt).isPresent();
        TaskAttempt attempt = attemptOpt.get();
        assertThat(attempt.getStatus()).isEqualTo("TIMED_OUT");
        assertThat(attempt.getCompletedAt()).isNotNull();
        assertThat(attempt.getErrorMessage()).contains("Task execution timed out after 10 seconds");

        // Verify non-expired task is untouched
        Task activeAfter = taskRepository.findById(activeTask.getId()).orElseThrow();
        assertThat(activeAfter.getStatus()).isEqualTo(TaskStatus.RUNNING);
    }

    @Test
    @DisplayName("AC2: TIMED_OUT task with remaining retries is re-queued with exponential backoff delay")
    void timedOutTaskWithRemainingRetriesIsRequeued() {
        UUID workflowId = createWorkflow("timeout-wf-retry");
        Task task = createQueuedTask(workflowId, "retryable-timed-out-task", 3, 0, 10, 5);
        UUID workerId = createWorker("worker-retry");

        Task claimed = dispatcherService.claimTask(workerId).orElseThrow();
        dispatcherService.startTask(claimed.getId(), claimed.getLeaseId());

        // Mark as timed out
        jdbcTemplate.update("UPDATE tasks SET started_at = NOW() - INTERVAL '15 seconds' WHERE id = ?", task.getId());
        monitorEngine.timeoutRunningTasks();

        Task timedOut = taskRepository.findById(task.getId()).orElseThrow();
        assertThat(timedOut.getStatus()).isEqualTo(TaskStatus.TIMED_OUT);

        // Process timed out tasks
        Instant beforeProcess = Instant.now();
        List<Task> processed = monitorEngine.processTimedOutTasks();
        assertThat(processed).extracting(Task::getId).contains(task.getId());

        Task requeued = taskRepository.findById(task.getId()).orElseThrow();
        assertThat(requeued.getStatus()).isEqualTo(TaskStatus.QUEUED);
        assertThat(requeued.getRetryCount()).isEqualTo(1);
        assertThat(requeued.getQueuedAt()).isAfter(beforeProcess.plusSeconds(4));
        assertThat(requeued.getWorkerId()).isNull();
        assertThat(requeued.getLeaseId()).isNull();

        // Cannot be claimed until queued_at arrives
        Optional<Task> cannotClaim = dispatcherService.claimTask(workerId);
        assertThat(cannotClaim).isEmpty();

        // Advance queued_at into past
        jdbcTemplate.update("UPDATE tasks SET queued_at = NOW() - INTERVAL '1 second' WHERE id = ?", task.getId());

        // Can now be claimed
        Optional<Task> claimedAgain = dispatcherService.claimTask(workerId);
        assertThat(claimedAgain).isPresent();
        assertThat(claimedAgain.get().getId()).isEqualTo(task.getId());
        assertThat(claimedAgain.get().getRetryCount()).isEqualTo(1);
    }

    @Test
    @DisplayName("AC2: TIMED_OUT task with exhausted retries transitions to DEAD_LETTERED and creates DLQ entry")
    void timedOutTaskWithExhaustedRetriesTransitionsToDeadLettered() {
        UUID workflowId = createWorkflow("timeout-wf-dlq");
        Task task = createQueuedTask(workflowId, "exhausted-timeout-task", 2, 2, 10, 2);
        UUID workerId = createWorker("worker-dlq");

        Task claimed = dispatcherService.claimTask(workerId).orElseThrow();
        dispatcherService.startTask(claimed.getId(), claimed.getLeaseId());

        // Timeout task
        jdbcTemplate.update("UPDATE tasks SET started_at = NOW() - INTERVAL '20 seconds' WHERE id = ?", task.getId());
        monitorEngine.timeoutRunningTasks();

        // Process timed out tasks -> should route to DLQ
        monitorEngine.processTimedOutTasks();

        Task deadLettered = taskRepository.findById(task.getId()).orElseThrow();
        assertThat(deadLettered.getStatus()).isEqualTo(TaskStatus.DEAD_LETTERED);
        assertThat(deadLettered.getRetryCount()).isEqualTo(3);
        assertThat(deadLettered.getCompletedAt()).isNotNull();

        // Verify DLQ entry
        List<DeadLetterEntry> dlqEntries = deadLetterRepository.findFiltered(workflowId, 10, 0);
        assertThat(dlqEntries).hasSize(1);
        DeadLetterEntry dlq = dlqEntries.get(0);
        assertThat(dlq.getTaskId()).isEqualTo(task.getId());
        assertThat(dlq.getWorkflowId()).isEqualTo(workflowId);
        assertThat(dlq.getReason()).isEqualTo("timeout exhaustion: 3/3");
        assertThat(dlq.getTotalAttempts()).isEqualTo(3);
    }

    @Test
    @DisplayName("Full monitor tick executes timeout detection and retry end-to-end")
    void fullMonitorTickExecutesTimeoutAndRetry() {
        UUID workflowId = createWorkflow("timeout-e2e-wf");
        Task task = createQueuedTask(workflowId, "e2e-timeout-task", 3, 0, 5, 2);
        UUID worker1 = createWorker("worker-e2e-1");
        UUID worker2 = createWorker("worker-e2e-2");

        Task claimed = dispatcherService.claimTask(worker1).orElseThrow();
        UUID lease1 = claimed.getLeaseId();
        dispatcherService.startTask(claimed.getId(), lease1);

        // Exceed timeout
        jdbcTemplate.update("UPDATE tasks SET started_at = NOW() - INTERVAL '10 seconds' WHERE id = ?", task.getId());

        // Run full monitor tick
        monitorEngine.tick();

        // Task should now be re-queued with retry_count = 1
        Task retried = taskRepository.findById(task.getId()).orElseThrow();
        assertThat(retried.getStatus()).isEqualTo(TaskStatus.QUEUED);
        assertThat(retried.getRetryCount()).isEqualTo(1);

        // Worker 1 tries to complete stale lease -> rejected
        assertThatThrownBy(() -> dispatcherService.completeTask(task.getId(), lease1, Map.of("result", "done")))
                .isInstanceOf(Exception.class);

        // Fast-forward queued_at
        jdbcTemplate.update("UPDATE tasks SET queued_at = NOW() - INTERVAL '1 second' WHERE id = ?", task.getId());

        // Worker 2 claims and completes task
        Task claimed2 = dispatcherService.claimTask(worker2).orElseThrow();
        assertThat(claimed2.getId()).isEqualTo(task.getId());
        dispatcherService.startTask(claimed2.getId(), claimed2.getLeaseId());
        dispatcherService.completeTask(claimed2.getId(), claimed2.getLeaseId(), Map.of("result", "success"));

        Task finished = taskRepository.findById(task.getId()).orElseThrow();
        assertThat(finished.getStatus()).isEqualTo(TaskStatus.SUCCEEDED);
    }
}
