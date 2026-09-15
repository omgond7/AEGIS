package com.aegis.integration;

import com.aegis.dto.request.ClaimTaskRequest;
import com.aegis.dto.response.ClaimTaskResponse;
import com.aegis.engine.MonitorEngine;
import com.aegis.model.Task;
import com.aegis.model.enums.TaskStatus;
import com.aegis.model.enums.TaskType;
import com.aegis.repository.TaskRepository;
import com.aegis.service.TaskService;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class LeaseRecoveryIntegrationTest extends BaseIntegrationTest {

    @Autowired
    private MonitorEngine monitorEngine;

    @Autowired
    private TaskRepository taskRepository;

    @Autowired
    private TaskService taskService;

    private UUID createWorkflow(String name) {
        UUID workflowId = UUID.randomUUID();
        jdbcTemplate.update("""
            INSERT INTO workflows (id, name, status, priority, created_at, updated_at)
            VALUES (?, ?, 'RUNNING', 10, NOW(), NOW())
            """, workflowId, name);
        return workflowId;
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
    @DisplayName("LEASED task with expired lease is re-queued with incremented lease_version")
    void leasedTaskWithExpiredLeaseShouldBeRequeued() {
        UUID workflowId = createWorkflow("leased-expiry-wf");
        UUID workerId = createWorker("worker-leased");
        UUID taskId = UUID.randomUUID();
        UUID leaseId = UUID.randomUUID();

        jdbcTemplate.update("""
            INSERT INTO tasks (id, workflow_id, name, type, status, priority, max_retries, retry_count,
                               timeout_seconds, heartbeat_timeout_seconds, worker_id, lease_id,
                               lease_expires_at, lease_version, created_at, updated_at)
            VALUES (?, ?, 'task-leased-expired', 'STANDARD', 'LEASED', 10, 3, 0,
                    60, 30, ?, ?, NOW() - INTERVAL '5 seconds', 1, NOW(), NOW())
            """, taskId, workflowId, workerId, leaseId);

        monitorEngine.tick();

        Task task = taskRepository.findById(taskId).orElseThrow();
        assertThat(task.getStatus()).isEqualTo(TaskStatus.QUEUED);
        assertThat(task.getWorkerId()).isNull();
        assertThat(task.getLeaseId()).isNull();
        assertThat(task.getLeaseExpiresAt()).isNull();
        assertThat(task.getLeaseVersion()).isEqualTo(2);
        assertThat(task.getRetryCount()).isEqualTo(1);
        assertThat(task.getQueuedAt()).isNotNull();
    }

    @Test
    @DisplayName("RUNNING task with expired lease is re-queued with incremented lease_version")
    void runningTaskWithExpiredLeaseShouldBeRequeued() {
        UUID workflowId = createWorkflow("running-expiry-wf");
        UUID workerId = createWorker("worker-running");
        UUID taskId = UUID.randomUUID();
        UUID leaseId = UUID.randomUUID();

        jdbcTemplate.update("""
            INSERT INTO tasks (id, workflow_id, name, type, status, priority, max_retries, retry_count,
                               timeout_seconds, heartbeat_timeout_seconds, worker_id, lease_id,
                               lease_expires_at, lease_version, created_at, updated_at)
            VALUES (?, ?, 'task-running-expired', 'STANDARD', 'RUNNING', 10, 3, 1,
                    60, 30, ?, ?, NOW() - INTERVAL '8 seconds', 3, NOW(), NOW())
            """, taskId, workflowId, workerId, leaseId);

        monitorEngine.tick();

        Task task = taskRepository.findById(taskId).orElseThrow();
        assertThat(task.getStatus()).isEqualTo(TaskStatus.QUEUED);
        assertThat(task.getWorkerId()).isNull();
        assertThat(task.getLeaseId()).isNull();
        assertThat(task.getLeaseExpiresAt()).isNull();
        assertThat(task.getLeaseVersion()).isEqualTo(4);
        assertThat(task.getRetryCount()).isEqualTo(2);
        assertThat(task.getQueuedAt()).isNotNull();
    }

    @Test
    @DisplayName("Reclaimed task can be claimed by a new worker")
    void reclaimedTaskIsClaimableByNewWorker() {
        UUID workflowId = createWorkflow("reclaim-claim-wf");
        UUID oldWorkerId = createWorker("old-worker");
        UUID newWorkerId = createWorker("new-worker");
        UUID taskId = UUID.randomUUID();
        UUID leaseId = UUID.randomUUID();

        // 1. Task originally leased to oldWorkerId with expired lease
        jdbcTemplate.update("""
            INSERT INTO tasks (id, workflow_id, name, type, status, priority, max_retries, retry_count,
                               timeout_seconds, heartbeat_timeout_seconds, worker_id, lease_id,
                               lease_expires_at, lease_version, created_at, updated_at)
            VALUES (?, ?, 'task-reclaimable', 'STANDARD', 'LEASED', 15, 3, 0,
                    60, 30, ?, ?, NOW() - INTERVAL '10 seconds', 1, NOW(), NOW())
            """, taskId, workflowId, oldWorkerId, leaseId);

        // 2. MonitorEngine recovers the expired task
        monitorEngine.tick();

        Task reclaimed = taskRepository.findById(taskId).orElseThrow();
        assertThat(reclaimed.getStatus()).isEqualTo(TaskStatus.QUEUED);
        assertThat(reclaimed.getLeaseVersion()).isEqualTo(2);

        // 3. New worker claims the task
        ClaimTaskRequest claimReq = new ClaimTaskRequest(newWorkerId, List.of(TaskType.STANDARD.name()));
        Optional<ClaimTaskResponse> claimResponse = taskService.claimTask(claimReq);

        assertThat(claimResponse).isPresent();
        ClaimTaskResponse claimed = claimResponse.get();
        assertThat(claimed.id()).isEqualTo(taskId);
        assertThat(claimed.workerId()).isEqualTo(newWorkerId);
        assertThat(claimed.status()).isEqualTo("LEASED");
        assertThat(claimed.leaseId()).isNotNull().isNotEqualTo(leaseId);
        assertThat(claimed.leaseExpiresAt()).isNotNull();

        // Verify task state in database after new claim
        Task inDb = taskRepository.findById(taskId).orElseThrow();
        assertThat(inDb.getStatus()).isEqualTo(TaskStatus.LEASED);
        assertThat(inDb.getWorkerId()).isEqualTo(newWorkerId);
        assertThat(inDb.getLeaseId()).isEqualTo(claimed.leaseId());
        assertThat(inDb.getLeaseVersion()).isEqualTo(3);
    }

    @Test
    @DisplayName("Expired task with retry_count >= max_retries transitions to DEAD_LETTERED")
    void expiredTaskExceedingMaxRetriesTransitionsToDeadLetter() {
        UUID workflowId = createWorkflow("dlq-expiry-wf");
        UUID workerId = createWorker("worker-dlq");
        UUID taskId = UUID.randomUUID();
        UUID leaseId = UUID.randomUUID();

        jdbcTemplate.update("""
            INSERT INTO tasks (id, workflow_id, name, type, status, priority, max_retries, retry_count,
                               timeout_seconds, heartbeat_timeout_seconds, worker_id, lease_id,
                               lease_expires_at, lease_version, payload, created_at, updated_at)
            VALUES (?, ?, 'task-max-retries', 'STANDARD', 'RUNNING', 10, 3, 3,
                    60, 30, ?, ?, NOW() - INTERVAL '5 seconds', 4, '{"key": "val"}'::jsonb, NOW(), NOW())
            """, taskId, workflowId, workerId, leaseId);

        monitorEngine.tick();

        Task task = taskRepository.findById(taskId).orElseThrow();
        assertThat(task.getStatus()).isEqualTo(TaskStatus.DEAD_LETTERED);
        assertThat(task.getWorkerId()).isNull();
        assertThat(task.getLeaseId()).isNull();
        assertThat(task.getLeaseExpiresAt()).isNull();
        assertThat(task.getErrorMessage()).contains("Max retries exceeded");

        // Verify DLQ entry was inserted
        Integer dlqCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM dead_letter_queue WHERE task_id = ? AND reason = 'MAX_RETRIES_EXCEEDED'",
                Integer.class, taskId);
        assertThat(dlqCount).isEqualTo(1);
    }

    @Test
    @DisplayName("Active tasks with future lease expiry remain untouched")
    void activeTasksWithFutureLeaseRemainUntouched() {
        UUID workflowId = createWorkflow("active-lease-wf");
        UUID workerId = createWorker("worker-active");

        UUID leasedTaskId = UUID.randomUUID();
        UUID leasedLeaseId = UUID.randomUUID();
        UUID runningTaskId = UUID.randomUUID();
        UUID runningLeaseId = UUID.randomUUID();

        jdbcTemplate.update("""
            INSERT INTO tasks (id, workflow_id, name, type, status, priority, max_retries, retry_count,
                               timeout_seconds, heartbeat_timeout_seconds, worker_id, lease_id,
                               lease_expires_at, lease_version, created_at, updated_at)
            VALUES (?, ?, 'task-leased-active', 'STANDARD', 'LEASED', 10, 3, 0,
                    60, 30, ?, ?, NOW() + INTERVAL '60 seconds', 1, NOW(), NOW()),
                   (?, ?, 'task-running-active', 'STANDARD', 'RUNNING', 10, 3, 1,
                    60, 30, ?, ?, NOW() + INTERVAL '60 seconds', 2, NOW(), NOW())
            """, leasedTaskId, workflowId, workerId, leasedLeaseId,
                 runningTaskId, workflowId, workerId, runningLeaseId);

        monitorEngine.tick();

        Task leasedTask = taskRepository.findById(leasedTaskId).orElseThrow();
        assertThat(leasedTask.getStatus()).isEqualTo(TaskStatus.LEASED);
        assertThat(leasedTask.getWorkerId()).isEqualTo(workerId);
        assertThat(leasedTask.getLeaseId()).isEqualTo(leasedLeaseId);
        assertThat(leasedTask.getLeaseVersion()).isEqualTo(1);

        Task runningTask = taskRepository.findById(runningTaskId).orElseThrow();
        assertThat(runningTask.getStatus()).isEqualTo(TaskStatus.RUNNING);
        assertThat(runningTask.getWorkerId()).isEqualTo(workerId);
        assertThat(runningTask.getLeaseId()).isEqualTo(runningLeaseId);
        assertThat(runningTask.getLeaseVersion()).isEqualTo(2);
    }
}
