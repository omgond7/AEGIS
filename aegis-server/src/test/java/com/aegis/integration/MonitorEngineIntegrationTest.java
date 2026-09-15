package com.aegis.integration;

import com.aegis.engine.MonitorEngine;
import com.aegis.model.Task;
import com.aegis.model.Worker;
import com.aegis.model.enums.TaskStatus;
import com.aegis.repository.TaskRepository;
import com.aegis.repository.WorkerRepository;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class MonitorEngineIntegrationTest extends BaseIntegrationTest {

    @Autowired
    private MonitorEngine monitorEngine;

    @Autowired
    private TaskRepository taskRepository;

    @Autowired
    private WorkerRepository workerRepository;

    @Test
    @DisplayName("MonitorEngine.tick should reclaim expired leases and mark stale workers offline")
    void tickShouldReclaimExpiredLeasesAndMarkStaleWorkers() {
        // 1. Create a workflow
        UUID workflowId = UUID.randomUUID();
        jdbcTemplate.update("""
            INSERT INTO workflows (id, name, status, priority, created_at, updated_at)
            VALUES (?, 'monitor-test-wf', 'RUNNING', 10, NOW(), NOW())
            """, workflowId);

        // 2. Create worker 1 (stale: last_heartbeat_at 70s ago)
        UUID staleWorkerId = UUID.randomUUID();
        jdbcTemplate.update("""
            INSERT INTO workers (id, name, status, capabilities, max_concurrency, current_tasks,
                                 last_heartbeat_at, registered_at)
            VALUES (?, 'stale-worker', 'ACTIVE', '[]', 5, 1, NOW() - INTERVAL '70 seconds', NOW() - INTERVAL '100 seconds')
            """, staleWorkerId);

        // 3. Create worker 2 (healthy: last_heartbeat_at NOW())
        UUID healthyWorkerId = UUID.randomUUID();
        jdbcTemplate.update("""
            INSERT INTO workers (id, name, status, capabilities, max_concurrency, current_tasks,
                                 last_heartbeat_at, registered_at)
            VALUES (?, 'healthy-worker', 'ACTIVE', '[]', 5, 1, NOW(), NOW())
            """, healthyWorkerId);

        // 4. Create an expired leased task
        UUID expiredTaskId = UUID.randomUUID();
        UUID expiredLeaseId = UUID.randomUUID();
        jdbcTemplate.update("""
            INSERT INTO tasks (id, workflow_id, name, type, status, priority, max_retries, retry_count,
                               timeout_seconds, heartbeat_timeout_seconds, worker_id, lease_id,
                               lease_expires_at, lease_version, created_at, updated_at)
            VALUES (?, ?, 'expired-task', 'STANDARD', 'LEASED', 10, 3, 0,
                    60, 30, ?, ?, NOW() - INTERVAL '10 seconds', 1, NOW(), NOW())
            """, expiredTaskId, workflowId, staleWorkerId, expiredLeaseId);

        // 5. Create an active running task (valid future lease)
        UUID activeTaskId = UUID.randomUUID();
        UUID activeLeaseId = UUID.randomUUID();
        jdbcTemplate.update("""
            INSERT INTO tasks (id, workflow_id, name, type, status, priority, max_retries, retry_count,
                               timeout_seconds, heartbeat_timeout_seconds, worker_id, lease_id,
                               lease_expires_at, lease_version, created_at, updated_at)
            VALUES (?, ?, 'active-task', 'STANDARD', 'RUNNING', 10, 3, 0,
                    60, 30, ?, ?, NOW() + INTERVAL '30 seconds', 1, NOW(), NOW())
            """, activeTaskId, workflowId, healthyWorkerId, activeLeaseId);

        // Execute monitor engine tick
        monitorEngine.tick();

        // Verify expired task is re-queued, lease cleared, and lease_version incremented
        Task reclaimedTask = taskRepository.findById(expiredTaskId).orElseThrow();
        assertThat(reclaimedTask.getStatus()).isEqualTo(TaskStatus.QUEUED);
        assertThat(reclaimedTask.getWorkerId()).isNull();
        assertThat(reclaimedTask.getLeaseId()).isNull();
        assertThat(reclaimedTask.getLeaseExpiresAt()).isNull();
        assertThat(reclaimedTask.getLeaseVersion()).isEqualTo(2);
        assertThat(reclaimedTask.getRetryCount()).isEqualTo(1);

        // Verify active task remains untouched
        Task activeTask = taskRepository.findById(activeTaskId).orElseThrow();
        assertThat(activeTask.getStatus()).isEqualTo(TaskStatus.RUNNING);
        assertThat(activeTask.getWorkerId()).isEqualTo(healthyWorkerId);
        assertThat(activeTask.getLeaseId()).isEqualTo(activeLeaseId);

        // Verify stale worker is marked OFFLINE
        Worker staleWorker = workerRepository.findById(staleWorkerId).orElseThrow();
        assertThat(staleWorker.getStatus()).isEqualTo(com.aegis.model.enums.WorkerStatus.OFFLINE);

        // Verify healthy worker remains ACTIVE
        Worker healthyWorker = workerRepository.findById(healthyWorkerId).orElseThrow();
        assertThat(healthyWorker.getStatus()).isEqualTo(com.aegis.model.enums.WorkerStatus.ACTIVE);
    }
}
