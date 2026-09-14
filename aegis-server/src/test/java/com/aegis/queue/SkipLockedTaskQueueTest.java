package com.aegis.queue;

import com.aegis.integration.BaseIntegrationTest;
import com.aegis.model.Task;
import com.aegis.model.enums.TaskType;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import java.util.*;
import java.util.concurrent.*;

import static org.assertj.core.api.Assertions.assertThat;

class SkipLockedTaskQueueTest extends BaseIntegrationTest {

    @Autowired
    private SkipLockedTaskQueue taskQueue;

    @Test
    @DisplayName("Empty queue returns Optional.empty() without error")
    void shouldReturnEmptyWhenQueueIsEmpty() {
        UUID workerId = UUID.randomUUID();
        Optional<Task> result = taskQueue.claim(workerId);
        assertThat(result).isEmpty();
    }

    @Test
    @DisplayName("10 concurrent threads claim 10 QUEUED tasks -> 10 unique tasks with zero double-claims")
    void shouldClaimAllUniqueTasksConcurrentlyUnderHeavyLoad() throws InterruptedException {
        // Setup: Create a workflow and 10 queued tasks
        UUID workflowId = UUID.randomUUID();
        jdbcTemplate.update("""
            INSERT INTO workflows (id, name, status, priority, created_at, updated_at)
            VALUES (?, 'concurrency-wf', 'RUNNING', 10, NOW(), NOW())
            """, workflowId);

        List<UUID> createdTaskIds = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            UUID taskId = UUID.randomUUID();
            createdTaskIds.add(taskId);
            jdbcTemplate.update("""
                INSERT INTO tasks (id, workflow_id, name, type, status, priority, max_retries, retry_count,
                                   timeout_seconds, heartbeat_timeout_seconds, queued_at, created_at, updated_at)
                VALUES (?, ?, ?, 'STANDARD', 'QUEUED', 10, 3, 0, 300, 30, NOW(), NOW(), NOW())
                """, taskId, workflowId, "task-" + i);
        }

        int threadCount = 10;
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        CountDownLatch startGun = new CountDownLatch(1);
        CountDownLatch finishLatch = new CountDownLatch(threadCount);

        ConcurrentLinkedQueue<UUID> claimedTaskIds = new ConcurrentLinkedQueue<>();
        ConcurrentLinkedQueue<UUID> claimedLeaseIds = new ConcurrentLinkedQueue<>();

        for (int i = 0; i < threadCount; i++) {
            UUID workerId = UUID.randomUUID();
            executor.submit(() -> {
                try {
                    startGun.await();
                    Optional<Task> task = taskQueue.claim(workerId);
                    task.ifPresent(t -> {
                        claimedTaskIds.add(t.getId());
                        claimedLeaseIds.add(t.getLeaseId());
                    });
                } catch (Exception e) {
                    e.printStackTrace();
                } finally {
                    finishLatch.countDown();
                }
            });
        }

        // Fire all threads simultaneously
        startGun.countDown();
        boolean completed = finishLatch.await(10, TimeUnit.SECONDS);
        executor.shutdown();

        assertThat(completed).isTrue();

        // 1. All 10 tasks claimed
        assertThat(claimedTaskIds).hasSize(10);

        // 2. No collisions: all 10 claimed task IDs are distinct
        Set<UUID> uniqueTaskIds = new HashSet<>(claimedTaskIds);
        assertThat(uniqueTaskIds).hasSize(10);
        assertThat(uniqueTaskIds).containsExactlyInAnyOrderElementsOf(createdTaskIds);

        // 3. All 10 leases are distinct
        Set<UUID> uniqueLeases = new HashSet<>(claimedLeaseIds);
        assertThat(uniqueLeases).hasSize(10);

        // 4. In database, all 10 are LEASED with worker IDs
        Integer leasedCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM tasks WHERE workflow_id = ? AND status = 'LEASED'", Integer.class, workflowId);
        assertThat(leasedCount).isEqualTo(10);

        // 5. Subsequent claim returns empty
        Optional<Task> nextClaim = taskQueue.claim(UUID.randomUUID());
        assertThat(nextClaim).isEmpty();
    }

    @Test
    @DisplayName("Task type filtering: worker claims only matching task types")
    void shouldRespectTaskTypeFiltering() {
        UUID workflowId = UUID.randomUUID();
        jdbcTemplate.update("""
            INSERT INTO workflows (id, name, status, priority, created_at, updated_at)
            VALUES (?, 'type-wf', 'RUNNING', 10, NOW(), NOW())
            """, workflowId);

        UUID agentTaskId = UUID.randomUUID();
        jdbcTemplate.update("""
            INSERT INTO tasks (id, workflow_id, name, type, status, priority, max_retries, retry_count,
                               timeout_seconds, heartbeat_timeout_seconds, queued_at, created_at, updated_at)
            VALUES (?, ?, 'agent-task', 'AGENT', 'QUEUED', 10, 3, 0, 300, 30, NOW(), NOW(), NOW())
            """, agentTaskId, workflowId);

        UUID standardTaskId = UUID.randomUUID();
        jdbcTemplate.update("""
            INSERT INTO tasks (id, workflow_id, name, type, status, priority, max_retries, retry_count,
                               timeout_seconds, heartbeat_timeout_seconds, queued_at, created_at, updated_at)
            VALUES (?, ?, 'standard-task', 'STANDARD', 'QUEUED', 10, 3, 0, 300, 30, NOW(), NOW(), NOW())
            """, standardTaskId, workflowId);

        UUID workerId = UUID.randomUUID();

        // Worker requesting only AGENT gets the agent task
        Optional<Task> agentClaim = taskQueue.claim(workerId, List.of(TaskType.AGENT));
        assertThat(agentClaim).isPresent();
        assertThat(agentClaim.get().getId()).isEqualTo(agentTaskId);
        assertThat(agentClaim.get().getType()).isEqualTo(TaskType.AGENT);

        // Another AGENT request returns empty because only STANDARD remains
        Optional<Task> secondAgent = taskQueue.claim(workerId, List.of(TaskType.AGENT));
        assertThat(secondAgent).isEmpty();

        // Worker requesting STANDARD gets the standard task
        Optional<Task> standardClaim = taskQueue.claim(workerId, List.of(TaskType.STANDARD));
        assertThat(standardClaim).isPresent();
        assertThat(standardClaim.get().getId()).isEqualTo(standardTaskId);
    }

    @Test
    @DisplayName("Priority ordering: tasks claimed in descending priority order")
    void shouldClaimInDescendingPriorityOrder() {
        UUID workflowId = UUID.randomUUID();
        jdbcTemplate.update("""
            INSERT INTO workflows (id, name, status, priority, created_at, updated_at)
            VALUES (?, 'priority-wf', 'RUNNING', 10, NOW(), NOW())
            """, workflowId);

        UUID lowId = UUID.randomUUID();
        UUID medId = UUID.randomUUID();
        UUID highId = UUID.randomUUID();

        jdbcTemplate.update("""
            INSERT INTO tasks (id, workflow_id, name, type, status, priority, max_retries, retry_count,
                               timeout_seconds, heartbeat_timeout_seconds, queued_at, created_at, updated_at)
            VALUES (?, ?, 'low-prio', 'STANDARD', 'QUEUED', 10, 3, 0, 300, 30, NOW(), NOW(), NOW())
            """, lowId, workflowId);

        jdbcTemplate.update("""
            INSERT INTO tasks (id, workflow_id, name, type, status, priority, max_retries, retry_count,
                               timeout_seconds, heartbeat_timeout_seconds, queued_at, created_at, updated_at)
            VALUES (?, ?, 'med-prio', 'STANDARD', 'QUEUED', 50, 3, 0, 300, 30, NOW(), NOW(), NOW())
            """, medId, workflowId);

        jdbcTemplate.update("""
            INSERT INTO tasks (id, workflow_id, name, type, status, priority, max_retries, retry_count,
                               timeout_seconds, heartbeat_timeout_seconds, queued_at, created_at, updated_at)
            VALUES (?, ?, 'high-prio', 'STANDARD', 'QUEUED', 100, 3, 0, 300, 30, NOW(), NOW(), NOW())
            """, highId, workflowId);

        UUID workerId = UUID.randomUUID();

        // 1st claim: high priority (100)
        Optional<Task> first = taskQueue.claim(workerId);
        assertThat(first).isPresent();
        assertThat(first.get().getId()).isEqualTo(highId);
        assertThat(first.get().getPriority()).isEqualTo(100);

        // 2nd claim: medium priority (50)
        Optional<Task> second = taskQueue.claim(workerId);
        assertThat(second).isPresent();
        assertThat(second.get().getId()).isEqualTo(medId);
        assertThat(second.get().getPriority()).isEqualTo(50);

        // 3rd claim: low priority (10)
        Optional<Task> third = taskQueue.claim(workerId);
        assertThat(third).isPresent();
        assertThat(third.get().getId()).isEqualTo(lowId);
        assertThat(third.get().getPriority()).isEqualTo(10);

        // 4th claim: empty
        assertThat(taskQueue.claim(workerId)).isEmpty();
    }
}
