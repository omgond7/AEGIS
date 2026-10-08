package com.aegis.integration;

import com.aegis.model.Task;
import com.aegis.model.enums.TaskStatus;
import com.aegis.model.enums.TaskType;
import com.aegis.repository.TaskRepository;
import com.aegis.service.DispatcherService;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.assertj.core.api.Assertions.assertThat;

class FairSchedulingIntegrationTest extends BaseIntegrationTest {

    @Autowired
    private DispatcherService dispatcherService;

    @Autowired
    private TaskRepository taskRepository;

    private UUID createWorkflow(String name) {
        UUID id = UUID.randomUUID();
        jdbcTemplate.update("""
            INSERT INTO workflows (id, name, status, priority, created_at, updated_at)
            VALUES (?, ?, 'RUNNING', 10, NOW(), NOW())
            """, id, name);
        return id;
    }

    private UUID createWorker(String name) {
        UUID id = UUID.randomUUID();
        jdbcTemplate.update("""
            INSERT INTO workers (id, name, status, capabilities, max_concurrency, current_tasks,
                                 last_heartbeat_at, registered_at)
            VALUES (?, ?, 'ACTIVE', '[]'::jsonb, 20, 0, NOW(), NOW())
            """, id, name);
        return id;
    }

    private Task createTask(UUID workflowId, String name, int priority,
                            String rateLimitKey, Integer rateLimitPerSecond) {
        UUID taskId = UUID.randomUUID();
        jdbcTemplate.update("""
            INSERT INTO tasks (id, workflow_id, name, type, status, priority, max_retries, retry_count,
                               retry_backoff_base_seconds, timeout_seconds, heartbeat_timeout_seconds,
                               rate_limit_key, rate_limit_per_second, payload, created_at, updated_at, queued_at)
            VALUES (?, ?, ?, 'STANDARD', 'QUEUED', ?, 3, 0, 2, 300, 30, ?, ?, '{}'::jsonb, NOW(), NOW(), NOW())
            """, taskId, workflowId, name, priority, rateLimitKey, rateLimitPerSecond);

        return taskRepository.findById(taskId).orElseThrow();
    }

    @Test
    @DisplayName("AC1: Rate limits are per-key across different workflows (independent token buckets)")
    void differentWorkflowsWithDifferentKeysHaveIndependentLimits() {
        UUID workflowA = createWorkflow("payment-wf");
        UUID workflowB = createWorkflow("inventory-wf");
        UUID workerId = createWorker("fair-worker-1");

        String keyA = "payment-gateway-" + System.nanoTime();
        String keyB = "inventory-service-" + System.nanoTime();

        // Workflow A has 2 tasks: taskA1 (priority 60), taskA2 (priority 40), keyA limit = 1/sec
        Task taskA1 = createTask(workflowA, "pay-order-1", 60, keyA, 1);
        Task taskA2 = createTask(workflowA, "pay-order-2", 40, keyA, 1);

        // Workflow B has 2 tasks: taskB1 (priority 60), taskB2 (priority 40), keyB limit = 1/sec
        Task taskB1 = createTask(workflowB, "sync-stock-1", 60, keyB, 1);
        Task taskB2 = createTask(workflowB, "sync-stock-2", 40, keyB, 1);

        // 1. Claim from Workflow A -> succeeds (1/1 token used for keyA)
        Optional<Task> claimA1 = dispatcherService.claimTask(workerId, List.of(TaskType.STANDARD));
        assertThat(claimA1).isPresent();
        assertThat(claimA1.get().getId()).isEqualTo(taskA1.getId());
        assertThat(claimA1.get().getStatus()).isEqualTo(TaskStatus.LEASED);

        // 2. Claim from Workflow B -> succeeds immediately! KeyB is independent of KeyA
        Optional<Task> claimB1 = dispatcherService.claimTask(workerId, List.of(TaskType.STANDARD));
        assertThat(claimB1).isPresent();
        assertThat(claimB1.get().getId()).isEqualTo(taskB1.getId());
        assertThat(claimB1.get().getStatus()).isEqualTo(TaskStatus.LEASED);

        // 3. Next claim attempts taskA2 -> throttled by keyA (quota consumed)
        Optional<Task> claimA2 = dispatcherService.claimTask(workerId, List.of(TaskType.STANDARD));
        assertThat(claimA2).isEmpty();

        Task taskA2Db = taskRepository.findById(taskA2.getId()).orElseThrow();
        assertThat(taskA2Db.getStatus()).isEqualTo(TaskStatus.QUEUED);
        assertThat(taskA2Db.getWorkerId()).isNull();

        // 4. Next claim attempts taskB2 -> throttled by keyB (quota consumed)
        Optional<Task> claimB2 = dispatcherService.claimTask(workerId, List.of(TaskType.STANDARD));
        assertThat(claimB2).isEmpty();

        Task taskB2Db = taskRepository.findById(taskB2.getId()).orElseThrow();
        assertThat(taskB2Db.getStatus()).isEqualTo(TaskStatus.QUEUED);
        assertThat(taskB2Db.getWorkerId()).isNull();
    }

    @Test
    @DisplayName("AC2: Tasks without rate_limit_key are unrestricted and never blocked by other workflows")
    void tasksWithoutRateLimitKeyAreUnrestrictedAcrossWorkflows() {
        UUID workflowHeavy = createWorkflow("bulk-export-wf");
        UUID workflowInteractive = createWorkflow("interactive-user-wf");
        UUID workerId = createWorker("fair-worker-2");

        String throttledKey = "heavy-export-" + System.nanoTime();

        // High priority workflow with strict rate limiting: priority 100, limit 1/sec
        Task heavy1 = createTask(workflowHeavy, "export-chunk-1", 100, throttledKey, 1);
        Task heavy2 = createTask(workflowHeavy, "export-chunk-2", 100, throttledKey, 1);

        // Lower priority workflow with unrestricted tasks: priority 50, no rate_limit_key
        List<Task> unrestrictedTasks = new ArrayList<>();
        for (int i = 1; i <= 5; i++) {
            unrestrictedTasks.add(createTask(workflowInteractive, "user-action-" + i, 50, null, null));
        }

        // 1. Claim heavy1 (highest priority 100) -> succeeds
        Optional<Task> claimHeavy1 = dispatcherService.claimTask(workerId, List.of(TaskType.STANDARD));
        assertThat(claimHeavy1).isPresent();
        assertThat(claimHeavy1.get().getId()).isEqualTo(heavy1.getId());

        // 2. Claim heavy2 (priority 100) -> throttled and released to QUEUED with future delay
        Optional<Task> claimHeavy2 = dispatcherService.claimTask(workerId, List.of(TaskType.STANDARD));
        assertThat(claimHeavy2).isEmpty();

        Task heavy2Db = taskRepository.findById(heavy2.getId()).orElseThrow();
        assertThat(heavy2Db.getStatus()).isEqualTo(TaskStatus.QUEUED);
        assertThat(heavy2Db.getWorkerId()).isNull();

        // 3. Now, all 5 unrestricted tasks from workflowInteractive should be claimed rapidly without throttling
        List<UUID> claimedUnrestrictedIds = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            Optional<Task> claim = dispatcherService.claimTask(workerId, List.of(TaskType.STANDARD));
            assertThat(claim).as("Unrestricted task #%d should claim successfully", i + 1).isPresent();
            claimedUnrestrictedIds.add(claim.get().getId());
        }

        List<UUID> expectedIds = unrestrictedTasks.stream().map(Task::getId).toList();
        assertThat(claimedUnrestrictedIds).containsExactlyElementsOf(expectedIds);
    }

    @Test
    @DisplayName("Shared rate limit key across workflows correctly enforces aggregated quota")
    void sharedRateLimitKeyAcrossWorkflowsLimitsAggregatedConsumption() {
        UUID workflowA = createWorkflow("wf-salesforce-sync");
        UUID workflowB = createWorkflow("wf-salesforce-reporting");
        UUID workerId = createWorker("fair-worker-3");

        String sharedKey = "salesforce-api-quota-" + System.nanoTime();

        // Both workflows share the same rateLimitKey with limit 2/sec
        Task taskA1 = createTask(workflowA, "sf-sync-lead", 60, sharedKey, 2);
        Task taskA2 = createTask(workflowA, "sf-sync-contact", 60, sharedKey, 2);
        Task taskB1 = createTask(workflowB, "sf-export-report", 60, sharedKey, 2);

        // 1. First claim: taskA1 succeeds (1/2 tokens used)
        Optional<Task> claim1 = dispatcherService.claimTask(workerId, List.of(TaskType.STANDARD));
        assertThat(claim1).isPresent();
        assertThat(claim1.get().getId()).isEqualTo(taskA1.getId());

        // 2. Second claim: taskA2 succeeds (2/2 tokens used)
        Optional<Task> claim2 = dispatcherService.claimTask(workerId, List.of(TaskType.STANDARD));
        assertThat(claim2).isPresent();
        assertThat(claim2.get().getId()).isEqualTo(taskA2.getId());

        // 3. Third claim: taskB1 attempts claim against the same sharedKey -> throttled!
        Optional<Task> claim3 = dispatcherService.claimTask(workerId, List.of(TaskType.STANDARD));
        assertThat(claim3).isEmpty();

        Task taskB1Db = taskRepository.findById(taskB1.getId()).orElseThrow();
        assertThat(taskB1Db.getStatus()).isEqualTo(TaskStatus.QUEUED);
        assertThat(taskB1Db.getWorkerId()).isNull();
    }

    @Test
    @DisplayName("Fair FIFO interleaving and starvation prevention when workflows have equal priority")
    void fairInterleavingAndStarvationPreventionWithFifoQueuing() {
        UUID workflowA = createWorkflow("wf-fair-a");
        UUID workflowB = createWorkflow("wf-fair-b");
        UUID workerId = createWorker("fair-worker-4");

        String keyA = "tenant-a-ratelimit-" + System.nanoTime();
        String keyB = "tenant-b-ratelimit-" + System.nanoTime();

        // Enqueue Workflow A tasks with older queued_at
        Task taskA1 = createTask(workflowA, "task-a1", 10, keyA, 1);
        Task taskA2 = createTask(workflowA, "task-a2", 10, keyA, 1);

        // Enqueue Workflow B tasks with slightly newer queued_at
        Task taskB1 = createTask(workflowB, "task-b1", 10, keyB, 1);
        Task taskB2 = createTask(workflowB, "task-b2", 10, keyB, 1);

        // Claim 1: taskA1 is claimed (oldest queued_at, token consumed)
        Optional<Task> claim1 = dispatcherService.claimTask(workerId, List.of(TaskType.STANDARD));
        assertThat(claim1).isPresent();
        assertThat(claim1.get().getId()).isEqualTo(taskA1.getId());

        // Claim 2: taskA2 is picked by FIFO, but throttled by keyA -> delayed by 1s
        Optional<Task> claim2 = dispatcherService.claimTask(workerId, List.of(TaskType.STANDARD));
        assertThat(claim2).isEmpty();

        Task taskA2Db = taskRepository.findById(taskA2.getId()).orElseThrow();
        assertThat(taskA2Db.getStatus()).isEqualTo(TaskStatus.QUEUED);
        assertThat(taskA2Db.getWorkerId()).isNull();

        // Claim 3: taskB1 is now the oldest eligible task with queued_at <= NOW() -> claimed immediately!
        Optional<Task> claim3 = dispatcherService.claimTask(workerId, List.of(TaskType.STANDARD));
        assertThat(claim3).isPresent();
        assertThat(claim3.get().getId()).isEqualTo(taskB1.getId());

        // Claim 4: taskB2 is picked by FIFO, but throttled by keyB -> delayed by 1s
        Optional<Task> claim4 = dispatcherService.claimTask(workerId, List.of(TaskType.STANDARD));
        assertThat(claim4).isEmpty();

        Task taskB2Db = taskRepository.findById(taskB2.getId()).orElseThrow();
        assertThat(taskB2Db.getStatus()).isEqualTo(TaskStatus.QUEUED);
        assertThat(taskB2Db.getWorkerId()).isNull();

        // Claim 5: All remaining tasks are delayed -> returns empty
        Optional<Task> claim5 = dispatcherService.claimTask(workerId, List.of(TaskType.STANDARD));
        assertThat(claim5).isEmpty();
    }

    @Test
    @DisplayName("Concurrent workers fair dispatching across multiple workflows")
    void concurrentWorkersFairDispatchingAcrossWorkflows() throws Exception {
        UUID workflowA = createWorkflow("concurrent-wf-a");
        UUID workflowB = createWorkflow("concurrent-wf-b");
        UUID workflowC = createWorkflow("concurrent-wf-c");

        String keyA = "concurrent-key-a-" + System.nanoTime();
        String keyB = "concurrent-key-b-" + System.nanoTime();

        // Workflow A: 2 tasks (rate limit 2/sec)
        Task a1 = createTask(workflowA, "c-a1", 50, keyA, 2);
        Task a2 = createTask(workflowA, "c-a2", 50, keyA, 2);

        // Workflow B: 2 tasks (rate limit 2/sec)
        Task b1 = createTask(workflowB, "c-b1", 50, keyB, 2);
        Task b2 = createTask(workflowB, "c-b2", 50, keyB, 2);

        // Workflow C: 4 unrestricted tasks
        List<Task> cTasks = new ArrayList<>();
        for (int i = 1; i <= 4; i++) {
            cTasks.add(createTask(workflowC, "c-c" + i, 50, null, null));
        }

        int workerCount = 4;
        List<UUID> workerIds = new ArrayList<>();
        for (int i = 0; i < workerCount; i++) {
            workerIds.add(createWorker("pool-worker-" + i));
        }

        ExecutorService pool = Executors.newFixedThreadPool(workerCount);
        Set<UUID> claimedTaskIds = Collections.newSetFromMap(new ConcurrentHashMap<>());
        Set<UUID> claimedLeaseIds = Collections.newSetFromMap(new ConcurrentHashMap<>());

        List<Callable<Void>> tasks = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            final UUID wId = workerIds.get(i % workerCount);
            tasks.add(() -> {
                Optional<Task> claimed = dispatcherService.claimTask(wId, List.of(TaskType.STANDARD));
                claimed.ifPresent(t -> {
                    claimedTaskIds.add(t.getId());
                    if (t.getLeaseId() != null) {
                        claimedLeaseIds.add(t.getLeaseId());
                    }
                });
                return null;
            });
        }

        List<Future<Void>> futures = pool.invokeAll(tasks);
        for (Future<Void> f : futures) {
            f.get();
        }
        pool.shutdown();

        // All 8 tasks should have been successfully claimed (A=2, B=2, C=4)
        assertThat(claimedTaskIds).contains(a1.getId(), a2.getId(), b1.getId(), b2.getId());
        for (Task ct : cTasks) {
            assertThat(claimedTaskIds).contains(ct.getId());
        }

        // Each claim must have produced a unique lease ID (no race conditions or duplicate leases)
        assertThat(claimedLeaseIds).hasSize(8);
    }
}
