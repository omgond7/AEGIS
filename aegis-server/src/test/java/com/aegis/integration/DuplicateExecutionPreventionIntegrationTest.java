package com.aegis.integration;

import com.aegis.dto.request.ClaimTaskRequest;
import com.aegis.dto.response.ClaimTaskResponse;
import com.aegis.engine.DependencyResolver;
import com.aegis.engine.SchedulerEngine;
import com.aegis.model.Task;
import com.aegis.model.TaskAttempt;
import com.aegis.model.Workflow;
import com.aegis.model.enums.TaskStatus;
import com.aegis.model.enums.TaskType;
import com.aegis.model.enums.WorkflowStatus;
import com.aegis.repository.TaskAttemptRepository;
import com.aegis.repository.TaskRepository;
import com.aegis.repository.WorkflowRepository;
import com.aegis.service.DispatcherService;
import com.aegis.service.IdempotencyService;
import com.aegis.service.TaskService;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class DuplicateExecutionPreventionIntegrationTest extends BaseIntegrationTest {

    @Autowired
    private DispatcherService dispatcherService;

    @Autowired
    private TaskService taskService;

    @Autowired
    private TaskRepository taskRepository;

    @Autowired
    private TaskAttemptRepository attemptRepository;

    @Autowired
    private WorkflowRepository workflowRepository;

    @Autowired
    private IdempotencyService idempotencyService;

    @Autowired
    private DependencyResolver dependencyResolver;

    @Autowired
    private SchedulerEngine schedulerEngine;

    private UUID createWorkflow(String name) {
        UUID id = UUID.randomUUID();
        jdbcTemplate.update("""
            INSERT INTO workflows (id, name, status, priority, created_at, updated_at)
            VALUES (?, ?, 'RUNNING', 1, NOW(), NOW())
            """, id, name);
        return id;
    }

    private UUID createWorker(String name) {
        UUID id = UUID.randomUUID();
        jdbcTemplate.update("""
            INSERT INTO workers (id, name, status, capabilities, max_concurrency, current_tasks,
                                 last_heartbeat_at, registered_at)
            VALUES (?, ?, 'ACTIVE', '[]'::jsonb, 10, 0, NOW(), NOW())
            """, id, name);
        return id;
    }

    private Task createQueuedTask(UUID workflowId, String name, String idempotencyKey, Map<String, Object> payload) {
        UUID taskId = UUID.randomUUID();
        String jsonPayload;
        try {
            jsonPayload = objectMapper.writeValueAsString(payload != null ? payload : Map.of());
        } catch (Exception e) {
            throw new RuntimeException(e);
        }

        jdbcTemplate.update("""
            INSERT INTO tasks (id, workflow_id, name, type, status, priority, max_retries, retry_count,
                               retry_backoff_base_seconds, timeout_seconds, heartbeat_timeout_seconds,
                               idempotency_key, payload, created_at, updated_at, queued_at)
            VALUES (?, ?, ?, 'STANDARD', 'QUEUED', 1, 3, 0, 2, 300, 30, ?, ?::jsonb, NOW(), NOW(), NOW())
            """, taskId, workflowId, name, idempotencyKey, jsonPayload);

        return taskRepository.findById(taskId).orElseThrow();
    }

    @Test
    @DisplayName("AC1 & AC2: Task with existing idempotency key skips execution and returns previous result on claim")
    void duplicateTaskClaimSkipsExecutionAndReturnsCachedResult() {
        UUID workflowId = createWorkflow("claim-dedup-wf");
        UUID workerId = createWorker("claim-dedup-worker");
        String idempotencyKey = "order-checkout-key-12345";

        Map<String, Object> originalResult = Map.of(
                "orderId", "ord-9876",
                "paymentStatus", "SUCCESS",
                "totalCharged", 49.99
        );

        // 1. Initial task execution
        Task originalTask = createQueuedTask(workflowId, "checkout-step-1", idempotencyKey, Map.of("cartId", "cart-1"));
        ClaimTaskResponse initialClaim = taskService.claimTask(new ClaimTaskRequest(workerId, List.of("STANDARD"))).orElseThrow();
        assertThat(initialClaim.id()).isEqualTo(originalTask.getId());
        assertThat(initialClaim.status()).isEqualTo("LEASED");
        assertThat(initialClaim.result()).isEmpty();

        dispatcherService.startTask(initialClaim.id(), initialClaim.leaseId());
        dispatcherService.completeTask(initialClaim.id(), initialClaim.leaseId(), originalResult);

        Task originalCompleted = taskRepository.findById(originalTask.getId()).orElseThrow();
        assertThat(originalCompleted.getStatus()).isEqualTo(TaskStatus.SUCCEEDED);
        assertThat(originalCompleted.getResult()).isEqualTo(originalResult);

        // 2. Duplicate task with the exact same idempotency key
        Task duplicateTask = createQueuedTask(workflowId, "checkout-step-duplicate", idempotencyKey, Map.of("cartId", "cart-1"));
        assertThat(duplicateTask.getStatus()).isEqualTo(TaskStatus.QUEUED);

        // 3. Worker claims the duplicate task
        ClaimTaskResponse duplicateClaim = taskService.claimTask(new ClaimTaskRequest(workerId, List.of("STANDARD"))).orElseThrow();

        // AC1: Skips execution (status is SUCCEEDED immediately, no running attempt)
        assertThat(duplicateClaim.id()).isEqualTo(duplicateTask.getId());
        assertThat(duplicateClaim.status()).isEqualTo("SUCCEEDED");

        // AC2: Result from previous execution is returned in ClaimTaskResponse
        assertThat(duplicateClaim.result()).isEqualTo(originalResult);

        // Verify task state in database
        Task duplicateInDb = taskRepository.findById(duplicateTask.getId()).orElseThrow();
        assertThat(duplicateInDb.getStatus()).isEqualTo(TaskStatus.SUCCEEDED);
        assertThat(duplicateInDb.getResult()).isEqualTo(originalResult);
        assertThat(duplicateInDb.getCompletedAt()).isNotNull();

        // Verify execution was skipped: 0 attempts recorded for duplicate task
        List<TaskAttempt> duplicateAttempts = attemptRepository.findByTaskIdOrderByAttemptNumber(duplicateTask.getId());
        assertThat(duplicateAttempts).isEmpty();

        // Original task had 1 attempt
        List<TaskAttempt> originalAttempts = attemptRepository.findByTaskIdOrderByAttemptNumber(originalTask.getId());
        assertThat(originalAttempts).hasSize(1);
    }

    @Test
    @DisplayName("startTask intercepts tasks with existing valid idempotency key, completing immediately without running")
    void startTaskInterceptsValidIdempotencyKey() {
        UUID workflowId = createWorkflow("start-dedup-wf");
        String idempotencyKey = "report-gen-key-456";

        Map<String, Object> cachedResult = Map.of(
                "reportUrl", "https://storage.example.com/reports/456.pdf",
                "pageCount", 12
        );

        // Pre-populate an idempotency key result
        idempotencyService.saveKey(idempotencyKey, UUID.randomUUID(), cachedResult, Duration.ofDays(1));

        // Create a task in LEASED state directly
        UUID taskId = UUID.randomUUID();
        UUID leaseId = UUID.randomUUID();
        jdbcTemplate.update("""
            INSERT INTO tasks (id, workflow_id, name, type, status, priority, max_retries, retry_count,
                               retry_backoff_base_seconds, timeout_seconds, heartbeat_timeout_seconds,
                               lease_id, lease_expires_at, idempotency_key, created_at, updated_at)
            VALUES (?, ?, 'report-task', 'STANDARD', 'LEASED', 1, 3, 0, 2, 300, 30, ?, NOW() + INTERVAL '5 minutes', ?, NOW(), NOW())
            """, taskId, workflowId, leaseId, idempotencyKey);

        // Call startTask
        dispatcherService.startTask(taskId, leaseId);

        // Verify task is SUCCEEDED with cached result
        Task task = taskRepository.findById(taskId).orElseThrow();
        assertThat(task.getStatus()).isEqualTo(TaskStatus.SUCCEEDED);
        assertThat(task.getResult()).isEqualTo(cachedResult);
        assertThat(task.getCompletedAt()).isNotNull();

        // Verify no attempt was recorded in attempts table
        List<TaskAttempt> attempts = attemptRepository.findByTaskIdOrderByAttemptNumber(taskId);
        assertThat(attempts).isEmpty();

        // Calling startTask again should gracefully no-op without error
        dispatcherService.startTask(taskId, leaseId);
        assertThat(taskRepository.findById(taskId).orElseThrow().getStatus()).isEqualTo(TaskStatus.SUCCEEDED);
    }

    @Test
    @DisplayName("Workflow DAG with deduplicated task: upstream duplicate task skips execution and downstream task proceeds")
    void dagWorkflowDeduplicationAdvancesDownstreamTask() {
        UUID workerId = createWorker("dag-dedup-worker");
        String upstreamKey = "upstream-shared-computation-789";

        Map<String, Object> computationResult = Map.of("computedValue", 42, "status", "CALCULATED");

        // Seed the idempotency result for upstream computation
        idempotencyService.saveKey(upstreamKey, UUID.randomUUID(), computationResult, Duration.ofDays(1));

        // Create Workflow with Task A (idempotency key) and Task B (depends on Task A)
        UUID workflowId = createWorkflow("dag-dedup-workflow");

        UUID taskAId = UUID.randomUUID();
        UUID taskBId = UUID.randomUUID();

        // Task A: QUEUED with existing idempotency key
        jdbcTemplate.update("""
            INSERT INTO tasks (id, workflow_id, name, type, status, priority, max_retries, retry_count,
                               retry_backoff_base_seconds, timeout_seconds, heartbeat_timeout_seconds,
                               idempotency_key, created_at, updated_at, queued_at)
            VALUES (?, ?, 'task-A', 'STANDARD', 'QUEUED', 1, 3, 0, 2, 300, 30, ?, NOW(), NOW(), NOW())
            """, taskAId, workflowId, upstreamKey);

        // Task B: PENDING (depends on task-A)
        jdbcTemplate.update("""
            INSERT INTO tasks (id, workflow_id, name, type, status, priority, max_retries, retry_count,
                               retry_backoff_base_seconds, timeout_seconds, heartbeat_timeout_seconds,
                               created_at, updated_at)
            VALUES (?, ?, 'task-B', 'STANDARD', 'PENDING', 1, 3, 0, 2, 300, 30, NOW(), NOW())
            """, taskBId, workflowId);

        // Insert dependency: task-B depends on task-A
        jdbcTemplate.update("""
            INSERT INTO task_dependencies (task_id, depends_on_task_id)
            VALUES (?, ?)
            """, taskBId, taskAId);

        // 1. Worker claims task-A -> duplicate execution is prevented, returns cached result
        ClaimTaskResponse claimA = taskService.claimTask(new ClaimTaskRequest(workerId, List.of("STANDARD"))).orElseThrow();
        assertThat(claimA.id()).isEqualTo(taskAId);
        assertThat(claimA.status()).isEqualTo("SUCCEEDED");
        assertThat(claimA.result()).isEqualTo(computationResult);

        // Verify task-A in DB is SUCCEEDED with 0 execution attempts
        Task taskAInDb = taskRepository.findById(taskAId).orElseThrow();
        assertThat(taskAInDb.getStatus()).isEqualTo(TaskStatus.SUCCEEDED);
        assertThat(attemptRepository.findByTaskIdOrderByAttemptNumber(taskAId)).isEmpty();

        // 2. Scheduler/DependencyResolver tick: task-A is SUCCEEDED, so task-B should transition PENDING -> QUEUED
        List<Task> scheduled = schedulerEngine.scheduleReadyTasks(workflowId);
        assertThat(scheduled).hasSize(1);

        Task taskBInDb = taskRepository.findById(taskBId).orElseThrow();
        assertThat(taskBInDb.getStatus()).isEqualTo(TaskStatus.QUEUED);

        // 3. Worker claims task-B and executes it normally
        ClaimTaskResponse claimB = taskService.claimTask(new ClaimTaskRequest(workerId, List.of("STANDARD"))).orElseThrow();
        assertThat(claimB.id()).isEqualTo(taskBId);
        assertThat(claimB.status()).isEqualTo("LEASED");
        assertThat(claimB.result()).isEmpty();

        dispatcherService.startTask(claimB.id(), claimB.leaseId());
        Map<String, Object> finalResult = Map.of("downstreamOutput", "SUCCESS_42");
        dispatcherService.completeTask(claimB.id(), claimB.leaseId(), finalResult);

        Task taskBCompleted = taskRepository.findById(taskBId).orElseThrow();
        assertThat(taskBCompleted.getStatus()).isEqualTo(TaskStatus.SUCCEEDED);
        assertThat(taskBCompleted.getResult()).isEqualTo(finalResult);
        assertThat(attemptRepository.findByTaskIdOrderByAttemptNumber(taskBId)).hasSize(1);

        // 4. Scheduler evaluates workflow completion -> Workflow status becomes COMPLETED
        schedulerEngine.evaluateWorkflowCompletion(workflowId);
        Workflow wf = workflowRepository.findById(workflowId).orElseThrow();
        assertThat(wf.getStatus()).isEqualTo(WorkflowStatus.COMPLETED);
    }

    @Test
    @DisplayName("Expired idempotency key does not skip execution; task executes normally")
    void expiredIdempotencyKeyExecutesNormally() {
        UUID workflowId = createWorkflow("expired-dedup-wf");
        UUID workerId = createWorker("expired-dedup-worker");
        String idempotencyKey = "expired-key-9999";

        // Seed an expired key (expired 1 hour ago)
        jdbcTemplate.update("""
            INSERT INTO idempotency_keys (id, idempotency_key, task_id, response_data, created_at, expires_at)
            VALUES (gen_random_uuid(), ?, gen_random_uuid(), '{"status": "OLD_DATA"}'::jsonb, NOW() - INTERVAL '2 days', NOW() - INTERVAL '1 hour')
            """, idempotencyKey);

        Task task = createQueuedTask(workflowId, "re-executed-task", idempotencyKey, Map.of());

        // Worker claims the task
        ClaimTaskResponse claim = taskService.claimTask(new ClaimTaskRequest(workerId, List.of("STANDARD"))).orElseThrow();
        assertThat(claim.id()).isEqualTo(task.getId());
        assertThat(claim.status()).isEqualTo("LEASED"); // Not SUCCEEDED!
        assertThat(claim.result()).isEmpty();

        // Worker executes task
        dispatcherService.startTask(claim.id(), claim.leaseId());
        Map<String, Object> freshResult = Map.of("status", "FRESH_DATA");
        dispatcherService.completeTask(claim.id(), claim.leaseId(), freshResult);

        Task completed = taskRepository.findById(task.getId()).orElseThrow();
        assertThat(completed.getStatus()).isEqualTo(TaskStatus.SUCCEEDED);
        assertThat(completed.getResult()).isEqualTo(freshResult);
        assertThat(attemptRepository.findByTaskIdOrderByAttemptNumber(task.getId())).hasSize(1);
    }
}
