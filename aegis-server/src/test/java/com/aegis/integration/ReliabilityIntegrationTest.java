package com.aegis.integration;

import com.aegis.dto.request.ClaimTaskRequest;
import com.aegis.dto.response.ClaimTaskResponse;
import com.aegis.dto.response.DeadLetterResponse;
import com.aegis.dto.response.TaskResponse;
import com.aegis.engine.MonitorEngine;
import com.aegis.engine.SchedulerEngine;
import com.aegis.model.DeadLetterEntry;
import com.aegis.model.Task;
import com.aegis.model.TaskAttempt;
import com.aegis.model.Workflow;
import com.aegis.model.enums.TaskStatus;
import com.aegis.model.enums.WorkflowStatus;
import com.aegis.repository.DeadLetterRepository;
import com.aegis.repository.TaskAttemptRepository;
import com.aegis.repository.TaskRepository;
import com.aegis.repository.WorkflowRepository;
import com.aegis.service.DispatcherService;
import com.aegis.service.TaskService;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class ReliabilityIntegrationTest extends BaseIntegrationTest {

    @Autowired
    private DispatcherService dispatcherService;

    @Autowired
    private TaskService taskService;

    @Autowired
    private TaskRepository taskRepository;

    @Autowired
    private TaskAttemptRepository attemptRepository;

    @Autowired
    private DeadLetterRepository deadLetterRepository;

    @Autowired
    private WorkflowRepository workflowRepository;

    @Autowired
    private MonitorEngine monitorEngine;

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

    private Task createQueuedTask(UUID workflowId, String name, int maxRetries, int retryCount,
                                 int baseSeconds, int timeoutSeconds, String idempotencyKey, Map<String, Object> payload) {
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
            VALUES (?, ?, ?, 'STANDARD', 'QUEUED', 1, ?, ?, ?, ?, 30, ?, ?::jsonb, NOW(), NOW(), NOW())
            """, taskId, workflowId, name, maxRetries, retryCount, baseSeconds, timeoutSeconds, idempotencyKey, jsonPayload);

        return taskRepository.findById(taskId).orElseThrow();
    }

    @Test
    @DisplayName("Procedure 1: Task fails 2x with exponential backoff and succeeds on 3rd attempt")
    void taskFailsTwiceAndSucceedsOnThirdAttemptWithBackoff() {
        UUID workflowId = createWorkflow("retry-wf");
        UUID workerId = createWorker("retry-worker");
        Task task = createQueuedTask(workflowId, "flaky-service-task", 3, 0, 2, 300, null, Map.of("key", "val"));

        // === Attempt 1 ===
        ClaimTaskResponse claim1 = taskService.claimTask(new ClaimTaskRequest(workerId, List.of("STANDARD"))).orElseThrow();
        assertThat(claim1.id()).isEqualTo(task.getId());
        assertThat(claim1.retryCount()).isEqualTo(0);

        dispatcherService.startTask(claim1.id(), claim1.leaseId());
        Instant beforeFail1 = Instant.now();
        dispatcherService.failTask(claim1.id(), claim1.leaseId(), "Connection reset by peer (attempt 1)");

        // Verify task re-queued with backoff
        Task afterFail1 = taskRepository.findById(task.getId()).orElseThrow();
        assertThat(afterFail1.getStatus()).isEqualTo(TaskStatus.QUEUED);
        assertThat(afterFail1.getRetryCount()).isEqualTo(1);
        assertThat(afterFail1.getWorkerId()).isNull();
        assertThat(afterFail1.getLeaseId()).isNull();
        assertThat(afterFail1.getQueuedAt()).isAfter(beforeFail1.plusSeconds(1)); // at least 2^1 * 2 + jitter

        // Cannot be claimed before backoff expires
        Optional<ClaimTaskResponse> cannotClaimYet = taskService.claimTask(new ClaimTaskRequest(workerId, List.of("STANDARD")));
        assertThat(cannotClaimYet).isEmpty();

        // Fast-forward backoff delay into past
        jdbcTemplate.update("UPDATE tasks SET queued_at = NOW() - INTERVAL '1 second' WHERE id = ?", task.getId());

        // === Attempt 2 ===
        ClaimTaskResponse claim2 = taskService.claimTask(new ClaimTaskRequest(workerId, List.of("STANDARD"))).orElseThrow();
        assertThat(claim2.id()).isEqualTo(task.getId());
        assertThat(claim2.retryCount()).isEqualTo(1);

        dispatcherService.startTask(claim2.id(), claim2.leaseId());
        Instant beforeFail2 = Instant.now();
        dispatcherService.failTask(claim2.id(), claim2.leaseId(), "Connection reset by peer (attempt 2)");

        // Verify task re-queued with increased backoff
        Task afterFail2 = taskRepository.findById(task.getId()).orElseThrow();
        assertThat(afterFail2.getStatus()).isEqualTo(TaskStatus.QUEUED);
        assertThat(afterFail2.getRetryCount()).isEqualTo(2);
        assertThat(afterFail2.getQueuedAt()).isAfter(beforeFail2.plusSeconds(3)); // at least 2^2 * 2 + jitter

        // Fast-forward backoff delay into past
        jdbcTemplate.update("UPDATE tasks SET queued_at = NOW() - INTERVAL '1 second' WHERE id = ?", task.getId());

        // === Attempt 3 (Success) ===
        ClaimTaskResponse claim3 = taskService.claimTask(new ClaimTaskRequest(workerId, List.of("STANDARD"))).orElseThrow();
        assertThat(claim3.id()).isEqualTo(task.getId());
        assertThat(claim3.retryCount()).isEqualTo(2);

        dispatcherService.startTask(claim3.id(), claim3.leaseId());
        Map<String, Object> successResult = Map.of("processed", true, "attempt", 3);
        dispatcherService.completeTask(claim3.id(), claim3.leaseId(), successResult);

        // Verify terminal success
        Task completed = taskRepository.findById(task.getId()).orElseThrow();
        assertThat(completed.getStatus()).isEqualTo(TaskStatus.SUCCEEDED);
        assertThat(completed.getResult()).isEqualTo(successResult);
        assertThat(completed.getCompletedAt()).isNotNull();

        // Verify attempt audit history
        List<TaskAttempt> attempts = attemptRepository.findByTaskIdOrderByAttemptNumber(task.getId());
        assertThat(attempts).hasSize(3);
        assertThat(attempts.get(0).getStatus()).isEqualTo("FAILED");
        assertThat(attempts.get(0).getAttemptNumber()).isEqualTo(1);
        assertThat(attempts.get(1).getStatus()).isEqualTo("FAILED");
        assertThat(attempts.get(1).getAttemptNumber()).isEqualTo(2);
        assertThat(attempts.get(2).getStatus()).isEqualTo("SUCCEEDED");
        assertThat(attempts.get(2).getAttemptNumber()).isEqualTo(3);
    }

    @Test
    @DisplayName("Procedure 2: Task fails 3x with max_retries=3 -> transitions to DEAD_LETTERED and DLQ entry created")
    void taskFailsMaxRetriesTransitionsToDeadLetteredAndCreatesDlqEntry() {
        UUID workflowId = createWorkflow("dlq-exhaust-wf");
        UUID workerId = createWorker("dlq-exhaust-worker");
        Map<String, Object> originalPayload = Map.of("orderId", "ord-112233", "amount", 99.50);
        // maxRetries = 2, starting with retryCount = 0 -> 3 total attempts
        Task task = createQueuedTask(workflowId, "exhausting-task", 2, 0, 1, 300, null, originalPayload);

        // Attempt 1: fail
        ClaimTaskResponse c1 = taskService.claimTask(new ClaimTaskRequest(workerId, List.of("STANDARD"))).orElseThrow();
        dispatcherService.startTask(c1.id(), c1.leaseId());
        dispatcherService.failTask(c1.id(), c1.leaseId(), "Error 1");
        jdbcTemplate.update("UPDATE tasks SET queued_at = NOW() - INTERVAL '1 second' WHERE id = ?", task.getId());

        // Attempt 2: fail
        ClaimTaskResponse c2 = taskService.claimTask(new ClaimTaskRequest(workerId, List.of("STANDARD"))).orElseThrow();
        dispatcherService.startTask(c2.id(), c2.leaseId());
        dispatcherService.failTask(c2.id(), c2.leaseId(), "Error 2");
        jdbcTemplate.update("UPDATE tasks SET queued_at = NOW() - INTERVAL '1 second' WHERE id = ?", task.getId());

        // Attempt 3: final failure (retryCount reaches maxRetries)
        ClaimTaskResponse c3 = taskService.claimTask(new ClaimTaskRequest(workerId, List.of("STANDARD"))).orElseThrow();
        dispatcherService.startTask(c3.id(), c3.leaseId());
        dispatcherService.failTask(c3.id(), c3.leaseId(), "Fatal unrecoverable crash");

        // Verify task state is DEAD_LETTERED
        Task deadLetteredTask = taskRepository.findById(task.getId()).orElseThrow();
        assertThat(deadLetteredTask.getStatus()).isEqualTo(TaskStatus.DEAD_LETTERED);
        assertThat(deadLetteredTask.getRetryCount()).isEqualTo(3);
        assertThat(deadLetteredTask.getCompletedAt()).isNotNull();

        // Verify Dead Letter Queue entry in database
        List<DeadLetterEntry> dlqEntries = jdbcTemplate.query(
                "SELECT * FROM dead_letter_queue WHERE task_id = ?",
                (rs, rowNum) -> DeadLetterEntry.builder()
                        .id(rs.getObject("id", UUID.class))
                        .taskId(rs.getObject("task_id", UUID.class))
                        .workflowId(rs.getObject("workflow_id", UUID.class))
                        .taskName(rs.getString("task_name"))
                        .reason(rs.getString("reason"))
                        .lastError(rs.getString("last_error"))
                        .totalAttempts(rs.getInt("total_attempts"))
                        .deadLetteredAt(rs.getTimestamp("dead_lettered_at").toInstant())
                        .build(),
                task.getId()
        );
        assertThat(dlqEntries).hasSize(1);
        DeadLetterEntry entry = dlqEntries.get(0);
        assertThat(entry.getTaskId()).isEqualTo(task.getId());
        assertThat(entry.getWorkflowId()).isEqualTo(workflowId);
        assertThat(entry.getTaskName()).isEqualTo("exhausting-task");
        assertThat(entry.getReason()).isEqualTo("retry exhaustion: 3/3");
        assertThat(entry.getLastError()).isEqualTo("Fatal unrecoverable crash");
        assertThat(entry.getTotalAttempts()).isEqualTo(3);

        // Verify workflow state aggregation updates workflow status to FAILED
        schedulerEngine.evaluateWorkflowCompletion(workflowId);
        Workflow wf = workflowRepository.findById(workflowId).orElseThrow();
        assertThat(wf.getStatus()).isEqualTo(WorkflowStatus.FAILED);
        assertThat(wf.getCompletedAt()).isNotNull();
    }

    @Test
    @DisplayName("Procedure 3: Task times out -> transitions to TIMED_OUT, audited, and successfully retried")
    void taskTimesOutAndRecoversThroughRetry() {
        UUID workflowId = createWorkflow("timeout-recovery-wf");
        UUID workerId = createWorker("timeout-recovery-worker");
        Task task = createQueuedTask(workflowId, "long-running-task", 2, 0, 2, 5, null, Map.of("work", "heavy"));

        // 1. Worker claims and starts task (attempt 1)
        ClaimTaskResponse claim1 = taskService.claimTask(new ClaimTaskRequest(workerId, List.of("STANDARD"))).orElseThrow();
        dispatcherService.startTask(claim1.id(), claim1.leaseId());

        // 2. Simulate task running past timeout_seconds (5s)
        jdbcTemplate.update("UPDATE tasks SET started_at = NOW() - INTERVAL '10 seconds' WHERE id = ?", task.getId());

        // 3. Monitor engine tick detects execution timeout
        List<Task> timedOut = monitorEngine.timeoutRunningTasks();
        assertThat(timedOut).extracting(Task::getId).contains(task.getId());

        Task timedOutTask = taskRepository.findById(task.getId()).orElseThrow();
        assertThat(timedOutTask.getStatus()).isEqualTo(TaskStatus.TIMED_OUT);

        // 4. Process timed-out tasks for retry
        List<Task> requeued = monitorEngine.processTimedOutTasks();
        assertThat(requeued).extracting(Task::getId).contains(task.getId());

        Task requeuedTask = taskRepository.findById(task.getId()).orElseThrow();
        assertThat(requeuedTask.getStatus()).isEqualTo(TaskStatus.QUEUED);
        assertThat(requeuedTask.getRetryCount()).isEqualTo(1);
        assertThat(requeuedTask.getWorkerId()).isNull();
        assertThat(requeuedTask.getLeaseId()).isNull();

        // 5. Verify attempt 1 was audited as TIMED_OUT
        List<TaskAttempt> attempts = attemptRepository.findByTaskIdOrderByAttemptNumber(task.getId());
        assertThat(attempts).hasSize(1);
        assertThat(attempts.get(0).getStatus()).isEqualTo("TIMED_OUT");
        assertThat(attempts.get(0).getErrorMessage()).containsIgnoringCase("timed out");

        // 6. Fast-forward backoff into past and retry (attempt 2)
        jdbcTemplate.update("UPDATE tasks SET queued_at = NOW() - INTERVAL '1 second' WHERE id = ?", task.getId());

        ClaimTaskResponse claim2 = taskService.claimTask(new ClaimTaskRequest(workerId, List.of("STANDARD"))).orElseThrow();
        assertThat(claim2.id()).isEqualTo(task.getId());
        assertThat(claim2.retryCount()).isEqualTo(1);

        dispatcherService.startTask(claim2.id(), claim2.leaseId());
        Map<String, Object> timeoutResult = Map.of("status", "RECOVERED_AFTER_TIMEOUT");
        dispatcherService.completeTask(claim2.id(), claim2.leaseId(), timeoutResult);

        // Verify task succeeded
        Task completed = taskRepository.findById(task.getId()).orElseThrow();
        assertThat(completed.getStatus()).isEqualTo(TaskStatus.SUCCEEDED);
        assertThat(completed.getResult()).isEqualTo(timeoutResult);

        // Verify attempt history: 2 attempts (TIMED_OUT, SUCCEEDED)
        List<TaskAttempt> finalAttempts = attemptRepository.findByTaskIdOrderByAttemptNumber(task.getId());
        assertThat(finalAttempts).hasSize(2);
        assertThat(finalAttempts.get(0).getStatus()).isEqualTo("TIMED_OUT");
        assertThat(finalAttempts.get(1).getStatus()).isEqualTo("SUCCEEDED");
    }

    @Test
    @DisplayName("Procedure 4: Dead-lettered task retried via REST API (/api/v1/dlq and /api/v1/dead-letter) executes and succeeds")
    void deadLetterRetriedViaApiSucceedsAndCompletesWorkflow() {
        UUID workflowId = createWorkflow("dlq-api-retry-wf");
        UUID workerId = createWorker("dlq-api-retry-worker");
        // max_retries = 0 -> exhausts retries on first failure
        Task task = createQueuedTask(workflowId, "critical-step", 0, 0, 1, 300, null, Map.of("step", 1));

        // 1. Worker claims and fails task, exhausting retries immediately (max_retries = 1)
        ClaimTaskResponse claim = taskService.claimTask(new ClaimTaskRequest(workerId, List.of("STANDARD"))).orElseThrow();
        dispatcherService.startTask(claim.id(), claim.leaseId());
        dispatcherService.failTask(claim.id(), claim.leaseId(), "Third-party gateway 502 bad gateway");

        // Task is DEAD_LETTERED, workflow is FAILED
        schedulerEngine.evaluateWorkflowCompletion(workflowId);
        Workflow wfBefore = workflowRepository.findById(workflowId).orElseThrow();
        assertThat(wfBefore.getStatus()).isEqualTo(WorkflowStatus.FAILED);

        // 2. Query DLQ entry ID
        UUID dlqId = jdbcTemplate.queryForObject(
                "SELECT id FROM dead_letter_queue WHERE task_id = ?", UUID.class, task.getId());
        assertThat(dlqId).isNotNull();

        // 3. Verify GET /api/v1/dlq/{id}
        ResponseEntity<DeadLetterResponse> getResp = restTemplate.getForEntity(
                baseUrl("/api/v1/dlq/" + dlqId), DeadLetterResponse.class);
        assertThat(getResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(getResp.getBody()).isNotNull();
        assertThat(getResp.getBody().taskId()).isEqualTo(task.getId());

        // 4. Operator retries DLQ task via POST /api/v1/dlq/{id}/retry
        ResponseEntity<TaskResponse> retryResp = restTemplate.postForEntity(
                baseUrl("/api/v1/dlq/" + dlqId + "/retry"), null, TaskResponse.class);
        assertThat(retryResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(retryResp.getBody()).isNotNull();
        assertThat(retryResp.getBody().status()).isEqualTo("QUEUED");
        assertThat(retryResp.getBody().retryCount()).isEqualTo(0);

        // Verify DLQ entry removed from database
        Integer dlqCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM dead_letter_queue WHERE id = ?", Integer.class, dlqId);
        assertThat(dlqCount).isEqualTo(0);

        // Verify parent workflow transitioned back to RUNNING
        Workflow wfAfterRetry = workflowRepository.findById(workflowId).orElseThrow();
        assertThat(wfAfterRetry.getStatus()).isEqualTo(WorkflowStatus.RUNNING);

        // 5. Worker claims the retried task and executes it successfully
        ClaimTaskResponse retriedClaim = taskService.claimTask(new ClaimTaskRequest(workerId, List.of("STANDARD"))).orElseThrow();
        assertThat(retriedClaim.id()).isEqualTo(task.getId());
        assertThat(retriedClaim.status()).isEqualTo("LEASED");

        dispatcherService.startTask(retriedClaim.id(), retriedClaim.leaseId());
        Map<String, Object> resolvedResult = Map.of("resolution", "GATEWAY_RESOLVED", "processed", true);
        dispatcherService.completeTask(retriedClaim.id(), retriedClaim.leaseId(), resolvedResult);

        // Verify task SUCCEEDED
        Task taskCompleted = taskRepository.findById(task.getId()).orElseThrow();
        assertThat(taskCompleted.getStatus()).isEqualTo(TaskStatus.SUCCEEDED);
        assertThat(taskCompleted.getResult()).isEqualTo(resolvedResult);

        // 6. Scheduler evaluates workflow completion -> transitions to COMPLETED
        schedulerEngine.evaluateWorkflowCompletion(workflowId);
        Workflow wfCompleted = workflowRepository.findById(workflowId).orElseThrow();
        assertThat(wfCompleted.getStatus()).isEqualTo(WorkflowStatus.COMPLETED);
        assertThat(wfCompleted.getCompletedAt()).isNotNull();
    }

    @Test
    @DisplayName("Comprehensive reliability matrix: Failures, Timeouts, DLQ resolution, and Idempotency deduplication in DAG")
    void comprehensiveReliabilityMatrixWithIdempotencyAndDag() {
        UUID workflowId = createWorkflow("matrix-reliability-wf");
        UUID workerId = createWorker("matrix-worker");
        String idempotencyKey = "matrix-billing-run-2026";

        // Task A: Idempotent root task (fails once, succeeds on retry #2)
        Task taskA = createQueuedTask(workflowId, "task-A-billing", 3, 0, 1, 300, idempotencyKey, Map.of("account", "acc-001"));

        // Task B: Depends on Task A (times out, recovers on retry)
        UUID taskBId = UUID.randomUUID();
        jdbcTemplate.update("""
            INSERT INTO tasks (id, workflow_id, name, type, status, priority, max_retries, retry_count,
                               retry_backoff_base_seconds, timeout_seconds, heartbeat_timeout_seconds,
                               created_at, updated_at)
            VALUES (?, ?, 'task-B-shipping', 'STANDARD', 'PENDING', 1, 2, 0, 1, 5, 30, NOW(), NOW())
            """, taskBId, workflowId);

        // Task C: Depends on Task B (max_retries = 0 -> fails immediately to DLQ -> API retry -> succeeds)
        UUID taskCId = UUID.randomUUID();
        jdbcTemplate.update("""
            INSERT INTO tasks (id, workflow_id, name, type, status, priority, max_retries, retry_count,
                               retry_backoff_base_seconds, timeout_seconds, heartbeat_timeout_seconds,
                               created_at, updated_at)
            VALUES (?, ?, 'task-C-notifications', 'STANDARD', 'PENDING', 1, 0, 0, 1, 300, 30, NOW(), NOW())
            """, taskCId, workflowId);

        // Register dependencies: B depends on A, C depends on B
        jdbcTemplate.update("INSERT INTO task_dependencies (task_id, depends_on_task_id) VALUES (?, ?)", taskBId, taskA.getId());
        jdbcTemplate.update("INSERT INTO task_dependencies (task_id, depends_on_task_id) VALUES (?, ?)", taskCId, taskBId);

        // --- Step 1: Task A execution (fail once, succeeds on retry) ---
        ClaimTaskResponse claimA1 = taskService.claimTask(new ClaimTaskRequest(workerId, List.of("STANDARD"))).orElseThrow();
        dispatcherService.startTask(claimA1.id(), claimA1.leaseId());
        dispatcherService.failTask(claimA1.id(), claimA1.leaseId(), "Database connection glitch");

        // Advance backoff
        jdbcTemplate.update("UPDATE tasks SET queued_at = NOW() - INTERVAL '1 second' WHERE id = ?", taskA.getId());

        ClaimTaskResponse claimA2 = taskService.claimTask(new ClaimTaskRequest(workerId, List.of("STANDARD"))).orElseThrow();
        dispatcherService.startTask(claimA2.id(), claimA2.leaseId());
        Map<String, Object> resultA = Map.of("invoiceId", "INV-9901", "status", "PAID");
        dispatcherService.completeTask(claimA2.id(), claimA2.leaseId(), resultA);

        assertThat(taskRepository.findById(taskA.getId()).orElseThrow().getStatus()).isEqualTo(TaskStatus.SUCCEEDED);

        // --- Step 2: Task B unblocked & times out, then recovers ---
        schedulerEngine.scheduleReadyTasks(workflowId);
        assertThat(taskRepository.findById(taskBId).orElseThrow().getStatus()).isEqualTo(TaskStatus.QUEUED);

        ClaimTaskResponse claimB1 = taskService.claimTask(new ClaimTaskRequest(workerId, List.of("STANDARD"))).orElseThrow();
        dispatcherService.startTask(claimB1.id(), claimB1.leaseId());

        // Simulate timeout on B
        jdbcTemplate.update("UPDATE tasks SET started_at = NOW() - INTERVAL '10 seconds' WHERE id = ?", taskBId);
        monitorEngine.timeoutRunningTasks();
        monitorEngine.processTimedOutTasks();

        // Advance backoff and retry B
        jdbcTemplate.update("UPDATE tasks SET queued_at = NOW() - INTERVAL '1 second' WHERE id = ?", taskBId);
        ClaimTaskResponse claimB2 = taskService.claimTask(new ClaimTaskRequest(workerId, List.of("STANDARD"))).orElseThrow();
        dispatcherService.startTask(claimB2.id(), claimB2.leaseId());
        Map<String, Object> resultB = Map.of("trackingNumber", "TRK-7788");
        dispatcherService.completeTask(claimB2.id(), claimB2.leaseId(), resultB);

        assertThat(taskRepository.findById(taskBId).orElseThrow().getStatus()).isEqualTo(TaskStatus.SUCCEEDED);

        // --- Step 3: Task C unblocked, fails to DLQ, resolved via API, and succeeds ---
        schedulerEngine.scheduleReadyTasks(workflowId);
        assertThat(taskRepository.findById(taskCId).orElseThrow().getStatus()).isEqualTo(TaskStatus.QUEUED);

        ClaimTaskResponse claimC1 = taskService.claimTask(new ClaimTaskRequest(workerId, List.of("STANDARD"))).orElseThrow();
        assertThat(claimC1.id()).isEqualTo(taskCId);
        dispatcherService.startTask(claimC1.id(), claimC1.leaseId());
        dispatcherService.failTask(claimC1.id(), claimC1.leaseId(), "SMTP unreachable");

        assertThat(taskRepository.findById(taskCId).orElseThrow().getStatus()).isEqualTo(TaskStatus.DEAD_LETTERED);
        schedulerEngine.evaluateWorkflowCompletion(workflowId);
        assertThat(workflowRepository.findById(workflowId).orElseThrow().getStatus()).isEqualTo(WorkflowStatus.FAILED);

        UUID dlqC = jdbcTemplate.queryForObject("SELECT id FROM dead_letter_queue WHERE task_id = ?", UUID.class, taskCId);
        restTemplate.postForEntity(baseUrl("/api/v1/dlq/" + dlqC + "/retry"), null, TaskResponse.class);

        ClaimTaskResponse claimC2 = taskService.claimTask(new ClaimTaskRequest(workerId, List.of("STANDARD"))).orElseThrow();
        assertThat(claimC2.id()).isEqualTo(taskCId);
        dispatcherService.startTask(claimC2.id(), claimC2.leaseId());
        dispatcherService.completeTask(claimC2.id(), claimC2.leaseId(), Map.of("emailSent", true));

        // Workflow 1 completes
        schedulerEngine.evaluateWorkflowCompletion(workflowId);
        assertThat(workflowRepository.findById(workflowId).orElseThrow().getStatus()).isEqualTo(WorkflowStatus.COMPLETED);

        // --- Step 4: Subsequent workflow with duplicate Task A skips execution ---
        UUID workflow2 = createWorkflow("matrix-second-run-wf");
        Task duplicateTaskA = createQueuedTask(workflow2, "duplicate-billing-task", 3, 0, 1, 300, idempotencyKey, Map.of("account", "acc-001"));

        ClaimTaskResponse claimDup = taskService.claimTask(new ClaimTaskRequest(workerId, List.of("STANDARD"))).orElseThrow();
        assertThat(claimDup.id()).isEqualTo(duplicateTaskA.getId());
        assertThat(claimDup.status()).isEqualTo("SUCCEEDED");
        assertThat(claimDup.result()).isEqualTo(resultA);

        // Zero execution attempts recorded for duplicate task
        assertThat(attemptRepository.findByTaskIdOrderByAttemptNumber(duplicateTaskA.getId())).isEmpty();

        // Workflow 2 completes immediately
        schedulerEngine.evaluateWorkflowCompletion(workflow2);
        assertThat(workflowRepository.findById(workflow2).orElseThrow().getStatus()).isEqualTo(WorkflowStatus.COMPLETED);
    }
}
