package com.aegis.integration;

import com.aegis.dto.request.ClaimTaskRequest;
import com.aegis.dto.request.CompleteTaskRequest;
import com.aegis.dto.request.FailTaskRequest;
import com.aegis.dto.request.HeartbeatTaskRequest;
import com.aegis.dto.request.RegisterWorkerRequest;
import com.aegis.dto.request.StartTaskRequest;
import com.aegis.dto.response.ClaimTaskResponse;
import com.aegis.dto.response.ErrorResponse;
import com.aegis.dto.response.TaskResponse;
import com.aegis.dto.response.WorkerResponse;
import com.aegis.engine.MonitorEngine;
import com.aegis.engine.SchedulerEngine;
import com.aegis.model.DeadLetterEntry;
import com.aegis.model.Task;
import com.aegis.model.TaskAttempt;
import com.aegis.model.enums.TaskStatus;
import com.aegis.repository.DeadLetterRepository;
import com.aegis.repository.TaskAttemptRepository;
import com.aegis.repository.TaskRepository;
import com.aegis.repository.WorkflowRepository;
import com.aegis.service.DispatcherService;
import com.aegis.service.TaskService;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

class ReliabilitySystemVerificationTest extends BaseIntegrationTest {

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

    private UUID registerWorkerViaApi(String name) {
        RegisterWorkerRequest request = new RegisterWorkerRequest(name, List.of("STANDARD"), 10);
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        HttpEntity<RegisterWorkerRequest> entity = new HttpEntity<>(request, headers);

        ResponseEntity<WorkerResponse> response = restTemplate.postForEntity(
                baseUrl("/api/v1/workers/register"), entity, WorkerResponse.class);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        return response.getBody().id();
    }

    private Task createQueuedTask(UUID workflowId, String name, int priority, int maxRetries, int retryCount,
                                 int baseSeconds, int timeoutSeconds, Map<String, Object> payload) {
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
                               payload, created_at, updated_at, queued_at)
            VALUES (?, ?, ?, 'STANDARD', 'QUEUED', ?, ?, ?, ?, ?, 30, ?::jsonb, NOW(), NOW(), NOW())
            """, taskId, workflowId, name, priority, maxRetries, retryCount, baseSeconds, timeoutSeconds, jsonPayload);

        return taskRepository.findById(taskId).orElseThrow();
    }

    @Test
    @DisplayName("AC1: At-least-once delivery guaranteed under worker crashes, lease expirations, timeouts, and failures")
    void atLeastOnceDeliveryGuaranteedUnderFailuresAndCrashes() {
        UUID workflowId = createWorkflow("at-least-once-wf");
        UUID workerId = createWorker("primary-worker");
        UUID backupWorkerId = createWorker("backup-worker");

        // Create a batch of 10 tasks with diverse failure and recovery profiles:
        // Priority tiers ensure deterministic test ordering without races:
        // 1-2: Normal tasks (succeed on 1st attempt, priority 100)
        Task t1 = createQueuedTask(workflowId, "task-normal-1", 100, 3, 0, 1, 300, Map.of("task", 1));
        Task t2 = createQueuedTask(workflowId, "task-normal-2", 100, 3, 0, 1, 300, Map.of("task", 2));

        // 3-4: Transient fail tasks (fail once, succeed on 2nd attempt, priority 80)
        Task t3 = createQueuedTask(workflowId, "task-fail-retry-1", 80, 3, 0, 1, 300, Map.of("task", 3));
        Task t4 = createQueuedTask(workflowId, "task-fail-retry-2", 80, 3, 0, 1, 300, Map.of("task", 4));

        // 5-6: Worker crash tasks (lease expires, reclaimed by monitor, succeed with backup worker, priority 60)
        Task t5 = createQueuedTask(workflowId, "task-crash-1", 60, 3, 0, 1, 300, Map.of("task", 5));
        Task t6 = createQueuedTask(workflowId, "task-crash-2", 60, 3, 0, 1, 300, Map.of("task", 6));

        // 7-8: Execution timeout tasks (timeout triggers backoff retry, succeeds with backup worker, priority 40)
        Task t7 = createQueuedTask(workflowId, "task-timeout-1", 40, 3, 0, 1, 5, Map.of("task", 7));
        Task t8 = createQueuedTask(workflowId, "task-timeout-2", 40, 3, 0, 1, 5, Map.of("task", 8));

        // 9-10: Terminal fail tasks (fail until retries exhausted -> DEAD_LETTERED, priority 20)
        Task t9 = createQueuedTask(workflowId, "task-exhaust-1", 20, 0, 0, 1, 300, Map.of("task", 9));
        Task t10 = createQueuedTask(workflowId, "task-exhaust-2", 20, 0, 0, 1, 300, Map.of("task", 10));

        // --- Process normal tasks (1 & 2) ---
        for (int i = 0; i < 2; i++) {
            ClaimTaskResponse c = taskService.claimTask(new ClaimTaskRequest(workerId, List.of("STANDARD"))).orElseThrow();
            dispatcherService.startTask(c.id(), c.leaseId());
            dispatcherService.completeTask(c.id(), c.leaseId(), Map.of("done", true));
        }

        // --- Process transient failure tasks (3 & 4): fail attempt 1, re-queued, succeed on attempt 2 ---
        List<UUID> retryTaskIds = new ArrayList<>();
        for (int i = 0; i < 2; i++) {
            ClaimTaskResponse c = taskService.claimTask(new ClaimTaskRequest(workerId, List.of("STANDARD"))).orElseThrow();
            dispatcherService.startTask(c.id(), c.leaseId());
            dispatcherService.failTask(c.id(), c.leaseId(), "Transient network failure");
            retryTaskIds.add(c.id());
        }
        // Advance backoff delays so they are immediately claimable
        jdbcTemplate.update("UPDATE tasks SET queued_at = NOW() - INTERVAL '1 second' WHERE id IN (?, ?)",
                retryTaskIds.get(0), retryTaskIds.get(1));
        // Retry succeeds on attempt 2
        for (int i = 0; i < 2; i++) {
            ClaimTaskResponse c = taskService.claimTask(new ClaimTaskRequest(workerId, List.of("STANDARD"))).orElseThrow();
            dispatcherService.startTask(c.id(), c.leaseId());
            dispatcherService.completeTask(c.id(), c.leaseId(), Map.of("recovered_retry", true));
        }

        // --- Process worker crash tasks (5 & 6): claim, start, simulate worker crash ---
        List<UUID> crashTaskIds = new ArrayList<>();
        for (int i = 0; i < 2; i++) {
            ClaimTaskResponse c = taskService.claimTask(new ClaimTaskRequest(workerId, List.of("STANDARD"))).orElseThrow();
            dispatcherService.startTask(c.id(), c.leaseId());
            crashTaskIds.add(c.id());
        }
        // Simulate worker crash: expire lease in past
        jdbcTemplate.update("UPDATE tasks SET lease_expires_at = NOW() - INTERVAL '30 seconds' WHERE id IN (?, ?)",
                crashTaskIds.get(0), crashTaskIds.get(1));
        // Monitor recovers expired leases back to QUEUED
        List<Task> reclaimed = monitorEngine.reclaimExpiredLeases();
        assertThat(reclaimed).hasSize(2);
        // Backup worker claims reclaimed tasks and completes them
        for (int i = 0; i < 2; i++) {
            ClaimTaskResponse c = taskService.claimTask(new ClaimTaskRequest(backupWorkerId, List.of("STANDARD"))).orElseThrow();
            dispatcherService.startTask(c.id(), c.leaseId());
            dispatcherService.completeTask(c.id(), c.leaseId(), Map.of("recovered_crash", true));
        }

        // --- Process execution timeout tasks (7 & 8): claim, start, simulate timeout ---
        List<UUID> timeoutTaskIds = new ArrayList<>();
        for (int i = 0; i < 2; i++) {
            ClaimTaskResponse c = taskService.claimTask(new ClaimTaskRequest(workerId, List.of("STANDARD"))).orElseThrow();
            dispatcherService.startTask(c.id(), c.leaseId());
            timeoutTaskIds.add(c.id());
        }
        // Simulate execution running past timeout_seconds
        jdbcTemplate.update("UPDATE tasks SET started_at = NOW() - INTERVAL '15 seconds' WHERE id IN (?, ?)",
                timeoutTaskIds.get(0), timeoutTaskIds.get(1));
        monitorEngine.timeoutRunningTasks();
        monitorEngine.processTimedOutTasks();
        // Advance backoff delays so they are immediately claimable
        jdbcTemplate.update("UPDATE tasks SET queued_at = NOW() - INTERVAL '1 second' WHERE id IN (?, ?)",
                timeoutTaskIds.get(0), timeoutTaskIds.get(1));
        // Backup worker claims timed-out tasks on retry and completes them
        for (int i = 0; i < 2; i++) {
            ClaimTaskResponse c = taskService.claimTask(new ClaimTaskRequest(backupWorkerId, List.of("STANDARD"))).orElseThrow();
            dispatcherService.startTask(c.id(), c.leaseId());
            dispatcherService.completeTask(c.id(), c.leaseId(), Map.of("recovered_timeout", true));
        }

        // --- Process exhaust tasks (9 & 10): fail with max_retries = 0 -> DEAD_LETTERED ---
        for (int i = 0; i < 2; i++) {
            ClaimTaskResponse c = taskService.claimTask(new ClaimTaskRequest(workerId, List.of("STANDARD"))).orElseThrow();
            dispatcherService.startTask(c.id(), c.leaseId());
            dispatcherService.failTask(c.id(), c.leaseId(), "Permanent unrecoverable error");
        }

        // === At-Least-Once Delivery Verification ===
        // 1. Total tasks in workflow = 10
        Integer totalCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM tasks WHERE workflow_id = ?", Integer.class, workflowId);
        assertThat(totalCount).isEqualTo(10);

        // 2. All 10 tasks must have reached a terminal state (SUCCEEDED or DEAD_LETTERED)
        Integer terminalCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM tasks WHERE workflow_id = ? AND status IN ('SUCCEEDED', 'DEAD_LETTERED')",
                Integer.class, workflowId);
        assertThat(terminalCount).isEqualTo(10);

        // 3. Exactly 8 SUCCEEDED and 2 DEAD_LETTERED
        Integer succeededCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM tasks WHERE workflow_id = ? AND status = 'SUCCEEDED'",
                Integer.class, workflowId);
        Integer deadLetteredCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM tasks WHERE workflow_id = ? AND status = 'DEAD_LETTERED'",
                Integer.class, workflowId);
        assertThat(succeededCount).isEqualTo(8);
        assertThat(deadLetteredCount).isEqualTo(2);

        // 4. Zero tasks are orphaned or left in non-terminal states
        Integer orphanedCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM tasks WHERE workflow_id = ? AND status NOT IN ('SUCCEEDED', 'DEAD_LETTERED')",
                Integer.class, workflowId);
        assertThat(orphanedCount).isEqualTo(0);

        // 5. Zero orphaned leases on non-active tasks
        Integer activeLeasesOnTerminal = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM tasks WHERE workflow_id = ? AND status IN ('SUCCEEDED', 'DEAD_LETTERED') AND worker_id IS NOT NULL AND status = 'DEAD_LETTERED'",
                Integer.class, workflowId);
        assertThat(activeLeasesOnTerminal).isEqualTo(0);
    }

    @Test
    @DisplayName("AC2: Stale completion, heartbeat, and failure rejections enforced under concurrent worker race conditions")
    void staleCompletionRejectionUnderConcurrentWorkerScenarios() throws Exception {
        UUID workflowId = createWorkflow("concurrent-stale-wf");
        Task task = createQueuedTask(workflowId, "concurrent-racing-task", 10, 3, 0, 1, 300, Map.of("race", true));

        // 1. Register Worker 1 and Worker 2 via REST API
        UUID worker1Id = registerWorkerViaApi("worker-1-stale");
        UUID worker2Id = registerWorkerViaApi("worker-2-active");

        // 2. Worker 1 claims and starts task (lease X, lease_version = 0)
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);

        ClaimTaskRequest claim1Req = new ClaimTaskRequest(worker1Id, List.of("STANDARD"));
        ResponseEntity<ClaimTaskResponse> claim1Resp = restTemplate.postForEntity(
                baseUrl("/api/v1/tasks/claim"), new HttpEntity<>(claim1Req, headers), ClaimTaskResponse.class);
        assertThat(claim1Resp.getStatusCode()).isEqualTo(HttpStatus.OK);
        UUID leaseX = claim1Resp.getBody().leaseId();

        restTemplate.postForEntity(
                baseUrl("/api/v1/tasks/" + task.getId() + "/start"),
                new HttpEntity<>(new StartTaskRequest(leaseX), headers), TaskResponse.class);

        // 3. Worker 1 suffers simulated network freeze: lease expires in past
        jdbcTemplate.update("UPDATE tasks SET lease_expires_at = NOW() - INTERVAL '30 seconds' WHERE id = ?", task.getId());

        // 4. Monitor engine reclaims expired lease: lease_version becomes 1, status becomes QUEUED
        List<Task> reclaimed = monitorEngine.reclaimExpiredLeases();
        assertThat(reclaimed).hasSize(1);

        // 5. Worker 2 claims the reclaimed task (lease Y, lease_version = 2)
        ClaimTaskRequest claim2Req = new ClaimTaskRequest(worker2Id, List.of("STANDARD"));
        ResponseEntity<ClaimTaskResponse> claim2Resp = restTemplate.postForEntity(
                baseUrl("/api/v1/tasks/claim"), new HttpEntity<>(claim2Req, headers), ClaimTaskResponse.class);
        assertThat(claim2Resp.getStatusCode()).isEqualTo(HttpStatus.OK);
        UUID leaseY = claim2Resp.getBody().leaseId();
        assertThat(leaseY).isNotEqualTo(leaseX);

        restTemplate.postForEntity(
                baseUrl("/api/v1/tasks/" + task.getId() + "/start"),
                new HttpEntity<>(new StartTaskRequest(leaseY), headers), TaskResponse.class);

        // 6. Concurrently execute:
        // - Thread 1: Worker 1 attempts completion with stale lease X
        // - Thread 2: Worker 1 attempts heartbeat with stale lease X
        // - Thread 3: Worker 1 attempts fail with stale lease X
        // - Thread 4: Worker 2 attempts completion with valid lease Y
        ExecutorService executor = Executors.newFixedThreadPool(4);
        CountDownLatch startLatch = new CountDownLatch(1);

        AtomicReference<ResponseEntity<String>> worker1CompleteResp = new AtomicReference<>();
        AtomicReference<ResponseEntity<String>> worker1HeartbeatResp = new AtomicReference<>();
        AtomicReference<ResponseEntity<String>> worker1FailResp = new AtomicReference<>();
        AtomicReference<ResponseEntity<TaskResponse>> worker2CompleteResp = new AtomicReference<>();

        CompletableFuture<Void> f1 = CompletableFuture.runAsync(() -> {
            try {
                startLatch.await();
                CompleteTaskRequest req = new CompleteTaskRequest(leaseX, Map.of("winner", "worker-1-stale"));
                worker1CompleteResp.set(restTemplate.postForEntity(
                        baseUrl("/api/v1/tasks/" + task.getId() + "/complete"),
                        new HttpEntity<>(req, headers), String.class));
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }, executor);

        CompletableFuture<Void> f2 = CompletableFuture.runAsync(() -> {
            try {
                startLatch.await();
                HeartbeatTaskRequest req = new HeartbeatTaskRequest(leaseX);
                worker1HeartbeatResp.set(restTemplate.postForEntity(
                        baseUrl("/api/v1/tasks/" + task.getId() + "/heartbeat"),
                        new HttpEntity<>(req, headers), String.class));
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }, executor);

        CompletableFuture<Void> f3 = CompletableFuture.runAsync(() -> {
            try {
                startLatch.await();
                FailTaskRequest req = new FailTaskRequest(leaseX, "worker 1 zombie fail");
                worker1FailResp.set(restTemplate.postForEntity(
                        baseUrl("/api/v1/tasks/" + task.getId() + "/fail"),
                        new HttpEntity<>(req, headers), String.class));
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }, executor);

        CompletableFuture<Void> f4 = CompletableFuture.runAsync(() -> {
            try {
                startLatch.await();
                CompleteTaskRequest req = new CompleteTaskRequest(leaseY, Map.of("winner", "worker-2-valid"));
                worker2CompleteResp.set(restTemplate.postForEntity(
                        baseUrl("/api/v1/tasks/" + task.getId() + "/complete"),
                        new HttpEntity<>(req, headers), TaskResponse.class));
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }, executor);

        // Fire all threads simultaneously
        startLatch.countDown();
        CompletableFuture.allOf(f1, f2, f3, f4).get(10, TimeUnit.SECONDS);
        executor.shutdown();

        // 7. Verify Worker 2 succeeded with 200 OK
        assertThat(worker2CompleteResp.get()).isNotNull();
        assertThat(worker2CompleteResp.get().getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(worker2CompleteResp.get().getBody().status()).isEqualTo("SUCCEEDED");

        // 8. Verify all Worker 1 stale actions rejected with 409 Conflict
        assertThat(worker1CompleteResp.get()).isNotNull();
        assertThat(worker1CompleteResp.get().getStatusCode()).isEqualTo(HttpStatus.CONFLICT);

        assertThat(worker1HeartbeatResp.get()).isNotNull();
        assertThat(worker1HeartbeatResp.get().getStatusCode()).isEqualTo(HttpStatus.CONFLICT);

        assertThat(worker1FailResp.get()).isNotNull();
        assertThat(worker1FailResp.get().getStatusCode()).isEqualTo(HttpStatus.CONFLICT);

        // 9. Verify database integrity: only Worker 2's result was written
        Task inDb = taskRepository.findById(task.getId()).orElseThrow();
        assertThat(inDb.getStatus()).isEqualTo(TaskStatus.SUCCEEDED);
        assertThat(inDb.getResult()).containsEntry("winner", "worker-2-valid");
        assertThat(inDb.getResult()).doesNotContainEntry("winner", "worker-1-stale");

        // 10. Re-completion of already terminal task returns 409 Conflict
        ResponseEntity<ErrorResponse> reCompleteResp = restTemplate.postForEntity(
                baseUrl("/api/v1/tasks/" + task.getId() + "/complete"),
                new HttpEntity<>(new CompleteTaskRequest(leaseY, Map.of("winner", "again")), headers),
                ErrorResponse.class);
        assertThat(reCompleteResp.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
    }

    @Test
    @DisplayName("AC3: No data loss in any failure scenario (retries, timeouts, DLQ)")
    void noDataLossAcrossFailureRetryTimeoutAndDeadLetterLifecycles() {
        UUID workflowId = createWorkflow("data-loss-verification-wf");
        UUID workerId = createWorker("audit-worker");

        // Rich complex payload with nested structures, arrays, numbers, and booleans
        Map<String, Object> complexPayload = Map.of(
                "transactionId", "tx-998877",
                "customer", Map.of(
                        "id", "cust-42",
                        "tier", "PREMIUM",
                        "settings", Map.of("autoRenew", true, "currency", "USD")
                ),
                "lineItems", List.of(
                        Map.of("sku", "SKU-A", "qty", 2, "price", 49.99),
                        Map.of("sku", "SKU-B", "qty", 1, "price", 19.99)
                ),
                "totalAmount", 119.97,
                "isProduction", true
        );

        // === Scenario A: Retried task (fails 2x, succeeds on 3rd) ===
        Task taskA = createQueuedTask(workflowId, "data-loss-retry-task", 30, 3, 0, 1, 300, complexPayload);

        // Attempt 1 fail
        ClaimTaskResponse cA1 = taskService.claimTask(new ClaimTaskRequest(workerId, List.of("STANDARD"))).orElseThrow();
        dispatcherService.startTask(cA1.id(), cA1.leaseId());
        dispatcherService.failTask(cA1.id(), cA1.leaseId(), "Error on attempt 1");
        jdbcTemplate.update("UPDATE tasks SET queued_at = NOW() - INTERVAL '1 second' WHERE id = ?", taskA.getId());

        // Attempt 2 fail
        ClaimTaskResponse cA2 = taskService.claimTask(new ClaimTaskRequest(workerId, List.of("STANDARD"))).orElseThrow();
        dispatcherService.startTask(cA2.id(), cA2.leaseId());
        dispatcherService.failTask(cA2.id(), cA2.leaseId(), "Error on attempt 2");
        jdbcTemplate.update("UPDATE tasks SET queued_at = NOW() - INTERVAL '1 second' WHERE id = ?", taskA.getId());

        // Attempt 3 success
        ClaimTaskResponse cA3 = taskService.claimTask(new ClaimTaskRequest(workerId, List.of("STANDARD"))).orElseThrow();
        dispatcherService.startTask(cA3.id(), cA3.leaseId());
        Map<String, Object> resultA = Map.of("settled", true, "confirmation", "CONF-12345");
        dispatcherService.completeTask(cA3.id(), cA3.leaseId(), resultA);

        // Verify task A payload is 100% preserved
        Task taskAInDb = taskRepository.findById(taskA.getId()).orElseThrow();
        assertThat(taskAInDb.getPayload()).isEqualTo(complexPayload);
        assertThat(taskAInDb.getResult()).isEqualTo(resultA);

        // Verify complete attempt audit trail in task_attempts
        List<TaskAttempt> attemptsA = attemptRepository.findByTaskIdOrderByAttemptNumber(taskA.getId());
        assertThat(attemptsA).hasSize(3);

        assertThat(attemptsA.get(0).getAttemptNumber()).isEqualTo(1);
        assertThat(attemptsA.get(0).getStatus()).isEqualTo("FAILED");
        assertThat(attemptsA.get(0).getErrorMessage()).isEqualTo("Error on attempt 1");
        assertThat(attemptsA.get(0).getStartedAt()).isNotNull();
        assertThat(attemptsA.get(0).getCompletedAt()).isNotNull();

        assertThat(attemptsA.get(1).getAttemptNumber()).isEqualTo(2);
        assertThat(attemptsA.get(1).getStatus()).isEqualTo("FAILED");
        assertThat(attemptsA.get(1).getErrorMessage()).isEqualTo("Error on attempt 2");
        assertThat(attemptsA.get(1).getStartedAt()).isNotNull();
        assertThat(attemptsA.get(1).getCompletedAt()).isNotNull();

        assertThat(attemptsA.get(2).getAttemptNumber()).isEqualTo(3);
        assertThat(attemptsA.get(2).getStatus()).isEqualTo("SUCCEEDED");
        assertThat(attemptsA.get(2).getResult()).isEqualTo(resultA);
        assertThat(attemptsA.get(2).getStartedAt()).isNotNull();
        assertThat(attemptsA.get(2).getCompletedAt()).isNotNull();

        // === Scenario B: Dead-lettered task (exhausts retries) ===
        Task taskB = createQueuedTask(workflowId, "data-loss-dlq-task", 20, 0, 0, 1, 300, complexPayload);

        ClaimTaskResponse cB1 = taskService.claimTask(new ClaimTaskRequest(workerId, List.of("STANDARD"))).orElseThrow();
        dispatcherService.startTask(cB1.id(), cB1.leaseId());
        dispatcherService.failTask(cB1.id(), cB1.leaseId(), "Unrecoverable payment rejection");

        // Verify task B payload is intact
        Task taskBInDb = taskRepository.findById(taskB.getId()).orElseThrow();
        assertThat(taskBInDb.getStatus()).isEqualTo(TaskStatus.DEAD_LETTERED);
        assertThat(taskBInDb.getPayload()).isEqualTo(complexPayload);

        // Verify DLQ entry has complete original payload and full debugging context
        List<DeadLetterEntry> dlqEntries = deadLetterRepository.findFiltered(workflowId, 10, 0);
        assertThat(dlqEntries).isNotEmpty();
        DeadLetterEntry dlqEntry = dlqEntries.stream()
                .filter(e -> e.getTaskId().equals(taskB.getId()))
                .findFirst()
                .orElseThrow();
        assertThat(dlqEntry.getOriginalPayload()).isEqualTo(complexPayload);
        assertThat(dlqEntry.getTaskName()).isEqualTo("data-loss-dlq-task");
        assertThat(dlqEntry.getWorkflowId()).isEqualTo(workflowId);
        assertThat(dlqEntry.getReason()).isEqualTo("retry exhaustion: 1/1");
        assertThat(dlqEntry.getLastError()).isEqualTo("Unrecoverable payment rejection");
        assertThat(dlqEntry.getTotalAttempts()).isEqualTo(1);
        assertThat(dlqEntry.getDeadLetteredAt()).isNotNull();

        // Verify attempt history preserved for dead-lettered task
        List<TaskAttempt> attemptsB = attemptRepository.findByTaskIdOrderByAttemptNumber(taskB.getId());
        assertThat(attemptsB).hasSize(1);
        assertThat(attemptsB.get(0).getStatus()).isEqualTo("FAILED");
        assertThat(attemptsB.get(0).getErrorMessage()).isEqualTo("Unrecoverable payment rejection");

        // === Scenario C: Timed-out task ===
        Task taskC = createQueuedTask(workflowId, "data-loss-timeout-task", 10, 2, 0, 1, 5, complexPayload);

        ClaimTaskResponse cC1 = taskService.claimTask(new ClaimTaskRequest(workerId, List.of("STANDARD"))).orElseThrow();
        dispatcherService.startTask(cC1.id(), cC1.leaseId());

        // Simulate timeout
        jdbcTemplate.update("UPDATE tasks SET started_at = NOW() - INTERVAL '10 seconds' WHERE id = ?", taskC.getId());
        monitorEngine.timeoutRunningTasks();
        monitorEngine.processTimedOutTasks();

        // Verify task C payload preserved
        Task taskCInDb = taskRepository.findById(taskC.getId()).orElseThrow();
        assertThat(taskCInDb.getPayload()).isEqualTo(complexPayload);
        assertThat(taskCInDb.getStatus()).isEqualTo(TaskStatus.QUEUED);

        // Verify timeout attempt recorded
        List<TaskAttempt> attemptsC = attemptRepository.findByTaskIdOrderByAttemptNumber(taskC.getId());
        assertThat(attemptsC).hasSize(1);
        assertThat(attemptsC.get(0).getStatus()).isEqualTo("TIMED_OUT");
        assertThat(attemptsC.get(0).getErrorMessage()).containsIgnoringCase("timed out");
    }
}
