package com.aegis.integration;

import com.aegis.dto.response.TaskResponse;
import com.aegis.engine.MonitorEngine;
import com.aegis.model.DeadLetterEntry;
import com.aegis.model.Task;
import com.aegis.model.enums.TaskStatus;
import com.aegis.model.enums.WorkflowStatus;
import com.aegis.repository.DeadLetterRepository;
import com.aegis.repository.TaskRepository;
import com.aegis.repository.WorkflowRepository;
import com.aegis.service.DeadLetterService;
import com.aegis.service.DispatcherService;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class DeadLetterQueueIntegrationTest extends BaseIntegrationTest {

    @Autowired
    private DispatcherService dispatcherService;

    @Autowired
    private MonitorEngine monitorEngine;

    @Autowired
    private DeadLetterService deadLetterService;

    @Autowired
    private DeadLetterRepository deadLetterRepository;

    @Autowired
    private TaskRepository taskRepository;

    @Autowired
    private WorkflowRepository workflowRepository;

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

    private Task createQueuedTaskWithPayload(UUID workflowId, String name, int maxRetries, int retryCount,
                                             int baseSeconds, Map<String, Object> payload) {
        UUID taskId = UUID.randomUUID();
        String jsonPayload;
        try {
            jsonPayload = objectMapper.writeValueAsString(payload);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }

        jdbcTemplate.update("""
            INSERT INTO tasks (id, workflow_id, name, type, status, priority, max_retries, retry_count,
                               retry_backoff_base_seconds, timeout_seconds, heartbeat_timeout_seconds,
                               payload, created_at, updated_at, queued_at)
            VALUES (?, ?, ?, 'STANDARD', 'QUEUED', 1, ?, ?, ?, 300, 30, ?::jsonb, NOW(), NOW(), NOW())
            """, taskId, workflowId, name, maxRetries, retryCount, baseSeconds, jsonPayload);

        return taskRepository.findById(taskId).orElseThrow();
    }

    @Test
    @DisplayName("AC1: Retry exhaustion creates DLQ entry with descriptive reason 'retry exhaustion: 3/3' and full context")
    void retryExhaustionCreatesDlqWithDescriptiveReasonAndFullContext() {
        UUID workflowId = createWorkflow("dlq-exhaustion-wf");
        UUID workerId = createWorker("worker-exhaustion");

        Map<String, Object> complexPayload = Map.of(
                "orderId", "ORD-12345",
                "customer", Map.of("name", "Alice", "tier", "VIP"),
                "items", List.of(
                        Map.of("sku", "ITEM-1", "quantity", 2),
                        Map.of("sku", "ITEM-2", "quantity", 1)
                ),
                "active", true,
                "amount", 199.99
        );

        // maxRetries = 2, starting with retryCount = 0 -> 3 total attempts
        Task task = createQueuedTaskWithPayload(workflowId, "payment-task", 2, 0, 1, complexPayload);

        // Attempt 1: Fail -> Re-queued
        Task c1 = dispatcherService.claimTask(workerId).orElseThrow();
        dispatcherService.startTask(c1.getId(), c1.getLeaseId());
        dispatcherService.failTask(c1.getId(), c1.getLeaseId(), "Payment gateway timeout");
        assertThat(taskRepository.findById(task.getId()).orElseThrow().getStatus()).isEqualTo(TaskStatus.QUEUED);

        // Fast-forward queued_at
        jdbcTemplate.update("UPDATE tasks SET queued_at = NOW() - INTERVAL '1 second' WHERE id = ?", task.getId());

        // Attempt 2: Fail -> Re-queued
        Task c2 = dispatcherService.claimTask(workerId).orElseThrow();
        dispatcherService.startTask(c2.getId(), c2.getLeaseId());
        dispatcherService.failTask(c2.getId(), c2.getLeaseId(), "Insufficient funds");
        assertThat(taskRepository.findById(task.getId()).orElseThrow().getStatus()).isEqualTo(TaskStatus.QUEUED);

        // Fast-forward queued_at
        jdbcTemplate.update("UPDATE tasks SET queued_at = NOW() - INTERVAL '1 second' WHERE id = ?", task.getId());

        // Attempt 3: Fail -> Max retries exhausted!
        Task c3 = dispatcherService.claimTask(workerId).orElseThrow();
        dispatcherService.startTask(c3.getId(), c3.getLeaseId());
        dispatcherService.failTask(c3.getId(), c3.getLeaseId(), "Fraud check declined");

        // Verify task is DEAD_LETTERED
        Task deadLetteredTask = taskRepository.findById(task.getId()).orElseThrow();
        assertThat(deadLetteredTask.getStatus()).isEqualTo(TaskStatus.DEAD_LETTERED);
        assertThat(deadLetteredTask.getRetryCount()).isEqualTo(3);
        assertThat(deadLetteredTask.getCompletedAt()).isNotNull();

        // Verify DLQ entry with full context
        List<DeadLetterEntry> entries = deadLetterRepository.findFiltered(workflowId, 10, 0);
        assertThat(entries).hasSize(1);
        DeadLetterEntry dlq = entries.get(0);
        assertThat(dlq.getTaskId()).isEqualTo(task.getId());
        assertThat(dlq.getWorkflowId()).isEqualTo(workflowId);
        assertThat(dlq.getTaskName()).isEqualTo("payment-task");
        assertThat(dlq.getReason()).isEqualTo("retry exhaustion: 3/3");
        assertThat(dlq.getLastError()).isEqualTo("Fraud check declined");
        assertThat(dlq.getTotalAttempts()).isEqualTo(3);
        assertThat(dlq.getDeadLetteredAt()).isNotNull();

        // Verify original payload in DLQ entry
        assertThat(dlq.getOriginalPayload()).isNotNull();
        assertThat(dlq.getOriginalPayload().get("orderId")).isEqualTo("ORD-12345");
        assertThat(dlq.getOriginalPayload().get("active")).isEqualTo(true);
        assertThat(dlq.getOriginalPayload().get("amount")).isEqualTo(199.99);
    }

    @Test
    @DisplayName("AC1: Zero-retry task exhaustion creates DLQ entry with 'retry exhaustion: 1/1'")
    void zeroRetryTaskExhaustionCreatesOneOfOneReason() {
        UUID workflowId = createWorkflow("dlq-zero-retries-wf");
        UUID workerId = createWorker("worker-zero");

        Task task = createQueuedTaskWithPayload(workflowId, "non-retryable-task", 0, 0, 1, Map.of("key", "val"));

        Task claimed = dispatcherService.claimTask(workerId).orElseThrow();
        dispatcherService.startTask(claimed.getId(), claimed.getLeaseId());
        dispatcherService.failTask(claimed.getId(), claimed.getLeaseId(), "Fatal syntax exception");

        Task deadLetteredTask = taskRepository.findById(task.getId()).orElseThrow();
        assertThat(deadLetteredTask.getStatus()).isEqualTo(TaskStatus.DEAD_LETTERED);

        List<DeadLetterEntry> entries = deadLetterRepository.findFiltered(workflowId, 10, 0);
        assertThat(entries).hasSize(1);
        DeadLetterEntry dlq = entries.get(0);
        assertThat(dlq.getReason()).isEqualTo("retry exhaustion: 1/1");
        assertThat(dlq.getTotalAttempts()).isEqualTo(1);
        assertThat(dlq.getLastError()).isEqualTo("Fatal syntax exception");
    }

    @Test
    @DisplayName("AC1: Timeout exhaustion creates DLQ entry with 'timeout exhaustion: 3/3'")
    void timeoutExhaustionCreatesDlqWithDescriptiveReason() {
        UUID workflowId = createWorkflow("dlq-timeout-wf");
        UUID workerId = createWorker("worker-timeout");

        // maxRetries = 2, retryCount = 2 -> 3rd attempt timing out
        Task task = createQueuedTaskWithPayload(workflowId, "timed-out-heavy-task", 2, 2, 1, Map.of("file", "data.csv"));

        Task claimed = dispatcherService.claimTask(workerId).orElseThrow();
        dispatcherService.startTask(claimed.getId(), claimed.getLeaseId());

        // Fast-forward started_at past timeout
        jdbcTemplate.update("UPDATE tasks SET started_at = NOW() - INTERVAL '350 seconds' WHERE id = ?", task.getId());

        monitorEngine.timeoutRunningTasks();
        monitorEngine.processTimedOutTasks();

        Task deadLetteredTask = taskRepository.findById(task.getId()).orElseThrow();
        assertThat(deadLetteredTask.getStatus()).isEqualTo(TaskStatus.DEAD_LETTERED);
        assertThat(deadLetteredTask.getRetryCount()).isEqualTo(3);

        List<DeadLetterEntry> entries = deadLetterRepository.findFiltered(workflowId, 10, 0);
        assertThat(entries).hasSize(1);
        DeadLetterEntry dlq = entries.get(0);
        assertThat(dlq.getTaskId()).isEqualTo(task.getId());
        assertThat(dlq.getReason()).isEqualTo("timeout exhaustion: 3/3");
        assertThat(dlq.getTotalAttempts()).isEqualTo(3);
        assertThat(dlq.getLastError()).contains("Task execution timed out after 300 seconds");
    }

    @Test
    @DisplayName("AC2: Original payload is fully preserved in DLQ and intact when task is retried and executed")
    void originalPayloadPreservedOnDlqRetryAndSuccessfullyExecuted() {
        UUID workflowId = createWorkflow("dlq-payload-replay-wf");
        UUID workerId = createWorker("worker-replay");

        Map<String, Object> originalPayload = Map.of(
                "action", "PROCESS_PAYMENT",
                "nested", Map.of("currency", "USD", "rate", 1.25),
                "tags", List.of("finance", "critical"),
                "retryCountExpected", 0
        );

        Task task = createQueuedTaskWithPayload(workflowId, "replayable-task", 0, 0, 1, originalPayload);

        // Fail task to send it to DLQ
        Task claimed = dispatcherService.claimTask(workerId).orElseThrow();
        dispatcherService.startTask(claimed.getId(), claimed.getLeaseId());
        dispatcherService.failTask(claimed.getId(), claimed.getLeaseId(), "Temporary 3rd-party outage");

        // Verify DLQ entry has original payload
        List<DeadLetterEntry> entries = deadLetterRepository.findFiltered(workflowId, 10, 0);
        assertThat(entries).hasSize(1);
        DeadLetterEntry dlq = entries.get(0);
        assertThat(dlq.getOriginalPayload()).isEqualTo(originalPayload);

        // Replay/retry dead letter entry via DeadLetterService
        TaskResponse retriedResponse = deadLetterService.retryDeadLetter(dlq.getId());
        assertThat(retriedResponse.id()).isEqualTo(task.getId());
        assertThat(retriedResponse.status()).isEqualTo("QUEUED");
        assertThat(retriedResponse.retryCount()).isEqualTo(0);
        assertThat(retriedResponse.payload()).isEqualTo(originalPayload);

        // Verify DLQ entry was deleted
        assertThat(deadLetterRepository.findById(dlq.getId())).isEmpty();

        // Verify database state: task payload is completely intact
        Task inDb = taskRepository.findById(task.getId()).orElseThrow();
        assertThat(inDb.getStatus()).isEqualTo(TaskStatus.QUEUED);
        assertThat(inDb.getRetryCount()).isEqualTo(0);
        assertThat(inDb.getPayload()).isEqualTo(originalPayload);

        // Worker can claim the retried task and receives the original payload
        Optional<Task> claimedAgain = dispatcherService.claimTask(workerId);
        assertThat(claimedAgain).isPresent();
        Task reClaimed = claimedAgain.get();
        assertThat(reClaimed.getId()).isEqualTo(task.getId());
        assertThat(reClaimed.getPayload()).isEqualTo(originalPayload);

        // Complete the retried task successfully
        dispatcherService.startTask(reClaimed.getId(), reClaimed.getLeaseId());
        dispatcherService.completeTask(reClaimed.getId(), reClaimed.getLeaseId(), Map.of("status", "SUCCESS"));

        Task completedTask = taskRepository.findById(task.getId()).orElseThrow();
        assertThat(completedTask.getStatus()).isEqualTo(TaskStatus.SUCCEEDED);
        assertThat(completedTask.getPayload()).isEqualTo(originalPayload);
    }

    @Test
    @DisplayName("Retrying a DLQ task transitions parent workflow from FAILED back to RUNNING")
    void retryDeadLetterTransitionsFailedWorkflowBackToRunning() {
        UUID workflowId = createWorkflow("dlq-wf-state-change");
        UUID workerId = createWorker("worker-wf-state");

        Task task = createQueuedTaskWithPayload(workflowId, "failed-task", 0, 0, 1, Map.of("key", "test"));

        // Fail task
        Task claimed = dispatcherService.claimTask(workerId).orElseThrow();
        dispatcherService.startTask(claimed.getId(), claimed.getLeaseId());
        dispatcherService.failTask(claimed.getId(), claimed.getLeaseId(), "Error");

        // Mark workflow FAILED (as would happen via completion detection / aggregation)
        workflowRepository.updateStatus(workflowId, "RUNNING", WorkflowStatus.FAILED.name());
        assertThat(workflowRepository.findById(workflowId).orElseThrow().getStatus()).isEqualTo(WorkflowStatus.FAILED);

        // Retry DLQ entry
        DeadLetterEntry dlq = deadLetterRepository.findFiltered(workflowId, 1, 0).get(0);
        assertThat(dlq.getTaskId()).isEqualTo(task.getId());
        deadLetterService.retryDeadLetter(dlq.getId());

        // Workflow is transitioned back to RUNNING
        assertThat(workflowRepository.findById(workflowId).orElseThrow().getStatus()).isEqualTo(WorkflowStatus.RUNNING);
    }
}
