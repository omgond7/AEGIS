package com.aegis.integration;

import com.aegis.dto.request.ClaimTaskRequest;
import com.aegis.dto.request.SaveIdempotencyRequest;
import com.aegis.dto.response.ClaimTaskResponse;
import com.aegis.dto.response.IdempotencyResponse;
import com.aegis.dto.response.TaskResponse;
import com.aegis.engine.MonitorEngine;
import com.aegis.model.IdempotencyKey;
import com.aegis.model.Task;
import com.aegis.model.enums.TaskStatus;
import com.aegis.repository.IdempotencyRepository;
import com.aegis.repository.TaskRepository;
import com.aegis.service.DispatcherService;
import com.aegis.service.IdempotencyService;
import com.aegis.service.TaskService;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.*;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class IdempotencyIntegrationTest extends BaseIntegrationTest {

    @Autowired
    private DispatcherService dispatcherService;

    @Autowired
    private TaskService taskService;

    @Autowired
    private MonitorEngine monitorEngine;

    @Autowired
    private IdempotencyService idempotencyService;

    @Autowired
    private IdempotencyRepository idempotencyRepository;

    @Autowired
    private TaskRepository taskRepository;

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

    private Task createQueuedTaskWithIdempotencyKey(UUID workflowId, String name, String idempotencyKey, Map<String, Object> payload) {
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
    @DisplayName("AC1: Completed task stores idempotency key, and duplicate task with same key returns cached result immediately")
    void duplicateTaskWithSameIdempotencyKeyReturnsCachedResult() {
        UUID workflowId = createWorkflow("idempotency-wf");
        UUID workerId = createWorker("worker-idem");
        String idempotencyKey = "tx-charge-key-999";

        Map<String, Object> expectedResult = Map.of(
                "transactionId", "tx_99999",
                "status", "SETTLED",
                "amount", 125.50
        );

        // 1. Task 1 with idempotency key runs and completes
        Task task1 = createQueuedTaskWithIdempotencyKey(workflowId, "charge-card-task-1", idempotencyKey, Map.of("card", "4111"));
        Task claimed1 = dispatcherService.claimTask(workerId).orElseThrow();
        assertThat(claimed1.getId()).isEqualTo(task1.getId());
        assertThat(claimed1.getStatus()).isEqualTo(TaskStatus.LEASED);

        dispatcherService.startTask(claimed1.getId(), claimed1.getLeaseId());
        dispatcherService.completeTask(claimed1.getId(), claimed1.getLeaseId(), expectedResult);

        // Verify task 1 succeeded
        Task inDb1 = taskRepository.findById(task1.getId()).orElseThrow();
        assertThat(inDb1.getStatus()).isEqualTo(TaskStatus.SUCCEEDED);
        assertThat(inDb1.getResult()).isEqualTo(expectedResult);

        // Verify idempotency record exists with 24h TTL
        Optional<IdempotencyKey> keyRecord = idempotencyRepository.findByKey(idempotencyKey);
        assertThat(keyRecord).isPresent();
        assertThat(keyRecord.get().getTaskId()).isEqualTo(task1.getId());
        assertThat(keyRecord.get().getResponseData()).isEqualTo(expectedResult);
        assertThat(keyRecord.get().getExpiresAt()).isAfter(Instant.now().plus(Duration.ofHours(23)));

        // 2. Task 2 (duplicate) is queued with the SAME idempotency key
        Task task2 = createQueuedTaskWithIdempotencyKey(workflowId, "charge-card-task-2", idempotencyKey, Map.of("card", "4111"));
        assertThat(task2.getStatus()).isEqualTo(TaskStatus.QUEUED);

        // 3. Worker claims Task 2 -> should return cached result immediately and complete Task 2
        Optional<Task> claimedDuplicateOpt = dispatcherService.claimTask(workerId);
        assertThat(claimedDuplicateOpt).isPresent();
        Task claimedDuplicate = claimedDuplicateOpt.get();

        assertThat(claimedDuplicate.getId()).isEqualTo(task2.getId());
        assertThat(claimedDuplicate.getStatus()).isEqualTo(TaskStatus.SUCCEEDED);
        assertThat(claimedDuplicate.getResult()).isEqualTo(expectedResult);

        // Verify Task 2 in DB is marked SUCCEEDED with completed_at set
        Task inDb2 = taskRepository.findById(task2.getId()).orElseThrow();
        assertThat(inDb2.getStatus()).isEqualTo(TaskStatus.SUCCEEDED);
        assertThat(inDb2.getResult()).isEqualTo(expectedResult);
        assertThat(inDb2.getCompletedAt()).isNotNull();

        // 4. Also verify through REST TaskService.claimTask
        Task task3 = createQueuedTaskWithIdempotencyKey(workflowId, "charge-card-task-3", idempotencyKey, Map.of("card", "4111"));
        Optional<ClaimTaskResponse> claimResponseOpt = taskService.claimTask(new ClaimTaskRequest(workerId, List.of("STANDARD")));
        assertThat(claimResponseOpt).isPresent();
        ClaimTaskResponse claimResponse = claimResponseOpt.get();
        assertThat(claimResponse.id()).isEqualTo(task3.getId());
        assertThat(claimResponse.status()).isEqualTo("SUCCEEDED");

        Task inDb3 = taskRepository.findById(task3.getId()).orElseThrow();
        assertThat(inDb3.getStatus()).isEqualTo(TaskStatus.SUCCEEDED);
        assertThat(inDb3.getResult()).isEqualTo(expectedResult);
    }

    @Test
    @DisplayName("AC2: Expired idempotency keys are cleaned up periodically by MonitorEngine")
    void expiredKeysCleanedUpPeriodically() {
        String expiredKey = "expired-key-100";
        String validKey = "valid-key-200";

        // Seed expired key (expired 10 seconds ago)
        jdbcTemplate.update("""
            INSERT INTO idempotency_keys (id, idempotency_key, task_id, response_data, created_at, expires_at)
            VALUES (gen_random_uuid(), ?, gen_random_uuid(), '{"status": "OLD"}'::jsonb, NOW() - INTERVAL '1 day', NOW() - INTERVAL '10 seconds')
            """, expiredKey);

        // Seed valid key (expires in 12 hours)
        jdbcTemplate.update("""
            INSERT INTO idempotency_keys (id, idempotency_key, task_id, response_data, created_at, expires_at)
            VALUES (gen_random_uuid(), ?, gen_random_uuid(), '{"status": "VALID"}'::jsonb, NOW(), NOW() + INTERVAL '12 hours')
            """, validKey);

        assertThat(idempotencyRepository.findByKey(expiredKey)).isPresent();
        assertThat(idempotencyRepository.findByKey(validKey)).isPresent();

        // Trigger cleanup
        int cleaned = monitorEngine.cleanupExpiredIdempotencyKeys();
        assertThat(cleaned).isGreaterThanOrEqualTo(1);

        // Verify expired key is deleted
        assertThat(idempotencyRepository.findByKey(expiredKey)).isEmpty();

        // Verify valid key remains
        assertThat(idempotencyRepository.findByKey(validKey)).isPresent();
        assertThat(idempotencyService.findValidKey(validKey)).isPresent();
    }

    @Test
    @DisplayName("Monitor tick executes idempotency cleanup as part of scheduled tick")
    void monitorTickExecutesIdempotencyCleanup() {
        String staleKey = "tick-stale-key-300";
        jdbcTemplate.update("""
            INSERT INTO idempotency_keys (id, idempotency_key, task_id, response_data, created_at, expires_at)
            VALUES (gen_random_uuid(), ?, gen_random_uuid(), '{"status": "OLD"}'::jsonb, NOW() - INTERVAL '1 day', NOW() - INTERVAL '5 seconds')
            """, staleKey);

        assertThat(idempotencyRepository.findByKey(staleKey)).isPresent();

        monitorEngine.tick();

        assertThat(idempotencyRepository.findByKey(staleKey)).isEmpty();
    }

    @Test
    @DisplayName("REST API: GET /api/v1/idempotency/{key} returns 200 with cached result, and 404 when missing or expired")
    void restApiGetIdempotencyKey() {
        String key = "rest-test-key-555";
        Map<String, Object> result = Map.of("balance", 500, "currency", "EUR");

        // Storing key
        idempotencyService.saveKey(key, UUID.randomUUID(), result, Duration.ofHours(1));

        // GET valid key -> 200 OK
        ResponseEntity<IdempotencyResponse> response = restTemplate.getForEntity(
                baseUrl("/api/v1/idempotency/" + key),
                IdempotencyResponse.class
        );
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getBody()).isNotNull();
        assertThat(response.getBody().key()).isEqualTo(key);
        assertThat(response.getBody().result()).isEqualTo(result);

        // GET non-existent key -> 404 NOT FOUND
        ResponseEntity<String> missingResponse = restTemplate.getForEntity(
                baseUrl("/api/v1/idempotency/non-existent-key"),
                String.class
        );
        assertThat(missingResponse.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);

        // Expire key manually
        jdbcTemplate.update("UPDATE idempotency_keys SET expires_at = NOW() - INTERVAL '1 second' WHERE idempotency_key = ?", key);

        // GET expired key -> 404 NOT FOUND
        ResponseEntity<String> expiredResponse = restTemplate.getForEntity(
                baseUrl("/api/v1/idempotency/" + key),
                String.class
        );
        assertThat(expiredResponse.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    }

    @Test
    @DisplayName("REST API: PUT /api/v1/idempotency/{key} stores custom result and TTL")
    void restApiPutIdempotencyKey() {
        String key = "rest-put-key-777";
        Map<String, Object> result = Map.of("processed", true, "count", 42);
        SaveIdempotencyRequest request = new SaveIdempotencyRequest(result, 3600L, UUID.randomUUID());

        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        HttpEntity<SaveIdempotencyRequest> entity = new HttpEntity<>(request, headers);

        ResponseEntity<IdempotencyResponse> putResponse = restTemplate.exchange(
                baseUrl("/api/v1/idempotency/" + key),
                HttpMethod.PUT,
                entity,
                IdempotencyResponse.class
        );

        assertThat(putResponse.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(putResponse.getBody()).isNotNull();
        assertThat(putResponse.getBody().key()).isEqualTo(key);
        assertThat(putResponse.getBody().result()).isEqualTo(result);

        // Verify GET returns the same result
        ResponseEntity<IdempotencyResponse> getResponse = restTemplate.getForEntity(
                baseUrl("/api/v1/idempotency/" + key),
                IdempotencyResponse.class
        );
        assertThat(getResponse.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(getResponse.getBody()).isNotNull();
        assertThat(getResponse.getBody().result()).isEqualTo(result);
    }
}
