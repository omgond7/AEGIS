package com.aegis.integration;

import com.aegis.dto.request.ClaimTaskRequest;
import com.aegis.dto.request.RegisterWorkerRequest;
import com.aegis.dto.response.ClaimTaskResponse;
import com.aegis.dto.response.WorkerResponse;
import com.aegis.model.Task;
import com.aegis.model.enums.TaskStatus;
import com.aegis.model.enums.TaskType;
import com.aegis.repository.TaskRepository;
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

import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class RateLimitedDispatchingIntegrationTest extends BaseIntegrationTest {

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

    private Task createRateLimitedTask(UUID workflowId, String name, int priority,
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
    @DisplayName("AC1: Rate-limited tasks are delayed and returned to QUEUED when rate limit is exceeded")
    void rateLimitedTasksDelayedWhenOverLimit() throws InterruptedException {
        UUID workflowId = createWorkflow("rate-limit-delay-wf");
        UUID workerId = createWorker("worker-rl-1");
        String rateLimitKey = "third-party-api-" + System.nanoTime();

        // 2 tasks with rate limit = 1/sec
        Task task1 = createRateLimitedTask(workflowId, "task-rl-1", 100, rateLimitKey, 1);
        Task task2 = createRateLimitedTask(workflowId, "task-rl-2", 90, rateLimitKey, 1);

        // 1. Claim task 1 -> should succeed (1st in window)
        Optional<Task> claim1 = dispatcherService.claimTask(workerId, List.of(TaskType.STANDARD));
        assertThat(claim1).isPresent();
        assertThat(claim1.get().getId()).isEqualTo(task1.getId());
        assertThat(claim1.get().getStatus()).isEqualTo(TaskStatus.LEASED);

        // 2. Immediately claim again -> task 2 exceeds rate limit (1/sec), must be returned to QUEUED
        Optional<Task> claim2 = dispatcherService.claimTask(workerId, List.of(TaskType.STANDARD));
        assertThat(claim2).isEmpty();

        // Verify task 2 in DB was safely returned to QUEUED with lease cleared
        Task task2InDb = taskRepository.findById(task2.getId()).orElseThrow();
        assertThat(task2InDb.getStatus()).isEqualTo(TaskStatus.QUEUED);
        assertThat(task2InDb.getWorkerId()).isNull();
        assertThat(task2InDb.getLeaseId()).isNull();
        assertThat(task2InDb.getLeaseExpiresAt()).isNull();

        // 3. Wait for 1-second rate limit window to expire
        Thread.sleep(1200);

        // Advance task2 queued_at in case it had delayed queued_at
        jdbcTemplate.update("UPDATE tasks SET queued_at = NOW() - INTERVAL '1 second' WHERE id = ?", task2.getId());

        // 4. Claim task 2 in the new window -> should succeed
        Optional<Task> claim2Recovered = dispatcherService.claimTask(workerId, List.of(TaskType.STANDARD));
        assertThat(claim2Recovered).isPresent();
        assertThat(claim2Recovered.get().getId()).isEqualTo(task2.getId());
        assertThat(claim2Recovered.get().getStatus()).isEqualTo(TaskStatus.LEASED);
    }

    @Test
    @DisplayName("AC1: REST API returns 204 No Content when all available tasks are rate-limited")
    void restApiReturnsNoContentWhenRateLimited() {
        UUID workflowId = createWorkflow("rate-limit-rest-wf");
        UUID workerId = registerWorkerViaApi("rest-worker-rl");
        String rateLimitKey = "sms-gateway-" + System.nanoTime();

        Task task1 = createRateLimitedTask(workflowId, "sms-task-1", 100, rateLimitKey, 1);
        Task task2 = createRateLimitedTask(workflowId, "sms-task-2", 90, rateLimitKey, 1);

        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        ClaimTaskRequest claimRequest = new ClaimTaskRequest(workerId, List.of("STANDARD"));

        // 1. Claim task 1 via REST -> 200 OK
        ResponseEntity<ClaimTaskResponse> resp1 = restTemplate.postForEntity(
                baseUrl("/api/v1/tasks/claim"), new HttpEntity<>(claimRequest, headers), ClaimTaskResponse.class);
        assertThat(resp1.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(resp1.getBody()).isNotNull();
        assertThat(resp1.getBody().id()).isEqualTo(task1.getId());

        // 2. Claim task 2 via REST -> 204 NO_CONTENT
        ResponseEntity<ClaimTaskResponse> resp2 = restTemplate.postForEntity(
                baseUrl("/api/v1/tasks/claim"), new HttpEntity<>(claimRequest, headers), ClaimTaskResponse.class);
        assertThat(resp2.getStatusCode()).isEqualTo(HttpStatus.NO_CONTENT);

        // Verify task 2 remains QUEUED
        Task task2InDb = taskRepository.findById(task2.getId()).orElseThrow();
        assertThat(task2InDb.getStatus()).isEqualTo(TaskStatus.QUEUED);
    }

    @Test
    @DisplayName("AC2: Non-rate-limited tasks are unaffected when other tasks are throttled")
    void nonRateLimitedTasksUnaffected() {
        UUID workflowId = createWorkflow("rate-limit-unaffected-wf");
        UUID workerId = createWorker("worker-rl-3");
        String rateLimitKey = "email-service-" + System.nanoTime();

        // Task 1: Rate-limited (limit 1/sec), priority 100
        Task task1 = createRateLimitedTask(workflowId, "email-1", 100, rateLimitKey, 1);
        // Task 2: Rate-limited with same key (limit 1/sec), priority 80
        Task task2 = createRateLimitedTask(workflowId, "email-2", 80, rateLimitKey, 1);
        // Task 3: Unrestricted (no rate_limit_key), priority 50
        Task task3 = createRateLimitedTask(workflowId, "compute-matrix", 50, null, null);

        // 1. Claim task 1 -> succeeds
        Optional<Task> claim1 = dispatcherService.claimTask(workerId, List.of(TaskType.STANDARD));
        assertThat(claim1).isPresent();
        assertThat(claim1.get().getId()).isEqualTo(task1.getId());

        // 2. Claim next: task 2 is picked, throttled by rate limit, returned to QUEUED with delay
        Optional<Task> claim2 = dispatcherService.claimTask(workerId, List.of(TaskType.STANDARD));
        assertThat(claim2).isEmpty();

        Task task2InDb = taskRepository.findById(task2.getId()).orElseThrow();
        assertThat(task2InDb.getStatus()).isEqualTo(TaskStatus.QUEUED);
        assertThat(task2InDb.getWorkerId()).isNull();

        // 3. Claim next: task 3 (unrestricted) is claimed immediately without being blocked!
        Optional<Task> claim3 = dispatcherService.claimTask(workerId, List.of(TaskType.STANDARD));
        assertThat(claim3).isPresent();
        assertThat(claim3.get().getId()).isEqualTo(task3.getId());
        assertThat(claim3.get().getStatus()).isEqualTo(TaskStatus.LEASED);
    }

    @Test
    @DisplayName("Different rate limit keys do not interfere with each other")
    void differentKeysDoNotInterfere() {
        UUID workflowId = createWorkflow("rate-limit-keys-wf");
        UUID workerId = createWorker("worker-rl-4");
        String keyAlpha = "partition-alpha-" + System.nanoTime();
        String keyBeta = "partition-beta-" + System.nanoTime();

        Task taskA = createRateLimitedTask(workflowId, "task-a", 100, keyAlpha, 1);
        Task taskB = createRateLimitedTask(workflowId, "task-b", 90, keyBeta, 1);

        // Both taskA and taskB should be claimable in the same second because their keys are independent
        Optional<Task> claimA = dispatcherService.claimTask(workerId, List.of(TaskType.STANDARD));
        assertThat(claimA).isPresent();
        assertThat(claimA.get().getId()).isEqualTo(taskA.getId());

        Optional<Task> claimB = dispatcherService.claimTask(workerId, List.of(TaskType.STANDARD));
        assertThat(claimB).isPresent();
        assertThat(claimB.get().getId()).isEqualTo(taskB.getId());
    }
}
