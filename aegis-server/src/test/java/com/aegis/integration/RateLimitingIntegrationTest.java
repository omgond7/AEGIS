package com.aegis.integration;

import com.aegis.dto.request.ClaimTaskRequest;
import com.aegis.dto.request.CompleteTaskRequest;
import com.aegis.dto.request.RegisterWorkerRequest;
import com.aegis.dto.request.StartTaskRequest;
import com.aegis.dto.response.ClaimTaskResponse;
import com.aegis.dto.response.TaskResponse;
import com.aegis.dto.response.WorkerResponse;
import com.aegis.model.Task;
import com.aegis.model.enums.TaskStatus;
import com.aegis.model.enums.TaskType;
import com.aegis.queue.SkipLockedTaskQueue;
import com.aegis.ratelimit.NoopRateLimiter;
import com.aegis.ratelimit.RedisTokenBucketLimiter;
import com.aegis.repository.DeadLetterRepository;
import com.aegis.repository.TaskAttemptRepository;
import com.aegis.repository.TaskRepository;
import com.aegis.service.DispatcherService;
import com.aegis.service.IdempotencyService;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceClientConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class RateLimitingIntegrationTest extends BaseIntegrationTest {

    @Autowired
    private DispatcherService dispatcherService;

    @Autowired
    private TaskRepository taskRepository;

    @Autowired
    private TaskAttemptRepository attemptRepository;

    @Autowired
    private DeadLetterRepository deadLetterRepository;

    @Autowired
    private IdempotencyService idempotencyService;

    @Autowired
    private SkipLockedTaskQueue skipLockedTaskQueue;

    @Autowired
    private NoopRateLimiter noopRateLimiter;

    @Autowired
    private ObjectMapper objectMapper;

    private UUID createWorkflow(String name) {
        UUID id = UUID.randomUUID();
        jdbcTemplate.update("""
            INSERT INTO workflows (id, name, status, priority, created_at, updated_at)
            VALUES (?, ?, 'RUNNING', 10, NOW(), NOW())
            """, id, name);
        return id;
    }

    private UUID registerWorker(String name) {
        RegisterWorkerRequest request = new RegisterWorkerRequest(name, List.of("STANDARD"), 10);
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        HttpEntity<RegisterWorkerRequest> entity = new HttpEntity<>(request, headers);

        ResponseEntity<WorkerResponse> response = restTemplate.postForEntity(
                baseUrl("/api/v1/workers/register"), entity, WorkerResponse.class);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        return response.getBody().id();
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
    @DisplayName("AC1: End-to-end task claiming and execution lifecycle under rate limiting via REST API")
    void endToEndRateLimitingClaimAndExecutionLifecycle() throws InterruptedException {
        UUID workflowId = createWorkflow("e2e-rate-limiting-wf");
        UUID workerId = registerWorker("e2e-worker-1");
        String rateLimitKey = "external-tax-api-" + System.nanoTime();

        // 2 tasks configured with limit = 1/sec
        Task task1 = createTask(workflowId, "calc-tax-1", 100, rateLimitKey, 1);
        Task task2 = createTask(workflowId, "calc-tax-2", 80, rateLimitKey, 1);

        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        ClaimTaskRequest claimReq = new ClaimTaskRequest(workerId, List.of("STANDARD"));

        // 1. Claim task 1 -> 200 OK
        ResponseEntity<ClaimTaskResponse> claimResp1 = restTemplate.postForEntity(
                baseUrl("/api/v1/tasks/claim"), new HttpEntity<>(claimReq, headers), ClaimTaskResponse.class);
        assertThat(claimResp1.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(claimResp1.getBody()).isNotNull();
        assertThat(claimResp1.getBody().id()).isEqualTo(task1.getId());
        UUID leaseId1 = claimResp1.getBody().leaseId();

        // 2. Start task 1 -> 200 OK (status: RUNNING)
        StartTaskRequest startReq1 = new StartTaskRequest(leaseId1);
        ResponseEntity<TaskResponse> startResp1 = restTemplate.postForEntity(
                baseUrl("/api/v1/tasks/" + task1.getId() + "/start"),
                new HttpEntity<>(startReq1, headers), TaskResponse.class);
        assertThat(startResp1.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(startResp1.getBody()).isNotNull();
        assertThat(startResp1.getBody().status()).isEqualTo(TaskStatus.RUNNING.name());

        // 3. Complete task 1 -> 200 OK (status: SUCCEEDED)
        CompleteTaskRequest compReq1 = new CompleteTaskRequest(leaseId1, Map.of("taxCalculated", 150.0));
        ResponseEntity<TaskResponse> compResp1 = restTemplate.postForEntity(
                baseUrl("/api/v1/tasks/" + task1.getId() + "/complete"),
                new HttpEntity<>(compReq1, headers), TaskResponse.class);
        assertThat(compResp1.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(compResp1.getBody()).isNotNull();
        assertThat(compResp1.getBody().status()).isEqualTo(TaskStatus.SUCCEEDED.name());

        // 4. Attempt to claim task 2 in the same 1-second window -> 204 No Content (throttled!)
        ResponseEntity<ClaimTaskResponse> claimResp2 = restTemplate.postForEntity(
                baseUrl("/api/v1/tasks/claim"), new HttpEntity<>(claimReq, headers), ClaimTaskResponse.class);
        assertThat(claimResp2.getStatusCode()).isEqualTo(HttpStatus.NO_CONTENT);

        // Verify task 2 in DB was safely released back to QUEUED
        Task task2Db = taskRepository.findById(task2.getId()).orElseThrow();
        assertThat(task2Db.getStatus()).isEqualTo(TaskStatus.QUEUED);
        assertThat(task2Db.getWorkerId()).isNull();
        assertThat(task2Db.getLeaseId()).isNull();

        // 5. Wait for 1-second window to expire
        Thread.sleep(1200);

        // Reset queued_at for task 2 to be eligible
        jdbcTemplate.update("UPDATE tasks SET queued_at = NOW() - INTERVAL '1 second' WHERE id = ?", task2.getId());

        // 6. Claim task 2 in the new window -> 200 OK!
        ResponseEntity<ClaimTaskResponse> claimResp2Recovered = restTemplate.postForEntity(
                baseUrl("/api/v1/tasks/claim"), new HttpEntity<>(claimReq, headers), ClaimTaskResponse.class);
        assertThat(claimResp2Recovered.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(claimResp2Recovered.getBody()).isNotNull();
        assertThat(claimResp2Recovered.getBody().id()).isEqualTo(task2.getId());
        UUID leaseId2 = claimResp2Recovered.getBody().leaseId();

        // 7. Start task 2 -> 200 OK (status: RUNNING)
        StartTaskRequest startReq2 = new StartTaskRequest(leaseId2);
        ResponseEntity<TaskResponse> startResp2 = restTemplate.postForEntity(
                baseUrl("/api/v1/tasks/" + task2.getId() + "/start"),
                new HttpEntity<>(startReq2, headers), TaskResponse.class);
        assertThat(startResp2.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(startResp2.getBody()).isNotNull();
        assertThat(startResp2.getBody().status()).isEqualTo(TaskStatus.RUNNING.name());

        // 8. Complete task 2 -> 200 OK
        CompleteTaskRequest compReq2 = new CompleteTaskRequest(leaseId2, Map.of("taxCalculated", 220.0));
        ResponseEntity<TaskResponse> compResp2 = restTemplate.postForEntity(
                baseUrl("/api/v1/tasks/" + task2.getId() + "/complete"),
                new HttpEntity<>(compReq2, headers), TaskResponse.class);
        assertThat(compResp2.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(compResp2.getBody()).isNotNull();
        assertThat(compResp2.getBody().status()).isEqualTo(TaskStatus.SUCCEEDED.name());
    }

    @Test
    @DisplayName("AC2: Redis failure triggers fail-open behavior allowing all tasks to proceed without rate limiting")
    void redisFailureAllowsAllTasksToProceedFailOpen() {
        UUID workflowId = createWorkflow("fail-open-wf");
        UUID workerId = registerWorker("fail-open-worker");
        String rateLimitKey = "critical-service-" + System.nanoTime();

        // 4 tasks configured with strict limit = 1/sec
        Task t1 = createTask(workflowId, "failopen-task-1", 100, rateLimitKey, 1);
        Task t2 = createTask(workflowId, "failopen-task-2", 90, rateLimitKey, 1);
        Task t3 = createTask(workflowId, "failopen-task-3", 80, rateLimitKey, 1);
        Task t4 = createTask(workflowId, "failopen-task-4", 70, rateLimitKey, 1);

        // Create a DispatcherService backed by a broken Redis connection (port 59999 unreachable)
        RedisStandaloneConfiguration brokenConfig = new RedisStandaloneConfiguration("127.0.0.1", 59999);
        LettuceClientConfiguration clientConfig = LettuceClientConfiguration.builder()
                .commandTimeout(Duration.ofMillis(200))
                .build();
        LettuceConnectionFactory brokenFactory = new LettuceConnectionFactory(brokenConfig, clientConfig);
        brokenFactory.afterPropertiesSet();

        try {
            StringRedisTemplate brokenRedisTemplate = new StringRedisTemplate(brokenFactory);
            brokenRedisTemplate.afterPropertiesSet();

            RedisTokenBucketLimiter failOpenLimiter = new RedisTokenBucketLimiter(brokenRedisTemplate, noopRateLimiter);
            DispatcherService failOpenDispatcher = new DispatcherService(
                    skipLockedTaskQueue, taskRepository, attemptRepository,
                    deadLetterRepository, idempotencyService, objectMapper, failOpenLimiter
            );

            // In fail-open mode, ALL 4 tasks must be claimable in the same second without throttling!
            Optional<Task> claim1 = failOpenDispatcher.claimTask(workerId, List.of(TaskType.STANDARD));
            assertThat(claim1).isPresent();
            assertThat(claim1.get().getId()).isEqualTo(t1.getId());

            Optional<Task> claim2 = failOpenDispatcher.claimTask(workerId, List.of(TaskType.STANDARD));
            assertThat(claim2).isPresent();
            assertThat(claim2.get().getId()).isEqualTo(t2.getId());

            Optional<Task> claim3 = failOpenDispatcher.claimTask(workerId, List.of(TaskType.STANDARD));
            assertThat(claim3).isPresent();
            assertThat(claim3.get().getId()).isEqualTo(t3.getId());

            Optional<Task> claim4 = failOpenDispatcher.claimTask(workerId, List.of(TaskType.STANDARD));
            assertThat(claim4).isPresent();
            assertThat(claim4.get().getId()).isEqualTo(t4.getId());

        } finally {
            brokenFactory.destroy();
        }
    }

    @Test
    @DisplayName("AC3: Different rate limit keys are independent end-to-end via REST API")
    void differentRateLimitKeysAreIndependentEndToEnd() {
        UUID workflowId = createWorkflow("independent-keys-wf");
        UUID workerId = registerWorker("e2e-worker-independent");

        String keyAlpha = "service-alpha-" + System.nanoTime();
        String keyBeta = "service-beta-" + System.nanoTime();

        // 2 tasks under keyAlpha, 2 tasks under keyBeta (all limit = 1/sec)
        Task taskA1 = createTask(workflowId, "alpha-1", 100, keyAlpha, 1);
        Task taskB1 = createTask(workflowId, "beta-1", 100, keyBeta, 1);
        Task taskA2 = createTask(workflowId, "alpha-2", 80, keyAlpha, 1);
        Task taskB2 = createTask(workflowId, "beta-2", 80, keyBeta, 1);

        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        ClaimTaskRequest claimReq = new ClaimTaskRequest(workerId, List.of("STANDARD"));

        // 1. Claim task A1 -> 200 OK
        ResponseEntity<ClaimTaskResponse> respA1 = restTemplate.postForEntity(
                baseUrl("/api/v1/tasks/claim"), new HttpEntity<>(claimReq, headers), ClaimTaskResponse.class);
        assertThat(respA1.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(respA1.getBody()).isNotNull();
        assertThat(respA1.getBody().id()).isEqualTo(taskA1.getId());

        // 2. Claim task B1 in the exact same second -> 200 OK (independent token bucket!)
        ResponseEntity<ClaimTaskResponse> respB1 = restTemplate.postForEntity(
                baseUrl("/api/v1/tasks/claim"), new HttpEntity<>(claimReq, headers), ClaimTaskResponse.class);
        assertThat(respB1.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(respB1.getBody()).isNotNull();
        assertThat(respB1.getBody().id()).isEqualTo(taskB1.getId());

        // 3. Next claims for A2 and B2 exceed their respective 1/sec quotas -> both throttled with 204
        ResponseEntity<ClaimTaskResponse> respA2 = restTemplate.postForEntity(
                baseUrl("/api/v1/tasks/claim"), new HttpEntity<>(claimReq, headers), ClaimTaskResponse.class);
        assertThat(respA2.getStatusCode()).isEqualTo(HttpStatus.NO_CONTENT);

        Task taskA2Db = taskRepository.findById(taskA2.getId()).orElseThrow();
        assertThat(taskA2Db.getStatus()).isEqualTo(TaskStatus.QUEUED);

        ResponseEntity<ClaimTaskResponse> respB2 = restTemplate.postForEntity(
                baseUrl("/api/v1/tasks/claim"), new HttpEntity<>(claimReq, headers), ClaimTaskResponse.class);
        assertThat(respB2.getStatusCode()).isEqualTo(HttpStatus.NO_CONTENT);

        Task taskB2Db = taskRepository.findById(taskB2.getId()).orElseThrow();
        assertThat(taskB2Db.getStatus()).isEqualTo(TaskStatus.QUEUED);
    }

    @Test
    @DisplayName("Mixed workload dispatching: unrestricted tasks proceed while rate-limited tasks throttle")
    void mixedWorkloadDispatching() {
        UUID workflowId = createWorkflow("mixed-workload-wf");
        UUID workerId = registerWorker("e2e-worker-mixed");
        String rateLimitKey = "throttled-external-" + System.nanoTime();

        // 2 rate-limited tasks (limit = 1/sec), priority 100
        Task rl1 = createTask(workflowId, "rl-1", 100, rateLimitKey, 1);
        Task rl2 = createTask(workflowId, "rl-2", 100, rateLimitKey, 1);

        // 3 unrestricted tasks, priority 50
        Task un1 = createTask(workflowId, "un-1", 50, null, null);
        Task un2 = createTask(workflowId, "un-2", 50, null, null);
        Task un3 = createTask(workflowId, "un-3", 50, null, null);

        // 1. Claim rl1 -> succeeds
        Optional<Task> claim1 = dispatcherService.claimTask(workerId, List.of(TaskType.STANDARD));
        assertThat(claim1).isPresent();
        assertThat(claim1.get().getId()).isEqualTo(rl1.getId());

        // 2. Claim rl2 -> throttled by rate limit, returns empty
        Optional<Task> claim2 = dispatcherService.claimTask(workerId, List.of(TaskType.STANDARD));
        assertThat(claim2).isEmpty();
        Task rl2Db = taskRepository.findById(rl2.getId()).orElseThrow();
        assertThat(rl2Db.getStatus()).isEqualTo(TaskStatus.QUEUED);

        // 3. Immediately claim all 3 unrestricted tasks without throttling
        Optional<Task> claimUn1 = dispatcherService.claimTask(workerId, List.of(TaskType.STANDARD));
        assertThat(claimUn1).isPresent();
        assertThat(claimUn1.get().getId()).isEqualTo(un1.getId());

        Optional<Task> claimUn2 = dispatcherService.claimTask(workerId, List.of(TaskType.STANDARD));
        assertThat(claimUn2).isPresent();
        assertThat(claimUn2.get().getId()).isEqualTo(un2.getId());

        Optional<Task> claimUn3 = dispatcherService.claimTask(workerId, List.of(TaskType.STANDARD));
        assertThat(claimUn3).isPresent();
        assertThat(claimUn3.get().getId()).isEqualTo(un3.getId());
    }
}
