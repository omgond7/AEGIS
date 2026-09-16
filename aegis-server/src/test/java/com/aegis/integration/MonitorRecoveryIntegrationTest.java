package com.aegis.integration;

import com.aegis.dto.request.ClaimTaskRequest;
import com.aegis.dto.request.CompleteTaskRequest;
import com.aegis.dto.request.RegisterWorkerRequest;
import com.aegis.dto.request.StartTaskRequest;
import com.aegis.dto.response.*;
import com.aegis.engine.MonitorEngine;
import com.aegis.model.enums.TaskStatus;
import com.aegis.model.enums.WorkerStatus;
import com.aegis.repository.TaskRepository;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.*;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class MonitorRecoveryIntegrationTest extends BaseIntegrationTest {

    @Autowired
    private MonitorEngine monitorEngine;

    @Autowired
    private TaskRepository taskRepository;

    private UUID createAndStartWorkflow(String name, List<Map<String, Object>> tasks) {
        Map<String, Object> workflowRequest = Map.of(
                "name", name,
                "priority", 10,
                "tasks", tasks
        );

        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        HttpEntity<Map<String, Object>> entity = new HttpEntity<>(workflowRequest, headers);

        ResponseEntity<WorkflowDetailResponse> createResp = restTemplate.postForEntity(
                baseUrl("/api/v1/workflows"), entity, WorkflowDetailResponse.class);
        assertThat(createResp.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        UUID workflowId = createResp.getBody().workflow().id();

        ResponseEntity<WorkflowResponse> startResp = restTemplate.postForEntity(
                baseUrl("/api/v1/workflows/" + workflowId + "/start"), null, WorkflowResponse.class);
        assertThat(startResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(startResp.getBody().status()).isEqualTo("RUNNING");

        return workflowId;
    }

    private WorkerResponse registerWorker(String name, int concurrency) {
        RegisterWorkerRequest request = new RegisterWorkerRequest(name, List.of("STANDARD"), concurrency);
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        HttpEntity<RegisterWorkerRequest> entity = new HttpEntity<>(request, headers);

        ResponseEntity<WorkerResponse> resp = restTemplate.postForEntity(
                baseUrl("/api/v1/workers/register"), entity, WorkerResponse.class);
        assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        return resp.getBody();
    }

    private ResponseEntity<ClaimTaskResponse> tryClaimTask(UUID workerId) {
        ClaimTaskRequest req = new ClaimTaskRequest(workerId, List.of("STANDARD"));
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        HttpEntity<ClaimTaskRequest> entity = new HttpEntity<>(req, headers);

        return restTemplate.postForEntity(
                baseUrl("/api/v1/tasks/claim"), entity, ClaimTaskResponse.class);
    }

    private ClaimTaskResponse claimTask(UUID workerId) {
        ResponseEntity<ClaimTaskResponse> resp = tryClaimTask(workerId);
        assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.OK);
        return resp.getBody();
    }

    private void startTask(UUID taskId, UUID leaseId) {
        StartTaskRequest req = new StartTaskRequest(leaseId);
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        HttpEntity<StartTaskRequest> entity = new HttpEntity<>(req, headers);

        ResponseEntity<TaskResponse> resp = restTemplate.postForEntity(
                baseUrl("/api/v1/tasks/" + taskId + "/start"), entity, TaskResponse.class);
        assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(resp.getBody().status()).isEqualTo("RUNNING");
    }

    @Test
    @DisplayName("Full recovery scenario: worker crash -> monitor reclaims -> new worker completes")
    void workerCrashMonitorReclaimsNewWorkerCompletes() {
        // 1. Create and start workflow with 1 task
        UUID workflowId = createAndStartWorkflow("e2e-crash-wf", List.of(
                Map.of("name", "crash-task-1", "type", "STANDARD", "priority", 10, "max_retries", 3)
        ));

        // 2. Register Worker 1
        WorkerResponse worker1 = registerWorker("crashed-worker-1", 4);

        // 3. Worker 1 claims and starts the task
        ClaimTaskResponse claim1 = claimTask(worker1.id());
        assertThat(claim1).isNotNull();
        UUID taskId = claim1.id();
        UUID lease1 = claim1.leaseId();
        assertThat(claim1.leaseVersion()).isEqualTo(1);
        startTask(taskId, lease1);

        // 4. Simulate Worker 1 crash:
        // - Worker 1 stops heartbeating (aged 90s past threshold)
        // - Task lease expires in the past
        jdbcTemplate.update("UPDATE workers SET last_heartbeat_at = NOW() - INTERVAL '90 seconds' WHERE id = ?", worker1.id());
        jdbcTemplate.update("UPDATE tasks SET lease_expires_at = NOW() - INTERVAL '15 seconds' WHERE id = ?", taskId);

        // 5. Monitor executes periodic tick
        monitorEngine.tick();

        // 6. Verify Worker 1 is marked OFFLINE in DB and API
        ResponseEntity<WorkerResponse> w1Resp = restTemplate.getForEntity(
                baseUrl("/api/v1/workers/" + worker1.id()), WorkerResponse.class);
        assertThat(w1Resp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(w1Resp.getBody().status()).isEqualTo(WorkerStatus.OFFLINE.name());

        // 7. Verify Task is reclaimed to QUEUED with incremented lease_version
        ResponseEntity<TaskResponse> taskResp = restTemplate.getForEntity(
                baseUrl("/api/v1/tasks/" + taskId), TaskResponse.class);
        assertThat(taskResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(taskResp.getBody().status()).isEqualTo(TaskStatus.QUEUED.name());

        var dbTask = taskRepository.findById(taskId).orElseThrow();
        assertThat(dbTask.getLeaseId()).isNull();
        assertThat(dbTask.getWorkerId()).isNull();
        assertThat(dbTask.getLeaseVersion()).isEqualTo(2);
        assertThat(dbTask.getRetryCount()).isEqualTo(1);

        // 8. Register Worker 2 as active replacement
        WorkerResponse worker2 = registerWorker("active-worker-2", 4);

        // 9. Worker 2 claims the reclaimed task
        ClaimTaskResponse claim2 = claimTask(worker2.id());
        assertThat(claim2).isNotNull();
        assertThat(claim2.id()).isEqualTo(taskId);
        UUID lease2 = claim2.leaseId();
        assertThat(lease2).isNotEqualTo(lease1);
        assertThat(claim2.leaseVersion()).isEqualTo(3);

        // 10. Worker 2 starts the task
        startTask(taskId, lease2);

        // 11. Crashed Worker 1 (zombie) wakes up and attempts to complete with stale lease1 -> 409 Conflict
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        CompleteTaskRequest staleComplete = new CompleteTaskRequest(lease1, Map.of("data", "zombie"));
        ResponseEntity<ErrorResponse> staleResp = restTemplate.postForEntity(
                baseUrl("/api/v1/tasks/" + taskId + "/complete"),
                new HttpEntity<>(staleComplete, headers),
                ErrorResponse.class);
        assertThat(staleResp.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(staleResp.getBody().code()).isEqualTo("LEASE_EXPIRED");

        // 12. Worker 2 completes task with valid lease2 -> 200 OK
        CompleteTaskRequest validComplete = new CompleteTaskRequest(lease2, Map.of("processed", 100, "status", "success"));
        ResponseEntity<TaskResponse> validResp = restTemplate.postForEntity(
                baseUrl("/api/v1/tasks/" + taskId + "/complete"),
                new HttpEntity<>(validComplete, headers),
                TaskResponse.class);
        assertThat(validResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(validResp.getBody().status()).isEqualTo(TaskStatus.SUCCEEDED.name());

        // 13. Verify task final state
        ResponseEntity<TaskResponse> finalTaskResp = restTemplate.getForEntity(
                baseUrl("/api/v1/tasks/" + taskId), TaskResponse.class);
        assertThat(finalTaskResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(finalTaskResp.getBody().status()).isEqualTo("SUCCEEDED");
        assertThat(finalTaskResp.getBody().result()).containsEntry("processed", 100);
    }

    @Test
    @DisplayName("Multiple tasks crash recovery: crashed worker holding multiple tasks is recovered by monitor and finished by new worker")
    void multipleTasksReclaimedAndProcessedByNewWorker() {
        // 1. Create workflow with 3 tasks
        UUID workflowId = createAndStartWorkflow("multi-task-crash-wf", List.of(
                Map.of("name", "multi-t1", "type", "STANDARD", "priority", 10),
                Map.of("name", "multi-t2", "type", "STANDARD", "priority", 10),
                Map.of("name", "multi-t3", "type", "STANDARD", "priority", 10)
        ));

        // 2. Register Worker 1 with concurrency 5
        WorkerResponse worker1 = registerWorker("multi-worker-1", 5);

        // 3. Worker 1 claims all 3 tasks
        ClaimTaskResponse c1 = claimTask(worker1.id());
        ClaimTaskResponse c2 = claimTask(worker1.id());
        ClaimTaskResponse c3 = claimTask(worker1.id());
        assertThat(c1).isNotNull();
        assertThat(c2).isNotNull();
        assertThat(c3).isNotNull();

        startTask(c1.id(), c1.leaseId());
        startTask(c2.id(), c2.leaseId());
        startTask(c3.id(), c3.leaseId());

        // 4. Worker 1 crashes; expire worker heartbeat and all 3 task leases
        jdbcTemplate.update("UPDATE workers SET last_heartbeat_at = NOW() - INTERVAL '100 seconds' WHERE id = ?", worker1.id());
        jdbcTemplate.update("UPDATE tasks SET lease_expires_at = NOW() - INTERVAL '20 seconds' WHERE workflow_id = ?", workflowId);

        // 5. Monitor sweep runs
        monitorEngine.tick();

        // 6. Verify Worker 1 is OFFLINE
        ResponseEntity<WorkerResponse> w1Check = restTemplate.getForEntity(
                baseUrl("/api/v1/workers/" + worker1.id()), WorkerResponse.class);
        assertThat(w1Check.getBody().status()).isEqualTo("OFFLINE");

        // 7. Verify all 3 tasks are back to QUEUED
        for (UUID tId : List.of(c1.id(), c2.id(), c3.id())) {
            ResponseEntity<TaskResponse> tResp = restTemplate.getForEntity(baseUrl("/api/v1/tasks/" + tId), TaskResponse.class);
            assertThat(tResp.getBody().status()).isEqualTo("QUEUED");
        }

        // 8. Register Worker 2
        WorkerResponse worker2 = registerWorker("multi-worker-2", 5);

        // 9. Worker 2 claims, starts, and completes all 3 tasks
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);

        for (int i = 0; i < 3; i++) {
            ClaimTaskResponse claimed = claimTask(worker2.id());
            assertThat(claimed).isNotNull();
            startTask(claimed.id(), claimed.leaseId());

            CompleteTaskRequest comp = new CompleteTaskRequest(claimed.leaseId(), Map.of("step", i));
            ResponseEntity<TaskResponse> compResp = restTemplate.postForEntity(
                    baseUrl("/api/v1/tasks/" + claimed.id() + "/complete"),
                    new HttpEntity<>(comp, headers),
                    TaskResponse.class);
            assertThat(compResp.getStatusCode()).isEqualTo(HttpStatus.OK);
            assertThat(compResp.getBody().status()).isEqualTo("SUCCEEDED");
        }
    }

    @Test
    @DisplayName("Repeated worker crashes exceeding retries transitions task to DEAD_LETTERED")
    void crashedWorkerExceedingRetriesTransitionsToDeadLetter() {
        // 1. Create workflow with task having max_retries = 1
        UUID workflowId = createAndStartWorkflow("dlq-crash-wf", List.of(
                Map.of("name", "dlq-task-1", "type", "STANDARD", "priority", 10, "max_retries", 1)
        ));

        // 2. Worker 1 claims, starts, and crashes
        WorkerResponse worker1 = registerWorker("flaky-w1", 2);
        ClaimTaskResponse c1 = claimTask(worker1.id());
        assertThat(c1).isNotNull();
        UUID taskId = c1.id();
        startTask(taskId, c1.leaseId());

        // First crash
        jdbcTemplate.update("UPDATE workers SET last_heartbeat_at = NOW() - INTERVAL '90 seconds' WHERE id = ?", worker1.id());
        jdbcTemplate.update("UPDATE tasks SET lease_expires_at = NOW() - INTERVAL '10 seconds' WHERE id = ?", taskId);
        monitorEngine.tick();

        // Verify task re-queued with retry_count = 1
        var intermediateTask = taskRepository.findById(taskId).orElseThrow();
        assertThat(intermediateTask.getStatus()).isEqualTo(TaskStatus.QUEUED);
        assertThat(intermediateTask.getRetryCount()).isEqualTo(1);

        // 3. Worker 2 claims, starts, and crashes
        WorkerResponse worker2 = registerWorker("flaky-w2", 2);
        ClaimTaskResponse c2 = claimTask(worker2.id());
        assertThat(c2).isNotNull();
        startTask(taskId, c2.leaseId());

        // Second crash: expires lease again
        jdbcTemplate.update("UPDATE workers SET last_heartbeat_at = NOW() - INTERVAL '90 seconds' WHERE id = ?", worker2.id());
        jdbcTemplate.update("UPDATE tasks SET lease_expires_at = NOW() - INTERVAL '10 seconds' WHERE id = ?", taskId);
        monitorEngine.tick();

        // 4. Verify task is now DEAD_LETTERED because retry_count (1) >= max_retries (1)
        var dlqTask = taskRepository.findById(taskId).orElseThrow();
        assertThat(dlqTask.getStatus()).isEqualTo(TaskStatus.DEAD_LETTERED);
        assertThat(dlqTask.getErrorMessage()).containsIgnoringCase("max retries");

        // Verify DLQ entry exists
        Integer dlqCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM dead_letter_queue WHERE task_id = ?", Integer.class, taskId);
        assertThat(dlqCount).isEqualTo(1);

        // 5. Worker 3 attempts to claim -> returns 204 NO_CONTENT because task is DEAD_LETTERED
        WorkerResponse worker3 = registerWorker("healthy-w3", 2);
        ResponseEntity<ClaimTaskResponse> c3Resp = tryClaimTask(worker3.id());
        assertThat(c3Resp.getStatusCode()).isEqualTo(HttpStatus.NO_CONTENT);
    }
}
