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
import com.aegis.model.Task;
import com.aegis.model.enums.TaskStatus;
import com.aegis.repository.TaskRepository;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class StaleCompletionIntegrationTest extends BaseIntegrationTest {

    @Autowired
    private MonitorEngine monitorEngine;

    @Autowired
    private TaskRepository taskRepository;

    private UUID createWorkflow(String name) {
        UUID workflowId = UUID.randomUUID();
        jdbcTemplate.update("""
            INSERT INTO workflows (id, name, status, priority, created_at, updated_at)
            VALUES (?, ?, 'RUNNING', 10, NOW(), NOW())
            """, workflowId, name);
        return workflowId;
    }

    private UUID createQueuedTask(UUID workflowId, String name) {
        UUID taskId = UUID.randomUUID();
        jdbcTemplate.update("""
            INSERT INTO tasks (id, workflow_id, name, type, status, priority, max_retries, retry_count,
                               timeout_seconds, heartbeat_timeout_seconds, lease_version, created_at, updated_at)
            VALUES (?, ?, ?, 'STANDARD', 'QUEUED', 10, 3, 0, 60, 30, 0, NOW(), NOW())
            """, taskId, workflowId, name);
        return taskId;
    }

    private UUID registerWorker(String name) {
        RegisterWorkerRequest request = new RegisterWorkerRequest(name, List.of("STANDARD"), 5);
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        HttpEntity<RegisterWorkerRequest> entity = new HttpEntity<>(request, headers);

        ResponseEntity<WorkerResponse> response = restTemplate.postForEntity(
                baseUrl("/api/v1/workers/register"), entity, WorkerResponse.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(response.getBody()).isNotNull();
        return response.getBody().id();
    }

    private ClaimTaskResponse claimTask(UUID workerId) {
        ClaimTaskRequest request = new ClaimTaskRequest(workerId, List.of("STANDARD"));
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        HttpEntity<ClaimTaskRequest> entity = new HttpEntity<>(request, headers);

        ResponseEntity<ClaimTaskResponse> response = restTemplate.postForEntity(
                baseUrl("/api/v1/tasks/claim"), entity, ClaimTaskResponse.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getBody()).isNotNull();
        return response.getBody();
    }

    private void startTask(UUID taskId, UUID leaseId) {
        StartTaskRequest request = new StartTaskRequest(leaseId);
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        HttpEntity<StartTaskRequest> entity = new HttpEntity<>(request, headers);

        ResponseEntity<TaskResponse> response = restTemplate.postForEntity(
                baseUrl("/api/v1/tasks/" + taskId + "/start"), entity, TaskResponse.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getBody()).isNotNull();
        assertThat(response.getBody().status()).isEqualTo("RUNNING");
    }

    @Test
    @DisplayName("TASK-031: Stale lease_id returns 409 Conflict, active lease_id completes with 200 OK")
    void staleCompletionWorkflowViaApi() {
        UUID workflowId = createWorkflow("stale-completion-wf");
        UUID taskId = createQueuedTask(workflowId, "task-stale-test");

        // 1. Worker-1 registers, claims, and starts task (lease_id = X)
        UUID worker1Id = registerWorker("worker-1");
        ClaimTaskResponse worker1Claim = claimTask(worker1Id);
        assertThat(worker1Claim.id()).isEqualTo(taskId);
        UUID leaseIdX = worker1Claim.leaseId();
        assertThat(leaseIdX).isNotNull();
        startTask(taskId, leaseIdX);

        // 2. Simulate lease expiration and monitor recovery (new lease_version)
        jdbcTemplate.update("UPDATE tasks SET lease_expires_at = NOW() - INTERVAL '5 seconds' WHERE id = ?", taskId);
        monitorEngine.tick();

        Task reclaimedTask = taskRepository.findById(taskId).orElseThrow();
        assertThat(reclaimedTask.getStatus()).isEqualTo(TaskStatus.QUEUED);
        assertThat(reclaimedTask.getLeaseId()).isNull();
        assertThat(reclaimedTask.getWorkerId()).isNull();
        assertThat(reclaimedTask.getLeaseVersion()).isGreaterThanOrEqualTo(2);

        // 3. Worker-2 registers, claims, and starts task (lease_id = Y)
        UUID worker2Id = registerWorker("worker-2");
        ClaimTaskResponse worker2Claim = claimTask(worker2Id);
        assertThat(worker2Claim.id()).isEqualTo(taskId);
        UUID leaseIdY = worker2Claim.leaseId();
        assertThat(leaseIdY).isNotNull().isNotEqualTo(leaseIdX);
        startTask(taskId, leaseIdY);

        // 4. Worker-1 tries to complete with stale lease_id = X -> 409 Conflict
        CompleteTaskRequest staleCompleteReq = new CompleteTaskRequest(leaseIdX, Map.of("worker", "1", "data", "stale"));
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        HttpEntity<CompleteTaskRequest> staleEntity = new HttpEntity<>(staleCompleteReq, headers);

        ResponseEntity<ErrorResponse> staleResponse = restTemplate.postForEntity(
                baseUrl("/api/v1/tasks/" + taskId + "/complete"), staleEntity, ErrorResponse.class);

        assertThat(staleResponse.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(staleResponse.getBody()).isNotNull();
        assertThat(staleResponse.getBody().code()).isEqualTo("LEASE_EXPIRED");

        // Verify task in DB remains RUNNING for Worker-2
        Task taskAfterStaleAttempt = taskRepository.findById(taskId).orElseThrow();
        assertThat(taskAfterStaleAttempt.getStatus()).isEqualTo(TaskStatus.RUNNING);
        assertThat(taskAfterStaleAttempt.getWorkerId()).isEqualTo(worker2Id);
        assertThat(taskAfterStaleAttempt.getLeaseId()).isEqualTo(leaseIdY);

        // 5. Worker-2 completes with current lease_id = Y -> 200 OK
        CompleteTaskRequest validCompleteReq = new CompleteTaskRequest(leaseIdY, Map.of("worker", "2", "data", "success"));
        HttpEntity<CompleteTaskRequest> validEntity = new HttpEntity<>(validCompleteReq, headers);

        ResponseEntity<TaskResponse> validResponse = restTemplate.postForEntity(
                baseUrl("/api/v1/tasks/" + taskId + "/complete"), validEntity, TaskResponse.class);

        assertThat(validResponse.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(validResponse.getBody()).isNotNull();
        assertThat(validResponse.getBody().status()).isEqualTo("SUCCEEDED");
        assertThat(validResponse.getBody().result()).containsEntry("worker", "2");

        // Verify task in DB is SUCCEEDED
        Task finalTask = taskRepository.findById(taskId).orElseThrow();
        assertThat(finalTask.getStatus()).isEqualTo(TaskStatus.SUCCEEDED);
        assertThat(finalTask.getResult()).containsEntry("worker", "2");
        assertThat(finalTask.getCompletedAt()).isNotNull();
    }

    @Test
    @DisplayName("Stale fail and heartbeat requests return 409 Conflict")
    void staleFailAndHeartbeatRejection() {
        UUID workflowId = createWorkflow("stale-fail-hb-wf");
        UUID taskId = createQueuedTask(workflowId, "task-fail-hb-test");

        // Worker-1 claims and starts task (lease_id = X)
        UUID worker1Id = registerWorker("worker-fail-1");
        ClaimTaskResponse worker1Claim = claimTask(worker1Id);
        UUID leaseIdX = worker1Claim.leaseId();
        startTask(taskId, leaseIdX);

        // Expire lease and recover
        jdbcTemplate.update("UPDATE tasks SET lease_expires_at = NOW() - INTERVAL '5 seconds' WHERE id = ?", taskId);
        monitorEngine.tick();

        // Worker-2 claims and starts task (lease_id = Y)
        UUID worker2Id = registerWorker("worker-fail-2");
        ClaimTaskResponse worker2Claim = claimTask(worker2Id);
        UUID leaseIdY = worker2Claim.leaseId();
        startTask(taskId, leaseIdY);

        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);

        // Worker-1 tries to fail task with stale lease_id = X -> 409 Conflict
        FailTaskRequest staleFailReq = new FailTaskRequest(leaseIdX, "Worker 1 failure message");
        HttpEntity<FailTaskRequest> failEntity = new HttpEntity<>(staleFailReq, headers);
        ResponseEntity<ErrorResponse> failResponse = restTemplate.postForEntity(
                baseUrl("/api/v1/tasks/" + taskId + "/fail"), failEntity, ErrorResponse.class);

        assertThat(failResponse.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(failResponse.getBody()).isNotNull();
        assertThat(failResponse.getBody().code()).isEqualTo("LEASE_EXPIRED");

        // Worker-1 tries to heartbeat task with stale lease_id = X -> 409 Conflict
        HeartbeatTaskRequest staleHbReq = new HeartbeatTaskRequest(leaseIdX);
        HttpEntity<HeartbeatTaskRequest> hbEntity = new HttpEntity<>(staleHbReq, headers);
        ResponseEntity<ErrorResponse> hbResponse = restTemplate.postForEntity(
                baseUrl("/api/v1/tasks/" + taskId + "/heartbeat"), hbEntity, ErrorResponse.class);

        assertThat(hbResponse.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(hbResponse.getBody()).isNotNull();
        assertThat(hbResponse.getBody().code()).isEqualTo("LEASE_EXPIRED");

        // Task still RUNNING for Worker-2
        Task currentTask = taskRepository.findById(taskId).orElseThrow();
        assertThat(currentTask.getStatus()).isEqualTo(TaskStatus.RUNNING);
        assertThat(currentTask.getLeaseId()).isEqualTo(leaseIdY);
    }

    @Test
    @DisplayName("Terminal SUCCEEDED task rejects subsequent completion attempts with 409 Conflict")
    void completedTaskRejectsSubsequentCompletions() {
        UUID workflowId = createWorkflow("terminal-rejection-wf");
        UUID taskId = createQueuedTask(workflowId, "task-terminal-test");

        UUID workerId = registerWorker("worker-terminal");
        ClaimTaskResponse claim = claimTask(workerId);
        UUID leaseId = claim.leaseId();
        startTask(taskId, leaseId);

        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        CompleteTaskRequest completeReq = new CompleteTaskRequest(leaseId, Map.of("status", "done"));
        HttpEntity<CompleteTaskRequest> entity = new HttpEntity<>(completeReq, headers);

        // First completion succeeds
        ResponseEntity<TaskResponse> firstResponse = restTemplate.postForEntity(
                baseUrl("/api/v1/tasks/" + taskId + "/complete"), entity, TaskResponse.class);
        assertThat(firstResponse.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(firstResponse.getBody()).isNotNull();
        assertThat(firstResponse.getBody().status()).isEqualTo("SUCCEEDED");

        // Second completion with same lease_id must fail with 409 Conflict
        ResponseEntity<ErrorResponse> secondResponse = restTemplate.postForEntity(
                baseUrl("/api/v1/tasks/" + taskId + "/complete"), entity, ErrorResponse.class);
        assertThat(secondResponse.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
    }
}
