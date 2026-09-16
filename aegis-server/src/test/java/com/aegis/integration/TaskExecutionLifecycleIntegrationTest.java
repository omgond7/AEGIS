package com.aegis.integration;

import com.aegis.dto.request.*;
import com.aegis.dto.response.*;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.*;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class TaskExecutionLifecycleIntegrationTest extends BaseIntegrationTest {

    @Test
    @DisplayName("Full lifecycle end-to-end: create -> start -> claim -> start task -> complete -> verify SUCCEEDED")
    void shouldExecuteFullTaskLifecycleEndToEnd() {
        // 1. Create Workflow
        String workflowJson = """
            {
              "name": "e2e-workflow",
              "priority": 10,
              "tasks": [
                {"name": "process-data", "type": "STANDARD", "priority": 10}
              ]
            }
            """;

        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);

        ResponseEntity<WorkflowDetailResponse> createWfResp = restTemplate.postForEntity(
                baseUrl("/api/v1/workflows"), new HttpEntity<>(workflowJson, headers), WorkflowDetailResponse.class);
        assertThat(createWfResp.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        UUID workflowId = createWfResp.getBody().workflow().id();
        UUID taskId = createWfResp.getBody().tasks().get(0).id();

        // 2. Start Workflow
        ResponseEntity<WorkflowResponse> startWfResp = restTemplate.postForEntity(
                baseUrl("/api/v1/workflows/" + workflowId + "/start"), null, WorkflowResponse.class);
        assertThat(startWfResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(startWfResp.getBody().status()).isEqualTo("RUNNING");

        // Verify task is QUEUED
        ResponseEntity<TaskResponse> queuedTaskResp = restTemplate.getForEntity(
                baseUrl("/api/v1/tasks/" + taskId), TaskResponse.class);
        assertThat(queuedTaskResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(queuedTaskResp.getBody().status()).isEqualTo("QUEUED");

        // 3. Register Worker
        String workerJson = """
            {
              "name": "e2e-worker",
              "capabilities": ["STANDARD"],
              "max_concurrency": 8
            }
            """;
        ResponseEntity<WorkerResponse> workerResp = restTemplate.postForEntity(
                baseUrl("/api/v1/workers/register"), new HttpEntity<>(workerJson, headers), WorkerResponse.class);
        assertThat(workerResp.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        UUID workerId = workerResp.getBody().id();

        // 4. Claim Task
        ClaimTaskRequest claimReq = new ClaimTaskRequest(workerId, List.of("STANDARD"));
        ResponseEntity<ClaimTaskResponse> claimResp = restTemplate.postForEntity(
                baseUrl("/api/v1/tasks/claim"), new HttpEntity<>(claimReq, headers), ClaimTaskResponse.class);
        assertThat(claimResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        ClaimTaskResponse claimBody = claimResp.getBody();
        assertThat(claimBody).isNotNull();
        assertThat(claimBody.id()).isEqualTo(taskId);
        assertThat(claimBody.status()).isEqualTo("LEASED");
        UUID leaseId = claimBody.leaseId();
        assertThat(leaseId).isNotNull();

        // 5. Start Task
        StartTaskRequest startTaskReq = new StartTaskRequest(leaseId);
        ResponseEntity<TaskResponse> startTaskResp = restTemplate.postForEntity(
                baseUrl("/api/v1/tasks/" + taskId + "/start"), new HttpEntity<>(startTaskReq, headers), TaskResponse.class);
        assertThat(startTaskResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(startTaskResp.getBody().status()).isEqualTo("RUNNING");

        // 6. Heartbeat Task
        HeartbeatTaskRequest hbReq = new HeartbeatTaskRequest(leaseId);
        ResponseEntity<HeartbeatResponse> hbResp = restTemplate.postForEntity(
                baseUrl("/api/v1/tasks/" + taskId + "/heartbeat"), new HttpEntity<>(hbReq, headers), HeartbeatResponse.class);
        assertThat(hbResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(hbResp.getBody().cancelled()).isFalse();

        // 7. Complete Task
        CompleteTaskRequest completeReq = new CompleteTaskRequest(leaseId, Map.of("processed_records", 500, "status", "ok"));
        ResponseEntity<TaskResponse> completeResp = restTemplate.postForEntity(
                baseUrl("/api/v1/tasks/" + taskId + "/complete"), new HttpEntity<>(completeReq, headers), TaskResponse.class);
        assertThat(completeResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(completeResp.getBody().status()).isEqualTo("SUCCEEDED");
        assertThat(completeResp.getBody().result()).containsEntry("processed_records", 500);

        // 8. Verify Attempts History
        ResponseEntity<List<TaskAttemptResponse>> attemptsResp = restTemplate.exchange(
                baseUrl("/api/v1/tasks/" + taskId + "/attempts"),
                HttpMethod.GET,
                null,
                new ParameterizedTypeReference<>() {});
        assertThat(attemptsResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        List<TaskAttemptResponse> attempts = attemptsResp.getBody();
        assertThat(attempts).hasSize(1);
        assertThat(attempts.get(0).status()).isEqualTo("SUCCEEDED");
        assertThat(attempts.get(0).attemptNumber()).isEqualTo(1);
    }

    @Test
    @DisplayName("Task failure lifecycle: claim -> start -> fail -> verify status FAILED and error details")
    void shouldExecuteTaskFailureLifecycle() {
        String workflowJson = """
            {
              "name": "fail-workflow",
              "priority": 10,
              "tasks": [
                {"name": "failing-task", "type": "STANDARD", "priority": 10}
              ]
            }
            """;

        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);

        ResponseEntity<WorkflowDetailResponse> createWfResp = restTemplate.postForEntity(
                baseUrl("/api/v1/workflows"), new HttpEntity<>(workflowJson, headers), WorkflowDetailResponse.class);
        UUID workflowId = createWfResp.getBody().workflow().id();
        UUID taskId = createWfResp.getBody().tasks().get(0).id();

        restTemplate.postForEntity(baseUrl("/api/v1/workflows/" + workflowId + "/start"), null, WorkflowResponse.class);

        ResponseEntity<WorkerResponse> workerResp = restTemplate.postForEntity(
                baseUrl("/api/v1/workers/register"), new HttpEntity<>("{\"name\": \"fail-worker\", \"max_concurrency\": 2}", headers), WorkerResponse.class);
        UUID workerId = workerResp.getBody().id();

        ClaimTaskRequest claimReq = new ClaimTaskRequest(workerId, List.of("STANDARD"));
        ResponseEntity<ClaimTaskResponse> claimResp = restTemplate.postForEntity(
                baseUrl("/api/v1/tasks/claim"), new HttpEntity<>(claimReq, headers), ClaimTaskResponse.class);
        UUID leaseId = claimResp.getBody().leaseId();

        restTemplate.postForEntity(
                baseUrl("/api/v1/tasks/" + taskId + "/start"), new HttpEntity<>(new StartTaskRequest(leaseId), headers), TaskResponse.class);

        // Fail task
        FailTaskRequest failReq = new FailTaskRequest(leaseId, "NullPointerException in downstream computation");
        ResponseEntity<TaskResponse> failResp = restTemplate.postForEntity(
                baseUrl("/api/v1/tasks/" + taskId + "/fail"), new HttpEntity<>(failReq, headers), TaskResponse.class);

        assertThat(failResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(failResp.getBody().status()).isEqualTo("QUEUED");
        assertThat(failResp.getBody().retryCount()).isEqualTo(1);
        assertThat(failResp.getBody().errorMessage()).isEqualTo("NullPointerException in downstream computation");

        // Verify attempt record
        ResponseEntity<List<TaskAttemptResponse>> attemptsResp = restTemplate.exchange(
                baseUrl("/api/v1/tasks/" + taskId + "/attempts"),
                HttpMethod.GET,
                null,
                new ParameterizedTypeReference<>() {});
        assertThat(attemptsResp.getBody()).hasSize(1);
        assertThat(attemptsResp.getBody().get(0).status()).isEqualTo("FAILED");
        assertThat(attemptsResp.getBody().get(0).errorMessage()).contains("NullPointerException");
    }

    @Test
    @DisplayName("Dead-letter queue integration: inspect and retry exhausted task")
    void shouldInspectAndRetryDeadLetterTask() {
        // Setup: Create workflow, task, and a DLQ record
        String workflowJson = """
            {"name": "dlq-wf", "priority": 1, "tasks": [{"name": "bad-task"}]}
            """;
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);

        ResponseEntity<WorkflowDetailResponse> createWfResp = restTemplate.postForEntity(
                baseUrl("/api/v1/workflows"), new HttpEntity<>(workflowJson, headers), WorkflowDetailResponse.class);
        UUID workflowId = createWfResp.getBody().workflow().id();
        UUID taskId = createWfResp.getBody().tasks().get(0).id();

        // Update task and workflow to FAILED directly
        jdbcTemplate.update("UPDATE tasks SET status = 'FAILED' WHERE id = ?", taskId);
        jdbcTemplate.update("UPDATE workflows SET status = 'FAILED' WHERE id = ?", workflowId);

        UUID dlqId = UUID.randomUUID();
        jdbcTemplate.update("""
            INSERT INTO dead_letter_queue (id, task_id, workflow_id, task_name, reason, last_error, total_attempts, dead_lettered_at)
            VALUES (?, ?, ?, 'bad-task', 'Max retries exhausted', 'Fatal computation error', 3, NOW())
            """, dlqId, taskId, workflowId);

        // 1. List dead letters
        ResponseEntity<List<DeadLetterResponse>> listResp = restTemplate.exchange(
                baseUrl("/api/v1/dead-letter"),
                HttpMethod.GET,
                null,
                new ParameterizedTypeReference<>() {});
        assertThat(listResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(listResp.getBody()).isNotEmpty();

        // 2. Get dead letter by ID
        ResponseEntity<DeadLetterResponse> getResp = restTemplate.getForEntity(
                baseUrl("/api/v1/dead-letter/" + dlqId), DeadLetterResponse.class);
        assertThat(getResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(getResp.getBody().reason()).isEqualTo("Max retries exhausted");

        // 3. Retry dead letter
        ResponseEntity<TaskResponse> retryResp = restTemplate.postForEntity(
                baseUrl("/api/v1/dead-letter/" + dlqId + "/retry"), null, TaskResponse.class);
        assertThat(retryResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(retryResp.getBody().status()).isEqualTo("QUEUED");
        assertThat(retryResp.getBody().retryCount()).isEqualTo(0);

        // Verify DLQ entry is deleted
        Integer dlqCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM dead_letter_queue WHERE id = ?", Integer.class, dlqId);
        assertThat(dlqCount).isEqualTo(0);

        // Verify workflow is restored to RUNNING
        String wfStatus = jdbcTemplate.queryForObject(
                "SELECT status FROM workflows WHERE id = ?", String.class, workflowId);
        assertThat(wfStatus).isEqualTo("RUNNING");
    }
}
