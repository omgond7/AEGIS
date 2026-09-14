package com.aegis.integration;

import com.aegis.dto.response.ErrorResponse;
import com.aegis.dto.response.WorkflowDetailResponse;
import com.aegis.dto.response.WorkflowResponse;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.*;

import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class WorkflowApiIntegrationTest extends BaseIntegrationTest {

    @Test
    @DisplayName("Create workflow -> 201 Created with persisted database state")
    void shouldCreateWorkflowSuccessfully() {
        String requestJson = """
            {
              "name": "integration-etl",
              "description": "Integration test ETL pipeline",
              "priority": 15,
              "tasks": [
                {"name": "extract", "type": "STANDARD"},
                {"name": "transform", "type": "STANDARD", "depends_on": ["extract"]},
                {"name": "load", "type": "STANDARD", "depends_on": ["transform"]}
              ]
            }
            """;

        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        HttpEntity<String> entity = new HttpEntity<>(requestJson, headers);

        ResponseEntity<WorkflowDetailResponse> response = restTemplate.postForEntity(
                baseUrl("/api/v1/workflows"), entity, WorkflowDetailResponse.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        WorkflowDetailResponse body = response.getBody();
        assertThat(body).isNotNull();
        assertThat(body.workflow().id()).isNotNull();
        assertThat(body.workflow().name()).isEqualTo("integration-etl");
        assertThat(body.workflow().status()).isEqualTo("CREATED");
        assertThat(body.workflow().totalTasks()).isEqualTo(3);
        assertThat(body.tasks()).hasSize(3);

        UUID workflowId = body.workflow().id();
        Integer dbTaskCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM tasks WHERE workflow_id = ?", Integer.class, workflowId);
        assertThat(dbTaskCount).isEqualTo(3);

        Integer dbDepCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM task_dependencies td JOIN tasks t ON td.task_id = t.id WHERE t.workflow_id = ?",
                Integer.class, workflowId);
        assertThat(dbDepCount).isEqualTo(2);
    }

    @Test
    @DisplayName("Create workflow with invalid data -> 400 Bad Request")
    void shouldRejectInvalidWorkflow() {
        String invalidJson = """
            {
              "name": "",
              "priority": 150,
              "tasks": []
            }
            """;

        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        HttpEntity<String> entity = new HttpEntity<>(invalidJson, headers);

        ResponseEntity<ErrorResponse> response = restTemplate.postForEntity(
                baseUrl("/api/v1/workflows"), entity, ErrorResponse.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        ErrorResponse error = response.getBody();
        assertThat(error).isNotNull();
        assertThat(error.code()).isEqualTo("VALIDATION_ERROR");
        assertThat(error.details()).isNotNull();
    }

    @Test
    @DisplayName("Start workflow -> transitions workflow to RUNNING and root tasks become QUEUED")
    void shouldStartWorkflowAndEnqueueRootTasks() {
        String requestJson = """
            {
              "name": "start-pipeline",
              "priority": 5,
              "tasks": [
                {"name": "root-1"},
                {"name": "child-1", "depends_on": ["root-1"]}
              ]
            }
            """;

        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        HttpEntity<String> entity = new HttpEntity<>(requestJson, headers);

        ResponseEntity<WorkflowDetailResponse> createResp = restTemplate.postForEntity(
                baseUrl("/api/v1/workflows"), entity, WorkflowDetailResponse.class);
        assertThat(createResp.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        UUID workflowId = createResp.getBody().workflow().id();

        ResponseEntity<WorkflowResponse> startResp = restTemplate.postForEntity(
                baseUrl("/api/v1/workflows/" + workflowId + "/start"), null, WorkflowResponse.class);

        assertThat(startResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(startResp.getBody().status()).isEqualTo("RUNNING");

        // Verify root-1 is QUEUED and child-1 is PENDING
        String rootStatus = jdbcTemplate.queryForObject(
                "SELECT status FROM tasks WHERE workflow_id = ? AND name = 'root-1'", String.class, workflowId);
        assertThat(rootStatus).isEqualTo("QUEUED");

        String childStatus = jdbcTemplate.queryForObject(
                "SELECT status FROM tasks WHERE workflow_id = ? AND name = 'child-1'", String.class, workflowId);
        assertThat(childStatus).isEqualTo("PENDING");
    }

    @Test
    @DisplayName("Cancel workflow -> non-terminal tasks become CANCELLED")
    void shouldCancelWorkflowAndTasks() {
        String requestJson = """
            {
              "name": "cancel-pipeline",
              "priority": 5,
              "tasks": [
                {"name": "step-1"},
                {"name": "step-2", "depends_on": ["step-1"]}
              ]
            }
            """;

        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        HttpEntity<String> entity = new HttpEntity<>(requestJson, headers);

        ResponseEntity<WorkflowDetailResponse> createResp = restTemplate.postForEntity(
                baseUrl("/api/v1/workflows"), entity, WorkflowDetailResponse.class);
        UUID workflowId = createResp.getBody().workflow().id();

        restTemplate.postForEntity(baseUrl("/api/v1/workflows/" + workflowId + "/start"), null, WorkflowResponse.class);

        ResponseEntity<WorkflowResponse> cancelResp = restTemplate.postForEntity(
                baseUrl("/api/v1/workflows/" + workflowId + "/cancel"), null, WorkflowResponse.class);

        assertThat(cancelResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(cancelResp.getBody().status()).isEqualTo("CANCELLED");

        List<String> taskStatuses = jdbcTemplate.queryForList(
                "SELECT status FROM tasks WHERE workflow_id = ?", String.class, workflowId);
        assertThat(taskStatuses).containsOnly("CANCELLED");
    }

    @Test
    @DisplayName("List and get workflows by ID over REST")
    void shouldListAndGetWorkflows() {
        String json1 = """
            {"name": "wf-alpha", "priority": 1, "tasks": [{"name": "t1"}]}
            """;
        String json2 = """
            {"name": "wf-beta", "priority": 2, "tasks": [{"name": "t2"}]}
            """;

        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);

        ResponseEntity<WorkflowDetailResponse> resp1 = restTemplate.postForEntity(
                baseUrl("/api/v1/workflows"), new HttpEntity<>(json1, headers), WorkflowDetailResponse.class);
        ResponseEntity<WorkflowDetailResponse> resp2 = restTemplate.postForEntity(
                baseUrl("/api/v1/workflows"), new HttpEntity<>(json2, headers), WorkflowDetailResponse.class);

        UUID id1 = resp1.getBody().workflow().id();
        UUID id2 = resp2.getBody().workflow().id();

        ResponseEntity<List<WorkflowResponse>> listResp = restTemplate.exchange(
                baseUrl("/api/v1/workflows"),
                HttpMethod.GET,
                null,
                new ParameterizedTypeReference<>() {});

        assertThat(listResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(listResp.getBody()).hasSize(2);
        assertThat(listResp.getBody().stream().map(WorkflowResponse::id).toList()).contains(id1, id2);

        ResponseEntity<WorkflowDetailResponse> getResp = restTemplate.getForEntity(
                baseUrl("/api/v1/workflows/" + id1), WorkflowDetailResponse.class);
        assertThat(getResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(getResp.getBody().workflow().name()).isEqualTo("wf-alpha");
    }
}
