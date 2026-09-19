package com.aegis.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.hasSize;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@AutoConfigureMockMvc
@Testcontainers
class TaskControllerTest {

    @Container
    @SuppressWarnings("resource")
    static final PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("aegis")
            .withUsername("aegis")
            .withPassword("aegis");

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", () -> postgres.getJdbcUrl() + "&stringtype=unspecified");
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        registry.add("spring.flyway.enabled", () -> "true");
        registry.add("spring.flyway.locations", () -> "classpath:db/migration");
    }

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private ObjectMapper objectMapper;

    private UUID registeredWorkerId;

    @BeforeEach
    void cleanUp() {
        jdbcTemplate.execute("DELETE FROM task_attempts");
        jdbcTemplate.execute("DELETE FROM task_dependencies");
        jdbcTemplate.execute("DELETE FROM tasks");
        jdbcTemplate.execute("DELETE FROM workflows");
        jdbcTemplate.execute("DELETE FROM workers");

        // Seed a worker
        registeredWorkerId = UUID.randomUUID();
        jdbcTemplate.update(
                "INSERT INTO workers (id, name, status, max_concurrency, current_tasks, registered_at, last_heartbeat_at) " +
                "VALUES (?, 'test-worker', 'ACTIVE', 5, 0, NOW(), NOW())",
                registeredWorkerId);
    }

    private String createAndStartWorkflowWithOneTask() throws Exception {
        String wfJson = """
            {
              "name": "task-flow",
              "priority": 10,
              "tasks": [
                {"name": "unit-work", "type": "STANDARD", "priority": 10}
              ]
            }
            """;
        MvcResult wfResult = mockMvc.perform(post("/api/v1/workflows")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(wfJson))
                .andExpect(status().isCreated())
                .andReturn();

        Map<?, ?> resp = objectMapper.readValue(wfResult.getResponse().getContentAsString(), Map.class);
        String wfId = (String) ((Map<?, ?>) resp.get("workflow")).get("id");

        mockMvc.perform(post("/api/v1/workflows/" + wfId + "/start"))
                .andExpect(status().isOk());

        return wfId;
    }

    @Test
    @DisplayName("POST /api/v1/tasks/claim should return 204 No Content when no tasks are queued")
    void shouldReturn204WhenQueueEmpty() throws Exception {
        String claimJson = String.format("""
            {"worker_id": "%s", "task_types": ["STANDARD"]}
            """, registeredWorkerId);

        mockMvc.perform(post("/api/v1/tasks/claim")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(claimJson))
                .andExpect(status().isNoContent());
    }

    @Test
    @DisplayName("POST /api/v1/tasks/claim should return 200 with task and increment worker current_tasks")
    void shouldClaimTaskSuccessfully() throws Exception {
        createAndStartWorkflowWithOneTask();

        String claimJson = String.format("""
            {"worker_id": "%s", "task_types": ["STANDARD"]}
            """, registeredWorkerId);

        MvcResult claimResult = mockMvc.perform(post("/api/v1/tasks/claim")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(claimJson))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.id").isNotEmpty())
                .andExpect(jsonPath("$.status").value("LEASED"))
                .andExpect(jsonPath("$.worker_id").value(registeredWorkerId.toString()))
                .andExpect(jsonPath("$.lease_id").isNotEmpty())
                .andExpect(jsonPath("$.lease_expires_at").isNotEmpty())
                .andReturn();

        Map<?, ?> claimedTask = objectMapper.readValue(claimResult.getResponse().getContentAsString(), Map.class);
        String taskId = (String) claimedTask.get("id");

        // Verify worker current_tasks was incremented
        Integer currentTasks = jdbcTemplate.queryForObject(
                "SELECT current_tasks FROM workers WHERE id = ?", Integer.class, registeredWorkerId);
        assertThat(currentTasks).isEqualTo(1);

        // Verify task status in DB
        String status = jdbcTemplate.queryForObject(
                "SELECT status FROM tasks WHERE id = ?", String.class, UUID.fromString(taskId));
        assertThat(status).isEqualTo("LEASED");
    }

    @Test
    @DisplayName("POST /api/v1/tasks/{id}/start should transition LEASED to RUNNING and record attempt")
    void shouldStartTaskSuccessfully() throws Exception {
        createAndStartWorkflowWithOneTask();

        // Claim
        MvcResult claimResult = mockMvc.perform(post("/api/v1/tasks/claim")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(String.format("{\"worker_id\": \"%s\"}", registeredWorkerId)))
                .andExpect(status().isOk())
                .andReturn();
        Map<?, ?> claimed = objectMapper.readValue(claimResult.getResponse().getContentAsString(), Map.class);
        String taskId = (String) claimed.get("id");
        String leaseId = (String) claimed.get("lease_id");

        // Start
        mockMvc.perform(post("/api/v1/tasks/" + taskId + "/start")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(String.format("{\"lease_id\": \"%s\"}", leaseId)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.id").value(taskId))
                .andExpect(jsonPath("$.status").value("RUNNING"));

        // Verify attempt record
        Integer attemptCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM task_attempts WHERE task_id = ? AND status = 'RUNNING'",
                Integer.class, UUID.fromString(taskId));
        assertThat(attemptCount).isEqualTo(1);
    }

    @Test
    @DisplayName("POST /api/v1/tasks/{id}/start should return 409 LEASE_EXPIRED on invalid leaseId")
    void shouldRejectStartWithInvalidLease() throws Exception {
        createAndStartWorkflowWithOneTask();

        MvcResult claimResult = mockMvc.perform(post("/api/v1/tasks/claim")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(String.format("{\"worker_id\": \"%s\"}", registeredWorkerId)))
                .andExpect(status().isOk())
                .andReturn();
        Map<?, ?> claimed = objectMapper.readValue(claimResult.getResponse().getContentAsString(), Map.class);
        String taskId = (String) claimed.get("id");

        // Attempt start with wrong leaseId
        mockMvc.perform(post("/api/v1/tasks/" + taskId + "/start")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(String.format("{\"lease_id\": \"%s\"}", UUID.randomUUID())))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value("LEASE_EXPIRED"));
    }

    @Test
    @DisplayName("POST /api/v1/tasks/{id}/heartbeat should extend lease")
    void shouldHeartbeatTaskSuccessfully() throws Exception {
        createAndStartWorkflowWithOneTask();

        MvcResult claimResult = mockMvc.perform(post("/api/v1/tasks/claim")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(String.format("{\"worker_id\": \"%s\"}", registeredWorkerId)))
                .andExpect(status().isOk())
                .andReturn();
        Map<?, ?> claimed = objectMapper.readValue(claimResult.getResponse().getContentAsString(), Map.class);
        String taskId = (String) claimed.get("id");
        String leaseId = (String) claimed.get("lease_id");

        mockMvc.perform(post("/api/v1/tasks/" + taskId + "/heartbeat")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(String.format("{\"lease_id\": \"%s\"}", leaseId)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.cancelled").value(false));
    }

    @Test
    @DisplayName("POST /api/v1/tasks/{id}/complete should transition to SUCCEEDED and update attempt and worker tasks")
    void shouldCompleteTaskSuccessfully() throws Exception {
        createAndStartWorkflowWithOneTask();

        MvcResult claimResult = mockMvc.perform(post("/api/v1/tasks/claim")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(String.format("{\"worker_id\": \"%s\"}", registeredWorkerId)))
                .andExpect(status().isOk())
                .andReturn();
        Map<?, ?> claimed = objectMapper.readValue(claimResult.getResponse().getContentAsString(), Map.class);
        String taskId = (String) claimed.get("id");
        String leaseId = (String) claimed.get("lease_id");

        // Start
        mockMvc.perform(post("/api/v1/tasks/" + taskId + "/start")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(String.format("{\"lease_id\": \"%s\"}", leaseId)))
                .andExpect(status().isOk());

        // Complete
        mockMvc.perform(post("/api/v1/tasks/" + taskId + "/complete")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(String.format("""
                            {"lease_id": "%s", "result": {"output": 42}}
                            """, leaseId)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("SUCCEEDED"))
                .andExpect(jsonPath("$.result.output").value(42));

        // Verify worker current_tasks decremented to 0
        Integer currentTasks = jdbcTemplate.queryForObject(
                "SELECT current_tasks FROM workers WHERE id = ?", Integer.class, registeredWorkerId);
        assertThat(currentTasks).isEqualTo(0);

        // Verify attempt updated
        String attemptStatus = jdbcTemplate.queryForObject(
                "SELECT status FROM task_attempts WHERE task_id = ?", String.class, UUID.fromString(taskId));
        assertThat(attemptStatus).isEqualTo("SUCCEEDED");
    }

    @Test
    @DisplayName("POST /api/v1/tasks/{id}/fail should transition to FAILED and update attempt")
    void shouldFailTaskSuccessfully() throws Exception {
        createAndStartWorkflowWithOneTask();

        MvcResult claimResult = mockMvc.perform(post("/api/v1/tasks/claim")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(String.format("{\"worker_id\": \"%s\"}", registeredWorkerId)))
                .andExpect(status().isOk())
                .andReturn();
        Map<?, ?> claimed = objectMapper.readValue(claimResult.getResponse().getContentAsString(), Map.class);
        String taskId = (String) claimed.get("id");
        String leaseId = (String) claimed.get("lease_id");

        // Start
        mockMvc.perform(post("/api/v1/tasks/" + taskId + "/start")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(String.format("{\"lease_id\": \"%s\"}", leaseId)))
                .andExpect(status().isOk());

        // Fail
        mockMvc.perform(post("/api/v1/tasks/" + taskId + "/fail")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(String.format("""
                            {"lease_id": "%s", "error_message": "Network timeout"}
                            """, leaseId)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("QUEUED"))
                .andExpect(jsonPath("$.retry_count").value(1))
                .andExpect(jsonPath("$.error_message").value("Network timeout"));

        // Verify attempt updated
        String attemptStatus = jdbcTemplate.queryForObject(
                "SELECT status FROM task_attempts WHERE task_id = ?", String.class, UUID.fromString(taskId));
        assertThat(attemptStatus).isEqualTo("FAILED");
    }

    @Test
    @DisplayName("GET /api/v1/tasks/{id}/attempts should return all attempts")
    void shouldReturnTaskAttempts() throws Exception {
        createAndStartWorkflowWithOneTask();

        MvcResult claimResult = mockMvc.perform(post("/api/v1/tasks/claim")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(String.format("{\"worker_id\": \"%s\"}", registeredWorkerId)))
                .andExpect(status().isOk())
                .andReturn();
        Map<?, ?> claimed = objectMapper.readValue(claimResult.getResponse().getContentAsString(), Map.class);
        String taskId = (String) claimed.get("id");
        String leaseId = (String) claimed.get("lease_id");

        mockMvc.perform(post("/api/v1/tasks/" + taskId + "/start")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(String.format("{\"lease_id\": \"%s\"}", leaseId)))
                .andExpect(status().isOk());

        mockMvc.perform(get("/api/v1/tasks/" + taskId + "/attempts"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$", hasSize(1)))
                .andExpect(jsonPath("$[0].attempt_number").value(1))
                .andExpect(jsonPath("$[0].status").value("RUNNING"));
    }

    @Test
    @DisplayName("POST /api/v1/tasks/{id}/approve and reject should transition status")
    void shouldApproveAndRejectTasks() throws Exception {
        String wfJson = """
            {
              "name": "approval-flow",
              "priority": 1,
              "tasks": [
                {"name": "gate-1", "type": "APPROVAL"},
                {"name": "gate-2", "type": "APPROVAL"}
              ]
            }
            """;
        MvcResult wfResult = mockMvc.perform(post("/api/v1/workflows")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(wfJson))
                .andExpect(status().isCreated())
                .andReturn();

        Map<?, ?> resp = objectMapper.readValue(wfResult.getResponse().getContentAsString(), Map.class);
        String task1Id = (String) ((Map<?, ?>) ((java.util.List<?>) resp.get("tasks")).get(0)).get("id");
        String task2Id = (String) ((Map<?, ?>) ((java.util.List<?>) resp.get("tasks")).get(1)).get("id");

        // Approve gate-1
        mockMvc.perform(post("/api/v1/tasks/" + task1Id + "/approve"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("SUCCEEDED"));

        // Reject gate-2
        mockMvc.perform(post("/api/v1/tasks/" + task2Id + "/reject"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("FAILED"));

        // Attempting to approve terminal task should return 409
        mockMvc.perform(post("/api/v1/tasks/" + task1Id + "/approve"))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value("TASK_ALREADY_TERMINAL"));
    }
}
