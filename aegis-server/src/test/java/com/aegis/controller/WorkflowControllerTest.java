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

import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@AutoConfigureMockMvc
@Testcontainers
class WorkflowControllerTest {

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

    @BeforeEach
    void cleanUp() {
        jdbcTemplate.execute("DELETE FROM task_dependencies");
        jdbcTemplate.execute("DELETE FROM tasks");
        jdbcTemplate.execute("DELETE FROM workflows");
    }

    @Test
    @DisplayName("POST /api/v1/workflows should create workflow and tasks atomically and return 201")
    void shouldCreateWorkflowSuccessfully() throws Exception {
        String requestJson = """
            {
              "name": "etl-pipeline",
              "description": "Daily ETL pipeline",
              "priority": 10,
              "metadata": {"env": "prod", "owner": "data-team"},
              "tasks": [
                {
                  "name": "extract",
                  "type": "STANDARD",
                  "payload": {"source": "s3://data/raw"},
                  "priority": 10
                },
                {
                  "name": "transform",
                  "type": "STANDARD",
                  "payload": {"rules": "v2"},
                  "depends_on": ["extract"]
                },
                {
                  "name": "load",
                  "type": "STANDARD",
                  "payload": {"destination": "warehouse"},
                  "depends_on": ["transform"]
                }
              ]
            }
            """;

        MvcResult result = mockMvc.perform(post("/api/v1/workflows")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(requestJson))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.workflow.id").isNotEmpty())
                .andExpect(jsonPath("$.workflow.name").value("etl-pipeline"))
                .andExpect(jsonPath("$.workflow.status").value("CREATED"))
                .andExpect(jsonPath("$.workflow.total_tasks").value(3))
                .andExpect(jsonPath("$.tasks", hasSize(3)))
                .andExpect(jsonPath("$.task_status_counts.PENDING").value(3))
                .andReturn();

        String responseBody = result.getResponse().getContentAsString();
        Map<?, ?> responseMap = objectMapper.readValue(responseBody, Map.class);
        Map<?, ?> wf = (Map<?, ?>) responseMap.get("workflow");
        String workflowId = (String) wf.get("id");

        // Verify in DB directly
        Integer taskCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM tasks WHERE workflow_id = ?", Integer.class, UUID.fromString(workflowId));
        assertThat(taskCount).isEqualTo(3);

        Integer depCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM task_dependencies td JOIN tasks t ON td.task_id = t.id WHERE t.workflow_id = ?",
                Integer.class, UUID.fromString(workflowId));
        assertThat(depCount).isEqualTo(2);
    }

    @Test
    @DisplayName("POST /api/v1/workflows should return 400 when task names are duplicated")
    void shouldRejectDuplicateTaskNames() throws Exception {
        String requestJson = """
            {
              "name": "dup-check",
              "priority": 5,
              "tasks": [
                {"name": "fetch-data"},
                {"name": "fetch-data"}
              ]
            }
            """;

        mockMvc.perform(post("/api/v1/workflows")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(requestJson))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("VALIDATION_ERROR"))
                .andExpect(jsonPath("$.message").value("Task names must be unique within workflow"))
                .andExpect(jsonPath("$.details", hasItem("Duplicate task name: fetch-data")));
    }

    @Test
    @DisplayName("POST /api/v1/workflows should return 400 when depends_on references unknown task")
    void shouldRejectUnknownDependency() throws Exception {
        String requestJson = """
            {
              "name": "unknown-dep",
              "priority": 5,
              "tasks": [
                {"name": "step-1", "depends_on": ["non-existent"]}
              ]
            }
            """;

        mockMvc.perform(post("/api/v1/workflows")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(requestJson))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("VALIDATION_ERROR"))
                .andExpect(jsonPath("$.message").value("Invalid task dependency"))
                .andExpect(jsonPath("$.details", hasItem("Task 'step-1' depends on unknown task 'non-existent'")));
    }

    @Test
    @DisplayName("POST /api/v1/workflows should return 400 when task depends on itself")
    void shouldRejectSelfDependency() throws Exception {
        String requestJson = """
            {
              "name": "self-dep",
              "priority": 5,
              "tasks": [
                {"name": "step-1", "depends_on": ["step-1"]}
              ]
            }
            """;

        mockMvc.perform(post("/api/v1/workflows")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(requestJson))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("VALIDATION_ERROR"))
                .andExpect(jsonPath("$.message").value("Invalid task dependency"))
                .andExpect(jsonPath("$.details", hasItem("Task 'step-1' cannot depend on itself")));
    }

    @Test
    @DisplayName("POST /api/v1/workflows should return 400 when tasks contain circular dependencies")
    void shouldRejectCircularDependencies() throws Exception {
        String requestJson = """
            {
              "name": "cycle-workflow",
              "priority": 5,
              "tasks": [
                {"name": "A", "depends_on": ["C"]},
                {"name": "B", "depends_on": ["A"]},
                {"name": "C", "depends_on": ["B"]}
              ]
            }
            """;

        mockMvc.perform(post("/api/v1/workflows")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(requestJson))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("VALIDATION_ERROR"))
                .andExpect(jsonPath("$.message").value("Workflow contains circular dependencies"));
    }

    @Test
    @DisplayName("POST /api/v1/workflows should return 400 on bean validation failure")
    void shouldRejectInvalidBeanAttributes() throws Exception {
        String requestJson = """
            {
              "name": "",
              "priority": 150,
              "tasks": []
            }
            """;

        mockMvc.perform(post("/api/v1/workflows")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(requestJson))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("VALIDATION_ERROR"));
    }

    @Test
    @DisplayName("GET /api/v1/workflows/{id} should return 200 with details and dependencies")
    void shouldGetWorkflowById() throws Exception {
        String createJson = """
            {
              "name": "details-test",
              "priority": 5,
              "tasks": [
                {"name": "task-a"},
                {"name": "task-b", "depends_on": ["task-a"]}
              ]
            }
            """;

        MvcResult createResult = mockMvc.perform(post("/api/v1/workflows")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(createJson))
                .andExpect(status().isCreated())
                .andReturn();

        Map<?, ?> responseMap = objectMapper.readValue(createResult.getResponse().getContentAsString(), Map.class);
        Map<?, ?> wf = (Map<?, ?>) responseMap.get("workflow");
        String id = (String) wf.get("id");

        mockMvc.perform(get("/api/v1/workflows/" + id))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.workflow.id").value(id))
                .andExpect(jsonPath("$.workflow.name").value("details-test"))
                .andExpect(jsonPath("$.tasks", hasSize(2)))
                .andExpect(jsonPath("$.tasks[1].depends_on", contains("task-a")))
                .andExpect(jsonPath("$.task_status_counts.PENDING").value(2));
    }

    @Test
    @DisplayName("GET /api/v1/workflows/{id} should return 404 when not found")
    void shouldReturn404ForMissingWorkflow() throws Exception {
        UUID nonExistentId = UUID.randomUUID();
        mockMvc.perform(get("/api/v1/workflows/" + nonExistentId))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.code").value("NOT_FOUND"));
    }

    @Test
    @DisplayName("GET /api/v1/workflows should return paginated list filtered by status")
    void shouldListWorkflowsWithFiltering() throws Exception {
        // Create 2 workflows
        mockMvc.perform(post("/api/v1/workflows")
                .contentType(MediaType.APPLICATION_JSON)
                .content("""
                    {"name":"wf-1","priority":1,"tasks":[{"name":"t1"}]}
                    """)).andExpect(status().isCreated());

        mockMvc.perform(post("/api/v1/workflows")
                .contentType(MediaType.APPLICATION_JSON)
                .content("""
                    {"name":"wf-2","priority":2,"tasks":[{"name":"t2"}]}
                    """)).andExpect(status().isCreated());

        mockMvc.perform(get("/api/v1/workflows")
                        .param("limit", "10")
                        .param("offset", "0"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$", hasSize(2)))
                .andExpect(jsonPath("$[0].total_tasks").value(1))
                .andExpect(jsonPath("$[1].total_tasks").value(1));

        mockMvc.perform(get("/api/v1/workflows")
                        .param("status", "CREATED"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$", hasSize(2)));

        mockMvc.perform(get("/api/v1/workflows")
                        .param("status", "RUNNING"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$", hasSize(0)));
    }

    @Test
    @DisplayName("POST /api/v1/workflows/{id}/start should transition to RUNNING and enqueue root tasks")
    void shouldStartWorkflowAndEnqueueRootTasks() throws Exception {
        String createJson = """
            {
              "name": "start-wf",
              "priority": 5,
              "tasks": [
                {"name": "root-1"},
                {"name": "root-2"},
                {"name": "downstream", "depends_on": ["root-1", "root-2"]}
              ]
            }
            """;

        MvcResult createResult = mockMvc.perform(post("/api/v1/workflows")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(createJson))
                .andExpect(status().isCreated())
                .andReturn();

        Map<?, ?> responseMap = objectMapper.readValue(createResult.getResponse().getContentAsString(), Map.class);
        Map<?, ?> wf = (Map<?, ?>) responseMap.get("workflow");
        String id = (String) wf.get("id");

        mockMvc.perform(post("/api/v1/workflows/" + id + "/start"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.id").value(id))
                .andExpect(jsonPath("$.status").value("RUNNING"))
                .andExpect(jsonPath("$.started_at").isNotEmpty());

        // Verify root tasks are QUEUED and downstream task is still PENDING
        Integer queuedCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM tasks WHERE workflow_id = ? AND status = 'QUEUED'",
                Integer.class, UUID.fromString(id));
        Integer pendingCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM tasks WHERE workflow_id = ? AND status = 'PENDING'",
                Integer.class, UUID.fromString(id));

        assertThat(queuedCount).isEqualTo(2);
        assertThat(pendingCount).isEqualTo(1);
    }

    @Test
    @DisplayName("POST /api/v1/workflows/{id}/start should return 409 if already running")
    void shouldRejectStartingAlreadyRunningWorkflow() throws Exception {
        String createJson = """
            {"name":"running-test","priority":1,"tasks":[{"name":"t1"}]}
            """;
        MvcResult createResult = mockMvc.perform(post("/api/v1/workflows")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(createJson))
                .andExpect(status().isCreated())
                .andReturn();

        Map<?, ?> responseMap = objectMapper.readValue(createResult.getResponse().getContentAsString(), Map.class);
        String id = (String) ((Map<?, ?>) responseMap.get("workflow")).get("id");

        // First start succeeds
        mockMvc.perform(post("/api/v1/workflows/" + id + "/start"))
                .andExpect(status().isOk());

        // Second start fails with 409
        mockMvc.perform(post("/api/v1/workflows/" + id + "/start"))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value("WORKFLOW_ALREADY_RUNNING"));
    }

    @Test
    @DisplayName("POST /api/v1/workflows/{id}/cancel should cancel non-terminal tasks and mark workflow CANCELLED")
    void shouldCancelWorkflowSuccessfully() throws Exception {
        String createJson = """
            {
              "name": "cancel-test",
              "priority": 1,
              "tasks": [
                {"name": "task-1"},
                {"name": "task-2", "depends_on": ["task-1"]}
              ]
            }
            """;
        MvcResult createResult = mockMvc.perform(post("/api/v1/workflows")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(createJson))
                .andExpect(status().isCreated())
                .andReturn();

        Map<?, ?> responseMap = objectMapper.readValue(createResult.getResponse().getContentAsString(), Map.class);
        String id = (String) ((Map<?, ?>) responseMap.get("workflow")).get("id");

        mockMvc.perform(post("/api/v1/workflows/" + id + "/start"))
                .andExpect(status().isOk());

        mockMvc.perform(post("/api/v1/workflows/" + id + "/cancel"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("CANCELLED"));

        Integer cancelledTasks = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM tasks WHERE workflow_id = ? AND status = 'CANCELLED'",
                Integer.class, UUID.fromString(id));
        assertThat(cancelledTasks).isEqualTo(2);
    }

    @Test
    @DisplayName("POST /api/v1/workflows/{id}/cancel should return 409 if already in terminal state")
    void shouldRejectCancelOnTerminalWorkflow() throws Exception {
        String createJson = """
            {"name":"terminal-test","priority":1,"tasks":[{"name":"t1"}]}
            """;
        MvcResult createResult = mockMvc.perform(post("/api/v1/workflows")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(createJson))
                .andExpect(status().isCreated())
                .andReturn();

        Map<?, ?> responseMap = objectMapper.readValue(createResult.getResponse().getContentAsString(), Map.class);
        String id = (String) ((Map<?, ?>) responseMap.get("workflow")).get("id");

        mockMvc.perform(post("/api/v1/workflows/" + id + "/cancel"))
                .andExpect(status().isOk());

        // Second cancel should fail with 409
        mockMvc.perform(post("/api/v1/workflows/" + id + "/cancel"))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value("WORKFLOW_ALREADY_TERMINAL"));
    }
}
