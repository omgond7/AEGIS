package com.aegis.controller;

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
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.hasSize;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@AutoConfigureMockMvc
@Testcontainers
class DeadLetterControllerTest {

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

    @BeforeEach
    void cleanUp() {
        jdbcTemplate.execute("DELETE FROM dead_letter_queue");
        jdbcTemplate.execute("DELETE FROM task_attempts");
        jdbcTemplate.execute("DELETE FROM task_dependencies");
        jdbcTemplate.execute("DELETE FROM tasks");
        jdbcTemplate.execute("DELETE FROM workflows");
    }

    private UUID seedDeadLetterTask(UUID workflowId, String name, String reason) {
        UUID taskId = UUID.randomUUID();
        UUID dlqId = UUID.randomUUID();

        // Seed workflow
        jdbcTemplate.update("""
            INSERT INTO workflows (id, name, status, priority, created_at, updated_at)
            VALUES (?, 'dlq-wf', 'FAILED', 1, NOW(), NOW())
            ON CONFLICT (id) DO NOTHING
            """, workflowId);

        // Seed task in DEAD_LETTERED state
        jdbcTemplate.update("""
            INSERT INTO tasks (id, workflow_id, name, type, status, priority, retry_count, max_retries, created_at, updated_at)
            VALUES (?, ?, ?, 'STANDARD', 'DEAD_LETTERED', 1, 3, 3, NOW(), NOW())
            """, taskId, workflowId, name);

        // Seed DLQ entry
        jdbcTemplate.update("""
            INSERT INTO dead_letter_queue (id, task_id, workflow_id, task_name, reason, last_error, total_attempts, dead_lettered_at)
            VALUES (?, ?, ?, ?, ?, 'Max retries reached', 3, NOW())
            """, dlqId, taskId, workflowId, name, reason);

        return dlqId;
    }

    @Test
    @DisplayName("GET /api/v1/dead-letter should list entries and filter by workflowId")
    void shouldListDeadLettersWithFiltering() throws Exception {
        UUID wf1 = UUID.randomUUID();
        UUID wf2 = UUID.randomUUID();

        seedDeadLetterTask(wf1, "task-1", "MAX_RETRIES_EXCEEDED");
        seedDeadLetterTask(wf1, "task-2", "MAX_RETRIES_EXCEEDED");
        seedDeadLetterTask(wf2, "task-3", "TIMEOUT");

        // List all
        mockMvc.perform(get("/api/v1/dead-letter"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$", hasSize(3)));

        // Filter by wf1
        mockMvc.perform(get("/api/v1/dead-letter").param("workflowId", wf1.toString()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$", hasSize(2)));

        // Filter by wf2
        mockMvc.perform(get("/api/v1/dead-letter").param("workflowId", wf2.toString()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$", hasSize(1)))
                .andExpect(jsonPath("$[0].task_name").value("task-3"));
    }

    @Test
    @DisplayName("GET /api/v1/dead-letter/{id} should return single entry or 404")
    void shouldGetDeadLetterById() throws Exception {
        UUID wfId = UUID.randomUUID();
        UUID dlqId = seedDeadLetterTask(wfId, "single-task", "EXECUTION_ERROR");

        mockMvc.perform(get("/api/v1/dead-letter/" + dlqId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.id").value(dlqId.toString()))
                .andExpect(jsonPath("$.task_name").value("single-task"))
                .andExpect(jsonPath("$.reason").value("EXECUTION_ERROR"))
                .andExpect(jsonPath("$.total_attempts").value(3));

        mockMvc.perform(get("/api/v1/dead-letter/" + UUID.randomUUID()))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.code").value("NOT_FOUND"));
    }

    @Test
    @DisplayName("POST /api/v1/dead-letter/{id}/retry should reset task to QUEUED and delete DLQ entry")
    void shouldRetryDeadLetterSuccessfully() throws Exception {
        UUID wfId = UUID.randomUUID();
        UUID dlqId = seedDeadLetterTask(wfId, "retry-task", "FAILURE");

        mockMvc.perform(post("/api/v1/dead-letter/" + dlqId + "/retry")
                        .contentType(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("QUEUED"))
                .andExpect(jsonPath("$.retry_count").value(0));

        // Verify DLQ entry deleted
        Integer dlqCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM dead_letter_queue WHERE id = ?", Integer.class, dlqId);
        assertThat(dlqCount).isEqualTo(0);

        // Verify task is QUEUED and retry_count reset
        String taskStatus = jdbcTemplate.queryForObject(
                "SELECT status FROM tasks WHERE name = 'retry-task'", String.class);
        Integer retryCount = jdbcTemplate.queryForObject(
                "SELECT retry_count FROM tasks WHERE name = 'retry-task'", Integer.class);

        assertThat(taskStatus).isEqualTo("QUEUED");
        assertThat(retryCount).isEqualTo(0);

        // Verify workflow resumed to RUNNING
        String wfStatus = jdbcTemplate.queryForObject(
                "SELECT status FROM workflows WHERE id = ?", String.class, wfId);
        assertThat(wfStatus).isEqualTo("RUNNING");
    }

    @Test
    @DisplayName("POST /api/v1/dead-letter/{id}/retry should return 404 for unknown entry")
    void shouldReturn404WhenRetryingNonExistent() throws Exception {
        mockMvc.perform(post("/api/v1/dead-letter/" + UUID.randomUUID() + "/retry"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.code").value("NOT_FOUND"));
    }

    @Test
    @DisplayName("POST /api/v1/dlq/{id}/retry alias should retry task successfully")
    void shouldRetryDeadLetterViaDlqAlias() throws Exception {
        UUID wfId = UUID.randomUUID();
        UUID dlqId = seedDeadLetterTask(wfId, "retry-task-alias", "FAILURE");

        mockMvc.perform(post("/api/v1/dlq/" + dlqId + "/retry")
                        .contentType(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("QUEUED"))
                .andExpect(jsonPath("$.retry_count").value(0));
    }
}
