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
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@AutoConfigureMockMvc
@Testcontainers
class WorkerControllerTest {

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
        jdbcTemplate.execute("DELETE FROM task_attempts");
        jdbcTemplate.execute("DELETE FROM tasks");
        jdbcTemplate.execute("DELETE FROM workers");
    }

    @Test
    @DisplayName("POST /api/v1/workers/register should register worker and return 201 with generated UUID")
    void shouldRegisterWorker() throws Exception {
        String json = """
            {
              "name": "worker-alpha",
              "capabilities": ["STANDARD", "AGENT"],
              "max_concurrency": 8
            }
            """;

        MvcResult result = mockMvc.perform(post("/api/v1/workers/register")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.id").isNotEmpty())
                .andExpect(jsonPath("$.name").value("worker-alpha"))
                .andExpect(jsonPath("$.status").value("ACTIVE"))
                .andExpect(jsonPath("$.capabilities", hasSize(2)))
                .andExpect(jsonPath("$.max_concurrency").value(8))
                .andExpect(jsonPath("$.current_tasks").value(0))
                .andExpect(jsonPath("$.registered_at").isNotEmpty())
                .andExpect(jsonPath("$.last_heartbeat_at").isNotEmpty())
                .andReturn();

        Map<?, ?> resp = objectMapper.readValue(result.getResponse().getContentAsString(), Map.class);
        UUID workerId = UUID.fromString((String) resp.get("id"));

        Integer count = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM workers WHERE id = ?", Integer.class, workerId);
        assertThat(count).isEqualTo(1);
    }

    @Test
    @DisplayName("POST /api/v1/workers/register should reject invalid inputs with 400")
    void shouldRejectInvalidRegistration() throws Exception {
        String invalidJson = """
            {
              "name": "",
              "max_concurrency": 0
            }
            """;

        mockMvc.perform(post("/api/v1/workers/register")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(invalidJson))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("VALIDATION_ERROR"));
    }

    @Test
    @DisplayName("POST /api/v1/workers/{id}/heartbeat should update heartbeat and return 200")
    void shouldHeartbeatWorker() throws Exception {
        String json = """
            {"name": "worker-hb", "max_concurrency": 4}
            """;
        MvcResult reg = mockMvc.perform(post("/api/v1/workers/register")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json))
                .andExpect(status().isCreated())
                .andReturn();

        String workerId = (String) objectMapper.readValue(reg.getResponse().getContentAsString(), Map.class).get("id");

        mockMvc.perform(post("/api/v1/workers/" + workerId + "/heartbeat"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.id").value(workerId))
                .andExpect(jsonPath("$.status").value("ACTIVE"));
    }

    @Test
    @DisplayName("POST /api/v1/workers/{id}/heartbeat should return 404 for unknown worker")
    void shouldReturn404OnHeartbeatUnknownWorker() throws Exception {
        mockMvc.perform(post("/api/v1/workers/" + UUID.randomUUID() + "/heartbeat"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.code").value("NOT_FOUND"));
    }

    @Test
    @DisplayName("DELETE /api/v1/workers/{id} should deregister worker and return 204")
    void shouldDeregisterWorker() throws Exception {
        String json = """
            {"name": "worker-del", "max_concurrency": 2}
            """;
        MvcResult reg = mockMvc.perform(post("/api/v1/workers/register")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json))
                .andExpect(status().isCreated())
                .andReturn();

        String workerId = (String) objectMapper.readValue(reg.getResponse().getContentAsString(), Map.class).get("id");

        mockMvc.perform(delete("/api/v1/workers/" + workerId))
                .andExpect(status().isNoContent());

        mockMvc.perform(post("/api/v1/workers/" + workerId + "/heartbeat"))
                .andExpect(status().isNotFound());
    }

    @Test
    @DisplayName("GET /api/v1/workers should return list of workers")
    void shouldListWorkers() throws Exception {
        mockMvc.perform(post("/api/v1/workers/register")
                .contentType(MediaType.APPLICATION_JSON)
                .content("""
                    {"name": "w-1", "max_concurrency": 1}
                    """)).andExpect(status().isCreated());

        mockMvc.perform(post("/api/v1/workers/register")
                .contentType(MediaType.APPLICATION_JSON)
                .content("""
                    {"name": "w-2", "max_concurrency": 2}
                    """)).andExpect(status().isCreated());

        mockMvc.perform(get("/api/v1/workers"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$", hasSize(2)));
    }

    @Test
    @DisplayName("GET /api/v1/workers/{id} should return worker details")
    void shouldGetWorkerById() throws Exception {
        MvcResult reg = mockMvc.perform(post("/api/v1/workers/register")
                .contentType(MediaType.APPLICATION_JSON)
                .content("""
                    {"name": "worker-lookup", "max_concurrency": 4}
                    """)).andExpect(status().isCreated()).andReturn();

        String workerId = (String) objectMapper.readValue(reg.getResponse().getContentAsString(), Map.class).get("id");

        mockMvc.perform(get("/api/v1/workers/" + workerId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.id").value(workerId))
                .andExpect(jsonPath("$.name").value("worker-lookup"))
                .andExpect(jsonPath("$.status").value("ACTIVE"))
                .andExpect(jsonPath("$.max_concurrency").value(4));
    }

    @Test
    @DisplayName("GET /api/v1/workers/{id} should return 404 for unknown worker")
    void shouldReturn404ForUnknownWorker() throws Exception {
        mockMvc.perform(get("/api/v1/workers/" + UUID.randomUUID()))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.code").value("NOT_FOUND"));
    }

    @Test
    @DisplayName("GET /api/v1/workers?status=... should filter workers by status")
    void shouldFilterWorkersByStatus() throws Exception {
        MvcResult reg1 = mockMvc.perform(post("/api/v1/workers/register")
                .contentType(MediaType.APPLICATION_JSON)
                .content("""
                    {"name": "worker-act", "max_concurrency": 2}
                    """)).andExpect(status().isCreated()).andReturn();

        String w1Id = (String) objectMapper.readValue(reg1.getResponse().getContentAsString(), Map.class).get("id");

        MvcResult reg2 = mockMvc.perform(post("/api/v1/workers/register")
                .contentType(MediaType.APPLICATION_JSON)
                .content("""
                    {"name": "worker-off", "max_concurrency": 2}
                    """)).andExpect(status().isCreated()).andReturn();

        String w2Id = (String) objectMapper.readValue(reg2.getResponse().getContentAsString(), Map.class).get("id");

        // Manually update w2 to OFFLINE in DB
        jdbcTemplate.update("UPDATE workers SET status = 'OFFLINE' WHERE id = ?::uuid", w2Id);

        // Filter status=OFFLINE
        mockMvc.perform(get("/api/v1/workers").param("status", "OFFLINE"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$", hasSize(1)))
                .andExpect(jsonPath("$[0].id").value(w2Id))
                .andExpect(jsonPath("$[0].status").value("OFFLINE"));

        // Filter status=ACTIVE
        mockMvc.perform(get("/api/v1/workers").param("status", "ACTIVE"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$", hasSize(1)))
                .andExpect(jsonPath("$[0].id").value(w1Id))
                .andExpect(jsonPath("$[0].status").value("ACTIVE"));
    }
}
