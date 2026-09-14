package com.aegis.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.UUID;

import static org.hamcrest.Matchers.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@AutoConfigureMockMvc
@Testcontainers
class RequestValidationTest {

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
    private ObjectMapper objectMapper;

    @Test
    @DisplayName("Empty workflow name returns 400 with field error")
    void shouldRejectEmptyWorkflowName() throws Exception {
        String json = """
            {
              "name": "",
              "priority": 10,
              "tasks": [
                {"name": "task-1"}
              ]
            }
            """;

        mockMvc.perform(post("/api/v1/workflows")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("VALIDATION_ERROR"))
                .andExpect(jsonPath("$.message").value("Request validation failed"))
                .andExpect(jsonPath("$.details", hasItem("name: must not be blank")));
    }

    @Test
    @DisplayName("Multiple validation errors returned together in details array")
    void shouldReturnMultipleValidationErrorsTogether() throws Exception {
        String json = """
            {
              "name": "",
              "priority": 150,
              "tasks": []
            }
            """;

        mockMvc.perform(post("/api/v1/workflows")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("VALIDATION_ERROR"))
                .andExpect(jsonPath("$.details", hasItem("name: must not be blank")))
                .andExpect(jsonPath("$.details", hasItem("priority: must be less than or equal to 100")))
                .andExpect(jsonPath("$.details", hasItem("tasks: must not be empty")));
    }

    @Test
    @DisplayName("Custom @WorkflowValid catches duplicate task names")
    void shouldCatchDuplicateTaskNamesViaWorkflowValid() throws Exception {
        String json = """
            {
              "name": "dup-workflow",
              "priority": 5,
              "tasks": [
                {"name": "step-a"},
                {"name": "step-a"}
              ]
            }
            """;

        mockMvc.perform(post("/api/v1/workflows")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("VALIDATION_ERROR"))
                .andExpect(jsonPath("$.message").value("Task names must be unique within workflow"))
                .andExpect(jsonPath("$.details", hasItem("Duplicate task name: step-a")));
    }

    @Test
    @DisplayName("Custom @WorkflowValid catches unknown dependency reference")
    void shouldCatchUnknownDependencyViaWorkflowValid() throws Exception {
        String json = """
            {
              "name": "invalid-dep-wf",
              "priority": 5,
              "tasks": [
                {"name": "step-b", "depends_on": ["non-existent-task"]}
              ]
            }
            """;

        mockMvc.perform(post("/api/v1/workflows")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("VALIDATION_ERROR"))
                .andExpect(jsonPath("$.message").value("Invalid task dependency"))
                .andExpect(jsonPath("$.details", hasItem("Task 'step-b' depends on unknown task 'non-existent-task'")));
    }

    @Test
    @DisplayName("Custom @WorkflowValid catches self-dependency")
    void shouldCatchSelfDependencyViaWorkflowValid() throws Exception {
        String json = """
            {
              "name": "self-dep-wf",
              "priority": 5,
              "tasks": [
                {"name": "step-c", "depends_on": ["step-c"]}
              ]
            }
            """;

        mockMvc.perform(post("/api/v1/workflows")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("VALIDATION_ERROR"))
                .andExpect(jsonPath("$.message").value("Invalid task dependency"))
                .andExpect(jsonPath("$.details", hasItem("Task 'step-c' cannot depend on itself")));
    }

    @Test
    @DisplayName("Request body > 1MB is rejected with 413 Payload Too Large")
    void shouldRejectPayloadExceeding1MB() throws Exception {
        // Construct a payload larger than 1MB (1,048,576 bytes)
        String largePadding = "x".repeat(1024 * 1024 + 100); // 1MB + 100 bytes
        String json = String.format("""
            {
              "name": "large-payload-wf",
              "description": "%s",
              "tasks": [{"name": "task-1"}]
            }
            """, largePadding);

        mockMvc.perform(post("/api/v1/workflows")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json))
                .andExpect(status().isPayloadTooLarge())
                .andExpect(jsonPath("$.code").value("PAYLOAD_TOO_LARGE"))
                .andExpect(jsonPath("$.message").value(containsString("1MB")));
    }

    @Test
    @DisplayName("Worker registration with invalid data returns 400 Bad Request")
    void shouldRejectInvalidWorkerRegistration() throws Exception {
        String json = """
            {
              "name": "",
              "max_concurrency": 0
            }
            """;

        mockMvc.perform(post("/api/v1/workers/register")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("VALIDATION_ERROR"))
                .andExpect(jsonPath("$.details", hasItem("name: must not be blank")))
                .andExpect(jsonPath("$.details", hasItem("maxConcurrency: must be greater than or equal to 1")));
    }

    @Test
    @DisplayName("Task claim with null workerId returns 400 Bad Request")
    void shouldRejectTaskClaimWithNullWorkerId() throws Exception {
        String json = """
            {
              "worker_id": null
            }
            """;

        mockMvc.perform(post("/api/v1/tasks/claim")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("VALIDATION_ERROR"))
                .andExpect(jsonPath("$.details", hasItem("workerId: must not be null")));
    }

    @Test
    @DisplayName("Task failure with blank error message returns 400 Bad Request")
    void shouldRejectTaskFailureWithBlankErrorMessage() throws Exception {
        String json = String.format("""
            {
              "lease_id": "%s",
              "error_message": ""
            }
            """, UUID.randomUUID());

        mockMvc.perform(post("/api/v1/tasks/" + UUID.randomUUID() + "/fail")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("VALIDATION_ERROR"))
                .andExpect(jsonPath("$.details", hasItem("errorMessage: must not be blank")));
    }

    @Test
    @DisplayName("Invalid UUID path variable returns 400 INVALID_ARGUMENT")
    void shouldRejectInvalidUUIDPathVariable() throws Exception {
        mockMvc.perform(get("/api/v1/workflows/not-a-valid-uuid"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("INVALID_ARGUMENT"))
                .andExpect(jsonPath("$.message").value(containsString("not-a-valid-uuid")));
    }

    @Test
    @DisplayName("Malformed JSON returns 400 MALFORMED_REQUEST")
    void shouldRejectMalformedJson() throws Exception {
        String brokenJson = "{\"name\": \"bad-json\", \"priority\": }";

        mockMvc.perform(post("/api/v1/workflows")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(brokenJson))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("MALFORMED_REQUEST"));
    }

    @Test
    @DisplayName("Unsupported media type returns 415 UNSUPPORTED_MEDIA_TYPE")
    void shouldRejectUnsupportedMediaType() throws Exception {
        mockMvc.perform(post("/api/v1/workflows")
                        .contentType(MediaType.TEXT_PLAIN)
                        .content("plain text payload"))
                .andExpect(status().is(415))
                .andExpect(jsonPath("$.code").value("UNSUPPORTED_MEDIA_TYPE"));
    }
}
