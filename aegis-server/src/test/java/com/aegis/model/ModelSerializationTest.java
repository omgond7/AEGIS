package com.aegis.model;

import com.aegis.model.enums.TaskStatus;
import com.aegis.model.enums.TaskType;
import com.aegis.model.enums.WorkflowStatus;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class ModelSerializationTest {

    private ObjectMapper objectMapper;

    @BeforeEach
    void setUp() {
        objectMapper = new ObjectMapper();
        objectMapper.registerModule(new JavaTimeModule());
        objectMapper.setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE);
    }

    @Test
    @DisplayName("Task entity should serialize to JSON with snake_case property names")
    void shouldSerializeTaskWithSnakeCase() throws Exception {
        UUID taskId = UUID.randomUUID();
        UUID workflowId = UUID.randomUUID();
        Instant now = Instant.now();

        Task task = Task.builder()
            .id(taskId)
            .workflowId(workflowId)
            .name("process-payment")
            .type(TaskType.STANDARD)
            .status(TaskStatus.RUNNING)
            .priority(10)
            .maxRetries(3)
            .retryCount(1)
            .timeoutSeconds(300)
            .heartbeatTimeoutSeconds(30)
            .rateLimitKey("payments")
            .createdAt(now)
            .payload(Map.of("amount", 100))
            .build();

        String json = objectMapper.writeValueAsString(task);

        assertThat(json).contains("\"workflow_id\":\"" + workflowId + "\"");
        assertThat(json).contains("\"max_retries\":3");
        assertThat(json).contains("\"retry_count\":1");
        assertThat(json).contains("\"timeout_seconds\":300");
        assertThat(json).contains("\"heartbeat_timeout_seconds\":30");
        assertThat(json).contains("\"rate_limit_key\":\"payments\"");
        assertThat(json).contains("\"status\":\"RUNNING\"");
    }

    @Test
    @DisplayName("Workflow entity should serialize to JSON with snake_case property names")
    void shouldSerializeWorkflowWithSnakeCase() throws Exception {
        UUID workflowId = UUID.randomUUID();
        Workflow workflow = Workflow.builder()
            .id(workflowId)
            .name("order-fulfillment")
            .status(WorkflowStatus.RUNNING)
            .createdAt(Instant.now())
            .version(1)
            .build();

        String json = objectMapper.writeValueAsString(workflow);

        assertThat(json).contains("\"created_at\":");
        assertThat(json).contains("\"status\":\"RUNNING\"");
    }
}
