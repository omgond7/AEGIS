package com.aegis.repository;

import com.aegis.model.Workflow;
import com.aegis.model.enums.WorkflowStatus;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@Testcontainers
class WorkflowRepositoryTest {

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
    private WorkflowRepository workflowRepository;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @BeforeEach
    void cleanUp() {
        jdbcTemplate.execute("DELETE FROM workflows");
    }

    @Test
    @DisplayName("Should save and find workflow by ID")
    void shouldSaveAndFindById() {
        Workflow workflow = Workflow.builder()
                .name("order-processing")
                .description("Processes order checkout")
                .status(WorkflowStatus.CREATED)
                .priority(5)
                .metadata(Map.of("user_id", "12345", "tier", "gold"))
                .createdAt(Instant.now())
                .updatedAt(Instant.now())
                .build();

        Workflow saved = workflowRepository.save(workflow);
        assertThat(saved.getId()).isNotNull();

        Optional<Workflow> found = workflowRepository.findById(saved.getId());
        assertThat(found).isPresent();
        assertThat(found.get().getName()).isEqualTo("order-processing");
        assertThat(found.get().getStatus()).isEqualTo(WorkflowStatus.CREATED);
        assertThat(found.get().getPriority()).isEqualTo(5);
        assertThat(found.get().getMetadata()).containsEntry("user_id", "12345");
    }

    @Test
    @DisplayName("Should return empty optional for non-existent ID")
    void shouldReturnEmptyForNonExistentId() {
        Optional<Workflow> found = workflowRepository.findById(UUID.randomUUID());
        assertThat(found).isEmpty();
    }

    @Test
    @DisplayName("Should filter workflows by status with pagination")
    void shouldFilterWorkflows() {
        for (int i = 1; i <= 5; i++) {
            workflowRepository.save(Workflow.builder()
                    .name("wf-" + i)
                    .status(i % 2 == 0 ? WorkflowStatus.RUNNING : WorkflowStatus.CREATED)
                    .priority(i)
                    .metadata(Map.of())
                    .createdAt(Instant.now())
                    .updatedAt(Instant.now())
                    .build());
        }

        List<Workflow> running = workflowRepository.findFiltered("RUNNING", 10, 0);
        assertThat(running).hasSize(2);

        List<Workflow> all = workflowRepository.findFiltered(null, 2, 0);
        assertThat(all).hasSize(2);

        long totalRunning = workflowRepository.countFiltered("RUNNING");
        assertThat(totalRunning).isEqualTo(2);

        long totalAll = workflowRepository.countFiltered(null);
        assertThat(totalAll).isEqualTo(5);
    }

    @Test
    @DisplayName("Should update status using optimistic concurrency")
    void shouldUpdateStatusOptimistically() {
        Workflow workflow = workflowRepository.save(Workflow.builder()
                .name("payment-flow")
                .status(WorkflowStatus.CREATED)
                .metadata(Map.of())
                .createdAt(Instant.now())
                .updatedAt(Instant.now())
                .build());

        // Happy path: expected status CREATED -> RUNNING
        int updated = workflowRepository.updateStatus(workflow.getId(), "CREATED", "RUNNING");
        assertThat(updated).isEqualTo(1);

        Workflow refreshed = workflowRepository.findById(workflow.getId()).orElseThrow();
        assertThat(refreshed.getStatus()).isEqualTo(WorkflowStatus.RUNNING);

        // Mismatched expected status -> returns 0
        int failedUpdate = workflowRepository.updateStatus(workflow.getId(), "CREATED", "COMPLETED");
        assertThat(failedUpdate).isEqualTo(0);
    }

    @Test
    @DisplayName("Should transition state using setStarted, setCompleted, and setFailed")
    void shouldTransitionStateHelpers() {
        Workflow wf1 = workflowRepository.save(Workflow.builder()
                .name("state-flow-1")
                .status(WorkflowStatus.CREATED)
                .metadata(Map.of())
                .createdAt(Instant.now())
                .updatedAt(Instant.now())
                .build());

        // setStarted
        int started = workflowRepository.setStarted(wf1.getId());
        assertThat(started).isEqualTo(1);
        Workflow runningWf = workflowRepository.findById(wf1.getId()).orElseThrow();
        assertThat(runningWf.getStatus()).isEqualTo(WorkflowStatus.RUNNING);
        assertThat(runningWf.getStartedAt()).isNotNull();

        // setCompleted
        int completed = workflowRepository.setCompleted(wf1.getId());
        assertThat(completed).isEqualTo(1);
        Workflow completedWf = workflowRepository.findById(wf1.getId()).orElseThrow();
        assertThat(completedWf.getStatus()).isEqualTo(WorkflowStatus.COMPLETED);
        assertThat(completedWf.getCompletedAt()).isNotNull();

        // setFailed on another workflow
        Workflow wf2 = workflowRepository.save(Workflow.builder()
                .name("state-flow-2")
                .status(WorkflowStatus.CREATED)
                .metadata(Map.of())
                .createdAt(Instant.now())
                .updatedAt(Instant.now())
                .build());
        workflowRepository.setStarted(wf2.getId());

        int failed = workflowRepository.setFailed(wf2.getId());
        assertThat(failed).isEqualTo(1);
        Workflow failedWf = workflowRepository.findById(wf2.getId()).orElseThrow();
        assertThat(failedWf.getStatus()).isEqualTo(WorkflowStatus.FAILED);
        assertThat(failedWf.getCompletedAt()).isNotNull();
    }

    @Test
    @DisplayName("Should count workflows grouped by status")
    void shouldCountByStatus() {
        workflowRepository.save(Workflow.builder().name("w1").status(WorkflowStatus.CREATED).metadata(Map.of()).createdAt(Instant.now()).updatedAt(Instant.now()).build());
        workflowRepository.save(Workflow.builder().name("w2").status(WorkflowStatus.CREATED).metadata(Map.of()).createdAt(Instant.now()).updatedAt(Instant.now()).build());
        workflowRepository.save(Workflow.builder().name("w3").status(WorkflowStatus.RUNNING).metadata(Map.of()).createdAt(Instant.now()).updatedAt(Instant.now()).build());

        List<Map<String, Object>> counts = workflowRepository.countByStatus();
        assertThat(counts).isNotEmpty();

        long createdCount = counts.stream()
                .filter(m -> "CREATED".equals(m.get("status")))
                .mapToLong(m -> ((Number) m.get("cnt")).longValue())
                .findFirst()
                .orElse(0L);

        long runningCount = counts.stream()
                .filter(m -> "RUNNING".equals(m.get("status")))
                .mapToLong(m -> ((Number) m.get("cnt")).longValue())
                .findFirst()
                .orElse(0L);

        assertThat(createdCount).isEqualTo(2L);
        assertThat(runningCount).isEqualTo(1L);
    }

    @Test
    @DisplayName("Should find workflows by status ordered by created_at DESC")
    void shouldFindByStatus() {
        workflowRepository.save(Workflow.builder()
                .name("order-1")
                .status(WorkflowStatus.CREATED)
                .metadata(Map.of())
                .createdAt(Instant.now().minusSeconds(60))
                .updatedAt(Instant.now())
                .build());

        workflowRepository.save(Workflow.builder()
                .name("order-2")
                .status(WorkflowStatus.CREATED)
                .metadata(Map.of())
                .createdAt(Instant.now())
                .updatedAt(Instant.now())
                .build());

        List<Workflow> createdWorkflows = workflowRepository.findByStatus("CREATED");
        assertThat(createdWorkflows).hasSize(2);
        assertThat(createdWorkflows.get(0).getName()).isEqualTo("order-2");
        assertThat(createdWorkflows.get(1).getName()).isEqualTo("order-1");
    }

    @Test
    @DisplayName("Should throw OptimisticLockingFailureException when concurrent update occurs")
    void shouldFailOnOptimisticLockConflict() {
        Workflow wf = workflowRepository.save(Workflow.builder()
                .name("concurrent-flow")
                .status(WorkflowStatus.CREATED)
                .metadata(Map.of())
                .createdAt(Instant.now())
                .updatedAt(Instant.now())
                .build());

        assertThat(wf.getVersion()).isEqualTo(0);

        // Fetch two instances of the same workflow
        Workflow instance1 = workflowRepository.findById(wf.getId()).orElseThrow();
        Workflow instance2 = workflowRepository.findById(wf.getId()).orElseThrow();

        // Update first instance -> version becomes 1
        instance1.setDescription("Updated by thread 1");
        Workflow savedInstance1 = workflowRepository.save(instance1);
        assertThat(savedInstance1.getVersion()).isEqualTo(1);

        // Attempt to update second instance with stale version 0 -> should fail
        instance2.setDescription("Updated by thread 2");
        org.junit.jupiter.api.Assertions.assertThrows(
                org.springframework.dao.OptimisticLockingFailureException.class,
                () -> workflowRepository.save(instance2)
        );
    }
}
