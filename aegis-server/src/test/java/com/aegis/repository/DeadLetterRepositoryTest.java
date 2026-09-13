package com.aegis.repository;

import com.aegis.model.DeadLetterEntry;
import com.aegis.model.Task;
import com.aegis.model.Workflow;
import com.aegis.model.enums.TaskStatus;
import com.aegis.model.enums.TaskType;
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
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@Testcontainers
class DeadLetterRepositoryTest {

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
    private DeadLetterRepository deadLetterRepository;

    @Autowired
    private TaskRepository taskRepository;

    @Autowired
    private WorkflowRepository workflowRepository;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    private UUID workflowId1;
    private UUID workflowId2;
    private UUID taskId1;
    private UUID taskId2;

    @BeforeEach
    void setUp() {
        jdbcTemplate.execute("DELETE FROM dead_letter_queue");
        jdbcTemplate.execute("DELETE FROM task_attempts");
        jdbcTemplate.execute("DELETE FROM task_dependencies");
        jdbcTemplate.execute("DELETE FROM tasks");
        jdbcTemplate.execute("DELETE FROM workflows");

        Workflow wf1 = workflowRepository.save(Workflow.builder()
                .name("wf-1")
                .status(WorkflowStatus.RUNNING)
                .metadata(Map.of())
                .createdAt(Instant.now())
                .updatedAt(Instant.now())
                .build());

        Workflow wf2 = workflowRepository.save(Workflow.builder()
                .name("wf-2")
                .status(WorkflowStatus.RUNNING)
                .metadata(Map.of())
                .createdAt(Instant.now())
                .updatedAt(Instant.now())
                .build());

        Task t1 = taskRepository.save(Task.builder()
                .workflowId(wf1.getId())
                .name("t1-fail")
                .type(TaskType.STANDARD)
                .status(TaskStatus.DEAD_LETTERED)
                .priority(0)
                .payload(Map.of("key", "val1"))
                .createdAt(Instant.now())
                .updatedAt(Instant.now())
                .build());

        Task t2 = taskRepository.save(Task.builder()
                .workflowId(wf2.getId())
                .name("t2-fail")
                .type(TaskType.STANDARD)
                .status(TaskStatus.DEAD_LETTERED)
                .priority(0)
                .payload(Map.of("key", "val2"))
                .createdAt(Instant.now())
                .updatedAt(Instant.now())
                .build());

        this.workflowId1 = wf1.getId();
        this.workflowId2 = wf2.getId();
        this.taskId1 = t1.getId();
        this.taskId2 = t2.getId();
    }

    @Test
    @DisplayName("Should save, find, count and delete dead letter entries")
    void shouldSaveAndManageDeadLetterEntries() {
        Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);

        DeadLetterEntry entry1 = DeadLetterEntry.builder()
                .taskId(taskId1)
                .workflowId(workflowId1)
                .taskName("t1-fail")
                .reason("MAX_RETRIES_EXCEEDED")
                .lastError("Backend service unavailable")
                .totalAttempts(4)
                .originalPayload(Map.of("key", "val1"))
                .deadLetteredAt(now.minus(10, ChronoUnit.MINUTES))
                .build();

        DeadLetterEntry entry2 = DeadLetterEntry.builder()
                .taskId(taskId2)
                .workflowId(workflowId2)
                .taskName("t2-fail")
                .reason("FATAL_ERROR")
                .lastError("Unrecoverable schema failure")
                .totalAttempts(1)
                .originalPayload(Map.of("key", "val2"))
                .deadLetteredAt(now)
                .build();

        DeadLetterEntry saved1 = deadLetterRepository.save(entry1);
        DeadLetterEntry saved2 = deadLetterRepository.save(entry2);

        assertThat(saved1.getId()).isNotNull();
        assertThat(saved2.getId()).isNotNull();

        // Total count
        assertThat(deadLetterRepository.countTotal()).isEqualTo(2);

        // Count filtered by workflowId1
        assertThat(deadLetterRepository.countFiltered(workflowId1)).isEqualTo(1);
        // Count filtered by null (all)
        assertThat(deadLetterRepository.countFiltered(null)).isEqualTo(2);

        // Filtered lookup for workflowId1
        List<DeadLetterEntry> wf1List = deadLetterRepository.findFiltered(workflowId1, 10, 0);
        assertThat(wf1List).hasSize(1);
        assertThat(wf1List.get(0).getId()).isEqualTo(saved1.getId());
        assertThat(wf1List.get(0).getReason()).isEqualTo("MAX_RETRIES_EXCEEDED");
        assertThat(wf1List.get(0).getOriginalPayload()).containsEntry("key", "val1");

        // Filtered lookup with null workflowId (all, ordered by dead_lettered_at DESC)
        List<DeadLetterEntry> allList = deadLetterRepository.findFiltered(null, 10, 0);
        assertThat(allList).hasSize(2);
        assertThat(allList.get(0).getId()).isEqualTo(saved2.getId()); // more recent
        assertThat(allList.get(1).getId()).isEqualTo(saved1.getId());

        // Pagination limit 1 offset 0
        List<DeadLetterEntry> paged = deadLetterRepository.findFiltered(null, 1, 0);
        assertThat(paged).hasSize(1);
        assertThat(paged.get(0).getId()).isEqualTo(saved2.getId());

        // Delete by ID
        deadLetterRepository.deleteById(saved1.getId());
        Optional<DeadLetterEntry> deleted = deadLetterRepository.findById(saved1.getId());
        assertThat(deleted).isEmpty();
        assertThat(deadLetterRepository.countTotal()).isEqualTo(1);
    }
}
