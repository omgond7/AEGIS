package com.aegis.repository;

import com.aegis.model.Task;
import com.aegis.model.TaskAttempt;
import com.aegis.model.Worker;
import com.aegis.model.Workflow;
import com.aegis.model.enums.TaskStatus;
import com.aegis.model.enums.TaskType;
import com.aegis.model.enums.WorkerStatus;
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
class TaskAttemptRepositoryTest {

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
    private TaskAttemptRepository taskAttemptRepository;

    @Autowired
    private TaskRepository taskRepository;

    @Autowired
    private WorkflowRepository workflowRepository;

    @Autowired
    private WorkerRepository workerRepository;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    private UUID taskId;
    private UUID workerId;

    @BeforeEach
    void setUp() {
        jdbcTemplate.execute("DELETE FROM dead_letter_queue");
        jdbcTemplate.execute("DELETE FROM task_attempts");
        jdbcTemplate.execute("DELETE FROM task_dependencies");
        jdbcTemplate.execute("DELETE FROM tasks");
        jdbcTemplate.execute("DELETE FROM workflows");
        jdbcTemplate.execute("DELETE FROM workers");

        Workflow workflow = workflowRepository.save(Workflow.builder()
                .name("attempt-test-workflow")
                .status(WorkflowStatus.RUNNING)
                .metadata(Map.of())
                .createdAt(Instant.now())
                .updatedAt(Instant.now())
                .build());

        Task task = taskRepository.save(Task.builder()
                .workflowId(workflow.getId())
                .name("extract-step")
                .type(TaskType.STANDARD)
                .status(TaskStatus.RUNNING)
                .priority(1)
                .payload(Map.of("data", "sample"))
                .maxRetries(3)
                .timeoutSeconds(300)
                .heartbeatTimeoutSeconds(30)
                .createdAt(Instant.now())
                .updatedAt(Instant.now())
                .build());

        Worker worker = workerRepository.save(Worker.builder()
                .name("test-worker")
                .status(WorkerStatus.ACTIVE)
                .capabilities(List.of("general"))
                .registeredAt(Instant.now())
                .lastHeartbeatAt(Instant.now())
                .build());

        this.taskId = task.getId();
        this.workerId = worker.getId();
    }

    @Test
    @DisplayName("Should save and retrieve task attempts with result payload")
    void shouldSaveAndRetrieveTaskAttempt() {
        TaskAttempt attempt = TaskAttempt.builder()
                .taskId(taskId)
                .workerId(workerId)
                .attemptNumber(1)
                .status("FAILED")
                .startedAt(Instant.now().minus(5, ChronoUnit.MINUTES).truncatedTo(ChronoUnit.MICROS))
                .completedAt(Instant.now().minus(4, ChronoUnit.MINUTES).truncatedTo(ChronoUnit.MICROS))
                .errorMessage("Connection timed out")
                .result(Map.of("partial", "data"))
                .build();

        TaskAttempt saved = taskAttemptRepository.save(attempt);
        assertThat(saved.getId()).isNotNull();

        Optional<TaskAttempt> found = taskAttemptRepository.findById(saved.getId());
        assertThat(found).isPresent();
        assertThat(found.get().getTaskId()).isEqualTo(taskId);
        assertThat(found.get().getWorkerId()).isEqualTo(workerId);
        assertThat(found.get().getAttemptNumber()).isEqualTo(1);
        assertThat(found.get().getStatus()).isEqualTo("FAILED");
        assertThat(found.get().getErrorMessage()).isEqualTo("Connection timed out");
        assertThat(found.get().getResult()).containsEntry("partial", "data");
    }

    @Test
    @DisplayName("Should find attempts ordered by attempt number ascending")
    void shouldFindByTaskIdOrderByAttemptNumber() {
        Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);

        TaskAttempt a1 = taskAttemptRepository.save(TaskAttempt.builder()
                .taskId(taskId)
                .workerId(workerId)
                .attemptNumber(1)
                .status("FAILED")
                .startedAt(now.minus(10, ChronoUnit.MINUTES))
                .completedAt(now.minus(9, ChronoUnit.MINUTES))
                .errorMessage("NullPointerException")
                .build());

        TaskAttempt a2 = taskAttemptRepository.save(TaskAttempt.builder()
                .taskId(taskId)
                .workerId(workerId)
                .attemptNumber(2)
                .status("SUCCEEDED")
                .startedAt(now.minus(5, ChronoUnit.MINUTES))
                .completedAt(now.minus(4, ChronoUnit.MINUTES))
                .result(Map.of("status", "ok"))
                .build());

        List<TaskAttempt> attempts = taskAttemptRepository.findByTaskIdOrderByAttemptNumber(taskId);
        assertThat(attempts).hasSize(2);
        assertThat(attempts.get(0).getAttemptNumber()).isEqualTo(1);
        assertThat(attempts.get(0).getId()).isEqualTo(a1.getId());
        assertThat(attempts.get(1).getAttemptNumber()).isEqualTo(2);
        assertThat(attempts.get(1).getId()).isEqualTo(a2.getId());
    }

    @Test
    @DisplayName("Should find latest attempt by task ID")
    void shouldFindLatestByTaskId() {
        Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);

        taskAttemptRepository.save(TaskAttempt.builder()
                .taskId(taskId)
                .workerId(workerId)
                .attemptNumber(1)
                .status("FAILED")
                .startedAt(now.minus(10, ChronoUnit.MINUTES))
                .build());

        TaskAttempt a2 = taskAttemptRepository.save(TaskAttempt.builder()
                .taskId(taskId)
                .workerId(workerId)
                .attemptNumber(2)
                .status("SUCCEEDED")
                .startedAt(now.minus(5, ChronoUnit.MINUTES))
                .build());

        Optional<TaskAttempt> latest = taskAttemptRepository.findLatestByTaskId(taskId);
        assertThat(latest).isPresent();
        assertThat(latest.get().getId()).isEqualTo(a2.getId());
        assertThat(latest.get().getAttemptNumber()).isEqualTo(2);

        Optional<TaskAttempt> noAttempts = taskAttemptRepository.findLatestByTaskId(UUID.randomUUID());
        assertThat(noAttempts).isEmpty();
    }

    @Test
    @DisplayName("Should get max attempt number or 0 if none")
    void shouldGetMaxAttemptNumber() {
        assertThat(taskAttemptRepository.getMaxAttemptNumber(taskId)).isZero();

        taskAttemptRepository.save(TaskAttempt.builder()
                .taskId(taskId)
                .workerId(workerId)
                .attemptNumber(1)
                .status("FAILED")
                .startedAt(Instant.now())
                .build());

        taskAttemptRepository.save(TaskAttempt.builder()
                .taskId(taskId)
                .workerId(workerId)
                .attemptNumber(2)
                .status("FAILED")
                .startedAt(Instant.now())
                .build());

        taskAttemptRepository.save(TaskAttempt.builder()
                .taskId(taskId)
                .workerId(workerId)
                .attemptNumber(5)
                .status("SUCCEEDED")
                .startedAt(Instant.now())
                .build());

        assertThat(taskAttemptRepository.getMaxAttemptNumber(taskId)).isEqualTo(5);
        assertThat(taskAttemptRepository.getMaxAttemptNumber(UUID.randomUUID())).isZero();
    }
}
