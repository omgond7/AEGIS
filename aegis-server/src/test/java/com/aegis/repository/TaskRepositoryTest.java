package com.aegis.repository;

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
import java.util.*;
import java.util.concurrent.*;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@Testcontainers
class TaskRepositoryTest {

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
    private TaskRepository taskRepository;

    @Autowired
    private WorkflowRepository workflowRepository;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    private UUID workflowId;

    @BeforeEach
    void setUp() {
        jdbcTemplate.execute("DELETE FROM task_dependencies");
        jdbcTemplate.execute("DELETE FROM task_attempts");
        jdbcTemplate.execute("DELETE FROM tasks");
        jdbcTemplate.execute("DELETE FROM workflows");

        Workflow workflow = workflowRepository.save(Workflow.builder()
                .name("test-pipeline")
                .status(WorkflowStatus.RUNNING)
                .metadata(Map.of())
                .createdAt(Instant.now())
                .updatedAt(Instant.now())
                .build());
        workflowId = workflow.getId();
    }

    @Test
    @DisplayName("Should batch create tasks with DAG dependencies")
    void shouldCreateBatchWithDependencies() {
        UUID t1 = UUID.randomUUID();
        UUID t2 = UUID.randomUUID();

        Task task1 = Task.builder()
                .id(t1)
                .workflowId(workflowId)
                .name("step-1")
                .type(TaskType.STANDARD)
                .priority(1)
                .payload(Map.of("data", "init"))
                .build();

        Task task2 = Task.builder()
                .id(t2)
                .workflowId(workflowId)
                .name("step-2")
                .type(TaskType.STANDARD)
                .priority(2)
                .payload(Map.of("data", "process"))
                .build();

        // t2 depends on t1
        taskRepository.createBatchWithDependencies(List.of(task1, task2), Map.of(t2, List.of(t1)));

        List<UUID> deps = taskRepository.getDependencies(t2);
        assertThat(deps).containsExactly(t1);

        List<UUID> dependents = taskRepository.getDependents(t1);
        assertThat(dependents).containsExactly(t2);
    }

    @Test
    @DisplayName("Should claim queued task and assign lease metadata")
    void shouldClaimQueuedTask() {
        UUID taskId = UUID.randomUUID();
        Task task = Task.builder()
                .id(taskId)
                .workflowId(workflowId)
                .name("claim-task")
                .type(TaskType.STANDARD)
                .priority(10)
                .payload(Map.of("k", "v"))
                .build();
        taskRepository.createBatchWithDependencies(List.of(task), Map.of());
        taskRepository.enqueueTasks(List.of(taskId));

        UUID workerId = UUID.randomUUID();
        Optional<Task> claimed = taskRepository.claimTask(workerId, List.of(TaskType.STANDARD));

        assertThat(claimed).isPresent();
        Task claimedTask = claimed.get();
        assertThat(claimedTask.getId()).isEqualTo(taskId);
        assertThat(claimedTask.getStatus()).isEqualTo(TaskStatus.LEASED);
        assertThat(claimedTask.getWorkerId()).isEqualTo(workerId);
        assertThat(claimedTask.getLeaseId()).isNotNull();
        assertThat(claimedTask.getLeaseExpiresAt()).isAfter(Instant.now());
        assertThat(claimedTask.getLeaseVersion()).isEqualTo(1);
    }

    @Test
    @DisplayName("Should return empty optional when no task is claimable")
    void shouldReturnEmptyWhenNoTaskAvailable() {
        Optional<Task> claimed = taskRepository.claimTask(UUID.randomUUID(), null);
        assertThat(claimed).isEmpty();
    }

    @Test
    @DisplayName("Two concurrent workers should never claim the same task (SKIP LOCKED)")
    void shouldPreventDoubleClaimingWithConcurrentWorkers() throws Exception {
        UUID t1 = UUID.randomUUID();
        UUID t2 = UUID.randomUUID();

        Task task1 = Task.builder().id(t1).workflowId(workflowId).name("t1").type(TaskType.STANDARD).priority(5).build();
        Task task2 = Task.builder().id(t2).workflowId(workflowId).name("t2").type(TaskType.STANDARD).priority(5).build();
        taskRepository.createBatchWithDependencies(List.of(task1, task2), Map.of());
        taskRepository.enqueueTasks(List.of(t1, t2));

        ExecutorService executor = Executors.newFixedThreadPool(2);
        UUID worker1 = UUID.randomUUID();
        UUID worker2 = UUID.randomUUID();

        Callable<Optional<Task>> claim1 = () -> taskRepository.claimTask(worker1, null);
        Callable<Optional<Task>> claim2 = () -> taskRepository.claimTask(worker2, null);

        Future<Optional<Task>> f1 = executor.submit(claim1);
        Future<Optional<Task>> f2 = executor.submit(claim2);

        Optional<Task> r1 = f1.get(5, TimeUnit.SECONDS);
        Optional<Task> r2 = f2.get(5, TimeUnit.SECONDS);
        executor.shutdown();

        assertThat(r1).isPresent();
        assertThat(r2).isPresent();
        assertThat(r1.get().getId()).isNotEqualTo(r2.get().getId());
    }

    @Test
    @DisplayName("Complete task should succeed with valid lease and fail with stale lease")
    void shouldHandleCompleteTaskLeaseVerification() {
        UUID taskId = UUID.randomUUID();
        taskRepository.createBatchWithDependencies(
                List.of(Task.builder().id(taskId).workflowId(workflowId).name("comp-task").type(TaskType.STANDARD).build()),
                Map.of()
        );
        taskRepository.enqueueTasks(List.of(taskId));

        Task claimed = taskRepository.claimTask(UUID.randomUUID(), null).orElseThrow();
        UUID validLease = claimed.getLeaseId();
        UUID wrongLease = UUID.randomUUID();

        // Stale lease attempt returns 0
        int failedUpdate = taskRepository.completeTask(taskId, wrongLease, "{\"out\":1}");
        assertThat(failedUpdate).isEqualTo(0);

        // Valid lease attempt succeeds
        int successUpdate = taskRepository.completeTask(taskId, validLease, "{\"out\":1}");
        assertThat(successUpdate).isEqualTo(1);

        Task completed = taskRepository.findById(taskId).orElseThrow();
        assertThat(completed.getStatus()).isEqualTo(TaskStatus.SUCCEEDED);
        assertThat(completed.getResult()).containsEntry("out", 1);
        assertThat(completed.getCompletedAt()).isNotNull();
    }

    @Test
    @DisplayName("Fail task should update status and error message with valid lease")
    void shouldHandleFailTask() {
        UUID taskId = UUID.randomUUID();
        taskRepository.createBatchWithDependencies(
                List.of(Task.builder().id(taskId).workflowId(workflowId).name("fail-task").type(TaskType.STANDARD).build()),
                Map.of()
        );
        taskRepository.enqueueTasks(List.of(taskId));

        Task claimed = taskRepository.claimTask(UUID.randomUUID(), null).orElseThrow();
        int rows = taskRepository.failTask(taskId, claimed.getLeaseId(), "Out of memory");
        assertThat(rows).isEqualTo(1);

        Task failed = taskRepository.findById(taskId).orElseThrow();
        assertThat(failed.getStatus()).isEqualTo(TaskStatus.FAILED);
        assertThat(failed.getErrorMessage()).isEqualTo("Out of memory");
    }

    @Test
    @DisplayName("Extend lease should update expiry timestamp with valid lease")
    void shouldExtendLease() {
        UUID taskId = UUID.randomUUID();
        taskRepository.createBatchWithDependencies(
                List.of(Task.builder().id(taskId).workflowId(workflowId).name("extend-task").type(TaskType.STANDARD).build()),
                Map.of()
        );
        taskRepository.enqueueTasks(List.of(taskId));

        Task claimed = taskRepository.claimTask(UUID.randomUUID(), null).orElseThrow();
        Instant newExpiry = Instant.now().plusSeconds(600);

        int rows = taskRepository.extendLease(taskId, claimed.getLeaseId(), newExpiry);
        assertThat(rows).isEqualTo(1);

        Task updated = taskRepository.findById(taskId).orElseThrow();
        assertThat(updated.getLeaseExpiresAt()).isAfter(claimed.getLeaseExpiresAt());

        // Stale lease
        int stale = taskRepository.extendLease(taskId, UUID.randomUUID(), newExpiry);
        assertThat(stale).isEqualTo(0);
    }

    @Test
    @DisplayName("Should reclaim expired leases and reset tasks to QUEUED")
    void shouldReclaimExpiredLeases() {
        UUID taskId = UUID.randomUUID();
        taskRepository.createBatchWithDependencies(
                List.of(Task.builder().id(taskId).workflowId(workflowId).name("stale-task").type(TaskType.STANDARD).build()),
                Map.of()
        );
        taskRepository.enqueueTasks(List.of(taskId));
        assertThat(taskRepository.claimTask(UUID.randomUUID(), null)).isPresent();

        // Artificially expire lease in database
        jdbcTemplate.update("UPDATE tasks SET lease_expires_at = NOW() - INTERVAL '10 seconds' WHERE id = ?", taskId);

        List<Task> reclaimed = taskRepository.reclaimExpiredLeases();
        assertThat(reclaimed).hasSize(1);
        assertThat(reclaimed.get(0).getId()).isEqualTo(taskId);
        assertThat(reclaimed.get(0).getStatus()).isEqualTo(TaskStatus.QUEUED);
        assertThat(reclaimed.get(0).getWorkerId()).isNull();
        assertThat(reclaimed.get(0).getLeaseId()).isNull();
        assertThat(reclaimed.get(0).getRetryCount()).isEqualTo(1);
    }

    @Test
    @DisplayName("FindReadyTasks should only return tasks when all dependencies are SUCCEEDED")
    void shouldFindReadyTasksRespectingDependencies() {
        UUID t1 = UUID.randomUUID();
        UUID t2 = UUID.randomUUID();

        Task task1 = Task.builder().id(t1).workflowId(workflowId).name("dep1").type(TaskType.STANDARD).build();
        Task task2 = Task.builder().id(t2).workflowId(workflowId).name("dep2").type(TaskType.STANDARD).build();
        // t2 depends on t1
        taskRepository.createBatchWithDependencies(List.of(task1, task2), Map.of(t2, List.of(t1)));

        // Initially, t1 is ready (no deps), t2 is not ready (t1 is PENDING)
        List<Task> ready1 = taskRepository.findReadyTasks(workflowId);
        assertThat(ready1).extracting(Task::getId).containsExactly(t1);

        // Mark t1 as SUCCEEDED
        taskRepository.updateStatus(t1, "SUCCEEDED");

        // Now t2 should be ready
        List<Task> ready2 = taskRepository.findReadyTasks(workflowId);
        assertThat(ready2).extracting(Task::getId).containsExactly(t2);
    }

    @Test
    @DisplayName("Should return queue metrics and cancel workflow tasks")
    void shouldHandleMetricsAndCancellation() {
        UUID t1 = UUID.randomUUID();
        UUID t2 = UUID.randomUUID();
        taskRepository.createBatchWithDependencies(
                List.of(
                        Task.builder().id(t1).workflowId(workflowId).name("m1").type(TaskType.STANDARD).priority(10).build(),
                        Task.builder().id(t2).workflowId(workflowId).name("m2").type(TaskType.AGENT).priority(20).build()
                ),
                Map.of()
        );
        taskRepository.enqueueTasks(List.of(t1, t2));

        int depth = taskRepository.getQueueDepth();
        assertThat(depth).isEqualTo(2);

        List<Map<String, Object>> priorityDepth = taskRepository.getQueueDepthByPriority();
        assertThat(priorityDepth).hasSize(2);

        List<Map<String, Object>> typeDepth = taskRepository.getQueueDepthByType();
        assertThat(typeDepth).hasSize(2);

        double oldestAge = taskRepository.getOldestQueuedAge();
        assertThat(oldestAge).isGreaterThanOrEqualTo(0.0);

        List<Map<String, Object>> counts = taskRepository.countByStatusForWorkflow(workflowId);
        assertThat(counts).isNotEmpty();

        // Cancel workflow tasks
        int cancelled = taskRepository.cancelWorkflowTasks(workflowId);
        assertThat(cancelled).isEqualTo(2);
        assertThat(taskRepository.getQueueDepth()).isEqualTo(0);
    }

    @Test
    @DisplayName("Should dead-letter expired task when retry count meets or exceeds max retries")
    void shouldDeadLetterExpiredLeaseWhenMaxRetriesExceeded() {
        UUID taskId = UUID.randomUUID();
        taskRepository.createBatchWithDependencies(
                List.of(Task.builder()
                        .id(taskId)
                        .workflowId(workflowId)
                        .name("poison-pill-task")
                        .type(TaskType.STANDARD)
                        .maxRetries(2)
                        .build()),
                Map.of()
        );
        taskRepository.enqueueTasks(List.of(taskId));
        assertThat(taskRepository.claimTask(UUID.randomUUID(), null)).isPresent();

        // Artificially simulate 2 previous retries and expired lease
        jdbcTemplate.update("""
            UPDATE tasks
            SET retry_count = 2,
                lease_expires_at = NOW() - INTERVAL '10 seconds'
            WHERE id = ?
            """, taskId);

        List<Task> reclaimed = taskRepository.reclaimExpiredLeases();
        assertThat(reclaimed).hasSize(1);
        assertThat(reclaimed.get(0).getId()).isEqualTo(taskId);
        assertThat(reclaimed.get(0).getStatus()).isEqualTo(TaskStatus.DEAD_LETTERED);
        assertThat(reclaimed.get(0).getErrorMessage()).contains("Max retries exceeded");
        assertThat(reclaimed.get(0).getQueuedAt()).isNull();
        assertThat(reclaimed.get(0).getRetryCount()).isEqualTo(3);
    }
}
