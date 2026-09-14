package com.aegis.repository;

import com.aegis.model.Worker;
import com.aegis.model.enums.WorkerStatus;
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
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@Testcontainers
class WorkerRepositoryTest {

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
    private WorkerRepository workerRepository;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @BeforeEach
    void cleanUp() {
        jdbcTemplate.execute("DELETE FROM task_attempts");
        jdbcTemplate.execute("DELETE FROM tasks");
        jdbcTemplate.execute("DELETE FROM workers");
    }

    @Test
    @DisplayName("Should save and retrieve worker with capabilities JSONB")
    void shouldSaveAndRetrieveWorker() {
        Worker worker = Worker.builder()
                .name("worker-node-1")
                .status(WorkerStatus.ACTIVE)
                .capabilities(List.of("compute", "gpu", "high-memory"))
                .maxConcurrency(10)
                .currentTasks(0)
                .registeredAt(Instant.now().truncatedTo(ChronoUnit.MICROS))
                .lastHeartbeatAt(Instant.now().truncatedTo(ChronoUnit.MICROS))
                .build();

        Worker saved = workerRepository.save(worker);
        assertThat(saved.getId()).isNotNull();

        Optional<Worker> found = workerRepository.findById(saved.getId());
        assertThat(found).isPresent();
        assertThat(found.get().getName()).isEqualTo("worker-node-1");
        assertThat(found.get().getStatus()).isEqualTo(WorkerStatus.ACTIVE);
        assertThat(found.get().getCapabilities()).containsExactly("compute", "gpu", "high-memory");
        assertThat(found.get().getMaxConcurrency()).isEqualTo(10);
        assertThat(found.get().getCurrentTasks()).isEqualTo(0);
    }

    @Test
    @DisplayName("Should find workers ordered by registered_at DESC")
    void shouldFindAllOrdered() {
        Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);

        Worker w1 = workerRepository.save(Worker.builder()
                .name("worker-old")
                .status(WorkerStatus.ACTIVE)
                .capabilities(List.of("general"))
                .maxConcurrency(5)
                .currentTasks(0)
                .registeredAt(now.minus(10, ChronoUnit.MINUTES))
                .lastHeartbeatAt(now)
                .build());

        Worker w2 = workerRepository.save(Worker.builder()
                .name("worker-new")
                .status(WorkerStatus.ACTIVE)
                .capabilities(List.of("general"))
                .maxConcurrency(5)
                .currentTasks(0)
                .registeredAt(now.minus(1, ChronoUnit.MINUTES))
                .lastHeartbeatAt(now)
                .build());

        List<Worker> ordered = workerRepository.findAllOrdered();
        assertThat(ordered).hasSize(2);
        assertThat(ordered.get(0).getId()).isEqualTo(w2.getId());
        assertThat(ordered.get(1).getId()).isEqualTo(w1.getId());
    }

    @Test
    @DisplayName("Should find workers by status")
    void shouldFindByStatus() {
        workerRepository.save(Worker.builder()
                .name("worker-active")
                .status(WorkerStatus.ACTIVE)
                .capabilities(List.of("cpu"))
                .maxConcurrency(5)
                .registeredAt(Instant.now())
                .lastHeartbeatAt(Instant.now())
                .build());

        workerRepository.save(Worker.builder()
                .name("worker-draining")
                .status(WorkerStatus.DRAINING)
                .capabilities(List.of("cpu"))
                .maxConcurrency(5)
                .registeredAt(Instant.now())
                .lastHeartbeatAt(Instant.now())
                .build());

        List<Worker> activeWorkers = workerRepository.findByStatus("ACTIVE");
        assertThat(activeWorkers).hasSize(1);
        assertThat(activeWorkers.get(0).getName()).isEqualTo("worker-active");

        List<Worker> drainingWorkers = workerRepository.findByStatus("DRAINING");
        assertThat(drainingWorkers).hasSize(1);
        assertThat(drainingWorkers.get(0).getName()).isEqualTo("worker-draining");
    }

    @Test
    @DisplayName("Should update worker heartbeat")
    void shouldUpdateHeartbeat() {
        Instant past = Instant.now().minus(1, ChronoUnit.HOURS).truncatedTo(ChronoUnit.MICROS);

        Worker worker = workerRepository.save(Worker.builder()
                .name("worker-heartbeat")
                .status(WorkerStatus.ACTIVE)
                .capabilities(List.of("cpu"))
                .maxConcurrency(5)
                .registeredAt(past)
                .lastHeartbeatAt(past)
                .build());

        int updated = workerRepository.heartbeat(worker.getId());
        assertThat(updated).isEqualTo(1);

        Worker refreshed = workerRepository.findById(worker.getId()).orElseThrow();
        assertThat(refreshed.getLastHeartbeatAt()).isAfter(past);

        int nonExistent = workerRepository.heartbeat(UUID.randomUUID());
        assertThat(nonExistent).isZero();
    }

    @Test
    @DisplayName("Should mark stale active workers as OFFLINE based on threshold")
    void shouldMarkStaleOffline() {
        Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);

        Worker freshWorker = workerRepository.save(Worker.builder()
                .name("fresh-worker")
                .status(WorkerStatus.ACTIVE)
                .capabilities(List.of("cpu"))
                .maxConcurrency(5)
                .registeredAt(now)
                .lastHeartbeatAt(now)
                .build());

        Worker staleWorker = workerRepository.save(Worker.builder()
                .name("stale-worker")
                .status(WorkerStatus.ACTIVE)
                .capabilities(List.of("cpu"))
                .maxConcurrency(5)
                .registeredAt(now.minus(10, ChronoUnit.MINUTES))
                .lastHeartbeatAt(now.minus(5, ChronoUnit.MINUTES))
                .build());

        // Threshold = 60,000ms (1 minute)
        int markedCount = workerRepository.markStaleOffline(60_000L);
        assertThat(markedCount).isEqualTo(1);

        Worker staleRefreshed = workerRepository.findById(staleWorker.getId()).orElseThrow();
        assertThat(staleRefreshed.getStatus()).isEqualTo(WorkerStatus.OFFLINE);

        Worker freshRefreshed = workerRepository.findById(freshWorker.getId()).orElseThrow();
        assertThat(freshRefreshed.getStatus()).isEqualTo(WorkerStatus.ACTIVE);
    }

    @Test
    @DisplayName("Should count active workers")
    void shouldCountActive() {
        assertThat(workerRepository.countActive()).isZero();

        workerRepository.save(Worker.builder()
                .name("w1")
                .status(WorkerStatus.ACTIVE)
                .capabilities(List.of())
                .registeredAt(Instant.now())
                .lastHeartbeatAt(Instant.now())
                .build());

        workerRepository.save(Worker.builder()
                .name("w2")
                .status(WorkerStatus.OFFLINE)
                .capabilities(List.of())
                .registeredAt(Instant.now())
                .lastHeartbeatAt(Instant.now())
                .build());

        assertThat(workerRepository.countActive()).isEqualTo(1);
    }

    @Test
    @DisplayName("Should update status and current tasks")
    void shouldUpdateStatusAndCurrentTasks() {
        Worker worker = workerRepository.save(Worker.builder()
                .name("worker-tasks")
                .status(WorkerStatus.ACTIVE)
                .capabilities(List.of("gpu"))
                .maxConcurrency(5)
                .currentTasks(2)
                .registeredAt(Instant.now())
                .lastHeartbeatAt(Instant.now())
                .build());

        int statusUpdated = workerRepository.updateStatus(worker.getId(), "DRAINING");
        assertThat(statusUpdated).isEqualTo(1);

        int tasksIncremented = workerRepository.updateCurrentTasks(worker.getId(), 2);
        assertThat(tasksIncremented).isEqualTo(1);

        Worker refreshed = workerRepository.findById(worker.getId()).orElseThrow();
        assertThat(refreshed.getStatus()).isEqualTo(WorkerStatus.DRAINING);
        assertThat(refreshed.getCurrentTasks()).isEqualTo(4);

        int tasksDecremented = workerRepository.updateCurrentTasks(worker.getId(), -3);
        assertThat(tasksDecremented).isEqualTo(1);

        refreshed = workerRepository.findById(worker.getId()).orElseThrow();
        assertThat(refreshed.getCurrentTasks()).isEqualTo(1);

        // Attempting to decrement by more than existing tasks floors at 0
        int clampedDecrement = workerRepository.updateCurrentTasks(worker.getId(), -10);
        assertThat(clampedDecrement).isEqualTo(1);

        refreshed = workerRepository.findById(worker.getId()).orElseThrow();
        assertThat(refreshed.getCurrentTasks()).isEqualTo(0);
    }
}
