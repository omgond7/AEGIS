package com.aegis.config;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest
@Testcontainers
class DatabaseSchemaIntegrationTest {

    @Container
    @SuppressWarnings("resource")
    static final PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("aegis")
            .withUsername("aegis")
            .withPassword("aegis");

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        registry.add("spring.flyway.enabled", () -> "true");
        registry.add("spring.flyway.locations", () -> "classpath:db/migration");
    }

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private Flyway flyway;

    @Test
    @DisplayName("Flyway should have successfully applied V1 migration")
    void shouldHaveAppliedV1Migration() {
        var appliedMigrations = flyway.info().applied();
        assertThat(appliedMigrations).hasSize(1);
        assertThat(appliedMigrations[0].getVersion().getVersion()).isEqualTo("1");
        assertThat(appliedMigrations[0].getDescription()).isEqualTo("init schema");
        assertThat(appliedMigrations[0].getState().isApplied()).isTrue();
    }

    @Test
    @DisplayName("All 7 core database tables should exist in public schema")
    void shouldHaveAllSevenTables() {
        List<String> tables = jdbcTemplate.queryForList(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public' AND table_type = 'BASE TABLE'",
                String.class
        );

        assertThat(tables).contains(
                "workflows",
                "tasks",
                "task_dependencies",
                "task_attempts",
                "dead_letter_queue",
                "workers",
                "idempotency_keys"
        );
    }

    @Test
    @DisplayName("All critical indexes from blueprint should exist")
    void shouldHaveAllExpectedIndexes() {
        List<String> indexes = jdbcTemplate.queryForList(
                "SELECT indexname FROM pg_indexes WHERE schemaname = 'public'",
                String.class
        );

        assertThat(indexes).contains(
                "idx_workflows_status",
                "idx_tasks_queue",
                "idx_tasks_lease_expiry",
                "idx_tasks_workflow_id",
                "idx_tasks_worker_id",
                "idx_tasks_idempotency",
                "idx_task_deps_depends_on",
                "idx_attempts_task_id",
                "idx_dlq_workflow_id",
                "idx_dlq_dead_lettered_at",
                "idx_workers_status",
                "idx_workers_heartbeat",
                "idx_idempotency_key",
                "idx_idempotency_expires"
        );
    }

    @Test
    @DisplayName("Check constraint should reject invalid workflow status")
    void shouldRejectInvalidWorkflowStatus() {
        assertThatThrownBy(() -> jdbcTemplate.execute(
                "INSERT INTO workflows (name, status) VALUES ('test-wf', 'INVALID_STATUS')"
        )).isInstanceOf(DataIntegrityViolationException.class);
    }

    @Test
    @DisplayName("Check constraint should reject invalid task status and type")
    void shouldRejectInvalidTaskFields() {
        // First insert valid workflow
        jdbcTemplate.execute("INSERT INTO workflows (id, name, status) VALUES ('00000000-0000-0000-0000-000000000001', 'wf1', 'CREATED')");

        // Invalid task status
        assertThatThrownBy(() -> jdbcTemplate.execute(
                "INSERT INTO tasks (workflow_id, name, status) VALUES ('00000000-0000-0000-0000-000000000001', 't1', 'INVALID_STATUS')"
        )).isInstanceOf(DataIntegrityViolationException.class);

        // Invalid task type
        assertThatThrownBy(() -> jdbcTemplate.execute(
                "INSERT INTO tasks (workflow_id, name, type) VALUES ('00000000-0000-0000-0000-000000000001', 't1', 'INVALID_TYPE')"
        )).isInstanceOf(DataIntegrityViolationException.class);
    }

    @Test
    @DisplayName("Foreign keys should cascade delete tasks and dependencies on workflow deletion")
    void shouldCascadeDelete() {
        jdbcTemplate.execute("INSERT INTO workflows (id, name, status) VALUES ('00000000-0000-0000-0000-000000000002', 'wf-cascade', 'CREATED')");
        jdbcTemplate.execute("INSERT INTO tasks (id, workflow_id, name) VALUES ('00000000-0000-0000-0000-000000000003', '00000000-0000-0000-0000-000000000002', 'task-cascade')");

        // Delete workflow
        jdbcTemplate.execute("DELETE FROM workflows WHERE id = '00000000-0000-0000-0000-000000000002'");

        // Task should be automatically deleted
        Integer count = jdbcTemplate.queryForObject("SELECT count(*) FROM tasks WHERE id = '00000000-0000-0000-0000-000000000003'", Integer.class);
        assertThat(count).isEqualTo(0);
    }
}
