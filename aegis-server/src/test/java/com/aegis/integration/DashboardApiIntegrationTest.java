package com.aegis.integration;

import com.aegis.dto.dashboard.DashboardQueueResponse;
import com.aegis.dto.dashboard.DashboardStatsResponse;
import com.aegis.dto.dashboard.DashboardTimelineItem;
import com.aegis.dto.response.WorkerResponse;
import com.aegis.model.enums.TaskStatus;
import com.aegis.model.enums.TaskType;
import com.aegis.model.enums.WorkerStatus;
import com.aegis.model.enums.WorkflowStatus;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class DashboardApiIntegrationTest extends BaseIntegrationTest {

    private UUID createWorkflow(String name, WorkflowStatus status) {
        UUID id = UUID.randomUUID();
        jdbcTemplate.update("""
            INSERT INTO workflows (id, name, status, created_at, updated_at)
            VALUES (?, ?, ?, NOW(), NOW())
            """, id, name, status.name());
        return id;
    }

    private UUID createTask(UUID workflowId, String name, TaskStatus status, int priority, TaskType type) {
        UUID id = UUID.randomUUID();
        jdbcTemplate.update("""
            INSERT INTO tasks (id, workflow_id, name, type, status, priority, max_retries, retry_count,
                               retry_backoff_base_seconds, timeout_seconds, heartbeat_timeout_seconds,
                               payload, created_at, updated_at, queued_at)
            VALUES (?, ?, ?, ?, ?, ?, 3, 0, 2, 300, 30, '{}'::jsonb, NOW(), NOW(), NOW())
            """, id, workflowId, name, type.name(), status.name(), priority);
        return id;
    }

    private UUID registerWorker(String name, WorkerStatus status) {
        UUID id = UUID.randomUUID();
        jdbcTemplate.update("""
            INSERT INTO workers (id, name, status, capabilities, max_concurrency, current_tasks, registered_at, last_heartbeat_at)
            VALUES (?, ?, ?, '["STANDARD"]'::jsonb, 5, 1, NOW(), NOW())
            """, id, name, status.name());
        return id;
    }

    private void recordTaskAttempt(UUID taskId, UUID workerId, int attemptNumber, String status, long durationMs, String errorMsg) {
        UUID attemptId = UUID.randomUUID();
        jdbcTemplate.update("""
            INSERT INTO task_attempts (id, task_id, worker_id, attempt_number, status, started_at, completed_at, error_message)
            VALUES (?, ?, ?, ?, ?, NOW() - (CAST(? AS TEXT) || ' milliseconds')::INTERVAL, NOW(), ?)
            """, attemptId, taskId, workerId, attemptNumber, status, durationMs, errorMsg);
    }

    @Test
    @DisplayName("AC1: GET /api/v1/dashboard/stats returns correct aggregated metrics")
    void getDashboardStatsReturnsCorrectAggregates() {
        // Seed 2 workflows
        createWorkflow("wf-alpha", WorkflowStatus.RUNNING);
        createWorkflow("wf-beta", WorkflowStatus.COMPLETED);

        // Seed 3 tasks
        UUID wf = createWorkflow("wf-gamma", WorkflowStatus.RUNNING);
        createTask(wf, "task-1", TaskStatus.QUEUED, 100, TaskType.STANDARD);
        createTask(wf, "task-2", TaskStatus.QUEUED, 50, TaskType.STANDARD);
        createTask(wf, "task-3", TaskStatus.SUCCEEDED, 100, TaskType.AGENT);

        // Seed 2 workers
        registerWorker("worker-1", WorkerStatus.ACTIVE);
        registerWorker("worker-2", WorkerStatus.OFFLINE);

        // Call /api/v1/dashboard/stats
        ResponseEntity<DashboardStatsResponse> response = restTemplate.getForEntity(
                baseUrl("/api/v1/dashboard/stats"), DashboardStatsResponse.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        DashboardStatsResponse stats = response.getBody();
        assertThat(stats).isNotNull();

        assertThat(stats.totalWorkflows()).isEqualTo(3L);
        assertThat(stats.workflows().get("RUNNING")).isEqualTo(2L);
        assertThat(stats.workflows().get("COMPLETED")).isEqualTo(1L);

        assertThat(stats.totalTasks()).isEqualTo(3L);
        assertThat(stats.tasks().get("QUEUED")).isEqualTo(2L);
        assertThat(stats.tasks().get("SUCCEEDED")).isEqualTo(1L);

        assertThat(stats.queueDepth()).isEqualTo(2);
        assertThat(stats.activeWorkers()).isEqualTo(1);
        assertThat(stats.totalWorkers()).isEqualTo(2L);
        assertThat(stats.deadLetterTotal()).isEqualTo(0L);
        assertThat(stats.oldestQueuedAgeSeconds()).isGreaterThanOrEqualTo(0.0);
    }

    @Test
    @DisplayName("AC1: GET /api/v1/dashboard/workers returns worker list with health status")
    void getDashboardWorkersReturnsList() {
        registerWorker("node-1", WorkerStatus.ACTIVE);
        registerWorker("node-2", WorkerStatus.OFFLINE);

        ResponseEntity<List<WorkerResponse>> response = restTemplate.exchange(
                baseUrl("/api/v1/dashboard/workers"),
                HttpMethod.GET,
                null,
                new ParameterizedTypeReference<>() {}
        );

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        List<WorkerResponse> workers = response.getBody();
        assertThat(workers).isNotNull();
        assertThat(workers).hasSize(2);

        assertThat(workers).extracting(WorkerResponse::name)
                .containsExactlyInAnyOrder("node-1", "node-2");
        assertThat(workers).extracting(WorkerResponse::status)
                .containsExactlyInAnyOrder("ACTIVE", "OFFLINE");
    }

    @Test
    @DisplayName("AC1: GET /api/v1/dashboard/queue returns queue depth by priority and by type")
    void getDashboardQueueReturnsBreakdowns() {
        UUID wf = createWorkflow("queue-wf", WorkflowStatus.RUNNING);
        createTask(wf, "q-task-1", TaskStatus.QUEUED, 100, TaskType.STANDARD);
        createTask(wf, "q-task-2", TaskStatus.QUEUED, 100, TaskType.AGENT);
        createTask(wf, "q-task-3", TaskStatus.QUEUED, 50, TaskType.STANDARD);
        // A non-queued task should not count towards queue depth
        createTask(wf, "q-task-4", TaskStatus.SUCCEEDED, 100, TaskType.STANDARD);

        ResponseEntity<DashboardQueueResponse> response = restTemplate.getForEntity(
                baseUrl("/api/v1/dashboard/queue"), DashboardQueueResponse.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        DashboardQueueResponse queue = response.getBody();
        assertThat(queue).isNotNull();

        assertThat(queue.totalDepth()).isEqualTo(3);
        assertThat(queue.oldestQueuedAgeSeconds()).isGreaterThanOrEqualTo(0.0);
        assertThat(queue.byPriority()).containsEntry(100, 2L).containsEntry(50, 1L);
        assertThat(queue.byType()).containsEntry("STANDARD", 2L).containsEntry("AGENT", 1L);
    }

    @Test
    @DisplayName("AC1: GET /api/v1/dashboard/timeline returns recent task attempts with execution details")
    void getDashboardTimelineReturnsRecentAttempts() {
        UUID wf = createWorkflow("timeline-wf", WorkflowStatus.RUNNING);
        UUID task1 = createTask(wf, "payment-auth", TaskStatus.SUCCEEDED, 100, TaskType.STANDARD);
        UUID task2 = createTask(wf, "email-receipt", TaskStatus.FAILED, 50, TaskType.STANDARD);
        UUID workerId = registerWorker("exec-worker", WorkerStatus.ACTIVE);

        recordTaskAttempt(task1, workerId, 1, "SUCCEEDED", 350L, null);
        recordTaskAttempt(task2, workerId, 1, "FAILED", 120L, "SMTP server timed out");

        ResponseEntity<List<DashboardTimelineItem>> response = restTemplate.exchange(
                baseUrl("/api/v1/dashboard/timeline?limit=10"),
                HttpMethod.GET,
                null,
                new ParameterizedTypeReference<>() {}
        );

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        List<DashboardTimelineItem> timeline = response.getBody();
        assertThat(timeline).isNotNull();
        assertThat(timeline).hasSize(2);

        DashboardTimelineItem item1 = timeline.stream()
                .filter(i -> "payment-auth".equals(i.taskName()))
                .findFirst().orElseThrow();
        assertThat(item1.status()).isEqualTo("SUCCEEDED");
        assertThat(item1.workerName()).isEqualTo("exec-worker");
        assertThat(item1.durationMs()).isNotNull();
        assertThat(item1.errorMessage()).isNull();

        DashboardTimelineItem item2 = timeline.stream()
                .filter(i -> "email-receipt".equals(i.taskName()))
                .findFirst().orElseThrow();
        assertThat(item2.status()).isEqualTo("FAILED");
        assertThat(item2.workerName()).isEqualTo("exec-worker");
        assertThat(item2.errorMessage()).isEqualTo("SMTP server timed out");
    }
}
