package com.aegis.integration;

import com.aegis.dto.dashboard.DashboardQueueResponse;
import com.aegis.dto.dashboard.DashboardStatsResponse;
import com.aegis.dto.dashboard.DashboardTimelineItem;
import com.aegis.dto.response.WorkerResponse;
import com.aegis.metrics.AegisMetrics;
import com.aegis.model.enums.TaskStatus;
import com.aegis.model.enums.TaskType;
import com.aegis.model.enums.WorkerStatus;
import com.aegis.model.enums.WorkflowStatus;
import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@AutoConfigureObservability
public class ObservabilityIntegrationTest extends BaseIntegrationTest {

    @Autowired
    private AegisMetrics aegisMetrics;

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

    private void insertDeadLetter(UUID taskId, UUID workflowId, String reason) {
        UUID dlqId = UUID.randomUUID();
        jdbcTemplate.update("""
            INSERT INTO dead_letter_queue (id, task_id, workflow_id, task_name, reason, last_error, total_attempts, dead_lettered_at)
            VALUES (?, ?, ?, 'task-alert', ?, '', 3, NOW())
            """, dlqId, taskId, workflowId, reason);
    }

    @Test
    @DisplayName("AC1: Prometheus endpoint returns valid Prometheus metrics format")
    void testPrometheusEndpointReturnsValidMetrics() {
        // Record test metrics across several categories
        aegisMetrics.recordTaskClaimed();
        aegisMetrics.recordTaskCompleted();
        aegisMetrics.recordTaskFailed();
        aegisMetrics.recordLeaseExpiration(1);
        aegisMetrics.recordDeadLetter();
        aegisMetrics.setQueueDepth(7);
        aegisMetrics.setActiveWorkers(3);
        aegisMetrics.recordClaimLatency(Duration.ofMillis(35));
        aegisMetrics.recordExecutionDuration(Duration.ofMillis(120));
        aegisMetrics.recordHeartbeatRenewal();
        aegisMetrics.recordRetry();
        aegisMetrics.recordRateLimitRejection("payment-flow");

        // 1. Scrape /actuator/prometheus
        ResponseEntity<String> actuatorPrometheusResponse = restTemplate.getForEntity(
                baseUrl("/actuator/prometheus"),
                String.class
        );
        assertThat(actuatorPrometheusResponse.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(actuatorPrometheusResponse.getBody()).isNotNull();
        String actuatorBody = actuatorPrometheusResponse.getBody();
        assertThat(actuatorBody).contains("# TYPE");
        assertThat(actuatorBody).contains("# HELP");
        assertThat(actuatorBody).contains("aegis_tasks_claimed");
        assertThat(actuatorBody).contains("aegis_tasks_completed");
        assertThat(actuatorBody).contains("aegis_tasks_failed");
        assertThat(actuatorBody).contains("aegis_tasks_queue_depth");
        assertThat(actuatorBody).contains("aegis_workers_active");
        assertThat(actuatorBody).contains("aegis_dead_letter_total");
        assertThat(actuatorBody).contains("jvm_memory_used_bytes");

        // 2. Scrape root /metrics endpoint for Prometheus scrapers
        ResponseEntity<String> metricsResponse = restTemplate.getForEntity(baseUrl("/metrics"), String.class);
        assertThat(metricsResponse.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(metricsResponse.getBody()).isNotNull();
        String metricsBody = metricsResponse.getBody();
        assertThat(metricsBody).contains("# TYPE");
        assertThat(metricsBody).contains("aegis_tasks_claimed");
    }

    @Test
    @DisplayName("AC2: Health endpoint reflects real component status (PostgreSQL & Redis)")
    void testHealthEndpointReflectsRealComponentStatus() throws Exception {
        // 1. Standard /actuator/health check
        ResponseEntity<String> actuatorHealth = restTemplate.getForEntity(baseUrl("/actuator/health"), String.class);
        assertThat(actuatorHealth.getStatusCode()).isEqualTo(HttpStatus.OK);
        JsonNode rootHealth = objectMapper.readTree(actuatorHealth.getBody());
        assertThat(rootHealth.get("status").asText()).isEqualTo("UP");

        JsonNode components = rootHealth.get("components");
        assertThat(components).isNotNull();
        assertThat(components.get("db").get("status").asText()).isEqualTo("UP");
        assertThat(components.get("redis").get("status").asText()).isEqualTo("UP");

        // 2. Probes: /actuator/health/liveness and /actuator/health/readiness
        ResponseEntity<String> liveness = restTemplate.getForEntity(baseUrl("/actuator/health/liveness"), String.class);
        assertThat(liveness.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(objectMapper.readTree(liveness.getBody()).get("status").asText()).isEqualTo("UP");

        ResponseEntity<String> readiness = restTemplate.getForEntity(baseUrl("/actuator/health/readiness"), String.class);
        assertThat(readiness.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(objectMapper.readTree(readiness.getBody()).get("status").asText()).isEqualTo("UP");

        // 3. Application API: /api/v1/health (liveness)
        ResponseEntity<String> apiHealth = restTemplate.getForEntity(baseUrl("/api/v1/health"), String.class);
        assertThat(apiHealth.getStatusCode()).isEqualTo(HttpStatus.OK);
        JsonNode apiHealthNode = objectMapper.readTree(apiHealth.getBody());
        assertThat(apiHealthNode.get("status").asText()).isEqualTo("healthy");
        assertThat(apiHealthNode.get("service").asText()).isEqualTo("aegis-server");

        // 4. Application API: /api/v1/health/ready (dependency readiness)
        ResponseEntity<String> apiReady = restTemplate.getForEntity(baseUrl("/api/v1/health/ready"), String.class);
        assertThat(apiReady.getStatusCode()).isEqualTo(HttpStatus.OK);
        JsonNode apiReadyNode = objectMapper.readTree(apiReady.getBody());
        assertThat(apiReadyNode.get("status").asText()).isEqualTo("UP");
        assertThat(apiReadyNode.get("postgres").asText()).isEqualTo("ok");
        assertThat(apiReadyNode.get("redis").asText()).isEqualTo("ok");
    }

    @Test
    @DisplayName("AC3: Dashboard API returns correct aggregated data across all panels")
    void testDashboardApiReturnsCorrectData() {
        // Setup database state
        UUID wf1 = createWorkflow("observability-wf-1", WorkflowStatus.RUNNING);
        UUID wf2 = createWorkflow("observability-wf-2", WorkflowStatus.COMPLETED);

        UUID task1 = createTask(wf1, "task-extract", TaskStatus.QUEUED, 100, TaskType.STANDARD);
        UUID task2 = createTask(wf1, "task-transform", TaskStatus.RUNNING, 80, TaskType.AGENT);
        UUID task3 = createTask(wf2, "task-load", TaskStatus.SUCCEEDED, 50, TaskType.STANDARD);
        UUID task4 = createTask(wf1, "task-alert", TaskStatus.DEAD_LETTERED, 20, TaskType.STANDARD);

        UUID worker1 = registerWorker("observability-worker-primary", WorkerStatus.ACTIVE);
        UUID worker2 = registerWorker("observability-worker-standby", WorkerStatus.OFFLINE);

        recordTaskAttempt(task3, worker1, 1, "SUCCEEDED", 350, null);
        recordTaskAttempt(task4, worker1, 1, "FAILED", 180, "Downstream API timeout");
        insertDeadLetter(task4, wf1, "Exhausted retries");

        // 1. /api/v1/dashboard/stats
        ResponseEntity<DashboardStatsResponse> statsResponse = restTemplate.getForEntity(
                baseUrl("/api/v1/dashboard/stats"),
                DashboardStatsResponse.class
        );
        assertThat(statsResponse.getStatusCode()).isEqualTo(HttpStatus.OK);
        DashboardStatsResponse stats = statsResponse.getBody();
        assertThat(stats).isNotNull();
        assertThat(stats.totalWorkflows()).isEqualTo(2);
        assertThat(stats.workflows().get("RUNNING")).isEqualTo(1);
        assertThat(stats.workflows().get("COMPLETED")).isEqualTo(1);
        assertThat(stats.totalTasks()).isEqualTo(4);
        assertThat(stats.tasks().get("QUEUED")).isEqualTo(1);
        assertThat(stats.tasks().get("RUNNING")).isEqualTo(1);
        assertThat(stats.tasks().get("SUCCEEDED")).isEqualTo(1);
        assertThat(stats.tasks().get("DEAD_LETTERED")).isEqualTo(1);
        assertThat(stats.queueDepth()).isEqualTo(1);
        assertThat(stats.activeWorkers()).isEqualTo(1);
        assertThat(stats.totalWorkers()).isEqualTo(2);
        assertThat(stats.deadLetterTotal()).isEqualTo(1);

        // 2. /api/v1/dashboard/workers
        ResponseEntity<List<WorkerResponse>> workersResponse = restTemplate.exchange(
                baseUrl("/api/v1/dashboard/workers"),
                HttpMethod.GET,
                null,
                new ParameterizedTypeReference<>() {}
        );
        assertThat(workersResponse.getStatusCode()).isEqualTo(HttpStatus.OK);
        List<WorkerResponse> workers = workersResponse.getBody();
        assertThat(workers).isNotNull();
        assertThat(workers).hasSize(2);
        assertThat(workers).anyMatch(w -> w.name().equals("observability-worker-primary") && w.status().equals("ACTIVE"));
        assertThat(workers).anyMatch(w -> w.name().equals("observability-worker-standby") && w.status().equals("OFFLINE"));

        // 3. /api/v1/dashboard/queue
        ResponseEntity<DashboardQueueResponse> queueResponse = restTemplate.getForEntity(
                baseUrl("/api/v1/dashboard/queue"),
                DashboardQueueResponse.class
        );
        assertThat(queueResponse.getStatusCode()).isEqualTo(HttpStatus.OK);
        DashboardQueueResponse queue = queueResponse.getBody();
        assertThat(queue).isNotNull();
        assertThat(queue.totalDepth()).isEqualTo(1);
        assertThat(queue.byPriority().get(100)).isEqualTo(1);
        assertThat(queue.byType().get("STANDARD")).isEqualTo(1);

        // 4. /api/v1/dashboard/timeline
        ResponseEntity<List<DashboardTimelineItem>> timelineResponse = restTemplate.exchange(
                baseUrl("/api/v1/dashboard/timeline?limit=10"),
                HttpMethod.GET,
                null,
                new ParameterizedTypeReference<>() {}
        );
        assertThat(timelineResponse.getStatusCode()).isEqualTo(HttpStatus.OK);
        List<DashboardTimelineItem> timeline = timelineResponse.getBody();
        assertThat(timeline).isNotNull();
        assertThat(timeline).hasSize(2);
        assertThat(timeline).anyMatch(item ->
                item.taskName().equals("task-alert") &&
                item.status().equals("FAILED") &&
                item.errorMessage().contains("Downstream API timeout") &&
                item.workerName().equals("observability-worker-primary")
        );
        assertThat(timeline).anyMatch(item ->
                item.taskName().equals("task-load") &&
                item.status().equals("SUCCEEDED") &&
                item.workerName().equals("observability-worker-primary")
        );
    }

    @Test
    @DisplayName("Cohesion: Unified verification across metrics, health, dashboard API and web frontend")
    void testObservabilityCohesionAcrossAllComponents() {
        // 1. Health check verification
        ResponseEntity<String> healthResp = restTemplate.getForEntity(baseUrl("/api/v1/health/ready"), String.class);
        assertThat(healthResp.getStatusCode()).isEqualTo(HttpStatus.OK);

        // 2. Drive an end-to-end operational cycle
        UUID wfId = createWorkflow("cohesion-workflow", WorkflowStatus.RUNNING);
        UUID taskId = createTask(wfId, "cohesion-task", TaskStatus.QUEUED, 100, TaskType.STANDARD);
        UUID workerId = registerWorker("cohesion-worker", WorkerStatus.ACTIVE);

        // Update metrics as the system operates
        aegisMetrics.setQueueDepth(1);
        aegisMetrics.setActiveWorkers(1);
        aegisMetrics.recordTaskClaimed();

        // Verify Dashboard reflects the queued task
        DashboardStatsResponse statsBefore = restTemplate.getForObject(baseUrl("/api/v1/dashboard/stats"), DashboardStatsResponse.class);
        assertThat(statsBefore).isNotNull();
        assertThat(statsBefore.queueDepth()).isEqualTo(1);
        assertThat(statsBefore.activeWorkers()).isEqualTo(1);

        // Worker executes and succeeds
        jdbcTemplate.update("UPDATE tasks SET status = 'SUCCEEDED', updated_at = NOW() WHERE id = ?", taskId);
        recordTaskAttempt(taskId, workerId, 1, "SUCCEEDED", 210, null);
        aegisMetrics.recordTaskCompleted();
        aegisMetrics.setQueueDepth(0);
        aegisMetrics.recordExecutionDuration(Duration.ofMillis(210));

        // Verify Dashboard stats updated
        DashboardStatsResponse statsAfter = restTemplate.getForObject(baseUrl("/api/v1/dashboard/stats"), DashboardStatsResponse.class);
        assertThat(statsAfter).isNotNull();
        assertThat(statsAfter.queueDepth()).isEqualTo(0);
        assertThat(statsAfter.tasks().get("SUCCEEDED")).isEqualTo(1);

        // Verify Prometheus metrics scraped reflect completion
        String scrape = restTemplate.getForObject(baseUrl("/actuator/prometheus"), String.class);
        assertThat(scrape).isNotNull();
        assertThat(scrape).contains("aegis_tasks_completed");

        // Verify Dashboard frontend UI is served and references backend API endpoints
        ResponseEntity<String> dashboardHtml = restTemplate.getForEntity(baseUrl("/dashboard/"), String.class);
        assertThat(dashboardHtml.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(dashboardHtml.getBody()).contains("AEGIS — Distributed Task Orchestration Console");

        // Verify Dashboard access without trailing slash resolves successfully
        ResponseEntity<String> noSlashHtml = restTemplate.getForEntity(baseUrl("/dashboard"), String.class);
        assertThat(noSlashHtml.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(noSlashHtml.getBody()).contains("AEGIS — Distributed Task Orchestration Console");
    }
}
