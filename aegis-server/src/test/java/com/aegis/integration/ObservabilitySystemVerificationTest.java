package com.aegis.integration;

import com.aegis.dto.dashboard.DashboardQueueResponse;
import com.aegis.dto.dashboard.DashboardStatsResponse;
import com.aegis.dto.dashboard.DashboardTimelineItem;
import com.aegis.dto.request.*;
import com.aegis.dto.response.*;
import com.aegis.engine.MonitorEngine;
import com.aegis.metrics.AegisMetrics;
import com.aegis.model.enums.TaskStatus;
import com.aegis.model.enums.TaskType;
import com.aegis.model.enums.WorkerStatus;
import com.aegis.model.enums.WorkflowStatus;
import com.aegis.service.DispatcherService;
import com.aegis.service.WorkerRegistryService;
import com.aegis.service.WorkflowService;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.*;

import java.time.Instant;
import java.util.*;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Phase 9 System Verification Test (TASK-059).
 * Verifies the full observability and administrative console stack:
 * 1. AC1: All metrics accounted for after a full workflow lifecycle (Prometheus scrape + Micrometer meters)
 * 2. AC2: Dashboard visually reflects system state (Aggregated stats, workers, queues, timeline, UI HTML/CSS/JS)
 * 3. AC3: Logs are structured and searchable (MDC requestId propagation, component loggers, error handling)
 * 4. Holistic cohesion across all three observability pillars (Metrics, Health, Dashboard, Logs).
 */
@AutoConfigureObservability
@ExtendWith(OutputCaptureExtension.class)
public class ObservabilitySystemVerificationTest extends BaseIntegrationTest {

    @Autowired
    private AegisMetrics aegisMetrics;

    @Autowired
    private WorkflowService workflowService;

    @Autowired
    private WorkerRegistryService workerRegistryService;

    @Autowired
    private DispatcherService dispatcherService;

    @Autowired
    private MonitorEngine monitorEngine;

    // --- Helper Database Setup Methods ---

    private UUID createWorkflowDirect(String name, WorkflowStatus status) {
        UUID id = UUID.randomUUID();
        jdbcTemplate.update("""
            INSERT INTO workflows (id, name, status, created_at, updated_at)
            VALUES (?, ?, ?, NOW(), NOW())
            """, id, name, status.name());
        return id;
    }

    private UUID createTaskDirect(UUID workflowId, String name, TaskStatus status, int priority, TaskType type, int maxRetries) {
        UUID id = UUID.randomUUID();
        jdbcTemplate.update("""
            INSERT INTO tasks (id, workflow_id, name, type, status, priority, max_retries, retry_count,
                               retry_backoff_base_seconds, timeout_seconds, heartbeat_timeout_seconds,
                               payload, created_at, updated_at, queued_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, 0, 2, 300, 30, '{}'::jsonb, NOW(), NOW(), NOW())
            """, id, workflowId, name, type.name(), status.name(), priority, maxRetries);
        return id;
    }

    private void createExpiredLeasedTask(UUID workflowId, String name, UUID workerId) {
        UUID taskId = UUID.randomUUID();
        UUID leaseId = UUID.randomUUID();

        jdbcTemplate.update("""
            INSERT INTO tasks (id, workflow_id, name, type, status, priority, max_retries, retry_count,
                               retry_backoff_base_seconds, timeout_seconds, heartbeat_timeout_seconds,
                               payload, worker_id, lease_id, lease_expires_at, lease_version,
                               created_at, updated_at, queued_at)
            VALUES (?, ?, ?, 'STANDARD', 'LEASED', 50, 3, 0, 2, 300, 30, '{}'::jsonb, ?, ?, NOW() - INTERVAL '120 seconds', 1,
                    NOW(), NOW(), NOW())
            """, taskId, workflowId, name, workerId, leaseId);
    }

    @Test
    @DisplayName("AC1: All metrics accounted for after a full workflow lifecycle")
    void testAllMetricsAccountedForAfterFullWorkflowLifecycle() {
        // 1. Worker Lifecycle: Register worker and renew heartbeat
        WorkerResponse workerResp = workerRegistryService.register(
                new RegisterWorkerRequest("metrics-worker-verify", List.of("STANDARD", "AGENT"), 10)
        );
        UUID workerId = workerResp.id();
        workerRegistryService.heartbeat(workerId);

        // 2. Workflow Submission: 3 tasks (one to succeed, one to retry, one to reach DLQ)
        CreateWorkflowRequest wfReq = new CreateWorkflowRequest(
                "metrics-verify-wf",
                "Workflow for full metrics accounting",
                80,
                Map.of("env", "verification"),
                List.of(
                        new CreateTaskRequest("task-to-succeed", "STANDARD", 90, null),
                        new CreateTaskRequest("task-to-retry", "STANDARD", 80, null),
                        new CreateTaskRequest("task-to-dlq", "STANDARD", 70, null)
                )
        );
        WorkflowDetailResponse wfCreated = workflowService.createWorkflow(wfReq);
        UUID wfId = wfCreated.workflow().id();
        workflowService.startWorkflow(wfId);

        // Configure task retries: task-to-retry gets maxRetries=2, task-to-dlq gets maxRetries=0
        jdbcTemplate.update("UPDATE tasks SET max_retries = 2 WHERE workflow_id = ? AND name = 'task-to-retry'", wfId);
        jdbcTemplate.update("UPDATE tasks SET max_retries = 0 WHERE workflow_id = ? AND name = 'task-to-dlq'", wfId);

        // 3. Task Execution 1: Succeeds
        Optional<com.aegis.model.Task> claimed1 = dispatcherService.claimTask(workerId, List.of(TaskType.STANDARD));
        assertThat(claimed1).isPresent();
        com.aegis.model.Task task1 = claimed1.get();
        dispatcherService.startTask(task1.getId(), task1.getLeaseId());
        dispatcherService.completeTask(task1.getId(), task1.getLeaseId(), Map.of("processed", 100));

        // 4. Task Execution 2: Fails with retry
        Optional<com.aegis.model.Task> claimed2 = dispatcherService.claimTask(workerId, List.of(TaskType.STANDARD));
        assertThat(claimed2).isPresent();
        com.aegis.model.Task task2 = claimed2.get();
        dispatcherService.startTask(task2.getId(), task2.getLeaseId());
        dispatcherService.failTask(task2.getId(), task2.getLeaseId(), "Temporary network blip");

        // 5. Task Execution 3: Fails and exhausts retries -> routes to DLQ
        Optional<com.aegis.model.Task> claimed3 = dispatcherService.claimTask(workerId, List.of(TaskType.STANDARD));
        assertThat(claimed3).isPresent();
        com.aegis.model.Task task3 = claimed3.get();
        dispatcherService.startTask(task3.getId(), task3.getLeaseId());
        dispatcherService.failTask(task3.getId(), task3.getLeaseId(), "Fatal unrecoverable error");

        // 6. Lease Expiration Lifecycle: Reclaim expired lease
        createExpiredLeasedTask(wfId, "task-expired-lease", workerId);
        monitorEngine.reclaimExpiredLeases();

        // 7. Rate Limiter Metric: Record rate limit event
        aegisMetrics.recordRateLimitRejection("api-tier-test");

        // --- Assertions on AegisMetrics instance ---
        assertThat(aegisMetrics.getTasksClaimed().count()).isGreaterThanOrEqualTo(3.0);
        assertThat(aegisMetrics.getTasksCompleted().count()).isGreaterThanOrEqualTo(1.0);
        assertThat(aegisMetrics.getTasksFailed().count()).isGreaterThanOrEqualTo(2.0);
        assertThat(aegisMetrics.getRetriesTotal().count()).isGreaterThanOrEqualTo(1.0);
        assertThat(aegisMetrics.getDeadLetterTotal().count()).isGreaterThanOrEqualTo(1.0);
        assertThat(aegisMetrics.getLeaseExpirations().count()).isGreaterThanOrEqualTo(1.0);
        assertThat(aegisMetrics.getHeartbeatRenewals().count()).isGreaterThanOrEqualTo(1.0);
        assertThat(aegisMetrics.getActiveWorkers().get()).isGreaterThanOrEqualTo(1);
        assertThat(aegisMetrics.getClaimLatency().count()).isGreaterThanOrEqualTo(3);
        assertThat(aegisMetrics.getExecutionDuration().count()).isGreaterThanOrEqualTo(1);

        // --- Assertions on Prometheus Scrape Endpoint (/actuator/prometheus) ---
        String prometheusScrape = restTemplate.getForObject(baseUrl("/actuator/prometheus"), String.class);
        assertThat(prometheusScrape).isNotNull();
        assertThat(prometheusScrape).contains("aegis_tasks_claimed");
        assertThat(prometheusScrape).contains("aegis_tasks_completed");
        assertThat(prometheusScrape).contains("aegis_tasks_failed");
        assertThat(prometheusScrape).contains("aegis_retries_total");
        assertThat(prometheusScrape).contains("aegis_dead_letter_total");
        assertThat(prometheusScrape).contains("aegis_lease_expirations");
        assertThat(prometheusScrape).contains("aegis_heartbeat_renewals");
        assertThat(prometheusScrape).contains("aegis_tasks_queue_depth");
        assertThat(prometheusScrape).contains("aegis_workers_active");
        assertThat(prometheusScrape).contains("aegis_task_claim_duration");
        assertThat(prometheusScrape).contains("aegis_task_execution_duration");
        assertThat(prometheusScrape).contains("aegis_rate_limit_rejections");

        // --- Assertions on Prometheus Scrape Endpoint (/metrics) ---
        String metricsScrape = restTemplate.getForObject(baseUrl("/metrics"), String.class);
        assertThat(metricsScrape).isNotNull();
        assertThat(metricsScrape).contains("aegis_tasks_claimed");
        assertThat(metricsScrape).contains("aegis_tasks_completed");
        assertThat(metricsScrape).contains("aegis_tasks_failed");
    }

    @Test
    @DisplayName("AC2: Dashboard visually reflects system state across all operational panels and UI")
    void testDashboardVisuallyReflectsSystemState() {
        // Setup initial system state
        UUID wfRunning = createWorkflowDirect("dash-wf-running", WorkflowStatus.RUNNING);
        UUID wfCompleted = createWorkflowDirect("dash-wf-completed", WorkflowStatus.COMPLETED);

        createTaskDirect(wfRunning, "dash-task-queued", TaskStatus.QUEUED, 100, TaskType.STANDARD, 3);
        createTaskDirect(wfRunning, "dash-task-running", TaskStatus.RUNNING, 80, TaskType.AGENT, 3);
        UUID taskSucceeded = createTaskDirect(wfCompleted, "dash-task-succeeded", TaskStatus.SUCCEEDED, 50, TaskType.STANDARD, 3);
        UUID taskDeadLetter = createTaskDirect(wfRunning, "dash-task-dlq", TaskStatus.DEAD_LETTERED, 20, TaskType.STANDARD, 0);

        UUID workerPrimary = UUID.randomUUID();
        jdbcTemplate.update("""
            INSERT INTO workers (id, name, status, current_tasks, max_concurrency, capabilities, last_heartbeat_at, registered_at)
            VALUES (?, 'dash-worker-fleet-1', 'ACTIVE', 1, 10, '["STANDARD", "AGENT"]'::jsonb, NOW(), NOW())
            """, workerPrimary);

        jdbcTemplate.update("""
            INSERT INTO task_attempts (id, task_id, worker_id, attempt_number, status, started_at, completed_at, result)
            VALUES (gen_random_uuid(), ?, ?, 1, 'SUCCEEDED', NOW() - INTERVAL '400 milliseconds', NOW(), '{"status":"ok"}'::jsonb)
            """, taskSucceeded, workerPrimary);

        jdbcTemplate.update("""
            INSERT INTO task_attempts (id, task_id, worker_id, attempt_number, status, started_at, completed_at, error_message)
            VALUES (gen_random_uuid(), ?, ?, 1, 'FAILED', NOW() - INTERVAL '200 milliseconds', NOW(), 'Connection refused')
            """, taskDeadLetter, workerPrimary);

        jdbcTemplate.update("""
            INSERT INTO dead_letter_queue (id, task_id, workflow_id, task_name, reason, last_error, total_attempts, dead_lettered_at)
            VALUES (gen_random_uuid(), ?, ?, 'dash-task-dlq', 'Retry exhaustion', 'Connection refused', 1, NOW())
            """, taskDeadLetter, wfRunning);

        // 1. Validate /api/v1/dashboard/stats
        ResponseEntity<DashboardStatsResponse> statsResp = restTemplate.getForEntity(
                baseUrl("/api/v1/dashboard/stats"),
                DashboardStatsResponse.class
        );
        assertThat(statsResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        DashboardStatsResponse stats = statsResp.getBody();
        assertThat(stats).isNotNull();
        assertThat(stats.activeWorkers()).isGreaterThanOrEqualTo(1);
        assertThat(stats.deadLetterTotal()).isGreaterThanOrEqualTo(1);
        assertThat(stats.tasks().get("SUCCEEDED")).isGreaterThanOrEqualTo(1);
        assertThat(stats.tasks().get("DEAD_LETTERED")).isGreaterThanOrEqualTo(1);
        assertThat(stats.workflows().get("RUNNING")).isGreaterThanOrEqualTo(1);
        assertThat(stats.workflows().get("COMPLETED")).isGreaterThanOrEqualTo(1);

        // 2. Validate /api/v1/dashboard/workers
        ResponseEntity<List<WorkerResponse>> workersResp = restTemplate.exchange(
                baseUrl("/api/v1/dashboard/workers"),
                HttpMethod.GET,
                null,
                new ParameterizedTypeReference<>() {}
        );
        assertThat(workersResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        List<WorkerResponse> workers = workersResp.getBody();
        assertThat(workers).isNotNull();
        assertThat(workers).anyMatch(w -> w.name().equals("dash-worker-fleet-1") && w.status().equals("ACTIVE") && w.maxConcurrency() == 10);

        // 3. Validate /api/v1/dashboard/queue
        ResponseEntity<DashboardQueueResponse> queueResp = restTemplate.getForEntity(
                baseUrl("/api/v1/dashboard/queue"),
                DashboardQueueResponse.class
        );
        assertThat(queueResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        DashboardQueueResponse queue = queueResp.getBody();
        assertThat(queue).isNotNull();
        assertThat(queue.totalDepth()).isGreaterThanOrEqualTo(1);
        assertThat(queue.byPriority()).containsKey(100);
        assertThat(queue.byType()).containsKey("STANDARD");

        // 4. Validate /api/v1/dashboard/timeline
        ResponseEntity<List<DashboardTimelineItem>> timelineResp = restTemplate.exchange(
                baseUrl("/api/v1/dashboard/timeline?limit=50"),
                HttpMethod.GET,
                null,
                new ParameterizedTypeReference<>() {}
        );
        assertThat(timelineResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        List<DashboardTimelineItem> timeline = timelineResp.getBody();
        assertThat(timeline).isNotNull();
        assertThat(timeline).anyMatch(item ->
                item.taskName().equals("dash-task-succeeded") &&
                item.status().equals("SUCCEEDED") &&
                item.workerName().equals("dash-worker-fleet-1")
        );
        assertThat(timeline).anyMatch(item ->
                item.taskName().equals("dash-task-dlq") &&
                item.status().equals("FAILED") &&
                item.errorMessage().contains("Connection refused")
        );

        // 5. Validate Dashboard Frontend UI: /dashboard/ and /dashboard
        ResponseEntity<String> htmlResp = restTemplate.getForEntity(baseUrl("/dashboard/"), String.class);
        assertThat(htmlResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(htmlResp.getBody()).contains("AEGIS — Distributed Task Orchestration Console");
        assertThat(htmlResp.getBody()).contains("queueHistoryChart");
        assertThat(htmlResp.getBody()).contains("statusDoughnutChart");
        assertThat(htmlResp.getBody()).contains("card-workflows");
        assertThat(htmlResp.getBody()).contains("card-queue");
        assertThat(htmlResp.getBody()).contains("card-workers");
        assertThat(htmlResp.getBody()).contains("card-dlq");
        assertThat(htmlResp.getBody()).contains("val-total-workflows");
        assertThat(htmlResp.getBody()).contains("val-queue-depth");
        assertThat(htmlResp.getBody()).contains("val-active-workers");
        assertThat(htmlResp.getBody()).contains("val-dead-letter");

        ResponseEntity<String> noSlashResp = restTemplate.getForEntity(baseUrl("/dashboard"), String.class);
        assertThat(noSlashResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(noSlashResp.getBody()).contains("AEGIS — Distributed Task Orchestration Console");

        // 6. Validate Static Assets: style.css and app.js
        ResponseEntity<String> cssResp = restTemplate.getForEntity(baseUrl("/dashboard/style.css"), String.class);
        assertThat(cssResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(cssResp.getHeaders().getContentType()).isNotNull();
        assertThat(cssResp.getBody()).contains(".dashboard-main");

        ResponseEntity<String> jsResp = restTemplate.getForEntity(baseUrl("/dashboard/app.js"), String.class);
        assertThat(jsResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(jsResp.getBody()).contains("/api/v1/dashboard/stats");
        assertThat(jsResp.getBody()).contains("/api/v1/dashboard/workers");
        assertThat(jsResp.getBody()).contains("/api/v1/dashboard/queue");
        assertThat(jsResp.getBody()).contains("/api/v1/dashboard/timeline");
    }

    @Test
    @DisplayName("AC3: Logs are structured and searchable via request ID, logger, and log level")
    void testLogsAreStructuredAndSearchable(CapturedOutput output) {
        String requestIdHealth = "obs-search-trace-101";
        String requestIdStats = "obs-search-trace-102";
        String requestIdNotFound = "obs-search-trace-404";

        // 1. Invocation with custom request ID to /api/v1/health
        HttpHeaders h1 = new HttpHeaders();
        h1.set("X-Request-ID", requestIdHealth);
        ResponseEntity<String> r1 = restTemplate.exchange(baseUrl("/api/v1/health"), HttpMethod.GET, new HttpEntity<>(h1), String.class);
        assertThat(r1.getStatusCode()).isEqualTo(HttpStatus.OK);

        // 2. Invocation with custom request ID to /api/v1/dashboard/stats
        HttpHeaders h2 = new HttpHeaders();
        h2.set("X-Request-ID", requestIdStats);
        ResponseEntity<String> r2 = restTemplate.exchange(baseUrl("/api/v1/dashboard/stats"), HttpMethod.GET, new HttpEntity<>(h2), String.class);
        assertThat(r2.getStatusCode()).isEqualTo(HttpStatus.OK);

        // 3. Invocation with custom request ID triggering a 404 error
        HttpHeaders h3 = new HttpHeaders();
        h3.set("X-Request-ID", requestIdNotFound);
        ResponseEntity<String> r3 = restTemplate.exchange(baseUrl("/api/v1/tasks/" + UUID.randomUUID()), HttpMethod.GET, new HttpEntity<>(h3), String.class);
        assertThat(r3.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);

        String capturedLogs = output.getAll();

        // Verify request ID inclusion across all logged events
        assertThat(capturedLogs).contains("[requestId=" + requestIdHealth + "]");
        assertThat(capturedLogs).contains("[requestId=" + requestIdStats + "]");
        assertThat(capturedLogs).contains("[requestId=" + requestIdNotFound + "]");

        // Verify structured searchability by logger name
        assertThat(capturedLogs).contains("HealthController");
        assertThat(capturedLogs).contains("DashboardController");

        // Verify structured searchability by log level
        assertThat(capturedLogs).contains("INFO");

        // Verify that the health log message is cleanly traceable by its requestId
        String[] logLines = capturedLogs.split("\n");
        List<String> healthLines = Arrays.stream(logLines)
                .filter(line -> line.contains("[requestId=" + requestIdHealth + "]"))
                .toList();
        assertThat(healthLines).isNotEmpty();
        assertThat(healthLines).anyMatch(line -> line.contains("Handling liveness health check request"));
    }

    @Test
    @DisplayName("Cohesion: Full observability stack integrated cohesion across Metrics, Health, Dashboard, and Logs")
    void testFullObservabilityStackIntegratedCohesion(CapturedOutput output) {
        String cohesionTraceRegister = "cohesion-trace-register-901";
        String cohesionTraceWorkflow = "cohesion-trace-workflow-902";
        String cohesionTraceClaim = "cohesion-trace-claim-903";
        String cohesionTraceComplete = "cohesion-trace-complete-904";

        // Step 1: Register worker via REST API with request ID
        HttpHeaders regHeaders = new HttpHeaders();
        regHeaders.set("X-Request-ID", cohesionTraceRegister);
        RegisterWorkerRequest regReq = new RegisterWorkerRequest("cohesion-e2e-worker", List.of("STANDARD"), 5);
        ResponseEntity<WorkerResponse> regResp = restTemplate.postForEntity(
                baseUrl("/api/v1/workers/register"),
                new HttpEntity<>(regReq, regHeaders),
                WorkerResponse.class
        );
        assertThat(regResp.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        WorkerResponse worker = regResp.getBody();
        assertThat(worker).isNotNull();

        // Step 2: Submit and start workflow via REST API with request ID
        HttpHeaders wfHeaders = new HttpHeaders();
        wfHeaders.set("X-Request-ID", cohesionTraceWorkflow);
        CreateWorkflowRequest wfReq = new CreateWorkflowRequest(
                "cohesion-e2e-wf",
                "Workflow for holistic observability testing",
                100,
                Map.of("category", "cohesion"),
                List.of(new CreateTaskRequest("cohesion-task-1", "STANDARD", 100, null))
        );
        ResponseEntity<WorkflowDetailResponse> createWfResp = restTemplate.postForEntity(
                baseUrl("/api/v1/workflows"),
                new HttpEntity<>(wfReq, wfHeaders),
                WorkflowDetailResponse.class
        );
        assertThat(createWfResp.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        UUID wfId = Objects.requireNonNull(createWfResp.getBody()).workflow().id();

        restTemplate.postForEntity(
                baseUrl("/api/v1/workflows/" + wfId + "/start"),
                new HttpEntity<>(wfHeaders),
                WorkflowResponse.class
        );

        // Step 3: Verify dashboard stats reflect queued state
        DashboardStatsResponse statsQueued = restTemplate.getForObject(baseUrl("/api/v1/dashboard/stats"), DashboardStatsResponse.class);
        assertThat(statsQueued).isNotNull();
        assertThat(statsQueued.queueDepth()).isGreaterThanOrEqualTo(1);

        // Step 4: Worker claims task via REST API with request ID
        HttpHeaders claimHeaders = new HttpHeaders();
        claimHeaders.set("X-Request-ID", cohesionTraceClaim);
        ClaimTaskRequest claimReq = new ClaimTaskRequest(worker.id(), List.of("STANDARD"));
        ResponseEntity<ClaimTaskResponse> claimResp = restTemplate.postForEntity(
                baseUrl("/api/v1/tasks/claim"),
                new HttpEntity<>(claimReq, claimHeaders),
                ClaimTaskResponse.class
        );
        assertThat(claimResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        ClaimTaskResponse claimedTask = claimResp.getBody();
        assertThat(claimedTask).isNotNull();

        // Step 5: Worker starts and completes task via REST API with request ID
        HttpHeaders startHeaders = new HttpHeaders();
        startHeaders.set("X-Request-ID", cohesionTraceComplete);
        StartTaskRequest startReq = new StartTaskRequest(claimedTask.leaseId());
        restTemplate.postForEntity(
                baseUrl("/api/v1/tasks/" + claimedTask.id() + "/start"),
                new HttpEntity<>(startReq, startHeaders),
                TaskResponse.class
        );

        CompleteTaskRequest compReq = new CompleteTaskRequest(claimedTask.leaseId(), Map.of("result", "cohesion-verified"));
        ResponseEntity<TaskResponse> compResp = restTemplate.postForEntity(
                baseUrl("/api/v1/tasks/" + claimedTask.id() + "/complete"),
                new HttpEntity<>(compReq, startHeaders),
                TaskResponse.class
        );
        assertThat(compResp.getStatusCode()).isEqualTo(HttpStatus.OK);

        // Step 6: Verify Prometheus metrics scrape reflects completed task
        String scrape = restTemplate.getForObject(baseUrl("/actuator/prometheus"), String.class);
        assertThat(scrape).isNotNull();
        assertThat(scrape).contains("aegis_tasks_claimed");
        assertThat(scrape).contains("aegis_tasks_completed");

        // Step 7: Verify Dashboard reflects the completed task in stats & timeline
        DashboardStatsResponse statsAfter = restTemplate.getForObject(baseUrl("/api/v1/dashboard/stats"), DashboardStatsResponse.class);
        assertThat(statsAfter).isNotNull();
        assertThat(statsAfter.tasks().get("SUCCEEDED")).isGreaterThanOrEqualTo(1);

        ResponseEntity<List<DashboardTimelineItem>> timelineResp = restTemplate.exchange(
                baseUrl("/api/v1/dashboard/timeline?limit=50"),
                HttpMethod.GET,
                null,
                new ParameterizedTypeReference<>() {}
        );
        assertThat(timelineResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(timelineResp.getBody()).anyMatch(i -> i.taskName().equals("cohesion-task-1") && i.status().equals("SUCCEEDED"));

        // Step 8: Verify Health check endpoints
        ResponseEntity<String> healthReady = restTemplate.getForEntity(baseUrl("/api/v1/health/ready"), String.class);
        assertThat(healthReady.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(healthReady.getBody()).contains("\"status\":\"UP\"");

        // Step 9: Verify captured logs contain all traced request IDs
        String logs = output.getAll();
        assertThat(logs).contains("[requestId=" + cohesionTraceRegister + "]");
        assertThat(logs).contains("[requestId=" + cohesionTraceWorkflow + "]");
        assertThat(logs).contains("[requestId=" + cohesionTraceClaim + "]");
        assertThat(logs).contains("[requestId=" + cohesionTraceComplete + "]");
    }
}
