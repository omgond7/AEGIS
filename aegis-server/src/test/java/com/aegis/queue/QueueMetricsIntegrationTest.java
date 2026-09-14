package com.aegis.queue;

import com.aegis.dto.response.QueueMetricsResponse;
import com.aegis.integration.BaseIntegrationTest;
import com.aegis.model.Task;
import com.aegis.model.enums.TaskType;
import com.aegis.repository.TaskRepository;
import com.aegis.service.DispatcherService;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class QueueMetricsIntegrationTest extends BaseIntegrationTest {

    @Autowired
    private SkipLockedTaskQueue taskQueue;

    @Autowired
    private DispatcherService dispatcherService;

    @Autowired
    private TaskRepository taskRepository;

    private UUID createWorkflow() {
        UUID wfId = UUID.randomUUID();
        jdbcTemplate.update("""
            INSERT INTO workflows (id, name, status, priority, created_at, updated_at)
            VALUES (?, 'metrics-wf', 'RUNNING', 10, NOW(), NOW())
            """, wfId);
        return wfId;
    }

    private UUID createQueuedTask(UUID wfId, String name, TaskType type, int priority, Instant queuedAt) {
        UUID taskId = UUID.randomUUID();
        jdbcTemplate.update("""
            INSERT INTO tasks (id, workflow_id, name, type, status, priority, max_retries, retry_count,
                               timeout_seconds, heartbeat_timeout_seconds, queued_at, created_at, updated_at)
            VALUES (?, ?, ?, ?, 'QUEUED', ?, 3, 0, 300, 30, ?, ?, NOW())
            """, taskId, wfId, name, type.name(), priority,
                java.sql.Timestamp.from(queuedAt), java.sql.Timestamp.from(queuedAt));
        return taskId;
    }

    @Test
    @DisplayName("Empty queue returns 0 depth, empty distributions, and 0.0 oldest age")
    void shouldReturnZeroMetricsWhenQueueIsEmpty() {
        QueueMetricsResponse metrics = taskQueue.getMetrics();

        assertThat(metrics.totalDepth()).isEqualTo(0);
        assertThat(metrics.depthByPriority()).isEmpty();
        assertThat(metrics.depthByType()).isEmpty();
        assertThat(metrics.oldestQueuedAgeSeconds()).isEqualTo(0.0);
        assertThat(taskQueue.getQueueDepth()).isEqualTo(0);
    }

    @Test
    @DisplayName("Accurately calculates queue depth by priority")
    void shouldAccuratelyCalculateQueueDepthByPriority() {
        UUID wfId = createWorkflow();
        Instant baseTime = Instant.now().minusSeconds(30);

        // 3 tasks with priority 100
        createQueuedTask(wfId, "high-1", TaskType.STANDARD, 100, baseTime);
        createQueuedTask(wfId, "high-2", TaskType.STANDARD, 100, baseTime);
        createQueuedTask(wfId, "high-3", TaskType.STANDARD, 100, baseTime);

        // 2 tasks with priority 50
        createQueuedTask(wfId, "med-1", TaskType.STANDARD, 50, baseTime);
        createQueuedTask(wfId, "med-2", TaskType.STANDARD, 50, baseTime);

        // 1 task with priority 10
        createQueuedTask(wfId, "low-1", TaskType.STANDARD, 10, baseTime);

        QueueMetricsResponse metrics = taskQueue.getMetrics();

        assertThat(metrics.totalDepth()).isEqualTo(6);
        assertThat(taskQueue.getQueueDepth()).isEqualTo(6);

        Map<Integer, Long> byPriority = metrics.depthByPriority();
        assertThat(byPriority).containsEntry(100, 3L);
        assertThat(byPriority).containsEntry(50, 2L);
        assertThat(byPriority).containsEntry(10, 1L);
    }

    @Test
    @DisplayName("Accurately calculates queue depth by task type")
    void shouldAccuratelyCalculateQueueDepthByType() {
        UUID wfId = createWorkflow();
        Instant baseTime = Instant.now().minusSeconds(20);

        // 4 STANDARD, 2 AGENT, 1 APPROVAL
        createQueuedTask(wfId, "std-1", TaskType.STANDARD, 10, baseTime);
        createQueuedTask(wfId, "std-2", TaskType.STANDARD, 10, baseTime);
        createQueuedTask(wfId, "std-3", TaskType.STANDARD, 10, baseTime);
        createQueuedTask(wfId, "std-4", TaskType.STANDARD, 10, baseTime);

        createQueuedTask(wfId, "agent-1", TaskType.AGENT, 10, baseTime);
        createQueuedTask(wfId, "agent-2", TaskType.AGENT, 10, baseTime);

        createQueuedTask(wfId, "app-1", TaskType.APPROVAL, 10, baseTime);

        QueueMetricsResponse metrics = taskQueue.getMetrics();

        assertThat(metrics.totalDepth()).isEqualTo(7);

        Map<String, Long> byType = metrics.depthByType();
        assertThat(byType).containsEntry("STANDARD", 4L);
        assertThat(byType).containsEntry("AGENT", 2L);
        assertThat(byType).containsEntry("APPROVAL", 1L);
    }

    @Test
    @DisplayName("Accurately calculates oldest queued age in seconds")
    void shouldAccuratelyCalculateOldestQueuedAge() {
        UUID wfId = createWorkflow();

        // One task queued ~120s ago, one task queued ~10s ago
        Instant oldTime = Instant.now().minusSeconds(120);
        Instant recentTime = Instant.now().minusSeconds(10);

        createQueuedTask(wfId, "old-task", TaskType.STANDARD, 10, oldTime);
        createQueuedTask(wfId, "recent-task", TaskType.STANDARD, 10, recentTime);

        QueueMetricsResponse metrics = taskQueue.getMetrics();

        assertThat(metrics.oldestQueuedAgeSeconds()).isGreaterThanOrEqualTo(115.0);
        assertThat(metrics.oldestQueuedAgeSeconds()).isLessThanOrEqualTo(130.0);
    }

    @Test
    @DisplayName("Metrics update dynamically as tasks are claimed, completed, or cancelled")
    void shouldDynamicallyUpdateMetricsOnStateTransitions() {
        UUID wfId = createWorkflow();
        Instant baseTime = Instant.now().minusSeconds(30);

        UUID t1 = createQueuedTask(wfId, "task-1", TaskType.STANDARD, 100, baseTime);
        UUID t2 = createQueuedTask(wfId, "task-2", TaskType.AGENT, 50, baseTime);

        // Initial check: 2 queued
        QueueMetricsResponse m1 = dispatcherService.getQueueMetrics();
        assertThat(m1.totalDepth()).isEqualTo(2);
        assertThat(m1.depthByPriority()).containsEntry(100, 1L).containsEntry(50, 1L);
        assertThat(m1.depthByType()).containsEntry("STANDARD", 1L).containsEntry("AGENT", 1L);

        // Worker claims task-1
        UUID workerId = UUID.randomUUID();
        Task claimed = dispatcherService.claimTask(workerId).orElseThrow();
        assertThat(claimed.getId()).isEqualTo(t1);

        // After claim: task-1 is LEASED, queue depth is now 1
        QueueMetricsResponse m2 = dispatcherService.getQueueMetrics();
        assertThat(m2.totalDepth()).isEqualTo(1);
        assertThat(m2.depthByPriority()).doesNotContainKey(100).containsEntry(50, 1L);
        assertThat(m2.depthByType()).doesNotContainKey("STANDARD").containsEntry("AGENT", 1L);

        // Complete the claimed task
        dispatcherService.startTask(claimed.getId(), claimed.getLeaseId());
        dispatcherService.completeTask(claimed.getId(), claimed.getLeaseId(), Map.of());

        // Queue metrics should still reflect 1 remaining queued task
        QueueMetricsResponse m3 = dispatcherService.getQueueMetrics();
        assertThat(m3.totalDepth()).isEqualTo(1);

        // Cancel remaining workflow tasks
        taskRepository.cancelWorkflowTasks(wfId);

        // Queue metrics should now be 0
        QueueMetricsResponse m4 = dispatcherService.getQueueMetrics();
        assertThat(m4.totalDepth()).isEqualTo(0);
        assertThat(m4.depthByPriority()).isEmpty();
        assertThat(m4.depthByType()).isEmpty();
        assertThat(m4.oldestQueuedAgeSeconds()).isEqualTo(0.0);
    }

    @Test
    @DisplayName("Exposes queue metrics via GET /api/v1/tasks/queue/metrics HTTP endpoint")
    void shouldExposeQueueMetricsViaRestEndpoint() {
        UUID wfId = createWorkflow();
        Instant baseTime = Instant.now().minusSeconds(45);

        createQueuedTask(wfId, "http-1", TaskType.STANDARD, 90, baseTime);
        createQueuedTask(wfId, "http-2", TaskType.AGENT, 90, baseTime);
        createQueuedTask(wfId, "http-3", TaskType.APPROVAL, 30, baseTime);

        ResponseEntity<QueueMetricsResponse> response = restTemplate.getForEntity(
                baseUrl("/api/v1/tasks/queue/metrics"),
                QueueMetricsResponse.class
        );

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        QueueMetricsResponse body = response.getBody();
        assertThat(body).isNotNull();
        assertThat(body.totalDepth()).isEqualTo(3);
        assertThat(body.depthByPriority()).containsEntry(90, 2L).containsEntry(30, 1L);
        assertThat(body.depthByType()).containsEntry("STANDARD", 1L).containsEntry("AGENT", 1L).containsEntry("APPROVAL", 1L);
        assertThat(body.oldestQueuedAgeSeconds()).isGreaterThanOrEqualTo(40.0);
    }
}
