package com.aegis.service;

import com.aegis.dto.dashboard.DashboardQueueResponse;
import com.aegis.dto.dashboard.DashboardStatsResponse;
import com.aegis.dto.dashboard.DashboardTimelineItem;
import com.aegis.dto.response.WorkerResponse;
import com.aegis.repository.DeadLetterRepository;
import com.aegis.repository.TaskRepository;
import com.aegis.repository.WorkerRepository;
import com.aegis.repository.WorkflowRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.sql.Timestamp;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Service aggregating core operational metrics, queue depth breakdowns,
 * worker pools, and execution attempt timeline for the AEGIS web dashboard.
 */
@Service
@Slf4j
@RequiredArgsConstructor
public class DashboardService {

    private final WorkflowRepository workflowRepository;
    private final TaskRepository taskRepository;
    private final WorkerRepository workerRepository;
    private final DeadLetterRepository deadLetterRepository;
    private final WorkerRegistryService workerRegistryService;
    private final JdbcTemplate jdbcTemplate;

    @Transactional(readOnly = true)
    public DashboardStatsResponse getStats() {
        Map<String, Long> workflows = new LinkedHashMap<>();
        for (Map<String, Object> row : workflowRepository.countByStatus()) {
            if (row.get("status") != null && row.get("cnt") != null) {
                workflows.put(String.valueOf(row.get("status")), ((Number) row.get("cnt")).longValue());
            }
        }
        long totalWorkflows = workflowRepository.count();

        Map<String, Long> tasks = new LinkedHashMap<>();
        for (Map<String, Object> row : taskRepository.countAllByStatus()) {
            if (row.get("status") != null && row.get("cnt") != null) {
                tasks.put(String.valueOf(row.get("status")), ((Number) row.get("cnt")).longValue());
            }
        }
        long totalTasks = taskRepository.count();

        int queueDepth = taskRepository.getQueueDepth();
        int activeWorkers = workerRepository.countActive();
        long totalWorkers = workerRepository.count();
        long deadLetterTotal = deadLetterRepository.countTotal();
        double oldestQueuedAgeSeconds = taskRepository.getOldestQueuedAge();

        return new DashboardStatsResponse(
                workflows,
                totalWorkflows,
                tasks,
                totalTasks,
                queueDepth,
                activeWorkers,
                totalWorkers,
                deadLetterTotal,
                oldestQueuedAgeSeconds
        );
    }

    @Transactional(readOnly = true)
    public List<WorkerResponse> getWorkers() {
        return workerRegistryService.listWorkers();
    }

    @Transactional(readOnly = true)
    public DashboardQueueResponse getQueue() {
        int totalDepth = taskRepository.getQueueDepth();
        double oldestQueuedAgeSeconds = taskRepository.getOldestQueuedAge();

        Map<Integer, Long> byPriority = new LinkedHashMap<>();
        for (Map<String, Object> row : taskRepository.getQueueDepthByPriority()) {
            if (row.get("priority") != null && row.get("cnt") != null) {
                byPriority.put(((Number) row.get("priority")).intValue(), ((Number) row.get("cnt")).longValue());
            }
        }

        Map<String, Long> byType = new LinkedHashMap<>();
        for (Map<String, Object> row : taskRepository.getQueueDepthByType()) {
            if (row.get("type") != null && row.get("cnt") != null) {
                byType.put(String.valueOf(row.get("type")), ((Number) row.get("cnt")).longValue());
            }
        }

        return new DashboardQueueResponse(totalDepth, oldestQueuedAgeSeconds, byPriority, byType);
    }

    @Transactional(readOnly = true)
    public List<DashboardTimelineItem> getTimeline(int limit) {
        String sql = """
            SELECT 
                ta.id,
                ta.task_id,
                t.name AS task_name,
                t.workflow_id,
                ta.worker_id,
                w.name AS worker_name,
                ta.attempt_number,
                ta.status,
                ta.started_at,
                ta.completed_at,
                CASE 
                    WHEN ta.completed_at IS NOT NULL AND ta.started_at IS NOT NULL 
                    THEN CAST(EXTRACT(EPOCH FROM (ta.completed_at - ta.started_at)) * 1000 AS BIGINT)
                    ELSE NULL 
                END AS duration_ms,
                ta.error_message
            FROM task_attempts ta
            LEFT JOIN tasks t ON ta.task_id = t.id
            LEFT JOIN workers w ON ta.worker_id = w.id
            ORDER BY ta.started_at DESC, ta.id DESC
            LIMIT ?
            """;

        return jdbcTemplate.query(sql, (rs, rowNum) -> {
            Timestamp startedTs = rs.getTimestamp("started_at");
            Timestamp completedTs = rs.getTimestamp("completed_at");
            Object durationObj = rs.getObject("duration_ms");
            Long durationMs = durationObj != null ? ((Number) durationObj).longValue() : null;

            return new DashboardTimelineItem(
                    rs.getObject("id", UUID.class),
                    rs.getObject("task_id", UUID.class),
                    rs.getString("task_name"),
                    rs.getObject("workflow_id", UUID.class),
                    rs.getObject("worker_id", UUID.class),
                    rs.getString("worker_name"),
                    rs.getInt("attempt_number"),
                    rs.getString("status"),
                    startedTs != null ? startedTs.toInstant() : null,
                    completedTs != null ? completedTs.toInstant() : null,
                    durationMs,
                    rs.getString("error_message")
            );
        }, limit);
    }
}
