package com.aegis.repository;

import com.aegis.model.Task;
import com.aegis.model.enums.TaskStatus;
import com.aegis.model.enums.TaskType;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.util.*;

@Repository
@RequiredArgsConstructor
public class TaskRepositoryCustomImpl implements TaskRepositoryCustom {

    private final JdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;

    private final RowMapper<Task> taskRowMapper = (rs, rowNum) -> {
        Task t = new Task();
        t.setId(rs.getObject("id", UUID.class));
        t.setWorkflowId(rs.getObject("workflow_id", UUID.class));
        t.setName(rs.getString("name"));

        String typeStr = rs.getString("type");
        if (typeStr != null) {
            t.setType(TaskType.valueOf(typeStr));
        }

        String statusStr = rs.getString("status");
        if (statusStr != null) {
            t.setStatus(TaskStatus.valueOf(statusStr));
        }

        t.setPriority(rs.getInt("priority"));
        t.setPayload(deserializeJson(rs.getString("payload")));
        t.setResult(deserializeJson(rs.getString("result")));
        t.setErrorMessage(rs.getString("error_message"));

        t.setWorkerId(rs.getObject("worker_id", UUID.class));
        t.setLeaseId(rs.getObject("lease_id", UUID.class));

        Timestamp leaseExpiresAt = rs.getTimestamp("lease_expires_at");
        t.setLeaseExpiresAt(leaseExpiresAt != null ? leaseExpiresAt.toInstant() : null);

        t.setLeaseVersion(rs.getInt("lease_version"));
        t.setMaxRetries(rs.getInt("max_retries"));
        t.setRetryCount(rs.getInt("retry_count"));
        t.setRetryBackoffBaseSeconds(rs.getInt("retry_backoff_base_seconds"));
        t.setTimeoutSeconds(rs.getInt("timeout_seconds"));
        t.setHeartbeatTimeoutSeconds(rs.getInt("heartbeat_timeout_seconds"));

        t.setIdempotencyKey(rs.getString("idempotency_key"));
        t.setRateLimitKey(rs.getString("rate_limit_key"));

        Object rateLimitPerSec = rs.getObject("rate_limit_per_second");
        t.setRateLimitPerSecond(rateLimitPerSec != null ? ((Number) rateLimitPerSec).intValue() : null);

        Timestamp createdAt = rs.getTimestamp("created_at");
        t.setCreatedAt(createdAt != null ? createdAt.toInstant() : null);

        Timestamp updatedAt = rs.getTimestamp("updated_at");
        t.setUpdatedAt(updatedAt != null ? updatedAt.toInstant() : null);

        Timestamp queuedAt = rs.getTimestamp("queued_at");
        t.setQueuedAt(queuedAt != null ? queuedAt.toInstant() : null);

        Timestamp startedAt = rs.getTimestamp("started_at");
        t.setStartedAt(startedAt != null ? startedAt.toInstant() : null);

        Timestamp completedAt = rs.getTimestamp("completed_at");
        t.setCompletedAt(completedAt != null ? completedAt.toInstant() : null);

        t.setVersion(rs.getInt("version"));

        return t;
    };

    @Override
    public Optional<Task> claimTask(UUID workerId, List<TaskType> taskTypes) {
        String sql = """
            WITH claimable AS (
                SELECT id
                FROM tasks
                WHERE status = 'QUEUED'
                  AND (queued_at IS NULL OR queued_at <= NOW())
                  AND (CAST(? AS TEXT) IS NULL OR type = ANY(?::text[]))
                ORDER BY priority DESC, queued_at ASC, created_at ASC
                LIMIT 1
                FOR UPDATE SKIP LOCKED
            )
            UPDATE tasks
            SET status = 'LEASED',
                worker_id = ?,
                lease_id = gen_random_uuid(),
                lease_expires_at = NOW() + (heartbeat_timeout_seconds || ' seconds')::INTERVAL,
                lease_version = lease_version + 1,
                updated_at = NOW()
            FROM claimable
            WHERE tasks.id = claimable.id
            RETURNING tasks.*;
            """;

        String typesArray = (taskTypes == null || taskTypes.isEmpty()) ? null :
            "{" + String.join(",", taskTypes.stream().map(Enum::name).toList()) + "}";

        List<Task> result = jdbcTemplate.query(sql, taskRowMapper,
            typesArray, typesArray, workerId);

        return result.isEmpty() ? Optional.empty() : Optional.of(result.get(0));
    }

    @Override
    public List<Task> reclaimExpiredLeases() {
        String sql = """
            WITH updated AS (
                UPDATE tasks
                SET status = CASE WHEN retry_count >= max_retries THEN 'DEAD_LETTERED' ELSE 'QUEUED' END,
                    worker_id = NULL,
                    lease_id = NULL,
                    lease_expires_at = NULL,
                    lease_version = lease_version + 1,
                    retry_count = retry_count + 1,
                    queued_at = CASE WHEN retry_count >= max_retries THEN NULL ELSE NOW() END,
                    error_message = CASE WHEN retry_count >= max_retries THEN 'Max retries exceeded on lease expiration' ELSE error_message END,
                    updated_at = NOW()
                WHERE status IN ('LEASED', 'RUNNING')
                  AND lease_expires_at < NOW()
                RETURNING *
            ),
            inserted_dlq AS (
                INSERT INTO dead_letter_queue (task_id, workflow_id, task_name, reason, last_error, total_attempts, original_payload)
                SELECT id, workflow_id, name, 'MAX_RETRIES_EXCEEDED', error_message, retry_count, payload
                FROM updated WHERE status = 'DEAD_LETTERED'
            )
            SELECT * FROM updated;
            """;

        return jdbcTemplate.query(sql, taskRowMapper);
    }

    @Override
    public List<Task> timeoutRunningTasks() {
        String sql = """
            WITH to_update AS (
                SELECT id, worker_id, timeout_seconds FROM tasks
                WHERE status = 'RUNNING'
                  AND started_at IS NOT NULL
                  AND started_at + (timeout_seconds || ' seconds')::INTERVAL < NOW()
            ),
            updated AS (
                UPDATE tasks t
                SET status = 'TIMED_OUT',
                    lease_version = t.lease_version + 1,
                    worker_id = NULL,
                    lease_id = NULL,
                    lease_expires_at = NULL,
                    error_message = 'Task execution timed out after ' || t.timeout_seconds || ' seconds',
                    completed_at = NOW(),
                    updated_at = NOW()
                FROM to_update
                WHERE t.id = to_update.id
                RETURNING t.id, t.workflow_id, t.name, t.type, t.status, t.priority,
                          t.payload, t.result, t.error_message,
                          to_update.worker_id,
                          t.lease_id, t.lease_expires_at, t.lease_version,
                          t.max_retries, t.retry_count, t.retry_backoff_base_seconds,
                          t.timeout_seconds, t.heartbeat_timeout_seconds,
                          t.rate_limit_key, t.rate_limit_per_second, t.idempotency_key,
                          t.created_at, t.updated_at, t.queued_at, t.started_at, t.completed_at,
                          t.version
            )
            SELECT * FROM updated;
            """;

        return jdbcTemplate.query(sql, taskRowMapper);
    }

    @Override
    public void createBatchWithDependencies(List<Task> tasks, Map<UUID, List<UUID>> dependencies) {
        String taskSql = """
            INSERT INTO tasks (id, workflow_id, name, type, status, priority, payload,
                max_retries, retry_count, retry_backoff_base_seconds, timeout_seconds, heartbeat_timeout_seconds,
                rate_limit_key, rate_limit_per_second, idempotency_key,
                created_at, updated_at, lease_version, version)
            VALUES (?, ?, ?, ?, 'PENDING', ?, ?::jsonb, ?, 0, ?, ?, ?, ?, ?, ?, NOW(), NOW(), 0, 1)
            """;

        List<Object[]> taskBatchArgs = new ArrayList<>(tasks.size());
        for (Task task : tasks) {
            UUID taskId = task.getId() != null ? task.getId() : UUID.randomUUID();
            task.setId(taskId);
            task.setVersion(1);
            taskBatchArgs.add(new Object[]{
                taskId, task.getWorkflowId(), task.getName(),
                task.getType().name(), task.getPriority(), serializeJson(task.getPayload()),
                task.getMaxRetries() > 0 ? task.getMaxRetries() : 3,
                task.getRetryBackoffBaseSeconds() > 0 ? task.getRetryBackoffBaseSeconds() : 2,
                task.getTimeoutSeconds() > 0 ? task.getTimeoutSeconds() : 300,
                task.getHeartbeatTimeoutSeconds() > 0 ? task.getHeartbeatTimeoutSeconds() : 30,
                task.getRateLimitKey(), task.getRateLimitPerSecond(),
                task.getIdempotencyKey()
            });
        }
        jdbcTemplate.batchUpdate(taskSql, taskBatchArgs);

        if (dependencies != null && !dependencies.isEmpty()) {
            String depSql = "INSERT INTO task_dependencies (task_id, depends_on_task_id) VALUES (?, ?)";
            List<Object[]> depBatchArgs = new ArrayList<>();
            for (var entry : dependencies.entrySet()) {
                for (UUID depId : entry.getValue()) {
                    depBatchArgs.add(new Object[]{entry.getKey(), depId});
                }
            }
            if (!depBatchArgs.isEmpty()) {
                jdbcTemplate.batchUpdate(depSql, depBatchArgs);
            }
        }
    }

    @Override
    public List<UUID> getDependencies(UUID taskId) {
        return jdbcTemplate.queryForList(
            "SELECT depends_on_task_id FROM task_dependencies WHERE task_id = ?",
            UUID.class, taskId);
    }

    @Override
    public List<UUID> getDependents(UUID taskId) {
        return jdbcTemplate.queryForList(
            "SELECT task_id FROM task_dependencies WHERE depends_on_task_id = ?",
            UUID.class, taskId);
    }

    private String serializeJson(Map<String, Object> map) {
        if (map == null) return "{}";
        try {
            return objectMapper.writeValueAsString(map);
        } catch (JsonProcessingException e) {
            throw new RuntimeException("Failed to serialize JSON", e);
        }
    }

    private Map<String, Object> deserializeJson(String json) {
        if (json == null || json.isBlank()) return Collections.emptyMap();
        try {
            return objectMapper.readValue(json, new TypeReference<Map<String, Object>>() {});
        } catch (JsonProcessingException e) {
            throw new RuntimeException("Failed to deserialize JSON: " + json, e);
        }
    }
}
