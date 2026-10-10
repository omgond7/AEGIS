package com.aegis.repository;

import com.aegis.model.Task;
import org.springframework.data.jdbc.repository.query.Modifying;
import org.springframework.data.jdbc.repository.query.Query;
import org.springframework.data.repository.CrudRepository;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

public interface TaskRepository extends CrudRepository<Task, UUID>, TaskRepositoryCustom {

    @Query("SELECT * FROM tasks WHERE workflow_id = :workflowId ORDER BY created_at ASC")
    List<Task> findByWorkflowId(@Param("workflowId") UUID workflowId);

    @Modifying
    @Query("UPDATE tasks SET status = :status, completed_at = CASE WHEN :status IN ('SUCCEEDED', 'FAILED', 'TIMED_OUT', 'DEAD_LETTERED', 'CANCELLED') THEN NOW() ELSE completed_at END, updated_at = NOW() WHERE id = :id")
    int updateStatus(@Param("id") UUID id, @Param("status") String status);

    @Modifying
    @Query("""
        UPDATE tasks SET status = 'RUNNING',
            started_at = NOW(), updated_at = NOW()
        WHERE id = :id AND lease_id = :leaseId AND status = 'LEASED'
        """)
    int startTask(@Param("id") UUID id, @Param("leaseId") UUID leaseId);

    @Modifying
    @Query("""
        UPDATE tasks SET status = 'SUCCEEDED',
            result = :result::jsonb, completed_at = NOW(), updated_at = NOW()
        WHERE id = :id AND lease_id = :leaseId AND status IN ('LEASED', 'RUNNING')
        """)
    int completeTask(@Param("id") UUID id, @Param("leaseId") UUID leaseId, @Param("result") String result);

    @Modifying
    @Query("""
        UPDATE tasks SET status = 'FAILED',
            error_message = :errorMsg, completed_at = NOW(), updated_at = NOW()
        WHERE id = :id AND lease_id = :leaseId AND status IN ('LEASED', 'RUNNING')
        """)
    int failTask(@Param("id") UUID id, @Param("leaseId") UUID leaseId, @Param("errorMsg") String errorMsg);

    @Modifying
    @Query("""
        UPDATE tasks SET
            status = 'QUEUED',
            retry_count = retry_count + 1,
            queued_at = :queuedAt,
            worker_id = NULL,
            lease_id = NULL,
            lease_expires_at = NULL,
            lease_version = lease_version + 1,
            error_message = :errorMsg,
            updated_at = NOW()
        WHERE id = :id AND lease_id = :leaseId AND status IN ('LEASED', 'RUNNING')
        """)
    int retryTask(@Param("id") UUID id, @Param("leaseId") UUID leaseId, @Param("queuedAt") Instant queuedAt, @Param("errorMsg") String errorMsg);

    @Modifying
    @Query("""
        UPDATE tasks SET
            status = 'DEAD_LETTERED',
            retry_count = retry_count + 1,
            completed_at = NOW(),
            worker_id = NULL,
            lease_id = NULL,
            lease_expires_at = NULL,
            error_message = :errorMsg,
            updated_at = NOW()
        WHERE id = :id AND lease_id = :leaseId AND status IN ('LEASED', 'RUNNING')
        """)
    int deadLetterTask(@Param("id") UUID id, @Param("leaseId") UUID leaseId, @Param("errorMsg") String errorMsg);

    @Query("SELECT * FROM tasks WHERE status = 'TIMED_OUT' ORDER BY priority DESC, created_at ASC")
    List<Task> findTimedOutTasks();

    @Modifying
    @Query("""
        UPDATE tasks SET
            status = 'QUEUED',
            retry_count = retry_count + 1,
            queued_at = :queuedAt,
            worker_id = NULL,
            lease_id = NULL,
            lease_expires_at = NULL,
            lease_version = lease_version + 1,
            error_message = :errorMsg,
            completed_at = NULL,
            updated_at = NOW()
        WHERE id = :id AND status = 'TIMED_OUT'
        """)
    int retryTimedOutTask(@Param("id") UUID id, @Param("queuedAt") Instant queuedAt, @Param("errorMsg") String errorMsg);

    @Modifying
    @Query("""
        UPDATE tasks SET
            status = 'DEAD_LETTERED',
            retry_count = retry_count + 1,
            completed_at = NOW(),
            worker_id = NULL,
            lease_id = NULL,
            lease_expires_at = NULL,
            error_message = :errorMsg,
            updated_at = NOW()
        WHERE id = :id AND status = 'TIMED_OUT'
        """)
    int deadLetterTimedOutTask(@Param("id") UUID id, @Param("errorMsg") String errorMsg);

    @Modifying
    @Query("""
        UPDATE tasks SET lease_expires_at = :newExpiry, updated_at = NOW()
        WHERE id = :id AND lease_id = :leaseId AND status IN ('LEASED', 'RUNNING')
        """)
    int extendLease(@Param("id") UUID id, @Param("leaseId") UUID leaseId, @Param("newExpiry") Instant newExpiry);

    @Modifying
    @Query("""
        UPDATE tasks SET
            status = 'QUEUED',
            worker_id = NULL,
            lease_id = NULL,
            lease_expires_at = NULL,
            version = version + 1,
            updated_at = NOW()
        WHERE id = :id AND lease_id = :leaseId AND status = 'LEASED'
        """)
    int releaseClaim(@Param("id") UUID id, @Param("leaseId") UUID leaseId);

    @Modifying
    @Query("""
        UPDATE tasks SET
            status = 'QUEUED',
            queued_at = :queuedAt,
            worker_id = NULL,
            lease_id = NULL,
            lease_expires_at = NULL,
            version = version + 1,
            updated_at = NOW()
        WHERE id = :id AND lease_id = :leaseId AND status = 'LEASED'
        """)
    int releaseClaim(@Param("id") UUID id, @Param("leaseId") UUID leaseId, @Param("queuedAt") Instant queuedAt);

    @Query("""
        SELECT t.* FROM tasks t
        WHERE t.workflow_id = :workflowId
          AND t.status = 'PENDING'
          AND NOT EXISTS (
              SELECT 1 FROM task_dependencies td
              JOIN tasks dep ON td.depends_on_task_id = dep.id
              WHERE td.task_id = t.id
                AND dep.status != 'SUCCEEDED'
          )
        ORDER BY t.priority DESC, t.created_at ASC
        """)
    List<Task> findReadyTasks(@Param("workflowId") UUID workflowId);

    @Query("""
        SELECT t.* FROM tasks t
        JOIN workflows w ON t.workflow_id = w.id
        WHERE w.status = 'RUNNING'
          AND t.status = 'PENDING'
          AND NOT EXISTS (
              SELECT 1 FROM task_dependencies td
              JOIN tasks dep ON td.depends_on_task_id = dep.id
              WHERE td.task_id = t.id
                AND dep.status != 'SUCCEEDED'
          )
        ORDER BY t.priority DESC, t.created_at ASC
        """)
    List<Task> findAllReadyTasks();

    @Modifying
    @Query("UPDATE tasks SET status = 'QUEUED', queued_at = NOW(), updated_at = NOW() WHERE id IN (:taskIds) AND status = 'PENDING'")
    int enqueueTasks(@Param("taskIds") List<UUID> taskIds);

    @Query(value = "SELECT status, COUNT(*) as cnt FROM tasks WHERE workflow_id = :workflowId GROUP BY status", rowMapperClass = org.springframework.jdbc.core.ColumnMapRowMapper.class)
    List<Map<String, Object>> countByStatusForWorkflow(@Param("workflowId") UUID workflowId);

    @Query(value = "SELECT status, COUNT(*) as cnt FROM tasks GROUP BY status", rowMapperClass = org.springframework.jdbc.core.ColumnMapRowMapper.class)
    List<Map<String, Object>> countAllByStatus();

    @Query("SELECT COUNT(*) FROM tasks WHERE status = 'QUEUED'")
    int getQueueDepth();

    @Modifying
    @Query("""
        UPDATE tasks SET status = 'CANCELLED', completed_at = NOW(), updated_at = NOW()
        WHERE workflow_id = :workflowId
          AND status NOT IN ('SUCCEEDED', 'FAILED', 'TIMED_OUT', 'DEAD_LETTERED', 'CANCELLED')
        """)
    int cancelWorkflowTasks(@Param("workflowId") UUID workflowId);

    @Query(value = "SELECT priority, COUNT(*) as cnt FROM tasks WHERE status = 'QUEUED' GROUP BY priority ORDER BY priority DESC", rowMapperClass = org.springframework.jdbc.core.ColumnMapRowMapper.class)
    List<Map<String, Object>> getQueueDepthByPriority();

    @Query(value = "SELECT type, COUNT(*) as cnt FROM tasks WHERE status = 'QUEUED' GROUP BY type", rowMapperClass = org.springframework.jdbc.core.ColumnMapRowMapper.class)
    List<Map<String, Object>> getQueueDepthByType();

    @Query("SELECT COALESCE(EXTRACT(EPOCH FROM NOW() - MIN(queued_at)), 0) FROM tasks WHERE status = 'QUEUED'")
    double getOldestQueuedAge();

    @Modifying
    @Query("""
        UPDATE tasks SET
            status = 'QUEUED',
            retry_count = 0,
            queued_at = NOW(),
            worker_id = NULL,
            lease_id = NULL,
            lease_expires_at = NULL,
            error_message = NULL,
            completed_at = NULL,
            updated_at = NOW(),
            version = version + 1
        WHERE id = :id
        """)
    int resetForRetry(@Param("id") UUID id);
}
