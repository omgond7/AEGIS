package com.aegis.repository;

import com.aegis.model.Workflow;
import org.springframework.data.jdbc.repository.query.Modifying;
import org.springframework.data.jdbc.repository.query.Query;
import org.springframework.data.repository.CrudRepository;
import org.springframework.data.repository.query.Param;

import java.util.List;
import java.util.Map;
import java.util.UUID;

public interface WorkflowRepository extends CrudRepository<Workflow, UUID> {

    @Query("SELECT * FROM workflows WHERE (CAST(:status AS VARCHAR) IS NULL OR status = :status) ORDER BY created_at DESC LIMIT :limit OFFSET :offset")
    List<Workflow> findFiltered(@Param("status") String status, @Param("limit") int limit, @Param("offset") int offset);

    @Query("SELECT COUNT(*) FROM workflows WHERE (CAST(:status AS VARCHAR) IS NULL OR status = :status)")
    long countFiltered(@Param("status") String status);

    @Modifying
    @Query("UPDATE workflows SET status = :newStatus, updated_at = NOW(), version = version + 1 WHERE id = :id AND status = :expectedStatus")
    int updateStatus(@Param("id") UUID id, @Param("expectedStatus") String expectedStatus, @Param("newStatus") String newStatus);

    @Modifying
    @Query("UPDATE workflows SET status = 'RUNNING', started_at = NOW(), updated_at = NOW(), version = version + 1 WHERE id = :id AND status = 'CREATED'")
    int setStarted(@Param("id") UUID id);

    @Modifying
    @Query("UPDATE workflows SET status = 'COMPLETED', completed_at = NOW(), updated_at = NOW(), version = version + 1 WHERE id = :id AND status = 'RUNNING'")
    int setCompleted(@Param("id") UUID id);

    @Modifying
    @Query("UPDATE workflows SET status = 'FAILED', completed_at = NOW(), updated_at = NOW(), version = version + 1 WHERE id = :id AND status = 'RUNNING'")
    int setFailed(@Param("id") UUID id);

    @Modifying
    @Query("UPDATE workflows SET status = 'CANCELLED', completed_at = NOW(), updated_at = NOW(), version = version + 1 WHERE id = :id AND status NOT IN ('COMPLETED', 'FAILED', 'CANCELLED')")
    int setCancelled(@Param("id") UUID id);

    @Query(value = "SELECT status, COUNT(*) as cnt FROM workflows GROUP BY status", rowMapperClass = org.springframework.jdbc.core.ColumnMapRowMapper.class)
    List<Map<String, Object>> countByStatus();

    @Query("SELECT * FROM workflows WHERE status = :status ORDER BY created_at DESC")
    List<Workflow> findByStatus(@Param("status") String status);
}
