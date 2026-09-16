package com.aegis.repository;

import com.aegis.model.Worker;
import org.springframework.data.jdbc.repository.query.Modifying;
import org.springframework.data.jdbc.repository.query.Query;
import org.springframework.data.repository.CrudRepository;
import org.springframework.data.repository.query.Param;

import java.util.List;
import java.util.UUID;

public interface WorkerRepository extends CrudRepository<Worker, UUID> {

    @Query("SELECT * FROM workers WHERE status = :status ORDER BY registered_at DESC")
    List<Worker> findByStatus(@Param("status") String status);

    @Query("SELECT * FROM workers ORDER BY registered_at DESC")
    List<Worker> findAllOrdered();

    @Modifying
    @Query("UPDATE workers SET last_heartbeat_at = NOW(), status = CASE WHEN status = 'OFFLINE' THEN 'ACTIVE' ELSE status END WHERE id = :id")
    int heartbeat(@Param("id") UUID id);

    @Modifying
    @Query("UPDATE workers SET status = 'OFFLINE' WHERE status = 'ACTIVE' AND last_heartbeat_at < NOW() - (CAST(:thresholdMs AS TEXT) || ' milliseconds')::INTERVAL")
    int markStaleOffline(@Param("thresholdMs") long thresholdMs);

    @Query("SELECT COUNT(*) FROM workers WHERE status = 'ACTIVE'")
    int countActive();

    @Modifying
    @Query("UPDATE workers SET status = :status WHERE id = :id")
    int updateStatus(@Param("id") UUID id, @Param("status") String status);

    @Modifying
    @Query("UPDATE workers SET current_tasks = GREATEST(0, current_tasks + :delta) WHERE id = :id")
    int updateCurrentTasks(@Param("id") UUID id, @Param("delta") int delta);
}
