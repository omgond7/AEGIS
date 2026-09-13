package com.aegis.repository;

import com.aegis.model.TaskAttempt;
import org.springframework.data.jdbc.repository.query.Query;
import org.springframework.data.repository.CrudRepository;
import org.springframework.data.repository.query.Param;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface TaskAttemptRepository extends CrudRepository<TaskAttempt, UUID> {

    @Query("SELECT * FROM task_attempts WHERE task_id = :taskId ORDER BY attempt_number ASC")
    List<TaskAttempt> findByTaskIdOrderByAttemptNumber(@Param("taskId") UUID taskId);

    @Query("SELECT * FROM task_attempts WHERE task_id = :taskId ORDER BY attempt_number DESC LIMIT 1")
    Optional<TaskAttempt> findLatestByTaskId(@Param("taskId") UUID taskId);

    @Query("SELECT COALESCE(MAX(attempt_number), 0) FROM task_attempts WHERE task_id = :taskId")
    int getMaxAttemptNumber(@Param("taskId") UUID taskId);
}
