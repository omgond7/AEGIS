package com.aegis.repository;

import com.aegis.model.Task;
import com.aegis.model.enums.TaskType;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

public interface TaskRepositoryCustom {

    /**
     * Atomically claims the next available QUEUED task for a worker.
     * Uses SELECT FOR UPDATE SKIP LOCKED.
     * Returns Optional.empty() if no task is available.
     */
    Optional<Task> claimTask(UUID workerId, List<TaskType> taskTypes);

    /**
     * Finds tasks with expired leases and resets them to QUEUED.
     * Returns the reclaimed tasks.
     */
    List<Task> reclaimExpiredLeases();

    /**
     * Finds RUNNING tasks exceeding their execution timeout (timeout_seconds)
     * and updates their status to TIMED_OUT, incrementing lease_version.
     * Returns the timed-out tasks.
     */
    List<Task> timeoutRunningTasks();

    /**
     * Batch-inserts tasks and their dependencies within a transaction.
     */
    void createBatchWithDependencies(List<Task> tasks, Map<UUID, List<UUID>> dependencies);

    /**
     * Returns dependency IDs for a task.
     */
    List<UUID> getDependencies(UUID taskId);

    /**
     * Returns dependent task IDs (tasks that depend on the given task).
     */
    List<UUID> getDependents(UUID taskId);
}
