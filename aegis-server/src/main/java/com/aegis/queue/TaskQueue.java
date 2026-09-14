package com.aegis.queue;

import com.aegis.model.Task;
import com.aegis.model.enums.TaskType;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface TaskQueue {

    /**
     * Atomically claims the next available QUEUED task matching the given task types.
     *
     * @param workerId the worker claiming the task
     * @param taskTypes the allowed task types (empty or null means any type)
     * @return the claimed task with lease information, or empty if none available
     */
    Optional<Task> claim(UUID workerId, List<TaskType> taskTypes);

    /**
     * Atomically claims the next available QUEUED task of any type.
     *
     * @param workerId the worker claiming the task
     * @return the claimed task with lease information, or empty if none available
     */
    Optional<Task> claim(UUID workerId);

    /**
     * Returns the total count of tasks currently in QUEUED status.
     */
    int getQueueDepth();

    /**
     * Returns comprehensive queue metrics and distributions across priorities and types.
     */
    com.aegis.dto.response.QueueMetricsResponse getMetrics();
}
