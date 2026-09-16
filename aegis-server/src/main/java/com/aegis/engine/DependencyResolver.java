package com.aegis.engine;

import com.aegis.model.Task;
import com.aegis.model.enums.TaskStatus;
import com.aegis.repository.TaskRepository;
import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Engine component for evaluating task readiness and resolving DAG dependencies.
 * Determines which tasks in a workflow are eligible to be transitioned from PENDING to QUEUED.
 *
 * <p>Readiness Rules:
 * <ol>
 *   <li>A task must be in {@link TaskStatus#PENDING} status to be eligible.</li>
 *   <li>If a task has no dependencies (root task), it is immediately eligible when PENDING.</li>
 *   <li>If a task has dependencies, ALL prerequisite tasks must be in {@link TaskStatus#SUCCEEDED} status.</li>
 *   <li>If any prerequisite task is not SUCCEEDED (e.g. PENDING, QUEUED, LEASED, RUNNING, FAILED, TIMED_OUT,
 *       CANCELLED, DEAD_LETTERED), the task is NOT eligible.</li>
 * </ol>
 */
@Component
@RequiredArgsConstructor
public class DependencyResolver {

    private static final Logger log = LoggerFactory.getLogger(DependencyResolver.class);

    private final TaskRepository taskRepository;

    /**
     * Finds tasks in a specific workflow that are currently in PENDING state and whose dependencies
     * have all transitioned to SUCCEEDED (or tasks with no dependencies).
     *
     * @param workflowId the workflow ID to evaluate
     * @return list of ready tasks eligible for scheduling, ordered by priority DESC, created_at ASC
     */
    public List<Task> findReadyTasks(UUID workflowId) {
        if (workflowId == null) {
            return Collections.emptyList();
        }
        List<Task> readyTasks = taskRepository.findReadyTasks(workflowId);
        log.debug("Found {} ready tasks for workflow {}", readyTasks.size(), workflowId);
        return readyTasks;
    }

    /**
     * Finds all ready tasks across all RUNNING workflows.
     *
     * @return list of ready tasks eligible for scheduling, ordered by priority DESC, created_at ASC
     */
    public List<Task> findAllReadyTasks() {
        List<Task> readyTasks = taskRepository.findAllReadyTasks();
        log.debug("Found {} ready tasks across all running workflows", readyTasks.size());
        return readyTasks;
    }

    /**
     * Evaluates in-memory whether a task with the given status and prerequisite statuses is ready for scheduling.
     *
     * @param taskStatus           the current status of the task under evaluation
     * @param prerequisiteStatuses the collection of statuses of all tasks this task depends on
     * @return true if the task is eligible for scheduling, false otherwise
     */
    public boolean isTaskReady(TaskStatus taskStatus, Collection<TaskStatus> prerequisiteStatuses) {
        if (taskStatus != TaskStatus.PENDING) {
            return false;
        }
        if (prerequisiteStatuses == null || prerequisiteStatuses.isEmpty()) {
            return true;
        }
        for (TaskStatus prereqStatus : prerequisiteStatuses) {
            if (prereqStatus != TaskStatus.SUCCEEDED) {
                return false;
            }
        }
        return true;
    }

    /**
     * Filters a collection of tasks in memory, returning only those that are currently PENDING
     * and whose prerequisites are all SUCCEEDED (or have no prerequisites).
     *
     * @param tasks           all tasks under evaluation
     * @param dependenciesMap map from task ID to the list of task IDs it depends on
     * @return list of tasks eligible for scheduling
     */
    public List<Task> resolveReadyTasks(Collection<Task> tasks, Map<UUID, List<UUID>> dependenciesMap) {
        if (tasks == null || tasks.isEmpty()) {
            return Collections.emptyList();
        }

        Map<UUID, TaskStatus> statusMap = new HashMap<>();
        for (Task t : tasks) {
            if (t.getId() != null && t.getStatus() != null) {
                statusMap.put(t.getId(), t.getStatus());
            }
        }

        List<Task> ready = new ArrayList<>();
        for (Task t : tasks) {
            if (t.getStatus() != TaskStatus.PENDING) {
                continue;
            }
            List<UUID> prereqIds = dependenciesMap != null ? dependenciesMap.get(t.getId()) : null;
            if (prereqIds == null || prereqIds.isEmpty()) {
                ready.add(t);
                continue;
            }

            boolean allSucceeded = true;
            for (UUID prereqId : prereqIds) {
                TaskStatus prereqStatus = statusMap.get(prereqId);
                if (prereqStatus != TaskStatus.SUCCEEDED) {
                    allSucceeded = false;
                    break;
                }
            }

            if (allSucceeded) {
                ready.add(t);
            }
        }

        return ready;
    }

    /**
     * Checks whether a task has any dependency that has permanently failed
     * (FAILED, DEAD_LETTERED, TIMED_OUT, or CANCELLED).
     *
     * @param taskId          the task ID under evaluation
     * @param dependenciesMap map from task ID to prerequisite task IDs
     * @param statusMap       map from task ID to current TaskStatus
     * @return true if at least one dependency is in a failed terminal state
     */
    public boolean hasFailedDependency(UUID taskId, Map<UUID, List<UUID>> dependenciesMap, Map<UUID, TaskStatus> statusMap) {
        if (taskId == null || dependenciesMap == null || statusMap == null) {
            return false;
        }
        List<UUID> prereqIds = dependenciesMap.get(taskId);
        if (prereqIds == null || prereqIds.isEmpty()) {
            return false;
        }
        for (UUID prereqId : prereqIds) {
            TaskStatus status = statusMap.get(prereqId);
            if (status == TaskStatus.FAILED || status == TaskStatus.DEAD_LETTERED
                    || status == TaskStatus.TIMED_OUT || status == TaskStatus.CANCELLED) {
                return true;
            }
        }
        return false;
    }
}
