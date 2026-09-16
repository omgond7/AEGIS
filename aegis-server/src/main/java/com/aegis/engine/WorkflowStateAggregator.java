package com.aegis.engine;

import com.aegis.model.enums.TaskStatus;
import com.aegis.model.enums.WorkflowStatus;
import com.aegis.repository.TaskRepository;
import com.aegis.repository.WorkflowRepository;
import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * Engine component for aggregating task states and evaluating workflow completion.
 *
 * <p>State Aggregation Rules:
 * <ol>
 *   <li>If ANY task in the workflow is in {@link TaskStatus#DEAD_LETTERED} state,
 *       the workflow transitions to {@link WorkflowStatus#FAILED}.</li>
 *   <li>If ALL tasks in the workflow are in {@link TaskStatus#SUCCEEDED} state (and total tasks &gt; 0),
 *       the workflow transitions to {@link WorkflowStatus#COMPLETED}.</li>
 *   <li>Otherwise, the workflow remains in {@link WorkflowStatus#RUNNING} state.</li>
 * </ol>
 */
@Component
@RequiredArgsConstructor
public class WorkflowStateAggregator {

    private static final Logger log = LoggerFactory.getLogger(WorkflowStateAggregator.class);

    private final WorkflowRepository workflowRepository;
    private final TaskRepository taskRepository;

    /**
     * Evaluates task status counts in the database for a workflow and updates the workflow status
     * if it has reached a terminal completion state (COMPLETED or FAILED).
     *
     * @param workflowId the ID of the workflow to evaluate
     * @return the evaluated workflow status, or empty if workflow has no tasks or an error occurs
     */
    public Optional<WorkflowStatus> evaluateWorkflowCompletion(UUID workflowId) {
        if (workflowId == null) {
            return Optional.empty();
        }

        try {
            List<Map<String, Object>> countRows = taskRepository.countByStatusForWorkflow(workflowId);
            if (countRows == null || countRows.isEmpty()) {
                return Optional.empty();
            }

            Map<String, Integer> statusCounts = new HashMap<>();
            for (Map<String, Object> row : countRows) {
                String status = String.valueOf(row.get("status"));
                Number cnt = (Number) row.get("cnt");
                int count = cnt != null ? cnt.intValue() : 0;
                statusCounts.put(status.toUpperCase(), count);
            }

            WorkflowStatus targetStatus = aggregateStatus(statusCounts);

            if (targetStatus == WorkflowStatus.COMPLETED) {
                int updated = workflowRepository.setCompleted(workflowId);
                if (updated > 0) {
                    log.info("Workflow {} marked as COMPLETED (all tasks succeeded)", workflowId);
                }
            } else if (targetStatus == WorkflowStatus.FAILED) {
                int updated = workflowRepository.setFailed(workflowId);
                if (updated > 0) {
                    log.info("Workflow {} marked as FAILED due to dead-lettered tasks", workflowId);
                }
            }

            return Optional.of(targetStatus);
        } catch (Exception e) {
            log.error("Failed to evaluate workflow completion for {}", workflowId, e);
            return Optional.empty();
        }
    }

    /**
     * Determines the overall workflow status given status counts.
     *
     * @param statusCounts map of status name to count
     * @return the computed WorkflowStatus
     */
    public WorkflowStatus aggregateStatus(Map<String, Integer> statusCounts) {
        if (statusCounts == null || statusCounts.isEmpty()) {
            return WorkflowStatus.RUNNING;
        }

        int totalTasks = 0;
        int succeededTasks = 0;
        int deadLetteredTasks = 0;

        for (Map.Entry<String, Integer> entry : statusCounts.entrySet()) {
            int count = entry.getValue() != null ? entry.getValue() : 0;
            totalTasks += count;
            String status = entry.getKey();

            if (TaskStatus.DEAD_LETTERED.name().equalsIgnoreCase(status)) {
                deadLetteredTasks += count;
            } else if (TaskStatus.SUCCEEDED.name().equalsIgnoreCase(status)) {
                succeededTasks += count;
            }
        }

        if (deadLetteredTasks > 0) {
            return WorkflowStatus.FAILED;
        }
        if (totalTasks > 0 && succeededTasks == totalTasks) {
            return WorkflowStatus.COMPLETED;
        }
        return WorkflowStatus.RUNNING;
    }

    /**
     * Determines the overall workflow status in-memory given a collection of task statuses.
     *
     * @param taskStatuses the statuses of all tasks in the workflow
     * @return the computed WorkflowStatus
     */
    public WorkflowStatus aggregateTaskStatuses(Collection<TaskStatus> taskStatuses) {
        if (taskStatuses == null || taskStatuses.isEmpty()) {
            return WorkflowStatus.RUNNING;
        }

        int total = taskStatuses.size();
        int succeeded = 0;

        for (TaskStatus status : taskStatuses) {
            if (status == TaskStatus.DEAD_LETTERED) {
                return WorkflowStatus.FAILED;
            }
            if (status == TaskStatus.SUCCEEDED) {
                succeeded++;
            }
        }

        if (succeeded == total) {
            return WorkflowStatus.COMPLETED;
        }
        return WorkflowStatus.RUNNING;
    }
}
