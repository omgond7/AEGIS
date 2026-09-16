package com.aegis.engine;

import com.aegis.model.Task;
import com.aegis.model.Workflow;
import com.aegis.repository.TaskRepository;
import com.aegis.repository.WorkflowRepository;
import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Server-side scheduler engine that periodically evaluates task readiness
 * across running workflows and transitions eligible tasks from PENDING to QUEUED.
 * Also evaluates workflows for terminal completion.
 */
@Component
@RequiredArgsConstructor
public class SchedulerEngine {

    private static final Logger log = LoggerFactory.getLogger(SchedulerEngine.class);

    private final WorkflowRepository workflowRepository;
    private final TaskRepository taskRepository;
    private final DependencyResolver dependencyResolver;

    @Scheduled(fixedDelayString = "${aegis.scheduler.interval:5000}")
    public void tick() {
        try {
            List<Workflow> running = workflowRepository.findByStatus("RUNNING");
            for (Workflow w : running) {
                try {
                    scheduleReadyTasks(w.getId());
                    evaluateWorkflowCompletion(w.getId());
                } catch (Exception e) {
                    log.error("Error scheduling workflow {}", w.getId(), e);
                }
            }
        } catch (Exception e) {
            log.error("Scheduler tick failed", e);
        }
    }

    /**
     * Evaluates dependencies for pending tasks in the specified workflow
     * and transitions ready tasks from PENDING to QUEUED.
     *
     * @param workflowId the ID of the workflow
     * @return the list of tasks that were enqueued
     */
    public List<Task> scheduleReadyTasks(UUID workflowId) {
        if (workflowId == null) {
            return Collections.emptyList();
        }
        try {
            List<Task> readyTasks = dependencyResolver.findReadyTasks(workflowId);
            if (!readyTasks.isEmpty()) {
                List<UUID> taskIds = readyTasks.stream().map(Task::getId).toList();
                int enqueued = taskRepository.enqueueTasks(taskIds);
                log.info("Scheduler enqueued {} ready tasks for workflow {}", enqueued, workflowId);
                return readyTasks;
            }
            return Collections.emptyList();
        } catch (Exception e) {
            log.error("Failed to schedule ready tasks for workflow {}", workflowId, e);
            return Collections.emptyList();
        }
    }

    /**
     * Evaluates task status counts for a running workflow and transitions the workflow
     * to COMPLETED (if all tasks SUCCEEDED) or FAILED (if any task DEAD_LETTERED).
     *
     * @param workflowId the ID of the workflow
     * @return true if workflow reached a terminal state, false if it remains running
     */
    public boolean evaluateWorkflowCompletion(UUID workflowId) {
        if (workflowId == null) {
            return false;
        }
        try {
            List<Map<String, Object>> countRows = taskRepository.countByStatusForWorkflow(workflowId);
            if (countRows.isEmpty()) {
                return false;
            }

            int totalTasks = 0;
            int succeededTasks = 0;
            int deadLetteredTasks = 0;

            for (Map<String, Object> row : countRows) {
                String status = String.valueOf(row.get("status"));
                Number cnt = (Number) row.get("cnt");
                int count = cnt != null ? cnt.intValue() : 0;
                totalTasks += count;

                if ("SUCCEEDED".equalsIgnoreCase(status)) {
                    succeededTasks += count;
                } else if ("DEAD_LETTERED".equalsIgnoreCase(status)) {
                    deadLetteredTasks += count;
                }
            }

            if (deadLetteredTasks > 0) {
                int updated = workflowRepository.setFailed(workflowId);
                if (updated > 0) {
                    log.info("Workflow {} marked as FAILED due to dead-lettered tasks", workflowId);
                    return true;
                }
            } else if (totalTasks > 0 && succeededTasks == totalTasks) {
                int updated = workflowRepository.setCompleted(workflowId);
                if (updated > 0) {
                    log.info("Workflow {} marked as COMPLETED (all {} tasks succeeded)", workflowId, totalTasks);
                    return true;
                }
            }

            return false;
        } catch (Exception e) {
            log.error("Failed to evaluate completion for workflow {}", workflowId, e);
            return false;
        }
    }
}
