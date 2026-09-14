package com.aegis.service;

import com.aegis.engine.StateMachine;
import com.aegis.exception.LeaseExpiredException;
import com.aegis.exception.NotFoundException;
import com.aegis.exception.ValidationException;
import com.aegis.model.Task;
import com.aegis.model.TaskAttempt;
import com.aegis.model.enums.TaskStatus;
import com.aegis.model.enums.TaskType;
import com.aegis.queue.SkipLockedTaskQueue;
import com.aegis.repository.TaskAttemptRepository;
import com.aegis.repository.TaskRepository;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.*;

@Service
@RequiredArgsConstructor
@Slf4j
public class DispatcherService {

    private final SkipLockedTaskQueue queue;
    private final TaskRepository taskRepository;
    private final TaskAttemptRepository attemptRepository;
    private final ObjectMapper objectMapper;

    /**
     * Claims a task for the specified worker matching any of the given task types.
     */
    public Optional<Task> claimTask(UUID workerId, List<TaskType> types) {
        return queue.claim(workerId, types);
    }

    /**
     * Claims a task for the specified worker of any type.
     */
    public Optional<Task> claimTask(UUID workerId) {
        return queue.claim(workerId);
    }

    /**
     * Returns current queue depth.
     */
    public int getQueueDepth() {
        return queue.getQueueDepth();
    }

    /**
     * Returns real-time queue metrics and distributions.
     */
    public com.aegis.dto.response.QueueMetricsResponse getQueueMetrics() {
        return queue.getMetrics();
    }

    /**
     * Transitions a leased task to RUNNING and records an attempt audit record.
     */
    @Transactional
    public void startTask(UUID taskId, UUID leaseId) {
        Task task = taskRepository.findById(taskId)
                .orElseThrow(() -> new NotFoundException("Task not found: " + taskId));

        StateMachine.validateTransition(task.getStatus(), TaskStatus.RUNNING);

        int updated = taskRepository.startTask(taskId, leaseId);
        if (updated == 0) {
            throw new LeaseExpiredException("Task lease has expired or invalid lease ID: " + leaseId);
        }

        int nextAttempt = attemptRepository.getMaxAttemptNumber(taskId) + 1;
        TaskAttempt attempt = TaskAttempt.builder()
                .taskId(taskId)
                .workerId(task.getWorkerId())
                .attemptNumber(nextAttempt)
                .status("RUNNING")
                .startedAt(Instant.now())
                .build();
        attemptRepository.save(attempt);

        log.info("Task {} started via dispatcher (attempt {})", taskId, nextAttempt);
    }

    /**
     * Transitions a running task to SUCCEEDED and completes the latest attempt record.
     */
    @Transactional
    public void completeTask(UUID taskId, UUID leaseId, Map<String, Object> result) {
        Task task = taskRepository.findById(taskId)
                .orElseThrow(() -> new NotFoundException("Task not found: " + taskId));

        StateMachine.validateTransition(task.getStatus(), TaskStatus.SUCCEEDED);

        String jsonResult;
        try {
            jsonResult = objectMapper.writeValueAsString(
                    result != null ? result : Collections.emptyMap());
        } catch (JsonProcessingException e) {
            throw new ValidationException("Failed to serialize result JSON", List.of(e.getMessage()));
        }

        int updated = taskRepository.completeTask(taskId, leaseId, jsonResult);
        if (updated == 0) {
            throw new LeaseExpiredException("Task lease has expired or invalid lease ID: " + leaseId);
        }

        attemptRepository.findLatestByTaskId(taskId).ifPresent(att -> {
            att.setStatus("SUCCEEDED");
            att.setCompletedAt(Instant.now());
            att.setResult(result != null ? result : Collections.emptyMap());
            attemptRepository.save(att);
        });

        log.info("Task {} successfully completed via dispatcher", taskId);
    }

    /**
     * Transitions a running task to FAILED and marks the latest attempt record as FAILED.
     */
    @Transactional
    public void failTask(UUID taskId, UUID leaseId, String errorMsg) {
        Task task = taskRepository.findById(taskId)
                .orElseThrow(() -> new NotFoundException("Task not found: " + taskId));

        StateMachine.validateTransition(task.getStatus(), TaskStatus.FAILED);

        int updated = taskRepository.failTask(taskId, leaseId, errorMsg);
        if (updated == 0) {
            throw new LeaseExpiredException("Task lease has expired or invalid lease ID: " + leaseId);
        }

        attemptRepository.findLatestByTaskId(taskId).ifPresent(att -> {
            att.setStatus("FAILED");
            att.setCompletedAt(Instant.now());
            att.setErrorMessage(errorMsg);
            attemptRepository.save(att);
        });

        log.info("Task {} failed via dispatcher: {}", taskId, errorMsg);
    }
}
