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
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.aegis.engine.RetryPolicy;
import com.aegis.model.DeadLetterEntry;
import com.aegis.model.DeadLetterReasons;
import com.aegis.repository.DeadLetterRepository;

import com.aegis.metrics.AegisMetrics;
import com.aegis.model.IdempotencyKey;
import com.aegis.ratelimit.RateLimiter;

import java.time.Duration;
import java.time.Instant;
import java.util.*;

@Service
@Slf4j
public class DispatcherService {

    private static final int DEFAULT_RATE_LIMIT_PER_SECOND = 10;

    private final SkipLockedTaskQueue queue;
    private final TaskRepository taskRepository;
    private final TaskAttemptRepository attemptRepository;
    private final DeadLetterRepository deadLetterRepository;
    private final IdempotencyService idempotencyService;
    private final ObjectMapper objectMapper;
    private final RateLimiter rateLimiter;
    private final AegisMetrics aegisMetrics;

    public DispatcherService(
            SkipLockedTaskQueue queue,
            TaskRepository taskRepository,
            TaskAttemptRepository attemptRepository,
            DeadLetterRepository deadLetterRepository,
            IdempotencyService idempotencyService,
            ObjectMapper objectMapper,
            RateLimiter rateLimiter) {
        this(queue, taskRepository, attemptRepository, deadLetterRepository, idempotencyService, objectMapper, rateLimiter, null);
    }

    @Autowired
    public DispatcherService(
            SkipLockedTaskQueue queue,
            TaskRepository taskRepository,
            TaskAttemptRepository attemptRepository,
            DeadLetterRepository deadLetterRepository,
            IdempotencyService idempotencyService,
            ObjectMapper objectMapper,
            RateLimiter rateLimiter,
            AegisMetrics aegisMetrics) {
        this.queue = queue;
        this.taskRepository = taskRepository;
        this.attemptRepository = attemptRepository;
        this.deadLetterRepository = deadLetterRepository;
        this.idempotencyService = idempotencyService;
        this.objectMapper = objectMapper;
        this.rateLimiter = rateLimiter;
        this.aegisMetrics = aegisMetrics;
    }

    /**
     * Claims a task for the specified worker matching any of the given task types.
     * If the task has an existing idempotency key with a cached result, completes it immediately.
     * If the task has a rate limit key and exceeds its rate limit, returns the task to QUEUED and returns empty.
     */
    @Transactional
    public Optional<Task> claimTask(UUID workerId, List<TaskType> types) {
        long start = System.currentTimeMillis();
        Optional<Task> claimed = queue.claim(workerId, types);
        if (claimed.isEmpty()) {
            return Optional.empty();
        }

        long elapsed = System.currentTimeMillis() - start;
        if (aegisMetrics != null) {
            aegisMetrics.recordClaimLatency(elapsed);
        }

        Task task = claimed.get();
        if (task.getIdempotencyKey() != null && !task.getIdempotencyKey().isBlank()) {
            Optional<IdempotencyKey> existing = idempotencyService.findValidKey(task.getIdempotencyKey());
            if (existing.isPresent()) {
                Map<String, Object> cachedResult = existing.get().getResponseData();
                String jsonResult;
                try {
                    jsonResult = objectMapper.writeValueAsString(cachedResult != null ? cachedResult : Collections.emptyMap());
                } catch (JsonProcessingException e) {
                    jsonResult = "{}";
                }

                taskRepository.completeTask(task.getId(), task.getLeaseId(), jsonResult);
                task.setStatus(TaskStatus.SUCCEEDED);
                task.setResult(cachedResult);
                task.setCompletedAt(Instant.now());

                if (aegisMetrics != null) {
                    aegisMetrics.recordTaskClaimed();
                    aegisMetrics.recordTaskCompleted();
                    aegisMetrics.setQueueDepth(queue.getQueueDepth());
                }

                log.info("Task {} claimed with existing idempotency key '{}'; completed immediately with cached result",
                        task.getId(), task.getIdempotencyKey());
                return Optional.of(task);
            }
        }

        // Apply rate limiting if task specifies a rate limit key
        if (task.getRateLimitKey() != null && !task.getRateLimitKey().isBlank()) {
            int maxPerSecond = (task.getRateLimitPerSecond() != null && task.getRateLimitPerSecond() > 0)
                    ? task.getRateLimitPerSecond()
                    : DEFAULT_RATE_LIMIT_PER_SECOND;

            if (!rateLimiter.allow(task.getRateLimitKey(), maxPerSecond)) {
                if (aegisMetrics != null) {
                    aegisMetrics.recordRateLimitRejection(task.getRateLimitKey());
                }
                log.info("Task {} throttled by rate limit key '{}' (limit: {}/sec); releasing claim to QUEUED",
                        task.getId(), task.getRateLimitKey(), maxPerSecond);
                taskRepository.releaseClaim(task.getId(), task.getLeaseId(), Instant.now().plusSeconds(1));
                return Optional.empty();
            }
        }

        if (aegisMetrics != null) {
            aegisMetrics.recordTaskClaimed();
            aegisMetrics.setQueueDepth(queue.getQueueDepth());
        }

        return Optional.of(task);
    }

    /**
     * Claims a task for the specified worker of any type.
     */
    @Transactional
    public Optional<Task> claimTask(UUID workerId) {
        return claimTask(workerId, Collections.emptyList());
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

        if (task.getStatus() == TaskStatus.SUCCEEDED && task.getIdempotencyKey() != null) {
            log.info("Task {} already succeeded via idempotency key '{}'; skipping start",
                    taskId, task.getIdempotencyKey());
            return;
        }

        if (task.getStatus() != TaskStatus.LEASED) {
            StateMachine.validateTransition(task.getStatus(), TaskStatus.RUNNING);
        }

        if (task.getIdempotencyKey() != null && !task.getIdempotencyKey().isBlank()) {
            Optional<IdempotencyKey> existing = idempotencyService.findValidKey(task.getIdempotencyKey());
            if (existing.isPresent()) {
                Map<String, Object> cachedResult = existing.get().getResponseData();
                String jsonResult;
                try {
                    jsonResult = objectMapper.writeValueAsString(cachedResult != null ? cachedResult : Collections.emptyMap());
                } catch (JsonProcessingException e) {
                    jsonResult = "{}";
                }

                int updated = taskRepository.completeTask(task.getId(), leaseId, jsonResult);
                if (updated == 0) {
                    throw new LeaseExpiredException("Task lease has expired or invalid lease ID: " + leaseId);
                }

                task.setStatus(TaskStatus.SUCCEEDED);
                task.setResult(cachedResult);
                task.setCompletedAt(Instant.now());

                log.info("Task {} start intercepted with existing idempotency key '{}'; completed immediately with cached result",
                        taskId, task.getIdempotencyKey());
                return;
            }
        }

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

        if (aegisMetrics != null) {
            aegisMetrics.recordTaskCompleted();
            aegisMetrics.setQueueDepth(queue.getQueueDepth());
        }

        attemptRepository.findLatestByTaskId(taskId).ifPresent(att -> {
            att.setStatus("SUCCEEDED");
            att.setCompletedAt(Instant.now());
            att.setResult(result != null ? result : Collections.emptyMap());
            attemptRepository.save(att);
            if (aegisMetrics != null && att.getStartedAt() != null) {
                aegisMetrics.recordExecutionDuration(Duration.between(att.getStartedAt(), Instant.now()));
            }
        });

        if (task.getIdempotencyKey() != null && !task.getIdempotencyKey().isBlank()) {
            idempotencyService.saveKey(task.getIdempotencyKey(), taskId, result != null ? result : Collections.emptyMap(), IdempotencyService.DEFAULT_TTL);
            log.info("Saved idempotency key '{}' with 24h TTL for completed task {}", task.getIdempotencyKey(), taskId);
        }

        log.info("Task {} successfully completed via dispatcher", taskId);
    }

    /**
     * Fails an active task. If retries remain, re-queues the task with exponential backoff delay.
     * If retries are exhausted, transitions the task to DEAD_LETTERED and writes a record to the DLQ.
     */
    @Transactional
    public void failTask(UUID taskId, UUID leaseId, String errorMsg) {
        Task task = taskRepository.findById(taskId)
                .orElseThrow(() -> new NotFoundException("Task not found: " + taskId));

        if (!task.getStatus().isActive()) {
            throw new IllegalStateException("Cannot fail task in non-active status: " + task.getStatus());
        }

        boolean shouldRetry = RetryPolicy.shouldRetry(task.getRetryCount(), task.getMaxRetries());

        int updated;
        if (shouldRetry) {
            int baseSeconds = task.getRetryBackoffBaseSeconds() > 0
                    ? task.getRetryBackoffBaseSeconds()
                    : RetryPolicy.DEFAULT_BASE_SECONDS;
            Duration backoff = RetryPolicy.calculateBackoff(task.getRetryCount(), baseSeconds);
            Instant queuedAt = Instant.now().plus(backoff);
            updated = taskRepository.retryTask(taskId, leaseId, queuedAt, errorMsg);
            if (updated > 0) {
                if (aegisMetrics != null) {
                    aegisMetrics.recordRetry();
                }
                log.info("Task {} failed (attempt {}/{}); re-queued with {} backoff at {}",
                        taskId, task.getRetryCount() + 1, task.getMaxRetries(), backoff, queuedAt);
            }
        } else {
            updated = taskRepository.deadLetterTask(taskId, leaseId, errorMsg);
            if (updated > 0) {
                if (aegisMetrics != null) {
                    aegisMetrics.recordDeadLetter();
                }
                int totalAttempts = task.getRetryCount() + 1;
                String reason = DeadLetterReasons.retryExhaustion(totalAttempts, task.getMaxRetries());
                DeadLetterEntry dlqEntry = DeadLetterEntry.builder()
                        .taskId(taskId)
                        .workflowId(task.getWorkflowId())
                        .taskName(task.getName())
                        .reason(reason)
                        .lastError(errorMsg)
                        .totalAttempts(totalAttempts)
                        .originalPayload(task.getPayload())
                        .deadLetteredAt(Instant.now())
                        .build();
                deadLetterRepository.save(dlqEntry);
                log.info("Task {} exceeded max retries ({}/{}); moved to DEAD_LETTERED and DLQ with reason: {}",
                        taskId, totalAttempts, task.getMaxRetries(), reason);
            }
        }

        if (updated == 0) {
            throw new LeaseExpiredException("Task lease has expired or invalid lease ID: " + leaseId);
        }

        if (aegisMetrics != null) {
            aegisMetrics.recordTaskFailed();
            aegisMetrics.setQueueDepth(queue.getQueueDepth());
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
