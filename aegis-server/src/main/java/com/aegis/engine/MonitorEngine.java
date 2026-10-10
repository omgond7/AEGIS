package com.aegis.engine;

import com.aegis.config.AegisProperties;
import com.aegis.model.Task;
import com.aegis.model.DeadLetterEntry;
import com.aegis.model.DeadLetterReasons;
import com.aegis.repository.DeadLetterRepository;
import com.aegis.repository.IdempotencyRepository;
import com.aegis.repository.TaskAttemptRepository;
import com.aegis.repository.TaskRepository;
import com.aegis.repository.WorkerRepository;
import com.aegis.metrics.AegisMetrics;
import com.aegis.model.enums.TaskStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

/**
 * Server-side monitor engine responsible for periodic lease recovery,
 * execution timeout enforcement, worker health monitoring, and idempotency key cleanup.
 */
@Component
public class MonitorEngine {

    private static final Logger log = LoggerFactory.getLogger(MonitorEngine.class);

    private final TaskRepository taskRepository;
    private final WorkerRepository workerRepository;
    private final TaskAttemptRepository taskAttemptRepository;
    private final DeadLetterRepository deadLetterRepository;
    private final IdempotencyRepository idempotencyRepository;
    private final AegisProperties properties;
    private final AegisMetrics aegisMetrics;

    public MonitorEngine(
            TaskRepository taskRepository,
            WorkerRepository workerRepository,
            TaskAttemptRepository taskAttemptRepository,
            DeadLetterRepository deadLetterRepository,
            IdempotencyRepository idempotencyRepository,
            AegisProperties properties) {
        this(taskRepository, workerRepository, taskAttemptRepository, deadLetterRepository, idempotencyRepository, properties, null);
    }

    @Autowired
    public MonitorEngine(
            TaskRepository taskRepository,
            WorkerRepository workerRepository,
            TaskAttemptRepository taskAttemptRepository,
            DeadLetterRepository deadLetterRepository,
            IdempotencyRepository idempotencyRepository,
            AegisProperties properties,
            AegisMetrics aegisMetrics) {
        this.taskRepository = taskRepository;
        this.workerRepository = workerRepository;
        this.taskAttemptRepository = taskAttemptRepository;
        this.deadLetterRepository = deadLetterRepository;
        this.idempotencyRepository = idempotencyRepository;
        this.properties = properties;
        this.aegisMetrics = aegisMetrics;
    }

    @Scheduled(fixedDelayString = "${aegis.monitor.interval:10000}")
    public void tick() {
        reclaimExpiredLeases();
        timeoutRunningTasks();
        processTimedOutTasks();
        markStaleWorkersOffline();
        cleanupExpiredIdempotencyKeys();
    }

    public List<Task> timeoutRunningTasks() {
        try {
            List<Task> timedOut = taskRepository.timeoutRunningTasks();
            for (Task t : timedOut) {
                log.info("Task execution timed out: task={} workflow={} worker={} timeoutSeconds={}",
                        t.getId(), t.getWorkflowId(), t.getWorkerId(), t.getTimeoutSeconds());

                if (t.getWorkerId() != null) {
                    try {
                        workerRepository.updateCurrentTasks(t.getWorkerId(), -1);
                    } catch (Exception ex) {
                        log.warn("Failed to decrement worker concurrency for timed-out task {}: {}", t.getId(), ex.getMessage());
                    }
                }

                try {
                    taskAttemptRepository.findLatestByTaskId(t.getId()).ifPresent(att -> {
                        att.setStatus("TIMED_OUT");
                        att.setCompletedAt(Instant.now());
                        att.setErrorMessage("Task execution timed out after " + t.getTimeoutSeconds() + " seconds");
                        taskAttemptRepository.save(att);
                    });
                } catch (Exception ex) {
                    log.warn("Failed to update task attempt record for timed-out task {}: {}", t.getId(), ex.getMessage());
                }
            }
            return timedOut;
        } catch (Exception e) {
            log.error("Failed to timeout running tasks", e);
            return List.of();
        }
    }

    public List<Task> processTimedOutTasks() {
        try {
            List<Task> timedOutTasks = taskRepository.findTimedOutTasks();
            for (Task t : timedOutTasks) {
                boolean shouldRetry = RetryPolicy.shouldRetry(t.getRetryCount(), t.getMaxRetries());
                String errorMsg = t.getErrorMessage() != null ? t.getErrorMessage() :
                        "Task execution timed out after " + t.getTimeoutSeconds() + " seconds";

                if (shouldRetry) {
                    int baseSeconds = t.getRetryBackoffBaseSeconds() > 0
                            ? t.getRetryBackoffBaseSeconds()
                            : RetryPolicy.DEFAULT_BASE_SECONDS;
                    Duration backoff = RetryPolicy.calculateBackoff(t.getRetryCount(), baseSeconds);
                    Instant queuedAt = Instant.now().plus(backoff);
                    int updated = taskRepository.retryTimedOutTask(t.getId(), queuedAt, errorMsg);
                    if (updated > 0) {
                        log.info("Timed-out task {} re-queued with {} backoff at {} (attempt {}/{})",
                                t.getId(), backoff, queuedAt, t.getRetryCount() + 1, t.getMaxRetries());
                    }
                } else {
                    int updated = taskRepository.deadLetterTimedOutTask(t.getId(), errorMsg);
                    if (updated > 0) {
                        if (aegisMetrics != null) {
                            aegisMetrics.recordDeadLetter();
                        }
                        int totalAttempts = t.getRetryCount() + 1;
                        String reason = DeadLetterReasons.timeoutExhaustion(totalAttempts, t.getMaxRetries());
                        DeadLetterEntry dlqEntry = DeadLetterEntry.builder()
                                .taskId(t.getId())
                                .workflowId(t.getWorkflowId())
                                .taskName(t.getName())
                                .reason(reason)
                                .lastError(errorMsg)
                                .totalAttempts(totalAttempts)
                                .originalPayload(t.getPayload())
                                .deadLetteredAt(Instant.now())
                                .build();
                        deadLetterRepository.save(dlqEntry);
                        log.info("Timed-out task {} exceeded max retries ({}/{}); moved to DEAD_LETTERED and DLQ with reason: {}",
                                t.getId(), totalAttempts, t.getMaxRetries(), reason);
                    }
                }
            }
            return timedOutTasks;
        } catch (Exception e) {
            log.error("Failed to process timed out tasks", e);
            return List.of();
        }
    }

    public List<Task> reclaimExpiredLeases() {
        try {
            List<Task> reclaimed = taskRepository.reclaimExpiredLeases();
            if (!reclaimed.isEmpty() && aegisMetrics != null) {
                aegisMetrics.recordLeaseExpiration(reclaimed.size());
                for (Task t : reclaimed) {
                    if (t.getStatus() == TaskStatus.DEAD_LETTERED) {
                        aegisMetrics.recordDeadLetter();
                    }
                }
            }
            for (Task t : reclaimed) {
                log.info("Reclaimed expired lease: task={} workflow={} worker={}",
                        t.getId(), t.getWorkflowId(), t.getWorkerId());
            }
            return reclaimed;
        } catch (Exception e) {
            log.error("Failed to reclaim expired leases", e);
            return List.of();
        }
    }

    public int markStaleWorkersOffline() {
        try {
            long thresholdMs = (properties != null && properties.monitor() != null && properties.monitor().workerOfflineThreshold() > 0)
                    ? properties.monitor().workerOfflineThreshold()
                    : 60000L;

            int count = workerRepository.markStaleOffline(thresholdMs);
            if (count > 0) {
                log.info("Marked {} stale workers offline", count);
            }
            if (aegisMetrics != null) {
                aegisMetrics.setActiveWorkers(workerRepository.countActive());
            }
            return count;
        } catch (Exception e) {
            log.error("Failed to mark stale workers offline", e);
            return 0;
        }
    }

    public int cleanupExpiredIdempotencyKeys() {
        try {
            int count = idempotencyRepository.deleteExpired();
            if (count > 0) {
                log.info("Cleaned up {} expired idempotency keys", count);
            }
            return count;
        } catch (Exception e) {
            log.error("Failed to clean up expired idempotency keys", e);
            return 0;
        }
    }
}
