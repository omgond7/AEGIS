package com.aegis.service;

import com.aegis.dto.request.ClaimTaskRequest;
import com.aegis.dto.request.CompleteTaskRequest;
import com.aegis.dto.request.FailTaskRequest;
import com.aegis.dto.request.HeartbeatTaskRequest;
import com.aegis.dto.response.ClaimTaskResponse;
import com.aegis.dto.response.HeartbeatResponse;
import com.aegis.dto.response.TaskAttemptResponse;
import com.aegis.dto.response.TaskResponse;
import com.aegis.engine.StateMachine;
import com.aegis.exception.ConflictException;
import com.aegis.exception.LeaseExpiredException;
import com.aegis.exception.NotFoundException;
import com.aegis.exception.ValidationException;
import com.aegis.queue.TaskQueue;
import com.aegis.model.Task;
import com.aegis.model.TaskAttempt;
import com.aegis.model.enums.TaskStatus;
import com.aegis.model.enums.TaskType;
import com.aegis.repository.TaskAttemptRepository;
import com.aegis.repository.TaskRepository;
import com.aegis.repository.WorkerRepository;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.*;
import java.util.stream.Collectors;

@Service
@RequiredArgsConstructor
public class TaskService {

    private static final Logger log = LoggerFactory.getLogger(TaskService.class);

    private final TaskRepository taskRepository;
    private final TaskAttemptRepository taskAttemptRepository;
    private final WorkerRepository workerRepository;
    private final TaskQueue taskQueue;
    private final ObjectMapper objectMapper;
    private final JdbcTemplate jdbcTemplate;

    @Transactional(readOnly = true)
    public TaskResponse getTask(UUID id) {
        Task task = taskRepository.findById(id)
                .orElseThrow(() -> new NotFoundException("Task not found: " + id));

        List<UUID> depIds = taskRepository.getDependencies(id);
        List<String> depNames = Collections.emptyList();
        if (!depIds.isEmpty()) {
            String arrayLiteral = "{" + depIds.stream().map(UUID::toString).collect(Collectors.joining(",")) + "}";
            depNames = jdbcTemplate.queryForList(
                    "SELECT name FROM tasks WHERE id = ANY(?::uuid[])",
                    String.class,
                    arrayLiteral);
        }

        return toTaskResponse(task, depNames);
    }

    @Transactional(readOnly = true)
    public List<TaskAttemptResponse> getTaskAttempts(UUID taskId) {
        if (!taskRepository.existsById(taskId)) {
            throw new NotFoundException("Task not found: " + taskId);
        }

        return taskAttemptRepository.findByTaskIdOrderByAttemptNumber(taskId).stream()
                .map(this::toTaskAttemptResponse)
                .toList();
    }

    @Transactional
    public Optional<ClaimTaskResponse> claimTask(ClaimTaskRequest request) {
        if (!workerRepository.existsById(request.workerId())) {
            throw new NotFoundException("Worker not found: " + request.workerId());
        }

        List<TaskType> types = Collections.emptyList();
        if (request.taskTypes() != null && !request.taskTypes().isEmpty()) {
            try {
                types = request.taskTypes().stream()
                        .map(String::trim)
                        .map(String::toUpperCase)
                        .map(TaskType::valueOf)
                        .toList();
            } catch (IllegalArgumentException e) {
                throw new ValidationException("Invalid task type specified in claim request");
            }
        }

        Optional<Task> claimed = taskQueue.claim(request.workerId(), types);
        if (claimed.isEmpty()) {
            return Optional.empty();
        }

        Task task = claimed.get();
        workerRepository.updateCurrentTasks(request.workerId(), 1);
        log.info("Worker {} claimed task {} (lease: {})", request.workerId(), task.getId(), task.getLeaseId());

        return Optional.of(toClaimTaskResponse(task));
    }

    @Transactional
    public TaskResponse startTask(UUID taskId, UUID leaseId) {
        Task task = taskRepository.findById(taskId)
                .orElseThrow(() -> new NotFoundException("Task not found: " + taskId));

        StateMachine.validateTransition(task.getStatus(), TaskStatus.RUNNING);

        int updated = taskRepository.startTask(taskId, leaseId);
        if (updated == 0) {
            throw new LeaseExpiredException("Task lease has expired or invalid lease ID: " + leaseId);
        }

        int nextAttempt = taskAttemptRepository.getMaxAttemptNumber(taskId) + 1;
        TaskAttempt attempt = TaskAttempt.builder()
                .taskId(taskId)
                .workerId(task.getWorkerId())
                .attemptNumber(nextAttempt)
                .status("RUNNING")
                .startedAt(Instant.now())
                .build();
        taskAttemptRepository.save(attempt);

        log.info("Task {} started with attempt {}", taskId, nextAttempt);
        return getTask(taskId);
    }

    @Transactional
    public TaskResponse completeTask(UUID taskId, CompleteTaskRequest request) {
        Task task = taskRepository.findById(taskId)
                .orElseThrow(() -> new NotFoundException("Task not found: " + taskId));

        StateMachine.validateTransition(task.getStatus(), TaskStatus.SUCCEEDED);

        String jsonResult;
        try {
            jsonResult = objectMapper.writeValueAsString(
                    request.result() != null ? request.result() : Collections.emptyMap());
        } catch (JsonProcessingException e) {
            throw new ValidationException("Failed to serialize result JSON", List.of(e.getMessage()));
        }

        int updated = taskRepository.completeTask(taskId, request.leaseId(), jsonResult);
        if (updated == 0) {
            throw new LeaseExpiredException("Task lease has expired or invalid lease ID: " + request.leaseId());
        }

        if (task.getWorkerId() != null) {
            workerRepository.updateCurrentTasks(task.getWorkerId(), -1);
        }

        taskAttemptRepository.findLatestByTaskId(taskId).ifPresent(att -> {
            att.setStatus("SUCCEEDED");
            att.setCompletedAt(Instant.now());
            att.setResult(request.result() != null ? request.result() : Collections.emptyMap());
            taskAttemptRepository.save(att);
        });

        log.info("Task {} successfully completed", taskId);
        return getTask(taskId);
    }

    @Transactional
    public TaskResponse failTask(UUID taskId, FailTaskRequest request) {
        Task task = taskRepository.findById(taskId)
                .orElseThrow(() -> new NotFoundException("Task not found: " + taskId));

        StateMachine.validateTransition(task.getStatus(), TaskStatus.FAILED);

        int updated = taskRepository.failTask(taskId, request.leaseId(), request.errorMessage());
        if (updated == 0) {
            throw new LeaseExpiredException("Task lease has expired or invalid lease ID: " + request.leaseId());
        }

        if (task.getWorkerId() != null) {
            workerRepository.updateCurrentTasks(task.getWorkerId(), -1);
        }

        taskAttemptRepository.findLatestByTaskId(taskId).ifPresent(att -> {
            att.setStatus("FAILED");
            att.setCompletedAt(Instant.now());
            att.setErrorMessage(request.errorMessage());
            taskAttemptRepository.save(att);
        });

        log.info("Task {} failed: {}", taskId, request.errorMessage());
        return getTask(taskId);
    }

    @Transactional
    public HeartbeatResponse heartbeatTask(UUID taskId, HeartbeatTaskRequest request) {
        Task task = taskRepository.findById(taskId)
                .orElseThrow(() -> new NotFoundException("Task not found: " + taskId));

        if (task.getStatus() == TaskStatus.CANCELLED) {
            return new HeartbeatResponse(true);
        }

        int timeout = task.getHeartbeatTimeoutSeconds() > 0 ? task.getHeartbeatTimeoutSeconds() : 30;
        Instant newExpiry = Instant.now().plusSeconds(timeout);

        int updated = taskRepository.extendLease(taskId, request.leaseId(), newExpiry);
        if (updated == 0) {
            throw new LeaseExpiredException("Task lease has expired or invalid lease ID: " + request.leaseId());
        }

        return new HeartbeatResponse(false);
    }

    @Transactional
    public TaskResponse approveTask(UUID taskId) {
        Task task = taskRepository.findById(taskId)
                .orElseThrow(() -> new NotFoundException("Task not found: " + taskId));

        if (task.getStatus() != null && task.getStatus().isTerminal()) {
            throw new ConflictException("TASK_ALREADY_TERMINAL",
                    "Cannot approve task in terminal status: " + task.getStatus());
        }

        taskRepository.updateStatus(taskId, "SUCCEEDED");
        if (task.getWorkerId() != null) {
            workerRepository.updateCurrentTasks(task.getWorkerId(), -1);
        }

        log.info("Task {} approved externally", taskId);
        return getTask(taskId);
    }

    @Transactional
    public TaskResponse rejectTask(UUID taskId) {
        Task task = taskRepository.findById(taskId)
                .orElseThrow(() -> new NotFoundException("Task not found: " + taskId));

        if (task.getStatus() != null && task.getStatus().isTerminal()) {
            throw new ConflictException("TASK_ALREADY_TERMINAL",
                    "Cannot reject task in terminal status: " + task.getStatus());
        }

        taskRepository.updateStatus(taskId, "FAILED");
        if (task.getWorkerId() != null) {
            workerRepository.updateCurrentTasks(task.getWorkerId(), -1);
        }

        log.info("Task {} rejected externally", taskId);
        return getTask(taskId);
    }

    private TaskResponse toTaskResponse(Task task, List<String> dependsOn) {
        return new TaskResponse(
                task.getId(),
                task.getWorkflowId(),
                task.getName(),
                task.getType() != null ? task.getType().name() : null,
                task.getStatus() != null ? task.getStatus().name() : null,
                task.getPriority(),
                task.getPayload(),
                task.getResult(),
                task.getErrorMessage(),
                dependsOn != null ? dependsOn : Collections.emptyList(),
                task.getRetryCount(),
                task.getMaxRetries(),
                task.getCreatedAt(),
                task.getUpdatedAt(),
                task.getStartedAt(),
                task.getCompletedAt()
        );
    }

    private ClaimTaskResponse toClaimTaskResponse(Task task) {
        return new ClaimTaskResponse(
                task.getId(),
                task.getWorkflowId(),
                task.getName(),
                task.getType() != null ? task.getType().name() : null,
                task.getStatus() != null ? task.getStatus().name() : null,
                task.getPriority(),
                task.getPayload(),
                task.getMaxRetries(),
                task.getRetryCount(),
                task.getTimeoutSeconds(),
                task.getHeartbeatTimeoutSeconds(),
                task.getWorkerId(),
                task.getLeaseId(),
                task.getLeaseExpiresAt(),
                task.getLeaseVersion(),
                task.getRateLimitKey(),
                task.getIdempotencyKey(),
                task.getCreatedAt(),
                task.getUpdatedAt(),
                task.getQueuedAt()
        );
    }

    private TaskAttemptResponse toTaskAttemptResponse(TaskAttempt attempt) {
        return new TaskAttemptResponse(
                attempt.getId(),
                attempt.getTaskId(),
                attempt.getWorkerId(),
                attempt.getAttemptNumber(),
                attempt.getStatus(),
                attempt.getStartedAt(),
                attempt.getCompletedAt(),
                attempt.getResult(),
                attempt.getErrorMessage()
        );
    }
}
