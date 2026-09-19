package com.aegis.service;

import com.aegis.dto.response.DeadLetterResponse;
import com.aegis.dto.response.TaskResponse;
import com.aegis.exception.NotFoundException;
import com.aegis.model.DeadLetterEntry;
import com.aegis.model.Task;
import com.aegis.model.enums.WorkflowStatus;
import com.aegis.repository.DeadLetterRepository;
import com.aegis.repository.TaskRepository;
import com.aegis.repository.WorkflowRepository;
import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class DeadLetterService {

    private static final Logger log = LoggerFactory.getLogger(DeadLetterService.class);

    private final DeadLetterRepository deadLetterRepository;
    private final TaskRepository taskRepository;
    private final WorkflowRepository workflowRepository;
    private final TaskService taskService;

    @Transactional(readOnly = true)
    public List<DeadLetterResponse> listDeadLetters(UUID workflowId, int limit, int offset) {
        int sanitizedLimit = Math.max(1, Math.min(limit, 100));
        int sanitizedOffset = Math.max(0, offset);

        return deadLetterRepository.findFiltered(workflowId, sanitizedLimit, sanitizedOffset).stream()
                .map(this::toResponse)
                .toList();
    }

    @Transactional(readOnly = true)
    public DeadLetterResponse getDeadLetter(UUID id) {
        DeadLetterEntry entry = deadLetterRepository.findById(id)
                .orElseThrow(() -> new NotFoundException("Dead letter entry not found: " + id));

        return toResponse(entry);
    }

    @Transactional
    public TaskResponse retryDeadLetter(UUID id) {
        DeadLetterEntry entry = deadLetterRepository.findById(id)
                .orElseThrow(() -> new NotFoundException("Dead letter entry not found: " + id));

        UUID taskId = entry.getTaskId();
        if (!taskRepository.existsById(taskId)) {
            throw new NotFoundException("Task not found for dead letter entry: " + taskId);
        }

        taskRepository.resetForRetry(taskId);
        deadLetterRepository.deleteById(id);

        // If parent workflow was in FAILED state, transition it back to RUNNING
        if (entry.getWorkflowId() != null) {
            workflowRepository.findById(entry.getWorkflowId()).ifPresent(wf -> {
                if (wf.getStatus() == WorkflowStatus.FAILED) {
                    workflowRepository.updateStatus(wf.getId(), "FAILED", WorkflowStatus.RUNNING.name());
                    log.info("Transitioned parent workflow {} back to RUNNING after DLQ task retry", wf.getId());
                }
            });
        }

        log.info("Retried dead-letter entry {} for task {}", id, taskId);
        return taskService.getTask(taskId);
    }

    @Transactional
    public DeadLetterEntry recordDeadLetter(Task task, String reason, String lastError, int totalAttempts) {
        DeadLetterEntry entry = DeadLetterEntry.builder()
                .taskId(task.getId())
                .workflowId(task.getWorkflowId())
                .taskName(task.getName())
                .reason(reason)
                .lastError(lastError)
                .totalAttempts(totalAttempts)
                .originalPayload(task.getPayload())
                .deadLetteredAt(Instant.now())
                .build();
        DeadLetterEntry saved = deadLetterRepository.save(entry);
        log.info("Recorded DLQ entry {} for task {} (workflow={}, reason='{}', attempts={})",
                saved.getId(), task.getId(), task.getWorkflowId(), reason, totalAttempts);
        return saved;
    }

    private DeadLetterResponse toResponse(DeadLetterEntry entry) {
        return new DeadLetterResponse(
                entry.getId(),
                entry.getTaskId(),
                entry.getWorkflowId(),
                entry.getTaskName(),
                entry.getReason(),
                entry.getLastError(),
                entry.getTotalAttempts(),
                entry.getOriginalPayload(),
                entry.getDeadLetteredAt()
        );
    }
}
