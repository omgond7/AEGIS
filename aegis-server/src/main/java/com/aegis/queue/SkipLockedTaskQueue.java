package com.aegis.queue;

import com.aegis.model.Task;
import com.aegis.model.enums.TaskType;
import com.aegis.repository.TaskRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class SkipLockedTaskQueue implements TaskQueue {

    private final TaskRepository taskRepository;

    @Override
    @Transactional
    public Optional<Task> claim(UUID workerId, List<TaskType> taskTypes) {
        if (workerId == null) {
            throw new IllegalArgumentException("workerId must not be null");
        }
        List<TaskType> types = (taskTypes != null) ? taskTypes : Collections.emptyList();
        Optional<Task> claimed = taskRepository.claimTask(workerId, types);
        claimed.ifPresent(task ->
                log.debug("Worker {} claimed task {} (lease: {}, priority: {})",
                        workerId, task.getId(), task.getLeaseId(), task.getPriority()));
        return claimed;
    }

    @Override
    @Transactional
    public Optional<Task> claim(UUID workerId) {
        return claim(workerId, Collections.emptyList());
    }

    @Override
    @Transactional(readOnly = true)
    public int getQueueDepth() {
        return taskRepository.getQueueDepth();
    }

    @Override
    @Transactional(readOnly = true)
    public com.aegis.dto.response.QueueMetricsResponse getMetrics() {
        int totalDepth = taskRepository.getQueueDepth();

        java.util.Map<Integer, Long> depthByPriority = new java.util.LinkedHashMap<>();
        for (java.util.Map<String, Object> row : taskRepository.getQueueDepthByPriority()) {
            Number priority = (Number) row.get("priority");
            Number cnt = (Number) row.get("cnt");
            if (priority != null && cnt != null) {
                depthByPriority.put(priority.intValue(), cnt.longValue());
            }
        }

        java.util.Map<String, Long> depthByType = new java.util.LinkedHashMap<>();
        for (java.util.Map<String, Object> row : taskRepository.getQueueDepthByType()) {
            Object type = row.get("type");
            Number cnt = (Number) row.get("cnt");
            if (type != null && cnt != null) {
                depthByType.put(type.toString(), cnt.longValue());
            }
        }

        double oldestQueuedAge = taskRepository.getOldestQueuedAge();

        return new com.aegis.dto.response.QueueMetricsResponse(
                totalDepth,
                depthByPriority,
                depthByType,
                oldestQueuedAge
        );
    }
}
