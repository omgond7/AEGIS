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
}
