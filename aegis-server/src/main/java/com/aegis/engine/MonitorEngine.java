package com.aegis.engine;

import com.aegis.config.AegisProperties;
import com.aegis.model.Task;
import com.aegis.repository.TaskRepository;
import com.aegis.repository.WorkerRepository;
import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Server-side monitor engine responsible for periodic lease recovery
 * and worker health monitoring.
 */
@Component
@RequiredArgsConstructor
public class MonitorEngine {

    private static final Logger log = LoggerFactory.getLogger(MonitorEngine.class);

    private final TaskRepository taskRepository;
    private final WorkerRepository workerRepository;
    private final AegisProperties properties;

    @Scheduled(fixedDelayString = "${aegis.monitor.interval:10000}")
    public void tick() {
        reclaimExpiredLeases();
        markStaleWorkersOffline();
    }

    public List<Task> reclaimExpiredLeases() {
        try {
            List<Task> reclaimed = taskRepository.reclaimExpiredLeases();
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
            return count;
        } catch (Exception e) {
            log.error("Failed to mark stale workers offline", e);
            return 0;
        }
    }
}
