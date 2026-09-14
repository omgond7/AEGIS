package com.aegis.service;

import com.aegis.config.AegisProperties;
import com.aegis.model.Task;
import com.aegis.repository.TaskRepository;
import com.aegis.repository.WorkerRepository;
import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

@Service
@RequiredArgsConstructor
public class SweeperService {

    private static final Logger log = LoggerFactory.getLogger(SweeperService.class);

    private final TaskRepository taskRepository;
    private final WorkerRepository workerRepository;
    private final AegisProperties properties;

    @Scheduled(fixedDelayString = "${aegis.scheduler.interval:10000}")
    @Transactional
    public void sweepExpiredLeases() {
        try {
            List<Task> reclaimed = taskRepository.reclaimExpiredLeases();
            if (!reclaimed.isEmpty()) {
                log.info("Reclaimed {} expired task leases", reclaimed.size());
            }
        } catch (Exception e) {
            log.error("Failed to sweep expired leases", e);
        }
    }

    @Scheduled(fixedDelayString = "${aegis.monitor.interval:30000}")
    @Transactional
    public void sweepStaleWorkers() {
        try {
            long thresholdMs = properties.monitor() != null && properties.monitor().workerOfflineThreshold() > 0 
                ? properties.monitor().workerOfflineThreshold() : 60000L;
                
            int updated = workerRepository.markStaleOffline(thresholdMs);
            if (updated > 0) {
                log.warn("Marked {} stale workers as OFFLINE", updated);
            }
        } catch (Exception e) {
            log.error("Failed to sweep stale workers", e);
        }
    }
}
