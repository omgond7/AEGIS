package com.aegis.service;

import com.aegis.dto.request.RegisterWorkerRequest;
import com.aegis.dto.response.WorkerResponse;
import com.aegis.exception.NotFoundException;
import com.aegis.metrics.AegisMetrics;
import com.aegis.model.Worker;
import com.aegis.model.enums.WorkerStatus;
import com.aegis.repository.WorkerRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.UUID;

@Service
public class WorkerRegistryService {

    private static final Logger log = LoggerFactory.getLogger(WorkerRegistryService.class);

    private final WorkerRepository workerRepository;
    private final AegisMetrics aegisMetrics;

    public WorkerRegistryService(WorkerRepository workerRepository) {
        this(workerRepository, null);
    }

    @Autowired
    public WorkerRegistryService(WorkerRepository workerRepository, AegisMetrics aegisMetrics) {
        this.workerRepository = workerRepository;
        this.aegisMetrics = aegisMetrics;
    }

    @Transactional
    public WorkerResponse register(RegisterWorkerRequest request) {
        Worker worker = Worker.builder()
                .name(request.name())
                .status(WorkerStatus.ACTIVE)
                .capabilities(request.capabilities() != null ? request.capabilities() : Collections.emptyList())
                .maxConcurrency(request.maxConcurrency())
                .currentTasks(0)
                .registeredAt(Instant.now())
                .lastHeartbeatAt(Instant.now())
                .build();

        Worker saved = workerRepository.save(worker);
        if (aegisMetrics != null) {
            aegisMetrics.setActiveWorkers(workerRepository.countActive());
        }
        log.info("Registered worker {} ('{}') with concurrency {}", saved.getId(), saved.getName(), saved.getMaxConcurrency());
        return toWorkerResponse(saved);
    }

    @Transactional
    public WorkerResponse heartbeat(UUID id) {
        Worker worker = workerRepository.findById(id)
                .orElseThrow(() -> new NotFoundException("Worker not found: " + id));

        workerRepository.heartbeat(id);
        if (aegisMetrics != null) {
            aegisMetrics.recordHeartbeatRenewal();
            aegisMetrics.setActiveWorkers(workerRepository.countActive());
        }
        Worker refreshed = workerRepository.findById(id).orElse(worker);
        return toWorkerResponse(refreshed);
    }

    @Transactional
    public void deregister(UUID id) {
        if (!workerRepository.existsById(id)) {
            throw new NotFoundException("Worker not found: " + id);
        }
        workerRepository.deleteById(id);
        if (aegisMetrics != null) {
            aegisMetrics.setActiveWorkers(workerRepository.countActive());
        }
        log.info("Deregistered worker {}", id);
    }

    @Transactional(readOnly = true)
    public List<WorkerResponse> listWorkers() {
        return listWorkers(null);
    }

    @Transactional(readOnly = true)
    public List<WorkerResponse> listWorkers(String status) {
        List<Worker> workers = (status != null && !status.isBlank())
                ? workerRepository.findByStatus(status.trim().toUpperCase())
                : workerRepository.findAllOrdered();
        return workers.stream()
                .map(this::toWorkerResponse)
                .toList();
    }

    @Transactional(readOnly = true)
    public WorkerResponse getWorker(UUID id) {
        return workerRepository.findById(id)
                .map(this::toWorkerResponse)
                .orElseThrow(() -> new NotFoundException("Worker not found: " + id));
    }

    private WorkerResponse toWorkerResponse(Worker worker) {
        return new WorkerResponse(
                worker.getId(),
                worker.getName(),
                worker.getStatus() != null ? worker.getStatus().name() : null,
                worker.getCapabilities() != null ? worker.getCapabilities() : Collections.emptyList(),
                worker.getMaxConcurrency(),
                worker.getCurrentTasks(),
                worker.getRegisteredAt(),
                worker.getLastHeartbeatAt()
        );
    }
}
