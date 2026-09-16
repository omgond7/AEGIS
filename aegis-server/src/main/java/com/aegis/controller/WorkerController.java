package com.aegis.controller;

import com.aegis.dto.request.RegisterWorkerRequest;
import com.aegis.dto.response.WorkerResponse;
import com.aegis.service.WorkerRegistryService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/workers")
@RequiredArgsConstructor
public class WorkerController {

    private final WorkerRegistryService workerRegistryService;

    @PostMapping("/register")
    public ResponseEntity<WorkerResponse> register(@Valid @RequestBody RegisterWorkerRequest request) {
        return ResponseEntity.status(HttpStatus.CREATED).body(workerRegistryService.register(request));
    }

    @PostMapping("/{id}/heartbeat")
    public ResponseEntity<WorkerResponse> heartbeat(@PathVariable UUID id) {
        return ResponseEntity.ok(workerRegistryService.heartbeat(id));
    }

    @DeleteMapping("/{id}")
    public ResponseEntity<Void> deregister(@PathVariable UUID id) {
        workerRegistryService.deregister(id);
        return ResponseEntity.noContent().build();
    }

    @GetMapping
    public ResponseEntity<List<WorkerResponse>> listWorkers(@RequestParam(required = false) String status) {
        return ResponseEntity.ok(workerRegistryService.listWorkers(status));
    }

    @GetMapping("/{id}")
    public ResponseEntity<WorkerResponse> getWorker(@PathVariable UUID id) {
        return ResponseEntity.ok(workerRegistryService.getWorker(id));
    }
}
