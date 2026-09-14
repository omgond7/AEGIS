package com.aegis.controller;

import com.aegis.dto.request.*;
import com.aegis.dto.response.ClaimTaskResponse;
import com.aegis.dto.response.HeartbeatResponse;
import com.aegis.dto.response.QueueMetricsResponse;
import com.aegis.dto.response.TaskAttemptResponse;
import com.aegis.dto.response.TaskResponse;
import com.aegis.service.TaskService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/tasks")
@RequiredArgsConstructor
public class TaskController {

    private final TaskService taskService;

    @GetMapping("/queue/metrics")
    public ResponseEntity<QueueMetricsResponse> getQueueMetrics() {
        return ResponseEntity.ok(taskService.getQueueMetrics());
    }

    @GetMapping("/{id}")
    public ResponseEntity<TaskResponse> getTask(@PathVariable UUID id) {
        return ResponseEntity.ok(taskService.getTask(id));
    }

    @GetMapping("/{id}/attempts")
    public ResponseEntity<List<TaskAttemptResponse>> getTaskAttempts(@PathVariable UUID id) {
        return ResponseEntity.ok(taskService.getTaskAttempts(id));
    }

    @PostMapping("/claim")
    public ResponseEntity<ClaimTaskResponse> claimTask(@Valid @RequestBody ClaimTaskRequest request) {
        return taskService.claimTask(request)
                .map(ResponseEntity::ok)
                .orElseGet(() -> ResponseEntity.noContent().build());
    }

    @PostMapping("/{id}/start")
    public ResponseEntity<TaskResponse> startTask(
            @PathVariable UUID id,
            @Valid @RequestBody StartTaskRequest request) {
        return ResponseEntity.ok(taskService.startTask(id, request.leaseId()));
    }

    @PostMapping("/{id}/complete")
    public ResponseEntity<TaskResponse> completeTask(
            @PathVariable UUID id,
            @Valid @RequestBody CompleteTaskRequest request) {
        return ResponseEntity.ok(taskService.completeTask(id, request));
    }

    @PostMapping("/{id}/fail")
    public ResponseEntity<TaskResponse> failTask(
            @PathVariable UUID id,
            @Valid @RequestBody FailTaskRequest request) {
        return ResponseEntity.ok(taskService.failTask(id, request));
    }

    @PostMapping("/{id}/heartbeat")
    public ResponseEntity<HeartbeatResponse> heartbeatTask(
            @PathVariable UUID id,
            @Valid @RequestBody HeartbeatTaskRequest request) {
        return ResponseEntity.ok(taskService.heartbeatTask(id, request));
    }

    @PostMapping("/{id}/approve")
    public ResponseEntity<TaskResponse> approveTask(@PathVariable UUID id) {
        return ResponseEntity.ok(taskService.approveTask(id));
    }

    @PostMapping("/{id}/reject")
    public ResponseEntity<TaskResponse> rejectTask(@PathVariable UUID id) {
        return ResponseEntity.ok(taskService.rejectTask(id));
    }
}
