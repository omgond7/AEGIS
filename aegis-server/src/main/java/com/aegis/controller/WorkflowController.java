package com.aegis.controller;

import com.aegis.dto.request.CreateWorkflowRequest;
import com.aegis.dto.response.WorkflowDetailResponse;
import com.aegis.dto.response.WorkflowResponse;
import com.aegis.service.WorkflowService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/workflows")
@RequiredArgsConstructor
public class WorkflowController {

    private final WorkflowService workflowService;

    @PostMapping
    public ResponseEntity<WorkflowDetailResponse> createWorkflow(
            @Valid @RequestBody CreateWorkflowRequest request) {
        return ResponseEntity.status(HttpStatus.CREATED).body(workflowService.createWorkflow(request));
    }

    @GetMapping
    public ResponseEntity<List<WorkflowResponse>> listWorkflows(
            @RequestParam(required = false) String status,
            @RequestParam(defaultValue = "20") int limit,
            @RequestParam(defaultValue = "0") int offset) {
        return ResponseEntity.ok(workflowService.listWorkflows(status, limit, offset));
    }

    @GetMapping("/{id}")
    public ResponseEntity<WorkflowDetailResponse> getWorkflow(@PathVariable UUID id) {
        return ResponseEntity.ok(workflowService.getWorkflow(id));
    }

    @PostMapping("/{id}/start")
    public ResponseEntity<WorkflowResponse> startWorkflow(@PathVariable UUID id) {
        return ResponseEntity.ok(workflowService.startWorkflow(id));
    }

    @PostMapping("/{id}/cancel")
    public ResponseEntity<WorkflowResponse> cancelWorkflow(@PathVariable UUID id) {
        return ResponseEntity.ok(workflowService.cancelWorkflow(id));
    }
}
