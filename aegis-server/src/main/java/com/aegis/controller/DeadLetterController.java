package com.aegis.controller;

import com.aegis.dto.response.DeadLetterResponse;
import com.aegis.dto.response.TaskResponse;
import com.aegis.service.DeadLetterService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping({"/api/v1/dead-letter", "/api/v1/dlq"})
@RequiredArgsConstructor
public class DeadLetterController {

    private final DeadLetterService deadLetterService;

    @GetMapping
    public ResponseEntity<List<DeadLetterResponse>> listDeadLetters(
            @RequestParam(required = false) UUID workflowId,
            @RequestParam(defaultValue = "20") int limit,
            @RequestParam(defaultValue = "0") int offset) {
        return ResponseEntity.ok(deadLetterService.listDeadLetters(workflowId, limit, offset));
    }

    @GetMapping("/{id}")
    public ResponseEntity<DeadLetterResponse> getDeadLetter(@PathVariable UUID id) {
        return ResponseEntity.ok(deadLetterService.getDeadLetter(id));
    }

    @PostMapping("/{id}/retry")
    public ResponseEntity<TaskResponse> retryDeadLetter(@PathVariable UUID id) {
        return ResponseEntity.ok(deadLetterService.retryDeadLetter(id));
    }
}
