package com.aegis.controller;

import com.aegis.dto.request.SaveIdempotencyRequest;
import com.aegis.dto.response.IdempotencyResponse;
import com.aegis.model.IdempotencyKey;
import com.aegis.service.IdempotencyService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.Duration;

@RestController
@RequestMapping("/api/v1/idempotency")
@RequiredArgsConstructor
public class IdempotencyController {

    private final IdempotencyService idempotencyService;

    @GetMapping("/{key}")
    public ResponseEntity<IdempotencyResponse> getIdempotencyKey(@PathVariable String key) {
        return ResponseEntity.ok(idempotencyService.getKey(key));
    }

    @PutMapping("/{key}")
    public ResponseEntity<IdempotencyResponse> saveIdempotencyKey(
            @PathVariable String key,
            @Valid @RequestBody SaveIdempotencyRequest request) {
        Duration ttl = request.ttlSeconds() != null && request.ttlSeconds() > 0
                ? Duration.ofSeconds(request.ttlSeconds())
                : IdempotencyService.DEFAULT_TTL;

        IdempotencyKey saved = idempotencyService.saveKey(key, request.taskId(), request.result(), ttl);
        return ResponseEntity.ok(idempotencyService.toResponse(saved));
    }
}
