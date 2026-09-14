package com.aegis.dto.response;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

public record WorkflowResponse(
    UUID id,
    String name,
    String description,
    String status,
    int priority,
    Map<String, Object> metadata,
    Instant createdAt,
    Instant updatedAt,
    Instant startedAt,
    Instant completedAt,
    int totalTasks
) {}
