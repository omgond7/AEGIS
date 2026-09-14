package com.aegis.dto.response;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

public record TaskResponse(
    UUID id,
    UUID workflowId,
    String name,
    String type,
    String status,
    int priority,
    Map<String, Object> payload,
    Map<String, Object> result,
    String errorMessage,
    List<String> dependsOn,
    int retryCount,
    int maxRetries,
    Instant createdAt,
    Instant updatedAt,
    Instant startedAt,
    Instant completedAt
) {}
