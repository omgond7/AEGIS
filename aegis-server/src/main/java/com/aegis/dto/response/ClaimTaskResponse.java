package com.aegis.dto.response;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

public record ClaimTaskResponse(
    UUID id,
    UUID workflowId,
    String name,
    String type,
    String status,
    int priority,
    Map<String, Object> payload,
    int maxRetries,
    int retryCount,
    int timeoutSeconds,
    int heartbeatTimeoutSeconds,
    UUID workerId,
    UUID leaseId,
    Instant leaseExpiresAt,
    int leaseVersion,
    String rateLimitKey,
    String idempotencyKey,
    Instant createdAt,
    Instant updatedAt,
    Instant queuedAt,
    Map<String, Object> result
) {}
