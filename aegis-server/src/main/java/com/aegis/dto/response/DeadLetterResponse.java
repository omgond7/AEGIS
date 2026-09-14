package com.aegis.dto.response;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

public record DeadLetterResponse(
    UUID id,
    UUID taskId,
    UUID workflowId,
    String taskName,
    String reason,
    String lastError,
    int totalAttempts,
    Map<String, Object> originalPayload,
    Instant deadLetteredAt
) {}
