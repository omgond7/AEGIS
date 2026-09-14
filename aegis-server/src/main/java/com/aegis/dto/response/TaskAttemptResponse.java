package com.aegis.dto.response;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

public record TaskAttemptResponse(
    UUID id,
    UUID taskId,
    UUID workerId,
    int attemptNumber,
    String status,
    Instant startedAt,
    Instant completedAt,
    Map<String, Object> result,
    String errorMessage
) {}
