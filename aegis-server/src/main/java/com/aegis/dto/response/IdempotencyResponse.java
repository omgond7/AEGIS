package com.aegis.dto.response;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

public record IdempotencyResponse(
        String key,
        UUID taskId,
        Map<String, Object> result,
        Instant createdAt,
        Instant expiresAt
) {}
