package com.aegis.dto.response;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record WorkerResponse(
    UUID id,
    String name,
    String status,
    List<String> capabilities,
    int maxConcurrency,
    int currentTasks,
    Instant registeredAt,
    Instant lastHeartbeatAt
) {}
