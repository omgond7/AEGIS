package com.aegis.dto.request;

import jakarta.validation.constraints.NotNull;

import java.util.Map;
import java.util.UUID;

public record CompleteTaskRequest(
    @NotNull UUID leaseId,
    Map<String, Object> result
) {}
