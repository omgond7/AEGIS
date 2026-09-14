package com.aegis.dto.request;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

import java.util.List;
import java.util.Map;

public record CreateTaskRequest(
    @NotBlank @Size(max = 255) String name,
    String type,
    Map<String, Object> payload,
    List<String> dependsOn,
    @Min(0) Integer maxRetries,
    @Min(1) Integer timeoutSeconds,
    @Min(5) Integer heartbeatTimeoutSeconds,
    String rateLimitKey,
    Integer rateLimitPerSecond,
    String idempotencyKey,
    Integer priority
) {}
