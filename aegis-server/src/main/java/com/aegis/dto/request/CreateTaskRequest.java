package com.aegis.dto.request;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

import java.util.List;
import java.util.Map;

public record CreateTaskRequest(
    @NotBlank @Size(max = 255) String name,
    @Size(max = 50) String type,
    Map<String, Object> payload,
    List<String> dependsOn,
    @Min(0) @Max(100) Integer maxRetries,
    @Min(1) @Max(86400) Integer timeoutSeconds,
    @Min(5) @Max(3600) Integer heartbeatTimeoutSeconds,
    @Size(max = 255) String rateLimitKey,
    @Min(1) Integer rateLimitPerSecond,
    @Size(max = 255) String idempotencyKey,
    @Min(0) @Max(100) Integer priority
) {
    public CreateTaskRequest(String name) {
        this(name, "STANDARD", null, null, null, null, null, null, null, null, 0);
    }

    public CreateTaskRequest(String name, List<String> dependsOn) {
        this(name, "STANDARD", null, dependsOn, null, null, null, null, null, null, 0);
    }

    public CreateTaskRequest(String name, String type, Integer priority, List<String> dependsOn) {
        this(name, type, null, dependsOn, null, null, null, null, null, null, priority);
    }
}

