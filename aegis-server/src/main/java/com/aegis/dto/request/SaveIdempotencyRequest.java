package com.aegis.dto.request;

import com.fasterxml.jackson.annotation.JsonAlias;
import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.NotNull;

import java.util.Map;
import java.util.UUID;

public record SaveIdempotencyRequest(
        @NotNull
        Map<String, Object> result,

        @JsonProperty("ttl_seconds")
        @JsonAlias("ttlSeconds")
        Long ttlSeconds,

        @JsonProperty("task_id")
        @JsonAlias("taskId")
        UUID taskId
) {}
