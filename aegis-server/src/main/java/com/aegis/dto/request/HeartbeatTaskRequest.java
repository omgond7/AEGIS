package com.aegis.dto.request;

import jakarta.validation.constraints.NotNull;

import java.util.UUID;

public record HeartbeatTaskRequest(
    @NotNull UUID leaseId
) {}
