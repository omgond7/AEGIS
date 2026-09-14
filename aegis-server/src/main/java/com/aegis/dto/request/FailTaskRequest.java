package com.aegis.dto.request;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

import java.util.UUID;

public record FailTaskRequest(
    @NotNull UUID leaseId,
    @NotBlank String errorMessage
) {}
