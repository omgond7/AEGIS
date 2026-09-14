package com.aegis.dto.request;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

import java.util.UUID;

public record FailTaskRequest(
    @NotNull UUID leaseId,
    @NotBlank @Size(max = 4000) String errorMessage
) {}

