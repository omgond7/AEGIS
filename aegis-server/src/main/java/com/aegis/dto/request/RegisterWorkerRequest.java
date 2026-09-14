package com.aegis.dto.request;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;

import java.util.List;

public record RegisterWorkerRequest(
    @NotBlank String name,
    List<String> capabilities,
    @Min(1) int maxConcurrency
) {}
