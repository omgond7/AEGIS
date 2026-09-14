package com.aegis.dto.request;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

import java.util.List;

public record RegisterWorkerRequest(
    @NotBlank @Size(max = 255) String name,
    List<String> capabilities,
    @Min(1) @Max(1000) int maxConcurrency
) {}

