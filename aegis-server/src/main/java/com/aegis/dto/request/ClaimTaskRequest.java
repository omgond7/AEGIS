package com.aegis.dto.request;

import jakarta.validation.constraints.NotNull;

import java.util.List;
import java.util.UUID;

public record ClaimTaskRequest(
    @NotNull UUID workerId,
    List<String> taskTypes
) {}
