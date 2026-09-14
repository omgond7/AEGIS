package com.aegis.dto.request;

import com.aegis.validation.WorkflowValid;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.Size;

import java.util.List;
import java.util.Map;

@WorkflowValid
public record CreateWorkflowRequest(
    @NotBlank @Size(max = 255) String name,
    @Size(max = 1000) String description,
    @Min(0) @Max(100) int priority,
    Map<String, Object> metadata,
    @NotEmpty @Valid List<CreateTaskRequest> tasks
) {}

