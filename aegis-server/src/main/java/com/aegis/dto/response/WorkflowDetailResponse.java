package com.aegis.dto.response;

import java.util.List;
import java.util.Map;

public record WorkflowDetailResponse(
    WorkflowResponse workflow,
    List<TaskResponse> tasks,
    Map<String, Integer> taskStatusCounts
) {}
