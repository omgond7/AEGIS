package com.aegis.dto.response;

import java.util.Map;

public record QueueMetricsResponse(
        int totalDepth,
        Map<Integer, Long> depthByPriority,
        Map<String, Long> depthByType,
        double oldestQueuedAgeSeconds
) {}
