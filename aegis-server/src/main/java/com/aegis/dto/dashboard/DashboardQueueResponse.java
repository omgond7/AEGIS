package com.aegis.dto.dashboard;

import java.util.Map;

/**
 * Queue depth breakdown by priority and task type for the AEGIS web dashboard.
 */
public record DashboardQueueResponse(
        int totalDepth,
        double oldestQueuedAgeSeconds,
        Map<Integer, Long> byPriority,
        Map<String, Long> byType
) {}
