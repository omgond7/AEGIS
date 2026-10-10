package com.aegis.dto.dashboard;

import java.util.Map;

/**
 * Aggregated statistics for the AEGIS web dashboard overview cards and charts.
 */
public record DashboardStatsResponse(
        Map<String, Long> workflows,
        long totalWorkflows,
        Map<String, Long> tasks,
        long totalTasks,
        int queueDepth,
        int activeWorkers,
        long totalWorkers,
        long deadLetterTotal,
        double oldestQueuedAgeSeconds
) {}
