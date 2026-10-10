package com.aegis.dto.dashboard;

import java.time.Instant;
import java.util.UUID;

/**
 * Single task execution attempt representation for the dashboard activity timeline.
 */
public record DashboardTimelineItem(
        UUID id,
        UUID taskId,
        String taskName,
        UUID workflowId,
        UUID workerId,
        String workerName,
        int attemptNumber,
        String status,
        Instant startedAt,
        Instant completedAt,
        Long durationMs,
        String errorMessage
) {}
