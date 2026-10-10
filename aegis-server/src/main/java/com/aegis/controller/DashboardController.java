package com.aegis.controller;

import com.aegis.dto.dashboard.DashboardQueueResponse;
import com.aegis.dto.dashboard.DashboardStatsResponse;
import com.aegis.dto.dashboard.DashboardTimelineItem;
import com.aegis.dto.response.WorkerResponse;
import com.aegis.service.DashboardService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

/**
 * REST controller serving aggregated operational data for the web dashboard.
 * Endpoints:
 * - GET /api/v1/dashboard/stats    - Workflow counts, task counts, queue depth, active workers
 * - GET /api/v1/dashboard/workers  - Worker list with health status
 * - GET /api/v1/dashboard/queue    - Depth by priority, by type
 * - GET /api/v1/dashboard/timeline - Last 50 task attempts
 */
@Slf4j
@RestController
@RequestMapping("/api/v1/dashboard")
@RequiredArgsConstructor
public class DashboardController {

    private final DashboardService dashboardService;

    @GetMapping("/stats")
    public ResponseEntity<DashboardStatsResponse> getStats() {
        log.info("Fetching operational statistics for dashboard");
        return ResponseEntity.ok(dashboardService.getStats());
    }

    @GetMapping("/workers")
    public ResponseEntity<List<WorkerResponse>> getWorkers() {
        return ResponseEntity.ok(dashboardService.getWorkers());
    }

    @GetMapping("/queue")
    public ResponseEntity<DashboardQueueResponse> getQueue() {
        return ResponseEntity.ok(dashboardService.getQueue());
    }

    @GetMapping("/timeline")
    public ResponseEntity<List<DashboardTimelineItem>> getTimeline(
            @RequestParam(defaultValue = "50") int limit) {
        return ResponseEntity.ok(dashboardService.getTimeline(Math.min(Math.max(1, limit), 100)));
    }
}
