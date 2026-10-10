package com.aegis.controller;

import com.aegis.config.RequestIdFilter;
import com.aegis.dto.dashboard.DashboardQueueResponse;
import com.aegis.dto.dashboard.DashboardStatsResponse;
import com.aegis.dto.dashboard.DashboardTimelineItem;
import com.aegis.dto.response.WorkerResponse;
import com.aegis.service.DashboardService;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.hamcrest.Matchers.hasSize;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(controllers = DashboardController.class)
@Import(RequestIdFilter.class)
class DashboardControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @MockBean
    private DashboardService dashboardService;

    @Test
    @DisplayName("GET /api/v1/dashboard/stats returns 200 with aggregate stats")
    void getStatsReturnsAggregatedStats() throws Exception {
        DashboardStatsResponse stats = new DashboardStatsResponse(
                Map.of("RUNNING", 2L, "COMPLETED", 5L),
                7L,
                Map.of("QUEUED", 4L, "SUCCEEDED", 12L),
                16L,
                4,
                3,
                5L,
                1L,
                12.5
        );
        when(dashboardService.getStats()).thenReturn(stats);

        mockMvc.perform(get("/api/v1/dashboard/stats").accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.total_workflows").value(7))
                .andExpect(jsonPath("$.total_tasks").value(16))
                .andExpect(jsonPath("$.queue_depth").value(4))
                .andExpect(jsonPath("$.active_workers").value(3))
                .andExpect(jsonPath("$.total_workers").value(5))
                .andExpect(jsonPath("$.dead_letter_total").value(1))
                .andExpect(jsonPath("$.oldest_queued_age_seconds").value(12.5))
                .andExpect(jsonPath("$.workflows.RUNNING").value(2))
                .andExpect(jsonPath("$.tasks.QUEUED").value(4));
    }

    @Test
    @DisplayName("GET /api/v1/dashboard/workers returns 200 with worker list")
    void getWorkersReturnsWorkerList() throws Exception {
        WorkerResponse worker = new WorkerResponse(
                UUID.randomUUID(),
                "worker-alpha",
                "ACTIVE",
                List.of("STANDARD"),
                5,
                2,
                Instant.now(),
                Instant.now()
        );
        when(dashboardService.getWorkers()).thenReturn(List.of(worker));

        mockMvc.perform(get("/api/v1/dashboard/workers").accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$", hasSize(1)))
                .andExpect(jsonPath("$[0].name").value("worker-alpha"))
                .andExpect(jsonPath("$[0].status").value("ACTIVE"))
                .andExpect(jsonPath("$[0].max_concurrency").value(5))
                .andExpect(jsonPath("$[0].current_tasks").value(2));
    }

    @Test
    @DisplayName("GET /api/v1/dashboard/queue returns 200 with queue breakdown")
    void getQueueReturnsQueueBreakdown() throws Exception {
        DashboardQueueResponse queue = new DashboardQueueResponse(
                8,
                5.2,
                Map.of(100, 5L, 50, 3L),
                Map.of("STANDARD", 6L, "IO_BOUND", 2L)
        );
        when(dashboardService.getQueue()).thenReturn(queue);

        mockMvc.perform(get("/api/v1/dashboard/queue").accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.total_depth").value(8))
                .andExpect(jsonPath("$.oldest_queued_age_seconds").value(5.2))
                .andExpect(jsonPath("$.by_priority.100").value(5))
                .andExpect(jsonPath("$.by_type.STANDARD").value(6));
    }

    @Test
    @DisplayName("GET /api/v1/dashboard/timeline returns 200 with recent execution attempts")
    void getTimelineReturnsRecentAttempts() throws Exception {
        DashboardTimelineItem item = new DashboardTimelineItem(
                UUID.randomUUID(),
                UUID.randomUUID(),
                "process-payment",
                UUID.randomUUID(),
                UUID.randomUUID(),
                "worker-beta",
                1,
                "SUCCEEDED",
                Instant.now().minusSeconds(10),
                Instant.now(),
                245L,
                null
        );
        when(dashboardService.getTimeline(anyInt())).thenReturn(List.of(item));

        mockMvc.perform(get("/api/v1/dashboard/timeline?limit=20").accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$", hasSize(1)))
                .andExpect(jsonPath("$[0].task_name").value("process-payment"))
                .andExpect(jsonPath("$[0].worker_name").value("worker-beta"))
                .andExpect(jsonPath("$[0].status").value("SUCCEEDED"))
                .andExpect(jsonPath("$[0].duration_ms").value(245));
    }
}
