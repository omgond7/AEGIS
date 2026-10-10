package com.aegis.service;

import com.aegis.dto.dashboard.DashboardQueueResponse;
import com.aegis.dto.dashboard.DashboardStatsResponse;
import com.aegis.dto.dashboard.DashboardTimelineItem;
import com.aegis.dto.response.WorkerResponse;
import com.aegis.repository.DeadLetterRepository;
import com.aegis.repository.TaskRepository;
import com.aegis.repository.WorkerRepository;
import com.aegis.repository.WorkflowRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;

import java.sql.ResultSet;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class DashboardServiceTest {

    @Mock
    private WorkflowRepository workflowRepository;

    @Mock
    private TaskRepository taskRepository;

    @Mock
    private WorkerRepository workerRepository;

    @Mock
    private DeadLetterRepository deadLetterRepository;

    @Mock
    private WorkerRegistryService workerRegistryService;

    @Mock
    private JdbcTemplate jdbcTemplate;

    private DashboardService dashboardService;

    @BeforeEach
    void setUp() {
        dashboardService = new DashboardService(
                workflowRepository,
                taskRepository,
                workerRepository,
                deadLetterRepository,
                workerRegistryService,
                jdbcTemplate
        );
    }

    @Test
    @DisplayName("getStats aggregates counts and metrics correctly")
    void getStatsAggregatesCorrectly() {
        when(workflowRepository.countByStatus()).thenReturn(List.of(
                Map.of("status", "RUNNING", "cnt", 3L),
                Map.of("status", "COMPLETED", "cnt", 10L)
        ));
        when(workflowRepository.count()).thenReturn(13L);

        when(taskRepository.countAllByStatus()).thenReturn(List.of(
                Map.of("status", "QUEUED", "cnt", 4L),
                Map.of("status", "SUCCEEDED", "cnt", 25L)
        ));
        when(taskRepository.count()).thenReturn(29L);

        when(taskRepository.getQueueDepth()).thenReturn(4);
        when(workerRepository.countActive()).thenReturn(2);
        when(workerRepository.count()).thenReturn(5L);
        when(deadLetterRepository.countTotal()).thenReturn(1L);
        when(taskRepository.getOldestQueuedAge()).thenReturn(18.4);

        DashboardStatsResponse stats = dashboardService.getStats();

        assertThat(stats.totalWorkflows()).isEqualTo(13L);
        assertThat(stats.workflows()).containsEntry("RUNNING", 3L).containsEntry("COMPLETED", 10L);
        assertThat(stats.totalTasks()).isEqualTo(29L);
        assertThat(stats.tasks()).containsEntry("QUEUED", 4L).containsEntry("SUCCEEDED", 25L);
        assertThat(stats.queueDepth()).isEqualTo(4);
        assertThat(stats.activeWorkers()).isEqualTo(2);
        assertThat(stats.totalWorkers()).isEqualTo(5L);
        assertThat(stats.deadLetterTotal()).isEqualTo(1L);
        assertThat(stats.oldestQueuedAgeSeconds()).isEqualTo(18.4);
    }

    @Test
    @DisplayName("getWorkers delegates to workerRegistryService")
    void getWorkersDelegates() {
        WorkerResponse worker = new WorkerResponse(
                UUID.randomUUID(), "test-worker", "ACTIVE", List.of("STANDARD"), 4, 1, Instant.now(), Instant.now());
        when(workerRegistryService.listWorkers()).thenReturn(List.of(worker));

        List<WorkerResponse> workers = dashboardService.getWorkers();

        assertThat(workers).hasSize(1);
        assertThat(workers.get(0).name()).isEqualTo("test-worker");
    }

    @Test
    @DisplayName("getQueue aggregates depth by priority and by type")
    void getQueueAggregatesCorrectly() {
        when(taskRepository.getQueueDepth()).thenReturn(7);
        when(taskRepository.getOldestQueuedAge()).thenReturn(9.1);
        when(taskRepository.getQueueDepthByPriority()).thenReturn(List.of(
                Map.of("priority", 100, "cnt", 4L),
                Map.of("priority", 50, "cnt", 3L)
        ));
        when(taskRepository.getQueueDepthByType()).thenReturn(List.of(
                Map.of("type", "STANDARD", "cnt", 5L),
                Map.of("type", "IO_BOUND", "cnt", 2L)
        ));

        DashboardQueueResponse queue = dashboardService.getQueue();

        assertThat(queue.totalDepth()).isEqualTo(7);
        assertThat(queue.oldestQueuedAgeSeconds()).isEqualTo(9.1);
        assertThat(queue.byPriority()).containsEntry(100, 4L).containsEntry(50, 3L);
        assertThat(queue.byType()).containsEntry("STANDARD", 5L).containsEntry("IO_BOUND", 2L);
    }

    @Test
    @DisplayName("getTimeline executes query and maps results to DashboardTimelineItem")
    @SuppressWarnings("unchecked")
    void getTimelineExecutesQuery() throws Exception {
        UUID attemptId = UUID.randomUUID();
        UUID taskId = UUID.randomUUID();
        UUID workflowId = UUID.randomUUID();
        UUID workerId = UUID.randomUUID();
        Instant now = Instant.now();

        when(jdbcTemplate.query(anyString(), any(RowMapper.class), eq(50))).thenAnswer(invocation -> {
            RowMapper<DashboardTimelineItem> mapper = invocation.getArgument(1);
            ResultSet rs = mock(ResultSet.class);
            when(rs.getObject("id", UUID.class)).thenReturn(attemptId);
            when(rs.getObject("task_id", UUID.class)).thenReturn(taskId);
            when(rs.getString("task_name")).thenReturn("sample-task");
            when(rs.getObject("workflow_id", UUID.class)).thenReturn(workflowId);
            when(rs.getObject("worker_id", UUID.class)).thenReturn(workerId);
            when(rs.getString("worker_name")).thenReturn("sample-worker");
            when(rs.getInt("attempt_number")).thenReturn(1);
            when(rs.getString("status")).thenReturn("SUCCEEDED");
            when(rs.getTimestamp("started_at")).thenReturn(Timestamp.from(now.minusMillis(500)));
            when(rs.getTimestamp("completed_at")).thenReturn(Timestamp.from(now));
            when(rs.getObject("duration_ms")).thenReturn(500L);
            when(rs.getString("error_message")).thenReturn(null);

            DashboardTimelineItem item = mapper.mapRow(rs, 1);
            return List.of(item);
        });

        List<DashboardTimelineItem> timeline = dashboardService.getTimeline(50);

        assertThat(timeline).hasSize(1);
        DashboardTimelineItem item = timeline.get(0);
        assertThat(item.id()).isEqualTo(attemptId);
        assertThat(item.taskName()).isEqualTo("sample-task");
        assertThat(item.workerName()).isEqualTo("sample-worker");
        assertThat(item.status()).isEqualTo("SUCCEEDED");
        assertThat(item.durationMs()).isEqualTo(500L);
    }
}
