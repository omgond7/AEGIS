package com.aegis.engine;

import com.aegis.config.AegisProperties;
import com.aegis.model.Task;
import com.aegis.repository.TaskRepository;
import com.aegis.repository.WorkerRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.Collections;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class MonitorEngineTest {

    @Mock
    private TaskRepository taskRepository;

    @Mock
    private WorkerRepository workerRepository;

    private AegisProperties properties;
    private MonitorEngine monitorEngine;

    @BeforeEach
    void setUp() {
        properties = new AegisProperties(
                new AegisProperties.SchedulerProperties(5000L),
                new AegisProperties.MonitorProperties(10000L, 45000L)
        );
        monitorEngine = new MonitorEngine(taskRepository, workerRepository, properties);
    }

    @Test
    @DisplayName("tick should reclaim expired leases and mark stale workers offline")
    void tickShouldReclaimLeasesAndMarkStaleWorkers() {
        UUID taskId = UUID.randomUUID();
        UUID workflowId = UUID.randomUUID();
        UUID workerId = UUID.randomUUID();

        Task task = Task.builder()
                .id(taskId)
                .workflowId(workflowId)
                .workerId(workerId)
                .build();

        when(taskRepository.reclaimExpiredLeases()).thenReturn(List.of(task));
        when(workerRepository.markStaleOffline(45000L)).thenReturn(2);

        assertDoesNotThrow(() -> monitorEngine.tick());

        verify(taskRepository, times(1)).reclaimExpiredLeases();
        verify(workerRepository, times(1)).markStaleOffline(45000L);
    }

    @Test
    @DisplayName("tick should continue and mark stale workers even if lease reclamation throws DB exception")
    void tickShouldContinueWhenReclaimLeasesThrowsException() {
        when(taskRepository.reclaimExpiredLeases())
                .thenThrow(new RuntimeException("PostgreSQL connection failure"));
        when(workerRepository.markStaleOffline(45000L)).thenReturn(1);

        assertDoesNotThrow(() -> monitorEngine.tick());

        verify(taskRepository, times(1)).reclaimExpiredLeases();
        verify(workerRepository, times(1)).markStaleOffline(45000L);
    }

    @Test
    @DisplayName("tick should handle worker repository exception without propagating")
    void tickShouldHandleWorkerRepositoryExceptionGracefully() {
        when(taskRepository.reclaimExpiredLeases()).thenReturn(Collections.emptyList());
        when(workerRepository.markStaleOffline(45000L))
                .thenThrow(new RuntimeException("Worker DB timeout"));

        assertDoesNotThrow(() -> monitorEngine.tick());

        verify(taskRepository, times(1)).reclaimExpiredLeases();
        verify(workerRepository, times(1)).markStaleOffline(45000L);
    }

    @Test
    @DisplayName("tick should use default threshold when monitor properties are null or zero")
    void tickShouldUseDefaultThresholdWhenPropertiesMissing() {
        MonitorEngine engineWithNullProps = new MonitorEngine(taskRepository, workerRepository, null);

        when(taskRepository.reclaimExpiredLeases()).thenReturn(Collections.emptyList());
        when(workerRepository.markStaleOffline(60000L)).thenReturn(0);

        assertDoesNotThrow(engineWithNullProps::tick);

        verify(workerRepository, times(1)).markStaleOffline(60000L);
    }
}
