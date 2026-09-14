package com.aegis.queue;

import com.aegis.dto.request.CreateTaskRequest;
import com.aegis.dto.request.CreateWorkflowRequest;
import com.aegis.dto.response.WorkflowDetailResponse;
import com.aegis.integration.BaseIntegrationTest;
import com.aegis.model.Task;
import com.aegis.repository.TaskRepository;
import com.aegis.service.WorkflowService;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;

import static org.assertj.core.api.Assertions.assertThat;

class PriorityQueueTest extends BaseIntegrationTest {

    @Autowired
    private SkipLockedTaskQueue taskQueue;

    @Autowired
    private TaskRepository taskRepository;

    @Autowired
    private WorkflowService workflowService;

    private UUID createWorkflow(int priority) {
        UUID wfId = UUID.randomUUID();
        jdbcTemplate.update("""
            INSERT INTO workflows (id, name, status, priority, created_at, updated_at)
            VALUES (?, 'priority-wf', 'RUNNING', ?, NOW(), NOW())
            """, wfId, priority);
        return wfId;
    }

    private UUID createQueuedTaskWithTimestamp(UUID wfId, String name, int priority, Instant queuedAt, Instant createdAt) {
        UUID taskId = UUID.randomUUID();
        jdbcTemplate.update("""
            INSERT INTO tasks (id, workflow_id, name, type, status, priority, max_retries, retry_count,
                               timeout_seconds, heartbeat_timeout_seconds, queued_at, created_at, updated_at)
            VALUES (?, ?, ?, 'STANDARD', 'QUEUED', ?, 3, 0, 300, 30, ?, ?, NOW())
            """, taskId, wfId, name, priority, java.sql.Timestamp.from(queuedAt), java.sql.Timestamp.from(createdAt));
        return taskId;
    }

    @Test
    @DisplayName("Tasks are claimed in strict descending priority order")
    void shouldClaimTasksInStrictDescendingPriorityOrder() {
        UUID wfId = createWorkflow(50);
        Instant pastTime = Instant.now().minusSeconds(10);

        // Create tasks with different priorities in random order
        createQueuedTaskWithTimestamp(wfId, "p-20", 20, pastTime, pastTime);
        createQueuedTaskWithTimestamp(wfId, "p-100", 100, pastTime, pastTime);
        createQueuedTaskWithTimestamp(wfId, "p-0", 0, pastTime, pastTime);
        createQueuedTaskWithTimestamp(wfId, "p-80", 80, pastTime, pastTime);
        createQueuedTaskWithTimestamp(wfId, "p-50", 50, pastTime, pastTime);

        UUID workerId = UUID.randomUUID();
        List<Integer> claimedPriorities = new ArrayList<>();

        for (int i = 0; i < 5; i++) {
            Optional<Task> claimed = taskQueue.claim(workerId);
            assertThat(claimed).isPresent();
            claimedPriorities.add(claimed.get().getPriority());
        }

        // Must be in strict descending order: 100 -> 80 -> 50 -> 20 -> 0
        assertThat(claimedPriorities).containsExactly(100, 80, 50, 20, 0);

        // Queue should now be empty
        assertThat(taskQueue.claim(workerId)).isEmpty();
    }

    @Test
    @DisplayName("Equal-priority tasks are claimed FIFO according to queued_at")
    void shouldClaimEqualPriorityTasksInFifoOrder() {
        UUID wfId = createWorkflow(50);
        Instant baseTime = Instant.now().minusSeconds(60);

        // Create tasks with identical priority (50) but increasing queued_at
        UUID task1 = createQueuedTaskWithTimestamp(wfId, "fifo-1", 50, baseTime.plusSeconds(1), baseTime);
        UUID task2 = createQueuedTaskWithTimestamp(wfId, "fifo-2", 50, baseTime.plusSeconds(5), baseTime);
        UUID task3 = createQueuedTaskWithTimestamp(wfId, "fifo-3", 50, baseTime.plusSeconds(10), baseTime);
        UUID task4 = createQueuedTaskWithTimestamp(wfId, "fifo-4", 50, baseTime.plusSeconds(15), baseTime);

        UUID workerId = UUID.randomUUID();
        List<UUID> claimedOrder = new ArrayList<>();

        for (int i = 0; i < 4; i++) {
            Optional<Task> claimed = taskQueue.claim(workerId);
            assertThat(claimed).isPresent();
            claimedOrder.add(claimed.get().getId());
        }

        // Must follow chronological queued_at order (FIFO)
        assertThat(claimedOrder).containsExactly(task1, task2, task3, task4);
    }

    @Test
    @DisplayName("Higher priority tasks arriving later preempt older lower-priority tasks")
    void shouldPrioritizeHighPriorityTasksArrivingLaterOverOldLowPriorityTasks() {
        UUID wfId = createWorkflow(10);
        Instant oldTime = Instant.now().minusSeconds(300);
        Instant recentTime = Instant.now().minusSeconds(10);

        // Low-priority task queued 5 minutes ago
        UUID lowPriorityTask = createQueuedTaskWithTimestamp(wfId, "old-low", 10, oldTime, oldTime);

        // High-priority task queued 10 seconds ago
        UUID highPriorityTask = createQueuedTaskWithTimestamp(wfId, "recent-high", 95, recentTime, recentTime);

        UUID workerId = UUID.randomUUID();

        // First claim must be high priority despite arriving later
        Optional<Task> firstClaim = taskQueue.claim(workerId);
        assertThat(firstClaim).isPresent();
        assertThat(firstClaim.get().getId()).isEqualTo(highPriorityTask);
        assertThat(firstClaim.get().getPriority()).isEqualTo(95);

        // Second claim is the older low-priority task
        Optional<Task> secondClaim = taskQueue.claim(workerId);
        assertThat(secondClaim).isPresent();
        assertThat(secondClaim.get().getId()).isEqualTo(lowPriorityTask);
        assertThat(secondClaim.get().getPriority()).isEqualTo(10);
    }

    @Test
    @DisplayName("Task priority defaults to workflow priority when not set")
    void shouldInheritWorkflowPriorityWhenTaskPriorityNotSpecified() {
        int workflowPriority = 75;
        CreateWorkflowRequest request = new CreateWorkflowRequest(
                "inherited-priority-wf",
                "Workflow testing priority inheritance",
                workflowPriority,
                Collections.emptyMap(),
                List.of(
                        new CreateTaskRequest("task-default", "STANDARD", null, null, null, null, null, null, null, null, null),
                        new CreateTaskRequest("task-override", "STANDARD", null, null, null, null, null, null, null, null, 20)
                )
        );

        WorkflowDetailResponse response = workflowService.createWorkflow(request);
        UUID defaultTaskId = response.tasks().stream()
                .filter(t -> t.name().equals("task-default"))
                .findFirst().orElseThrow().id();
        UUID overrideTaskId = response.tasks().stream()
                .filter(t -> t.name().equals("task-override"))
                .findFirst().orElseThrow().id();

        // Verify task entity priorities in database
        Task defaultTask = taskRepository.findById(defaultTaskId).orElseThrow();
        Task overrideTask = taskRepository.findById(overrideTaskId).orElseThrow();

        assertThat(defaultTask.getPriority()).isEqualTo(workflowPriority);
        assertThat(overrideTask.getPriority()).isEqualTo(20);

        // Transition tasks to QUEUED
        taskRepository.enqueueTasks(List.of(defaultTaskId, overrideTaskId));

        UUID workerId = UUID.randomUUID();

        // Default task (priority 75) must be claimed before override task (priority 20)
        Optional<Task> first = taskQueue.claim(workerId);
        assertThat(first).isPresent();
        assertThat(first.get().getId()).isEqualTo(defaultTaskId);
        assertThat(first.get().getPriority()).isEqualTo(75);

        Optional<Task> second = taskQueue.claim(workerId);
        assertThat(second).isPresent();
        assertThat(second.get().getId()).isEqualTo(overrideTaskId);
        assertThat(second.get().getPriority()).isEqualTo(20);
    }

    @Test
    @DisplayName("Concurrent workers claim tasks respecting priority tiers with zero duplicates")
    void shouldMaintainPriorityUnderConcurrentWorkerClaims() throws InterruptedException {
        UUID wfId = createWorkflow(50);
        Instant baseTime = Instant.now().minusSeconds(60);

        // Seed 10 high-priority tasks (priority 100) and 10 low-priority tasks (priority 10)
        for (int i = 0; i < 10; i++) {
            createQueuedTaskWithTimestamp(wfId, "high-" + i, 100, baseTime.plusMillis(i * 10), baseTime);
            createQueuedTaskWithTimestamp(wfId, "low-" + i, 10, baseTime.plusMillis(i * 10), baseTime);
        }

        int threadCount = 10;
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        CountDownLatch startGate = new CountDownLatch(1);
        CountDownLatch doneGate = new CountDownLatch(threadCount);

        ConcurrentLinkedQueue<Task> allClaimed = new ConcurrentLinkedQueue<>();

        for (int i = 0; i < threadCount; i++) {
            UUID workerId = UUID.randomUUID();
            executor.submit(() -> {
                try {
                    startGate.await();
                    // Each worker attempts to claim tasks until all 20 are drained
                    while (allClaimed.size() < 20) {
                        Optional<Task> claimed = taskQueue.claim(workerId);
                        if (claimed.isPresent()) {
                            allClaimed.add(claimed.get());
                        } else {
                            if (allClaimed.size() >= 20) break;
                            Thread.sleep(10);
                        }
                    }
                } catch (Exception ignored) {
                } finally {
                    doneGate.countDown();
                }
            });
        }

        startGate.countDown();
        boolean finished = doneGate.await(10, TimeUnit.SECONDS);
        executor.shutdown();

        assertThat(finished).isTrue();
        assertThat(allClaimed).hasSize(20);

        // Verify zero duplicates
        Set<UUID> uniqueTaskIds = new HashSet<>();
        for (Task t : allClaimed) {
            assertThat(uniqueTaskIds.add(t.getId())).as("Duplicate task claimed: " + t.getId()).isTrue();
        }

        // Count priority distribution: exactly 10 with priority 100 and 10 with priority 10
        long highCount = allClaimed.stream().filter(t -> t.getPriority() == 100).count();
        long lowCount = allClaimed.stream().filter(t -> t.getPriority() == 10).count();
        assertThat(highCount).isEqualTo(10);
        assertThat(lowCount).isEqualTo(10);
    }
}
