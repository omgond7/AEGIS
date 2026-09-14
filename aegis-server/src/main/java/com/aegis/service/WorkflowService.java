package com.aegis.service;

import com.aegis.dto.request.CreateTaskRequest;
import com.aegis.dto.request.CreateWorkflowRequest;
import com.aegis.dto.response.TaskResponse;
import com.aegis.dto.response.WorkflowDetailResponse;
import com.aegis.dto.response.WorkflowResponse;
import com.aegis.exception.ConflictException;
import com.aegis.exception.NotFoundException;
import com.aegis.exception.ValidationException;
import com.aegis.model.Task;
import com.aegis.model.Workflow;
import com.aegis.model.enums.TaskStatus;
import com.aegis.model.enums.TaskType;
import com.aegis.model.enums.WorkflowStatus;
import com.aegis.repository.TaskRepository;
import com.aegis.repository.WorkflowRepository;
import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.*;
import java.util.stream.Collectors;

@Service
@RequiredArgsConstructor
public class WorkflowService {

    private static final Logger log = LoggerFactory.getLogger(WorkflowService.class);

    private final WorkflowRepository workflowRepository;
    private final TaskRepository taskRepository;
    private final JdbcTemplate jdbcTemplate;

    @Transactional
    public WorkflowDetailResponse createWorkflow(CreateWorkflowRequest request) {
        validateWorkflowRequest(request);

        Workflow workflow = Workflow.builder()
                .name(request.name())
                .description(request.description())
                .status(WorkflowStatus.CREATED)
                .priority(request.priority())
                .metadata(request.metadata() != null ? request.metadata() : Collections.emptyMap())
                .createdAt(Instant.now())
                .updatedAt(Instant.now())
                .build();

        Workflow savedWorkflow = workflowRepository.save(workflow);

        Map<String, UUID> nameToId = new HashMap<>();
        List<Task> tasks = new ArrayList<>(request.tasks().size());

        for (CreateTaskRequest taskReq : request.tasks()) {
            UUID taskId = UUID.randomUUID();
            nameToId.put(taskReq.name(), taskId);

            Task task = Task.builder()
                    .id(taskId)
                    .workflowId(savedWorkflow.getId())
                    .name(taskReq.name())
                    .type(resolveTaskType(taskReq.type()))
                    .status(TaskStatus.PENDING)
                    .priority(taskReq.priority() != null ? taskReq.priority() : savedWorkflow.getPriority())
                    .payload(taskReq.payload() != null ? taskReq.payload() : Collections.emptyMap())
                    .maxRetries(taskReq.maxRetries() != null ? taskReq.maxRetries() : 3)
                    .timeoutSeconds(taskReq.timeoutSeconds() != null ? taskReq.timeoutSeconds() : 300)
                    .heartbeatTimeoutSeconds(taskReq.heartbeatTimeoutSeconds() != null ? taskReq.heartbeatTimeoutSeconds() : 30)
                    .rateLimitKey(taskReq.rateLimitKey())
                    .rateLimitPerSecond(taskReq.rateLimitPerSecond())
                    .idempotencyKey(taskReq.idempotencyKey())
                    .createdAt(Instant.now())
                    .updatedAt(Instant.now())
                    .build();
            tasks.add(task);
        }

        Map<UUID, List<UUID>> dependencies = new HashMap<>();
        for (CreateTaskRequest taskReq : request.tasks()) {
            if (taskReq.dependsOn() != null && !taskReq.dependsOn().isEmpty()) {
                UUID taskId = nameToId.get(taskReq.name());
                List<UUID> depIds = taskReq.dependsOn().stream()
                        .map(nameToId::get)
                        .toList();
                dependencies.put(taskId, depIds);
            }
        }

        taskRepository.createBatchWithDependencies(tasks, dependencies);
        log.info("Created workflow {} ('{}') with {} tasks", savedWorkflow.getId(), savedWorkflow.getName(), tasks.size());

        WorkflowResponse workflowResponse = toWorkflowResponse(savedWorkflow, tasks.size());
        List<TaskResponse> taskResponses = tasks.stream()
                .map(t -> {
                    CreateTaskRequest req = request.tasks().stream()
                            .filter(r -> r.name().equals(t.getName()))
                            .findFirst()
                            .orElse(null);
                    List<String> dependsOn = (req != null && req.dependsOn() != null) ? req.dependsOn() : Collections.emptyList();
                    return toTaskResponse(t, dependsOn);
                })
                .toList();

        Map<String, Integer> statusCounts = Map.of(TaskStatus.PENDING.name(), tasks.size());
        return new WorkflowDetailResponse(workflowResponse, taskResponses, statusCounts);
    }

    @Transactional(readOnly = true)
    public WorkflowDetailResponse getWorkflow(UUID id) {
        Workflow workflow = workflowRepository.findById(id)
                .orElseThrow(() -> new NotFoundException("Workflow not found: " + id));

        List<Task> tasks = taskRepository.findByWorkflowId(id);

        Map<UUID, List<String>> dependenciesMap = fetchTaskDependenciesMap(id);

        List<TaskResponse> taskResponses = tasks.stream()
                .map(t -> toTaskResponse(t, dependenciesMap.getOrDefault(t.getId(), Collections.emptyList())))
                .toList();

        List<Map<String, Object>> countRows = taskRepository.countByStatusForWorkflow(id);
        Map<String, Integer> statusCounts = new HashMap<>();
        for (Map<String, Object> row : countRows) {
            String status = String.valueOf(row.get("status"));
            Number count = (Number) row.get("cnt");
            statusCounts.put(status, count != null ? count.intValue() : 0);
        }

        WorkflowResponse workflowResponse = toWorkflowResponse(workflow, tasks.size());
        return new WorkflowDetailResponse(workflowResponse, taskResponses, statusCounts);
    }

    @Transactional(readOnly = true)
    public List<WorkflowResponse> listWorkflows(String status, int limit, int offset) {
        int sanitizedLimit = Math.max(1, Math.min(limit, 100));
        int sanitizedOffset = Math.max(0, offset);

        List<Workflow> workflows = workflowRepository.findFiltered(status, sanitizedLimit, sanitizedOffset);
        if (workflows.isEmpty()) {
            return Collections.emptyList();
        }

        Map<UUID, Integer> taskCounts = fetchTaskCountsForWorkflows(workflows.stream().map(Workflow::getId).toList());

        return workflows.stream()
                .map(w -> toWorkflowResponse(w, taskCounts.getOrDefault(w.getId(), 0)))
                .toList();
    }

    @Transactional
    public WorkflowResponse startWorkflow(UUID id) {
        Workflow workflow = workflowRepository.findById(id)
                .orElseThrow(() -> new NotFoundException("Workflow not found: " + id));

        if (workflow.getStatus() == WorkflowStatus.RUNNING) {
            throw new ConflictException("WORKFLOW_ALREADY_RUNNING", "Workflow is already running: " + id);
        }
        if (workflow.getStatus() != WorkflowStatus.CREATED) {
            throw new ConflictException("INVALID_STATE_TRANSITION",
                    "Cannot start workflow in status: " + workflow.getStatus());
        }

        int updated = workflowRepository.setStarted(id);
        if (updated == 0) {
            throw new ConflictException("WORKFLOW_NOT_IN_CREATED_STATE",
                    "Workflow could not be started because its status is not CREATED");
        }

        List<Task> readyTasks = taskRepository.findReadyTasks(id);
        if (!readyTasks.isEmpty()) {
            List<UUID> rootTaskIds = readyTasks.stream().map(Task::getId).toList();
            taskRepository.enqueueTasks(rootTaskIds);
            log.info("Enqueued {} root tasks for workflow {}", rootTaskIds.size(), id);
        }

        Workflow updatedWorkflow = workflowRepository.findById(id)
                .orElseThrow(() -> new NotFoundException("Workflow not found: " + id));
        int totalTasks = taskRepository.findByWorkflowId(id).size();
        log.info("Started workflow {}", id);
        return toWorkflowResponse(updatedWorkflow, totalTasks);
    }

    @Transactional
    public WorkflowResponse cancelWorkflow(UUID id) {
        Workflow workflow = workflowRepository.findById(id)
                .orElseThrow(() -> new NotFoundException("Workflow not found: " + id));

        if (workflow.getStatus() == WorkflowStatus.COMPLETED || workflow.getStatus() == WorkflowStatus.CANCELLED) {
            throw new ConflictException("WORKFLOW_ALREADY_TERMINAL",
                    "Cannot cancel workflow in terminal status: " + workflow.getStatus());
        }

        int cancelledTasks = taskRepository.cancelWorkflowTasks(id);
        log.info("Cancelled {} non-terminal tasks for workflow {}", cancelledTasks, id);

        int updated = workflowRepository.updateStatus(id, workflow.getStatus().name(), WorkflowStatus.CANCELLED.name());
        if (updated == 0) {
            throw new ConflictException("WORKFLOW_UPDATE_FAILED", "Failed to update workflow status to CANCELLED");
        }

        Workflow updatedWorkflow = workflowRepository.findById(id)
                .orElseThrow(() -> new NotFoundException("Workflow not found: " + id));
        int totalTasks = taskRepository.findByWorkflowId(id).size();
        log.info("Cancelled workflow {}", id);
        return toWorkflowResponse(updatedWorkflow, totalTasks);
    }

    private void validateWorkflowRequest(CreateWorkflowRequest request) {
        Set<String> taskNames = new HashSet<>();
        List<String> duplicateNames = new ArrayList<>();
        for (CreateTaskRequest taskReq : request.tasks()) {
            if (!taskNames.add(taskReq.name())) {
                duplicateNames.add(taskReq.name());
            }
        }
        if (!duplicateNames.isEmpty()) {
            throw new ValidationException(
                    "Task names must be unique within workflow",
                    duplicateNames.stream().map(n -> "Duplicate task name: " + n).toList()
            );
        }

        List<String> depErrors = new ArrayList<>();
        for (CreateTaskRequest taskReq : request.tasks()) {
            if (taskReq.dependsOn() != null) {
                for (String dep : taskReq.dependsOn()) {
                    if (dep.equals(taskReq.name())) {
                        depErrors.add("Task '" + taskReq.name() + "' cannot depend on itself");
                    } else if (!taskNames.contains(dep)) {
                        depErrors.add("Task '" + taskReq.name() + "' depends on unknown task '" + dep + "'");
                    }
                }
            }
        }
        if (!depErrors.isEmpty()) {
            throw new ValidationException("Invalid task dependency", depErrors);
        }

        // DAG Cycle validation via Kahn's algorithm
        Map<String, Integer> inDegree = new HashMap<>();
        Map<String, List<String>> adj = new HashMap<>();
        for (CreateTaskRequest t : request.tasks()) {
            inDegree.put(t.name(), 0);
            adj.put(t.name(), new ArrayList<>());
        }
        for (CreateTaskRequest t : request.tasks()) {
            if (t.dependsOn() != null) {
                for (String dep : t.dependsOn()) {
                    adj.get(dep).add(t.name());
                    inDegree.put(t.name(), inDegree.get(t.name()) + 1);
                }
            }
        }
        Queue<String> queue = new ArrayDeque<>();
        for (var entry : inDegree.entrySet()) {
            if (entry.getValue() == 0) {
                queue.add(entry.getKey());
            }
        }
        int visited = 0;
        while (!queue.isEmpty()) {
            String curr = queue.poll();
            visited++;
            for (String neighbor : adj.get(curr)) {
                int newDeg = inDegree.get(neighbor) - 1;
                inDegree.put(neighbor, newDeg);
                if (newDeg == 0) {
                    queue.add(neighbor);
                }
            }
        }
        if (visited != request.tasks().size()) {
            throw new ValidationException("Workflow contains circular dependencies");
        }
    }

    private TaskType resolveTaskType(String typeStr) {
        if (typeStr == null || typeStr.isBlank()) {
            return TaskType.STANDARD;
        }
        try {
            return TaskType.valueOf(typeStr.trim().toUpperCase());
        } catch (IllegalArgumentException e) {
            throw new ValidationException("Invalid task type: " + typeStr);
        }
    }

    private Map<UUID, List<String>> fetchTaskDependenciesMap(UUID workflowId) {
        String sql = """
            SELECT td.task_id, dep.name AS dep_name
            FROM task_dependencies td
            JOIN tasks dep ON td.depends_on_task_id = dep.id
            WHERE dep.workflow_id = ?
            """;
        Map<UUID, List<String>> result = new HashMap<>();
        jdbcTemplate.query(sql, rs -> {
            UUID taskId = (UUID) rs.getObject("task_id");
            String depName = rs.getString("dep_name");
            result.computeIfAbsent(taskId, k -> new ArrayList<>()).add(depName);
        }, workflowId);
        return result;
    }

    private Map<UUID, Integer> fetchTaskCountsForWorkflows(List<UUID> workflowIds) {
        if (workflowIds == null || workflowIds.isEmpty()) {
            return Collections.emptyMap();
        }
        String sql = """
            SELECT workflow_id, COUNT(*) AS cnt
            FROM tasks
            WHERE workflow_id = ANY(?::uuid[])
            GROUP BY workflow_id
            """;
        Map<UUID, Integer> map = new HashMap<>();
        String arrayLiteral = "{" + workflowIds.stream().map(UUID::toString).collect(Collectors.joining(",")) + "}";
        jdbcTemplate.query(sql, rs -> {
            UUID wId = (UUID) rs.getObject("workflow_id");
            int cnt = rs.getInt("cnt");
            map.put(wId, cnt);
        }, arrayLiteral);
        return map;
    }

    private WorkflowResponse toWorkflowResponse(Workflow workflow, int totalTasks) {
        return new WorkflowResponse(
                workflow.getId(),
                workflow.getName(),
                workflow.getDescription(),
                workflow.getStatus() != null ? workflow.getStatus().name() : null,
                workflow.getPriority(),
                workflow.getMetadata(),
                workflow.getCreatedAt(),
                workflow.getUpdatedAt(),
                workflow.getStartedAt(),
                workflow.getCompletedAt(),
                totalTasks
        );
    }

    private TaskResponse toTaskResponse(Task task, List<String> dependsOn) {
        return new TaskResponse(
                task.getId(),
                task.getWorkflowId(),
                task.getName(),
                task.getType() != null ? task.getType().name() : null,
                task.getStatus() != null ? task.getStatus().name() : null,
                task.getPriority(),
                task.getPayload(),
                task.getResult(),
                task.getErrorMessage(),
                dependsOn != null ? dependsOn : Collections.emptyList(),
                task.getRetryCount(),
                task.getMaxRetries(),
                task.getCreatedAt(),
                task.getUpdatedAt(),
                task.getStartedAt(),
                task.getCompletedAt()
        );
    }
}
