package com.aegis.engine;

import com.aegis.exception.ValidationException;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;

/**
 * Utility for validating workflow Directed Acyclic Graphs (DAGs) using Kahn's algorithm,
 * detecting cycles and self-dependencies, performing topological sorts,
 * and identifying root tasks.
 */
public final class DagValidator {

    private DagValidator() {
        // utility class
    }

    /**
     * Validates that the specified tasks and dependencies form a valid DAG.
     *
     * @param taskNames the list of task names in the workflow
     * @param deps      map where key is task name and value is the list of tasks it depends on (prerequisites)
     * @throws ValidationException if the graph contains cycles, self-dependencies, unknown dependencies, or duplicate names
     */
    public static void validate(List<String> taskNames, Map<String, List<String>> deps) throws ValidationException {
        if (taskNames == null || taskNames.isEmpty()) {
            throw new ValidationException("Workflow must contain at least one task");
        }

        Set<String> uniqueNames = new HashSet<>();
        for (String name : taskNames) {
            if (name == null || name.isBlank()) {
                throw new ValidationException("Task name cannot be null or blank");
            }
            if (!uniqueNames.add(name)) {
                throw new ValidationException("Duplicate task name: " + name, List.of("Duplicate task name: " + name));
            }
        }

        // Validate self-dependencies and unknown dependencies
        if (deps != null) {
            for (Map.Entry<String, List<String>> entry : deps.entrySet()) {
                String task = entry.getKey();
                if (!uniqueNames.contains(task)) {
                    throw new ValidationException("Unknown task in dependencies: " + task);
                }
                List<String> prerequisites = entry.getValue();
                if (prerequisites != null) {
                    for (String prereq : prerequisites) {
                        if (prereq.equals(task)) {
                            throw new ValidationException("Task '" + task + "' cannot depend on itself",
                                    List.of("Task '" + task + "' cannot depend on itself"));
                        }
                        if (!uniqueNames.contains(prereq)) {
                            throw new ValidationException("Task '" + task + "' depends on unknown task '" + prereq + "'",
                                    List.of("Task '" + task + "' depends on unknown task '" + prereq + "'"));
                        }
                    }
                }
            }
        }

        // Build in-degree and adjacency graph (prereq -> dependents)
        Map<String, Integer> inDegree = new LinkedHashMap<>();
        Map<String, List<String>> dependents = new HashMap<>();

        for (String name : taskNames) {
            inDegree.put(name, 0);
            dependents.put(name, new ArrayList<>());
        }

        if (deps != null) {
            for (String name : taskNames) {
                List<String> prereqs = deps.get(name);
                if (prereqs != null) {
                    inDegree.put(name, prereqs.size());
                    for (String prereq : prereqs) {
                        dependents.get(prereq).add(name);
                    }
                }
            }
        }

        // Kahn's algorithm: queue nodes with in-degree 0
        Queue<String> queue = new ArrayDeque<>();
        for (Map.Entry<String, Integer> entry : inDegree.entrySet()) {
            if (entry.getValue() == 0) {
                queue.add(entry.getKey());
            }
        }

        int visitedCount = 0;
        while (!queue.isEmpty()) {
            String curr = queue.poll();
            visitedCount++;

            for (String dependent : dependents.get(curr)) {
                int newDegree = inDegree.get(dependent) - 1;
                inDegree.put(dependent, newDegree);
                if (newDegree == 0) {
                    queue.add(dependent);
                }
            }
        }

        // If not all nodes were visited, a cycle exists
        if (visitedCount < taskNames.size()) {
            Set<String> cycleNodes = new LinkedHashSet<>();
            for (Map.Entry<String, Integer> entry : inDegree.entrySet()) {
                if (entry.getValue() > 0) {
                    cycleNodes.add(entry.getKey());
                }
            }

            String cyclePath = extractCyclePath(cycleNodes, deps);
            String errorMsg = "Circular dependency detected: " + cyclePath;
            throw new ValidationException(errorMsg, List.of(errorMsg));
        }
    }

    /**
     * Performs a topological sort of the tasks in execution order (prerequisites before dependents).
     *
     * @param taskNames the list of task names in the workflow
     * @param deps      map where key is task name and value is the list of tasks it depends on
     * @return list of task names ordered so that every task's dependencies appear before it
     * @throws ValidationException if the graph is not a valid DAG
     */
    public static List<String> topologicalSort(List<String> taskNames, Map<String, List<String>> deps) {
        validate(taskNames, deps);

        Map<String, Integer> inDegree = new LinkedHashMap<>();
        Map<String, List<String>> dependents = new HashMap<>();

        for (String name : taskNames) {
            inDegree.put(name, 0);
            dependents.put(name, new ArrayList<>());
        }

        if (deps != null) {
            for (String name : taskNames) {
                List<String> prereqs = deps.get(name);
                if (prereqs != null) {
                    inDegree.put(name, prereqs.size());
                    for (String prereq : prereqs) {
                        dependents.get(prereq).add(name);
                    }
                }
            }
        }

        Queue<String> queue = new ArrayDeque<>();
        for (Map.Entry<String, Integer> entry : inDegree.entrySet()) {
            if (entry.getValue() == 0) {
                queue.add(entry.getKey());
            }
        }

        List<String> order = new ArrayList<>(taskNames.size());
        while (!queue.isEmpty()) {
            String curr = queue.poll();
            order.add(curr);

            for (String dependent : dependents.get(curr)) {
                int newDegree = inDegree.get(dependent) - 1;
                inDegree.put(dependent, newDegree);
                if (newDegree == 0) {
                    queue.add(dependent);
                }
            }
        }

        return order;
    }

    /**
     * Finds all root tasks (tasks with no prerequisites/dependencies) in the graph.
     *
     * @param tasks the list of tasks (e.g. task names or task IDs) in the workflow
     * @param deps  map where key is task and value is the list of tasks it depends on
     * @param <T>   type of the task identifier
     * @return list of root tasks preserving the original order in tasks
     */
    public static <T> List<T> findRootTasks(List<T> tasks, Map<T, List<T>> deps) {
        if (tasks == null || tasks.isEmpty()) {
            return Collections.emptyList();
        }

        List<T> roots = new ArrayList<>();
        for (T task : tasks) {
            if (deps == null || deps.get(task) == null || deps.get(task).isEmpty()) {
                roots.add(task);
            }
        }
        return roots;
    }

    /**
     * Traces DFS through cycle candidates to reconstruct the exact cycle path string (e.g. "A -> B -> A").
     */
    private static String extractCyclePath(Set<String> cycleNodes, Map<String, List<String>> deps) {
        if (deps == null || cycleNodes.isEmpty()) {
            return String.join(" -> ", cycleNodes);
        }

        Map<String, Integer> state = new HashMap<>(); // 0: unvisited, 1: visiting, 2: visited
        List<String> path = new ArrayList<>();

        for (String startNode : cycleNodes) {
            if (state.getOrDefault(startNode, 0) == 0) {
                String cycle = dfs(startNode, cycleNodes, deps, state, path);
                if (cycle != null) {
                    return cycle;
                }
            }
        }

        return String.join(" -> ", cycleNodes);
    }

    private static String dfs(String curr, Set<String> cycleNodes, Map<String, List<String>> deps,
                              Map<String, Integer> state, List<String> path) {
        state.put(curr, 1);
        path.add(curr);

        List<String> prereqs = deps.getOrDefault(curr, Collections.emptyList());
        for (String next : prereqs) {
            if (!cycleNodes.contains(next)) {
                continue;
            }
            if (state.getOrDefault(next, 0) == 1) {
                int startIndex = path.indexOf(next);
                List<String> cycleList = new ArrayList<>(path.subList(startIndex, path.size()));
                cycleList.add(next);
                return String.join(" -> ", cycleList);
            } else if (state.getOrDefault(next, 0) == 0) {
                String cycle = dfs(next, cycleNodes, deps, state, path);
                if (cycle != null) {
                    return cycle;
                }
            }
        }

        path.remove(path.size() - 1);
        state.put(curr, 2);
        return null;
    }
}
