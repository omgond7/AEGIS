package com.aegis.engine;

import com.aegis.exception.ValidationException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

class DagValidatorTest {

    @Test
    @DisplayName("Valid linear DAG A -> B -> C passes validation, topological sort, and root identification")
    void validLinearDagPassesValidation() {
        List<String> taskNames = List.of("A", "B", "C");
        Map<String, List<String>> deps = Map.of(
                "B", List.of("A"),
                "C", List.of("B")
        );

        assertDoesNotThrow(() -> DagValidator.validate(taskNames, deps));

        List<String> roots = DagValidator.findRootTasks(taskNames, deps);
        assertThat(roots).containsExactly("A");

        List<String> order = DagValidator.topologicalSort(taskNames, deps);
        assertThat(order).containsExactly("A", "B", "C");
    }

    @Test
    @DisplayName("Valid diamond DAG A -> (B, C) -> D passes validation and preserves ordering constraints")
    void validDiamondDagPassesValidation() {
        List<String> taskNames = List.of("A", "B", "C", "D");
        Map<String, List<String>> deps = Map.of(
                "B", List.of("A"),
                "C", List.of("A"),
                "D", List.of("B", "C")
        );

        assertDoesNotThrow(() -> DagValidator.validate(taskNames, deps));

        List<String> roots = DagValidator.findRootTasks(taskNames, deps);
        assertThat(roots).containsExactly("A");

        List<String> order = DagValidator.topologicalSort(taskNames, deps);
        assertThat(order).hasSize(4);
        assertThat(order.indexOf("A")).isLessThan(order.indexOf("B"));
        assertThat(order.indexOf("A")).isLessThan(order.indexOf("C"));
        assertThat(order.indexOf("B")).isLessThan(order.indexOf("D"));
        assertThat(order.indexOf("C")).isLessThan(order.indexOf("D"));
    }

    @Test
    @DisplayName("Multiple root tasks with independent pipelines identified correctly")
    void validMultipleRootsDag() {
        List<String> taskNames = List.of("pipeline1-root", "pipeline2-root", "p1-step2", "p2-step2");
        Map<String, List<String>> deps = Map.of(
                "p1-step2", List.of("pipeline1-root"),
                "p2-step2", List.of("pipeline2-root")
        );

        assertDoesNotThrow(() -> DagValidator.validate(taskNames, deps));

        List<String> roots = DagValidator.findRootTasks(taskNames, deps);
        assertThat(roots).containsExactly("pipeline1-root", "pipeline2-root");

        List<String> order = DagValidator.topologicalSort(taskNames, deps);
        assertThat(order.indexOf("pipeline1-root")).isLessThan(order.indexOf("p1-step2"));
        assertThat(order.indexOf("pipeline2-root")).isLessThan(order.indexOf("p2-step2"));
    }

    @Test
    @DisplayName("Disconnected parallel tasks without dependencies are all roots and valid")
    void parallelTasksWithoutDependencies() {
        List<String> taskNames = List.of("task1", "task2", "task3");
        Map<String, List<String>> deps = Collections.emptyMap();

        assertDoesNotThrow(() -> DagValidator.validate(taskNames, deps));

        List<String> roots = DagValidator.findRootTasks(taskNames, deps);
        assertThat(roots).containsExactly("task1", "task2", "task3");

        List<String> order = DagValidator.topologicalSort(taskNames, deps);
        assertThat(order).containsExactly("task1", "task2", "task3");
    }

    @Test
    @DisplayName("Direct cycle A -> B -> A detected and rejected with descriptive error message")
    void directCycleDetectedAndRejected() {
        List<String> taskNames = List.of("A", "B");
        Map<String, List<String>> deps = Map.of(
                "A", List.of("B"),
                "B", List.of("A")
        );

        ValidationException ex = assertThrows(ValidationException.class,
                () -> DagValidator.validate(taskNames, deps));

        assertThat(ex.getMessage()).containsIgnoringCase("circular");
        assertThat(ex.getMessage()).contains("A").contains("B");
        assertThat(ex.getErrors()).anyMatch(err -> err.contains("A") && err.contains("B"));

        assertThrows(ValidationException.class, () -> DagValidator.topologicalSort(taskNames, deps));
    }

    @Test
    @DisplayName("Three-node cycle A -> B -> C -> A detected and rejected with cycle path")
    void threeNodeCycleDetectedAndRejected() {
        List<String> taskNames = List.of("A", "B", "C");
        Map<String, List<String>> deps = Map.of(
                "A", List.of("C"),
                "B", List.of("A"),
                "C", List.of("B")
        );

        ValidationException ex = assertThrows(ValidationException.class,
                () -> DagValidator.validate(taskNames, deps));

        assertThat(ex.getMessage()).containsIgnoringCase("circular");
        assertThat(ex.getErrors()).anyMatch(err -> err.contains("->"));
    }

    @Test
    @DisplayName("Self-dependency A -> A detected and rejected with descriptive error")
    void selfDependencyDetectedAndRejected() {
        List<String> taskNames = List.of("A", "B");
        Map<String, List<String>> deps = Map.of(
                "A", List.of("A")
        );

        ValidationException ex = assertThrows(ValidationException.class,
                () -> DagValidator.validate(taskNames, deps));

        assertThat(ex.getMessage()).isEqualTo("Task 'A' cannot depend on itself");
        assertThat(ex.getErrors()).contains("Task 'A' cannot depend on itself");
    }

    @Test
    @DisplayName("Unknown dependency rejected with descriptive error")
    void unknownDependencyRejected() {
        List<String> taskNames = List.of("A", "B");
        Map<String, List<String>> deps = Map.of(
                "A", List.of("NON_EXISTENT_TASK")
        );

        ValidationException ex = assertThrows(ValidationException.class,
                () -> DagValidator.validate(taskNames, deps));

        assertThat(ex.getMessage()).contains("Task 'A' depends on unknown task 'NON_EXISTENT_TASK'");
    }

    @Test
    @DisplayName("Duplicate task names rejected with descriptive error")
    void duplicateTaskNamesRejected() {
        List<String> taskNames = List.of("A", "B", "A");
        Map<String, List<String>> deps = Collections.emptyMap();

        ValidationException ex = assertThrows(ValidationException.class,
                () -> DagValidator.validate(taskNames, deps));

        assertThat(ex.getMessage()).contains("Duplicate task name: A");
    }

    @Test
    @DisplayName("Empty or null task list rejected with descriptive error")
    void emptyOrNullTaskListRejected() {
        assertThrows(ValidationException.class, () -> DagValidator.validate(null, Collections.emptyMap()));
        assertThrows(ValidationException.class, () -> DagValidator.validate(Collections.emptyList(), Collections.emptyMap()));
    }
}
