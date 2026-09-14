package com.aegis.validation;

import com.aegis.dto.request.CreateTaskRequest;
import com.aegis.dto.request.CreateWorkflowRequest;
import jakarta.validation.ConstraintValidator;
import jakarta.validation.ConstraintValidatorContext;

import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

public class WorkflowValidator implements ConstraintValidator<WorkflowValid, CreateWorkflowRequest> {

    @Override
    public boolean isValid(CreateWorkflowRequest request, ConstraintValidatorContext context) {
        if (request == null || request.tasks() == null || request.tasks().isEmpty()) {
            return true; // Let @NotNull, @NotEmpty handle empty task collection
        }

        boolean valid = true;
        context.disableDefaultConstraintViolation();

        // 1. Check duplicate task names
        Set<String> seenNames = new HashSet<>();
        Set<String> duplicateNames = new LinkedHashSet<>();
        for (CreateTaskRequest task : request.tasks()) {
            if (task.name() != null && !task.name().isBlank()) {
                if (!seenNames.add(task.name())) {
                    duplicateNames.add(task.name());
                }
            }
        }

        if (!duplicateNames.isEmpty()) {
            context.buildConstraintViolationWithTemplate("Task names must be unique within workflow")
                    .addConstraintViolation();
            for (String dup : duplicateNames) {
                context.buildConstraintViolationWithTemplate("Duplicate task name: " + dup)
                        .addConstraintViolation();
            }
            valid = false;
        }

        // 2. Check self-dependencies and unknown dependency references
        boolean hasDepErrorHeader = false;
        List<CreateTaskRequest> tasksWithDeps = request.tasks().stream()
                .filter(t -> t.dependsOn() != null && !t.dependsOn().isEmpty())
                .toList();

        for (CreateTaskRequest task : tasksWithDeps) {
            String taskName = task.name();
            for (String dep : task.dependsOn()) {
                if (dep == null || dep.isBlank()) {
                    continue;
                }
                if (dep.equals(taskName)) {
                    if (!hasDepErrorHeader) {
                        context.buildConstraintViolationWithTemplate("Invalid task dependency")
                                .addConstraintViolation();
                        hasDepErrorHeader = true;
                    }
                    context.buildConstraintViolationWithTemplate("Task '" + taskName + "' cannot depend on itself")
                            .addConstraintViolation();
                    valid = false;
                } else if (!seenNames.contains(dep)) {
                    if (!hasDepErrorHeader) {
                        context.buildConstraintViolationWithTemplate("Invalid task dependency")
                                .addConstraintViolation();
                        hasDepErrorHeader = true;
                    }
                    context.buildConstraintViolationWithTemplate("Task '" + taskName + "' depends on unknown task '" + dep + "'")
                            .addConstraintViolation();
                    valid = false;
                }
            }
        }

        return valid;
    }
}
