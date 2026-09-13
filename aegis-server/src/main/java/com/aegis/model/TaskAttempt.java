package com.aegis.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.springframework.data.annotation.Id;
import org.springframework.data.relational.core.mapping.Column;
import org.springframework.data.relational.core.mapping.Table;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@Table("task_attempts")
public class TaskAttempt {
    @Id
    private UUID id;
    @Column("task_id")
    private UUID taskId;
    @Column("worker_id")
    private UUID workerId;
    @Column("attempt_number")
    private int attemptNumber;
    private String status;
    @Column("started_at")
    private Instant startedAt;
    @Column("completed_at")
    private Instant completedAt;
    private Map<String, Object> result;
    @Column("error_message")
    private String errorMessage;
}
