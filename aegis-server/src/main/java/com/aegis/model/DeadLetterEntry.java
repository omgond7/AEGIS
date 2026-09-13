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
@Table("dead_letter_queue")
public class DeadLetterEntry {
    @Id
    private UUID id;
    @Column("task_id")
    private UUID taskId;
    @Column("workflow_id")
    private UUID workflowId;
    @Column("task_name")
    private String taskName;
    private String reason;
    @Column("last_error")
    private String lastError;
    @Column("total_attempts")
    private int totalAttempts;
    @Column("original_payload")
    private Map<String, Object> originalPayload;
    @Column("dead_lettered_at")
    private Instant deadLetteredAt;
}
