package com.aegis.model;

import com.aegis.model.enums.WorkflowStatus;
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
@Table("workflows")
public class Workflow {
    @Id
    private UUID id;
    private String name;
    private String description;
    private WorkflowStatus status;
    private int priority;
    private Map<String, Object> metadata;

    @Column("created_at")
    private Instant createdAt;
    @Column("updated_at")
    private Instant updatedAt;
    @Column("started_at")
    private Instant startedAt;
    @Column("completed_at")
    private Instant completedAt;

    @org.springframework.data.annotation.Version
    private Integer version;
}
