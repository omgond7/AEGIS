package com.aegis.model;

import com.aegis.model.enums.TaskStatus;
import com.aegis.model.enums.TaskType;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.springframework.data.annotation.Id;
import org.springframework.data.annotation.Transient;
import org.springframework.data.relational.core.mapping.Column;
import org.springframework.data.relational.core.mapping.Table;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@Table("tasks")
public class Task {
    @Id
    private UUID id;
    @Column("workflow_id")
    private UUID workflowId;
    private String name;
    private TaskType type;
    private TaskStatus status;
    private int priority;
    private Map<String, Object> payload;
    private Map<String, Object> result;

    // Execution configuration
    @Column("max_retries")
    private int maxRetries;
    @Column("retry_count")
    private int retryCount;
    @Column("retry_backoff_base_seconds")
    private int retryBackoffBaseSeconds;
    @Column("timeout_seconds")
    private int timeoutSeconds;
    @Column("heartbeat_timeout_seconds")
    private int heartbeatTimeoutSeconds;

    // Lease management
    @Column("worker_id")
    private UUID workerId;
    @Column("lease_id")
    private UUID leaseId;
    @Column("lease_expires_at")
    private Instant leaseExpiresAt;
    @Column("lease_version")
    private int leaseVersion;

    // Rate limiting
    @Column("rate_limit_key")
    private String rateLimitKey;
    @Column("rate_limit_per_second")
    private Integer rateLimitPerSecond;

    // Idempotency
    @Column("idempotency_key")
    private String idempotencyKey;

    // Timestamps
    @Column("created_at")
    private Instant createdAt;
    @Column("updated_at")
    private Instant updatedAt;
    @Column("queued_at")
    private Instant queuedAt;
    @Column("started_at")
    private Instant startedAt;
    @Column("completed_at")
    private Instant completedAt;

    @Column("error_message")
    private String errorMessage;

    @org.springframework.data.annotation.Version
    private Integer version;

    // Transient fields (not in database, populated on read)
    @Transient
    private List<UUID> dependsOn;
}
