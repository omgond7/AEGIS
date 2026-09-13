package com.aegis.model;

import com.aegis.model.enums.WorkerStatus;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.springframework.data.annotation.Id;
import org.springframework.data.relational.core.mapping.Column;
import org.springframework.data.relational.core.mapping.Table;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@Table("workers")
public class Worker {
    @Id
    private UUID id;
    private String name;
    private WorkerStatus status;
    @Column("capabilities")
    private List<String> capabilities;
    @Column("max_concurrency")
    private int maxConcurrency;
    @Column("current_tasks")
    private int currentTasks;
    @Column("registered_at")
    private Instant registeredAt;
    @Column("last_heartbeat_at")
    private Instant lastHeartbeatAt;
}
