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
@Table("idempotency_keys")
public class IdempotencyKey {
    @Id
    private UUID id;
    @Column("idempotency_key")
    private String key;
    @Column("task_id")
    private UUID taskId;
    @Column("response_data")
    private Map<String, Object> responseData;
    @Column("created_at")
    private Instant createdAt;
    @Column("expires_at")
    private Instant expiresAt;
}
