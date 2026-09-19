package com.aegis.service;

import com.aegis.dto.response.IdempotencyResponse;
import com.aegis.exception.NotFoundException;
import com.aegis.exception.ValidationException;
import com.aegis.model.IdempotencyKey;
import com.aegis.repository.IdempotencyRepository;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class IdempotencyService {

    public static final Duration DEFAULT_TTL = Duration.ofHours(24);

    private final IdempotencyRepository idempotencyRepository;
    private final JdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;

    @Transactional
    public IdempotencyKey saveKey(String key, UUID taskId, Map<String, Object> result, Duration ttl) {
        if (key == null || key.isBlank()) {
            throw new ValidationException("Idempotency key must not be null or blank");
        }

        Duration effectiveTtl = (ttl != null && !ttl.isNegative() && !ttl.isZero()) ? ttl : DEFAULT_TTL;
        long ttlSeconds = effectiveTtl.toSeconds();
        UUID effectiveTaskId = (taskId != null) ? taskId : UUID.randomUUID();

        String jsonResult;
        try {
            jsonResult = objectMapper.writeValueAsString(result != null ? result : Collections.emptyMap());
        } catch (JsonProcessingException e) {
            throw new ValidationException("Failed to serialize idempotency result", List.of(e.getMessage()));
        }

        String sql = """
            INSERT INTO idempotency_keys (id, idempotency_key, task_id, response_data, created_at, expires_at)
            VALUES (gen_random_uuid(), ?, ?, ?::jsonb, NOW(), NOW() + (? || ' seconds')::INTERVAL)
            ON CONFLICT (idempotency_key) DO UPDATE SET
                task_id = EXCLUDED.task_id,
                response_data = EXCLUDED.response_data,
                created_at = EXCLUDED.created_at,
                expires_at = EXCLUDED.expires_at
            RETURNING *
            """;

        jdbcTemplate.update(
                """
                INSERT INTO idempotency_keys (id, idempotency_key, task_id, response_data, created_at, expires_at)
                VALUES (gen_random_uuid(), ?, ?, ?::jsonb, NOW(), NOW() + (? || ' seconds')::INTERVAL)
                ON CONFLICT (idempotency_key) DO UPDATE SET
                    task_id = EXCLUDED.task_id,
                    response_data = EXCLUDED.response_data,
                    created_at = EXCLUDED.created_at,
                    expires_at = EXCLUDED.expires_at
                """,
                key, effectiveTaskId, jsonResult, ttlSeconds
        );

        log.debug("Saved idempotency key '{}' for task {} with TTL {}s", key, effectiveTaskId, ttlSeconds);
        return idempotencyRepository.findByKey(key).orElseThrow();
    }

    @Transactional(readOnly = true)
    public Optional<IdempotencyKey> findValidKey(String key) {
        if (key == null || key.isBlank()) {
            return Optional.empty();
        }

        return idempotencyRepository.findByKey(key)
                .filter(entry -> entry.getExpiresAt() != null && entry.getExpiresAt().isAfter(Instant.now()));
    }

    @Transactional(readOnly = true)
    public IdempotencyResponse getKey(String key) {
        IdempotencyKey entry = findValidKey(key)
                .orElseThrow(() -> new NotFoundException("Idempotency key not found or expired: " + key));
        return toResponse(entry);
    }

    @Transactional
    public int cleanupExpired() {
        return idempotencyRepository.deleteExpired();
    }

    public IdempotencyResponse toResponse(IdempotencyKey entry) {
        return new IdempotencyResponse(
                entry.getKey(),
                entry.getTaskId(),
                entry.getResponseData(),
                entry.getCreatedAt(),
                entry.getExpiresAt()
        );
    }
}
