package com.aegis.repository;

import com.aegis.model.IdempotencyKey;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@Testcontainers
class IdempotencyRepositoryTest {

    @Container
    @SuppressWarnings("resource")
    static final PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("aegis")
            .withUsername("aegis")
            .withPassword("aegis");

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", () -> postgres.getJdbcUrl() + "&stringtype=unspecified");
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        registry.add("spring.flyway.enabled", () -> "true");
        registry.add("spring.flyway.locations", () -> "classpath:db/migration");
    }

    @Autowired
    private IdempotencyRepository idempotencyRepository;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @BeforeEach
    void setUp() {
        jdbcTemplate.execute("DELETE FROM idempotency_keys");
    }

    @Test
    @DisplayName("Should save and find idempotency key with response data")
    void shouldSaveAndFindByKey() {
        UUID taskId = UUID.randomUUID();
        Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);

        IdempotencyKey key = IdempotencyKey.builder()
                .key("payment-req-12345")
                .taskId(taskId)
                .responseData(Map.of("status", "SUCCESS", "txId", "TX-9988"))
                .createdAt(now)
                .expiresAt(now.plus(1, ChronoUnit.HOURS))
                .build();

        IdempotencyKey saved = idempotencyRepository.save(key);
        assertThat(saved.getId()).isNotNull();

        Optional<IdempotencyKey> found = idempotencyRepository.findByKey("payment-req-12345");
        assertThat(found).isPresent();
        assertThat(found.get().getKey()).isEqualTo("payment-req-12345");
        assertThat(found.get().getTaskId()).isEqualTo(taskId);
        assertThat(found.get().getResponseData()).containsEntry("status", "SUCCESS");
        assertThat(found.get().getResponseData()).containsEntry("txId", "TX-9988");

        Optional<IdempotencyKey> notFound = idempotencyRepository.findByKey("non-existent-key");
        assertThat(notFound).isEmpty();
    }

    @Test
    @DisplayName("Should delete only expired keys")
    void shouldDeleteExpiredKeys() {
        Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);

        // Active key: expires 1 hour from now
        idempotencyRepository.save(IdempotencyKey.builder()
                .key("active-key")
                .taskId(UUID.randomUUID())
                .responseData(Map.of())
                .createdAt(now)
                .expiresAt(now.plus(1, ChronoUnit.HOURS))
                .build());

        // Expired key: expired 10 minutes ago
        idempotencyRepository.save(IdempotencyKey.builder()
                .key("expired-key-1")
                .taskId(UUID.randomUUID())
                .responseData(Map.of())
                .createdAt(now.minus(1, ChronoUnit.HOURS))
                .expiresAt(now.minus(10, ChronoUnit.MINUTES))
                .build());

        // Expired key: expired 1 minute ago
        idempotencyRepository.save(IdempotencyKey.builder()
                .key("expired-key-2")
                .taskId(UUID.randomUUID())
                .responseData(Map.of())
                .createdAt(now.minus(1, ChronoUnit.HOURS))
                .expiresAt(now.minus(1, ChronoUnit.MINUTES))
                .build());

        int deletedCount = idempotencyRepository.deleteExpired();
        assertThat(deletedCount).isEqualTo(2);

        assertThat(idempotencyRepository.findByKey("active-key")).isPresent();
        assertThat(idempotencyRepository.findByKey("expired-key-1")).isEmpty();
        assertThat(idempotencyRepository.findByKey("expired-key-2")).isEmpty();
    }
}
