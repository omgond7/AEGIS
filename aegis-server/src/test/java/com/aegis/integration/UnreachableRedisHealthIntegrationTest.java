package com.aegis.integration;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Validates real unreachable dependency behavior against /actuator/health
 * and /api/v1/health/ready without affecting the shared Testcontainers Redis in other tests.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "spring.data.redis.host=127.0.0.1",
        "spring.data.redis.port=59998",
        "spring.data.redis.timeout=200ms"
})
@AutoConfigureObservability
public class UnreachableRedisHealthIntegrationTest {

    @SuppressWarnings("resource")
    protected static final PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("aegis")
            .withUsername("aegis")
            .withPassword("aegis");

    static {
        postgres.start();
    }

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", () -> postgres.getJdbcUrl() + "&stringtype=unspecified");
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        registry.add("spring.flyway.enabled", () -> "true");
        registry.add("spring.flyway.locations", () -> "classpath:db/migration");
        registry.add("spring.data.redis.host", () -> "127.0.0.1");
        registry.add("spring.data.redis.port", () -> 59998);
    }

    @LocalServerPort
    private int port;

    @Autowired
    private TestRestTemplate testRestTemplate;

    @Test
    @DisplayName("AC2: /actuator/health and /api/v1/health/ready return 503 and DOWN when Redis is unreachable")
    void returnsDownAnd503WhenRedisUnreachable() {
        String baseUrl = "http://localhost:" + port;

        // 1. Actuator health returns 503 DOWN
        ResponseEntity<String> actuatorResp = testRestTemplate.getForEntity(baseUrl + "/actuator/health", String.class);
        assertThat(actuatorResp.getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        assertThat(actuatorResp.getBody()).contains("\"status\":\"DOWN\"");
        assertThat(actuatorResp.getBody()).contains("\"redis\"");

        // 2. /api/v1/health/ready returns 503 DOWN
        ResponseEntity<String> readyResp = testRestTemplate.getForEntity(baseUrl + "/api/v1/health/ready", String.class);
        assertThat(readyResp.getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        assertThat(readyResp.getBody()).contains("\"status\":\"DOWN\"");
        assertThat(readyResp.getBody()).contains("\"redis\":\"down\"");
        assertThat(readyResp.getBody()).contains("\"postgres\":\"ok\"");
    }
}
