package com.aegis.integration;

import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthContributorRegistry;
import org.springframework.boot.actuate.health.HealthIndicator;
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

@AutoConfigureObservability
public class HealthCheckIntegrationTest extends BaseIntegrationTest {

    @Autowired
    private HealthContributorRegistry healthContributorRegistry;

    @Test
    @DisplayName("AC1: /actuator/health shows PostgreSQL and Redis status as UP with component details")
    void getActuatorHealthShowsPostgresAndRedisUp() throws Exception {
        ResponseEntity<String> response = restTemplate.getForEntity(baseUrl("/actuator/health"), String.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getBody()).isNotNull();

        JsonNode root = objectMapper.readTree(response.getBody());
        assertThat(root.get("status").asText()).isEqualTo("UP");

        JsonNode components = root.get("components");
        assertThat(components).isNotNull();

        // Verify PostgreSQL (db) indicator
        JsonNode db = components.get("db");
        assertThat(db).isNotNull();
        assertThat(db.get("status").asText()).isEqualTo("UP");
        assertThat(db.get("details").get("database").asText()).containsIgnoringCase("PostgreSQL");

        // Verify Redis indicator
        JsonNode redis = components.get("redis");
        assertThat(redis).isNotNull();
        assertThat(redis.get("status").asText()).isEqualTo("UP");
        assertThat(redis.get("details")).isNotNull();
    }

    @Test
    @DisplayName("Probes: /actuator/health/liveness and /actuator/health/readiness return UP")
    void getActuatorHealthProbesReturnUp() throws Exception {
        ResponseEntity<String> liveness = restTemplate.getForEntity(baseUrl("/actuator/health/liveness"), String.class);
        assertThat(liveness.getStatusCode()).isEqualTo(HttpStatus.OK);
        JsonNode livenessNode = objectMapper.readTree(liveness.getBody());
        assertThat(livenessNode.get("status").asText()).isEqualTo("UP");

        ResponseEntity<String> readiness = restTemplate.getForEntity(baseUrl("/actuator/health/readiness"), String.class);
        assertThat(readiness.getStatusCode()).isEqualTo(HttpStatus.OK);
        JsonNode readinessNode = objectMapper.readTree(readiness.getBody());
        assertThat(readinessNode.get("status").asText()).isEqualTo("UP");
    }

    @Test
    @DisplayName("Blueprint Parity: /api/v1/health and /api/v1/health/ready return 200 OK when dependencies healthy")
    void getApiV1HealthEndpointsReturnHealthy() throws Exception {
        // Liveness
        ResponseEntity<String> healthResp = restTemplate.getForEntity(baseUrl("/api/v1/health"), String.class);
        assertThat(healthResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        JsonNode healthNode = objectMapper.readTree(healthResp.getBody());
        assertThat(healthNode.get("status").asText()).isEqualTo("healthy");
        assertThat(healthNode.get("service").asText()).isEqualTo("aegis-server");

        // Dependency Readiness
        ResponseEntity<String> readyResp = restTemplate.getForEntity(baseUrl("/api/v1/health/ready"), String.class);
        assertThat(readyResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        JsonNode readyNode = objectMapper.readTree(readyResp.getBody());
        assertThat(readyNode.get("status").asText()).isEqualTo("UP");
        assertThat(readyNode.get("postgres").asText()).isEqualTo("ok");
        assertThat(readyNode.get("redis").asText()).isEqualTo("ok");
    }

    @Test
    @DisplayName("AC2: /actuator/health returns 503 and DOWN when a dependency contributor is DOWN")
    void getActuatorHealthReturns503WhenContributorDown() throws Exception {
        String testContributorName = "customOutageContributor";
        try {
            // Register a failed contributor
            healthContributorRegistry.registerContributor(testContributorName,
                    (HealthIndicator) () -> Health.down().withDetail("error", "Simulated dependency failure").build());

            ResponseEntity<String> response = restTemplate.getForEntity(baseUrl("/actuator/health"), String.class);

            assertThat(response.getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
            JsonNode root = objectMapper.readTree(response.getBody());
            assertThat(root.get("status").asText()).isEqualTo("DOWN");
            assertThat(root.get("components").get(testContributorName).get("status").asText()).isEqualTo("DOWN");
        } finally {
            // Unregister to restore clean state
            healthContributorRegistry.unregisterContributor(testContributorName);
        }

        // Verify restoration back to UP (200 OK)
        ResponseEntity<String> restoredResponse = restTemplate.getForEntity(baseUrl("/actuator/health"), String.class);
        assertThat(restoredResponse.getStatusCode()).isEqualTo(HttpStatus.OK);
        JsonNode restoredRoot = objectMapper.readTree(restoredResponse.getBody());
        assertThat(restoredRoot.get("status").asText()).isEqualTo("UP");
    }
}

