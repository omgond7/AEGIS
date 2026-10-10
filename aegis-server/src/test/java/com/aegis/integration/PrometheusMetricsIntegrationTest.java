package com.aegis.integration;

import com.aegis.metrics.AegisMetrics;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

@AutoConfigureObservability
class PrometheusMetricsIntegrationTest extends BaseIntegrationTest {

    @Autowired
    private AegisMetrics aegisMetrics;

    @Test
    @DisplayName("AC1: GET /actuator/prometheus returns Prometheus text format")
    void getActuatorPrometheusReturnsPrometheusFormat() {
        ResponseEntity<String> response = restTemplate.getForEntity(baseUrl("/actuator/prometheus"), String.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getBody()).isNotNull();
        assertThat(response.getHeaders().getContentType()).isNotNull();
        // Standard prometheus text format contains HELP and TYPE declarations
        assertThat(response.getBody()).contains("# TYPE");
    }

    @Test
    @DisplayName("Blueprint Parity: GET /metrics returns Prometheus scrape output")
    void getMetricsEndpointReturnsPrometheusScrape() {
        ResponseEntity<String> response = restTemplate.getForEntity(baseUrl("/metrics"), String.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getBody()).isNotNull();
        assertThat(response.getBody()).contains("# TYPE");
    }

    @Test
    @DisplayName("AC2: Core AEGIS metrics appear in scrape output after operations")
    void customAegisMetricsAppearAfterOperations() {
        // Exercise metric recordings across all categories
        aegisMetrics.recordTaskClaimed();
        aegisMetrics.recordTaskCompleted();
        aegisMetrics.recordTaskFailed();
        aegisMetrics.recordLeaseExpiration(2);
        aegisMetrics.recordDeadLetter();
        aegisMetrics.setQueueDepth(12);
        aegisMetrics.setActiveWorkers(4);
        aegisMetrics.recordClaimLatency(Duration.ofMillis(45));
        aegisMetrics.recordExecutionDuration(Duration.ofMillis(250));
        aegisMetrics.recordHeartbeatRenewal();
        aegisMetrics.recordRetry();
        aegisMetrics.recordRateLimitRejection("orders-workflow");

        // Scrape both /actuator/prometheus and /metrics
        ResponseEntity<String> actuatorResponse = restTemplate.getForEntity(baseUrl("/actuator/prometheus"), String.class);
        assertThat(actuatorResponse.getStatusCode()).isEqualTo(HttpStatus.OK);
        String body = actuatorResponse.getBody();
        assertThat(body).isNotNull();

        // Verify all 12 metric names appear in the scrape output
        assertThat(body).contains("aegis_tasks_claimed");
        assertThat(body).contains("aegis_tasks_completed");
        assertThat(body).contains("aegis_tasks_failed");
        assertThat(body).contains("aegis_lease_expirations");
        assertThat(body).contains("aegis_dead_letter_total");
        assertThat(body).contains("aegis_tasks_queue_depth");
        assertThat(body).contains("aegis_workers_active");
        assertThat(body).contains("aegis_task_claim_duration_seconds");
        assertThat(body).contains("aegis_task_execution_duration_seconds");
        assertThat(body).contains("aegis_heartbeat_renewals");
        assertThat(body).contains("aegis_retries_total");
        assertThat(body).contains("aegis_rate_limit_rejections");
        assertThat(body).contains("key=\"orders-workflow\"");

        // Also check /metrics endpoint output contains the same
        ResponseEntity<String> metricsEndpointResponse = restTemplate.getForEntity(baseUrl("/metrics"), String.class);
        assertThat(metricsEndpointResponse.getStatusCode()).isEqualTo(HttpStatus.OK);
        String metricsBody = metricsEndpointResponse.getBody();
        assertThat(metricsBody).isNotNull();
        assertThat(metricsBody).contains("aegis_tasks_claimed");
        assertThat(metricsBody).contains("aegis_workers_active");
    }
}
