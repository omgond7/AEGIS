package com.aegis.integration;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;

import static org.assertj.core.api.Assertions.assertThat;

class DashboardFrontendIntegrationTest extends BaseIntegrationTest {

    @Test
    @DisplayName("AC1: Dashboard loads at /dashboard/ with valid HTML, title, and metadata")
    void dashboardLoadsAtDashboardPath() {
        ResponseEntity<String> response = restTemplate.getForEntity(baseUrl("/dashboard/"), String.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getHeaders().getContentType()).isNotNull();
        assertThat(response.getHeaders().getContentType().includes(MediaType.TEXT_HTML)).isTrue();

        String body = response.getBody();
        assertThat(body).isNotNull();
        assertThat(body).contains("AEGIS — Distributed Task Orchestration Console");
        assertThat(body).contains("id=\"overview-cards\"");
        assertThat(body).contains("id=\"chart-queue-card\"");
        assertThat(body).contains("id=\"chart-status-card\"");
        assertThat(body).contains("id=\"worker-table\"");
        assertThat(body).contains("id=\"timeline-section\"");
        assertThat(body).contains("style.css");
        assertThat(body).contains("app.js");
        assertThat(body).contains("chart.umd.min.js");
    }

    @Test
    @DisplayName("AC1: Dashboard without trailing slash /dashboard redirects or serves index.html")
    void dashboardWithoutTrailingSlashResolves() {
        ResponseEntity<String> response = restTemplate.getForEntity(baseUrl("/dashboard"), String.class);

        // Can either redirect (302) to /dashboard/ or serve 200 OK
        assertThat(response.getStatusCode().is2xxSuccessful() || response.getStatusCode().is3xxRedirection()).isTrue();
        if (response.getStatusCode().is3xxRedirection()) {
            assertThat(response.getHeaders().getLocation()).isNotNull();
            assertThat(response.getHeaders().getLocation().getPath()).isEqualTo("/dashboard/");
        } else {
            assertThat(response.getBody()).contains("AEGIS");
        }
    }

    @Test
    @DisplayName("AC1: Static asset style.css loads with CSS content-type")
    void staticStylesheetLoads() {
        ResponseEntity<String> response = restTemplate.getForEntity(baseUrl("/dashboard/style.css"), String.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getHeaders().getContentType()).isNotNull();
        assertThat(response.getHeaders().getContentType().toString()).contains("text/css");

        String body = response.getBody();
        assertThat(body).isNotNull();
        assertThat(body).contains("--bg-base");
        assertThat(body).contains("AEGIS Dashboard Modern Design System");
    }

    @Test
    @DisplayName("AC2 & AC3: Static asset app.js loads with 5-second polling interval and API routes")
    void staticAppScriptLoads() {
        ResponseEntity<String> response = restTemplate.getForEntity(baseUrl("/dashboard/app.js"), String.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getHeaders().getContentType()).isNotNull();
        assertThat(response.getHeaders().getContentType().toString()).contains("javascript");

        String body = response.getBody();
        assertThat(body).isNotNull();
        // AC3: Auto-refreshes every 5 seconds
        assertThat(body).contains("REFRESH_INTERVAL_MS = 5000");
        // AC2: Shows real data from APIs
        assertThat(body).contains("/api/v1/dashboard/stats");
        assertThat(body).contains("/api/v1/dashboard/workers");
        assertThat(body).contains("/api/v1/dashboard/queue");
        assertThat(body).contains("/api/v1/dashboard/timeline");
        assertThat(body).contains("/api/v1/health/ready");
    }
}
