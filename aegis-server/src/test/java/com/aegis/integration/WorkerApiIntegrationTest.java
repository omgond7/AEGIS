package com.aegis.integration;

import com.aegis.dto.response.WorkerResponse;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.*;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class WorkerApiIntegrationTest extends BaseIntegrationTest {

    @Test
    @DisplayName("Worker registration -> 201 Created with database record")
    void shouldRegisterWorker() {
        String requestJson = """
            {
              "name": "worker-node-1",
              "capabilities": ["STANDARD", "BATCH"],
              "max_concurrency": 16
            }
            """;

        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        HttpEntity<String> entity = new HttpEntity<>(requestJson, headers);

        ResponseEntity<WorkerResponse> response = restTemplate.postForEntity(
                baseUrl("/api/v1/workers/register"), entity, WorkerResponse.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        WorkerResponse worker = response.getBody();
        assertThat(worker).isNotNull();
        assertThat(worker.id()).isNotNull();
        assertThat(worker.name()).isEqualTo("worker-node-1");
        assertThat(worker.maxConcurrency()).isEqualTo(16);
        assertThat(worker.capabilities()).containsExactlyInAnyOrder("STANDARD", "BATCH");

        Integer count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM workers WHERE id = ?", Integer.class, worker.id());
        assertThat(count).isEqualTo(1);
    }

    @Test
    @DisplayName("Worker heartbeat -> 200 OK and updates last_heartbeat_at")
    void shouldHeartbeatAndUpdateTimestamp() {
        String regJson = """
            {"name": "worker-hb", "max_concurrency": 4}
            """;
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);

        ResponseEntity<WorkerResponse> regResp = restTemplate.postForEntity(
                baseUrl("/api/v1/workers/register"), new HttpEntity<>(regJson, headers), WorkerResponse.class);
        UUID workerId = regResp.getBody().id();

        ResponseEntity<WorkerResponse> hbResp = restTemplate.postForEntity(
                baseUrl("/api/v1/workers/" + workerId + "/heartbeat"), null, WorkerResponse.class);

        assertThat(hbResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        Instant dbHeartbeat = jdbcTemplate.queryForObject(
                "SELECT last_heartbeat_at FROM workers WHERE id = ?", Instant.class, workerId);
        assertThat(dbHeartbeat).isNotNull();
    }

    @Test
    @DisplayName("Worker deregistration -> 204 No Content and removes database record")
    void shouldDeregisterWorker() {
        String regJson = """
            {"name": "worker-dereg", "max_concurrency": 2}
            """;
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);

        ResponseEntity<WorkerResponse> regResp = restTemplate.postForEntity(
                baseUrl("/api/v1/workers/register"), new HttpEntity<>(regJson, headers), WorkerResponse.class);
        UUID workerId = regResp.getBody().id();

        ResponseEntity<Void> deleteResp = restTemplate.exchange(
                baseUrl("/api/v1/workers/" + workerId), HttpMethod.DELETE, null, Void.class);

        assertThat(deleteResp.getStatusCode()).isEqualTo(HttpStatus.NO_CONTENT);

        Integer count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM workers WHERE id = ?", Integer.class, workerId);
        assertThat(count).isEqualTo(0);
    }

    @Test
    @DisplayName("List workers -> returns active registered workers")
    void shouldListWorkers() {
        String reg1 = """
            {"name": "w-1", "max_concurrency": 5}
            """;
        String reg2 = """
            {"name": "w-2", "max_concurrency": 10}
            """;
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);

        restTemplate.postForEntity(baseUrl("/api/v1/workers/register"), new HttpEntity<>(reg1, headers), WorkerResponse.class);
        restTemplate.postForEntity(baseUrl("/api/v1/workers/register"), new HttpEntity<>(reg2, headers), WorkerResponse.class);

        ResponseEntity<List<WorkerResponse>> listResp = restTemplate.exchange(
                baseUrl("/api/v1/workers"),
                HttpMethod.GET,
                null,
                new ParameterizedTypeReference<>() {});

        assertThat(listResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(listResp.getBody()).hasSize(2);
    }
}
