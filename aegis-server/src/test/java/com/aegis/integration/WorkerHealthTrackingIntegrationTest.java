package com.aegis.integration;

import com.aegis.dto.request.RegisterWorkerRequest;
import com.aegis.dto.response.WorkerResponse;
import com.aegis.engine.MonitorEngine;
import com.aegis.model.enums.WorkerStatus;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.*;

import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class WorkerHealthTrackingIntegrationTest extends BaseIntegrationTest {

    @Autowired
    private MonitorEngine monitorEngine;

    private WorkerResponse registerWorker(String name, int concurrency) {
        RegisterWorkerRequest request = new RegisterWorkerRequest(name, List.of("STANDARD"), concurrency);
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        HttpEntity<RegisterWorkerRequest> entity = new HttpEntity<>(request, headers);

        ResponseEntity<WorkerResponse> response = restTemplate.postForEntity(
                baseUrl("/api/v1/workers/register"), entity, WorkerResponse.class);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        return response.getBody();
    }

    @Test
    @DisplayName("Worker missing heartbeat > threshold transitions to OFFLINE while healthy worker remains ACTIVE")
    void workerMissingHeartbeatTransitionsToOffline() {
        WorkerResponse workerA = registerWorker("stale-worker-1", 4);
        WorkerResponse workerB = registerWorker("healthy-worker-1", 4);

        // Make Worker A stale (> 60s threshold, e.g. 90 seconds ago)
        jdbcTemplate.update("""
            UPDATE workers
            SET last_heartbeat_at = NOW() - INTERVAL '90 seconds'
            WHERE id = ?
            """, workerA.id());

        // Worker B has fresh heartbeat (NOW())
        jdbcTemplate.update("""
            UPDATE workers
            SET last_heartbeat_at = NOW()
            WHERE id = ?
            """, workerB.id());

        // Trigger monitor sweep
        int markedOffline = monitorEngine.markStaleWorkersOffline();
        assertThat(markedOffline).isGreaterThanOrEqualTo(1);

        // Verify Worker A is now OFFLINE
        ResponseEntity<WorkerResponse> respA = restTemplate.getForEntity(
                baseUrl("/api/v1/workers/" + workerA.id()), WorkerResponse.class);
        assertThat(respA.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(respA.getBody()).isNotNull();
        assertThat(respA.getBody().status()).isEqualTo(WorkerStatus.OFFLINE.name());

        // Verify Worker B is still ACTIVE
        ResponseEntity<WorkerResponse> respB = restTemplate.getForEntity(
                baseUrl("/api/v1/workers/" + workerB.id()), WorkerResponse.class);
        assertThat(respB.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(respB.getBody()).isNotNull();
        assertThat(respB.getBody().status()).isEqualTo(WorkerStatus.ACTIVE.name());
    }

    @Test
    @DisplayName("OFFLINE workers are visible in API and filterable by status")
    void offlineWorkersVisibleInApiAndFilterable() {
        WorkerResponse workerA = registerWorker("visible-stale-worker", 2);
        WorkerResponse workerB = registerWorker("visible-active-worker", 2);

        // Transition workerA to OFFLINE
        jdbcTemplate.update("UPDATE workers SET status = 'OFFLINE', last_heartbeat_at = NOW() - INTERVAL '120 seconds' WHERE id = ?", workerA.id());

        // 1. GET /api/v1/workers includes both ACTIVE and OFFLINE
        ResponseEntity<List<WorkerResponse>> allWorkersResp = restTemplate.exchange(
                baseUrl("/api/v1/workers"),
                HttpMethod.GET,
                null,
                new ParameterizedTypeReference<>() {});
        assertThat(allWorkersResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        List<WorkerResponse> allWorkers = allWorkersResp.getBody();
        assertThat(allWorkers).isNotNull();
        assertThat(allWorkers.stream().anyMatch(w -> w.id().equals(workerA.id()) && "OFFLINE".equals(w.status()))).isTrue();
        assertThat(allWorkers.stream().anyMatch(w -> w.id().equals(workerB.id()) && "ACTIVE".equals(w.status()))).isTrue();

        // 2. GET /api/v1/workers?status=OFFLINE returns only OFFLINE workers
        ResponseEntity<List<WorkerResponse>> offlineResp = restTemplate.exchange(
                baseUrl("/api/v1/workers?status=OFFLINE"),
                HttpMethod.GET,
                null,
                new ParameterizedTypeReference<>() {});
        assertThat(offlineResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        List<WorkerResponse> offlineWorkers = offlineResp.getBody();
        assertThat(offlineWorkers).isNotNull();
        assertThat(offlineWorkers.stream().allMatch(w -> "OFFLINE".equals(w.status()))).isTrue();
        assertThat(offlineWorkers.stream().anyMatch(w -> w.id().equals(workerA.id()))).isTrue();
        assertThat(offlineWorkers.stream().noneMatch(w -> w.id().equals(workerB.id()))).isTrue();

        // 3. GET /api/v1/workers?status=ACTIVE returns only ACTIVE workers
        ResponseEntity<List<WorkerResponse>> activeResp = restTemplate.exchange(
                baseUrl("/api/v1/workers?status=ACTIVE"),
                HttpMethod.GET,
                null,
                new ParameterizedTypeReference<>() {});
        assertThat(activeResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        List<WorkerResponse> activeWorkers = activeResp.getBody();
        assertThat(activeWorkers).isNotNull();
        assertThat(activeWorkers.stream().allMatch(w -> "ACTIVE".equals(w.status()))).isTrue();
        assertThat(activeWorkers.stream().anyMatch(w -> w.id().equals(workerB.id()))).isTrue();
        assertThat(activeWorkers.stream().noneMatch(w -> w.id().equals(workerA.id()))).isTrue();

        // 4. GET /api/v1/workers/{id} returns OFFLINE worker
        ResponseEntity<WorkerResponse> singleResp = restTemplate.getForEntity(
                baseUrl("/api/v1/workers/" + workerA.id()), WorkerResponse.class);
        assertThat(singleResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(singleResp.getBody().status()).isEqualTo("OFFLINE");
    }

    @Test
    @DisplayName("Active heartbeat prevents OFFLINE marking during monitor sweep")
    void activeHeartbeatPreventsOfflineMarking() {
        WorkerResponse worker = registerWorker("active-hb-worker", 4);

        // Simulate aging heartbeat (e.g. 50s ago)
        jdbcTemplate.update("UPDATE workers SET last_heartbeat_at = NOW() - INTERVAL '50 seconds' WHERE id = ?", worker.id());

        // Send active heartbeat via API
        ResponseEntity<WorkerResponse> hbResp = restTemplate.postForEntity(
                baseUrl("/api/v1/workers/" + worker.id() + "/heartbeat"), null, WorkerResponse.class);
        assertThat(hbResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(hbResp.getBody().status()).isEqualTo("ACTIVE");

        // Run monitor sweep
        monitorEngine.markStaleWorkersOffline();

        // Verify worker remains ACTIVE
        ResponseEntity<WorkerResponse> checkResp = restTemplate.getForEntity(
                baseUrl("/api/v1/workers/" + worker.id()), WorkerResponse.class);
        assertThat(checkResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(checkResp.getBody().status()).isEqualTo("ACTIVE");
    }

    @Test
    @DisplayName("OFFLINE worker recovers to ACTIVE when heartbeat resumes")
    void offlineWorkerRecoversToActiveOnHeartbeat() {
        WorkerResponse worker = registerWorker("recovering-worker", 2);

        // Force worker to OFFLINE
        jdbcTemplate.update("""
            UPDATE workers
            SET status = 'OFFLINE', last_heartbeat_at = NOW() - INTERVAL '120 seconds'
            WHERE id = ?
            """, worker.id());

        // Verify it is OFFLINE
        ResponseEntity<WorkerResponse> preResp = restTemplate.getForEntity(
                baseUrl("/api/v1/workers/" + worker.id()), WorkerResponse.class);
        assertThat(preResp.getBody().status()).isEqualTo("OFFLINE");

        // Resumed heartbeat from worker
        ResponseEntity<WorkerResponse> hbResp = restTemplate.postForEntity(
                baseUrl("/api/v1/workers/" + worker.id() + "/heartbeat"), null, WorkerResponse.class);
        assertThat(hbResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(hbResp.getBody().status()).isEqualTo("ACTIVE");

        // Subsequent GET verification
        ResponseEntity<WorkerResponse> postResp = restTemplate.getForEntity(
                baseUrl("/api/v1/workers/" + worker.id()), WorkerResponse.class);
        assertThat(postResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(postResp.getBody().status()).isEqualTo("ACTIVE");

        // DB level verification
        String dbStatus = jdbcTemplate.queryForObject(
                "SELECT status FROM workers WHERE id = ?", String.class, worker.id());
        assertThat(dbStatus).isEqualTo("ACTIVE");
    }
}
