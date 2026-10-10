package com.aegis.controller;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * REST controller exposing basic liveness and dependency readiness endpoints.
 * /api/v1/health       - Basic liveness (server is running)
 * /api/v1/health/ready - Dependency readiness (PostgreSQL: SELECT 1, Redis: PING)
 */
@RestController
public class HealthController {

    private static final Logger log = LoggerFactory.getLogger(HealthController.class);

    private final JdbcTemplate jdbcTemplate;
    private final RedisConnectionFactory redisConnectionFactory;

    @Autowired
    public HealthController(
            @Autowired(required = false) JdbcTemplate jdbcTemplate,
            @Autowired(required = false) RedisConnectionFactory redisConnectionFactory) {
        this.jdbcTemplate = jdbcTemplate;
        this.redisConnectionFactory = redisConnectionFactory;
    }

    @GetMapping("/api/v1/health")
    public ResponseEntity<Map<String, Object>> health() {
        log.info("Handling liveness health check request");
        return ResponseEntity.ok(Map.of(
                "status", "healthy",
                "service", "aegis-server",
                "version", "1.0.0"
        ));
    }

    @GetMapping("/api/v1/health/ready")
    public ResponseEntity<Map<String, Object>> ready() {
        Map<String, Object> details = new LinkedHashMap<>();
        boolean allHealthy = true;

        // Check PostgreSQL readiness: SELECT 1
        boolean postgresOk = checkPostgres();
        details.put("postgres", postgresOk ? "ok" : "down");
        if (!postgresOk) {
            allHealthy = false;
        }

        // Check Redis readiness: PING
        boolean redisOk = checkRedis();
        details.put("redis", redisOk ? "ok" : "down");
        if (!redisOk) {
            allHealthy = false;
        }

        details.put("status", allHealthy ? "UP" : "DOWN");

        if (allHealthy) {
            return ResponseEntity.ok(details);
        } else {
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).body(details);
        }
    }

    private boolean checkPostgres() {
        if (jdbcTemplate == null) {
            return false;
        }
        try {
            Integer result = jdbcTemplate.queryForObject("SELECT 1", Integer.class);
            return result != null && result == 1;
        } catch (Exception e) {
            log.warn("PostgreSQL health check failed: {}", e.getMessage());
            return false;
        }
    }

    private boolean checkRedis() {
        if (redisConnectionFactory == null) {
            return false;
        }
        try (RedisConnection connection = redisConnectionFactory.getConnection()) {
            String ping = connection.ping();
            return "PONG".equalsIgnoreCase(ping);
        } catch (Exception e) {
            log.warn("Redis health check failed: {}", e.getMessage());
            return false;
        }
    }
}
