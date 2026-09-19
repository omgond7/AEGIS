package com.aegis.integration;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import java.time.Duration;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class RedisIntegrationTest extends BaseIntegrationTest {

    @Autowired
    private RedisConnectionFactory redisConnectionFactory;

    @Autowired
    private RedisTemplate<String, Object> redisTemplate;

    @Autowired
    private StringRedisTemplate stringRedisTemplate;

    @Test
    @DisplayName("AC1: Redis connection established on startup and pingable")
    void redisConnectionEstablishedOnStartup() {
        assertThat(redisConnectionFactory).isNotNull();
        try (RedisConnection connection = redisConnectionFactory.getConnection()) {
            assertThat(connection.isClosed()).isFalse();
            String pong = connection.ping();
            assertThat(pong).isEqualTo("PONG");
        }
    }

    @Test
    @DisplayName("AC2: RedisTemplate and StringRedisTemplate beans available with correct serialization and TTL")
    void redisTemplateBeansAvailableAndFunctional() {
        assertThat(redisTemplate).isNotNull();
        assertThat(stringRedisTemplate).isNotNull();

        // 1. Verify StringRedisTemplate read/write/increment/TTL
        String stringKey = "test:counter:" + System.nanoTime();
        stringRedisTemplate.opsForValue().set(stringKey, "100", Duration.ofMinutes(5));
        assertThat(stringRedisTemplate.opsForValue().get(stringKey)).isEqualTo("100");

        Long incremented = stringRedisTemplate.opsForValue().increment(stringKey, 5);
        assertThat(incremented).isEqualTo(105L);

        Long ttl = stringRedisTemplate.getExpire(stringKey);
        assertThat(ttl).isNotNull();
        assertThat(ttl).isGreaterThan(0L);

        stringRedisTemplate.delete(stringKey);
        assertThat(stringRedisTemplate.opsForValue().get(stringKey)).isNull();

        // 2. Verify RedisTemplate<String, Object> with complex JSON objects
        String objectKey = "test:object:" + System.nanoTime();
        Map<String, Object> payload = Map.of(
                "rateLimitKey", "payment-service",
                "maxPerSecond", 50,
                "enabled", true
        );

        redisTemplate.opsForValue().set(objectKey, payload, Duration.ofMinutes(5));
        Object retrieved = redisTemplate.opsForValue().get(objectKey);
        assertThat(retrieved).isNotNull();
        assertThat(retrieved).isInstanceOf(Map.class);

        @SuppressWarnings("unchecked")
        Map<String, Object> retrievedMap = (Map<String, Object>) retrieved;
        assertThat(retrievedMap.get("rateLimitKey")).isEqualTo("payment-service");
        assertThat(retrievedMap.get("maxPerSecond")).isEqualTo(50);
        assertThat(retrievedMap.get("enabled")).isEqualTo(true);

        redisTemplate.delete(objectKey);
        assertThat(redisTemplate.opsForValue().get(objectKey)).isNull();
    }

    @Test
    @DisplayName("AC3: Actuator health check shows overall UP and Redis component status UP")
    void healthCheckShowsRedisStatus() {
        ResponseEntity<Map<String, Object>> response = restTemplate.exchange(
            baseUrl("/actuator/health"),
            HttpMethod.GET,
            null,
            new ParameterizedTypeReference<Map<String, Object>>() {}
        );
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getBody()).isNotNull();

        Map<String, Object> body = response.getBody();
        assertThat(body.get("status")).isEqualTo("UP");

        Object componentsObj = body.get("components");
        assertThat(componentsObj).isInstanceOf(Map.class);

        @SuppressWarnings("unchecked")
        Map<String, Object> components = (Map<String, Object>) componentsObj;
        assertThat(components).containsKey("redis");

        Object redisHealthObj = components.get("redis");
        assertThat(redisHealthObj).isInstanceOf(Map.class);

        @SuppressWarnings("unchecked")
        Map<String, Object> redisHealth = (Map<String, Object>) redisHealthObj;
        assertThat(redisHealth.get("status")).isEqualTo("UP");
        assertThat(redisHealth.get("details")).isNotNull();
    }
}
