package com.aegis.controller;

import com.aegis.config.RequestIdFilter;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.web.servlet.MockMvc;

import static org.hamcrest.Matchers.matchesPattern;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(controllers = HealthController.class)
@Import(RequestIdFilter.class)
class HealthControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @MockBean
    private JdbcTemplate jdbcTemplate;

    @MockBean
    private RedisConnectionFactory redisConnectionFactory;

    @Test
    @DisplayName("GET /api/v1/health should return 200 with service metadata and X-Request-ID")
    void shouldReturnHealthyStatus() throws Exception {
        mockMvc.perform(get("/api/v1/health").accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("healthy"))
                .andExpect(jsonPath("$.service").value("aegis-server"))
                .andExpect(jsonPath("$.version").value("1.0.0"))
                .andExpect(header().exists("X-Request-ID"))
                .andExpect(header().string("X-Request-ID", matchesPattern("^[0-9a-fA-F-]{36}$")));
    }

    @Test
    @DisplayName("GET /api/v1/health/ready should return 200 when PostgreSQL and Redis are both ready")
    void shouldReturnReadyWhenAllDependenciesHealthy() throws Exception {
        when(jdbcTemplate.queryForObject("SELECT 1", Integer.class)).thenReturn(1);

        RedisConnection connection = mock(RedisConnection.class);
        when(connection.ping()).thenReturn("PONG");
        when(redisConnectionFactory.getConnection()).thenReturn(connection);

        mockMvc.perform(get("/api/v1/health/ready").accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"))
                .andExpect(jsonPath("$.postgres").value("ok"))
                .andExpect(jsonPath("$.redis").value("ok"))
                .andExpect(header().exists("X-Request-ID"));
    }

    @Test
    @DisplayName("GET /api/v1/health/ready should return 503 when PostgreSQL is down")
    void shouldReturn503WhenPostgresIsDown() throws Exception {
        when(jdbcTemplate.queryForObject("SELECT 1", Integer.class))
                .thenThrow(new DataAccessResourceFailureException("DB connection refused"));

        RedisConnection connection = mock(RedisConnection.class);
        when(connection.ping()).thenReturn("PONG");
        when(redisConnectionFactory.getConnection()).thenReturn(connection);

        mockMvc.perform(get("/api/v1/health/ready").accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.status").value("DOWN"))
                .andExpect(jsonPath("$.postgres").value("down"))
                .andExpect(jsonPath("$.redis").value("ok"));
    }

    @Test
    @DisplayName("GET /api/v1/health/ready should return 503 when Redis is down")
    void shouldReturn503WhenRedisIsDown() throws Exception {
        when(jdbcTemplate.queryForObject("SELECT 1", Integer.class)).thenReturn(1);
        when(redisConnectionFactory.getConnection())
                .thenThrow(new RedisConnectionFailureException("Cannot connect to Redis"));

        mockMvc.perform(get("/api/v1/health/ready").accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.status").value("DOWN"))
                .andExpect(jsonPath("$.postgres").value("ok"))
                .andExpect(jsonPath("$.redis").value("down"));
    }

    @Test
    @DisplayName("GET /api/v1/health/ready should return 503 when both dependencies are down")
    void shouldReturn503WhenBothDependenciesAreDown() throws Exception {
        when(jdbcTemplate.queryForObject("SELECT 1", Integer.class))
                .thenThrow(new DataAccessResourceFailureException("DB connection refused"));
        when(redisConnectionFactory.getConnection())
                .thenThrow(new RedisConnectionFailureException("Cannot connect to Redis"));

        mockMvc.perform(get("/api/v1/health/ready").accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.status").value("DOWN"))
                .andExpect(jsonPath("$.postgres").value("down"))
                .andExpect(jsonPath("$.redis").value("down"));
    }
}
