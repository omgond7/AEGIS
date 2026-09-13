package com.aegis.config;

import com.zaxxer.hikari.HikariDataSource;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import javax.sql.DataSource;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@Testcontainers
class DatabaseConnectivityIntegrationTest {

    @Container
    @SuppressWarnings("resource")
    static final PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("aegis")
            .withUsername("aegis")
            .withPassword("aegis");

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        registry.add("spring.flyway.enabled", () -> "true");
        registry.add("spring.flyway.locations", () -> "classpath:db/migration");
    }

    @Autowired
    private DataSource dataSource;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private NamedParameterJdbcTemplate namedParameterJdbcTemplate;

    @Autowired(required = false)
    private Flyway flyway;

    @Test
    @DisplayName("Should connect to PostgreSQL using HikariCP connection pool")
    void shouldConnectViaHikariCP() {
        assertThat(dataSource).isNotNull();
        assertThat(dataSource).isInstanceOf(HikariDataSource.class);

        HikariDataSource hikariDataSource = (HikariDataSource) dataSource;
        assertThat(hikariDataSource.getMaximumPoolSize()).isEqualTo(25);
        assertThat(hikariDataSource.isRunning()).isTrue();
    }

    @Test
    @DisplayName("Should execute query using JdbcTemplate and NamedParameterJdbcTemplate")
    void shouldExecuteQueries() {
        Integer result1 = jdbcTemplate.queryForObject("SELECT 1", Integer.class);
        assertThat(result1).isEqualTo(1);

        java.util.Map<String, Object> params = java.util.Map.of("val", 42);
        Integer result2 = namedParameterJdbcTemplate.queryForObject(
                "SELECT :val",
                params,
                Integer.class
        );
        assertThat(result2).isEqualTo(42);
    }

    @Test
    @DisplayName("Should auto-configure and execute Flyway migrations without error")
    void shouldRunFlywayMigrations() {
        assertThat(flyway).isNotNull();
        // Flyway migration executes without error even when no migration files exist
        var info = flyway.info();
        assertThat(info).isNotNull();
    }
}
