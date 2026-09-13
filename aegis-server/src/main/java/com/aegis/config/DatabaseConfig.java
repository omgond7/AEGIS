package com.aegis.config;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.postgresql.util.PGobject;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.convert.converter.Converter;
import org.springframework.data.convert.ReadingConverter;
import org.springframework.data.convert.WritingConverter;
import org.springframework.data.jdbc.repository.config.AbstractJdbcConfiguration;
import org.springframework.data.jdbc.repository.config.EnableJdbcRepositories;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;

import java.sql.SQLException;
import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * Database configuration for Spring Data JDBC, HikariCP, and Flyway.
 * Registers custom converters for PostgreSQL JSONB columns to Java Map.
 */
@Configuration
@EnableJdbcRepositories(basePackages = "com.aegis.repository")
public class DatabaseConfig extends AbstractJdbcConfiguration {

    private final ObjectMapper objectMapper;

    public DatabaseConfig(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    @Bean
    public NamedParameterJdbcTemplate namedParameterJdbcTemplate(JdbcTemplate jdbcTemplate) {
        return new NamedParameterJdbcTemplate(jdbcTemplate);
    }

    @Override
    protected List<?> userConverters() {
        return List.of(
            new JsonbReadingConverter(objectMapper),
            new JsonbWritingConverter(objectMapper)
        );
    }

    @ReadingConverter
    public static class JsonbReadingConverter implements Converter<PGobject, Map<String, Object>> {
        private final ObjectMapper objectMapper;

        public JsonbReadingConverter(ObjectMapper objectMapper) {
            this.objectMapper = objectMapper;
        }

        @Override
        public Map<String, Object> convert(PGobject source) {
            if (source == null || source.getValue() == null || source.getValue().isBlank()) {
                return Collections.emptyMap();
            }
            try {
                return objectMapper.readValue(source.getValue(), new TypeReference<Map<String, Object>>() {});
            } catch (JsonProcessingException e) {
                throw new IllegalArgumentException("Failed to deserialize JSONB to Map: " + source.getValue(), e);
            }
        }
    }

    @WritingConverter
    public static class JsonbWritingConverter implements Converter<Map<String, Object>, PGobject> {
        private final ObjectMapper objectMapper;

        public JsonbWritingConverter(ObjectMapper objectMapper) {
            this.objectMapper = objectMapper;
        }

        @Override
        public PGobject convert(Map<String, Object> source) {
            PGobject pgObject = new PGobject();
            pgObject.setType("jsonb");
            if (source == null) {
                try {
                    pgObject.setValue(null);
                } catch (SQLException e) {
                    throw new IllegalArgumentException("Failed to set null JSONB value", e);
                }
                return pgObject;
            }
            try {
                pgObject.setValue(objectMapper.writeValueAsString(source));
                return pgObject;
            } catch (SQLException | JsonProcessingException e) {
                throw new IllegalArgumentException("Failed to serialize Map to JSONB: " + source, e);
            }
        }
    }
}
