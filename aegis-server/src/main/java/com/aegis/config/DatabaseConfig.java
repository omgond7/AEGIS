package com.aegis.config;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.postgresql.util.PGobject;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.convert.converter.Converter;
import org.springframework.data.convert.ReadingConverter;
import org.springframework.data.convert.WritingConverter;
import org.springframework.data.jdbc.repository.config.AbstractJdbcConfiguration;
import org.springframework.data.jdbc.repository.config.EnableJdbcRepositories;
import org.springframework.data.jdbc.core.convert.DefaultJdbcTypeFactory;
import org.springframework.data.jdbc.core.convert.JdbcArrayColumns;
import org.springframework.data.jdbc.core.convert.JdbcConverter;
import org.springframework.data.jdbc.core.convert.JdbcCustomConversions;
import org.springframework.data.jdbc.core.convert.MappingJdbcConverter;
import org.springframework.data.jdbc.core.convert.RelationResolver;
import org.springframework.data.jdbc.core.dialect.JdbcDialect;
import org.springframework.data.jdbc.core.mapping.JdbcMappingContext;
import org.springframework.data.relational.core.dialect.Dialect;
import org.springframework.data.relational.core.mapping.RelationalPersistentProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcOperations;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;

import java.sql.SQLException;
import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * Database configuration for Spring Data JDBC, HikariCP, and Flyway.
 * Registers custom converters for PostgreSQL JSONB columns to Java Map and List.
 */
@Configuration
@EnableJdbcRepositories(basePackages = "com.aegis.repository")
public class DatabaseConfig extends AbstractJdbcConfiguration {

    @Autowired
    private ObjectMapper objectMapper;

    @Bean
    public NamedParameterJdbcTemplate namedParameterJdbcTemplate(JdbcTemplate jdbcTemplate) {
        return new NamedParameterJdbcTemplate(jdbcTemplate);
    }

    @Override
    protected List<?> userConverters() {
        return List.of(
            new MapToJsonStringConverter(objectMapper),
            new JsonStringToMapConverter(objectMapper),
            new ListToJsonStringConverter(objectMapper),
            new JsonStringToListConverter(objectMapper),
            new JsonbReadingConverter(objectMapper),
            new JsonbListReadingConverter(objectMapper)
        );
    }

    @Bean
    @Override
    public JdbcConverter jdbcConverter(
            JdbcMappingContext mappingContext,
            NamedParameterJdbcOperations operations,
            @org.springframework.context.annotation.Lazy RelationResolver relationResolver,
            JdbcCustomConversions conversions,
            Dialect dialect) {
        JdbcArrayColumns arrayColumns = dialect instanceof JdbcDialect jdbcDialect
                ? jdbcDialect.getArraySupport()
                : JdbcArrayColumns.DefaultSupport.INSTANCE;
        DefaultJdbcTypeFactory jdbcTypeFactory = new DefaultJdbcTypeFactory(operations.getJdbcOperations(), arrayColumns);

        return new MappingJdbcConverter(mappingContext, relationResolver, conversions, jdbcTypeFactory) {
            @Override
            public Class<?> getColumnType(RelationalPersistentProperty property) {
                if (Map.class.isAssignableFrom(property.getType()) || List.class.isAssignableFrom(property.getType())) {
                    return String.class;
                }
                return super.getColumnType(property);
            }
        };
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

    @WritingConverter
    public static class MapToJsonStringConverter implements Converter<Map<String, Object>, String> {
        private final ObjectMapper objectMapper;

        public MapToJsonStringConverter(ObjectMapper objectMapper) {
            this.objectMapper = objectMapper;
        }

        @Override
        public String convert(Map<String, Object> source) {
            if (source == null) {
                return "{}";
            }
            try {
                return objectMapper.writeValueAsString(source);
            } catch (JsonProcessingException e) {
                throw new IllegalArgumentException("Failed to serialize Map to JSON string: " + source, e);
            }
        }
    }

    @ReadingConverter
    public static class JsonStringToMapConverter implements Converter<String, Map<String, Object>> {
        private final ObjectMapper objectMapper;

        public JsonStringToMapConverter(ObjectMapper objectMapper) {
            this.objectMapper = objectMapper;
        }

        @Override
        public Map<String, Object> convert(String source) {
            if (source == null || source.isBlank()) {
                return Collections.emptyMap();
            }
            try {
                return objectMapper.readValue(source, new TypeReference<Map<String, Object>>() {});
            } catch (JsonProcessingException e) {
                throw new IllegalArgumentException("Failed to deserialize JSON string to Map: " + source, e);
            }
        }
    }

    @WritingConverter
    public static class ListToJsonStringConverter implements Converter<List<String>, String> {
        private final ObjectMapper objectMapper;

        public ListToJsonStringConverter(ObjectMapper objectMapper) {
            this.objectMapper = objectMapper;
        }

        @Override
        public String convert(List<String> source) {
            if (source == null) {
                return "[]";
            }
            try {
                return objectMapper.writeValueAsString(source);
            } catch (JsonProcessingException e) {
                throw new IllegalArgumentException("Failed to serialize List to JSON string: " + source, e);
            }
        }
    }

    @ReadingConverter
    public static class JsonStringToListConverter implements Converter<String, List<String>> {
        private final ObjectMapper objectMapper;

        public JsonStringToListConverter(ObjectMapper objectMapper) {
            this.objectMapper = objectMapper;
        }

        @Override
        public List<String> convert(String source) {
            if (source == null || source.isBlank()) {
                return Collections.emptyList();
            }
            try {
                return objectMapper.readValue(source, new TypeReference<List<String>>() {});
            } catch (JsonProcessingException e) {
                throw new IllegalArgumentException("Failed to deserialize JSON string to List: " + source, e);
            }
        }
    }

    @ReadingConverter
    public static class JsonbListReadingConverter implements Converter<PGobject, List<String>> {
        private final ObjectMapper objectMapper;

        public JsonbListReadingConverter(ObjectMapper objectMapper) {
            this.objectMapper = objectMapper;
        }

        @Override
        public List<String> convert(PGobject source) {
            if (source == null || source.getValue() == null || source.getValue().isBlank()) {
                return Collections.emptyList();
            }
            try {
                return objectMapper.readValue(source.getValue(), new TypeReference<List<String>>() {});
            } catch (JsonProcessingException e) {
                throw new IllegalArgumentException("Failed to deserialize JSONB to List: " + source.getValue(), e);
            }
        }
    }

    @WritingConverter
    public static class JsonbListWritingConverter implements Converter<List<String>, PGobject> {
        private final ObjectMapper objectMapper;

        public JsonbListWritingConverter(ObjectMapper objectMapper) {
            this.objectMapper = objectMapper;
        }

        @Override
        public PGobject convert(List<String> source) {
            PGobject pgObject = new PGobject();
            pgObject.setType("jsonb");
            if (source == null) {
                try {
                    pgObject.setValue("[]");
                } catch (SQLException e) {
                    throw new IllegalArgumentException("Failed to set empty JSONB array", e);
                }
                return pgObject;
            }
            try {
                pgObject.setValue(objectMapper.writeValueAsString(source));
                return pgObject;
            } catch (SQLException | JsonProcessingException e) {
                throw new IllegalArgumentException("Failed to serialize List to JSONB: " + source, e);
            }
        }
    }
}
