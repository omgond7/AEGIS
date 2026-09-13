package com.aegis.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.postgresql.util.PGobject;

import java.sql.SQLException;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JsonbConverterTest {

    private DatabaseConfig.JsonbReadingConverter readingConverter;
    private DatabaseConfig.JsonbWritingConverter writingConverter;

    @BeforeEach
    void setUp() {
        ObjectMapper objectMapper = new ObjectMapper();
        readingConverter = new DatabaseConfig.JsonbReadingConverter(objectMapper);
        writingConverter = new DatabaseConfig.JsonbWritingConverter(objectMapper);
    }

    @Test
    @DisplayName("Should round-trip map with nested structures through JSONB converters")
    void shouldRoundTripMap() {
        Map<String, Object> input = Map.of(
            "key1", "value1",
            "nested", Map.of("count", 42, "enabled", true),
            "items", List.of("a", "b", "c")
        );

        PGobject pgObject = writingConverter.convert(input);
        assertThat(pgObject).isNotNull();
        assertThat(pgObject.getType()).isEqualTo("jsonb");
        assertThat(pgObject.getValue()).contains("\"key1\":\"value1\"");

        Map<String, Object> output = readingConverter.convert(pgObject);
        assertThat(output).isNotNull();
        assertThat(output.get("key1")).isEqualTo("value1");
        assertThat(output.get("items")).isEqualTo(List.of("a", "b", "c"));

        @SuppressWarnings("unchecked")
        Map<String, Object> nested = (Map<String, Object>) output.get("nested");
        assertThat(nested.get("count")).isEqualTo(42);
        assertThat(nested.get("enabled")).isEqualTo(true);
    }

    @Test
    @DisplayName("Should handle empty map cleanly")
    void shouldHandleEmptyMap() {
        Map<String, Object> emptyMap = Map.of();
        PGobject pgObject = writingConverter.convert(emptyMap);

        assertThat(pgObject).isNotNull();
        assertThat(pgObject.getValue()).isEqualTo("{}");

        Map<String, Object> output = readingConverter.convert(pgObject);
        assertThat(output).isNotNull().isEmpty();
    }

    @Test
    @DisplayName("Should handle null map in writing converter")
    void shouldHandleNullInWritingConverter() {
        PGobject pgObject = writingConverter.convert(null);
        assertThat(pgObject).isNotNull();
        assertThat(pgObject.getType()).isEqualTo("jsonb");
        assertThat(pgObject.getValue()).isNull();
    }

    @Test
    @DisplayName("Should handle null and empty PGobject in reading converter")
    void shouldHandleNullInReadingConverter() throws SQLException {
        assertThat(readingConverter.convert(null)).isEmpty();

        PGobject emptyPg = new PGobject();
        emptyPg.setType("jsonb");
        emptyPg.setValue(null);
        assertThat(readingConverter.convert(emptyPg)).isEmpty();

        emptyPg.setValue("   ");
        assertThat(readingConverter.convert(emptyPg)).isEmpty();
    }

    @Test
    @DisplayName("Should throw IllegalArgumentException on malformed JSON")
    void shouldThrowOnMalformedJson() throws SQLException {
        PGobject invalidPg = new PGobject();
        invalidPg.setType("jsonb");
        invalidPg.setValue("{invalid_json");

        assertThatThrownBy(() -> readingConverter.convert(invalidPg))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("Failed to deserialize JSONB to Map");
    }
}
