package com.aegis.logging;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.LoggingEvent;
import ch.qos.logback.core.Appender;
import ch.qos.logback.core.OutputStreamAppender;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import net.logstash.logback.encoder.LoggingEventCompositeJsonEncoder;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.boot.logging.LoggingInitializationContext;
import org.springframework.boot.logging.LoggingSystem;
import org.springframework.mock.env.MockEnvironment;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;

class StructuredLoggingProfileTest {

    private static LoggingSystem loggingSystem;
    private final ObjectMapper mapper = new ObjectMapper();

    @BeforeAll
    static void init() {
        loggingSystem = LoggingSystem.get(StructuredLoggingProfileTest.class.getClassLoader());
    }

    @AfterAll
    static void cleanup() {
        loggingSystem.cleanUp();
        MockEnvironment defaultEnv = new MockEnvironment();
        loggingSystem.initialize(new LoggingInitializationContext(defaultEnv), "classpath:logback-spring.xml", null);
    }

    @Test
    @DisplayName("AC1 & AC3: When docker profile is active, logback-spring.xml activates JSON_CONSOLE encoder")
    void shouldActivateJsonConsoleWhenDockerProfile() throws Exception {
        loggingSystem.cleanUp();
        MockEnvironment dockerEnv = new MockEnvironment();
        dockerEnv.setActiveProfiles("docker");
        loggingSystem.initialize(new LoggingInitializationContext(dockerEnv), "classpath:logback-spring.xml", null);

        LoggerContext context = (LoggerContext) LoggerFactory.getILoggerFactory();
        Logger rootLogger = context.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);

        Appender<ILoggingEvent> jsonAppender = rootLogger.getAppender("JSON_CONSOLE");
        assertThat(jsonAppender).as("JSON_CONSOLE appender must be active under docker profile").isNotNull();
        assertThat(rootLogger.getAppender("CONSOLE")).as("Plain text CONSOLE must not be active under docker profile").isNull();

        assertThat(jsonAppender).isInstanceOf(OutputStreamAppender.class);
        @SuppressWarnings("unchecked")
        OutputStreamAppender<ILoggingEvent> outputAppender = (OutputStreamAppender<ILoggingEvent>) jsonAppender;
        assertThat(outputAppender.getEncoder()).isInstanceOf(LoggingEventCompositeJsonEncoder.class);

        // Test encoding an event with MDC requestId
        MDC.put("requestId", "docker-test-trace-123");
        LoggingEvent event = new LoggingEvent(
                "com.aegis.service.TaskService",
                rootLogger,
                Level.INFO,
                "Task dispatched to worker in container",
                null,
                null
        );

        byte[] encoded = outputAppender.getEncoder().encode(event);
        String json = new String(encoded, StandardCharsets.UTF_8).trim();

        JsonNode rootNode = mapper.readTree(json);
        assertThat(rootNode.has("timestamp")).isTrue();
        assertThat(rootNode.get("level").asText()).isEqualTo("INFO");
        assertThat(rootNode.get("message").asText()).isEqualTo("Task dispatched to worker in container");
        assertThat(rootNode.get("requestId").asText()).isEqualTo("docker-test-trace-123");

        // Test encoding an event without MDC requestId
        MDC.clear();
        LoggingEvent fallbackEvent = new LoggingEvent(
                "com.aegis.engine.MonitorEngine",
                rootLogger,
                Level.INFO,
                "Monitor tick completed",
                null,
                null
        );
        byte[] fallbackEncoded = outputAppender.getEncoder().encode(fallbackEvent);
        String fallbackJson = new String(fallbackEncoded, StandardCharsets.UTF_8).trim();

        JsonNode fallbackNode = mapper.readTree(fallbackJson);
        assertThat(fallbackNode.get("requestId").asText()).isEqualTo("none");
    }

    @Test
    @DisplayName("AC2 & AC3: When non-docker (local) profile is active, logback-spring.xml activates CONSOLE text encoder")
    void shouldActivatePlainTextConsoleWhenLocalProfile() {
        loggingSystem.cleanUp();
        MockEnvironment localEnv = new MockEnvironment();
        localEnv.setActiveProfiles("local");
        loggingSystem.initialize(new LoggingInitializationContext(localEnv), "classpath:logback-spring.xml", null);

        LoggerContext context = (LoggerContext) LoggerFactory.getILoggerFactory();
        Logger rootLogger = context.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);

        Appender<ILoggingEvent> consoleAppender = rootLogger.getAppender("CONSOLE");
        assertThat(consoleAppender).as("CONSOLE appender must be active under local profile").isNotNull();
        assertThat(rootLogger.getAppender("JSON_CONSOLE")).as("JSON_CONSOLE must not be active under local profile").isNull();

        @SuppressWarnings("unchecked")
        OutputStreamAppender<ILoggingEvent> outputAppender = (OutputStreamAppender<ILoggingEvent>) consoleAppender;

        // Test encoding an event with MDC requestId
        MDC.put("requestId", "local-test-trace-456");
        LoggingEvent event = new LoggingEvent(
                "com.aegis.service.WorkflowService",
                rootLogger,
                Level.INFO,
                "Workflow started locally",
                null,
                null
        );

        byte[] encoded = outputAppender.getEncoder().encode(event);
        String text = new String(encoded, StandardCharsets.UTF_8);

        assertThat(text).contains("INFO");
        assertThat(text).contains("[requestId=local-test-trace-456]");
        assertThat(text).contains("Workflow started locally");

        // Test encoding an event without MDC requestId
        MDC.clear();
        LoggingEvent fallbackEvent = new LoggingEvent(
                "com.aegis.engine.MonitorEngine",
                rootLogger,
                Level.INFO,
                "Tick locally",
                null,
                null
        );
        byte[] fallbackEncoded = outputAppender.getEncoder().encode(fallbackEvent);
        String fallbackText = new String(fallbackEncoded, StandardCharsets.UTF_8);

        assertThat(fallbackText).contains("[requestId=none]");
    }
}
