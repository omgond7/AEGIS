package com.aegis.logging;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.encoder.PatternLayoutEncoder;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.LoggingEvent;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import net.logstash.logback.composite.loggingevent.LogLevelJsonProvider;
import net.logstash.logback.composite.loggingevent.LoggerNameJsonProvider;
import net.logstash.logback.composite.loggingevent.LoggingEventFormattedTimestampJsonProvider;
import net.logstash.logback.composite.loggingevent.LoggingEventPatternJsonProvider;
import net.logstash.logback.composite.loggingevent.LoggingEventThreadNameJsonProvider;
import net.logstash.logback.composite.loggingevent.MdcJsonProvider;
import net.logstash.logback.composite.loggingevent.MessageJsonProvider;
import net.logstash.logback.composite.loggingevent.StackTraceJsonProvider;
import net.logstash.logback.encoder.LoggingEventCompositeJsonEncoder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

import java.nio.charset.StandardCharsets;
import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;

class StructuredLoggingTest {

    private final ObjectMapper objectMapper = new ObjectMapper();
    private LoggerContext loggerContext;
    private Logger testLogger;

    @BeforeEach
    void setUp() {
        MDC.clear();
        loggerContext = (LoggerContext) LoggerFactory.getILoggerFactory();
        testLogger = loggerContext.getLogger("com.aegis.test.TestLogger");
    }

    @AfterEach
    void tearDown() {
        MDC.clear();
    }

    private LoggingEventCompositeJsonEncoder createJsonEncoder() {
        LoggingEventCompositeJsonEncoder encoder = new LoggingEventCompositeJsonEncoder();
        encoder.setContext(loggerContext);

        LoggingEventFormattedTimestampJsonProvider timestamp = new LoggingEventFormattedTimestampJsonProvider();
        timestamp.setFieldName("timestamp");
        timestamp.setPattern("yyyy-MM-dd'T'HH:mm:ss.SSSXXX");

        LogLevelJsonProvider level = new LogLevelJsonProvider();
        level.setFieldName("level");

        LoggingEventThreadNameJsonProvider thread = new LoggingEventThreadNameJsonProvider();
        thread.setFieldName("thread");

        LoggerNameJsonProvider loggerName = new LoggerNameJsonProvider();
        loggerName.setFieldName("logger");

        LoggingEventPatternJsonProvider pattern = new LoggingEventPatternJsonProvider();
        pattern.setPattern("{\"requestId\":\"%X{requestId:-none}\"}");

        MessageJsonProvider message = new MessageJsonProvider();
        message.setFieldName("message");

        MdcJsonProvider mdc = new MdcJsonProvider();
        mdc.setExcludeMdcKeyNames(Collections.singletonList("requestId"));

        StackTraceJsonProvider stackTrace = new StackTraceJsonProvider();
        stackTrace.setFieldName("stack_trace");

        encoder.getProviders().addProvider(timestamp);
        encoder.getProviders().addProvider(level);
        encoder.getProviders().addProvider(thread);
        encoder.getProviders().addProvider(loggerName);
        encoder.getProviders().addProvider(pattern);
        encoder.getProviders().addProvider(message);
        encoder.getProviders().addProvider(mdc);
        encoder.getProviders().addProvider(stackTrace);

        encoder.start();
        return encoder;
    }

    private PatternLayoutEncoder createTextEncoder() {
        PatternLayoutEncoder encoder = new PatternLayoutEncoder();
        encoder.setContext(loggerContext);
        encoder.setPattern("%d{yyyy-MM-dd'T'HH:mm:ss.SSSXXX} %5p [%t] [requestId=%X{requestId:-none}] %-40.40logger{39} : %m%n%wEx");
        encoder.start();
        return encoder;
    }

    @Test
    @DisplayName("AC1 & AC3: Docker profile JSON encoder produces valid JSON with requestId when MDC is present")
    void shouldProduceJsonLogsWithRequestIdWhenMdcPresent() throws Exception {
        LoggingEventCompositeJsonEncoder encoder = createJsonEncoder();
        String reqId = "req-12345-abcde";
        MDC.put("requestId", reqId);

        LoggingEvent event = new LoggingEvent(
                "com.aegis.service.TaskService",
                testLogger,
                Level.INFO,
                "Task claimed by worker",
                null,
                null
        );

        byte[] encoded = encoder.encode(event);
        String jsonString = new String(encoded, StandardCharsets.UTF_8).trim();

        JsonNode root = objectMapper.readTree(jsonString);
        assertThat(root.has("timestamp")).isTrue();
        assertThat(root.get("level").asText()).isEqualTo("INFO");
        assertThat(root.get("logger").asText()).isEqualTo("com.aegis.test.TestLogger");
        assertThat(root.get("message").asText()).isEqualTo("Task claimed by worker");
        assertThat(root.get("requestId").asText()).isEqualTo(reqId);
        assertThat(root.has("thread")).isTrue();
    }

    @Test
    @DisplayName("AC1 & AC3: Docker profile JSON encoder produces valid JSON with default requestId when MDC is absent")
    void shouldProduceJsonLogsWithFallbackRequestIdWhenMdcAbsent() throws Exception {
        LoggingEventCompositeJsonEncoder encoder = createJsonEncoder();

        LoggingEvent event = new LoggingEvent(
                "com.aegis.engine.SchedulerEngine",
                testLogger,
                Level.INFO,
                "Scheduler tick completed",
                null,
                null
        );

        byte[] encoded = encoder.encode(event);
        String jsonString = new String(encoded, StandardCharsets.UTF_8).trim();

        JsonNode root = objectMapper.readTree(jsonString);
        assertThat(root.get("level").asText()).isEqualTo("INFO");
        assertThat(root.get("message").asText()).isEqualTo("Scheduler tick completed");
        assertThat(root.get("requestId").asText()).isEqualTo("none");
    }

    @Test
    @DisplayName("AC1: Docker profile JSON encoder includes stack trace when exception is thrown")
    void shouldIncludeStackTraceInJsonLogs() throws Exception {
        LoggingEventCompositeJsonEncoder encoder = createJsonEncoder();
        MDC.put("requestId", "err-req-999");

        RuntimeException exception = new RuntimeException("Database connection timeout");
        LoggingEvent event = new LoggingEvent(
                "com.aegis.service.DispatcherService",
                testLogger,
                Level.ERROR,
                "Failed to dispatch task",
                exception,
                null
        );

        byte[] encoded = encoder.encode(event);
        String jsonString = new String(encoded, StandardCharsets.UTF_8).trim();

        JsonNode root = objectMapper.readTree(jsonString);
        assertThat(root.get("level").asText()).isEqualTo("ERROR");
        assertThat(root.get("message").asText()).isEqualTo("Failed to dispatch task");
        assertThat(root.get("requestId").asText()).isEqualTo("err-req-999");
        assertThat(root.has("stack_trace")).isTrue();
        assertThat(root.get("stack_trace").asText()).contains("Database connection timeout");
    }

    @Test
    @DisplayName("AC1: Docker profile JSON encoder includes extra MDC fields without duplicating requestId")
    void shouldIncludeExtraMdcFieldsInJson() throws Exception {
        LoggingEventCompositeJsonEncoder encoder = createJsonEncoder();
        MDC.put("requestId", "custom-req");
        MDC.put("task_id", "task-abc");
        MDC.put("worker_id", "worker-1");

        LoggingEvent event = new LoggingEvent(
                "com.aegis.service.TaskService",
                testLogger,
                Level.INFO,
                "Task execution started",
                null,
                null
        );

        byte[] encoded = encoder.encode(event);
        String jsonString = new String(encoded, StandardCharsets.UTF_8).trim();

        JsonNode root = objectMapper.readTree(jsonString);
        assertThat(root.get("requestId").asText()).isEqualTo("custom-req");
        assertThat(root.get("task_id").asText()).isEqualTo("task-abc");
        assertThat(root.get("worker_id").asText()).isEqualTo("worker-1");
    }

    @Test
    @DisplayName("AC2 & AC3: Local profile text encoder includes [requestId=...] when MDC is present")
    void shouldProduceTextLogsWithRequestIdWhenMdcPresent() {
        PatternLayoutEncoder encoder = createTextEncoder();
        String reqId = "req-local-555";
        MDC.put("requestId", reqId);

        LoggingEvent event = new LoggingEvent(
                "com.aegis.service.WorkflowService",
                testLogger,
                Level.INFO,
                "Workflow started successfully",
                null,
                null
        );

        byte[] encoded = encoder.encode(event);
        String text = new String(encoded, StandardCharsets.UTF_8);

        assertThat(text).contains("INFO");
        assertThat(text).contains("[requestId=" + reqId + "]");
        assertThat(text).contains("Workflow started successfully");
    }

    @Test
    @DisplayName("AC2 & AC3: Local profile text encoder includes [requestId=none] when MDC is absent")
    void shouldProduceTextLogsWithFallbackRequestIdWhenMdcAbsent() {
        PatternLayoutEncoder encoder = createTextEncoder();

        LoggingEvent event = new LoggingEvent(
                "com.aegis.engine.MonitorEngine",
                testLogger,
                Level.INFO,
                "Monitor tick completed",
                null,
                null
        );

        byte[] encoded = encoder.encode(event);
        String text = new String(encoded, StandardCharsets.UTF_8);

        assertThat(text).contains("INFO");
        assertThat(text).contains("[requestId=none]");
        assertThat(text).contains("Monitor tick completed");
    }
}
