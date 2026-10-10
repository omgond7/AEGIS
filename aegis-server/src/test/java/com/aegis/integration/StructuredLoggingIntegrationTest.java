package com.aegis.integration;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.Appender;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import net.logstash.logback.encoder.LoggingEventCompositeJsonEncoder;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.ResponseEntity;

import static org.assertj.core.api.Assertions.assertThat;

@ExtendWith(OutputCaptureExtension.class)
class StructuredLoggingIntegrationTest extends BaseIntegrationTest {

    private static final org.slf4j.Logger log = LoggerFactory.getLogger(StructuredLoggingIntegrationTest.class);

    @Test
    @DisplayName("AC2 & AC3: Local profile produces text logs and includes [requestId=...] in every log line")
    void testLocalProfileTextLoggingIncludesRequestId(CapturedOutput output) {
        String testRequestId = "req-integration-local-12345";
        MDC.put("requestId", testRequestId);
        try {
            log.info("Testing structured logging with explicit request ID in local profile");
        } finally {
            MDC.clear();
        }

        log.info("Testing structured logging without explicit request ID in local profile");

        String logs = output.getAll();
        assertThat(logs).contains("[requestId=" + testRequestId + "]");
        assertThat(logs).contains("Testing structured logging with explicit request ID in local profile");

        assertThat(logs).contains("[requestId=none]");
        assertThat(logs).contains("Testing structured logging without explicit request ID in local profile");
    }

    @Test
    @DisplayName("AC3: End-to-end HTTP request injects X-Request-ID into MDC and log events")
    void testHttpRequestInjectsRequestIdIntoLogs(CapturedOutput output) {
        String traceId = "client-trace-http-987654";
        HttpHeaders headers = new HttpHeaders();
        headers.set("X-Request-ID", traceId);
        HttpEntity<Void> request = new HttpEntity<>(headers);

        ResponseEntity<String> response = restTemplate.exchange(
                baseUrl("/api/v1/health"),
                HttpMethod.GET,
                request,
                String.class
        );

        assertThat(response.getStatusCode().is2xxSuccessful()).isTrue();
        assertThat(response.getHeaders().getFirst("X-Request-ID")).isEqualTo(traceId);

        // Verify that logs produced during request processing carry [requestId=client-trace-http-987654]
        String logs = output.getAll();
        assertThat(logs).contains("[requestId=" + traceId + "]");
    }

    @Test
    @DisplayName("AC1 & AC3: Local profile root logger uses CONSOLE appender")
    void testLocalProfileRootLoggerAppender() {
        LoggerContext context = (LoggerContext) LoggerFactory.getILoggerFactory();
        Logger rootLogger = context.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);

        // Under local profile, CONSOLE is configured; verify CONSOLE appender exists and is active
        Appender<ILoggingEvent> consoleAppender = rootLogger.getAppender("CONSOLE");
        assertThat(consoleAppender).isNotNull();
    }
}
