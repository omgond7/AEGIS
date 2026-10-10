package com.aegis.controller;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.composite.CompositeMeterRegistry;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Controller exposing standard Prometheus text format at /metrics,
 * complementing Spring Boot Actuator's /actuator/prometheus endpoint.
 */
@RestController
public class MetricsController {

    private final PrometheusMeterRegistry prometheusMeterRegistry;

    public MetricsController(MeterRegistry meterRegistry) {
        if (meterRegistry instanceof PrometheusMeterRegistry pmr) {
            this.prometheusMeterRegistry = pmr;
        } else if (meterRegistry instanceof CompositeMeterRegistry composite) {
            this.prometheusMeterRegistry = composite.getRegistries().stream()
                    .filter(r -> r instanceof PrometheusMeterRegistry)
                    .map(r -> (PrometheusMeterRegistry) r)
                    .findFirst()
                    .orElse(null);
        } else {
            this.prometheusMeterRegistry = null;
        }
    }

    @GetMapping(value = "/metrics", produces = MediaType.TEXT_PLAIN_VALUE)
    public ResponseEntity<String> scrapeMetrics() {
        if (prometheusMeterRegistry != null) {
            return ResponseEntity.ok(prometheusMeterRegistry.scrape());
        }
        return ResponseEntity.ok("# Prometheus registry not available\n");
    }
}

