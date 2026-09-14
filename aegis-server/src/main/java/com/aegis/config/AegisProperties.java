package com.aegis.config;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Positive;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties(prefix = "aegis")
public record AegisProperties(
    @Valid SchedulerProperties scheduler,
    @Valid MonitorProperties monitor
) {
    public record SchedulerProperties(
        @Positive(message = "Scheduler interval must be positive")
        long interval
    ) {}

    public record MonitorProperties(
        @Positive(message = "Monitor interval must be positive")
        long interval,
        @Positive(message = "Worker offline threshold must be positive")
        long workerOfflineThreshold
    ) {}
}
