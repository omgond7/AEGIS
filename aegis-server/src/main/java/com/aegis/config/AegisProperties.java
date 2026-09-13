package com.aegis.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "aegis")
public record AegisProperties(
    SchedulerProperties scheduler,
    MonitorProperties monitor
) {
    public record SchedulerProperties(long interval) {}

    public record MonitorProperties(
        long interval,
        long workerOfflineThreshold
    ) {}
}
