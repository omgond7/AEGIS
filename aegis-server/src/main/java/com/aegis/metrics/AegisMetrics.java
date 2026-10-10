package com.aegis.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import jakarta.annotation.PostConstruct;
import lombok.Getter;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Centralized Micrometer metrics instrumenting all core AEGIS operations,
 * state transitions, queues, worker pools, and rate limiting.
 * Exposes standardized Prometheus metrics under the 'aegis.*' prefix.
 */
@Getter
@Component
@RequiredArgsConstructor
public class AegisMetrics {

    private final MeterRegistry registry;

    private Counter tasksClaimed;
    private Counter tasksCompleted;
    private Counter tasksFailed;
    private Counter leaseExpirations;
    private Counter deadLetterTotal;
    private AtomicInteger queueDepth;
    private AtomicInteger activeWorkers;
    private Timer claimLatency;
    private Timer executionDuration;

    private Counter heartbeatRenewals;
    private Counter retriesTotal;

    @PostConstruct
    public void init() {
        tasksClaimed = Counter.builder("aegis.tasks.claimed")
                .description("Total number of tasks claimed by workers")
                .register(registry);

        tasksCompleted = Counter.builder("aegis.tasks.completed")
                .description("Total number of successfully completed tasks")
                .register(registry);

        tasksFailed = Counter.builder("aegis.tasks.failed")
                .description("Total number of failed tasks")
                .register(registry);

        leaseExpirations = Counter.builder("aegis.lease.expirations")
                .description("Total number of reclaimed expired leases")
                .register(registry);

        deadLetterTotal = Counter.builder("aegis.dead.letter.total")
                .description("Total number of tasks moved to dead-letter queue")
                .register(registry);

        queueDepth = new AtomicInteger(0);
        Gauge.builder("aegis.tasks.queue.depth", queueDepth, AtomicInteger::get)
                .description("Current number of queued tasks awaiting claim")
                .register(registry);

        activeWorkers = new AtomicInteger(0);
        Gauge.builder("aegis.workers.active", activeWorkers, AtomicInteger::get)
                .description("Current number of active workers")
                .register(registry);

        claimLatency = Timer.builder("aegis.task.claim.duration")
                .description("Latency of task claim operations via SKIP LOCKED")
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(registry);

        executionDuration = Timer.builder("aegis.task.execution.duration")
                .description("Duration of task execution by workers")
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(registry);

        heartbeatRenewals = Counter.builder("aegis.heartbeat.renewals")
                .description("Total number of successful heartbeat renewals")
                .register(registry);

        retriesTotal = Counter.builder("aegis.retries.total")
                .description("Total number of retry enqueue operations")
                .register(registry);
    }

    public void recordTaskClaimed() {
        if (tasksClaimed != null) {
            tasksClaimed.increment();
        }
    }

    public void recordTaskCompleted() {
        if (tasksCompleted != null) {
            tasksCompleted.increment();
        }
    }

    public void recordTaskFailed() {
        if (tasksFailed != null) {
            tasksFailed.increment();
        }
    }

    public void recordLeaseExpiration() {
        recordLeaseExpiration(1);
    }

    public void recordLeaseExpiration(int count) {
        if (leaseExpirations != null && count > 0) {
            leaseExpirations.increment(count);
        }
    }

    public void recordDeadLetter() {
        if (deadLetterTotal != null) {
            deadLetterTotal.increment();
        }
    }

    public void setQueueDepth(int depth) {
        if (queueDepth != null) {
            queueDepth.set(Math.max(0, depth));
        }
    }

    public void setActiveWorkers(int count) {
        if (activeWorkers != null) {
            activeWorkers.set(Math.max(0, count));
        }
    }

    public void recordClaimLatency(Duration duration) {
        if (claimLatency != null && duration != null) {
            claimLatency.record(duration);
        }
    }

    public void recordClaimLatency(long millis) {
        if (claimLatency != null) {
            claimLatency.record(millis, TimeUnit.MILLISECONDS);
        }
    }

    public void recordExecutionDuration(Duration duration) {
        if (executionDuration != null && duration != null) {
            executionDuration.record(duration);
        }
    }

    public void recordExecutionDuration(long millis) {
        if (executionDuration != null) {
            executionDuration.record(millis, TimeUnit.MILLISECONDS);
        }
    }

    public void recordHeartbeatRenewal() {
        if (heartbeatRenewals != null) {
            heartbeatRenewals.increment();
        }
    }

    public void recordRetry() {
        if (retriesTotal != null) {
            retriesTotal.increment();
        }
    }

    public void recordRateLimitRejection(String key) {
        if (registry != null) {
            Counter.builder("aegis.rate.limit.rejections")
                    .description("Total number of rate limit rejections")
                    .tag("key", key != null && !key.isBlank() ? key : "default")
                    .register(registry)
                    .increment();
        }
    }
}
