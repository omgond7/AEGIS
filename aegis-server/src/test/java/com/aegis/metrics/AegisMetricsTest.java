package com.aegis.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

class AegisMetricsTest {

    private MeterRegistry registry;
    private AegisMetrics metrics;

    @BeforeEach
    void setUp() {
        registry = new SimpleMeterRegistry();
        metrics = new AegisMetrics(registry);
        metrics.init();
    }

    @Test
    @DisplayName("init registers all core AEGIS meters in the registry")
    void initRegistersAllMeters() {
        assertThat(registry.find("aegis.tasks.claimed").counter()).isNotNull();
        assertThat(registry.find("aegis.tasks.completed").counter()).isNotNull();
        assertThat(registry.find("aegis.tasks.failed").counter()).isNotNull();
        assertThat(registry.find("aegis.lease.expirations").counter()).isNotNull();
        assertThat(registry.find("aegis.dead.letter.total").counter()).isNotNull();
        assertThat(registry.find("aegis.tasks.queue.depth").gauge()).isNotNull();
        assertThat(registry.find("aegis.workers.active").gauge()).isNotNull();
        assertThat(registry.find("aegis.task.claim.duration").timer()).isNotNull();
        assertThat(registry.find("aegis.task.execution.duration").timer()).isNotNull();
        assertThat(registry.find("aegis.heartbeat.renewals").counter()).isNotNull();
        assertThat(registry.find("aegis.retries.total").counter()).isNotNull();
    }

    @Test
    @DisplayName("recordTaskClaimed increments aegis.tasks.claimed counter")
    void recordTaskClaimedIncrementsCounter() {
        Counter counter = registry.find("aegis.tasks.claimed").counter();
        assertThat(counter.count()).isEqualTo(0.0);

        metrics.recordTaskClaimed();
        metrics.recordTaskClaimed();

        assertThat(counter.count()).isEqualTo(2.0);
    }

    @Test
    @DisplayName("recordTaskCompleted increments aegis.tasks.completed counter")
    void recordTaskCompletedIncrementsCounter() {
        Counter counter = registry.find("aegis.tasks.completed").counter();
        assertThat(counter.count()).isEqualTo(0.0);

        metrics.recordTaskCompleted();

        assertThat(counter.count()).isEqualTo(1.0);
    }

    @Test
    @DisplayName("recordTaskFailed increments aegis.tasks.failed counter")
    void recordTaskFailedIncrementsCounter() {
        Counter counter = registry.find("aegis.tasks.failed").counter();
        assertThat(counter.count()).isEqualTo(0.0);

        metrics.recordTaskFailed();

        assertThat(counter.count()).isEqualTo(1.0);
    }

    @Test
    @DisplayName("recordLeaseExpiration increments aegis.lease.expirations counter single and batch")
    void recordLeaseExpirationIncrementsCounter() {
        Counter counter = registry.find("aegis.lease.expirations").counter();
        assertThat(counter.count()).isEqualTo(0.0);

        metrics.recordLeaseExpiration();
        assertThat(counter.count()).isEqualTo(1.0);

        metrics.recordLeaseExpiration(5);
        assertThat(counter.count()).isEqualTo(6.0);

        metrics.recordLeaseExpiration(0);
        assertThat(counter.count()).isEqualTo(6.0);
    }

    @Test
    @DisplayName("recordDeadLetter increments aegis.dead.letter.total counter")
    void recordDeadLetterIncrementsCounter() {
        Counter counter = registry.find("aegis.dead.letter.total").counter();
        assertThat(counter.count()).isEqualTo(0.0);

        metrics.recordDeadLetter();
        metrics.recordDeadLetter();

        assertThat(counter.count()).isEqualTo(2.0);
    }

    @Test
    @DisplayName("setQueueDepth updates aegis.tasks.queue.depth gauge accurately")
    void setQueueDepthUpdatesGauge() {
        Gauge gauge = registry.find("aegis.tasks.queue.depth").gauge();
        assertThat(gauge.value()).isEqualTo(0.0);

        metrics.setQueueDepth(42);
        assertThat(gauge.value()).isEqualTo(42.0);

        metrics.setQueueDepth(-10);
        assertThat(gauge.value()).isEqualTo(0.0);
    }

    @Test
    @DisplayName("setActiveWorkers updates aegis.workers.active gauge accurately")
    void setActiveWorkersUpdatesGauge() {
        Gauge gauge = registry.find("aegis.workers.active").gauge();
        assertThat(gauge.value()).isEqualTo(0.0);

        metrics.setActiveWorkers(7);
        assertThat(gauge.value()).isEqualTo(7.0);

        metrics.setActiveWorkers(-3);
        assertThat(gauge.value()).isEqualTo(0.0);
    }

    @Test
    @DisplayName("recordClaimLatency records claim latency in timer")
    void recordClaimLatencyRecordsTimer() {
        Timer timer = registry.find("aegis.task.claim.duration").timer();
        assertThat(timer.count()).isEqualTo(0);

        metrics.recordClaimLatency(Duration.ofMillis(120));
        metrics.recordClaimLatency(80);

        assertThat(timer.count()).isEqualTo(2);
        assertThat(timer.totalTime(java.util.concurrent.TimeUnit.MILLISECONDS)).isGreaterThanOrEqualTo(200);
    }

    @Test
    @DisplayName("recordExecutionDuration records task execution duration in timer")
    void recordExecutionDurationRecordsTimer() {
        Timer timer = registry.find("aegis.task.execution.duration").timer();
        assertThat(timer.count()).isEqualTo(0);

        metrics.recordExecutionDuration(Duration.ofMillis(350));
        metrics.recordExecutionDuration(150);

        assertThat(timer.count()).isEqualTo(2);
        assertThat(timer.totalTime(java.util.concurrent.TimeUnit.MILLISECONDS)).isGreaterThanOrEqualTo(500);
    }

    @Test
    @DisplayName("recordHeartbeatRenewal increments aegis.heartbeat.renewals counter")
    void recordHeartbeatRenewalIncrementsCounter() {
        Counter counter = registry.find("aegis.heartbeat.renewals").counter();
        assertThat(counter.count()).isEqualTo(0.0);

        metrics.recordHeartbeatRenewal();

        assertThat(counter.count()).isEqualTo(1.0);
    }

    @Test
    @DisplayName("recordRetry increments aegis.retries.total counter")
    void recordRetryIncrementsCounter() {
        Counter counter = registry.find("aegis.retries.total").counter();
        assertThat(counter.count()).isEqualTo(0.0);

        metrics.recordRetry();

        assertThat(counter.count()).isEqualTo(1.0);
    }

    @Test
    @DisplayName("recordRateLimitRejection creates and increments counter tagged by key")
    void recordRateLimitRejectionCreatesAndIncrementsCounter() {
        metrics.recordRateLimitRejection("payment-flow");
        metrics.recordRateLimitRejection("payment-flow");
        metrics.recordRateLimitRejection(null);

        Counter paymentCounter = registry.find("aegis.rate.limit.rejections").tag("key", "payment-flow").counter();
        assertThat(paymentCounter).isNotNull();
        assertThat(paymentCounter.count()).isEqualTo(2.0);

        Counter defaultCounter = registry.find("aegis.rate.limit.rejections").tag("key", "default").counter();
        assertThat(defaultCounter).isNotNull();
        assertThat(defaultCounter.count()).isEqualTo(1.0);
    }
}
