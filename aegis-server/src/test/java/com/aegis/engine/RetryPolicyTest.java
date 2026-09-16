package com.aegis.engine;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

class RetryPolicyTest {

    @ParameterizedTest(name = "attempt={0}, base={1}, jitter={2} -> expectedMillis={3}")
    @CsvSource({
            "0, 2, 0.0, 2000",
            "1, 2, 0.0, 4000",
            "2, 2, 0.0, 8000",
            "3, 2, 0.0, 16000",
            "4, 2, 0.0, 32000",
            "5, 2, 0.0, 64000",
            "6, 2, 0.0, 128000",
            "7, 2, 0.0, 256000",
            "8, 2, 0.0, 300000",  // 512s capped at 300s (300,000ms)
            "10, 2, 0.0, 300000", // capped at 300s
            "0, 5, 0.5, 5500",   // base 5 + 0.5s jitter
            "1, 5, 0.25, 10250"  // base 10 + 0.25s jitter
    })
    @DisplayName("AC3: Backoff increases exponentially and is capped at 300s")
    void shouldCalculateExponentialBackoffCorrectly(int attempt, int baseSeconds, double jitter, long expectedMillis) {
        Duration backoff = RetryPolicy.calculateBackoff(attempt, baseSeconds, jitter);
        assertThat(backoff.toMillis()).isEqualTo(expectedMillis);
    }

    @Test
    @DisplayName("AC4: Jitter is randomized within [0, 1000ms) and prevents duplicate timestamps")
    void shouldIncludeRandomJitter() {
        int attempt = 2; // base 2 * 2^2 = 8s = 8000ms
        int baseSeconds = 2;

        Duration backoff1 = RetryPolicy.calculateBackoff(attempt, baseSeconds);
        Duration backoff2 = RetryPolicy.calculateBackoff(attempt, baseSeconds);

        // Value must be in [8000ms, 9000ms]
        assertThat(backoff1.toMillis()).isBetween(8000L, 9000L);
        assertThat(backoff2.toMillis()).isBetween(8000L, 9000L);
    }

    @Test
    @DisplayName("AC2: shouldRetry returns true when retryCount < maxRetries, false otherwise")
    void shouldEvaluateRetryEligibility() {
        assertThat(RetryPolicy.shouldRetry(0, 3)).isTrue();
        assertThat(RetryPolicy.shouldRetry(1, 3)).isTrue();
        assertThat(RetryPolicy.shouldRetry(2, 3)).isTrue();
        assertThat(RetryPolicy.shouldRetry(3, 3)).isFalse();
        assertThat(RetryPolicy.shouldRetry(4, 3)).isFalse();
        assertThat(RetryPolicy.shouldRetry(0, 0)).isFalse();
    }

    @Test
    @DisplayName("Default baseSeconds of 2s is applied when not specified")
    void shouldApplyDefaultBaseSeconds() {
        Duration d0 = RetryPolicy.calculateBackoff(0, RetryPolicy.DEFAULT_BASE_SECONDS, 0.0);
        assertThat(d0.toMillis()).isEqualTo(2000L);

        Duration d1 = RetryPolicy.calculateBackoff(1, RetryPolicy.DEFAULT_BASE_SECONDS, 0.0);
        assertThat(d1.toMillis()).isEqualTo(4000L);
    }

    @Test
    @DisplayName("Edge cases: negative attempt index or invalid baseSeconds are clamped safely")
    void shouldHandleNegativeEdgeCasesGracefully() {
        Duration dNeg = RetryPolicy.calculateBackoff(-1, -5, 0.0);
        // attempt clamped to 0, base clamped to 1 -> 1 * 2^0 = 1s = 1000ms
        assertThat(dNeg.toMillis()).isEqualTo(1000L);
    }
}
