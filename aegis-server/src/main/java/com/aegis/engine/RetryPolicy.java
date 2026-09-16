package com.aegis.engine;

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Calculates exponential backoff with full jitter and manages retry eligibility.
 *
 * <p>Backoff Formula:
 * <pre>
 *   backoff = min(baseSeconds * 2^attempt, 300.0)
 *   total = backoff + jitter (where jitter in [0.0, 1.0))
 * </pre>
 */
public final class RetryPolicy {

    public static final int DEFAULT_BASE_SECONDS = 2;
    public static final double MAX_BACKOFF_SECONDS = 300.0;

    private RetryPolicy() {
        // Utility class
    }

    /**
     * Calculates the exponential backoff duration for a given attempt index using default baseSeconds (2s).
     *
     * @param attempt zero-based retry attempt number (0 for 1st retry, 1 for 2nd retry, etc.)
     * @return Duration with exponential backoff and randomized jitter
     */
    public static Duration calculateBackoff(int attempt) {
        return calculateBackoff(attempt, DEFAULT_BASE_SECONDS);
    }

    /**
     * Calculates the exponential backoff duration for a given attempt index and base delay in seconds.
     *
     * @param attempt zero-based retry attempt number
     * @param baseSeconds base delay in seconds (must be &gt;= 1)
     * @return Duration with exponential backoff capped at 300s plus jitter
     */
    public static Duration calculateBackoff(int attempt, int baseSeconds) {
        double jitter = ThreadLocalRandom.current().nextDouble();
        return calculateBackoff(attempt, baseSeconds, jitter);
    }

    /**
     * Deterministic calculation of exponential backoff with explicit jitter (primarily for testing).
     *
     * @param attempt zero-based retry attempt number
     * @param baseSeconds base delay in seconds
     * @param jitter randomized jitter component in [0.0, 1.0)
     * @return Duration calculated as (min(baseSeconds * 2^attempt, 300.0) + jitter) * 1000 ms
     */
    public static Duration calculateBackoff(int attempt, int baseSeconds, double jitter) {
        int effectiveBase = Math.max(1, baseSeconds);
        int effectiveAttempt = Math.max(0, attempt);
        double backoff = effectiveBase * Math.pow(2, effectiveAttempt);
        backoff = Math.min(backoff, MAX_BACKOFF_SECONDS);
        double boundedJitter = Math.max(0.0, Math.min(1.0, jitter));
        long millis = (long) ((backoff + boundedJitter) * 1000.0);
        return Duration.ofMillis(millis);
    }

    /**
     * Determines whether a task should be retried based on current retry count and maximum configured retries.
     *
     * @param retryCount number of previous retries attempted
     * @param maxRetries maximum allowed retries
     * @return true if retryCount &lt; maxRetries; false otherwise
     */
    public static boolean shouldRetry(int retryCount, int maxRetries) {
        return retryCount < maxRetries;
    }
}
