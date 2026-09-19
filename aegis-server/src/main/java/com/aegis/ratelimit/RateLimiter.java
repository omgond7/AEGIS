package com.aegis.ratelimit;

/**
 * Interface defining rate limiting contracts for tasks and actions across AEGIS.
 */
public interface RateLimiter {

    /**
     * Determines whether an action for the specified key is permitted within the rate limit.
     *
     * @param key the unique rate limit identifier (e.g. rate limit key, worker, or service partition)
     * @param maxPerSecond maximum allowed requests / executions per second
     * @return true if permitted; false if rate limit has been exceeded
     */
    boolean allow(String key, int maxPerSecond);
}
