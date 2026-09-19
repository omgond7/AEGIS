package com.aegis.ratelimit;

import org.springframework.stereotype.Component;

/**
 * No-op rate limiter that unconditionally permits all requests.
 * Used when rate limiting is disabled, unconfigured, or as a fail-open fallback
 * when Redis encounters network, timeout, or cluster errors.
 */
@Component("noopRateLimiter")
public class NoopRateLimiter implements RateLimiter {

    @Override
    public boolean allow(String key, int maxPerSecond) {
        return true;
    }
}
