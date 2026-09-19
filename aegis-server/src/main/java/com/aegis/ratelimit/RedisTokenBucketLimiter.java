package com.aegis.ratelimit;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Primary;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Component;

import java.util.Collections;
import java.util.List;

/**
 * Redis-based rate limiter using an atomic Lua script for token-bucket / fixed-window rate limiting.
 * Executes atomically in Redis with a 1-second TTL window.
 * Catches any Redis/Lettuce/network failures and delegates to NoopRateLimiter (fail-open resilience).
 */
@Slf4j
@Component
@Primary
@RequiredArgsConstructor
public class RedisTokenBucketLimiter implements RateLimiter {

    private static final String RATE_LIMIT_PREFIX = "ratelimit:";
    private static final String DEFAULT_WINDOW_SECONDS = "1";

    private static final String LUA_SCRIPT = """
        local current = redis.call('GET', KEYS[1])
        if current and tonumber(current) >= tonumber(ARGV[1]) then
            return 0
        end
        current = redis.call('INCR', KEYS[1])
        if tonumber(current) == 1 then
            redis.call('EXPIRE', KEYS[1], tonumber(ARGV[2]))
        end
        return 1
        """;

    private final RedisScript<Long> rateLimitScript = RedisScript.of(LUA_SCRIPT, Long.class);
    private final StringRedisTemplate stringRedisTemplate;
    private final NoopRateLimiter noopRateLimiter;

    @Override
    public boolean allow(String key, int maxPerSecond) {
        if (key == null || key.isBlank()) {
            return true;
        }
        if (maxPerSecond <= 0) {
            return false;
        }

        String redisKey = RATE_LIMIT_PREFIX + key;
        List<String> keys = Collections.singletonList(redisKey);

        try {
            Long result = stringRedisTemplate.execute(
                    rateLimitScript,
                    keys,
                    String.valueOf(maxPerSecond),
                    DEFAULT_WINDOW_SECONDS
            );
            return result != null && result == 1L;
        } catch (Exception e) {
            log.warn("Redis rate limiter failed for key '{}' (maxPerSec: {}); failing open via NoopRateLimiter: {}",
                    key, maxPerSecond, e.getMessage());
            return noopRateLimiter.allow(key, maxPerSecond);
        }
    }
}
