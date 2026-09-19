package com.aegis.ratelimit;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class RateLimiterTest {

    private StubStringRedisTemplate stringRedisTemplate;
    private NoopRateLimiter noopRateLimiter;
    private RedisTokenBucketLimiter redisTokenBucketLimiter;

    static class StubStringRedisTemplate extends StringRedisTemplate {
        Long executeReturnValue = 1L;
        RuntimeException executeException = null;
        int executeCallCount = 0;

        @Override
        @SuppressWarnings("unchecked")
        public <T> T execute(RedisScript<T> script, List<String> keys, Object... args) {
            executeCallCount++;
            if (executeException != null) {
                throw executeException;
            }
            return (T) executeReturnValue;
        }
    }

    @BeforeEach
    void setUp() {
        stringRedisTemplate = new StubStringRedisTemplate();
        noopRateLimiter = new NoopRateLimiter();
        redisTokenBucketLimiter = new RedisTokenBucketLimiter(stringRedisTemplate, noopRateLimiter);
    }

    @Test
    @DisplayName("NoopRateLimiter always returns true for any key and rate")
    void noopRateLimiterAlwaysAllows() {
        assertThat(noopRateLimiter.allow("orders", 10)).isTrue();
        assertThat(noopRateLimiter.allow("payments", 1)).isTrue();
        assertThat(noopRateLimiter.allow("unlimited", 0)).isTrue();
        assertThat(noopRateLimiter.allow(null, 5)).isTrue();
    }

    @Test
    @DisplayName("RedisTokenBucketLimiter returns true when Lua script returns 1L")
    void allowsWhenScriptReturnsOne() {
        stringRedisTemplate.executeReturnValue = 1L;

        boolean allowed = redisTokenBucketLimiter.allow("payments", 10);

        assertThat(allowed).isTrue();
        assertThat(stringRedisTemplate.executeCallCount).isEqualTo(1);
    }

    @Test
    @DisplayName("RedisTokenBucketLimiter returns false when Lua script returns 0L")
    void rejectsWhenScriptReturnsZero() {
        stringRedisTemplate.executeReturnValue = 0L;

        boolean allowed = redisTokenBucketLimiter.allow("payments", 10);

        assertThat(allowed).isFalse();
        assertThat(stringRedisTemplate.executeCallCount).isEqualTo(1);
    }

    @Test
    @DisplayName("RedisTokenBucketLimiter returns false when Lua script returns null")
    void rejectsWhenScriptReturnsNull() {
        stringRedisTemplate.executeReturnValue = null;

        boolean allowed = redisTokenBucketLimiter.allow("payments", 10);

        assertThat(allowed).isFalse();
        assertThat(stringRedisTemplate.executeCallCount).isEqualTo(1);
    }

    @Test
    @DisplayName("RedisTokenBucketLimiter catches Redis exception and fails open via NoopRateLimiter")
    void failsOpenOnRedisException() {
        stringRedisTemplate.executeException = new RedisConnectionFailureException("Connection to Redis refused");

        boolean allowed = redisTokenBucketLimiter.allow("payments", 5);

        assertThat(allowed).isTrue();
        assertThat(stringRedisTemplate.executeCallCount).isEqualTo(1);
    }

    @Test
    @DisplayName("RedisTokenBucketLimiter returns true when key is null or blank without invoking Redis")
    void unrestrictedWhenKeyIsNullOrEmpty() {
        assertThat(redisTokenBucketLimiter.allow(null, 10)).isTrue();
        assertThat(redisTokenBucketLimiter.allow("", 10)).isTrue();
        assertThat(redisTokenBucketLimiter.allow("   ", 10)).isTrue();

        assertThat(stringRedisTemplate.executeCallCount).isEqualTo(0);
    }

    @Test
    @DisplayName("RedisTokenBucketLimiter returns false when maxPerSecond is <= 0 without invoking Redis")
    void rejectsWhenMaxPerSecondIsNonPositive() {
        assertThat(redisTokenBucketLimiter.allow("orders", 0)).isFalse();
        assertThat(redisTokenBucketLimiter.allow("orders", -5)).isFalse();

        assertThat(stringRedisTemplate.executeCallCount).isEqualTo(0);
    }
}
