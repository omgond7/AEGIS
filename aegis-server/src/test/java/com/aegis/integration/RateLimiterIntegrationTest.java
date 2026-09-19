package com.aegis.integration;

import com.aegis.ratelimit.NoopRateLimiter;
import com.aegis.ratelimit.RateLimiter;
import com.aegis.ratelimit.RedisTokenBucketLimiter;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceClientConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

class RateLimiterIntegrationTest extends BaseIntegrationTest {

    @Autowired
    private RateLimiter rateLimiter;

    @Autowired
    private RedisTokenBucketLimiter redisTokenBucketLimiter;

    @Autowired
    private NoopRateLimiter noopRateLimiter;

    @Test
    @DisplayName("Verify Spring DI injects RedisTokenBucketLimiter as the Primary RateLimiter")
    void primaryRateLimiterIsRedisTokenBucketLimiter() {
        assertThat(rateLimiter).isNotNull();
        assertThat(rateLimiter).isInstanceOf(RedisTokenBucketLimiter.class);
        assertThat(rateLimiter).isSameAs(redisTokenBucketLimiter);
    }

    @Test
    @DisplayName("AC1: Rate limit enforces N requests/second per key and resets after TTL")
    void rateLimitEnforcesNRequestsPerSecondPerKey() throws InterruptedException {
        String key = "checkout-payment-" + System.nanoTime();
        int maxPerSecond = 5;

        // Exactly 5 requests allowed
        for (int i = 1; i <= maxPerSecond; i++) {
            boolean allowed = rateLimiter.allow(key, maxPerSecond);
            assertThat(allowed).as("Request " + i + " should be allowed").isTrue();
        }

        // 6th and 7th requests in the same 1-second window rejected
        boolean sixthAllowed = rateLimiter.allow(key, maxPerSecond);
        assertThat(sixthAllowed).as("6th request exceeding limit should be rejected").isFalse();

        boolean seventhAllowed = rateLimiter.allow(key, maxPerSecond);
        assertThat(seventhAllowed).as("7th request exceeding limit should be rejected").isFalse();

        // Wait for 1-second window to expire
        Thread.sleep(1200);

        // Next request in the new window is allowed
        boolean nextWindowAllowed = rateLimiter.allow(key, maxPerSecond);
        assertThat(nextWindowAllowed).as("Request in next second window should be allowed").isTrue();
    }

    @Test
    @DisplayName("AC1: Different rate limit keys are completely independent")
    void differentKeysAreIndependent() {
        String keyA = "service-alpha-" + System.nanoTime();
        String keyB = "service-beta-" + System.nanoTime();

        // Exhaust key A limit (3)
        assertThat(rateLimiter.allow(keyA, 3)).isTrue();
        assertThat(rateLimiter.allow(keyA, 3)).isTrue();
        assertThat(rateLimiter.allow(keyA, 3)).isTrue();
        assertThat(rateLimiter.allow(keyA, 3)).isFalse();

        // Key B limit is completely unaffected
        assertThat(rateLimiter.allow(keyB, 3)).isTrue();
        assertThat(rateLimiter.allow(keyB, 3)).isTrue();
        assertThat(rateLimiter.allow(keyB, 3)).isTrue();
        assertThat(rateLimiter.allow(keyB, 3)).isFalse();
    }

    @Test
    @DisplayName("AC2: Redis failure triggers fail-open behavior allowing all requests")
    void redisFailureFailsOpen() {
        // Create a Redis client pointing to an unreachable port with a tight timeout
        RedisStandaloneConfiguration badConfig = new RedisStandaloneConfiguration("127.0.0.1", 59999);
        LettuceClientConfiguration clientConfig = LettuceClientConfiguration.builder()
                .commandTimeout(Duration.ofMillis(300))
                .build();

        LettuceConnectionFactory brokenConnectionFactory = new LettuceConnectionFactory(badConfig, clientConfig);
        brokenConnectionFactory.afterPropertiesSet();

        try {
            StringRedisTemplate brokenTemplate = new StringRedisTemplate(brokenConnectionFactory);
            brokenTemplate.afterPropertiesSet();

            RedisTokenBucketLimiter failOpenLimiter = new RedisTokenBucketLimiter(brokenTemplate, noopRateLimiter);

            // Despite limit = 1 and Redis unreachable, all requests must be allowed (fail-open)
            for (int i = 0; i < 5; i++) {
                boolean allowed = failOpenLimiter.allow("critical-workload", 1);
                assertThat(allowed).as("Fail-open must permit request " + i + " on Redis failure").isTrue();
            }
        } finally {
            brokenConnectionFactory.destroy();
        }
    }
}
