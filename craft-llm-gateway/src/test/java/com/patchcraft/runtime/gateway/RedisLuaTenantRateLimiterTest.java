package com.patchcraft.runtime.gateway;

import com.patchcraft.runtime.common.exception.RateLimitExceededException;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

class RedisLuaTenantRateLimiterTest {

    @Test
    @SuppressWarnings("unchecked")
    void executesAtomicLuaTokenBucketAndThrows429WithRetryAfterWhenDenied() {
        StringRedisTemplate redisTemplate = mock(StringRedisTemplate.class);
        Clock fixedClock = Clock.fixed(Instant.parse("2026-12-20T12:00:00Z"), ZoneOffset.UTC);
        RedisLuaTenantRateLimiter limiter = new RedisLuaTenantRateLimiter(redisTemplate, 60, fixedClock);

        // First call allowed: Lua returns [1, 0]
        when(redisTemplate.execute(any(RedisScript.class), eq(List.of("craft:rl:tenant:acme")), any(), any(), any(), any()))
                .thenReturn(List.of(1L, 0L))
                .thenReturn(List.of(0L, 4L));

        limiter.checkAndConsume("acme");

        // Second call denied: Lua returns [0, 4] -> throws RateLimitExceededException with retryAfter=4s
        assertThatThrownBy(() -> limiter.checkAndConsume("acme"))
                .isInstanceOf(RateLimitExceededException.class)
                .satisfies(ex -> assertThat(((RateLimitExceededException) ex).getRetryAfterSeconds()).isEqualTo(4L));

        verify(redisTemplate, times(2)).execute(
                any(RedisScript.class),
                eq(List.of("craft:rl:tenant:acme")),
                eq("60.0"),
                eq("0.001"),
                eq(String.valueOf(fixedClock.millis())),
                eq("120000")
        );
    }
}
