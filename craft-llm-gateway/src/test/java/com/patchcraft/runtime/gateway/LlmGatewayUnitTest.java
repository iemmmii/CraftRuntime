package com.patchcraft.runtime.gateway;

import com.patchcraft.runtime.common.exception.BudgetExceededException;
import com.patchcraft.runtime.common.exception.RateLimitExceededException;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LlmGatewayUnitTest {

    @Test
    void roleRouterDirectsSubagentAndCompressorToFastModel() {
        LlmGatewayProperties props = new LlmGatewayProperties();
        props.setPrimaryModel("deepseek-reasoner");
        props.setFastModel("deepseek-chat");
        RoleBasedModelRouter router = new RoleBasedModelRouter(props);

        assertThat(router.resolveModel("compressor", "ignored")).isEqualTo("deepseek-chat");
        assertThat(router.resolveModel("subagent", "ignored")).isEqualTo("deepseek-chat");
        assertThat(router.resolveModel("planner", "ignored")).isEqualTo("deepseek-reasoner");
        assertThat(router.resolveModel("executor", "ignored")).isEqualTo("deepseek-reasoner");
        assertThat(router.resolveModel(null, "custom-model")).isEqualTo("custom-model");
    }

    @Test
    void tokenBucketEnforcesTenantRateLimitAndRefillsOverTime() {
        AtomicReference<Instant> now = new AtomicReference<>(Instant.parse("2026-12-20T12:00:00Z"));
        Clock clock = new Clock() {
            @Override public ZoneOffset getZone() { return ZoneOffset.UTC; }
            @Override public Clock withZone(java.time.ZoneId zone) { return this; }
            @Override public Instant instant() { return now.get(); }
        };

        // 2 requests per minute -> burst 2, refill 1 token every 30s
        TenantTokenBucketLimiter limiter = new TenantTokenBucketLimiter(2, clock);
        limiter.checkAndConsume("tenant-1");
        limiter.checkAndConsume("tenant-1");
        assertThatThrownBy(() -> limiter.checkAndConsume("tenant-1"))
                .isInstanceOf(RateLimitExceededException.class);

        // Tenant isolation: tenant-2 unaffected
        limiter.checkAndConsume("tenant-2");

        // Advance 31s -> 1 token refilled for tenant-1
        now.set(Instant.parse("2026-12-20T12:00:31Z"));
        limiter.checkAndConsume("tenant-1");

        // Dynamic per-tenant RPM override (e.g., Flyway V5 TenantPolicy starter tier rpmLimit=1)
        limiter.checkAndConsume("tenant-starter", 1);
        assertThatThrownBy(() -> limiter.checkAndConsume("tenant-starter", 1))
                .isInstanceOf(RateLimitExceededException.class);
    }

    @Test
    void budgetTrackerTracksUsageAndThrows402WhenExhausted() {
        TaskBudgetTracker tracker = new TaskBudgetTracker(1000);
        tracker.setBudget("task-budget", 500);
        tracker.assertWithinBudget("task-budget");
        tracker.recordUsage("task-budget", 300, 100, 200);
        assertThat(tracker.getUsedTokens("task-budget")).isEqualTo(400);
        assertThat(tracker.getCachedTokens("task-budget")).isEqualTo(200);
        tracker.assertWithinBudget("task-budget");

        tracker.recordUsage("task-budget", 100, 50, 0);
        assertThatThrownBy(() -> tracker.assertWithinBudget("task-budget"))
                .isInstanceOf(BudgetExceededException.class);
    }

    @Test
    void budgetTrackerHydratesPersistedUsageAfterRestartCacheEviction() {
        TaskBudgetTracker tracker = new TaskBudgetTracker(
                100_000,
                taskId -> "task-restarted".equals(taskId)
                        ? java.util.Optional.of(new TaskBudgetTracker.BudgetSnapshot(2000, 2100))
                        : java.util.Optional.empty()
        );
        // Simulate empty in-memory cache after pod restart -> hydrates from DB and blocks with 402 immediately!
        assertThatThrownBy(() -> tracker.assertWithinBudget("task-restarted"))
                .isInstanceOf(BudgetExceededException.class);
        assertThat(tracker.getUsedTokens("task-restarted")).isEqualTo(2100);
    }
}
