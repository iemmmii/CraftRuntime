package com.patchcraft.runtime.app.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.patchcraft.runtime.gateway.*;
import com.patchcraft.runtime.orchestrator.dispatch.CommandDispatcher;
import com.patchcraft.runtime.orchestrator.dispatch.InMemoryCommandDispatcher;
import com.patchcraft.runtime.orchestrator.dispatch.RedisStreamCommandDispatcher;
import com.patchcraft.runtime.orchestrator.dispatch.RedisStreamEventConsumer;
import com.patchcraft.runtime.orchestrator.lock.DistributedLeaseLock;
import com.patchcraft.runtime.orchestrator.lock.InMemoryDistributedLeaseLock;
import com.patchcraft.runtime.orchestrator.lock.RedisDistributedLeaseLock;
import com.patchcraft.runtime.orchestrator.outbox.RestClientWebhookDeliveryClient;
import com.patchcraft.runtime.orchestrator.outbox.WebhookDeliveryClient;
import com.patchcraft.runtime.orchestrator.outbox.WebhookOutboxService;
import com.patchcraft.runtime.orchestrator.repository.AgentTaskRepository;
import com.patchcraft.runtime.orchestrator.service.TaskOrchestrationService;
import com.patchcraft.runtime.orchestrator.service.TaskTerminalEvent;
import com.patchcraft.runtime.orchestrator.sse.SseEventBroadcaster;
import com.patchcraft.runtime.sandbox.DockerClientAdapter;
import com.patchcraft.runtime.sandbox.ProcessDockerClientAdapter;
import com.patchcraft.runtime.sandbox.SandboxPoolProperties;
import com.patchcraft.runtime.sandbox.WarmSandboxPool;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.event.EventListener;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

@Configuration
@EnableConfigurationProperties({SandboxPoolProperties.class, LlmGatewayProperties.class})
public class CraftRuntimeConfig {

    @Bean
    @ConditionalOnMissingBean
    public DockerClientAdapter dockerClientAdapter(SandboxPoolProperties props) {
        if (props.isUseDockerCli()) {
            return new ProcessDockerClientAdapter();
        }
        return new SimulatedDockerClientAdapter();
    }

    @Bean(initMethod = "preWarm", destroyMethod = "close")
    public WarmSandboxPool warmSandboxPool(
            SandboxPoolProperties props,
            DockerClientAdapter adapter,
            MeterRegistry meterRegistry
    ) {
        WarmSandboxPool pool = new WarmSandboxPool(props, adapter);
        Gauge.builder("craft.sandbox.warm_idle", pool, p -> p.metrics().warmIdleCount())
                .description("Idle pre-warmed sandbox containers ready for instant borrow")
                .register(meterRegistry);
        Gauge.builder("craft.sandbox.active_leases", pool, p -> p.metrics().activeLeaseCount())
                .description("Active leased sandbox containers currently running agent tasks")
                .register(meterRegistry);
        Gauge.builder("craft.sandbox.warm_hit_rate", pool, p -> p.metrics().warmHitRate())
                .description("Ratio of sandbox borrows served from warm pool without cold start")
                .register(meterRegistry);
        Gauge.builder("craft.sandbox.reaped_total", pool, p -> p.metrics().totalReaped())
                .description("Total expired leases and orphaned zombie containers reaped")
                .register(meterRegistry);
        return pool;
    }

    @Bean
    @ConditionalOnProperty(name = "craft.dispatch.mode", havingValue = "redis")
    public CommandDispatcher redisCommandDispatcher(
            StringRedisTemplate redisTemplate,
            ObjectMapper objectMapper,
            @Value("${craft.dispatch.command-stream:agent:commands}") String streamKey
    ) {
        return new RedisStreamCommandDispatcher(redisTemplate, objectMapper, streamKey);
    }

    @Bean(initMethod = "ensureConsumerGroup")
    @ConditionalOnProperty(name = "craft.dispatch.mode", havingValue = "redis")
    public RedisStreamEventConsumer redisStreamEventConsumer(
            StringRedisTemplate redisTemplate,
            ObjectMapper objectMapper,
            TaskOrchestrationService orchestrationService,
            @Value("${craft.dispatch.event-stream:agent:events}") String eventStreamKey,
            @Value("${craft.dispatch.event-group:craft-runtime-ingestors}") String group,
            @Value("${craft.dispatch.consumer-name:ingestor-1}") String consumerName
    ) {
        return new RedisStreamEventConsumer(
                redisTemplate, objectMapper, orchestrationService, eventStreamKey, group, consumerName);
    }

    @Bean
    @ConditionalOnMissingBean
    public CommandDispatcher commandDispatcher() {
        return new InMemoryCommandDispatcher();
    }

    @Bean
    @ConditionalOnProperty(name = "craft.dispatch.mode", havingValue = "redis")
    public DistributedLeaseLock redisDistributedLeaseLock(StringRedisTemplate redisTemplate) {
        return new RedisDistributedLeaseLock(redisTemplate);
    }

    @Bean
    @ConditionalOnMissingBean(DistributedLeaseLock.class)
    public DistributedLeaseLock inMemoryDistributedLeaseLock() {
        return new InMemoryDistributedLeaseLock();
    }

    @Bean
    @ConditionalOnMissingBean
    public WebhookDeliveryClient webhookDeliveryClient() {
        return new RestClientWebhookDeliveryClient();
    }

    @Bean
    public io.micrometer.core.instrument.binder.MeterBinder craftRuntimeOperationalMetrics(
            WebhookOutboxService outboxService,
            DrainStateManager drainStateManager,
            SseEventBroadcaster sseBroadcaster,
            AgentTaskRepository taskRepo
    ) {
        return registry -> {
            io.micrometer.core.instrument.FunctionCounter.builder(
                            "craft.outbox.delivered", outboxService, WebhookOutboxService::getTotalDelivered)
                    .description("Total webhook callbacks successfully delivered by Transactional Outbox")
                    .register(registry);
            io.micrometer.core.instrument.FunctionCounter.builder(
                            "craft.outbox.failed", outboxService, WebhookOutboxService::getTotalFailedAttempts)
                    .description("Total failed webhook delivery attempts")
                    .register(registry);
            io.micrometer.core.instrument.FunctionCounter.builder(
                            "craft.outbox.dead_lettered", outboxService, WebhookOutboxService::getTotalDeadLettered)
                    .description("Total webhook deliveries routed to DEAD_LETTER")
                    .register(registry);
            io.micrometer.core.instrument.FunctionCounter.builder(
                            "craft.outbox.host_circuit_skips", outboxService, WebhookOutboxService::getTotalHostCircuitSkips)
                    .description("Total webhook deliveries skipped due to open per-host failure circuit")
                    .register(registry);
            Gauge.builder("craft.node.draining", drainStateManager, d -> d.isDraining() ? 1.0 : 0.0)
                    .description("1 when CraftRuntime node is draining for rolling upgrade, 0 otherwise")
                    .register(registry);
            Gauge.builder("craft.sse.active_connections", sseBroadcaster, SseEventBroadcaster::totalActiveSubscribers)
                    .description("Active live Server-Sent Event (SSE) trace subscribers")
                    .register(registry);
            io.micrometer.core.instrument.FunctionCounter.builder(
                            "craft.sse.events_broadcast", sseBroadcaster, SseEventBroadcaster::getTotalEventsBroadcast)
                    .description("Total real-time agent events broadcast to live SSE subscribers")
                    .register(registry);
            Gauge.builder("craft.queue.pending_tasks", taskRepo,
                            repo -> repo.countByStatus(com.patchcraft.runtime.common.contract.TaskStatus.PENDING))
                    .description("Queued PENDING tasks awaiting sandbox pool capacity")
                    .register(registry);
        };
    }

    @Bean
    public RoleBasedModelRouter roleBasedModelRouter(LlmGatewayProperties props) {
        return new RoleBasedModelRouter(props);
    }

    @Bean
    @ConditionalOnProperty(name = "craft.dispatch.mode", havingValue = "redis")
    public TenantRateLimiter redisTenantRateLimiter(
            StringRedisTemplate redisTemplate,
            LlmGatewayProperties props
    ) {
        return new RedisLuaTenantRateLimiter(redisTemplate, props.getTenantRequestsPerMinute());
    }

    @Bean
    @ConditionalOnMissingBean(TenantRateLimiter.class)
    public TenantRateLimiter tenantTokenBucketLimiter(LlmGatewayProperties props) {
        return new TenantTokenBucketLimiter(props.getTenantRequestsPerMinute());
    }

    @Bean
    public TaskBudgetTracker taskBudgetTracker(LlmGatewayProperties props, AgentTaskRepository taskRepo) {
        return new TaskBudgetTracker(
                props.getDefaultTaskTokenBudget(),
                taskId -> taskRepo.findById(taskId)
                        .map(t -> new TaskBudgetTracker.BudgetSnapshot(t.getTokenBudget(), t.getTokenUsed()))
        );
    }

    @Bean
    public TerminalTaskBudgetEvictor terminalTaskBudgetEvictor(TaskBudgetTracker tracker) {
        return new TerminalTaskBudgetEvictor(tracker);
    }

    public static final class TerminalTaskBudgetEvictor {
        private final TaskBudgetTracker tracker;

        public TerminalTaskBudgetEvictor(TaskBudgetTracker tracker) {
            this.tracker = tracker;
        }

        @EventListener
        public void onTaskTerminal(TaskTerminalEvent event) {
            tracker.evictTask(event.taskId());
        }
    }

    @Bean
    @ConditionalOnMissingBean
    public UpstreamLlmClient upstreamLlmClient() {
        return new RestClientUpstreamLlmClient();
    }

    @Bean
    public LlmGatewayService llmGatewayService(
            LlmGatewayProperties props,
            RoleBasedModelRouter router,
            TenantRateLimiter limiter,
            TaskBudgetTracker tracker,
            UpstreamLlmClient client,
            MeterRegistry meterRegistry
    ) {
        return new LlmGatewayService(props, router, limiter, tracker, client, meterRegistry);
    }

    /**
     * In-memory simulated Docker adapter used when running standalone without Docker Engine.
     */
    static final class SimulatedDockerClientAdapter implements DockerClientAdapter {
        private final Set<String> live = ConcurrentHashMap.newKeySet();

        @Override
        public String createWarmContainer(SandboxPoolProperties props) {
            String cid = "sim-" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
            live.add(cid);
            return cid;
        }

        @Override
        public boolean isHealthy(String containerId) {
            return live.contains(containerId);
        }

        @Override
        public boolean resetWorkspace(String containerId) {
            return live.contains(containerId);
        }

        @Override
        public void destroyContainer(String containerId) {
            live.remove(containerId);
        }

        @Override
        public Set<String> listManagedContainers() {
            return Set.copyOf(live);
        }
    }
}
