package com.patchcraft.runtime.app.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.patchcraft.runtime.gateway.*;
import com.patchcraft.runtime.orchestrator.dispatch.CommandDispatcher;
import com.patchcraft.runtime.orchestrator.dispatch.InMemoryCommandDispatcher;
import com.patchcraft.runtime.orchestrator.dispatch.RedisStreamCommandDispatcher;
import com.patchcraft.runtime.orchestrator.dispatch.RedisStreamEventConsumer;
import com.patchcraft.runtime.orchestrator.service.TaskOrchestrationService;
import com.patchcraft.runtime.sandbox.DockerClientAdapter;
import com.patchcraft.runtime.sandbox.ProcessDockerClientAdapter;
import com.patchcraft.runtime.sandbox.SandboxPoolProperties;
import com.patchcraft.runtime.sandbox.WarmSandboxPool;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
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
    public WarmSandboxPool warmSandboxPool(SandboxPoolProperties props, DockerClientAdapter adapter) {
        return new WarmSandboxPool(props, adapter);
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
    public RoleBasedModelRouter roleBasedModelRouter(LlmGatewayProperties props) {
        return new RoleBasedModelRouter(props);
    }

    @Bean
    public TenantTokenBucketLimiter tenantTokenBucketLimiter(LlmGatewayProperties props) {
        return new TenantTokenBucketLimiter(props.getTenantRequestsPerMinute());
    }

    @Bean
    public TaskBudgetTracker taskBudgetTracker(LlmGatewayProperties props) {
        return new TaskBudgetTracker(props.getDefaultTaskTokenBudget());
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
            TenantTokenBucketLimiter limiter,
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
