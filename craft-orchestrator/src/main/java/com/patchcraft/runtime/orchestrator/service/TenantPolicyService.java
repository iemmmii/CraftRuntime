package com.patchcraft.runtime.orchestrator.service;

import com.patchcraft.runtime.orchestrator.entity.TenantPolicyEntity;
import com.patchcraft.runtime.orchestrator.repository.TenantPolicyRepository;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

/**
 * Multi-tenant dynamic governance policy service backed by Flyway V5 (`tenant_policy`) with
 * short-TTL in-memory caching and immediate write-through invalidation on admin updates.
 */
@Service
public class TenantPolicyService {
    private static final long CACHE_TTL_MILLIS = 5_000L;

    public record EffectiveTenantPolicy(
            String tenantId,
            String planTier,
            boolean enabled,
            int maxActiveTasks,
            long maxTokenBudgetPerTask,
            int rpmLimit,
            double monthlyBudgetUsd,
            Set<String> allowedModels,
            boolean customPolicy,
            boolean hasCustomWebhookSecret
    ) {
        public boolean isModelAllowed(String candidateModel) {
            if (allowedModels == null || allowedModels.isEmpty() || candidateModel == null || candidateModel.isBlank()) {
                return true;
            }
            String norm = candidateModel.trim().toLowerCase(Locale.ROOT);
            String stripped = norm.contains("/") ? norm.substring(norm.lastIndexOf('/') + 1) : norm;
            for (String allowed : allowedModels) {
                String aNorm = allowed.trim().toLowerCase(Locale.ROOT);
                String aStripped = aNorm.contains("/") ? aNorm.substring(aNorm.lastIndexOf('/') + 1) : aNorm;
                if (norm.equals(aNorm) || stripped.equals(aStripped)) {
                    return true;
                }
            }
            return false;
        }
    }

    public record PlanTierPreset(
            String planTier,
            int maxActiveTasks,
            long maxTokenBudgetPerTask,
            int rpmLimit,
            double monthlyBudgetUsd,
            String description
    ) {}

    public List<PlanTierPreset> listPlanTierPresets() {
        return List.of(
                new PlanTierPreset("FREE", 2, 50_000L, 10, 5.0, "Evaluation tier with tight concurrency & spend guardrails"),
                new PlanTierPreset("STARTER", 8, 120_000L, 60, 50.0, "Small engineering team preset"),
                new PlanTierPreset("PRO", 32, 500_000L, 300, 500.0, "Production CI/CD & multi-repo automation"),
                new PlanTierPreset("ENTERPRISE", 256, 2_000_000L, 2_000, 0.0, "Dedicated high-throughput enterprise cluster (unlimited USD cap)")
        );
    }

    public record UpsertPolicyCommand(
            String planTier,
            Boolean enabled,
            Integer maxActiveTasks,
            Long maxTokenBudgetPerTask,
            Integer rpmLimit,
            Double monthlyBudgetUsd,
            Set<String> allowedModels,
            String webhookSigningSecret
    ) {}

    private record CachedEntry(EffectiveTenantPolicy policy, long expiresAtMillis) {}

    private final TenantPolicyRepository policyRepo;
    private final ConcurrentHashMap<String, CachedEntry> cache = new ConcurrentHashMap<>();
    private volatile int defaultMaxActiveTasks;
    private volatile int defaultRpmLimit;
    private volatile long defaultMaxTokenBudgetPerTask;

    public TenantPolicyService(
            TenantPolicyRepository policyRepo,
            @Value("${craft.tenant.max-active-tasks:64}") int defaultMaxActiveTasks,
            @Value("${craft.llm-gateway.tenant-requests-per-minute:60}") int defaultRpmLimit,
            @Value("${craft.tenant.max-token-budget-per-task:1000000}") long defaultMaxTokenBudgetPerTask
    ) {
        this.policyRepo = policyRepo;
        this.defaultMaxActiveTasks = Math.max(1, defaultMaxActiveTasks);
        this.defaultRpmLimit = Math.max(1, defaultRpmLimit);
        this.defaultMaxTokenBudgetPerTask = Math.max(1_000L, defaultMaxTokenBudgetPerTask);
    }

    public void setDefaultMaxActiveTasks(int defaultMaxActiveTasks) {
        this.defaultMaxActiveTasks = Math.max(1, defaultMaxActiveTasks);
        this.cache.clear();
    }

    public EffectiveTenantPolicy getEffectivePolicy(String tenantId) {
        if (tenantId == null || tenantId.isBlank()) {
            return defaultPolicy("default");
        }
        String key = tenantId.trim();
        long now = System.currentTimeMillis();
        CachedEntry hit = cache.get(key);
        if (hit != null && hit.expiresAtMillis() > now) {
            return hit.policy();
        }
        EffectiveTenantPolicy loaded = policyRepo.findById(key)
                .map(this::toEffective)
                .orElseGet(() -> defaultPolicy(key));
        cache.put(key, new CachedEntry(loaded, now + CACHE_TTL_MILLIS));
        return loaded;
    }

    @Transactional
    public EffectiveTenantPolicy upsertPolicy(String tenantId, UpsertPolicyCommand cmd) {
        if (tenantId == null || tenantId.isBlank() || tenantId.trim().length() > 64) {
            throw new IllegalArgumentException("tenantId must be 1..64 non-blank characters");
        }
        String key = tenantId.trim();
        TenantPolicyEntity entity = policyRepo.findById(key).orElseGet(() -> {
            TenantPolicyEntity e = new TenantPolicyEntity();
            e.setTenantId(key);
            e.setPlanTier("STANDARD");
            e.setEnabled(true);
            e.setMaxActiveTasks(defaultMaxActiveTasks);
            e.setMaxTokenBudgetPerTask(defaultMaxTokenBudgetPerTask);
            e.setRpmLimit(defaultRpmLimit);
            e.setMonthlyBudgetUsd(0.0);
            return e;
        });

        if (cmd.planTier() != null) {
            String tier = cmd.planTier().trim().toUpperCase(Locale.ROOT);
            if (tier.isEmpty() || tier.length() > 32) {
                throw new IllegalArgumentException("planTier must be 1..32 characters");
            }
            entity.setPlanTier(tier);
        }
        if (cmd.enabled() != null) {
            entity.setEnabled(cmd.enabled());
        }
        if (cmd.maxActiveTasks() != null) {
            if (cmd.maxActiveTasks() < 1 || cmd.maxActiveTasks() > 10_000) {
                throw new IllegalArgumentException("maxActiveTasks must be between 1 and 10000");
            }
            entity.setMaxActiveTasks(cmd.maxActiveTasks());
        }
        if (cmd.maxTokenBudgetPerTask() != null) {
            if (cmd.maxTokenBudgetPerTask() < 1_000L || cmd.maxTokenBudgetPerTask() > 100_000_000L) {
                throw new IllegalArgumentException("maxTokenBudgetPerTask must be between 1000 and 100000000");
            }
            entity.setMaxTokenBudgetPerTask(cmd.maxTokenBudgetPerTask());
        }
        if (cmd.rpmLimit() != null) {
            if (cmd.rpmLimit() < 1 || cmd.rpmLimit() > 100_000) {
                throw new IllegalArgumentException("rpmLimit must be between 1 and 100000");
            }
            entity.setRpmLimit(cmd.rpmLimit());
        }
        if (cmd.monthlyBudgetUsd() != null) {
            if (Double.isNaN(cmd.monthlyBudgetUsd()) || Double.isInfinite(cmd.monthlyBudgetUsd()) || cmd.monthlyBudgetUsd() < 0.0) {
                throw new IllegalArgumentException("monthlyBudgetUsd must be >= 0 (0 = unlimited)");
            }
            entity.setMonthlyBudgetUsd(cmd.monthlyBudgetUsd());
        }
        if (cmd.allowedModels() != null) {
            List<String> cleaned = cmd.allowedModels().stream()
                    .filter(Objects::nonNull)
                    .map(String::trim)
                    .filter(s -> !s.isEmpty())
                    .distinct()
                    .sorted()
                    .toList();
            entity.setAllowedModelsCsv(cleaned.isEmpty() ? null : String.join(",", cleaned));
        }
        if (cmd.webhookSigningSecret() != null) {
            String trimmedSecret = cmd.webhookSigningSecret().trim();
            if (trimmedSecret.isEmpty()) {
                entity.setWebhookSigningSecret(null);
            } else {
                if (trimmedSecret.length() < 8 || trimmedSecret.length() > 128) {
                    throw new IllegalArgumentException("webhookSigningSecret must be between 8 and 128 characters");
                }
                entity.setWebhookSigningSecret(trimmedSecret);
            }
        }
        entity.setUpdatedAt(Instant.now());
        TenantPolicyEntity saved = policyRepo.saveAndFlush(entity);
        EffectiveTenantPolicy effective = toEffective(saved);
        cache.put(key, new CachedEntry(effective, System.currentTimeMillis() + CACHE_TTL_MILLIS));
        return effective;
    }

    public record RotatedWebhookSecret(
            String tenantId,
            String secretPrefix,
            String webhookSigningSecret,
            Instant rotatedAt
    ) {}

    /**
     * Generates a new cryptographically secure `whsec_<32hex>` outbound signing secret,
     * saves it into V10 `tenant_policy.webhook_signing_secret`, and returns plaintext ONCE.
     */
    @Transactional
    public RotatedWebhookSecret rotateWebhookSecret(String tenantId) {
        if (tenantId == null || tenantId.isBlank()) {
            throw new IllegalArgumentException("tenantId is required");
        }
        byte[] rnd = new byte[16];
        new java.security.SecureRandom().nextBytes(rnd);
        String newSecret = "whsec_" + HexFormat.of().formatHex(rnd);
        upsertPolicy(tenantId.trim(), new UpsertPolicyCommand(null, null, null, null, null, null, null, newSecret));
        return new RotatedWebhookSecret(
                tenantId.trim(),
                newSecret.substring(0, 12) + "...",
                newSecret,
                Instant.now()
        );
    }

    @Transactional
    public void deletePolicy(String tenantId) {
        if (tenantId == null || tenantId.isBlank()) {
            return;
        }
        String key = tenantId.trim();
        policyRepo.deleteById(key);
        cache.remove(key);
    }

    @Transactional(readOnly = true)
    public List<EffectiveTenantPolicy> listCustomPolicies() {
        return policyRepo.findAll().stream()
                .map(this::toEffective)
                .sorted(Comparator.comparing(EffectiveTenantPolicy::tenantId))
                .toList();
    }

    /**
     * Resolves a tenant's custom outbound HMAC-SHA256 webhook signing secret (if configured),
     * falling back to the platform default secret. Never exposed via HTTP policy responses.
     */
    @Transactional(readOnly = true)
    public String resolveWebhookSigningSecret(String tenantId, String defaultSecret) {
        if (tenantId == null || tenantId.isBlank()) {
            return defaultSecret;
        }
        return policyRepo.findById(tenantId.trim())
                .map(TenantPolicyEntity::getWebhookSigningSecret)
                .filter(s -> s != null && !s.isBlank())
                .orElse(defaultSecret);
    }

    private EffectiveTenantPolicy defaultPolicy(String tenantId) {
        return new EffectiveTenantPolicy(
                tenantId,
                "STANDARD",
                true,
                defaultMaxActiveTasks,
                defaultMaxTokenBudgetPerTask,
                defaultRpmLimit,
                0.0,
                Set.of(),
                false,
                false
        );
    }

    private EffectiveTenantPolicy toEffective(TenantPolicyEntity e) {
        Set<String> models = (e.getAllowedModelsCsv() == null || e.getAllowedModelsCsv().isBlank())
                ? Set.of()
                : Arrays.stream(e.getAllowedModelsCsv().split(","))
                        .map(String::trim)
                        .filter(s -> !s.isEmpty())
                        .collect(Collectors.toUnmodifiableSet());
        return new EffectiveTenantPolicy(
                e.getTenantId(),
                e.getPlanTier(),
                e.isEnabled(),
                e.getMaxActiveTasks(),
                e.getMaxTokenBudgetPerTask(),
                e.getRpmLimit(),
                e.getMonthlyBudgetUsd(),
                models,
                true,
                e.getWebhookSigningSecret() != null && !e.getWebhookSigningSecret().isBlank()
        );
    }
}
