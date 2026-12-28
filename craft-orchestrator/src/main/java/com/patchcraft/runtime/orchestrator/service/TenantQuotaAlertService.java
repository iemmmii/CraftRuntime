package com.patchcraft.runtime.orchestrator.service;

import com.patchcraft.runtime.common.contract.TaskStatus;
import com.patchcraft.runtime.orchestrator.entity.WebhookOutboxStatus;
import com.patchcraft.runtime.orchestrator.repository.AgentTaskRepository;
import com.patchcraft.runtime.orchestrator.repository.WebhookOutboxRepository;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.temporal.ChronoUnit;
import java.util.*;

/**
 * Proactive multi-tenant FinOps quota evaluation, month-end spend forecasting,
 * and cluster-wide operational alert aggregator.
 */
@Service
public class TenantQuotaAlertService {
    private static final List<TaskStatus> ACTIVE_STATUSES = List.of(
            TaskStatus.PENDING,
            TaskStatus.ALLOCATING,
            TaskStatus.RUNNING,
            TaskStatus.WAITING_APPROVAL,
            TaskStatus.RESUMING
    );

    public record QuotaAlertItem(
            String code,
            String severity,
            String message,
            double currentValue,
            double limitValue,
            double utilizationPct
    ) {}

    public record TenantQuotaAlertReport(
            String tenantId,
            String overallStatus,
            String planTier,
            boolean enabled,
            double monthlySpendUsd,
            double monthlyBudgetUsd,
            double budgetBurnPct,
            double projectedMonthEndUsd,
            long activeTasks,
            int maxActiveTasks,
            double concurrencyPct,
            long failedTasks24h,
            long totalTasks24h,
            double failureRatePct,
            List<QuotaAlertItem> alerts,
            Instant evaluatedAt
    ) {}

    public record SystemOperationalAlertReport(
            String overallStatus,
            boolean nodeDraining,
            String circuitBreakerState,
            long queuedPendingTasks,
            long deadLetterWebhooks,
            int tenantsEvaluated,
            int tenantsWithAlerts,
            List<QuotaAlertItem> systemAlerts,
            List<TenantQuotaAlertReport> tenantAlerts,
            Instant evaluatedAt
    ) {}

    private final AgentTaskRepository taskRepo;
    private final TenantPolicyService tenantPolicyService;
    private final WebhookOutboxRepository outboxRepo;
    private final LlmUsageLedgerService llmUsageLedgerService;

    public TenantQuotaAlertService(
            AgentTaskRepository taskRepo,
            TenantPolicyService tenantPolicyService,
            WebhookOutboxRepository outboxRepo,
            LlmUsageLedgerService llmUsageLedgerService
    ) {
        this.taskRepo = taskRepo;
        this.tenantPolicyService = tenantPolicyService;
        this.outboxRepo = outboxRepo;
        this.llmUsageLedgerService = llmUsageLedgerService;
    }

    public TenantQuotaAlertReport evaluateTenant(String tenantId) {
        String cleanTenant = tenantId == null ? "default" : tenantId.trim();
        Instant now = Instant.now();
        TenantPolicyService.EffectiveTenantPolicy policy = tenantPolicyService.getEffectivePolicy(cleanTenant);

        double taskCost = taskRepo.sumCostUsdByTenantId(cleanTenant);
        double ledgerCost = llmUsageLedgerService.getTenantReport(cleanTenant).totalCostUsd();
        double spendUsd = round6(Math.max(taskCost, ledgerCost));

        double budgetUsd = policy.monthlyBudgetUsd();
        double burnPct = budgetUsd > 0.0 ? round2((spendUsd / budgetUsd) * 100.0) : 0.0;

        ZonedDateTime utcNow = now.atZone(ZoneOffset.UTC);
        int dayOfMonth = Math.max(1, utcNow.getDayOfMonth());
        int daysInMonth = utcNow.toLocalDate().lengthOfMonth();
        double projectedUsd = round6(spendUsd * ((double) daysInMonth / (double) dayOfMonth));

        long activeTasks = taskRepo.countByTenantIdAndStatusIn(cleanTenant, ACTIVE_STATUSES);
        int maxActive = Math.max(1, policy.maxActiveTasks());
        double concurrencyPct = round2(((double) activeTasks / (double) maxActive) * 100.0);

        Instant since24h = now.minus(24, ChronoUnit.HOURS);
        long total24h = taskRepo.countByTenantIdAndCreatedAtAfter(cleanTenant, since24h);
        long failed24h = taskRepo.countByTenantIdAndStatusAndCreatedAtAfter(cleanTenant, TaskStatus.FAILED, since24h);
        double failureRatePct = total24h > 0 ? round2(((double) failed24h / (double) total24h) * 100.0) : 0.0;

        List<QuotaAlertItem> alerts = new ArrayList<>();
        if (!policy.enabled()) {
            alerts.add(new QuotaAlertItem(
                    "TENANT_SUSPENDED",
                    "CRITICAL",
                    "Tenant is currently suspended by governance policy",
                    0.0,
                    0.0,
                    100.0
            ));
        }

        if (budgetUsd > 0.0) {
            if (burnPct >= 100.0) {
                alerts.add(new QuotaAlertItem(
                        "BUDGET_EXCEEDED",
                        "EXCEEDED",
                        String.format(Locale.ROOT, "Monthly spend $%.4f reached/exceeded budget $%.2f (%.1f%%)",
                                spendUsd, budgetUsd, burnPct),
                        spendUsd,
                        budgetUsd,
                        burnPct
                ));
            } else if (burnPct >= 95.0) {
                alerts.add(new QuotaAlertItem(
                        "BUDGET_CRITICAL",
                        "CRITICAL",
                        String.format(Locale.ROOT, "Monthly spend at %.1f%% of $%.2f budget", burnPct, budgetUsd),
                        spendUsd,
                        budgetUsd,
                        burnPct
                ));
            } else if (burnPct >= 80.0) {
                alerts.add(new QuotaAlertItem(
                        "BUDGET_WARNING",
                        "WARNING",
                        String.format(Locale.ROOT, "Monthly spend at %.1f%% of $%.2f budget", burnPct, budgetUsd),
                        spendUsd,
                        budgetUsd,
                        burnPct
                ));
            } else if (projectedUsd > budgetUsd && spendUsd > 0.0) {
                alerts.add(new QuotaAlertItem(
                        "BUDGET_PROJECTION_OVERRUN",
                        "WARNING",
                        String.format(Locale.ROOT, "Projected month-end spend $%.4f exceeds $%.2f monthly budget",
                                projectedUsd, budgetUsd),
                        projectedUsd,
                        budgetUsd,
                        round2((projectedUsd / budgetUsd) * 100.0)
                ));
            }
        }

        if (concurrencyPct >= 100.0) {
            alerts.add(new QuotaAlertItem(
                    "CONCURRENCY_AT_LIMIT",
                    "EXCEEDED",
                    String.format(Locale.ROOT, "Active tasks %d/%d at concurrency ceiling", activeTasks, maxActive),
                    activeTasks,
                    maxActive,
                    concurrencyPct
            ));
        } else if (concurrencyPct >= 80.0) {
            alerts.add(new QuotaAlertItem(
                    "CONCURRENCY_HIGH",
                    "WARNING",
                    String.format(Locale.ROOT, "Active tasks %d/%d (%.1f%% capacity)", activeTasks, maxActive, concurrencyPct),
                    activeTasks,
                    maxActive,
                    concurrencyPct
            ));
        }

        if (total24h >= 3 && failureRatePct >= 50.0) {
            alerts.add(new QuotaAlertItem(
                    "FAILURE_RATE_SPIKE",
                    "CRITICAL",
                    String.format(Locale.ROOT, "24h task failure rate is %.1f%% (%d/%d failed)",
                            failureRatePct, failed24h, total24h),
                    failed24h,
                    total24h,
                    failureRatePct
            ));
        } else if (total24h >= 3 && failureRatePct >= 25.0) {
            alerts.add(new QuotaAlertItem(
                    "FAILURE_RATE_ELEVATED",
                    "WARNING",
                    String.format(Locale.ROOT, "24h task failure rate elevated at %.1f%% (%d/%d failed)",
                            failureRatePct, failed24h, total24h),
                    failed24h,
                    total24h,
                    failureRatePct
            ));
        }

        String overall = worstSeverity(alerts);
        return new TenantQuotaAlertReport(
                cleanTenant,
                overall,
                policy.planTier(),
                policy.enabled(),
                spendUsd,
                budgetUsd,
                burnPct,
                projectedUsd,
                activeTasks,
                maxActive,
                concurrencyPct,
                failed24h,
                total24h,
                failureRatePct,
                alerts,
                now
        );
    }

    public SystemOperationalAlertReport evaluateSystem(boolean nodeDraining, String circuitBreakerState) {
        Instant now = Instant.now();
        long queued = taskRepo.countByStatus(TaskStatus.PENDING);
        long deadLetters = outboxRepo.countByStatus(WebhookOutboxStatus.DEAD_LETTER);

        List<QuotaAlertItem> sysAlerts = new ArrayList<>();
        if (nodeDraining) {
            sysAlerts.add(new QuotaAlertItem(
                    "NODE_DRAINING",
                    "WARNING",
                    "Node is currently draining for rolling upgrade (rejecting new tasks with 503)",
                    1.0,
                    1.0,
                    100.0
            ));
        }
        if (circuitBreakerState != null && !"CLOSED".equalsIgnoreCase(circuitBreakerState)) {
            sysAlerts.add(new QuotaAlertItem(
                    "LLM_GATEWAY_CB_DEGRADED",
                    "CRITICAL",
                    "Primary LLM Gateway circuit breaker is " + circuitBreakerState,
                    1.0,
                    1.0,
                    100.0
            ));
        }
        if (deadLetters > 0) {
            sysAlerts.add(new QuotaAlertItem(
                    "OUTBOX_DEAD_LETTERS",
                    "WARNING",
                    deadLetters + " webhook outbox record(s) require dead-letter inspection/replay",
                    deadLetters,
                    0.0,
                    100.0
            ));
        }
        if (queued > 0) {
            sysAlerts.add(new QuotaAlertItem(
                    "QUEUE_BACKPRESSURE",
                    "INFO",
                    queued + " task(s) waiting in priority queue for sandbox capacity",
                    queued,
                    0.0,
                    0.0
            ));
        }

        Set<String> allTenants = new TreeSet<>();
        allTenants.addAll(taskRepo.findDistinctTenantIds());
        for (TenantPolicyService.EffectiveTenantPolicy p : tenantPolicyService.listCustomPolicies()) {
            allTenants.add(p.tenantId());
        }

        List<TenantQuotaAlertReport> alertingTenants = new ArrayList<>();
        List<QuotaAlertItem> combined = new ArrayList<>(sysAlerts);
        for (String tid : allTenants) {
            TenantQuotaAlertReport rep = evaluateTenant(tid);
            if (!"OK".equals(rep.overallStatus())) {
                alertingTenants.add(rep);
                combined.addAll(rep.alerts());
            }
        }
        alertingTenants.sort(
                Comparator.comparingInt((TenantQuotaAlertReport r) -> severityRank(r.overallStatus())).reversed()
                        .thenComparing(Comparator.comparingDouble(TenantQuotaAlertReport::budgetBurnPct).reversed())
        );

        return new SystemOperationalAlertReport(
                worstSeverity(combined),
                nodeDraining,
                circuitBreakerState != null ? circuitBreakerState : "UNKNOWN",
                queued,
                deadLetters,
                allTenants.size(),
                alertingTenants.size(),
                sysAlerts,
                alertingTenants,
                now
        );
    }

    private static int severityRank(String severity) {
        if ("EXCEEDED".equals(severity)) return 4;
        if ("CRITICAL".equals(severity)) return 3;
        if ("WARNING".equals(severity)) return 2;
        if ("INFO".equals(severity)) return 1;
        return 0;
    }

    private static String worstSeverity(List<QuotaAlertItem> alerts) {
        String best = "OK";
        int bestRank = 0;
        for (QuotaAlertItem a : alerts) {
            int r = severityRank(a.severity());
            if (r > bestRank) {
                bestRank = r;
                best = a.severity();
            }
        }
        return best;
    }

    private static double round2(double v) {
        return Math.round(v * 100.0) / 100.0;
    }

    private static double round6(double v) {
        return Math.round(v * 1_000_000.0) / 1_000_000.0;
    }
}
