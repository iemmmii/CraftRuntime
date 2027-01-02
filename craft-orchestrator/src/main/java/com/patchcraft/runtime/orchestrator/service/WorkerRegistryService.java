package com.patchcraft.runtime.orchestrator.service;

import com.patchcraft.runtime.orchestrator.entity.WorkerNodeEntity;
import com.patchcraft.runtime.orchestrator.lock.DistributedLeaseLock;
import com.patchcraft.runtime.orchestrator.repository.WorkerNodeRepository;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Distributed Python Worker Fleet Registry tracking live heartbeats, advertised capabilities,
 * concurrency capacity, leader-elected stale/offline pod reconciliation, Prometheus gauges,
 * and admin-controlled per-worker graceful draining.
 */
@Service
public class WorkerRegistryService {
    private static final Logger log = LoggerFactory.getLogger(WorkerRegistryService.class);
    private static final long DEFAULT_STALE_SECONDS = 60L;
    private static final long DEFAULT_OFFLINE_SECONDS = 180L;
    private static final String RECONCILE_LEASE_KEY = "craft:lease:worker-fleet-reconcile";

    public record WorkerHeartbeatRequest(
            String workerId,
            String hostname,
            String version,
            List<String> supportedModels,
            List<String> capabilities,
            Integer maxConcurrency,
            Integer activeTasks
    ) {}

    public record WorkerHeartbeatAck(
            String workerId,
            boolean draining,
            String status,
            Instant serverTime
    ) {}

    public record WorkerNodeView(
            String workerId,
            String hostname,
            String version,
            List<String> supportedModels,
            List<String> capabilities,
            int maxConcurrency,
            int activeTasks,
            boolean draining,
            String status,
            long secondsSinceHeartbeat,
            Instant lastHeartbeatAt,
            Instant registeredAt
    ) {}

    public record WorkerFleetSnapshot(
            int totalWorkers,
            int onlineWorkers,
            int drainingWorkers,
            int staleWorkers,
            int offlineWorkers,
            int totalCapacity,
            int activeTasks,
            double utilizationPct,
            List<WorkerNodeView> workers
    ) {}

    public record WorkerReconcileReport(
            int totalScanned,
            int onlineWorkers,
            int drainingWorkers,
            int staleWorkers,
            int offlineWorkers,
            int prunedWorkers,
            List<String> prunedWorkerIds,
            Instant reconciledAt
    ) {}

    public record WorkerMatchRequest(
            String requiredModel,
            List<String> requiredCapabilities,
            Long staleAfterSeconds
    ) {}

    public record WorkerCandidateScore(
            String workerId,
            String hostname,
            int activeTasks,
            int maxConcurrency,
            double utilizationPct,
            int availableSlots
    ) {}

    public record WorkerPlacementDecision(
            boolean matched,
            String selectedWorkerId,
            String selectedHostname,
            double selectedUtilizationPct,
            int eligibleCount,
            String reason,
            List<WorkerCandidateScore> candidates
    ) {}

    private final WorkerNodeRepository workerRepo;
    private final DistributedLeaseLock leaseLock;
    private final Counter placementMatchedCounter;
    private final Counter placementUnmatchedCounter;
    private Clock clock = Clock.systemUTC();

    private final AtomicInteger onlineGauge = new AtomicInteger(0);
    private final AtomicInteger drainingGauge = new AtomicInteger(0);
    private final AtomicInteger staleGauge = new AtomicInteger(0);
    private final AtomicInteger offlineGauge = new AtomicInteger(0);
    private final AtomicInteger activeTasksGauge = new AtomicInteger(0);
    private final AtomicInteger totalCapacityGauge = new AtomicInteger(0);

    @Autowired
    public WorkerRegistryService(
            WorkerNodeRepository workerRepo,
            DistributedLeaseLock leaseLock,
            MeterRegistry meterRegistry
    ) {
        this.workerRepo = workerRepo;
        this.leaseLock = leaseLock;
        if (meterRegistry != null) {
            this.placementMatchedCounter = Counter.builder("craft.workers.placement.matched")
                    .description("Capability-aware worker placement matches succeeded")
                    .register(meterRegistry);
            this.placementUnmatchedCounter = Counter.builder("craft.workers.placement.unmatched")
                    .description("Capability-aware worker placement queries with no eligible worker")
                    .register(meterRegistry);
            Gauge.builder("craft.workers.online", onlineGauge, AtomicInteger::get)
                    .description("Registered Python workers currently healthy and accepting tasks")
                    .register(meterRegistry);
            Gauge.builder("craft.workers.draining", drainingGauge, AtomicInteger::get)
                    .description("Registered Python workers currently draining gracefully")
                    .register(meterRegistry);
            Gauge.builder("craft.workers.stale", staleGauge, AtomicInteger::get)
                    .description("Registered Python workers that missed recent heartbeats")
                    .register(meterRegistry);
            Gauge.builder("craft.workers.offline", offlineGauge, AtomicInteger::get)
                    .description("Registered Python workers classified offline beyond offline threshold")
                    .register(meterRegistry);
            Gauge.builder("craft.workers.active_tasks", activeTasksGauge, AtomicInteger::get)
                    .description("Active tasks reported across online and draining Python workers")
                    .register(meterRegistry);
            Gauge.builder("craft.workers.capacity", totalCapacityGauge, AtomicInteger::get)
                    .description("Total concurrency slots advertised by online Python workers")
                    .register(meterRegistry);
        } else {
            this.placementMatchedCounter = null;
            this.placementUnmatchedCounter = null;
        }
    }

    public WorkerRegistryService(WorkerNodeRepository workerRepo) {
        this(workerRepo, null, null);
    }

    public void setClock(Clock clock) {
        this.clock = clock;
    }

    @Transactional
    public WorkerHeartbeatAck recordHeartbeat(WorkerHeartbeatRequest req) {
        if (req == null || req.workerId() == null || req.workerId().isBlank()) {
            throw new IllegalArgumentException("workerId is required");
        }
        String wid = req.workerId().trim();
        if (wid.length() > 64) {
            throw new IllegalArgumentException("workerId exceeds 64 chars");
        }
        Instant now = clock.instant();
        WorkerNodeEntity entity = workerRepo.findById(wid).orElseGet(() -> {
            WorkerNodeEntity created = new WorkerNodeEntity();
            created.setWorkerId(wid);
            created.setRegisteredAt(now);
            return created;
        });

        entity.setHostname(req.hostname() != null && !req.hostname().isBlank() ? req.hostname().trim() : "unknown");
        entity.setVersion(req.version() != null && !req.version().isBlank() ? req.version().trim() : "0.1.0");
        if (req.supportedModels() != null && !req.supportedModels().isEmpty()) {
            entity.setSupportedModels(joinSanitizedCsv(req.supportedModels(), 512));
        }
        if (req.capabilities() != null && !req.capabilities().isEmpty()) {
            entity.setCapabilities(joinSanitizedCsv(req.capabilities(), 512));
        }
        entity.setMaxConcurrency(req.maxConcurrency() != null ? Math.max(1, Math.min(256, req.maxConcurrency())) : 4);
        entity.setActiveTasks(req.activeTasks() != null ? Math.max(0, req.activeTasks()) : 0);
        entity.setLastHeartbeatAt(now);
        WorkerNodeEntity saved = workerRepo.save(entity);
        refreshGaugesInternal(now, DEFAULT_STALE_SECONDS, DEFAULT_OFFLINE_SECONDS);
        String status = saved.isDraining() ? "DRAINING" : "ONLINE";
        return new WorkerHeartbeatAck(saved.getWorkerId(), saved.isDraining(), status, now);
    }

    @Transactional
    public WorkerNodeView setWorkerDraining(String workerId, boolean draining) {
        WorkerNodeEntity e = workerRepo.findById(workerId)
                .orElseThrow(() -> new NoSuchElementException("Worker node not found: " + workerId));
        e.setDraining(draining);
        WorkerNodeEntity saved = workerRepo.save(e);
        Instant now = clock.instant();
        refreshGaugesInternal(now, DEFAULT_STALE_SECONDS, DEFAULT_OFFLINE_SECONDS);
        return toView(saved, now, DEFAULT_STALE_SECONDS, DEFAULT_OFFLINE_SECONDS);
    }

    @Transactional
    public void deregisterWorker(String workerId) {
        WorkerNodeEntity e = workerRepo.findById(workerId)
                .orElseThrow(() -> new NoSuchElementException("Worker node not found: " + workerId));
        workerRepo.delete(e);
        refreshGaugesInternal(clock.instant(), DEFAULT_STALE_SECONDS, DEFAULT_OFFLINE_SECONDS);
    }

    @Transactional(readOnly = true)
    public WorkerFleetSnapshot getFleetSnapshot(long staleAfterSeconds) {
        return getFleetSnapshot(staleAfterSeconds, null, null, false);
    }

    @Transactional(readOnly = true)
    public WorkerFleetSnapshot getFleetSnapshot(
            long staleAfterSeconds,
            String requiredCapability,
            String requiredModel,
            boolean onlyHealthy
    ) {
        long staleWindow = staleAfterSeconds > 0 ? staleAfterSeconds : DEFAULT_STALE_SECONDS;
        long offlineWindow = Math.max(staleWindow * 3L, DEFAULT_OFFLINE_SECONDS);
        Instant now = clock.instant();
        List<WorkerNodeEntity> all = workerRepo.findAllByOrderByLastHeartbeatAtDesc();
        String capFilter = requiredCapability != null && !requiredCapability.isBlank()
                ? requiredCapability.trim().toLowerCase(Locale.ROOT) : null;
        String modelFilter = requiredModel != null && !requiredModel.isBlank()
                ? requiredModel.trim().toLowerCase(Locale.ROOT) : null;

        List<WorkerNodeView> views = new ArrayList<>();
        int online = 0;
        int draining = 0;
        int stale = 0;
        int offline = 0;
        int capacity = 0;
        int active = 0;
        for (WorkerNodeEntity e : all) {
            WorkerNodeView v = toView(e, now, staleWindow, offlineWindow);
            if (capFilter != null && v.capabilities().stream().noneMatch(c -> c.toLowerCase(Locale.ROOT).equals(capFilter))) {
                continue;
            }
            if (modelFilter != null && v.supportedModels().stream().noneMatch(m -> m.toLowerCase(Locale.ROOT).equals(modelFilter))) {
                continue;
            }
            if (onlyHealthy && (!"ONLINE".equals(v.status()) || v.activeTasks() >= v.maxConcurrency())) {
                continue;
            }
            views.add(v);
            switch (v.status()) {
                case "ONLINE" -> {
                    online++;
                    capacity += v.maxConcurrency();
                    active += v.activeTasks();
                }
                case "DRAINING" -> {
                    draining++;
                    active += v.activeTasks();
                }
                case "STALE" -> stale++;
                default -> offline++;
            }
        }
        if (capFilter == null && modelFilter == null && !onlyHealthy) {
            onlineGauge.set(online);
            drainingGauge.set(draining);
            staleGauge.set(stale);
            offlineGauge.set(offline);
            activeTasksGauge.set(active);
            totalCapacityGauge.set(capacity);
        }
        double util = capacity > 0 ? Math.round(((double) active / capacity) * 10_000.0) / 100.0 : 0.0;
        return new WorkerFleetSnapshot(views.size(), online, draining, stale, offline, capacity, active, util, views);
    }

    /**
     * Least-loaded, capability-aware worker placement selector:
     * picks the healthiest ONLINE worker with spare concurrency slots that satisfies
     * the requested model and every required capability, minimizing cluster load skew.
     */
    @Transactional(readOnly = true)
    public WorkerPlacementDecision selectBestWorker(WorkerMatchRequest req) {
        long staleWindow = (req != null && req.staleAfterSeconds() != null && req.staleAfterSeconds() > 0)
                ? req.staleAfterSeconds() : DEFAULT_STALE_SECONDS;
        long offlineWindow = Math.max(staleWindow * 3L, DEFAULT_OFFLINE_SECONDS);
        String reqModel = (req != null && req.requiredModel() != null && !req.requiredModel().isBlank())
                ? req.requiredModel().trim().toLowerCase(Locale.ROOT) : null;
        List<String> reqCaps = (req != null && req.requiredCapabilities() != null)
                ? req.requiredCapabilities().stream()
                        .filter(Objects::nonNull)
                        .map(s -> s.trim().toLowerCase(Locale.ROOT))
                        .filter(s -> !s.isEmpty())
                        .distinct()
                        .toList()
                : List.of();

        Instant now = clock.instant();
        List<WorkerNodeEntity> all = workerRepo.findAllByOrderByLastHeartbeatAtDesc();
        List<WorkerNodeView> eligible = new ArrayList<>();
        for (WorkerNodeEntity e : all) {
            WorkerNodeView v = toView(e, now, staleWindow, offlineWindow);
            if (!"ONLINE".equals(v.status()) || v.activeTasks() >= v.maxConcurrency()) {
                continue;
            }
            if (reqModel != null && v.supportedModels().stream().noneMatch(m -> m.toLowerCase(Locale.ROOT).equals(reqModel))) {
                continue;
            }
            if (!reqCaps.isEmpty()) {
                Set<String> workerCaps = new HashSet<>();
                for (String c : v.capabilities()) {
                    workerCaps.add(c.toLowerCase(Locale.ROOT));
                }
                if (!workerCaps.containsAll(reqCaps)) {
                    continue;
                }
            }
            eligible.add(v);
        }

        eligible.sort(Comparator
                .comparingDouble((WorkerNodeView v) -> (double) v.activeTasks() / Math.max(1, v.maxConcurrency()))
                .thenComparingInt(v -> -(v.maxConcurrency() - v.activeTasks()))
                .thenComparingLong(WorkerNodeView::secondsSinceHeartbeat)
                .thenComparing(WorkerNodeView::workerId));

        List<WorkerCandidateScore> scored = eligible.stream()
                .map(v -> new WorkerCandidateScore(
                        v.workerId(),
                        v.hostname(),
                        v.activeTasks(),
                        v.maxConcurrency(),
                        Math.round(((double) v.activeTasks() / Math.max(1, v.maxConcurrency())) * 10_000.0) / 100.0,
                        Math.max(0, v.maxConcurrency() - v.activeTasks())
                ))
                .toList();

        if (scored.isEmpty()) {
            if (placementUnmatchedCounter != null) {
                placementUnmatchedCounter.increment();
            }
            return new WorkerPlacementDecision(
                    false,
                    null,
                    null,
                    0.0,
                    0,
                    "No ONLINE worker with spare capacity matches model=" + (reqModel != null ? reqModel : "*")
                            + " capabilities=" + reqCaps,
                    List.of()
            );
        }

        if (placementMatchedCounter != null) {
            placementMatchedCounter.increment();
        }
        WorkerCandidateScore best = scored.get(0);
        return new WorkerPlacementDecision(
                true,
                best.workerId(),
                best.hostname(),
                best.utilizationPct(),
                scored.size(),
                "Selected least-loaded eligible worker (" + best.activeTasks() + "/" + best.maxConcurrency() + " active)",
                scored
        );
    }

    @Scheduled(fixedDelayString = "${craft.workers.reconcile-interval-ms:30000}")
    public void scheduledReconcileWorkers() {
        if (leaseLock == null) {
            reconcileStaleWorkers(DEFAULT_STALE_SECONDS, DEFAULT_OFFLINE_SECONDS, false);
            return;
        }
        Optional<String> token = leaseLock.tryAcquire(RECONCILE_LEASE_KEY, Duration.ofSeconds(25));
        if (token.isEmpty()) {
            return;
        }
        try {
            WorkerReconcileReport report = reconcileStaleWorkers(DEFAULT_STALE_SECONDS, DEFAULT_OFFLINE_SECONDS, false);
            if (report.staleWorkers() > 0 || report.offlineWorkers() > 0) {
                log.warn("Worker fleet reconcile detected stale={} offline={} (online={} draining={})",
                        report.staleWorkers(), report.offlineWorkers(), report.onlineWorkers(), report.drainingWorkers());
            }
        } finally {
            leaseLock.release(RECONCILE_LEASE_KEY, token.get());
        }
    }

    @Transactional
    public WorkerReconcileReport reconcileStaleWorkers(
            long staleAfterSeconds,
            long offlineAfterSeconds,
            boolean pruneOffline
    ) {
        long staleWindow = staleAfterSeconds > 0 ? staleAfterSeconds : DEFAULT_STALE_SECONDS;
        long offlineWindow = offlineAfterSeconds > staleWindow ? offlineAfterSeconds : Math.max(staleWindow * 3L, DEFAULT_OFFLINE_SECONDS);
        Instant now = clock.instant();
        List<WorkerNodeEntity> all = workerRepo.findAllByOrderByLastHeartbeatAtDesc();
        int online = 0;
        int draining = 0;
        int stale = 0;
        int offline = 0;
        int capacity = 0;
        int active = 0;
        List<String> prunedIds = new ArrayList<>();
        List<WorkerNodeEntity> toDelete = new ArrayList<>();

        for (WorkerNodeEntity e : all) {
            WorkerNodeView v = toView(e, now, staleWindow, offlineWindow);
            switch (v.status()) {
                case "ONLINE" -> {
                    online++;
                    capacity += v.maxConcurrency();
                    active += v.activeTasks();
                }
                case "DRAINING" -> {
                    draining++;
                    active += v.activeTasks();
                }
                case "STALE" -> stale++;
                default -> {
                    offline++;
                    if (pruneOffline) {
                        toDelete.add(e);
                        prunedIds.add(e.getWorkerId());
                    }
                }
            }
        }
        if (!toDelete.isEmpty()) {
            workerRepo.deleteAll(toDelete);
            offline -= toDelete.size();
        }
        onlineGauge.set(online);
        drainingGauge.set(draining);
        staleGauge.set(stale);
        offlineGauge.set(offline);
        activeTasksGauge.set(active);
        totalCapacityGauge.set(capacity);
        return new WorkerReconcileReport(all.size(), online, draining, stale, offline, prunedIds.size(), prunedIds, now);
    }

    private void refreshGaugesInternal(Instant now, long staleWindow, long offlineWindow) {
        List<WorkerNodeEntity> all = workerRepo.findAllByOrderByLastHeartbeatAtDesc();
        int online = 0, draining = 0, stale = 0, offline = 0, capacity = 0, active = 0;
        for (WorkerNodeEntity e : all) {
            WorkerNodeView v = toView(e, now, staleWindow, offlineWindow);
            switch (v.status()) {
                case "ONLINE" -> { online++; capacity += v.maxConcurrency(); active += v.activeTasks(); }
                case "DRAINING" -> { draining++; active += v.activeTasks(); }
                case "STALE" -> stale++;
                default -> offline++;
            }
        }
        onlineGauge.set(online);
        drainingGauge.set(draining);
        staleGauge.set(stale);
        offlineGauge.set(offline);
        activeTasksGauge.set(active);
        totalCapacityGauge.set(capacity);
    }

    private static String joinSanitizedCsv(List<String> values, int maxLen) {
        String csv = values.stream()
                .filter(Objects::nonNull)
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .distinct()
                .reduce((a, b) -> a + "," + b)
                .orElse("");
        return csv.length() > maxLen ? csv.substring(0, maxLen) : csv;
    }

    private static List<String> splitCsv(String raw) {
        if (raw == null || raw.isBlank()) {
            return List.of();
        }
        return Arrays.stream(raw.split(",")).map(String::trim).filter(s -> !s.isBlank()).toList();
    }

    private WorkerNodeView toView(WorkerNodeEntity e, Instant now, long staleWindow, long offlineWindow) {
        long ageSec = e.getLastHeartbeatAt() != null
                ? Math.max(0L, Duration.between(e.getLastHeartbeatAt(), now).getSeconds())
                : Long.MAX_VALUE;
        String status;
        if (ageSec > offlineWindow) {
            status = "OFFLINE";
        } else if (ageSec > staleWindow) {
            status = "STALE";
        } else if (e.isDraining()) {
            status = "DRAINING";
        } else {
            status = "ONLINE";
        }
        return new WorkerNodeView(
                e.getWorkerId(),
                e.getHostname(),
                e.getVersion(),
                splitCsv(e.getSupportedModels()),
                splitCsv(e.getCapabilities()),
                e.getMaxConcurrency(),
                e.getActiveTasks(),
                e.isDraining(),
                status,
                ageSec,
                e.getLastHeartbeatAt(),
                e.getRegisteredAt()
        );
    }
}
