package com.patchcraft.runtime.orchestrator.service;

import com.patchcraft.runtime.orchestrator.entity.WorkerNodeEntity;
import com.patchcraft.runtime.orchestrator.repository.WorkerNodeRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.*;

/**
 * Distributed Python Worker Fleet Registry tracking live heartbeats, concurrency capacity,
 * stale-pod detection, and admin-controlled per-worker graceful draining.
 */
@Service
public class WorkerRegistryService {
    private static final long DEFAULT_STALE_SECONDS = 60L;

    public record WorkerHeartbeatRequest(
            String workerId,
            String hostname,
            String version,
            List<String> supportedModels,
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
            int totalCapacity,
            int activeTasks,
            double utilizationPct,
            List<WorkerNodeView> workers
    ) {}

    private final WorkerNodeRepository workerRepo;
    private Clock clock = Clock.systemUTC();

    public WorkerRegistryService(WorkerNodeRepository workerRepo) {
        this.workerRepo = workerRepo;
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
            String csv = req.supportedModels().stream()
                    .filter(Objects::nonNull)
                    .map(String::trim)
                    .filter(s -> !s.isEmpty())
                    .distinct()
                    .reduce((a, b) -> a + "," + b)
                    .orElse("");
            entity.setSupportedModels(csv.length() > 512 ? csv.substring(0, 512) : csv);
        }
        entity.setMaxConcurrency(req.maxConcurrency() != null ? Math.max(1, Math.min(256, req.maxConcurrency())) : 4);
        entity.setActiveTasks(req.activeTasks() != null ? Math.max(0, req.activeTasks()) : 0);
        entity.setLastHeartbeatAt(now);
        WorkerNodeEntity saved = workerRepo.save(entity);
        String status = saved.isDraining() ? "DRAINING" : "ONLINE";
        return new WorkerHeartbeatAck(saved.getWorkerId(), saved.isDraining(), status, now);
    }

    @Transactional
    public WorkerNodeView setWorkerDraining(String workerId, boolean draining) {
        WorkerNodeEntity e = workerRepo.findById(workerId)
                .orElseThrow(() -> new NoSuchElementException("Worker node not found: " + workerId));
        e.setDraining(draining);
        WorkerNodeEntity saved = workerRepo.save(e);
        return toView(saved, clock.instant(), DEFAULT_STALE_SECONDS);
    }

    @Transactional(readOnly = true)
    public WorkerFleetSnapshot getFleetSnapshot(long staleAfterSeconds) {
        long staleWindow = staleAfterSeconds > 0 ? staleAfterSeconds : DEFAULT_STALE_SECONDS;
        Instant now = clock.instant();
        List<WorkerNodeEntity> all = workerRepo.findAllByOrderByLastHeartbeatAtDesc();
        List<WorkerNodeView> views = new ArrayList<>(all.size());
        int online = 0;
        int draining = 0;
        int stale = 0;
        int capacity = 0;
        int active = 0;
        for (WorkerNodeEntity e : all) {
            WorkerNodeView v = toView(e, now, staleWindow);
            views.add(v);
            if ("ONLINE".equals(v.status())) {
                online++;
                capacity += v.maxConcurrency();
                active += v.activeTasks();
            } else if ("DRAINING".equals(v.status())) {
                draining++;
                active += v.activeTasks();
            } else {
                stale++;
            }
        }
        double util = capacity > 0 ? Math.round(((double) active / capacity) * 10_000.0) / 100.0 : 0.0;
        return new WorkerFleetSnapshot(all.size(), online, draining, stale, capacity, active, util, views);
    }

    private WorkerNodeView toView(WorkerNodeEntity e, Instant now, long staleWindow) {
        long ageSec = e.getLastHeartbeatAt() != null
                ? Math.max(0L, Duration.between(e.getLastHeartbeatAt(), now).getSeconds())
                : Long.MAX_VALUE;
        String status;
        if (ageSec > staleWindow) {
            status = "STALE";
        } else if (e.isDraining()) {
            status = "DRAINING";
        } else {
            status = "ONLINE";
        }
        List<String> models = (e.getSupportedModels() == null || e.getSupportedModels().isBlank())
                ? List.of()
                : Arrays.stream(e.getSupportedModels().split(",")).map(String::trim).filter(s -> !s.isBlank()).toList();
        return new WorkerNodeView(
                e.getWorkerId(),
                e.getHostname(),
                e.getVersion(),
                models,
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
