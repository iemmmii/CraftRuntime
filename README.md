# CraftRuntime — Distributed Coding Agent Orchestrator & Sandbox Control Plane

**CraftRuntime** is **Project 2 (Java 17 + Spring Boot 3)** of the **PatchCraft × CraftRuntime** engineering suite. It elevates the Python autonomous coding engine ([PatchCraft](https://github.com/iemmmii/PatchCraft)) into a multi-tenant, resilient, observable, production-ready cloud runtime.

---

## Architecture & Module Breakdown

```text
craft-runtime/
├── craft-common/         # Java 17 Records matching contracts/*.schema.json 1:1 + domain exceptions
├── craft-sandbox-pool/   # Thread-safe Docker Warm Container Pool + resource isolation + Zombie Reaper
├── craft-orchestrator/   # Optimistic-lock State Machine, idempotent Event Sourcing, SSE replay, HITL & Time-Travel
├── craft-llm-gateway/    # OpenAI-Compatible Proxy, role-based routing, Token Bucket, 402 Budget Guard & Resilience4j
├── craft-registry/       # MCP Server manifest validator, SHA-256 checksum & version registry
└── craft-app/            # Spring Boot 3 executable app, Flyway migrations, REST/SSE APIs & Web Trace Console
```

---

## Key Backend Engineering Highlights

1. **Docker Warm Container Pool & Zombie Reaper (`craft-sandbox-pool`)**
   - `WarmSandboxPool` uses a fair `ReentrantLock` + `Condition` to pre-warm idle containers, enforce a strict `maxTotal` ceiling under concurrency, recycle workspaces (`resetWorkspace`) to eliminate cold starts, and run a scheduled Reaper (`reapExpiredAndZombieContainers`) that reclaims both expired leases and orphaned containers labeled `managed-by=craft-runtime`.
   - `ProcessDockerClientAdapter` enforces `--cpus`, `--memory`, `--pids-limit`, `--cap-drop ALL`, `--security-opt no-new-privileges`, and `--network none`.
2. **Event Sourcing & SSE `Last-Event-ID` Incremental Resume (`craft-orchestrator`)**
   - Every worker event is persisted idempotently via `UNIQUE(task_id, seq_id)` (`agent_event`) while `AgentTaskEntity` uses JPA `@Version` optimistic locking and a strict directed `TaskStateMachine`.
   - Reconnecting browsers pass `Last-Event-ID` to `GET /api/tasks/{taskId}/events`; `SseEventBroadcaster` replays exact missed events from DB before streaming live events.
3. **Stateless HITL Async Suspend/Resume & Time-Travel Forking (`craft-orchestrator`)**
   - High-risk worker commands emit `APPROVAL_REQUIRED` + `CheckpointState`, moving the task to `WAITING_APPROVAL` while the Python worker exits immediately (zero blocked worker threads).
   - Approving via `POST /api/approvals/{approvalId}/decision` transitions `WAITING_APPROVAL -> RESUMING` and dispatches a `RESUME` `TaskCommand` to any idle worker.
   - `POST /api/tasks/{taskId}/fork` clones any historical checkpoint (`parent_checkpoint_id` DAG) into a branched child task for Time-Travel debugging.
4. **OpenAI-Compatible LLM Proxy Gateway (`craft-llm-gateway`)**
   - `POST /v1/chat/completions` inspects `X-Task-Id`, `X-Tenant-Id`, and `X-Agent-Role` to perform role-based routing (`compressor`/`subagent` -> fast model; `planner`/`executor` -> primary model), per-tenant Token Bucket rate limiting (`HTTP 429`), per-task atomic token budget enforcement (`HTTP 402`), Resilience4j CircuitBreaker + Retry + fallback failover, and Micrometer token/cache-hit metrics.
5. **Embedded Web Trace & Approval Console (`craft-app`)**
   - Served at `http://localhost:8080/` with real-time SSE timeline, Sandbox Pool metrics bar, and one-click HITL Approve/Reject controls.

---

## Quick Start

### Run Full Unit, Concurrency & Spring Boot Integration Tests

```powershell
mvn test
```

### Start Locally (H2 Dev Mode + Embedded Web Console)

```powershell
mvn -pl craft-app spring-boot:run
# Open http://localhost:8080/
```

### Start Production Backing Services (MySQL 8 + Redis 7 + Jaeger)

```powershell
docker compose up -d
```
