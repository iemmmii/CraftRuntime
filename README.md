# CraftRuntime — Distributed Coding Agent Orchestrator & Sandbox Control Plane

**CraftRuntime** is **Project 2 (Java 17 + Spring Boot 3.3.5)** of the **PatchCraft × CraftRuntime** engineering suite. It elevates the Python autonomous coding engine ([PatchCraft](https://github.com/iemmmii/PatchCraft)) into a multi-tenant, resilient, observable, production-ready cloud runtime.

---

## Architecture & Module Breakdown

```text
craft-runtime/
├── craft-common/         # Java 17 Records matching contracts/*.schema.json 1:1 + domain exceptions
├── craft-sandbox-pool/   # Thread-safe Docker Warm Container Pool + resource isolation + Zombie Reaper
├── craft-orchestrator/   # Optimistic-lock State Machine, idempotent Event Sourcing, Redis Stream DLQ, SSE replay, HITL & Time-Travel
├── craft-llm-gateway/    # OpenAI-Compatible Proxy, role-based routing, Token Bucket, 402 Budget Guard & Resilience4j
├── craft-registry/       # MCP Server manifest validator, SHA-256 checksum & version registry
├── craft-app/            # Spring Boot 3 app, Flyway migrations, JWT/Webhook security, OpenAPI 3, OTel/Prometheus & Web Console
├── Dockerfile            # Multi-stage Maven build -> non-root eclipse-temurin:17-jre-alpine image
├── docker-compose.yml    # Backing services (MySQL 8, Redis 7, Jaeger, Prometheus) + `--profile full` stack
└── prometheus.yml        # Prometheus scrape config for `/actuator/prometheus`
```

---

## Key Backend Engineering Highlights

1. **Docker Warm Container Pool & Zombie Reaper (`craft-sandbox-pool`)**
   - `WarmSandboxPool` uses a fair `ReentrantLock` + `Condition` with `creatingCount` and `releasingCount` reservations to enforce a mathematical `maxTotal` ceiling under concurrency (verified via 20-thread stress test), recycle workspaces (`resetWorkspace`), and run a scheduled Reaper (`reapExpiredAndZombieContainers`) that reclaims both expired leases and orphaned containers labeled `managed-by=craft-runtime`.
   - `ProcessDockerClientAdapter` enforces `--cpus`, `--memory`, `--pids-limit`, `--cap-drop ALL`, `--security-opt no-new-privileges`, and `--network none`.
2. **Event Sourcing, Redis Stream DLQ & Race-Free SSE Replay (`craft-orchestrator`)**
   - Every worker event is persisted idempotently via `UNIQUE(task_id, seq_id)` (`agent_event`) while `AgentTaskEntity` uses JPA `@Version` optimistic locking and a strict directed `TaskStateMachine`.
   - `RedisStreamEventConsumer` consumes `agent:events` via Consumer Group with explicit `XACK` and automatic Dead-Letter Queue (`agent:events:dlq`) routing for malformed/poison records.
   - `SseEventBroadcaster` registers subscribers under a per-subscriber lock before loading DB backlog and tracks `lastSentSeqId`, guaranteeing zero missed events and zero duplicates on `Last-Event-ID` reconnects.
3. **Stateless HITL Async Suspend/Resume, Time-Travel Forking & Transactional Outbox (`craft-orchestrator`)**
   - High-risk worker commands emit `APPROVAL_REQUIRED` + `CheckpointState`, moving the task to `WAITING_APPROVAL` while the Python worker exits immediately (zero blocked worker threads) + scheduled approval expiry sweeper.
   - Approving via `POST /api/approvals/{approvalId}/decision` transitions `WAITING_APPROVAL -> RESUMING` and dispatches a `RESUME` `TaskCommand` to any idle worker.
   - `POST /api/tasks/{taskId}/fork` clones any historical checkpoint (`parent_checkpoint_id` DAG), rewriting `task_id`/`status`/`seq_id`/override instruction cleanly for Time-Travel debugging.
   - **Transactional Outbox (`V2__webhook_outbox.sql`)**: terminal task transitions (`TASK_FINISHED`/`TASK_FAILED`) atomically enqueue idempotent webhook callbacks (`uk_outbox_task_event`) in the same DB transaction, delivered asynchronously with `X-Craft-Idempotency-Key`, exponential backoff retries, and `DEAD_LETTER` isolation.
4. **OpenAI-Compatible LLM Proxy Gateway (`craft-llm-gateway`)**
   - `POST /v1/chat/completions` inspects `X-Task-Id`, `X-Tenant-Id`, and `X-Agent-Role` to perform role-based routing (`compressor`/`subagent` -> fast model; `planner`/`executor` -> primary model), per-tenant Token Bucket rate limiting (`HTTP 429`), per-task atomic token budget enforcement (`HTTP 402`), and Resilience4j CircuitBreaker + Retry + fallback failover (non-429 `4xx` fail fast without retrying or tripping the circuit breaker; `OPEN` breaker short-circuits immediately to fallback).
5. **Security, Observability & Developer Experience (`craft-app`)**
   - HS256 JWT authentication + `TenantContext` cross-tenant IDOR protection (`401`/`403`) and GitHub HMAC-SHA256 webhook verification (`X-Hub-Signature-256`).
   - Prometheus metrics (`/actuator/prometheus` with live `craft_sandbox_*` Gauges and LLM token/cache Counters) + OpenTelemetry OTLP tracing export to Jaeger.
   - Interactive **OpenAPI 3 / Swagger UI** at `/swagger-ui/index.html` (`/v3/api-docs`) and embedded **Web Trace & Approval Console** at `/`.

---

## Quick Start

### Run Full Unit, Concurrency, DLQ, Chaos & Spring Boot Integration Tests

```powershell
mvn package
```

### Start Locally (H2 Dev Mode + Web Console + Swagger UI)

```powershell
mvn -pl craft-app spring-boot:run
# Web Console:  http://localhost:8080/
# Swagger UI:   http://localhost:8080/swagger-ui/index.html
# Metrics:      http://localhost:8080/actuator/prometheus
```

### Start Backing Services (MySQL 8 + Redis 7 + Jaeger + Prometheus)

```powershell
docker compose up -d
```

### Start Full Distributed Stack (Control Plane + PatchCraft Python Worker + Infra)

```powershell
docker compose --profile full up -d --build
```
