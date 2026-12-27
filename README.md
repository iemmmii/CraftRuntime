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
├── k8s/deployment.yaml   # Production Kubernetes Deployment (preStop graceful drain, readiness/liveness probes, HPA, PDB)
├── docker-compose.yml    # Backing services (MySQL 8, Redis 7, Jaeger, Prometheus) + `--profile full` stack
└── prometheus.yml        # Prometheus scrape config for `/actuator/prometheus`
```

---

## Key Backend Engineering Highlights

1. **Docker Warm Container Pool & Zombie Reaper (`craft-sandbox-pool`)**
   - `WarmSandboxPool` uses a fair `ReentrantLock` + `Condition` with `creatingCount` and `releasingCount` reservations to enforce a mathematical `maxTotal` ceiling under concurrency (verified via 20-thread stress test), performs all blocking Docker CLI health-probe/create/destroy I/O strictly **outside** `lock`, handles shutdown races cleanly via `volatile closed` with zero leaked containers, recycles workspaces (`resetWorkspace`), and runs a scheduled Reaper (`reapExpiredAndZombieContainers`) that reclaims both expired leases and orphaned containers labeled `managed-by=craft-runtime`.
   - `ProcessDockerClientAdapter` enforces `--cpus`, `--memory`, `--pids-limit`, `--cap-drop ALL`, `--security-opt no-new-privileges`, `--network none`, regex `containerId` validation against flag injection, POSIX `sh -c` Alpine compatibility, and asynchronous bounded stdout draining so hung Docker CLI subprocesses always honor `waitFor` timeouts.
2. **Event Sourcing, Idempotent Task Submission, Atomic Concurrency Guards, Redis Stream DLQ & Race-Free SSE Replay (`craft-orchestrator`)**
   - `POST /api/tasks` (`Idempotency-Key` header) and `POST /api/webhooks/github` (`X-GitHub-Delivery`, supporting both `issues/labeled` AND `issue_comment` ChatOps `/patchcraft [priority=1..10] ...` with Bot-loop immunity & V4 audit) enforce race-safe deduplication via Flyway `V3__task_idempotency_key.sql` (`uk_task_tenant_idem`) and per-tenant active-task concurrency quotas (`craft.tenant.max-active-tasks` -> `HTTP 429`) inside `REQUIRES_NEW` **before** borrowing a sandbox container.
   - **Persistent Priority Waiting Queue & Backpressure Promoter**: setting `queueIfPoolFull: true` on `POST /api/tasks` persists overflow tasks cleanly in `PENDING` state instead of failing fast when `WarmSandboxPool.hasAvailableCapacity()` is false; a leader-elected `@Scheduled` promoter (`scheduledPromoteQueuedTasks`, backed by Flyway V7 `idx_task_status_priority` ordering `priority ASC, createdAt ASC`) and admin `GET /api/system/queue` + `POST /api/system/queue/promote` + Prometheus `craft_queue_pending_tasks` gauge promote urgent P1 tasks ahead of P9 as slots free up with zero container leaks.
   - **Per-Task Execution SLA & Automatic Watchdog Retry (`V9__task_retry_and_sla.sql`)**: tasks accept optional `maxRetries` (`0..3`) and per-task `timeoutSeconds` (`60..7200`), persist `failureReason` diagnostics, and let the leader-elected watchdog automatically spawn a linked retry child (`retryCount + 1`, `auto-retry` tag, backpressure-queued) when `retryCount < maxRetries` with strict anti-loop capping; admins can batch redrive dead-letter outbox rows via `POST /api/system/outbox/replay-all-dead-letters`.
   - **Per-Tenant Custom Outbox HMAC Secret, FinOps Chargeback Leaderboard & Resilience4j CB Reset (`V10__tenant_webhook_secret.sql`)**: tenants may configure custom outbound webhook HMAC-SHA256 signing secrets via `PUT /api/system/tenants/{id}/policy` (masked on read with `hasCustomWebhookSecret`, never echoed in API responses or audit logs); admins gain multi-tenant chargeback visibility (`GET /api/system/tenants/leaderboard?sortBy=cost|tasks|cacheHit`) and manual Resilience4j circuit breaker recovery (`POST /api/system/gateway/circuit-breaker/reset` with V4 `GATEWAY_CB_RESET` audit).
   - **Task Lineage DAG, Batch Submission, Live Escalation, Cross-Language NDJSON Export, Webhook Pre-Flight Ping & Admission Dry-Run Simulator**: tenant-isolated `GET /api/tasks/{taskId}/lineage` walks cycle-guarded ancestry & BFS descendants (`ROOT`/`FORK`/`RETRY`/`AUTO_RETRY`); `POST /api/tasks/batch` submits up to 25 tasks with `continueOnError`, per-item tenant/drain validation, and `TASKS_BATCH_SUBMITTED` audit; `PATCH /api/tasks/{taskId}/metadata` performs live priority/tag escalation (`TASK_METADATA_UPDATED` audit); `GET /api/system/events/search` & `GET /api/system/outbox/summary` provide global admin event triage and outbox status rollups; `GET /api/system/plan-tiers` publishes structured `FREE`/`STARTER`/`PRO`/`ENTERPRISE` tier defaults; `GET /api/tasks/{taskId}/events/export` streams `application/x-ndjson` directly consumable by Python `patchcraft inspect` / `TrajectoryAnalyzer`; `POST /api/system/outbox/test-webhook` runs live SSRF-validated HMAC-SHA256 webhook probes; `POST /api/tenants/{tenantId}/admission-check` provides a side-effect-free pre-flight simulator returning `ADMITTED_IMMEDIATELY`, `QUEUED_PENDING`, or `REJECTED` with exact HTTP status codes.
   - **Full MCP Registry Lifecycle (`craft-registry`)**: beyond SHA-256 manifest registration (`POST /api/registry/mcp`), provides keyword discovery (`GET /api/registry/mcp/search`), per-server version history (`GET /api/registry/mcp/{serverName}`), and admin soft-deactivation (`POST /api/registry/mcp/{id}/deactivate` with V4 `MCP_DEACTIVATED` audit).
   - **Terminal Task Retry**: `POST /api/tasks/{taskId}/retry` creates a fresh child task linked via `parentTaskId` for `FAILED`/`CANCELLED` tasks while preserving tenant, repo, callback URL, priority, and tags (adding `retry`) with tenant isolation and V4 `TASK_RETRIED` audit.
   - Every worker event is persisted idempotently via `UNIQUE(task_id, seq_id)` (`agent_event`) inside `PROPAGATION_REQUIRES_NEW` so concurrent duplicate `DataIntegrityViolationException` races and `ConcurrencyFailureException` conflicts recover cleanly without poisoning transactions or polluting DLQ; high-frequency token accounting (`incrementTokenUsage`) and `last_seq_id` advancement use atomic SQL `UPDATE`s (verified under 12/16/20-thread concurrency integration tests).
   - `RedisStreamEventConsumer` consumes `agent:events` via Consumer Group with explicit `XACK` and automatic Dead-Letter Queue (`agent:events:dlq`) routing for malformed/poison records.
   - `SseEventBroadcaster` registers subscribers under a per-subscriber lock before loading DB backlog and tracks `lastSentSeqId`, broadcasting strictly post-commit to guarantee zero missed events and zero duplicates on `Last-Event-ID` reconnects, sends periodic `@Scheduled` SSE keep-alive comment heartbeats (`: keep-alive`) to prevent reverse-proxy idle disconnects and eagerly evict dead sockets, exports `craft_sse_active_connections` & `craft_sse_events_broadcast_total` to Prometheus, supports `GET /api/tasks/{id}/events/history?eventType=...` filtering, and enforces per-task (`64`) and global (`1024`) subscriber limits (`HTTP 429`).
3. **Stateless HITL Async Suspend/Resume, Time-Travel Forking & Transactional Outbox (`craft-orchestrator`)**
   - High-risk worker commands emit `APPROVAL_REQUIRED` + `CheckpointState`, moving the task to `WAITING_APPROVAL` while the Python worker exits immediately (zero blocked worker threads) + scheduled approval expiry sweeper.
   - Approving via `POST /api/approvals/{approvalId}/decision` transitions `WAITING_APPROVAL -> RESUMING` and dispatches a `RESUME` `TaskCommand` to any idle worker.
   - `POST /api/tasks/{taskId}/fork` clones any historical checkpoint (`parent_checkpoint_id` DAG), rewriting `task_id`/`status`/`seq_id`/override instruction cleanly for Time-Travel debugging, borrowing sandboxes outside DB transactions with automatic container release on dispatch failure; `GET /api/tasks/search` provides tenant-scoped paginated multi-filter task search, and `POST /api/tasks/batch-cancel` enables tenant-isolated bulk incident cancellation (by tag or up to 50 explicit IDs) with V4 audit logging.
   - **Transactional Outbox (`V2__webhook_outbox.sql`), Multi-Pod CAS Leases, Replay-Resistant HMAC Signing & SSRF Defense**: terminal task transitions (`TASK_FINISHED`/`TASK_FAILED`) atomically enqueue idempotent webhook callbacks (`uk_outbox_task_event`) in the same DB transaction (capturing active W3C `traceparent` from SLF4J MDC); `dispatchDueBatch()` atomically CAS-claims due rows into `PROCESSING` with a 60s lease (verified via 8-replica concurrency test with **0 duplicate HTTP deliveries** and automatic crashed-lease expiry), executes HTTP delivery strictly **outside** DB transactions with `X-Craft-Idempotency-Key`, W3C `traceparent`, and replay-resistant HMAC-SHA256 signatures (`X-Craft-Timestamp` & `X-Craft-Signature-256: sha256=...`), DNS-resolving `WebhookUrlValidator` (blocking loopback/RFC1918/IMDS `169.254.169.254`/CGNAT/ULA at both submission and dispatch against DNS rebinding), bounded `5s/10s` timeouts + `Redirect.NEVER` (blocking HTTP 302 redirect SSRF bypass), exponential backoff retries, `DEAD_LETTER` isolation, and admin-protected dead-letter replay (`POST /api/system/outbox/{id}/replay`).
   - **Stuck-Task OOM Watchdog (`recoverStaleActiveTasks`) & Distributed Cluster Leader Lock (`DistributedLeaseLock`)**: multi-pod optimistic-lock-safe scheduled sweepers (`recoverStaleActiveTasks` & `expireStaleApprovals`, plus admin `POST /api/system/watchdog/sweep`) guarded by **`RedisDistributedLeaseLock`** (`SET key ownerToken NX PX ttl` + atomic Lua compare-and-delete release fencing against GC pauses; in-memory CAS fallback in dev) so only 1 replica scans DB per tick while preserving automatic failover on leader crash.
4. **OpenAI-Compatible LLM Proxy Gateway & Persistent FinOps Ledger (`craft-llm-gateway`, `V8__llm_usage_ledger.sql`)**
   - `POST /v1/chat/completions` & `GET /v1/models` support both standard JSON and **OpenAI `stream: true` Server-Sent Events (`text/event-stream` `chat.completion.chunk` + native `tool_calls` deltas + `usage` + `data: [DONE]`, `X-Craft-Stream-Mode: buffered-sse`)**, emit standard **`X-RateLimit-Limit-Requests` & `X-RateLimit-Remaining-Requests`** observability headers alongside **`craft.llm.upstream.latency` (P50/P95/P99)** Micrometer timers, while preserving Resilience4j CircuitBreaker/Retry fallback, exact 402 budget checks, and Flyway V8 FinOps ledger persistence; inspects `X-Task-Id`, `X-Tenant-Id`, and `X-Agent-Role` to perform role-based routing (`compressor`/`subagent` -> fast model; `planner`/`executor` -> primary model), distributed **Redis + Lua atomic Token Bucket** rate limiting in prod (in-memory fallback in dev, `HTTP 429`) supporting **per-tenant dynamic RPM overrides from Flyway V5 `TenantPolicyService`**, restart-safe **DB-hydrated** atomic per-task token budget enforcement with terminal-task heap eviction (`HTTP 402`), cache-aware live USD cost & cache-savings accounting (supporting both OpenAI `prompt_tokens_details.cached_tokens` and DeepSeek `prompt_cache_hit_tokens`, emitting `X-Craft-Estimated-Cost-Usd`, `X-Craft-Cache-Hit-Pct`, `X-Craft-Latency-Ms`), bounded `10s/90s` timeouts + `Redirect.NEVER`, and Resilience4j CircuitBreaker + Retry + fallback failover (`HTTP 503 CIRCUIT_BREAKER_OPEN`, non-429 `4xx` fail fast without retrying or tripping the breaker).
   - **Flyway `V8__llm_usage_ledger.sql` (`LlmUsageLedgerService`)**: persists restart-safe per-call LLM telemetry (`tenant_id`, `task_id`, `agent_role`, `requested_model`, `routed_model`, token/cache counts, USD cost & prompt-cache savings, upstream latency ms, fallback flag, W3C `trace_id`) strictly outside upstream HTTP I/O (zero raw prompts/keys persisted), serving tenant-isolated `GET /api/tenants/{tenantId}/llm-usage` and admin `GET /api/system/llm-usage` FinOps breakdowns (KV-Cache hit %, USD saved by caching, P95 latency, model/role attribution).
5. **Security, Governance Audit Trail, Observability & Developer Experience (`craft-app`)**
   - Full-surface security when `craft.security.enabled=true`: scoped HS256 JWT issuance (`POST /api/auth/token`, constant-time internal-token auth + role allowlist + `<=24h` TTL cap + `TOKEN_ISSUED` audit event), **SHA-256 hashed tenant API keys (`V6__tenant_api_key.sql` + `X-Craft-Api-Key` across `/api/**` and `/v1/**`, `SecureRandom` plaintext returned once on `POST /api/system/tenants/{id}/api-keys`, prefix-only listing, instant `DELETE` revocation)**, HS256 JWT (`alg` strict verification) + `TenantContext` cross-tenant IDOR protection (`401`/`403`) across `/api/**` (including `GET /api/tenants/{tenantId}/usage`) and `/v1/**`, admin-only guards on `/api/system/**` and global MCP registration, constant-time `X-Craft-Internal-Token` authentication on `/internal/**`, and GitHub HMAC-SHA256 webhook verification (`X-Hub-Signature-256`).
   - **Zero-Downtime Rolling Upgrade Drain Mode (`DrainStateManager` + `k8s/deployment.yaml`)**: admin- or K8s-`preStop` (`X-Craft-Internal-Token`)-protected `POST /api/system/drain?enabled=true|false` transitions `/actuator/health` to `HTTP 503 OUT_OF_SERVICE`, exposes `craft_node_draining` in Prometheus, and rejects new task submissions, Time-Travel forks, and GitHub webhooks with `HTTP 503 NODE_DRAINING` + `Retry-After: 30` while in-flight tasks and HITL finish cleanly; includes `PodDisruptionBudget`, `HorizontalPodAutoscaler`, and `/actuator/health/liveness` probes.
   - **Priority & Exact-Tag Task Scheduling (`V7__task_priority_and_tags.sql`)**: tasks carry validated `priority` (`1..10`) and comma-delimited exact tags (`tags_csv`) indexed via `idx_task_status_priority`, supporting `GET /api/tasks/search?tag=...&sortByPriority=true` with SQL wildcard injection protection.
   - **Dynamic Multi-Tenant Policy & Budget Governance (`V5__tenant_policy.sql`)**: `TenantPolicyService` (short-TTL RAM cache with write-through eviction + admin CRUD `PUT/GET/DELETE /api/system/tenants/{tenantId}/policy`) enforces per-tenant `planTier`, suspension (`HTTP 403 TENANT_SUSPENDED`), custom `maxActiveTasks` (`HTTP 429`), `maxTokenBudgetPerTask` (`HTTP 400`), dynamic `rpmLimit` (`HTTP 429`), `monthlyBudgetUsd` spend ceiling (`HTTP 402`), and `allowedModels` whitelist (`HTTP 403`) live across task submission, Time-Travel forks, and `/v1/chat/completions`.
   - **Immutable Audit Trail (`V4__audit_log.sql`)**: append-only `audit_log` table recording every critical mutation (`TASK_SUBMITTED`, `TASK_FORKED`, `TASK_CANCELLED`, `APPROVAL_DECIDED`, `OUTBOX_REPLAYED`, `MCP_REGISTERED`, `WATCHDOG_SWEEP`, `TOKEN_ISSUED`, `DRAIN_STATE_CHANGED`, `TENANT_POLICY_UPDATED`, `TENANT_POLICY_DELETED`, `API_KEY_ISSUED`, `API_KEY_REVOKED`, `TELEMETRY_RETENTION_PURGE`) with actor, tenant, resource, and `X-Request-Id` MDC correlation ID (`GET /api/system/audit`), plus tenant-scoped usage/quota snapshots (`GET /api/tenants/{tenantId}/usage`).
   - `RequestCorrelationFilter` (full **W3C Trace Context `traceparent` / `X-Trace-Id`** validation, child span minting & SLF4J MDC propagation + `X-Request-Id` / `X-Task-Id`), enriched `GET /api/tenants/{tenantId}/usage` analytics (`monthlyBudgetBurnPct`, `completionRatePct`, `avgDurationMs`, `p95DurationMs`, `topTags`), Spring Boot graceful shutdown, custom `CraftRuntimeHealthIndicator` (`/actuator/health` + `/actuator/health/liveness`, gated via `when_authorized` in prod) + `GET /api/system/gateway-health`, Prometheus metrics (`/actuator/prometheus` including `craft_outbox_delivered_total` / `craft_node_draining` / `craft_sse_active_connections`), `GET /api/system/analytics`, OpenTelemetry OTLP tracing export to Jaeger, and automated `ContractAndSchemaParityTest` verifying 1:1 JSON Schema enum parity, K8s manifest wiring & MySQL 8 `LONGTEXT` DDL compliance across `V1`–`V8`.
   - **Tamper-Evident Forensic Export & Event Retention (`TelemetryMaintenanceService`)**: tenant-isolated `GET /api/tasks/{taskId}/bundle` packages task metadata, Checkpoint DAG, ordered events, HITL approvals, outbox deliveries, and V4 audit entries under a canonical SHA-256 seal (`sha256Checksum`); admin-only `POST /api/system/maintenance/purge-old-events?retentionDays=30&dryRun=true|false` safely prunes aged `agent_event` & `agent_checkpoint` payloads for terminal tasks in 500-ID batches while strictly preserving active tasks, billing summaries, and immutable `audit_log` records.
   - Interactive **OpenAPI 3 / Swagger UI** at `/swagger-ui/index.html`, tenant-scoped Checkpoint DAG API (`GET /api/tasks/{taskId}/checkpoints`), and embedded **Web Console v3** at `/` featuring Priority/Tags/SLA/Auto-Retry/Queue-if-Full launcher, live Priority Waiting Queue & Promote panel, one-click Retry & Outbox DLQ Batch Replay, SSE `eventType` filter, W3C `X-Trace-Id` display, Batch Cancel by Tag, live Tenant Burn-Rate/FinOps & LLM Gateway CircuitBreaker card, Drain Toggle, Forensic Bundle export, and Time-Travel Forking.
   - Automated `ContractAndSchemaParityTest` verifying 1:1 JSON Schema enum parity, K8s manifest wiring & MySQL 8 `LONGTEXT` DDL compliance across Flyway **`V1`–`V10`** (**62/62** JUnit 5 tests passing across 6 modules, `0` circular AST dependencies).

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

---

## Live HTTP Concurrency Benchmark (`docs/benchmarks/craft_runtime_load_bench.md`)

Measured live against `craft-app-0.1.0-SNAPSHOT.jar` (Java 17 + Spring Boot 3.3.5 + HikariCP + Flyway V3) via `scripts/benchmark_craft_runtime.py`:

| Scenario | Concurrency | Requests | Errors | Throughput (req/s) | P50 (ms) | P95 (ms) | P99 (ms) | Correctness Invariant |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| **A. Task Submit + WarmSandboxPool Borrow/Recycle** | 12 | 120 | 0 | **501.9** | 11.12 | 16.46 | 20.06 | Warm Hit Rate **100.0%**, Leaked Containers **0** |
| **B. Event Sourcing Ingestion + 33% Duplicate Storm** | 16 | 600 (400+200 dup) | 0 | **1,099.7** | 12.33 | 24.27 | 66.79 | Exact **400/400** persisted rows, **0** dup errors |
| **C. LLM Gateway Proxy + Atomic Token Accounting** | 16 | 200 | 0 | **268.5** | 18.00 | 396.56 | 402.95 | Exact **100,000 / 100,000** tokens (**0%** lost updates) |
| **D. Per-Task Token Budget Hard Guard (HTTP 402)** | 1 | 4 | 0 | — | — | — | — | Exact cutoff `[200, 200, 402, 402]` |
