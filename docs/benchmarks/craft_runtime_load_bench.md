# CraftRuntime Live HTTP Concurrency Benchmark

- **Measured At**: `2026-12-20T17:05:41.898357+00:00`
- **Runtime**: `craft-app-0.1.0-SNAPSHOT.jar` (Java 17 + Spring Boot 3.3.5 + HikariCP + H2/Flyway V3)
- **Upstream**: Localhost `ThreadingHTTPServer` mock OpenAI backend (isolates pure Java control-plane & gateway overhead)

| Scenario | Concurrency | Requests | Errors | Throughput (req/s) | P50 (ms) | P95 (ms) | P99 (ms) | Correctness Invariant |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| **A. Task Submit + WarmSandboxPool Borrow/Recycle** | 12 | 120 | 0 | **501.9** | 11.12 | 16.46 | 20.06 | Warm Hit Rate **100.0%**, Leaked Containers **0** |
| **B. Event Sourcing Ingestion + 33% Duplicate Storm** | 16 | 600 (400+200 dup) | 0 | **1099.7** | 12.33 | 24.27 | 66.79 | Exact **400/400** persisted rows, **0** dup errors |
| **C. LLM Gateway Proxy + Atomic Token Accounting** | 16 | 200 | 0 | **268.5** | 18.0 | 396.56 | 402.95 | Exact **100,000 / 100,000** tokens (**0%** lost updates) |
| **D. Per-Task Token Budget Hard Guard (HTTP 402)** | 1 | 4 | 0 | — | — | — | — | Exact sequence `[200, 200, 402, 402]` |

> **Environment Disclosure**: Numbers above measure `craft-app-0.1.0-SNAPSHOT.jar` against **embedded H2 (MySQL compatibility mode)** and a **localhost mock OpenAI upstream** to isolate pure Java control-plane concurrency, lock contention, and SQL atomicity overhead without internet RTT jitter. For real Docker Compose MySQL 8 + Redis 7 + Docker CLI verification, run `scripts/verify_real_infra_e2e.py`.
