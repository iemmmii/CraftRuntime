# CraftRuntime Live HTTP Concurrency Benchmark

- **Measured At**: `2026-12-20T16:22:03.062689+00:00`
- **Runtime**: `craft-app-0.1.0-SNAPSHOT.jar` (Java 17 + Spring Boot 3.3.5 + HikariCP + H2/Flyway V2)
- **Upstream**: Localhost `ThreadingHTTPServer` mock OpenAI backend (isolates pure Java control-plane & gateway overhead)

| Scenario | Concurrency | Requests | Errors | Throughput (req/s) | P50 (ms) | P95 (ms) | P99 (ms) | Correctness Invariant |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| **A. Task Submit + WarmSandboxPool Borrow/Recycle** | 12 | 120 | 0 | **532.1** | 9.64 | 13.9 | 25.95 | Warm Hit Rate **100.0%**, Leaked Containers **0** |
| **B. Event Sourcing Ingestion + 33% Duplicate Storm** | 16 | 600 (400+200 dup) | 0 | **1042.6** | 12.56 | 22.28 | 96.12 | Exact **400/400** persisted rows, **0** dup errors |
| **C. LLM Gateway Proxy + Atomic Token Accounting** | 16 | 200 | 0 | **293.7** | 14.59 | 342.93 | 348.89 | Exact **100,000 / 100,000** tokens (**0%** lost updates) |
| **D. Per-Task Token Budget Hard Guard (HTTP 402)** | 1 | 4 | 0 | — | — | — | — | Exact sequence `[200, 200, 402, 402]` |
