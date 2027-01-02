"""Live HTTP Concurrency & Latency Benchmark for CraftRuntime (Java 17 + Spring Boot 3).

Starts the compiled `craft-app-0.1.0-SNAPSHOT.jar` paired with an in-process localhost
OpenAI-compatible mock upstream (eliminating internet RTT jitter to measure pure Java
control-plane & gateway overhead), executes 4 high-concurrency load scenarios, and
writes a reproducible Markdown + JSON benchmark report.
"""
from __future__ import annotations

import json
import os
import statistics
import subprocess
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

os.environ["NO_PROXY"] = "127.0.0.1,localhost"
os.environ["no_proxy"] = "127.0.0.1,localhost"

import requests


def percentile(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, int(round((p / 100.0) * (len(ordered) - 1)))))
    return round(ordered[idx], 2)


def start_mock_llm_server() -> tuple[ThreadingHTTPServer, int]:
    body_bytes = json.dumps(
        {
            "id": "chatcmpl-bench",
            "model": "deepseek-chat",
            "choices": [{"index": 0, "message": {"role": "assistant", "content": "ok"}}],
            "usage": {
                "prompt_tokens": 400,
                "completion_tokens": 100,
                "prompt_tokens_details": {"cached_tokens": 300},
            },
        }
    ).encode("utf-8")

    class _HighBacklogServer(ThreadingHTTPServer):
        request_queue_size = 128
        allow_reuse_address = True

    class _Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_POST(self) -> None:  # noqa: N802
            length = int(self.headers.get("Content-Length", "0"))
            if length > 0:
                self.rfile.read(length)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body_bytes)))
            self.end_headers()
            self.wfile.write(body_bytes)

        def log_message(self, format: str, *args: object) -> None:
            return None

    server = _HighBacklogServer(("127.0.0.1", 0), _Handler)
    port = server.server_address[1]
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server, port


def wait_for_benchmark_health(base_url: str, proc: subprocess.Popen[Any], log_path: Path, timeout_sec: int = 35) -> None:
    deadline = time.time() + timeout_sec
    while time.time() < deadline:
        if proc.poll() is not None:
            out = log_path.read_text(encoding="utf-8", errors="replace") if log_path.exists() else ""
            raise RuntimeError(f"CraftRuntime exited early ({proc.returncode}):\n{out[-2000:]}")
        try:
            r = requests.get(f"{base_url}/actuator/health", timeout=2, proxies={"http": None, "https": None})
            if r.status_code == 200 and r.json().get("status") == "UP":
                return
        except Exception:
            pass
        time.sleep(0.3)
    raise RuntimeError("CraftRuntime failed to become healthy within timeout")


def main() -> None:
    script_parent = Path(__file__).resolve().parents[1]
    if (script_parent / "craft-app").is_dir():
        craft_runtime_dir = script_parent
    else:
        craft_runtime_dir = script_parent / "craft-runtime"
    jar_path = craft_runtime_dir / "craft-app" / "target" / "craft-app-0.1.0-SNAPSHOT.jar"
    if not jar_path.is_file():
        raise SystemExit(f"JAR not found: {jar_path}; run mvn package first.")

    mock_server, mock_port = start_mock_llm_server()
    port = 18089
    base_url = f"http://127.0.0.1:{port}"
    java_exe = r"D:\Java\jdk-17\bin\java.exe" if Path(r"D:\Java\jdk-17\bin\java.exe").is_file() else "java"

    log_path = Path(tempfile.gettempdir()) / "craft_runtime_bench.log"
    log_handle = log_path.open("w", encoding="utf-8")
    proc = subprocess.Popen(
        [
            java_exe,
            "-jar",
            str(jar_path),
            f"--server.port={port}",
            f"--craft.llm-gateway.upstream-base-url=http://127.0.0.1:{mock_port}",
            "--craft.llm-gateway.tenant-requests-per-minute=10000",
            "--craft.sandbox.warm-size=12",
            "--craft.sandbox.max-total=24",
            "--craft.outbox.poll-interval-ms=60000",
        ],
        stdout=log_handle,
        stderr=subprocess.STDOUT,
    )

    try:
        wait_for_benchmark_health(base_url, proc, log_path)
        sess_local = threading.local()

        def get_session() -> requests.Session:
            s = getattr(sess_local, "s", None)
            if s is None:
                s = requests.Session()
                s.trust_env = False
                sess_local.s = s
            return s

        # Warm up JVM JIT + Hibernate statement cache
        for i in range(5):
            r = get_session().post(
                f"{base_url}/api/tasks",
                json={"tenantId": "warmup", "problemStatement": f"warmup-{i}", "tokenBudget": 10000},
                timeout=10,
            )
            r.raise_for_status()
            tid = r.json()["taskId"]
            get_session().post(
                f"{base_url}/internal/events",
                json={
                    "schema_version": "1.0",
                    "task_id": tid,
                    "seq_id": 1,
                    "step_count": 1,
                    "event_type": "TASK_FINISHED",
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                    "payload": {"exit_status": "Submitted"},
                },
                timeout=10,
            ).raise_for_status()

        # ------------------------------------------------------------------
        # Scenario A: 120 tasks submitted + completed/recycled across 12 workers
        # ------------------------------------------------------------------
        pool_before = get_session().get(f"{base_url}/api/system/sandbox-pool", timeout=5).json()
        a_latencies_ms: list[float] = []
        a_errors = 0
        t0 = time.perf_counter()

        def run_task_cycle(idx: int) -> float:
            s = get_session()
            s0 = time.perf_counter()
            resp = s.post(
                f"{base_url}/api/tasks",
                json={"tenantId": f"tenant-{idx % 4}", "problemStatement": f"Bench task #{idx}", "tokenBudget": 50000},
                timeout=15,
            )
            resp.raise_for_status()
            tid = resp.json()["taskId"]
            submit_ms = (time.perf_counter() - s0) * 1000.0
            ev = s.post(
                f"{base_url}/internal/events",
                json={
                    "schema_version": "1.0",
                    "task_id": tid,
                    "seq_id": 1,
                    "step_count": 1,
                    "event_type": "TASK_FINISHED",
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                    "payload": {"exit_status": "Submitted"},
                },
                timeout=15,
            )
            ev.raise_for_status()
            return submit_ms

        with ThreadPoolExecutor(max_workers=12) as ex:
            futs = [ex.submit(run_task_cycle, i) for i in range(120)]
            for f in as_completed(futs):
                try:
                    a_latencies_ms.append(f.result())
                except Exception:
                    a_errors += 1
        a_wall = time.perf_counter() - t0
        pool_after = get_session().get(f"{base_url}/api/system/sandbox-pool", timeout=5).json()
        delta_warm = pool_after["warmPoolHits"] - pool_before["warmPoolHits"]
        delta_cold = pool_after["coldStarts"] - pool_before["coldStarts"]
        warm_hit_pct = round(100.0 * delta_warm / max(1, delta_warm + delta_cold), 1)

        # ------------------------------------------------------------------
        # Scenario B: 400 distinct + 200 duplicate events across 16 threads
        # ------------------------------------------------------------------
        ev_task = get_session().post(
            f"{base_url}/api/tasks",
            json={"tenantId": "bench-ev", "problemStatement": "Event storm", "tokenBudget": 500000},
            timeout=10,
        ).json()["taskId"]

        ev_jobs = list(range(1, 401)) + list(range(1, 201))  # 400 unique + 200 duplicate redeliveries
        b_latencies_ms: list[float] = []
        b_errors = 0
        t0 = time.perf_counter()

        def send_event(seq: int) -> float:
            s = get_session()
            s0 = time.perf_counter()
            r = s.post(
                f"{base_url}/internal/events",
                json={
                    "schema_version": "1.0",
                    "task_id": ev_task,
                    "seq_id": seq,
                    "step_count": seq,
                    "event_type": "TOOL_CALL",
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                    "payload": {"command": f"echo {seq}"},
                },
                timeout=15,
            )
            r.raise_for_status()
            return (time.perf_counter() - s0) * 1000.0

        with ThreadPoolExecutor(max_workers=16) as ex:
            futs = [ex.submit(send_event, seq) for seq in ev_jobs]
            for f in as_completed(futs):
                try:
                    b_latencies_ms.append(f.result())
                except Exception:
                    b_errors += 1
        b_wall = time.perf_counter() - t0
        stored_events = get_session().get(
            f"{base_url}/api/tasks/{ev_task}/events/history", params={"afterSeqId": 0}, timeout=10
        ).json()
        assert len(stored_events) == 400, f"Expected exact 400 deduped events, got {len(stored_events)}"

        # ------------------------------------------------------------------
        # Scenario C: 200 concurrent LLM Proxy calls -> exact atomic token sum
        # ------------------------------------------------------------------
        c_latencies_ms: list[float] = []
        c_errors = 0
        t0 = time.perf_counter()

        def call_llm(idx: int) -> float:
            s = get_session()
            s0 = time.perf_counter()
            r = s.post(
                f"{base_url}/v1/chat/completions",
                headers={
                    "X-Task-Id": ev_task,
                    "X-Tenant-Id": "bench-ev",
                    "X-Agent-Role": "subagent" if idx % 2 == 0 else "executor",
                },
                json={"model": "deepseek-chat", "messages": [{"role": "user", "content": "ping"}]},
                timeout=15,
            )
            r.raise_for_status()
            return (time.perf_counter() - s0) * 1000.0

        with ThreadPoolExecutor(max_workers=16) as ex:
            futs = [ex.submit(call_llm, i) for i in range(200)]
            for f in as_completed(futs):
                try:
                    c_latencies_ms.append(f.result())
                except Exception as exc:
                    c_errors += 1
                    if c_errors <= 3:
                        print(f"[Scenario C error #{c_errors}] {exc}")
        c_wall = time.perf_counter() - t0
        assert a_errors == 0 and b_errors == 0 and c_errors == 0, f"Benchmark errors: A={a_errors}, B={b_errors}, C={c_errors}"
        ev_task_state = get_session().get(f"{base_url}/api/tasks/{ev_task}", timeout=5).json()
        assert ev_task_state["tokenUsed"] == 100_000, f"Lost token update! Expected 100000, got {ev_task_state['tokenUsed']}"

        # Finish ev_task cleanly to release its sandbox
        get_session().post(
            f"{base_url}/internal/events",
            json={
                "schema_version": "1.0",
                "task_id": ev_task,
                "seq_id": 401,
                "step_count": 401,
                "event_type": "TASK_FINISHED",
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "payload": {"exit_status": "Submitted"},
            },
            timeout=10,
        ).raise_for_status()

        # ------------------------------------------------------------------
        # Scenario D: HTTP 402 Budget Guard precision check
        # ------------------------------------------------------------------
        tight_task = get_session().post(
            f"{base_url}/api/tasks",
            json={"tenantId": "bench-budget", "problemStatement": "Budget cap", "tokenBudget": 1000},
            timeout=10,
        ).json()["taskId"]
        statuses_d = []
        for _ in range(4):
            r = get_session().post(
                f"{base_url}/v1/chat/completions",
                headers={"X-Task-Id": tight_task, "X-Tenant-Id": "bench-budget", "X-Agent-Role": "executor"},
                json={"model": "deepseek-chat", "messages": [{"role": "user", "content": "hi"}]},
                timeout=10,
            )
            statuses_d.append(r.status_code)
        assert statuses_d == [200, 200, 402, 402], f"Expected [200, 200, 402, 402], got {statuses_d}"
        get_session().post(f"{base_url}/api/tasks/{tight_task}/cancel", timeout=5).raise_for_status()

        analytics = get_session().get(f"{base_url}/api/system/analytics", timeout=5).json()
        assert analytics["sandboxPool"]["activeLeaseCount"] == 0

        report = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "scenario_a_task_warm_pool": {
                "requests": 120,
                "concurrency": 12,
                "errors": a_errors,
                "qps": round(120 / a_wall, 1),
                "p50_ms": percentile(a_latencies_ms, 50),
                "p95_ms": percentile(a_latencies_ms, 95),
                "p99_ms": percentile(a_latencies_ms, 99),
                "warm_pool_hit_rate_pct": warm_hit_pct,
                "leaked_containers": analytics["sandboxPool"]["activeLeaseCount"],
            },
            "scenario_b_event_idempotent_storm": {
                "requests": 600,
                "unique_events": 400,
                "duplicate_redeliveries": 200,
                "concurrency": 16,
                "errors": b_errors,
                "qps": round(600 / b_wall, 1),
                "p50_ms": percentile(b_latencies_ms, 50),
                "p95_ms": percentile(b_latencies_ms, 95),
                "p99_ms": percentile(b_latencies_ms, 99),
                "stored_rows": len(stored_events),
            },
            "scenario_c_llm_proxy_atomic_tokens": {
                "requests": 200,
                "concurrency": 16,
                "errors": c_errors,
                "qps": round(200 / c_wall, 1),
                "p50_ms": percentile(c_latencies_ms, 50),
                "p95_ms": percentile(c_latencies_ms, 95),
                "p99_ms": percentile(c_latencies_ms, 99),
                "expected_tokens": 100_000,
                "recorded_tokens": ev_task_state["tokenUsed"],
            },
            "scenario_d_budget_guard_402": {
                "statuses": statuses_d,
                "exact_cutoff": True,
            },
        }

        out_dir = craft_runtime_dir / "docs" / "benchmarks"
        out_dir.mkdir(parents=True, exist_ok=True)
        (out_dir / "craft_runtime_load_bench.json").write_text(json.dumps(report, indent=2), encoding="utf-8")

        md = "\n".join(
            [
                "# CraftRuntime Live HTTP Concurrency Benchmark",
                "",
                f"- **Measured At**: `{report['timestamp']}`",
                "- **Runtime**: `craft-app-0.1.0-SNAPSHOT.jar` (Java 17 + Spring Boot 3.3.5 + HikariCP + H2/Flyway V3)",
                "- **Upstream**: Localhost `ThreadingHTTPServer` mock OpenAI backend (isolates pure Java control-plane & gateway overhead)",
                "",
                "| Scenario | Concurrency | Requests | Errors | Throughput (req/s) | P50 (ms) | P95 (ms) | P99 (ms) | Correctness Invariant |",
                "| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :--- |",
                f"| **A. Task Submit + WarmSandboxPool Borrow/Recycle** | 12 | 120 | {a_errors} | **{report['scenario_a_task_warm_pool']['qps']}** | {report['scenario_a_task_warm_pool']['p50_ms']} | {report['scenario_a_task_warm_pool']['p95_ms']} | {report['scenario_a_task_warm_pool']['p99_ms']} | Warm Hit Rate **{warm_hit_pct}%**, Leaked Containers **0** |",
                f"| **B. Event Sourcing Ingestion + 33% Duplicate Storm** | 16 | 600 (400+200 dup) | {b_errors} | **{report['scenario_b_event_idempotent_storm']['qps']}** | {report['scenario_b_event_idempotent_storm']['p50_ms']} | {report['scenario_b_event_idempotent_storm']['p95_ms']} | {report['scenario_b_event_idempotent_storm']['p99_ms']} | Exact **400/400** persisted rows, **0** dup errors |",
                f"| **C. LLM Gateway Proxy + Atomic Token Accounting** | 16 | 200 | {c_errors} | **{report['scenario_c_llm_proxy_atomic_tokens']['qps']}** | {report['scenario_c_llm_proxy_atomic_tokens']['p50_ms']} | {report['scenario_c_llm_proxy_atomic_tokens']['p95_ms']} | {report['scenario_c_llm_proxy_atomic_tokens']['p99_ms']} | Exact **100,000 / 100,000** tokens (**0%** lost updates) |",
                f"| **D. Per-Task Token Budget Hard Guard (HTTP 402)** | 1 | 4 | 0 | — | — | — | — | Exact sequence `{statuses_d}` |",
                "",
            ]
        )
        (out_dir / "craft_runtime_load_bench.md").write_text(md, encoding="utf-8")
        print(md)
    finally:
        mock_server.shutdown()
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
        log_handle.close()


if __name__ == "__main__":
    main()
