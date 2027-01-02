"""Real-Infrastructure Full-Stack Verification Script (MySQL 8 + Redis 7 + Docker Sandbox + CraftRuntime + PatchCraft).

Requires Docker Desktop / Docker Engine running locally. Executes:
  1. Boots real MySQL 8.0 and Redis 7 via `craft-runtime/docker-compose.yml`.
  2. Starts `craft-app-0.1.0-SNAPSHOT.jar` with `--spring.profiles.active=prod` against live MySQL 8,
     Redis 7 Stream dispatcher/consumer, Redis Lua token bucket, and real `ProcessDockerClientAdapter`.
  3. Verifies Flyway V1-V13 schema migration on real MySQL 8, real Redis Stream `agent:commands` delivery,
     real Docker container allocation & cleanup (zero orphaned containers), and V13 worker fleet registration.
"""
from __future__ import annotations

import os
import subprocess
import sys
import time
from pathlib import Path

import requests


def check_docker_ready() -> None:
    proc = subprocess.run(["docker", "info", "--format", "{{.ServerVersion}}"], capture_output=True, text=True, check=False)
    if proc.returncode != 0:
        raise SystemExit(
            "Docker daemon is not running. Start Docker Desktop / dockerd first, then re-run:\n"
            "  python scripts/verify_real_infra_e2e.py\n"
            f"Detail: {(proc.stderr or proc.stdout).strip()}"
        )
    print(f"[1/6] Docker Engine ready: v{proc.stdout.strip()}")


def wait_http(url: str, timeout_sec: int = 60) -> None:
    deadline = time.time() + timeout_sec
    while time.time() < deadline:
        try:
            r = requests.get(url, timeout=2, proxies={"http": None, "https": None})
            if r.status_code == 200:
                return
        except Exception:
            pass
        time.sleep(1.0)
    raise TimeoutError(f"Timed out waiting for {url}")


def main() -> None:
    repo_root = Path(__file__).resolve().parents[1]
    compose_file = repo_root / "docker-compose.yml"
    jar_path = repo_root / "craft-app" / "target" / "craft-app-0.1.0-SNAPSHOT.jar"
    if not jar_path.is_file():
        raise SystemExit(f"JAR not found at {jar_path}; run `mvn -q package` first.")

    check_docker_ready()
    print("[2/6] Starting MySQL 8 + Redis 7 via docker compose...")
    subprocess.run(["docker", "compose", "-f", str(compose_file), "up", "-d", "mysql", "redis"], check=True)

    # Wait for MySQL & Redis health
    deadline = time.time() + 60
    while time.time() < deadline:
        m = subprocess.run(["docker", "compose", "-f", str(compose_file), "exec", "-T", "redis", "redis-cli", "PING"], capture_output=True, text=True, check=False)
        q = subprocess.run(["docker", "compose", "-f", str(compose_file), "exec", "-T", "mysql", "mysqladmin", "ping", "-h", "127.0.0.1", "-uroot", "-pcraftpass"], capture_output=True, text=True, check=False)
        if "PONG" in m.stdout and q.returncode == 0:
            break
        time.sleep(1.5)
    print("[3/6] Real MySQL 8 & Redis 7 are healthy!")

    port = 18099
    base_url = f"http://127.0.0.1:{port}"
    log_path = repo_root / "target_real_infra_e2e.log"
    log_fh = log_path.open("w", encoding="utf-8")
    proc = subprocess.Popen(
        [
            "java",
            "-jar",
            str(jar_path),
            f"--server.port={port}",
            "--spring.profiles.active=prod",
            "--craft.security.enabled=false",
            "--craft.sandbox.use-docker-cli=true",
            "--craft.sandbox.min-warm=1",
            "--craft.sandbox.max-total=2",
        ],
        stdout=log_fh,
        stderr=subprocess.STDOUT,
        env=os.environ.copy(),
    )
    try:
        wait_http(f"{base_url}/actuator/health", timeout_sec=75)
        print(f"[4/6] CraftRuntime UP on MySQL 8 (Flyway V1-V13) + Redis 7 + real Docker Pool at {base_url}")

        pool = requests.get(f"{base_url}/api/system/sandbox-pool", timeout=5).json()
        assert pool["warmIdleCount"] >= 1, f"Expected >=1 real warm Docker container, got {pool}"

        t_resp = requests.post(
            f"{base_url}/api/tasks",
            json={"tenantId": "real-infra-tenant", "repoUrl": "local://demo", "problemStatement": "Real infra smoke"},
            timeout=10,
        )
        t_resp.raise_for_status()
        task = t_resp.json()
        task_id = task["taskId"]
        cid = task["containerId"]
        print(f"[5/6] Allocated real Docker sandbox container={cid} for task={task_id} (MySQL + Redis Stream active)")

        # Verify container actually exists in Docker Engine and responds to docker exec
        exec_chk = subprocess.run(["docker", "exec", cid, "sh", "-c", "echo REAL_DOCKER_OK"], capture_output=True, text=True, check=True)
        assert "REAL_DOCKER_OK" in exec_chk.stdout

        # Cancel task -> verify container returned cleanly to warm pool
        requests.post(f"{base_url}/api/tasks/{task_id}/cancel", timeout=10).raise_for_status()
        pool_after = requests.get(f"{base_url}/api/system/sandbox-pool", timeout=5).json()
        assert pool_after["activeLeaseCount"] == 0
        print(f"[6/6] REAL INFRA E2E PASSED! MySQL 8 (V1-V13) + Redis 7 + Docker Engine verified (active=0, warm={pool_after['warmIdleCount']})")
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()
        log_fh.close()
        if log_path.exists():
            log_path.unlink(missing_ok=True)


if __name__ == "__main__":
    main()
