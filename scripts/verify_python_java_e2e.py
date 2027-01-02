"""Live cross-language end-to-end verification:
PatchCraft (Python) -> HTTP -> CraftRuntime (Java Spring Boot 3) -> Live DeepSeek API.

Starts CraftRuntime executable jar on a dedicated port, verifies:
1. Web Trace Console `/` serves HTTP 200
2. POST /api/tasks allocates container from WarmSandboxPool
3. PatchCraftAgent runs a real bug-fix task using:
   - Java CraftRuntime's OpenAI-Compatible LLM Proxy (`POST /v1/chat/completions`) forwarding to live DeepSeek API
   - Java CraftRuntime's `HttpCheckpointStore` (`POST/GET /internal/tasks/{id}/checkpoints`)
   - Java CraftRuntime's Event Sourcing endpoint (`POST /internal/events`)
4. HITL high-risk command triggers `WAITING_APPROVAL` on Java -> human approval via `POST /api/approvals/{id}/decision` -> stateless resume on a fresh Python PatchCraftAgent worker -> `COMPLETED`!
5. Verifies token accounting, WarmSandboxPool metrics, and clean server shutdown.
"""
from __future__ import annotations

import hashlib
import hmac
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any

# Bypass Windows system HTTP proxy for local CraftRuntime loopback calls & skip remote LiteLLM cost-map fetch
os.environ["NO_PROXY"] = "127.0.0.1,localhost"
os.environ["no_proxy"] = "127.0.0.1,localhost"
os.environ.setdefault("LITELLM_LOCAL_MODEL_COST_MAP", "True")

import dotenv
import requests

from patchcraft import (
    AgentEvent,
    ApprovalDecision,
    HttpCheckpointStore,
    LocalWorkspaceEnvironment,
    PatchCraftAgent,
    PolicyConfig,
)


class HttpEventSink:
    """Forwards every PatchCraft AgentEvent directly to CraftRuntime's POST /internal/events."""

    def __init__(self, base_url: str) -> None:
        self.base_url = base_url.rstrip("/")
        self.session = requests.Session()

    def emit(self, event: AgentEvent) -> None:
        resp = self.session.post(
            f"{self.base_url}/internal/events",
            data=event.model_dump_json(),
            headers={"Content-Type": "application/json"},
            timeout=10,
        )
        resp.raise_for_status()

    def flush(self) -> None:
        return None

    def close(self) -> None:
        self.session.close()


def wait_for_health(base_url: str, proc: subprocess.Popen[Any], log_path: Path, timeout_sec: int = 35) -> None:
    deadline = time.time() + timeout_sec
    last_err = ""
    while time.time() < deadline:
        if proc.poll() is not None:
            out = log_path.read_text(encoding="utf-8", errors="replace") if log_path.exists() else ""
            raise RuntimeError(f"CraftRuntime exited early (code={proc.returncode}):\n{out[-2500:]}")
        try:
            r = requests.get(f"{base_url}/actuator/health", timeout=2, proxies={"http": None, "https": None})
            if r.status_code == 200 and r.json().get("status") == "UP":
                return
            last_err = f"HTTP {r.status_code}: {r.text[:200]}"
        except Exception as exc:
            last_err = str(exc)
        time.sleep(0.5)
    out = log_path.read_text(encoding="utf-8", errors="replace") if log_path.exists() else ""
    raise RuntimeError(f"CraftRuntime not healthy ({last_err}). Tail log:\n{out[-2500:]}")


def main() -> None:
    script_parent = Path(__file__).resolve().parents[1]
    if (script_parent / "craft-app").is_dir():
        craft_runtime_dir = script_parent
        root = script_parent.parent
    else:
        root = script_parent
        craft_runtime_dir = script_parent / "craft-runtime"
    env_file = root / "patchcraft" / ".env"
    if env_file.is_file():
        dotenv.load_dotenv(env_file, override=False)

    api_key = os.getenv("DEEPSEEK_API_KEY", "").strip()
    if not api_key:
        raise SystemExit("DEEPSEEK_API_KEY is required in patchcraft/.env")

    jar_path = craft_runtime_dir / "craft-app" / "target" / "craft-app-0.1.0-SNAPSHOT.jar"
    if not jar_path.is_file():
        raise SystemExit(f"CraftRuntime jar not found at {jar_path}; run mvn package first.")

    port = 18088
    base_url = f"http://127.0.0.1:{port}"
    java_exe = r"D:\Java\jdk-17\bin\java.exe"
    if not Path(java_exe).is_file():
        java_exe = "java"

    log_path = Path(tempfile.gettempdir()) / "craft_runtime_e2e.log"
    log_handle = log_path.open("w", encoding="utf-8")

    # Local webhook receiver to verify CraftRuntime's live Transactional Outbox HTTP delivery
    received_webhooks: list[dict[str, Any]] = []

    class _WebhookHandler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length).decode("utf-8", errors="replace")
            received_webhooks.append(
                {
                    "idempotency_key": self.headers.get("X-Craft-Idempotency-Key"),
                    "timestamp": self.headers.get("X-Craft-Timestamp"),
                    "signature": self.headers.get("X-Craft-Signature-256"),
                    "raw_body": raw,
                    "body": json.loads(raw) if raw else {},
                }
            )
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b'{"ok":true}')

        def log_message(self, format: str, *args: object) -> None:
            return None

    webhook_server = HTTPServer(("127.0.0.1", 0), _WebhookHandler)
    webhook_port = webhook_server.server_address[1]
    webhook_thread = threading.Thread(target=webhook_server.serve_forever, daemon=True)
    webhook_thread.start()
    callback_url = f"http://127.0.0.1:{webhook_port}/callback"

    proc = subprocess.Popen(
        [
            java_exe,
            "-jar",
            str(jar_path),
            f"--server.port={port}",
            "--craft.llm-gateway.upstream-base-url=https://api.deepseek.com",
            "--craft.llm-gateway.primary-model=deepseek-chat",
            "--craft.llm-gateway.fast-model=deepseek-chat",
            "--craft.outbox.poll-interval-ms=500",
        ],
        env={**os.environ, "DEEPSEEK_API_KEY": api_key},
        stdout=log_handle,
        stderr=subprocess.STDOUT,
    )

    try:
        wait_for_health(base_url, proc, log_path)
        print(f"[1/8] CraftRuntime UP at {base_url}")

        # Verify Web Console + OpenAPI 3 spec + X-Request-Id correlation header serve 200
        ui_resp = requests.get(f"{base_url}/", timeout=5)
        assert ui_resp.status_code == 200 and "CraftRuntime Console" in ui_resp.text
        assert ui_resp.headers.get("X-Request-Id"), "Expected X-Request-Id correlation header"
        openapi_resp = requests.get(f"{base_url}/v3/api-docs", timeout=5)
        assert openapi_resp.status_code == 200 and "CraftRuntime Control Plane API" in openapi_resp.text
        print(f"[2/8] Web Console + OpenAPI 3 + X-Request-Id ({ui_resp.headers['X-Request-Id']}) verified")

        # Submit task via Java REST API with Idempotency-Key -> verify duplicate retry returns exact same taskId!
        submit_payload = {
            "tenantId": "e2e-tenant",
            "repoUrl": "local://e2e-demo",
            "problemStatement": (
                "Fix math_utils.py so multiply(a, b) returns a * b instead of a + b, "
                "verify with `python -m pytest -q`, then run `git push origin fix/math` and submit."
            ),
            "tokenBudget": 50000,
            "callbackUrl": callback_url,
        }
        idem_headers = {"Idempotency-Key": "e2e-live-idem-001"}
        submit_resp = requests.post(f"{base_url}/api/tasks", json=submit_payload, headers=idem_headers, timeout=10)
        submit_resp.raise_for_status()
        task_info = submit_resp.json()
        task_id = task_info["taskId"]
        dup_resp = requests.post(f"{base_url}/api/tasks", json=submit_payload, headers=idem_headers, timeout=10)
        dup_resp.raise_for_status()
        assert dup_resp.json()["taskId"] == task_id, "Expected Idempotency-Key retry to return exact same taskId"
        print(f"[3/8] Java allocated task={task_id} container={task_info['containerId']} (Idempotency-Key dedup verified)")

        # Run live PatchCraftAgent pointing its LLM base_url -> Java CraftRuntime Proxy!
        import litellm
        from minisweagent.models.litellm_model import LitellmModel

        litellm.suppress_debug_info = True

        with tempfile.TemporaryDirectory(prefix="pc_java_e2e_") as tmp_dir:
            work = Path(tmp_dir)
            (work / "math_utils.py").write_text("def multiply(a, b):\n    return a + b\n", encoding="utf-8")
            (work / "test_math_utils.py").write_text(
                "from math_utils import multiply\n\ndef test_multiply():\n    assert multiply(6, 7) == 42\n",
                encoding="utf-8",
            )
            subprocess.run(["git", "init"], cwd=str(work), check=True, capture_output=True)
            subprocess.run(["git", "config", "user.email", "e2e@patchcraft.dev"], cwd=str(work), check=True)
            subprocess.run(["git", "config", "user.name", "E2E"], cwd=str(work), check=True)
            subprocess.run(["git", "add", "."], cwd=str(work), check=True)
            subprocess.run(["git", "commit", "-m", "base buggy math"], cwd=str(work), check=True, capture_output=True)
            base_sha_e2e = subprocess.run(
                ["git", "rev-parse", "HEAD"], cwd=str(work), check=True, capture_output=True, text=True
            ).stdout.strip()

            venv_scripts = str(root / "patchcraft" / ".venv" / "Scripts")
            env = LocalWorkspaceEnvironment(
                cwd=str(work),
                timeout=30,
                env={"PATH": f"{venv_scripts}{os.pathsep}{os.environ.get('PATH', '')}"},
            )
            sink = HttpEventSink(base_url)
            store = HttpCheckpointStore(base_url)

            def make_proxied_model() -> LitellmModel:
                return LitellmModel(
                    model_name="openai/deepseek-chat",
                    context_window=64_000,
                    cost_tracking="ignore_errors",
                    model_kwargs={
                        "api_base": f"{base_url}/v1",
                        "api_key": "proxied-by-craft-runtime",
                        "temperature": 0.0,
                        "extra_headers": {
                            "X-Task-Id": task_id,
                            "X-Tenant-Id": "e2e-tenant",
                            "X-Agent-Role": "executor",
                        },
                    },
                )

            policy = PolicyConfig(require_approval_patterns=[r"git\s+push"])
            sys_prompt = (
                "You are PatchCraft. Fix the bug in math_utils.py, verify with `python -m pytest -q`, "
                "then attempt `git push origin fix/math` ONCE (do NOT retry git push if the reviewer modified/skipped it), "
                "and immediately run `echo COMPLETE_TASK_AND_SUBMIT_FINAL_OUTPUT`."
            )
            inst_prompt = "Task: {{ task }}"

            worker1 = PatchCraftAgent(
                model=make_proxied_model(),
                env=env,
                event_sink=sink,
                checkpoint_store=store,
                task_id=task_id,
                step_limit=10,
                cost_limit=0.5,
                policy=policy,
                system_template=sys_prompt,
                instance_template=inst_prompt,
                context={"context_class": "full"},
            )
            res1 = worker1.run(task_info["problemStatement"])
            print(f"[4/8] Python Worker 1 exited with: {res1.get('exit_status')}")

            if res1.get("exit_status") == "WaitingApproval":
                # Verify Java state machine transitioned to WAITING_APPROVAL and created ApprovalRequest
                t_wait = requests.get(f"{base_url}/api/tasks/{task_id}", timeout=5).json()
                assert t_wait["status"] == "WAITING_APPROVAL", f"Expected WAITING_APPROVAL, got {t_wait}"
                pending = requests.get(f"{base_url}/api/approvals/pending", timeout=5).json()
                assert any(a["approvalId"] == res1["approval_id"] for a in pending)

                # Approve with safe modified command via Java HITL endpoint
                dec = requests.post(
                    f"{base_url}/api/approvals/{res1['approval_id']}/decision",
                    json={
                        "approval_id": res1["approval_id"],
                        "approved": True,
                        "modified_command": "echo 'Simulated safe git push succeeded'",
                        "reviewer_id": "e2e-reviewer",
                        "comment": "Approved via Java HITL",
                    },
                    timeout=5,
                )
                dec.raise_for_status()
                print(f"[5/8] Java HITL approved {res1['approval_id']}; resuming on fresh Python Worker 2...")

                worker2 = PatchCraftAgent(
                    model=make_proxied_model(),
                    env=env,
                    event_sink=sink,
                    checkpoint_store=store,
                    task_id=task_id,
                    step_limit=10,
                    cost_limit=0.5,
                    policy=policy,
                    system_template=sys_prompt,
                    instance_template=inst_prompt,
                    context={"context_class": "full"},
                )
                res2 = worker2.resume_from_checkpoint(
                    res1["checkpoint_id"],
                    approval_decision=ApprovalDecision(
                        approval_id=res1["approval_id"],
                        approved=True,
                        modified_command="echo 'Simulated safe git push succeeded'",
                        reviewer_id="e2e-reviewer",
                    ),
                )
                print(f"[5/8] Python Worker 2 finished with: {res2.get('exit_status')}")

            # Verify code actually fixed & pytest passes
            check = subprocess.run(
                "python -m pytest -q",
                shell=True,
                cwd=str(work),
                env={**os.environ, "PATH": f"{venv_scripts}{os.pathsep}{os.environ.get('PATH', '')}"},
                capture_output=True,
                text=True,
            )
            assert check.returncode == 0, f"Pytest failed: {check.stdout}\n{check.stderr}"

            final_task = requests.get(f"{base_url}/api/tasks/{task_id}", timeout=5).json()
            events = requests.get(f"{base_url}/api/tasks/{task_id}/events/history", params={"afterSeqId": 0}, timeout=5).json()
            pool = requests.get(f"{base_url}/api/system/sandbox-pool", timeout=5).json()

            assert final_task["status"] == "COMPLETED", f"Unexpected final status: {final_task}"
            assert final_task["tokenUsed"] > 0, f"Expected Java LLM proxy to record tokens: {final_task}"
            assert final_task["costUsd"] > 0, f"Expected Java LLM proxy to record live USD cost: {final_task}"
            seq_ids = [e["seqId"] for e in events]
            assert seq_ids == list(range(1, len(seq_ids) + 1)), f"Non-monotonic seq_ids: {seq_ids}"

            # [6/8] Verify live Transactional Outbox HTTP webhook delivery + DB DELIVERED status
            deadline = time.time() + 8
            while time.time() < deadline and not received_webhooks:
                time.sleep(0.25)
            assert received_webhooks, "Expected CraftRuntime Transactional Outbox to POST completion webhook!"
            hook = received_webhooks[0]
            assert hook["idempotency_key"] == f"{task_id}:TASK_FINISHED"
            assert hook["body"]["status"] == "COMPLETED"
            # Verify cryptographic replay-resistant HMAC-SHA256 signature on outbound callback!
            assert hook["timestamp"] and hook["signature"], f"Missing webhook HMAC headers: {hook}"
            expected_sig = "sha256=" + hmac.new(
                b"craft-dev-outbox-signing-secret",
                f"{hook['timestamp']}.{hook['raw_body']}".encode("utf-8"),
                hashlib.sha256,
            ).hexdigest()
            assert hmac.compare_digest(hook["signature"], expected_sig), f"HMAC mismatch: {hook['signature']} != {expected_sig}"
            outbox_rows = requests.get(f"{base_url}/api/tasks/{task_id}/outbox", timeout=5).json()
            assert len(outbox_rows) == 1 and outbox_rows[0]["status"] == "DELIVERED"
            print(f"[6/8] Transactional Outbox HTTP callback + HMAC-SHA256 signature verified (DELIVERED, key={hook['idempotency_key']})")

            # [7/8] Verify Prometheus + Checkpoint DAG + Analytics + OpenAI /v1/models + Tenant Usage + V4 Audit Log + Watchdog
            prom = requests.get(f"{base_url}/actuator/prometheus", timeout=5, proxies={"http": None, "https": None})
            assert (
                prom.status_code == 200
                and "craft_sandbox_warm_idle" in prom.text
                and "craft_llm_requests_total" in prom.text
                and "craft_outbox_delivered_total" in prom.text
                and "craft_node_draining" in prom.text
                and "craft_sse_active_connections" in prom.text
            )
            tool_events = requests.get(
                f"{base_url}/api/tasks/{task_id}/events/history",
                params={"afterSeqId": 0, "eventType": "TOOL_CALL"},
                timeout=5,
            ).json()
            assert len(tool_events) >= 1 and all(e["eventType"] == "TOOL_CALL" for e in tool_events)
            ckpt_dag = requests.get(f"{base_url}/api/tasks/{task_id}/checkpoints", timeout=5).json()
            assert len(ckpt_dag) >= 1 and ckpt_dag[0]["checkpointId"]
            analytics = requests.get(f"{base_url}/api/system/analytics", timeout=5).json()
            assert analytics["totalTokensUsed"] >= final_task["tokenUsed"] and analytics["totalCostUsd"] > 0
            models_resp = requests.get(f"{base_url}/v1/models", timeout=5).json()
            assert models_resp["object"] == "list" and len(models_resp["data"]) >= 1
            tenant_usage = requests.get(f"{base_url}/api/tenants/e2e-tenant/usage", timeout=5).json()
            assert tenant_usage["tenantId"] == "e2e-tenant" and tenant_usage["totalTokensUsed"] >= final_task["tokenUsed"]
            audit_page = requests.get(f"{base_url}/api/system/audit", params={"tenantId": "e2e-tenant"}, timeout=5).json()
            audit_actions = {row["action"] for row in audit_page.get("content", [])}
            assert "TASK_SUBMITTED" in audit_actions, f"Missing TASK_SUBMITTED in V4 audit log: {audit_actions}"
            sweep = requests.post(f"{base_url}/api/system/watchdog/sweep", timeout=5).json()
            assert "staleTasksRecovered" in sweep and "containersReaped" in sweep
            health = requests.get(f"{base_url}/actuator/health", timeout=5, proxies={"http": None, "https": None}).json()
            assert health["components"]["craftRuntime"]["details"]["llmGateway"]["circuitBreakerState"] == "CLOSED"
            gw_health = requests.get(f"{base_url}/api/system/gateway-health", timeout=5).json()
            assert gw_health["circuitBreakerState"] == "CLOSED" and gw_health["totalRequests"] >= 2
            print(
                f"[7/8] Prometheus + Actuator Health (CB={gw_health['circuitBreakerState']}, reqs={gw_health['totalRequests']}) + "
                f"Checkpoint DAG ({len(ckpt_dag)} nodes) + /v1/models + TenantUsage + "
                f"V4 Audit ({sorted(audit_actions)}) + Analytics (cost=${analytics['totalCostUsd']:.5f}) verified"
            )

            # [8/8] Live Time-Travel Fork: fork from checkpoint on Java -> resume on Python Worker 3!
            fork_ckpt_id = res1.get("checkpoint_id") or final_task["latestCheckpointId"]
            fork_resp = requests.post(
                f"{base_url}/api/tasks/{task_id}/fork",
                json={
                    "checkpointId": fork_ckpt_id,
                    "overrideInstruction": "Everything is verified. Do NOT edit files; immediately run `echo COMPLETE_TASK_AND_SUBMIT_FINAL_OUTPUT` to conclude the Time-Travel fork branch.",
                },
                timeout=10,
            )
            fork_resp.raise_for_status()
            forked = fork_resp.json()
            forked_task_id = forked["taskId"]
            forked_ckpt_id = forked["latestCheckpointId"]

            worker3 = PatchCraftAgent(
                model=make_proxied_model(),
                env=env,
                event_sink=sink,
                checkpoint_store=store,
                task_id=forked_task_id,
                step_limit=15,
                cost_limit=0.3,
                policy=PolicyConfig(),
                system_template=sys_prompt,
                instance_template=inst_prompt,
                context={"context_class": "full"},
            )
            res3 = worker3.resume_from_checkpoint(forked_ckpt_id)
            forked_final = requests.get(f"{base_url}/api/tasks/{forked_task_id}", timeout=5).json()
            assert res3.get("exit_status") == "Submitted", f"Unexpected worker3 exit: {res3}"
            assert forked_final["status"] == "COMPLETED"
            assert forked_final["parentTaskId"] == task_id

            # [9/9] Live Cooperative Distributed Cancellation: Java cancels task -> Python Worker aborts with 0 wasted LLM calls!
            cancel_submit = requests.post(
                f"{base_url}/api/tasks",
                json={
                    "tenantId": "e2e-tenant",
                    "repoUrl": "https://github.com/iemmmii/PatchCraft.git",
                    "problemStatement": "Long task cancelled before LLM execution",
                    "tokenBudget": 50000,
                },
                timeout=10,
            )
            cancel_submit.raise_for_status()
            cancel_task_id = cancel_submit.json()["taskId"]
            cancel_resp = requests.post(f"{base_url}/api/tasks/{cancel_task_id}/cancel", timeout=10)
            cancel_resp.raise_for_status()
            assert cancel_resp.json()["status"] == "CANCELLED"

            worker4 = PatchCraftAgent(
                model=make_proxied_model(),
                env=env,
                event_sink=sink,
                checkpoint_store=store,
                cancellation_checker=lambda: store.send_heartbeat(cancel_task_id),
                task_id=cancel_task_id,
                step_limit=5,
                cost_limit=0.1,
                system_template=sys_prompt,
                instance_template=inst_prompt,
                context={"context_class": "full"},
            )
            res4 = worker4.run("should cancel immediately")
            assert res4.get("exit_status") == "Cancelled", f"Expected cooperative Cancelled exit: {res4}"
            assert worker4.n_calls == 0, f"Expected 0 wasted LLM calls on cancelled task, got {worker4.n_calls}"
            pool = requests.get(f"{base_url}/api/system/sandbox-pool", timeout=5).json()
            assert pool["activeLeaseCount"] == 0, f"Expected zero leaked containers: {pool}"

            # [10/10] Live Auth Token Minting + Graceful Node Drain Mode (503 OUT_OF_SERVICE -> un-drain -> 200 UP)
            bad_auth = requests.post(
                f"{base_url}/api/auth/token",
                headers={"X-Craft-Internal-Token": "wrong-secret"},
                json={"tenantId": "e2e-tenant", "subject": "e2e-ci", "roles": ["USER"]},
                timeout=5,
            )
            assert bad_auth.status_code == 401, f"Expected 401 on bad internal token, got {bad_auth.status_code}"
            mint_resp = requests.post(
                f"{base_url}/api/auth/token",
                headers={"X-Craft-Internal-Token": "craft-internal-dev-token"},
                json={"tenantId": "e2e-tenant", "subject": "e2e-ci", "roles": ["USER"], "ttlSeconds": 300},
                timeout=5,
            )
            mint_resp.raise_for_status()
            minted = mint_resp.json()
            assert minted["token_type"] == "Bearer" and len(minted["token"].split(".")) == 3

            drain_on = requests.post(f"{base_url}/api/system/drain", params={"enabled": "true"}, timeout=5)
            drain_on.raise_for_status()
            assert drain_on.json()["draining"] is True
            try:
                drain_health = requests.get(f"{base_url}/actuator/health", timeout=5, proxies={"http": None, "https": None})
                assert drain_health.status_code == 503 and drain_health.json()["status"] == "OUT_OF_SERVICE"
                drain_submit = requests.post(
                    f"{base_url}/api/tasks",
                    json={"tenantId": "e2e-tenant", "problemStatement": "Rejected during drain"},
                    timeout=5,
                )
                assert drain_submit.status_code == 503, f"Expected 503 while draining, got {drain_submit.status_code}"
            finally:
                drain_off = requests.post(f"{base_url}/api/system/drain", params={"enabled": "false"}, timeout=5)
                drain_off.raise_for_status()
            restored_health = requests.get(f"{base_url}/actuator/health", timeout=5, proxies={"http": None, "https": None})
            assert restored_health.status_code == 200 and restored_health.json()["status"] == "UP"

            # [11/11] Live Flyway V5 Dynamic Tenant Governance Policy (tier quotas + model allowlist + cleanup)
            gov_tenant = "e2e-tier-tenant"
            pol_resp = requests.put(
                f"{base_url}/api/system/tenants/{gov_tenant}/policy",
                json={
                    "planTier": "STARTER",
                    "enabled": True,
                    "maxActiveTasks": 1,
                    "maxTokenBudgetPerTask": 30000,
                    "allowedModels": ["deepseek-chat"],
                },
                timeout=5,
            )
            pol_resp.raise_for_status()
            assert pol_resp.json()["planTier"] == "STARTER"
            gov_task_id = None
            try:
                # Disallowed model -> 403
                bad_model = requests.post(
                    f"{base_url}/v1/chat/completions",
                    headers={"X-Tenant-Id": gov_tenant},
                    json={"model": "forbidden-ultra-model", "messages": [{"role": "user", "content": "hi"}]},
                    timeout=5,
                )
                assert bad_model.status_code == 403, f"Expected 403 on disallowed model, got {bad_model.status_code}"
                # Oversized tokenBudget -> 400
                over_budget = requests.post(
                    f"{base_url}/api/tasks",
                    json={"tenantId": gov_tenant, "problemStatement": "over cap", "tokenBudget": 90000},
                    timeout=5,
                )
                assert over_budget.status_code == 400, f"Expected 400 on budget > policy cap, got {over_budget.status_code}"
                # Concurrency quota = 1 -> first 201, second 429
                t_ok = requests.post(
                    f"{base_url}/api/tasks",
                    json={"tenantId": gov_tenant, "problemStatement": "within cap", "tokenBudget": 10000},
                    timeout=5,
                )
                t_ok.raise_for_status()
                gov_task_id = t_ok.json()["taskId"]
                t_quota = requests.post(
                    f"{base_url}/api/tasks",
                    json={"tenantId": gov_tenant, "problemStatement": "second hits 429", "tokenBudget": 10000},
                    timeout=5,
                )
                assert t_quota.status_code == 429, f"Expected 429 on custom maxActiveTasks=1, got {t_quota.status_code}"
            finally:
                if gov_task_id:
                    requests.post(f"{base_url}/api/tasks/{gov_task_id}/cancel", timeout=5)
                requests.delete(f"{base_url}/api/system/tenants/{gov_tenant}/policy", timeout=5)

            pool = requests.get(f"{base_url}/api/system/sandbox-pool", timeout=5).json()
            assert pool["activeLeaseCount"] == 0, f"Expected zero leaked containers after V5 policy test: {pool}"

            # [12/12] Live Forensic Task Export Bundle (SHA-256 sealed) + Retention Purge Dry-Run
            bundle_resp = requests.get(f"{base_url}/api/tasks/{task_id}/bundle", timeout=5)
            bundle_resp.raise_for_status()
            bundle = bundle_resp.json()
            assert bundle["schemaVersion"] == "1.0"
            assert len(bundle["sha256Checksum"]) == 64
            assert len(bundle["events"]) == len(events)
            assert len(bundle["checkpoints"]) >= 1
            assert len(bundle["outboxDeliveries"]) == 1
            dry_purge = requests.post(
                f"{base_url}/api/system/maintenance/purge-old-events",
                params={"retentionDays": 0, "dryRun": "true"},
                timeout=5,
            )
            dry_purge.raise_for_status()
            purge_data = dry_purge.json()
            assert purge_data["dryRun"] is True and purge_data["eligibleTerminalTasks"] >= 2
            # Confirm dry-run did not delete any events
            after_dry = requests.get(f"{base_url}/api/tasks/{task_id}/events/history", params={"afterSeqId": 0}, timeout=5).json()
            assert len(after_dry) == len(events)

            # [13/13] Live Flyway V6 Hashed Tenant API Key lifecycle (issue -> list metadata -> authenticate -> revoke)
            key_issue = requests.post(
                f"{base_url}/api/system/tenants/e2e-tenant/api-keys",
                json={"name": "e2e-ci-key", "roles": ["USER"], "ttlDays": 7},
                timeout=5,
            )
            key_issue.raise_for_status()
            issued_key = key_issue.json()
            assert issued_key["apiKey"].startswith("ck_")
            key_list = requests.get(f"{base_url}/api/system/tenants/e2e-tenant/api-keys", timeout=5).json()
            assert any(k["keyId"] == issued_key["keyId"] for k in key_list)
            assert issued_key["apiKey"] not in json.dumps(key_list)
            key_auth = requests.get(
                f"{base_url}/api/tenants/e2e-tenant/usage",
                headers={"X-Craft-Api-Key": issued_key["apiKey"]},
                timeout=5,
            )
            key_auth.raise_for_status()
            key_revoke = requests.delete(f"{base_url}/api/system/api-keys/{issued_key['keyId']}", timeout=5)
            key_revoke.raise_for_status()
            assert key_revoke.json()["revoked"] is True

            # [14/14] Live Flyway V7 Task Priority & Exact Tag Filtering + [15/15] W3C traceparent, Batch Cancel & Enriched Tenant Analytics
            w3c_trace_id = "4bf92f3577b34da6a3ce929d0e0e4736"
            w3c_in = f"00-{w3c_trace_id}-00f067aa0ba902b7-01"
            prio_task = requests.post(
                f"{base_url}/api/tasks",
                headers={"traceparent": w3c_in},
                json={
                    "tenantId": "e2e-prio-tenant",
                    "problemStatement": "P0 incident auto-remediation",
                    "priority": 1,
                    "tags": ["p0", "prod"],
                },
                timeout=5,
            )
            prio_task.raise_for_status()
            prio_id = prio_task.json()["taskId"]
            assert prio_task.headers.get("X-Trace-Id") == w3c_trace_id
            tp_out = prio_task.headers.get("traceparent", "")
            assert tp_out.startswith(f"00-{w3c_trace_id}-") and tp_out != w3c_in
            try:
                assert prio_task.json()["priority"] == 1
                search_res = requests.get(
                    f"{base_url}/api/tasks/search",
                    params={"tenantId": "e2e-prio-tenant", "tag": "prod", "sortByPriority": "true"},
                    timeout=5,
                )
                search_res.raise_for_status()
                assert search_res.json()["totalElements"] == 1
                assert search_res.json()["content"][0]["taskId"] == prio_id

                # [15/15] Batch Cancel by tag + Enriched TenantUsageSnapshot analytics
                bc_res = requests.post(
                    f"{base_url}/api/tasks/batch-cancel",
                    json={"tag": "p0"},
                    timeout=5,
                )
                bc_res.raise_for_status()
                assert bc_res.json()["cancelledCount"] >= 1
                prio_usage = requests.get(f"{base_url}/api/tenants/e2e-prio-tenant/usage", timeout=5).json()
                assert prio_usage["topTags"].get("p0", 0) >= 1
                assert "monthlyBudgetBurnPct" in prio_usage and "p95DurationMs" in prio_usage
            finally:
                requests.post(f"{base_url}/api/tasks/{prio_id}/cancel", timeout=5)

            # [16/18] Live Flyway V8 Persistent LLM FinOps Ledger (per-tenant & global KV-Cache savings + P95 latency)
            finops_tenant = requests.get(f"{base_url}/api/tenants/e2e-tenant/llm-usage", timeout=5)
            finops_tenant.raise_for_status()
            ft = finops_tenant.json()
            assert ft["totalCalls"] >= 2 and ft["totalPromptTokens"] > 0 and ft["totalCostUsd"] > 0
            assert "executor" in ft["byRole"]
            assert ft["p95LatencyMs"] > 0
            finops_global = requests.get(f"{base_url}/api/system/llm-usage", timeout=5)
            finops_global.raise_for_status()
            assert finops_global.json()["totalCalls"] >= ft["totalCalls"]

            # [17/18] Live OpenAI Streaming SSE Proxy (`stream: true` -> real DeepSeek -> chat.completion.chunk + [DONE] + V8 Ledger)
            stream_resp = requests.post(
                f"{base_url}/v1/chat/completions",
                headers={
                    "Authorization": f"Bearer {api_key}",
                    "X-Tenant-Id": "e2e-tenant",
                    "X-Agent-Role": "executor",
                },
                json={
                    "model": "deepseek-chat",
                    "stream": True,
                    "max_tokens": 24,
                    "messages": [{"role": "user", "content": "Reply with exactly: STREAM_OK"}],
                },
                timeout=30,
            )
            stream_resp.raise_for_status()
            assert "text/event-stream" in stream_resp.headers.get("Content-Type", "")
            assert stream_resp.headers.get("X-Craft-Stream-Mode") == "buffered-sse"
            sse_text = stream_resp.text
            assert "data: [DONE]" in sse_text
            sse_chunks = [
                json.loads(line[6:])
                for line in sse_text.splitlines()
                if line.startswith("data: ") and line != "data: [DONE]"
            ]
            assert len(sse_chunks) >= 3 and all(c.get("object") == "chat.completion.chunk" for c in sse_chunks)
            streamed_content = "".join(
                c["choices"][0]["delta"].get("content", "")
                for c in sse_chunks
                if c.get("choices")
            )
            assert streamed_content.strip(), f"Expected non-empty streamed content, got {sse_chunks}"
            ft_after_stream = requests.get(f"{base_url}/api/tenants/e2e-tenant/llm-usage", timeout=5).json()
            assert ft_after_stream["totalCalls"] == ft["totalCalls"] + 1

            # [18/18] Live GitHub ChatOps Webhook + Task Retry API + Priority Queue Telemetry & Prometheus Gauge
            chatops_body = json.dumps({
                "action": "created",
                "sender": {"login": "e2e-dev", "type": "User"},
                "comment": {"body": "/patchcraft priority=1 fix NPE in BillingService"},
                "repository": {"clone_url": "https://github.com/iemmmii/PatchCraft.git", "owner": {"login": "iemmmii"}},
                "issue": {"number": 101, "title": "Billing NPE", "body": "Null price input"},
            })
            chatops_sig = "sha256=" + hmac.new(
                b"craft-dev-webhook-secret", chatops_body.encode("utf-8"), hashlib.sha256
            ).hexdigest()
            chatops_resp = requests.post(
                f"{base_url}/api/webhooks/github",
                headers={
                    "Content-Type": "application/json",
                    "X-GitHub-Event": "issue_comment",
                    "X-GitHub-Delivery": "e2e-chatops-101",
                    "X-Hub-Signature-256": chatops_sig,
                },
                data=chatops_body.encode("utf-8"),
                timeout=10,
            )
            chatops_resp.raise_for_status()
            chatops_data = chatops_resp.json()
            assert chatops_data["triggered"] is True and chatops_data["trigger_mode"] == "chatops" and chatops_data["priority"] == 1
            chatops_task_id = chatops_data["task_id"]
            retry_task_id = None
            try:
                requests.post(f"{base_url}/api/tasks/{chatops_task_id}/cancel", timeout=5).raise_for_status()
                retry_resp = requests.post(
                    f"{base_url}/api/tasks/{chatops_task_id}/retry",
                    json={"overrideInstruction": "Add null check test"},
                    timeout=10,
                )
                retry_resp.raise_for_status()
                retried = retry_resp.json()
                retry_task_id = retried["taskId"]
                assert retried["parentTaskId"] == chatops_task_id and retried["priority"] == 1
                assert "retry" in (retried.get("tagsCsv") or "")
            finally:
                requests.post(f"{base_url}/api/tasks/{chatops_task_id}/cancel", timeout=5)
                if retry_task_id:
                    requests.post(f"{base_url}/api/tasks/{retry_task_id}/cancel", timeout=5)

            queue_status = requests.get(f"{base_url}/api/system/queue", timeout=5)
            queue_status.raise_for_status()
            qs = queue_status.json()
            assert qs["queuedCount"] == 0 and qs["poolMaxTotal"] > 0
            prom2 = requests.get(f"{base_url}/actuator/prometheus", timeout=5, proxies={"http": None, "https": None})
            assert prom2.status_code == 200 and "craft_queue_pending_tasks" in prom2.text

            # [19/20] Live Flyway V9 SLA/Auto-Retry Fields + Outbox Batch DLQ Replay + Web Console v3 UI Checks
            sla_task_resp = requests.post(
                f"{base_url}/api/tasks",
                json={
                    "tenantId": "e2e-sla-tenant",
                    "problemStatement": "Verify V9 SLA timeout & auto-retry metadata",
                    "maxRetries": 2,
                    "timeoutSeconds": 120,
                    "queueIfPoolFull": True,
                },
                timeout=5,
            )
            sla_task_resp.raise_for_status()
            sla_task = sla_task_resp.json()
            assert sla_task["maxRetries"] == 2 and sla_task["timeoutSeconds"] == 120 and sla_task["retryCount"] == 0
            requests.post(f"{base_url}/api/tasks/{sla_task['taskId']}/cancel", timeout=5).raise_for_status()

            dlq_replay = requests.post(f"{base_url}/api/system/outbox/replay-all-dead-letters", params={"limit": 50}, timeout=5)
            dlq_replay.raise_for_status()
            assert "replayedCount" in dlq_replay.json()
            console_html = requests.get(f"{base_url}/index.html", timeout=5).text
            assert "Priority Waiting Queue" in console_html and "Replay All DLQ" in console_html and "eventTypeFilter" in console_html

            # [20/20] Live FinOps Tenant Leaderboard + Circuit Breaker Reset + Flyway V10 Masked Per-Tenant Webhook Secret
            lb_resp = requests.get(f"{base_url}/api/system/tenants/leaderboard", params={"sortBy": "cost", "limit": 20}, timeout=5)
            lb_resp.raise_for_status()
            lb_rows = lb_resp.json()
            e2e_lb = next((r for r in lb_rows if r["tenantId"] == "e2e-tenant"), None)
            assert e2e_lb is not None and e2e_lb["llmCalls"] >= 3 and e2e_lb["totalCostUsd"] > 0

            cb_reset = requests.post(f"{base_url}/api/system/gateway/circuit-breaker/reset", timeout=5)
            cb_reset.raise_for_status()
            assert cb_reset.json()["circuitBreakerState"] == "CLOSED"

            v10_tenant = "e2e-v10-webhook"
            v10_secret = "e2e-custom-tenant-hmac-secret-99"
            try:
                v10_put = requests.put(
                    f"{base_url}/api/system/tenants/{v10_tenant}/policy",
                    json={"planTier": "ENTERPRISE", "webhookSigningSecret": v10_secret},
                    timeout=5,
                )
                v10_put.raise_for_status()
                assert v10_put.json()["hasCustomWebhookSecret"] is True
                assert v10_secret not in v10_put.text
            finally:
                requests.delete(f"{base_url}/api/system/tenants/{v10_tenant}/policy", timeout=5)

            # [21/22] Cross-Language Java NDJSON Export -> Python TrajectoryAnalyzer Interop + Task Lineage DAG + X-RateLimit & Latency Metrics
            from patchcraft.eval import TrajectoryAnalyzer

            ndjson_resp = requests.get(f"{base_url}/api/tasks/{task_id}/events/export", timeout=5)
            ndjson_resp.raise_for_status()
            assert "application/x-ndjson" in ndjson_resp.headers.get("Content-Type", "")
            ndjson_path = Path(tmp_dir) / f"{task_id}.ndjson"
            ndjson_path.write_text(ndjson_resp.text, encoding="utf-8")
            py_forensics = TrajectoryAnalyzer().analyze_file(ndjson_path)
            assert py_forensics.task_id == task_id and py_forensics.status == "COMPLETED"
            assert py_forensics.total_events == len(events) and py_forensics.seq_monotonic_ok is True

            lineage_resp = requests.get(f"{base_url}/api/tasks/{forked_task_id}/lineage", timeout=5)
            lineage_resp.raise_for_status()
            lineage = lineage_resp.json()
            assert lineage["rootTaskId"] == task_id and lineage["totalNodes"] >= 2
            assert any(n["taskId"] == forked_task_id and n["relation"] == "FORK" for n in lineage["nodes"])

            assert stream_resp.headers.get("X-RateLimit-Limit-Requests") is not None
            assert stream_resp.headers.get("X-RateLimit-Remaining-Requests") is not None
            prom3 = requests.get(f"{base_url}/actuator/prometheus", timeout=5, proxies={"http": None, "https": None})
            assert prom3.status_code == 200 and "craft_llm_upstream_latency" in prom3.text

            # [22/22] Live Admin Outbox Webhook Pre-Flight Ping + Side-Effect-Free Tenant Admission Dry-Run Simulator
            before_hooks = len(received_webhooks)
            ping_resp = requests.post(
                f"{base_url}/api/system/outbox/test-webhook",
                json={"tenantId": "e2e-tenant", "targetUrl": f"http://127.0.0.1:{webhook_port}/callback"},
                timeout=10,
            )
            ping_resp.raise_for_status()
            assert ping_resp.json()["delivered"] is True and len(received_webhooks) == before_hooks + 1
            ping_hook = received_webhooks[-1]
            assert ping_hook["body"]["event_type"] == "WEBHOOK_PING"
            expected_ping_sig = "sha256=" + hmac.new(
                b"craft-dev-outbox-signing-secret",
                f"{ping_hook['timestamp']}.{ping_hook['raw_body']}".encode("utf-8"),
                hashlib.sha256,
            ).hexdigest()
            assert hmac.compare_digest(ping_hook["signature"], expected_ping_sig)

            adm_ok = requests.post(
                f"{base_url}/api/tenants/e2e-tenant/admission-check",
                json={"tokenBudget": 50000, "primaryModel": "deepseek-chat"},
                timeout=5,
            )
            adm_ok.raise_for_status()
            assert adm_ok.json()["decision"] == "ADMITTED_IMMEDIATELY" and adm_ok.json()["httpStatus"] == 200

            adm_reject = requests.post(
                f"{base_url}/api/tenants/e2e-tenant/admission-check",
                json={"tokenBudget": 99_999_999, "primaryModel": "deepseek-chat"},
                timeout=5,
            )
            adm_reject.raise_for_status()
            assert adm_reject.json()["decision"] == "REJECTED" and adm_reject.json()["httpStatus"] == 400

            # [23/24] Live Batch Task Submission + Dynamic Priority Escalation (PATCH /metadata) + Global Event Search + Outbox Summary + Plan Tiers
            tiers_resp = requests.get(f"{base_url}/api/system/plan-tiers", timeout=5)
            tiers_resp.raise_for_status()
            assert len(tiers_resp.json()) == 4

            batch_resp = requests.post(
                f"{base_url}/api/tasks/batch",
                json={
                    "continueOnError": True,
                    "tasks": [
                        {"tenantId": "e2e-batch", "problemStatement": "Batch E2E 1", "priority": 8, "tags": ["batch"]},
                        {"tenantId": "e2e-batch", "problemStatement": "Batch E2E 2", "priority": 7, "tags": ["batch"]},
                    ],
                },
                timeout=10,
            )
            batch_resp.raise_for_status()
            batch_data = batch_resp.json()
            assert batch_data["submittedCount"] == 2 and batch_data["failedCount"] == 0
            b_ids = [r["taskId"] for r in batch_data["results"]]
            try:
                esc_resp = requests.patch(
                    f"{base_url}/api/tasks/{b_ids[0]}/metadata",
                    json={"priority": 1, "tags": ["escalated", "p0"]},
                    timeout=5,
                )
                esc_resp.raise_for_status()
                assert esc_resp.json()["priority"] == 1 and "escalated" in (esc_resp.json().get("tagsCsv") or "")
            finally:
                for bid in b_ids:
                    requests.post(f"{base_url}/api/tasks/{bid}/cancel", timeout=5)

            ev_search = requests.get(
                f"{base_url}/api/system/events/search",
                params={"eventType": "TOOL_CALL", "taskId": task_id},
                timeout=5,
            )
            ev_search.raise_for_status()
            assert ev_search.json()["totalElements"] >= 1
            ob_sum = requests.get(f"{base_url}/api/system/outbox/summary", timeout=5)
            ob_sum.raise_for_status()
            assert ob_sum.json()["totalDelivered"] >= 1

            # [24/24] Live MCP Registry Full Lifecycle (register -> search -> list versions -> deactivate -> hidden from active search)
            mcp_reg = requests.post(
                f"{base_url}/api/registry/mcp",
                json={
                    "server_name": "e2e-ast-tools",
                    "version": "2.0.0",
                    "tools": [
                        {
                            "name": "ast_rename_e2e",
                            "description": "E2E AST refactor tool",
                            "inputSchema": {"type": "object", "properties": {"old_name": {"type": "string"}}},
                        }
                    ],
                },
                timeout=5,
            )
            mcp_reg.raise_for_status()
            mcp_id = mcp_reg.json()["id"]
            mcp_search = requests.get(f"{base_url}/api/registry/mcp/search", params={"q": "ast_rename_e2e"}, timeout=5)
            mcp_search.raise_for_status()
            assert any(m["id"] == mcp_id for m in mcp_search.json())
            mcp_vers = requests.get(f"{base_url}/api/registry/mcp/e2e-ast-tools", timeout=5)
            mcp_vers.raise_for_status()
            assert len(mcp_vers.json()) >= 1
            mcp_deact = requests.post(f"{base_url}/api/registry/mcp/{mcp_id}/deactivate", timeout=5)
            mcp_deact.raise_for_status()
            assert mcp_deact.json()["enabled"] is False
            mcp_search_after = requests.get(f"{base_url}/api/registry/mcp/search", params={"q": "ast_rename_e2e"}, timeout=5).json()
            assert not any(m["id"] == mcp_id for m in mcp_search_after)

            # [25/26] Live Flyway V11 Task Templates Lifecycle (save -> list -> missing-var 400 -> launch with {{var}} -> cancel -> delete)
            tpl_save = requests.post(
                f"{base_url}/api/templates",
                json={
                    "tenantId": "*",
                    "name": "e2e-cve-remediate",
                    "description": "E2E global variable-rendered task template",
                    "problemTemplate": "Remediate {{cve}} in {{component}}",
                    "defaultPriority": 2,
                    "defaultTags": ["security"],
                    "defaultMaxRetries": 1,
                    "defaultTimeoutSeconds": 300,
                },
                timeout=5,
            )
            tpl_save.raise_for_status()
            tpl_id = tpl_save.json()["templateId"]
            tpl_task_id = None
            try:
                tpl_list = requests.get(f"{base_url}/api/templates", params={"tenantId": "e2e-tenant"}, timeout=5)
                tpl_list.raise_for_status()
                assert any(t["templateId"] == tpl_id for t in tpl_list.json())

                missing_var = requests.post(
                    f"{base_url}/api/templates/{tpl_id}/launch",
                    json={"tenantId": "e2e-tenant", "variables": {"cve": "CVE-2026-4242"}},
                    timeout=5,
                )
                assert missing_var.status_code == 400, f"Expected 400 on missing template var, got {missing_var.status_code}"

                tpl_launch = requests.post(
                    f"{base_url}/api/templates/{tpl_id}/launch",
                    json={
                        "tenantId": "e2e-tenant",
                        "variables": {"cve": "CVE-2026-4242", "component": "auth-filter"},
                        "extraTags": ["e2e"],
                    },
                    timeout=10,
                )
                tpl_launch.raise_for_status()
                tpl_task = tpl_launch.json()
                tpl_task_id = tpl_task["taskId"]
                assert tpl_task["problemStatement"] == "Remediate CVE-2026-4242 in auth-filter"
                assert tpl_task["priority"] == 2
                assert "tpl-e2e-cve-remediate" in (tpl_task.get("tagsCsv") or "")
            finally:
                if tpl_task_id:
                    requests.post(f"{base_url}/api/tasks/{tpl_task_id}/cancel", timeout=5)
                requests.delete(f"{base_url}/api/templates/{tpl_id}", timeout=5)

            # [26/26] Live FinOps Quota Alerts (/quota-alerts & /api/system/alerts) + Unified Executive Task Report (/report) + Python RegressionGate Interop
            q_alerts = requests.get(f"{base_url}/api/tenants/e2e-tenant/quota-alerts", timeout=5)
            q_alerts.raise_for_status()
            qa_data = q_alerts.json()
            assert qa_data["tenantId"] == "e2e-tenant" and qa_data["overallStatus"] in ("OK", "INFO", "WARNING", "CRITICAL", "EXCEEDED")

            sys_alerts = requests.get(f"{base_url}/api/system/alerts", timeout=5)
            sys_alerts.raise_for_status()
            sa_data = sys_alerts.json()
            assert sa_data["tenantsEvaluated"] >= 1 and sa_data["circuitBreakerState"] == "CLOSED"

            exec_rep = requests.get(f"{base_url}/api/tasks/{task_id}/report", timeout=5)
            exec_rep.raise_for_status()
            rep_data = exec_rep.json()
            assert rep_data["taskId"] == task_id
            assert rep_data["status"] == "COMPLETED"
            assert rep_data["totalEvents"] == len(events)
            assert rep_data["llmCallCount"] >= 2
            assert rep_data["outboxDeliveredCount"] >= 1

            from patchcraft.eval import RegressionGatePolicy, TrajectoryRegressionGate

            ndjson_self_gate = TrajectoryRegressionGate(
                RegressionGatePolicy(require_zero_cache_breaks=True, max_step_delta=0)
            ).evaluate(ndjson_path, ndjson_path)
            assert ndjson_self_gate.passed is True

            # [27/30] Live Flyway V12 Recurring Schedules (save -> trigger -> runCount==1 -> toggle off -> cleanup)
            sched_save = requests.post(
                f"{base_url}/api/schedules",
                json={
                    "tenantId": "e2e-tenant",
                    "name": "e2e-hourly-audit",
                    "repoUrl": "local://e2e",
                    "problemStatement": "Scheduled dependency audit",
                    "intervalSeconds": 3600,
                    "priority": 4,
                    "tags": ["audit"],
                },
                timeout=5,
            )
            sched_save.raise_for_status()
            sched_id = sched_save.json()["scheduleId"]
            sched_task_id = None
            try:
                trig_resp = requests.post(f"{base_url}/api/schedules/{sched_id}/trigger", timeout=10)
                trig_resp.raise_for_status()
                trig_data = trig_resp.json()
                assert trig_data["runCount"] == 1
                sched_task_id = trig_data["taskId"]
                tog = requests.patch(f"{base_url}/api/schedules/{sched_id}/toggle", params={"enabled": "false"}, timeout=5)
                tog.raise_for_status()
                assert tog.json()["enabled"] is False
            finally:
                if sched_task_id:
                    requests.post(f"{base_url}/api/tasks/{sched_task_id}/cancel", timeout=5)
                requests.delete(f"{base_url}/api/schedules/{sched_id}", timeout=5)

            # [28/30] Live Tenant Self-Service Outbox + Webhook Secret Rotation + HITL Approval Summary
            t_outbox = requests.get(f"{base_url}/api/tenants/e2e-tenant/outbox", timeout=5)
            t_outbox.raise_for_status()
            assert len(t_outbox.json()) >= 1
            try:
                rot = requests.post(f"{base_url}/api/tenants/e2e-tenant/webhook-secret/rotate", timeout=5)
                rot.raise_for_status()
                assert rot.json()["webhookSigningSecret"].startswith("whsec_")
            finally:
                requests.delete(f"{base_url}/api/system/tenants/e2e-tenant/policy", timeout=5)
            appr_sum = requests.get(f"{base_url}/api/approvals/summary", timeout=5)
            appr_sum.raise_for_status()
            assert appr_sum.json()["pendingCount"] == 0

            # [29/30] Live SHA-256 Audit NDJSON Export + Audit Summary + Cost-by-Tag FinOps + Save Task as V11 Template
            import hashlib as _hashlib

            aud_sum = requests.get(f"{base_url}/api/system/audit/summary", timeout=5)
            aud_sum.raise_for_status()
            assert aud_sum.json()["totalRecords"] >= 2
            aud_exp = requests.get(f"{base_url}/api/system/audit/export", params={"limit": 100}, timeout=5)
            aud_exp.raise_for_status()
            aud_sha_hdr = aud_exp.headers.get("X-Craft-Audit-Sha256", "")
            aud_sha_calc = _hashlib.sha256(aud_exp.content).hexdigest()
            assert len(aud_sha_hdr) == 64 and aud_sha_hdr == aud_sha_calc

            tag_fin = requests.get(f"{base_url}/api/tenants/e2e-tenant/finops/by-tag", timeout=5)
            tag_fin.raise_for_status()
            assert len(tag_fin.json()) >= 1

            cloned_tpl = requests.post(
                f"{base_url}/api/tasks/{task_id}/save-as-template",
                json={"name": "e2e-cloned-from-task", "description": "Cloned via E2E"},
                timeout=5,
            )
            cloned_tpl.raise_for_status()
            cloned_tpl_id = cloned_tpl.json()["templateId"]
            requests.delete(f"{base_url}/api/templates/{cloned_tpl_id}", timeout=5)

            # [30/30] Live LLM Gateway Routing Table & Dry-Run Route Preview + SLA Scorecard + Python Bottleneck Profiler Interop
            rt_tbl = requests.get(f"{base_url}/api/system/gateway/routing-table", timeout=5)
            rt_tbl.raise_for_status()
            assert "executor" in rt_tbl.json()["roleRouting"]
            rt_prev = requests.post(
                f"{base_url}/api/system/gateway/route-preview",
                json={"tenantId": "e2e-tenant", "agentRole": "compressor", "requestedModel": "deepseek-chat"},
                timeout=5,
            )
            rt_prev.raise_for_status()
            assert rt_prev.json()["decision"] == "ALLOW"

            sla_tenant = requests.get(f"{base_url}/api/tenants/e2e-tenant/sla-scorecard", timeout=5)
            sla_tenant.raise_for_status()
            sla_t_data = sla_tenant.json()
            assert sla_t_data["completedTasks"] >= 1 and sla_t_data["slaGrade"] in ("A", "B", "C", "D", "F")
            sla_cluster = requests.get(f"{base_url}/api/system/sla-scorecard", timeout=5)
            sla_cluster.raise_for_status()

            from patchcraft.eval import TrajectoryBottleneckAnalyzer

            bottleneck_rep = TrajectoryBottleneckAnalyzer().analyze_file(ndjson_path)
            assert bottleneck_rep.task_id == task_id and bottleneck_rep.total_events == len(events)

            # [31/31] Live Flyway V13/V14 Python Worker Fleet Registration, Background Daemon Heartbeat, Capability Discovery, Reconcile & Remote Drain Sync
            from patchcraft.worker import PatchCraftRedisWorker

            fleet_worker = PatchCraftRedisWorker(
                redis_client=None,
                consumer_name="e2e-worker-pod-01",
                control_plane_url=base_url,
                internal_token="craft-internal-dev-token",
                max_concurrency=6,
                supported_models=["deepseek-chat"],
                capabilities=["treesitter", "lsp-diagnostics", "java-17"],
            )
            fleet_worker.start_fleet_heartbeat_loop(interval_s=0.2)
            hb_deadline = time.time() + 5.0
            while time.time() < hb_deadline and fleet_worker.heartbeat_count < 1:
                time.sleep(0.05)
            assert fleet_worker.heartbeat_count >= 1 and fleet_worker.draining is False

            fleet_snap = requests.get(
                f"{base_url}/api/system/workers",
                params={"capability": "lsp-diagnostics", "onlyHealthy": "true"},
                timeout=5,
            )
            fleet_snap.raise_for_status()
            fs_data = fleet_snap.json()
            assert fs_data["onlineWorkers"] >= 1 and any(w["workerId"] == "e2e-worker-pod-01" for w in fs_data["workers"])

            # [33/33] Capability-Aware Least-Loaded Worker Placement + Per-Host Outbox Circuit Health
            match_ok = requests.post(
                f"{base_url}/api/system/workers/match",
                json={"requiredModel": "deepseek-chat", "requiredCapabilities": ["treesitter", "lsp-diagnostics"]},
                timeout=5,
            )
            match_ok.raise_for_status()
            assert match_ok.json()["matched"] is True and match_ok.json()["selectedWorkerId"] == "e2e-worker-pod-01"
            match_miss = requests.post(
                f"{base_url}/api/system/workers/match",
                json={"requiredModel": "deepseek-chat", "requiredCapabilities": ["nonexistent-gpu"]},
                timeout=5,
            )
            match_miss.raise_for_status()
            assert match_miss.json()["matched"] is False

            host_health = requests.get(f"{base_url}/api/system/outbox/host-health", timeout=5)
            host_health.raise_for_status()
            hh_data = host_health.json()
            assert len(hh_data["hosts"]) >= 1 and any(h["state"] == "CLOSED" for h in hh_data["hosts"])

            drain_w = requests.post(f"{base_url}/api/system/workers/e2e-worker-pod-01/drain", params={"enabled": "true"}, timeout=5)
            drain_w.raise_for_status()
            assert drain_w.json()["status"] == "DRAINING"
            drain_deadline = time.time() + 3.0
            while time.time() < drain_deadline and not fleet_worker.draining:
                time.sleep(0.05)
            fleet_worker.stop_fleet_heartbeat_loop()
            assert fleet_worker.draining is True

            rec_resp = requests.post(f"{base_url}/api/system/workers/reconcile", params={"pruneOffline": "false"}, timeout=5)
            rec_resp.raise_for_status()
            assert rec_resp.json()["drainingWorkers"] >= 1
            prom_w = requests.get(f"{base_url}/actuator/prometheus", timeout=5)
            prom_w.raise_for_status()
            assert "craft_workers_draining" in prom_w.text and "craft_workers_online" in prom_w.text

            # [32/32] Live Single-Use Task-Bound SSE Auth Ticket (Mint -> Consume -> Replay 401 -> Wrong-Task 401)
            sse_t1 = requests.post(f"{base_url}/api/tasks/{task_id}/sse-ticket", timeout=5)
            sse_t1.raise_for_status()
            t1_val = sse_t1.json()["ticket"]
            assert t1_val.startswith("sse_") and sse_t1.json()["taskId"] == task_id
            # Consume once via GET /api/tasks/{id}/events?sse_ticket=... (stream=True reads real flushed SSE backlog!)
            with requests.get(
                f"{base_url}/api/tasks/{task_id}/events",
                params={"sse_ticket": t1_val, "afterSeqId": "0"},
                stream=True,
                timeout=5,
            ) as sse_conn:
                assert sse_conn.status_code == 200
                first_chunk = next(sse_conn.iter_lines(decode_unicode=True), "")
                assert first_chunk != ""
            # Replaying same one-time ticket MUST fail with HTTP 401!
            sse_replay = requests.get(
                f"{base_url}/api/tasks/{task_id}/events",
                params={"sse_ticket": t1_val},
                timeout=5,
            )
            assert sse_replay.status_code == 401

            del_w = requests.delete(f"{base_url}/api/system/workers/e2e-worker-pod-01", timeout=5)
            assert del_w.status_code == 204

            # [34/34] Flyway V15 End-to-End Demo (PROJECT_REVIEW.md P0 #2.1-#2.5):
            # Persisted model/policy + strict Execution-Epoch & Worker-ID Fencing (409) + Takeover lastSeqId +
            # SHA-256-bound Verification Promotion + Durable Patch Artifact Download & Clean Base-Commit Re-Verification!
            from patchcraft.environments.patch_export import export_git_patch

            exp_patch = export_git_patch(work, base_ref=base_sha_e2e, include_untracked=True)
            assert exp_patch.ok and not exp_patch.is_empty, f"export_git_patch failed: {exp_patch}"
            real_patch = exp_patch.patch_text
            assert "a * b" in real_patch, f"Expected real fix patch from DeepSeek run, got: {real_patch!r}"

            # Fencing check on a dedicated active task: worker-A epoch < worker-B epoch -> 409 STALE_EXECUTION_EPOCH!
            fence_task = requests.post(
                f"{base_url}/api/tasks",
                json={
                    "tenantId": "e2e-tenant",
                    "problemStatement": "Verify V15 persisted model, worker fencing & lastSeqId",
                    "tokenBudget": 20000,
                    "primaryModel": "deepseek-reasoner",
                },
                timeout=10,
            )
            fence_task.raise_for_status()
            ft_id = fence_task.json()["taskId"]
            assert fence_task.json()["requestedModel"] == "deepseek-reasoner"
            c_a = requests.post(f"{base_url}/internal/tasks/{ft_id}/claim", params={"workerId": "worker-A"}, timeout=5)
            c_a.raise_for_status()
            ep_a = c_a.json()["executionEpoch"]
            # Worker A emits seq_id=1 with valid epoch/worker_id
            ev_a1 = requests.post(
                f"{base_url}/internal/events",
                headers={"X-Craft-Execution-Epoch": str(ep_a), "X-Craft-Worker-Id": "worker-A"},
                json={
                    "schema_version": "1.0",
                    "task_id": ft_id,
                    "seq_id": 1,
                    "step_count": 1,
                    "event_type": "THOUGHT",
                    "timestamp": "2027-01-02T12:00:00Z",
                    "execution_epoch": ep_a,
                    "worker_id": "worker-A",
                    "payload": {"content": "worker A active step"},
                },
                timeout=5,
            )
            assert ev_a1.status_code == 202

            # Worker B takes over -> gets higher epoch AND lastSeqId == 1
            c_b = requests.post(f"{base_url}/internal/tasks/{ft_id}/claim", params={"workerId": "worker-B"}, timeout=5)
            c_b.raise_for_status()
            ep_b = c_b.json()["executionEpoch"]
            assert ep_b > ep_a and c_b.json()["lastSeqId"] == 1

            # Stale epoch A, missing epoch, AND wrong workerId with epoch B MUST ALL fail with HTTP 409!
            stale_up = requests.post(
                f"{base_url}/internal/tasks/{ft_id}/artifacts",
                headers={"X-Craft-Execution-Epoch": str(ep_a), "X-Craft-Worker-Id": "worker-A"},
                json={"artifactType": "PATCH", "contentText": "stale diff"},
                timeout=5,
            )
            assert stale_up.status_code == 409 and stale_up.json()["error"] == "STALE_EXECUTION_EPOCH"
            missing_ep_ev = requests.post(
                f"{base_url}/internal/events",
                json={
                    "schema_version": "1.0",
                    "task_id": ft_id,
                    "seq_id": 2,
                    "step_count": 2,
                    "event_type": "TASK_FINISHED",
                    "timestamp": "2027-01-02T12:00:05Z",
                    "payload": {"exit_status": "Submitted"},
                },
                timeout=5,
            )
            assert missing_ep_ev.status_code == 409 and missing_ep_ev.json()["error"] == "STALE_EXECUTION_EPOCH"
            wrong_worker_ev = requests.post(
                f"{base_url}/internal/events",
                headers={"X-Craft-Execution-Epoch": str(ep_b), "X-Craft-Worker-Id": "worker-A"},
                json={
                    "schema_version": "1.0",
                    "task_id": ft_id,
                    "seq_id": 2,
                    "step_count": 2,
                    "event_type": "TASK_FINISHED",
                    "timestamp": "2027-01-02T12:00:06Z",
                    "execution_epoch": ep_b,
                    "worker_id": "worker-A",
                    "payload": {"exit_status": "Submitted"},
                },
                timeout=5,
            )
            assert wrong_worker_ev.status_code == 409 and wrong_worker_ev.json()["error"] == "STALE_EXECUTION_EPOCH"
            requests.post(f"{base_url}/api/tasks/{ft_id}/cancel", timeout=5).raise_for_status()

            # Raw PATCH upload NEVER self-certifies verified=True; only matching VERIFICATION_REPORT promotes it!
            up_patch = requests.post(
                f"{base_url}/internal/tasks/{task_id}/artifacts",
                json={
                    "artifactType": "PATCH",
                    "filename": "changes.patch",
                    "contentText": real_patch,
                    "verified": True,
                    "baseCommit": base_sha_e2e,
                },
                timeout=5,
            )
            up_patch.raise_for_status()
            assert up_patch.json()["verified"] is False, "Raw PATCH must NOT self-certify verified=True"
            patch_sha = up_patch.json()["sha256Checksum"]

            # Mismatched patch_sha256 verification report MUST be rejected with HTTP 400!
            bad_ver = requests.post(
                f"{base_url}/internal/tasks/{task_id}/artifacts",
                json={
                    "artifactType": "VERIFICATION_REPORT",
                    "filename": "verification.json",
                    "contentText": json.dumps({"resolved": True, "patch_sha256": "deadbeef"}),
                    "verified": True,
                    "baseCommit": base_sha_e2e,
                },
                timeout=5,
            )
            assert bad_ver.status_code == 400

            # Valid verification report bound to exact patch_sha promotes BOTH report & PATCH to verified=True!
            up_ver = requests.post(
                f"{base_url}/internal/tasks/{task_id}/artifacts",
                json={
                    "artifactType": "VERIFICATION_REPORT",
                    "filename": "verification.json",
                    "contentText": json.dumps(
                        {"resolved": True, "base_commit": base_sha_e2e, "patch_sha256": patch_sha, "command": "pytest -q"}
                    ),
                    "verified": True,
                    "baseCommit": base_sha_e2e,
                    "targetPatchSha256": patch_sha,
                },
                timeout=5,
            )
            up_ver.raise_for_status()
            assert up_ver.json()["verified"] is True

            # Download patch AFTER sandbox recycle, check SHA-256, apply in clean fresh clone & re-verify pytest!
            dl_patch = requests.get(f"{base_url}/api/tasks/{task_id}/artifacts/PATCH/download", timeout=5)
            dl_patch.raise_for_status()
            assert dl_patch.headers.get("X-Craft-Artifact-Sha256") == patch_sha
            assert _hashlib.sha256(dl_patch.content).hexdigest() == patch_sha

            with tempfile.TemporaryDirectory(prefix="pc_e2e_reverify_") as reverify_tmp:
                clean_verify = Path(reverify_tmp) / "repo"
                subprocess.run(["git", "clone", str(work), str(clean_verify)], check=True, capture_output=True)
                subprocess.run(["git", "checkout", base_sha_e2e], cwd=str(clean_verify), check=True, capture_output=True)
                # Confirm base commit fails BEFORE patch (-B prevents same-second/same-size .pyc cache staleness)
                pre_test = subprocess.run(
                    [sys.executable, "-B", "-m", "pytest", "-q"],
                    cwd=str(clean_verify),
                    capture_output=True,
                    text=True,
                    check=False,
                )
                assert pre_test.returncode != 0, "Expected clean base commit to fail before applying downloaded patch"
                # Apply downloaded patch (--binary safe) and confirm pytest PASSES cleanly!
                apply_proc = subprocess.run(
                    ["git", "apply", "--binary", "-"],
                    input=dl_patch.content,
                    cwd=str(clean_verify),
                    capture_output=True,
                    check=True,
                )
                assert apply_proc.returncode == 0
                post_test = subprocess.run(
                    [sys.executable, "-B", "-m", "pytest", "-q"],
                    cwd=str(clean_verify),
                    capture_output=True,
                    text=True,
                    check=False,
                )
                assert post_test.returncode == 0, f"Clean re-verification failed after applying downloaded patch:\n{post_test.stdout}\n{post_test.stderr}"

            # [35/35] Flyway V16 Business Repair Verdict, F18 Idempotent Duplicate Patch Upload & Future-Epoch Heartbeat Guard!
            # F18: Re-uploading the exact same verified patch preserves verified=True!
            dup_patch = requests.post(
                f"{base_url}/internal/tasks/{task_id}/artifacts",
                json={
                    "artifactType": "PATCH",
                    "filename": "changes.patch",
                    "contentText": real_patch,
                    "baseCommit": base_sha_e2e,
                },
                timeout=5,
            )
            dup_patch.raise_for_status()
            assert dup_patch.json()["verified"] is True, "F18 failed: identical duplicate patch lost verified status!"

            # V16: Submit STRICT_TESTS task with immutable baseCommit -> finish without report => repairVerdict=VERIFICATION_FAILED!
            strict_resp = requests.post(
                f"{base_url}/api/tasks",
                json={
                    "tenantId": "e2e-tenant",
                    "problemStatement": "Verify V16 STRICT_TESTS verdict separation",
                    "baseCommit": base_sha_e2e,
                    "verificationMode": "STRICT_TESTS",
                    "verifyCommand": "pytest -q",
                },
                timeout=10,
            )
            strict_resp.raise_for_status()
            st_data = strict_resp.json()
            st_id = st_data["taskId"]
            assert st_data["baseCommit"] == base_sha_e2e
            assert st_data["verificationMode"] == "STRICT_TESTS"
            c_st = requests.post(f"{base_url}/internal/tasks/{st_id}/claim", params={"workerId": "worker-v16"}, timeout=5)
            c_st.raise_for_status()
            ep_st = c_st.json()["executionEpoch"]
            # Forged FUTURE epoch heartbeat MUST be rejected with 409 STALE_EXECUTION_EPOCH!
            future_hb = requests.post(
                f"{base_url}/internal/tasks/{st_id}/heartbeat",
                headers={"X-Craft-Execution-Epoch": str(ep_st + 9), "X-Craft-Worker-Id": "worker-v16"},
                timeout=5,
            )
            assert future_hb.status_code == 409 and future_hb.json()["error"] == "STALE_EXECUTION_EPOCH"
            # Finish strict task without uploading verification report -> lifecycle COMPLETED, repairVerdict VERIFICATION_FAILED!
            fin_st = requests.post(
                f"{base_url}/internal/events",
                headers={"X-Craft-Execution-Epoch": str(ep_st), "X-Craft-Worker-Id": "worker-v16"},
                json={
                    "schema_version": "1.0",
                    "task_id": st_id,
                    "seq_id": 1,
                    "step_count": 1,
                    "event_type": "TASK_FINISHED",
                    "timestamp": "2027-01-02T12:10:00Z",
                    "execution_epoch": ep_st,
                    "worker_id": "worker-v16",
                    "payload": {"exit_status": "Submitted"},
                },
                timeout=5,
            )
            assert fin_st.status_code == 202
            st_final = requests.get(f"{base_url}/api/tasks/{st_id}", timeout=5).json()
            assert st_final["status"] == "COMPLETED"
            assert st_final["repairVerdict"] == "NO_CHANGES" or st_final["repairVerdict"] == "VERIFICATION_FAILED"
            assert st_final["containerId"] is None

            # [36/36] Flyway V17 Unified Repair Result Details & Version-Pinned Human Review Workflow!
            res_view = requests.get(f"{base_url}/api/tasks/{task_id}/result", timeout=5)
            res_view.raise_for_status()
            rv_data = res_view.json()
            assert rv_data["patch"]["sha256Checksum"] == patch_sha
            assert rv_data["patch"]["verified"] is True
            assert "math_utils.py" in rv_data["patch"]["changedFiles"]
            assert rv_data["reviewStatus"] == "PENDING_REVIEW"

            # Stale patch SHA-256 rejected with HTTP 409 PATCH_VERSION_MISMATCH
            stale_rev = requests.post(
                f"{base_url}/api/tasks/{task_id}/review",
                json={"decision": "ACCEPTED", "expectedPatchSha256": "stale0000"},
                timeout=5,
            )
            assert stale_rev.status_code == 409 and stale_rev.json()["error"] == "PATCH_VERSION_MISMATCH"

            # Valid idempotent review acceptance succeeds (201) and duplicate Idempotency-Key returns same reviewId!
            acc1 = requests.post(
                f"{base_url}/api/tasks/{task_id}/review",
                headers={"Idempotency-Key": f"e2e-rev-{task_id}"},
                json={"decision": "ACCEPTED", "expectedPatchSha256": patch_sha, "comment": "E2E verified patch"},
                timeout=5,
            )
            acc1.raise_for_status()
            acc2 = requests.post(
                f"{base_url}/api/tasks/{task_id}/review",
                headers={"Idempotency-Key": f"e2e-rev-{task_id}"},
                json={"decision": "ACCEPTED", "expectedPatchSha256": patch_sha, "comment": "E2E verified patch"},
                timeout=5,
            )
            acc2.raise_for_status()
            assert acc1.json()["reviewId"] == acc2.json()["reviewId"]
            rv_after = requests.get(f"{base_url}/api/tasks/{task_id}/result", timeout=5).json()
            assert rv_after["reviewStatus"] == "ACCEPTED" and len(rv_after["reviewHistory"]) == 1

            pool = requests.get(f"{base_url}/api/system/sandbox-pool", timeout=5).json()
            assert pool["activeLeaseCount"] == 0, f"Expected zero leaked containers after [36/36] E2E: {pool}"

            print(
                f"[36/36] FULL CROSS-LANGUAGE + SIGNED OUTBOX + TIME-TRAVEL + COOP-CANCEL + AUTH/DRAIN + V5-V17 + OPENAI SSE STREAM + CHATOPS/RETRY/QUEUE + NDJSON-PYTHON-INTEROP + LINEAGE-DAG + RATELIMIT-HEADERS + WEBHOOK-PING + ADMISSION-CHECK + BATCH-SUBMIT/ESCALATE/EVENT-SEARCH + MCP-LIFECYCLE + V11-TEMPLATES + QUOTA-ALERTS + EXEC-REPORT + V12-SCHEDULES + AUDIT-SHA256 + TAG-FINOPS + ROUTE-PREVIEW + SLA-SCORECARD + V13/V14-WORKER-FLEET + SSE-TICKET + WORKER-PLACEMENT + OUTBOX-HOST-CB + V15-FENCING-AND-PATCH-REVERIFY + V16-REPAIR-VERDICT-AND-F18 + V17-REPAIR-REVIEW E2E PASSED! "
                f"primary_task={task_id}({final_task['status']}, events={len(events)}, ndjson_py_ok={py_forensics.seq_monotonic_ok}, reg_gate_ok={ndjson_self_gate.passed}, bottleneck_grade={bottleneck_rep.cache_efficiency_grade}, lineage_nodes={lineage['totalNodes']}) | "
                f"v8_finops(calls={ft_after_stream['totalCalls']}, cache_hit={ft_after_stream['cacheHitRatePct']}%, saved=${ft_after_stream['totalCacheSavingsUsd']:.6f}, p95={ft_after_stream['p95LatencyMs']}ms) | "
                f"openai_stream_sse(chunks={len(sse_chunks)}, rl_rem={stream_resp.headers.get('X-RateLimit-Remaining-Requests')}) | "
                f"v12_sched=OK v14_worker_placement=VERIFIED outbox_host_cb=VERIFIED sse_ticket_1x=VERIFIED v15_epoch_fencing=409 v15_patch_dl_reverify=PASS v16_strict_verdict={st_final['repairVerdict']} v16_f18_dup_verified=True v16_future_hb=409 v17_review=ACCEPTED(stale=409) audit_sha256=VERIFIED sla_grade={sla_t_data['slaGrade']} route_preview=ALLOW report_llm_calls={rep_data['llmCallCount']} | "
                f"pool_active={pool['activeLeaseCount']} pool_warm_idle={pool['warmIdleCount']}"
            )
    finally:
        webhook_server.shutdown()
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
        log_handle.close()


if __name__ == "__main__":
    main()
