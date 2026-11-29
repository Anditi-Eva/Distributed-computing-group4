"""Unified live Milestone 11/12 capstone workload for the Compose deployment.

The workload records one row per operation, sweeps client concurrency, and
collects gateway/worker observations. Network delay and omission are injected
at the worker HTTP layer; they are fault emulation, not link bandwidth shaping.
"""
import argparse
import concurrent.futures
import csv
import hashlib
import json
import os
import statistics
import subprocess
import threading
import time
import uuid

import requests

GATEWAY = os.getenv("CAPSTONE_GATEWAY", "http://127.0.0.1:5100").rstrip("/")
NODES = {"edge": os.getenv("CAPSTONE_EDGE", "http://127.0.0.1:5001").rstrip("/"),
         "core": os.getenv("CAPSTONE_CORE", "http://127.0.0.1:5002").rstrip("/")}
OUT = os.getenv("CAPSTONE_RESULTS_DIR", os.path.join(os.path.dirname(__file__), "..", "results", "capstone"))
rows, row_lock = [], threading.Lock()


def pct(values, q):
    values = sorted(values)
    return values[min(len(values) - 1, int((len(values) - 1) * q))] if values else None


def record(stage, user, operation, started, ok, status=None, size=0, detail=""):
    row = {"stage": stage, "user": user, "operation": operation,
           "timestamp_s": started, "latency_ms": (time.perf_counter() - started) * 1000,
           "ok": bool(ok), "status": status, "payload_bytes": size, "detail": detail}
    with row_lock:
        rows.append(row)
    return row


def call_rpc(session, method, params):
    envelope = {"jsonrpc": "2.0", "id": uuid.uuid4().hex,
                "method": method, "params": params}
    response = session.post(f"{GATEWAY}/rpc/call", json=envelope, timeout=15)
    if response.status_code != 200:
        raise RuntimeError(f"RPC HTTP {response.status_code}: {response.text[:200]}")
    body = response.json()
    if "error" in body:
        raise RuntimeError(body["error"].get("message", "RPC error"))
    return body.get("result")


def operation(stage, user, kind, run_id, index, payload_bytes):
    session = requests.Session()
    key = f"capstone/{run_id}/user-{user}/key-{index}"
    path = f"capstone/{run_id}/user-{user}/object-{index}.bin"
    payload = (f"run={run_id};user={user};item={index};".encode() *
               ((payload_bytes // max(1, len(f"run={run_id};user={user};item={index};"))) + 1))[:payload_bytes]
    output = []
    # Each user operation touches RPC, replicated state, and replicated storage.
    for method_name, fn, size in (
        ("rpc_ping", lambda: call_rpc(session, "rpc.invoke", {
            "name": "worker/edge", "method": "system.ping", "params": {"echo": index}}), 0),
        ("state_put", lambda: call_rpc(session, "state.put", {
            "key": key, "value": {"user": user, "item": index}, "expected_version": 0}), 0),
        ("file_put", lambda: session.put(f"{GATEWAY}/api/files/{path}", data=payload,
            headers={"Content-Type": "application/octet-stream"}, timeout=30), len(payload)),
    ):
        started = time.perf_counter()
        try:
            result = fn()
            status = getattr(result, "status_code", 200)
            good = (status in (200, 201))
            if method_name == "file_put":
                good = good and result.status_code == 201 and bool(result.json().get("hdfs_path"))
            detail = result.json().get("hdfs_path", "") if method_name == "file_put" and good else ""
            output.append(record(stage, user, method_name, started, good, status, size, detail))
            if not good:
                continue
        except Exception as exc:
            output.append(record(stage, user, method_name, started, False, None, size, str(exc)[:240]))
            continue
        if method_name == "file_put":
            started = time.perf_counter()
            try:
                downloaded = session.get(f"{GATEWAY}/api/files/{path}", timeout=30)
                good = downloaded.status_code == 200 and downloaded.content == payload
                output.append(record(stage, user, "file_get_verify", started, good,
                                     downloaded.status_code, len(downloaded.content),
                                     "sha256=" + hashlib.sha256(downloaded.content).hexdigest() if good else "checksum mismatch"))
            except Exception as exc:
                output.append(record(stage, user, "file_get_verify", started, False, None, 0, str(exc)[:240]))
    return output


def user_workload(stage, user, run_id, operations, payload_bytes):
    """One client performs its requests in order, matching a user session."""
    for index in range(operations):
        operation(stage, user, "mixed", run_id, index, payload_bytes)


def inject_fault(node, fault, duration, probability, delay_ms):
    body = {"type": fault, "duration": duration}
    if fault == "omission":
        body["probability"] = probability
    if fault == "delay":
        body["delay_ms"] = delay_ms
    response = requests.post(f"{NODES[node]}/chaos/inject", json=body, timeout=5)
    response.raise_for_status()
    return response.json()


def clear_faults():
    for base in NODES.values():
        try:
            requests.post(f"{base}/chaos/clear", json={}, timeout=4).raise_for_status()
        except requests.RequestException:
            pass


def observe_resources():
    snapshot = {"captured_at": time.time(), "logical_workers": {}, "docker_stats": [],
                "docker_stats_error": None}
    for name, base in NODES.items():
        try:
            response = requests.get(f"{base}/api/status", timeout=3)
            response.raise_for_status()
            snapshot["logical_workers"][name] = response.json()
        except requests.RequestException as exc:
            snapshot["logical_workers"][name] = {"error": str(exc)}
    try:
        ids = subprocess.run(["docker", "compose", "ps", "-q", "edge", "core", "transparency-gateway"],
                             capture_output=True, text=True, timeout=5, check=True).stdout.split()
        if ids:
            result = subprocess.run(["docker", "stats", "--no-stream", "--format", "{{json .}}", *ids],
                                    capture_output=True, text=True, timeout=8, check=True)
            snapshot["docker_stats"] = [json.loads(line) for line in result.stdout.splitlines() if line.strip()]
    except (OSError, subprocess.SubprocessError, json.JSONDecodeError) as exc:
        snapshot["docker_stats_error"] = str(exc)
    return snapshot


def process_lifecycle(run_id, path):
    """Exercise naming, process admission, config binding, lookup, and termination."""
    session = requests.Session()
    upload = session.put(f"{GATEWAY}/api/files/{path}", data=b"capstone telecom slice policy",
                         headers={"Content-Type": "application/octet-stream"}, timeout=20)
    upload.raise_for_status()
    logical_name = f"process/capstone-{run_id}"
    payload = {"pid": f"capstone-{run_id}", "name": logical_name,
               "logical_name": logical_name, "slice_type": "URLLC",
               "cpu_needed": 1, "memory_needed": 32, "remaining_burst": 1,
               "config_path": path}
    created = call_rpc(session, "process.create", payload)
    located = call_rpc(session, "process.locate", {"name": logical_name})
    terminated = call_rpc(session, "process.terminate", {"name": logical_name})
    return {"logical_name": logical_name, "created": created,
            "located": bool(located), "termination": terminated}


def main():
    ap = argparse.ArgumentParser(description="Unified live capstone RPC/state/storage workload")
    ap.add_argument("--users", default="1,5,10", help="comma-separated concurrent client counts")
    ap.add_argument("--operations-per-user", type=int, default=5)
    ap.add_argument("--file-bytes", type=int, default=4096)
    ap.add_argument("--fault", choices=("none", "delay", "omission"), default="none")
    ap.add_argument("--fault-node", choices=tuple(NODES), default="core")
    ap.add_argument("--delay-ms", type=float, default=100)
    ap.add_argument("--omission-probability", type=float, default=0.1)
    ap.add_argument("--failure-trial", action="store_true", help="temporarily inject service failure and measure recovery time")
    ap.add_argument("--out", default=OUT)
    args = ap.parse_args()
    concurrency_levels = [int(value) for value in args.users.split(",") if value.strip()]
    if not concurrency_levels or min(concurrency_levels) < 1 or args.operations_per_user < 1 or args.file_bytes < 1:
        ap.error("users, operations-per-user, and file-bytes must be positive")
    if not 0 <= args.omission_probability <= 1 or args.delay_ms < 0:
        ap.error("fault probability must be in [0,1] and delay-ms cannot be negative")
    os.makedirs(args.out, exist_ok=True)
    storage_status_response = requests.get(f"{GATEWAY}/api/storage/status", timeout=15)
    storage_status_response.raise_for_status()
    storage_status = storage_status_response.json()
    if not (storage_status.get("hdfs") or {}).get("available"):
        ap.error("HDFS must be available; start the HDFS NameNode and both DataNodes with Docker Compose")
    run_id = uuid.uuid4().hex[:10]
    manifest = {"run_id": run_id, "started_at": time.time(), "execution": "live Compose APIs",
                "topology": {"gateway": GATEWAY, "workers": NODES, "worker_count": len(NODES)},
                "hdfs": storage_status.get("hdfs"),
                "factors": {"concurrent_users": concurrency_levels,
                            "operations_per_user": args.operations_per_user,
                            "file_bytes": args.file_bytes, "fault": args.fault,
                            "fault_node": args.fault_node, "delay_ms": args.delay_ms,
                            "omission_probability": args.omission_probability},
                "network_model": "worker request delay/omission emulation; no link bandwidth shaping",
                "limitations": ["fixed edge/core topology", "one gateway and one Docker host",
                                "Docker CPU/RSS available only when Docker CLI is accessible",
                                "application payload goodput is not physical link utilization"]}
    metrics, resources = [], []
    try:
        for level in concurrency_levels:
            stage = f"users-{level}"
            stop_sampling = threading.Event()
            def sample_stage():
                while not stop_sampling.is_set():
                    resources.append({"stage": stage, **observe_resources()})
                    stop_sampling.wait(1.0)
            sampler = threading.Thread(target=sample_stage, daemon=True)
            sampler.start()
            if args.fault != "none":
                inject_fault(args.fault_node, args.fault, 3600, args.omission_probability, args.delay_ms)
            stage_started = time.time()
            with concurrent.futures.ThreadPoolExecutor(max_workers=level) as pool:
                tasks = [pool.submit(user_workload, stage, user, run_id,
                                     args.operations_per_user, args.file_bytes)
                         for user in range(level)]
                for task in concurrent.futures.as_completed(tasks):
                    task.result()
            clear_faults()
            stage_rows = [row for row in rows if row["stage"] == stage]
            successful = [row for row in stage_rows if row["ok"]]
            latencies = [row["latency_ms"] for row in successful]
            payload_total = sum(row["payload_bytes"] for row in successful)
            elapsed = max(0.000001, time.time() - stage_started)
            metrics.append({"stage": stage, "users": level, "operation_count": len(stage_rows),
                            "successes": len(successful), "failures": len(stage_rows) - len(successful),
                            "latency_mean_ms": statistics.mean(latencies) if latencies else None,
                            "latency_p50_ms": pct(latencies, .5), "latency_p95_ms": pct(latencies, .95),
                            "latency_stddev_ms": statistics.pstdev(latencies) if len(latencies) > 1 else 0,
                            "mean_absolute_consecutive_jitter_ms": statistics.mean(abs(b-a) for a,b in zip(latencies, latencies[1:])) if len(latencies)>1 else 0,
                            "completed_operations_per_s": len(successful) / elapsed,
                            "application_payload_bytes_per_s": payload_total / elapsed,
                            "elapsed_s": elapsed, "failure_rate": (len(stage_rows)-len(successful))/max(1,len(stage_rows))})
            stop_sampling.set()
            sampler.join(timeout=2)
        process_path = f"capstone/{run_id}/integration/process-policy.json"
        manifest["process_lifecycle"] = process_lifecycle(run_id, process_path)
        mttr_s = None
        if args.failure_trial:
            base = NODES[args.fault_node]
            requests.post(f"{base}/chaos/inject", json={"type": "service"}, timeout=4).raise_for_status()
            outage_started = time.perf_counter()
            while True:
                try:
                    if requests.get(f"{base}/api/health", timeout=1).status_code != 200:
                        break
                except requests.RequestException:
                    break
                if time.perf_counter() - outage_started > 5:
                    raise RuntimeError("injected service failure did not become visible")
            requests.post(f"{base}/chaos/clear", json={}, timeout=4).raise_for_status()
            while True:
                try:
                    if requests.get(f"{base}/api/health", timeout=1).status_code == 200:
                        break
                except requests.RequestException:
                    pass
                if time.perf_counter() - outage_started > 15:
                    raise RuntimeError("worker did not recover after clearing injected service fault")
                time.sleep(.05)
            mttr_s = time.perf_counter() - outage_started
        manifest["ended_at"] = time.time()
        manifest["service_fault_recovery_time_s"] = mttr_s
        manifest["resources"] = resources
        with open(os.path.join(args.out, "capstone_manifest.json"), "w", encoding="utf-8") as f:
            json.dump(manifest, f, indent=2)
        for name, data, fields in (
            ("capstone_operations.csv", rows, ["stage", "user", "operation", "timestamp_s", "latency_ms", "ok", "status", "payload_bytes", "detail"]),
            ("capstone_sweep.csv", metrics, list(metrics[0]) if metrics else []),
        ):
            with open(os.path.join(args.out, name), "w", newline="", encoding="utf-8") as f:
                writer = csv.DictWriter(f, fieldnames=fields)
                writer.writeheader()
                writer.writerows(data)
        print(json.dumps({"manifest": os.path.join(args.out, "capstone_manifest.json"),
                          "stages": metrics, "service_fault_recovery_time_s": mttr_s}, indent=2))
    finally:
        clear_faults()


if __name__ == "__main__":
    main()
