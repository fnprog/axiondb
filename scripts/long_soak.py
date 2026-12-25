#!/usr/bin/env python3
"""Long-duration multi-client soak harness for AxionDB (`axion serve` + `axion-loadtest`).

Runs repeated timed load phases with rotating workloads against a persistent
serve process (or fresh embedded loadtest runs with `--mode embedded`), samples
server RSS/FD/threads/disk/SST/WAL/admin-metrics, runs periodic online
backup + verify + restore-sample + `axion verify` checks, and performs periodic
graceful restart/reopen cycles with offline `axion verify` and row-count/sum
checks. Writes JSON (full timeline) and Markdown summaries, detects monotonic
memory/disk slopes, stalled progress, and latency degradation, and exits
non-zero when any invariant or configured fail threshold is violated.

Only Python stdlib. Default `--duration-secs` is 300 (bounded smoke); a 24h run
is invoked explicitly, e.g.:

  python3 scripts/long_soak.py --axion-bin target/release/axion \
    --loadtest-bin target/release/axion-loadtest \
    --duration-secs 86400 --phase-secs 60 --clients 8 --sample-secs 30 \
    --backup-every-secs 900 --restart-every-secs 3600 \
    --workloads mixed,read-only,aggregate,transaction-contention \
    --out-dir /tmp/opencode/long-soak-24h
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import math
import os
import platform
import re
import shutil
import socket
import statistics
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(SCRIPT_DIR))
from bench_compare import PgWireClient  # noqa: E402

DEFAULT_WORKLOADS = [
    "mixed",
    "read-only",
    "aggregate",
    "insert-only",
    "transaction-contention",
]
VERIFY_RE = re.compile(
    r"verify prefix=(\S+) ok=(\w+) manifest_ok=(\w+) active_ssts=(\d+) "
    r"checked_ssts=(\d+) wal_records=(\d+) snapshots=(\d+)"
)


def parse_csv_ints(raw: str) -> list[int]:
    out = [int(p) for p in raw.split(",") if p.strip()]
    if not out or any(v <= 0 for v in out):
        raise ValueError(f"expected positive integers: {raw}")
    return out


def parse_csv(raw: str) -> list[str]:
    out = [p.strip() for p in raw.split(",") if p.strip()]
    if not out:
        raise ValueError("empty list")
    return out


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def split_addr(addr: str) -> tuple[str, int]:
    host, _, port = addr.rpartition(":")
    return host, int(port)


def read_proc_metrics(pid: int | None) -> dict[str, Any]:
    out: dict[str, Any] = {"rss_kb": None, "peak_rss_kb": None, "threads": None, "fd_count": None}
    if pid is None:
        return out
    try:
        status = Path(f"/proc/{pid}/status").read_text()
        for line in status.splitlines():
            if line.startswith("VmRSS:"):
                out["rss_kb"] = int(line.split()[1])
            elif line.startswith("VmHWM:"):
                out["peak_rss_kb"] = int(line.split()[1])
            elif line.startswith("Threads:"):
                out["threads"] = int(line.split()[1])
        out["fd_count"] = len(os.listdir(f"/proc/{pid}/fd"))
    except OSError:
        pass
    return out


def dir_disk_stats(root: Path) -> dict[str, Any]:
    stats: dict[str, Any] = {
        "total_bytes": 0,
        "files": 0,
        "sst_count": 0,
        "sst_bytes": 0,
        "wal_count": 0,
        "wal_bytes": 0,
        "wal_generation": 0,
        "manifest_bytes": 0,
        "other_bytes": 0,
    }
    if not root.exists():
        return stats
    for dirpath, _dirnames, filenames in os.walk(root):
        for name in filenames:
            path = Path(dirpath) / name
            try:
                size = path.stat().st_size
            except OSError:
                continue
            stats["total_bytes"] += size
            stats["files"] += 1
            if ".sst." in name:
                stats["sst_count"] += 1
                stats["sst_bytes"] += size
            elif ".wal." in name:
                stats["wal_count"] += 1
                stats["wal_bytes"] += size
                tail = name.rsplit(".wal.", 1)[-1].split(".")[0]
                try:
                    stats["wal_generation"] = max(stats["wal_generation"], int(tail, 16))
                except ValueError:
                    pass
            elif ".manifest" in name:
                stats["manifest_bytes"] += size
            else:
                stats["other_bytes"] += size
    return stats


def admin_request(
    admin_addr: str,
    token: str,
    method: str,
    path: str,
    payload: dict[str, Any] | None = None,
    timeout: float = 120.0,
) -> tuple[int, str]:
    url = f"http://{admin_addr}{path}"
    data = json.dumps(payload).encode() if payload is not None else None
    headers = {"Authorization": f"Bearer {token}"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return int(resp.status), resp.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as exc:
        return int(exc.code), exc.read().decode("utf-8", "replace")


def fetch_metrics(admin_addr: str, token: str) -> dict[str, int]:
    try:
        status, body = admin_request(admin_addr, token, "GET", "/metrics", timeout=5.0)
        if status != 200:
            return {}
        data = json.loads(body)
        flat: dict[str, int] = {}
        for sample in data.get("metrics", []):
            name = sample.get("name", "")
            value = sample.get("value", 0)
            if isinstance(name, str) and isinstance(value, int):
                flat[name] = flat.get(name, 0) + value
        return flat
    except (OSError, ValueError, urllib.error.URLError):
        return {}


def sample_server(
    elapsed: float,
    phase: int,
    gen: int,
    pid: int | None,
    data_dir: Path,
    repo_dir: Path,
    admin_addr: str | None,
    token: str,
    embedded_report: dict[str, Any] | None = None,
) -> dict[str, Any]:
    point: dict[str, Any] = {
        "elapsed_s": round(elapsed, 3),
        "phase": phase,
        "server_generation": gen,
    }
    if embedded_report is not None:
        point.update(
            {
                "rss_kb": embedded_report.get("rss_kb"),
                "peak_rss_kb": embedded_report.get("peak_rss_kb"),
                "threads": None,
                "fd_count": None,
            }
        )
        return point
    point.update(read_proc_metrics(pid))
    data_stats = dir_disk_stats(data_dir)
    repo_stats = dir_disk_stats(repo_dir)
    point.update(
        {
            "disk_data_bytes": data_stats["total_bytes"],
            "disk_repo_bytes": repo_stats["total_bytes"],
            "data_files": data_stats["files"],
            "repo_files": repo_stats["files"],
            "sst_count": data_stats["sst_count"],
            "sst_bytes": data_stats["sst_bytes"],
            "wal_count": data_stats["wal_count"],
            "wal_bytes": data_stats["wal_bytes"],
            "wal_generation": data_stats["wal_generation"],
            "manifest_bytes": data_stats["manifest_bytes"],
            "data_other_bytes": data_stats["other_bytes"],
        }
    )
    if admin_addr is not None:
        metrics = fetch_metrics(admin_addr, token)
        if metrics:
            point["metrics"] = metrics
    return point


def stop_server(server: dict[str, Any] | None) -> dict[str, Any]:
    if not server:
        return {"stopped": True, "graceful": True, "exit_code": None, "stop_ms": 0.0}
    proc: subprocess.Popen[str] = server["proc"]
    started = time.monotonic()
    graceful = True
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            graceful = False
            proc.kill()
            proc.wait(timeout=10)
    log = server.get("log")
    if log is not None:
        try:
            log.close()
        except OSError:
            pass
    return {
        "stopped": True,
        "graceful": graceful and proc.returncode in (0, -15, 143, None),
        "exit_code": proc.returncode,
        "stop_ms": round((time.monotonic() - started) * 1000.0, 3),
    }


def start_server(
    axion_bin: Path,
    data_dir: Path,
    repo_dir: Path,
    log_path: Path,
    token: str,
    startup_timeout: float,
    maintenance_ms: int,
) -> dict[str, Any]:
    pg_port = free_port()
    admin_port = free_port()
    cmd = [
        str(axion_bin),
        "serve",
        "--data-dir",
        str(data_dir),
        "--addr",
        f"127.0.0.1:{pg_port}",
        "--admin-addr",
        f"127.0.0.1:{admin_port}",
        "--admin-token",
        token,
        "--online-backup-repo",
        str(repo_dir),
        "--maintenance-interval-ms",
        str(maintenance_ms),
        "--state-flush-interval-ms",
        "0",
        "--shutdown-grace-ms",
        "1000",
    ]
    log = open(log_path, "a", encoding="utf-8")
    started = time.monotonic()
    proc = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT, text=True)
    admin_addr = f"127.0.0.1:{admin_port}"
    deadline = started + startup_timeout
    ready = False
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            break
        try:
            with socket.create_connection(("127.0.0.1", pg_port), timeout=0.5):
                pass
            status, _ = admin_request(admin_addr, token, "GET", "/health", timeout=2.0)
            if status == 200:
                ready = True
                break
        except OSError:
            pass
        time.sleep(0.1)
    if not ready:
        stop_server({"proc": proc, "log": log})
        tail = ""
        try:
            tail = log_path.read_text(errors="replace")[-2000:]
        except OSError:
            pass
        raise RuntimeError(f"axion serve failed to become ready (log {log_path}): {tail}")
    return {
        "proc": proc,
        "log": log,
        "pg_addr": f"127.0.0.1:{pg_port}",
        "admin_addr": admin_addr,
        "startup_ms": round((time.monotonic() - started) * 1000.0, 3),
    }


def run_cmd(cmd: list[str], timeout: float) -> dict[str, Any]:
    started = time.monotonic()
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        return {
            "returncode": proc.returncode,
            "stdout": proc.stdout,
            "stderr": proc.stderr,
            "elapsed_ms": round((time.monotonic() - started) * 1000.0, 3),
            "timed_out": False,
        }
    except subprocess.TimeoutExpired as exc:
        return {
            "returncode": 124,
            "stdout": exc.stdout or "",
            "stderr": exc.stderr or "",
            "elapsed_ms": round((time.monotonic() - started) * 1000.0, 3),
            "timed_out": True,
        }


def parse_verify_output(stdout: str) -> dict[str, Any]:
    match = VERIFY_RE.search(stdout)
    if not match:
        return {}
    return {
        "prefix": match.group(1),
        "ok": match.group(2) == "true",
        "manifest_ok": match.group(3) == "true",
        "active_ssts": int(match.group(4)),
        "checked_ssts": int(match.group(5)),
        "wal_records": int(match.group(6)),
        "snapshots": int(match.group(7)),
    }


def run_verify(axion_bin: Path, data_dir: Path, prefix: str, timeout: float) -> dict[str, Any]:
    res = run_cmd(
        [str(axion_bin), "verify", "--data-dir", str(data_dir), "--prefix", prefix],
        timeout=timeout,
    )
    parsed = parse_verify_output(res["stdout"])
    return {
        "ok": res["returncode"] == 0,
        "returncode": res["returncode"],
        "elapsed_ms": res["elapsed_ms"],
        "timed_out": res["timed_out"],
        "verify": parsed,
        "output": (res["stdout"] + res["stderr"]).strip()[-1000:],
    }


def run_backup_cycle(
    args: argparse.Namespace,
    axion_bin: Path,
    admin_addr: str,
    token: str,
    repo_dir: Path,
    work_dir: Path,
    cycle_index: int,
) -> dict[str, Any]:
    event: dict[str, Any] = {
        "cycle": cycle_index,
        "ok": False,
        "errors": [],
    }
    started = time.monotonic()
    event["backup_requested"] = True
    try:
        status, body = admin_request(
            admin_addr,
            token,
            "POST",
            "/backups",
            {"incremental": True},
            timeout=args.cli_timeout_secs,
        )
    except OSError as exc:
        event["errors"].append(f"POST /backups failed: {exc}")
        return event
    event["backup_http_status"] = status
    event["backup_ms"] = round((time.monotonic() - started) * 1000.0, 3)
    try:
        summary = json.loads(body)
    except ValueError:
        summary = {}
    event["summary"] = summary
    if status != 201 or "backup_id" not in summary:
        event["errors"].append(f"POST /backups status={status} body={body[:300]}")
        return event
    backup_id = int(summary["backup_id"])
    event["backup_id"] = backup_id

    verify_cmd = run_cmd(
        [str(axion_bin), "backup", "verify", "--repo", str(repo_dir), "--backup-id", str(backup_id)],
        timeout=args.cli_timeout_secs,
    )
    event["backup_verify"] = {
        "ok": verify_cmd["returncode"] == 0,
        "elapsed_ms": verify_cmd["elapsed_ms"],
        "returncode": verify_cmd["returncode"],
        "output": (verify_cmd["stdout"] + verify_cmd["stderr"]).strip()[-600:],
    }
    if not event["backup_verify"]["ok"]:
        event["errors"].append(f"backup verify rc={verify_cmd['returncode']}")

    sample_dir = work_dir / f"restore-sample-{cycle_index}"
    if sample_dir.exists():
        shutil.rmtree(sample_dir, ignore_errors=True)
    restore_cmd = run_cmd(
        [
            str(axion_bin),
            "restore",
            "--repo",
            str(repo_dir),
            "--data-dir",
            str(sample_dir),
            "--backup-id",
            str(backup_id),
            "--prefix",
            args.prefix,
        ],
        timeout=args.cli_timeout_secs,
    )
    event["restore"] = {
        "ok": restore_cmd["returncode"] == 0,
        "elapsed_ms": restore_cmd["elapsed_ms"],
        "returncode": restore_cmd["returncode"],
        "output": (restore_cmd["stdout"] + restore_cmd["stderr"]).strip()[-600:],
    }
    if not event["restore"]["ok"]:
        event["errors"].append(f"restore rc={restore_cmd['returncode']}")
    elif sample_dir.exists():
        restored_verify = run_verify(axion_bin, sample_dir, args.prefix, args.cli_timeout_secs)
        event["restored_verify"] = restored_verify
        event["restored_disk"] = dir_disk_stats(sample_dir)
        if not restored_verify["ok"]:
            event["errors"].append("verify of restored sample failed")
    shutil.rmtree(sample_dir, ignore_errors=True)

    if args.backup_keep > 0:
        prune = run_cmd(
            [str(axion_bin), "backup", "prune", "--repo", str(repo_dir), "--keep", str(args.backup_keep)],
            timeout=args.cli_timeout_secs,
        )
        event["prune"] = {
            "ok": prune["returncode"] == 0,
            "elapsed_ms": prune["elapsed_ms"],
            "returncode": prune["returncode"],
            "output": (prune["stdout"] + prune["stderr"]).strip()[-400:],
        }
        if not event["prune"]["ok"]:
            event["errors"].append(f"backup prune rc={prune['returncode']}")

    event["total_ms"] = round((time.monotonic() - started) * 1000.0, 3)
    event["ok"] = not event["errors"]
    return event


def run_restart_cycle(
    args: argparse.Namespace,
    axion_bin: Path,
    server: dict[str, Any],
    data_dir: Path,
    repo_dir: Path,
    log_path: Path,
    token: str,
    cycle_index: int,
    verified_tables: list[dict[str, Any]],
) -> tuple[dict[str, Any], dict[str, Any]]:
    event: dict[str, Any] = {"cycle": cycle_index, "ok": False, "errors": []}
    started = time.monotonic()
    stop = stop_server(server)
    event["stop"] = stop
    if not stop["graceful"]:
        event["errors"].append(f"unclean server stop: {stop}")

    verify = run_verify(axion_bin, data_dir, args.prefix, args.cli_timeout_secs)
    event["offline_verify"] = verify
    if not verify["ok"]:
        event["errors"].append(f"offline axion verify failed rc={verify['returncode']}")

    new_server: dict[str, Any] | None = None
    try:
        new_server = start_server(
            axion_bin,
            data_dir,
            repo_dir,
            log_path,
            token,
            args.startup_timeout_secs,
            args.maintenance_interval_ms,
        )
    except Exception as exc:  # noqa: BLE001
        event["errors"].append(f"restart failed: {exc}")
        event["restart_ms"] = round((time.monotonic() - started) * 1000.0, 3)
        event["ok"] = False
        # caller terminates process; return the old (dead) server marker
        return event, server

    event["restart_ms"] = new_server["startup_ms"]
    event["restart_total_ms"] = round((time.monotonic() - started) * 1000.0, 3)
    event["pg_addr"] = new_server["pg_addr"]
    event["admin_addr"] = new_server["admin_addr"]

    if verified_tables:
        checks = []
        check_tables = verified_tables[-min(4, len(verified_tables)):]
        try:
            host, port = split_addr(new_server["pg_addr"])
            client = PgWireClient(host, port, timeout=30.0)
            try:
                for table in check_tables:
                    name = table["table"]
                    result = client.query(f"SELECT COUNT(*), SUM(id), SUM(val) FROM {name};")
                    row = result.rows[0] if result.rows else [None, None, None]
                    actual = (
                        int(row[0]) if row[0] is not None else 0,
                        int(row[1]) if row[1] is not None else 0,
                        int(row[2]) if row[2] is not None else 0,
                    )
                    expected = (
                        int(table["expected_rows"]),
                        int(table["expected_sum_id"]),
                        int(table["expected_sum_val"]),
                    )
                    ok = actual == expected
                    checks.append(
                        {
                            "table": name,
                            "ok": ok,
                            "expected_rows": expected[0],
                            "actual_rows": actual[0],
                            "expected_sum_id": expected[1],
                            "actual_sum_id": actual[1],
                            "expected_sum_val": expected[2],
                            "actual_sum_val": actual[2],
                        }
                    )
                    if not ok:
                        event["errors"].append(f"restart data mismatch on {name}: {actual} != {expected}")
            finally:
                client.close()
        except Exception as exc:  # noqa: BLE001
            event["errors"].append(f"restart data check failed: {exc}")
        event["data_checks"] = checks

    event["ok"] = not event["errors"]
    return event, new_server


def load_phase_summary(
    report: dict[str, Any], returncode: int, report_path: Path, log_path: Path
) -> dict[str, Any]:
    ops = []
    for op in report.get("ops", []):
        lat = op.get("latency_ns", {})
        ops.append(
            {
                "op": op.get("op"),
                "attempts": op.get("attempts"),
                "successes": op.get("successes"),
                "failures": op.get("failures"),
                "ops_per_sec": op.get("ops_per_sec"),
                "p50_ms": lat.get("p50", 0) / 1_000_000.0,
                "p95_ms": lat.get("p95", 0) / 1_000_000.0,
                "p99_ms": lat.get("p99", 0) / 1_000_000.0,
                "p99_9_ms": lat.get("p99_9", 0) / 1_000_000.0,
                "max_ms": lat.get("max", 0) / 1_000_000.0,
                "rows_returned": op.get("rows_returned"),
                "rows_affected": op.get("rows_affected"),
            }
        )
    inv = report.get("invariants", {})
    p95 = max((op["p95_ms"] for op in ops), default=0.0)
    p99 = max((op["p99_ms"] for op in ops), default=0.0)
    p99_9 = max((op["p99_9_ms"] for op in ops), default=0.0)
    p50 = max((op["p50_ms"] for op in ops), default=0.0)
    return {
        "workload": report.get("workload"),
        "clients": report.get("clients"),
        "table": report.get("table"),
        "returncode": returncode,
        "ok": bool(report.get("ok")) and returncode == 0,
        "invariants_ok": bool(inv.get("invariants_ok")),
        "invariants": inv,
        "ops_per_sec": report.get("ops_per_sec"),
        "run_ms": report.get("run_ms"),
        "setup_ms": report.get("setup_ms"),
        "verify_ms": report.get("verify_ms"),
        "total_ops": report.get("total_ops"),
        "successful_ops": report.get("successful_ops"),
        "failed_ops": report.get("failed_ops"),
        "transport_errors": report.get("transport_errors"),
        "errors_total": report.get("errors_total"),
        "errors_by_sqlstate": report.get("errors_by_sqlstate", {}),
        "retried_conflicts_by_sqlstate": report.get("retried_conflicts_by_sqlstate", {}),
        "failed_ops_by_sqlstate": report.get("failed_ops_by_sqlstate", {}),
        "rows_affected": report.get("rows_affected", 0),
        "rows_returned": report.get("rows_returned", 0),
        "rss_kb": report.get("rss_kb"),
        "peak_rss_kb": report.get("peak_rss_kb"),
        "p50_ms": p50,
        "p95_ms": p95,
        "p99_ms": p99,
        "p99_9_ms": p99_9,
        "ops": ops,
        "report_path": str(report_path),
        "log_path": str(log_path),
    }


def ols_slope(xs: list[float], ys: list[float]) -> float | None:
    if len(xs) < 3:
        return None
    n = len(xs)
    mean_x = sum(xs) / n
    mean_y = sum(ys) / n
    denom = sum((x - mean_x) ** 2 for x in xs)
    if denom <= 0:
        return None
    return sum((x - mean_x) * (y - mean_y) for x, y in zip(xs, ys)) / denom


def median_or_none(values: list[float]) -> float | None:
    vals = [v for v in values if v is not None and not math.isnan(v)]
    if not vals:
        return None
    return statistics.median(vals)


def analyze_run(
    phases: list[dict[str, Any]],
    backups: list[dict[str, Any]],
    restarts: list[dict[str, Any]],
    timeline: list[dict[str, Any]],
    config: dict[str, Any],
    thresholds: dict[str, Any],
) -> dict[str, Any]:
    failures: list[str] = []
    warnings: list[str] = []

    # Per-generation RSS/FD/thread slopes so restart resets don't hide leaks.
    gen_slopes_mb_h: list[float] = []
    gen_fd_growth: list[int] = []
    gen_thread_growth: list[int] = []
    gen_baseline_rss: list[tuple[int, int]] = []
    for gen in sorted({p.get("server_generation") for p in timeline if p.get("server_generation") is not None}):
        points = [p for p in timeline if p.get("server_generation") == gen]
        rss_points = [p for p in points if p.get("rss_kb") is not None]
        if rss_points:
            gen_baseline_rss.append((gen, int(rss_points[0]["rss_kb"])))
            slope_kb_s = ols_slope(
                [float(p["elapsed_s"]) for p in rss_points],
                [float(p["rss_kb"]) for p in rss_points],
            )
            if slope_kb_s is not None:
                gen_slopes_mb_h.append(slope_kb_s * 3600.0 / 1024.0)
        fds = [int(p["fd_count"]) for p in points if p.get("fd_count") is not None]
        if len(fds) >= 2:
            gen_fd_growth.append(fds[-1] - fds[0])
        threads = [int(p["threads"]) for p in points if p.get("threads") is not None]
        if len(threads) >= 2:
            gen_thread_growth.append(threads[-1] - threads[0])

    rss_slope = max(gen_slopes_mb_h) if gen_slopes_mb_h else None
    fd_growth = max(gen_fd_growth) if gen_fd_growth else 0
    thread_growth = max(gen_thread_growth) if gen_thread_growth else 0

    # Disk slopes are across the whole run (restarts don't reset disk).
    disk_points = [
        p for p in timeline
        if p.get("disk_data_bytes") is not None
    ]
    disk_slope_mb_h = None
    repo_slope_mb_h = None
    if len(disk_points) >= 3:
        xs = [float(p["elapsed_s"]) for p in disk_points]
        slope = ols_slope(xs, [float(p["disk_data_bytes"]) for p in disk_points])
        if slope is not None:
            disk_slope_mb_h = slope * 3600.0 / (1024.0 * 1024.0)
        slope = ols_slope(xs, [float(p.get("disk_repo_bytes", 0)) for p in disk_points])
        if slope is not None:
            repo_slope_mb_h = slope * 3600.0 / (1024.0 * 1024.0)

    total_rows_affected = sum(int(p.get("rows_affected") or 0) for p in phases)
    total_retried_conflicts = sum(
        sum(int(v) for v in (p.get("retried_conflicts_by_sqlstate") or {}).values())
        for p in phases
    )
    disk_growth_bytes = 0
    if disk_points:
        disk_growth_bytes = int(disk_points[-1]["disk_data_bytes"]) - int(disk_points[0]["disk_data_bytes"])
    disk_bytes_per_row = (
        disk_growth_bytes / total_rows_affected if total_rows_affected > 0 else None
    )

    max_rss = thresholds["max_rss_slope_mb_per_hour"]
    if max_rss > 0 and rss_slope is not None and rss_slope > max_rss:
        failures.append(
            f"RSS slope {rss_slope:.2f} MB/h exceeds threshold {max_rss:.2f} MB/h"
        )
    if thresholds["max_fd_growth"] > 0 and fd_growth > thresholds["max_fd_growth"]:
        failures.append(f"FD growth {fd_growth} exceeds threshold {thresholds['max_fd_growth']}")
    if thresholds["max_thread_growth"] > 0 and thread_growth > thresholds["max_thread_growth"]:
        failures.append(
            f"thread growth {thread_growth} exceeds threshold {thresholds['max_thread_growth']}"
        )
    max_disk = thresholds["max_disk_mb_per_hour"]
    if max_disk > 0 and disk_slope_mb_h is not None and disk_slope_mb_h > max_disk:
        failures.append(
            f"data-dir disk slope {disk_slope_mb_h:.2f} MB/h exceeds threshold {max_disk:.2f} MB/h"
        )
    max_bpr = thresholds["max_disk_bytes_per_row"]
    if (
        max_bpr > 0
        and disk_bytes_per_row is not None
        and disk_bytes_per_row > max_bpr
    ):
        failures.append(
            f"disk bytes per affected row {disk_bytes_per_row:.1f} exceeds threshold {max_bpr}"
        )

    # Phase correctness / progress / errors.
    total_ops = 0
    successful_ops = 0
    failed_ops = 0
    total_errors = 0
    rows_affected = 0
    for phase in phases:
        total_ops += int(phase.get("total_ops") or 0)
        successful_ops += int(phase.get("successful_ops") or 0)
        failed_ops += int(phase.get("failed_ops") or 0)
        total_errors += int(phase.get("errors_total") or 0)
        rows_affected += int(phase.get("rows_affected") or 0)
        idx = phase.get("phase")
        if not phase.get("ok") or not phase.get("invariants_ok"):
            failures.append(f"phase {idx} workload={phase.get('workload')} failed or invariants failed")
        if int(phase.get("failed_ops") or 0) != 0:
            failures.append(f"phase {idx} had {phase.get('failed_ops')} failed ops")
        if int(phase.get("transport_errors") or 0) != 0:
            failures.append(f"phase {idx} had {phase.get('transport_errors')} transport errors")
        if int(phase.get("successful_ops") or 0) == 0:
            failures.append(f"phase {idx} made no successful progress")
        if float(phase.get("ops_per_sec") or 0.0) < thresholds["min_ops_per_sec"]:
            failures.append(
                f"phase {idx} ops/s {phase.get('ops_per_sec')} below {thresholds['min_ops_per_sec']}"
            )

    # Per-workload latency degradation and throughput collapse (first vs last window medians).
    workload_summary: dict[str, Any] = {}
    for workload in sorted({p.get("workload") for p in phases if p.get("workload")}):
        wphases = [p for p in phases if p.get("workload") == workload]
        ops_rates = [float(p.get("ops_per_sec") or 0.0) for p in wphases]
        p99s = [float(p.get("p99_ms") or 0.0) for p in wphases]
        p95s = [float(p.get("p95_ms") or 0.0) for p in wphases]
        window = max(1, len(wphases) // 5)
        first_p99 = median_or_none(p99s[:window])
        last_p99 = median_or_none(p99s[-window:])
        first_ops = median_or_none(ops_rates[:window])
        last_ops = median_or_none(ops_rates[-window:])
        p99_ratio = (
            last_p99 / first_p99
            if first_p99 is not None and last_p99 is not None and first_p99 > 0
            else None
        )
        ops_ratio = (
            last_ops / first_ops
            if first_ops is not None and last_ops is not None and first_ops > 0
            else None
        )
        if (
            p99_ratio is not None
            and thresholds["max_p99_degradation_ratio"] > 0
            and p99_ratio > thresholds["max_p99_degradation_ratio"]
        ):
            failures.append(
                f"workload {workload} p99 degraded {p99_ratio:.2f}x "
                f"({first_p99:.3f}ms -> {last_p99:.3f}ms)"
            )
        if (
            ops_ratio is not None
            and thresholds["min_throughput_ratio"] > 0
            and ops_ratio < thresholds["min_throughput_ratio"]
        ):
            failures.append(
                f"workload {workload} throughput dropped to {ops_ratio:.3f}x of baseline "
                f"({first_ops:.1f} -> {last_ops:.1f} ops/s)"
            )
        workload_summary[workload] = {
            "phases": len(wphases),
            "ops_per_sec_first": first_ops,
            "ops_per_sec_last": last_ops,
            "throughput_ratio": ops_ratio,
            "p95_ms_first": median_or_none(p95s[:window]),
            "p95_ms_last": median_or_none(p95s[-window:]),
            "p99_ms_first": first_p99,
            "p99_ms_last": last_p99,
            "p99_ratio": p99_ratio,
            "p50_ms_median": median_or_none([float(p.get("p50_ms") or 0.0) for p in wphases]),
            "p99_ms_median": median_or_none(p99s),
            "ops_per_sec_median": median_or_none(ops_rates),
        }

    backup_failures = [b for b in backups if not b.get("ok")]
    if backup_failures:
        failures.append(f"{len(backup_failures)} backup/verify/restore cycle(s) failed")
    restart_failures = [r for r in restarts if not r.get("ok")]
    if restart_failures:
        failures.append(f"{len(restart_failures)} restart/verify cycle(s) failed")

    summary = {
        "phases": len(phases),
        "total_ops": total_ops,
        "successful_ops": successful_ops,
        "failed_ops": failed_ops,
        "total_loadtest_sqlstate_errors_including_retries": total_errors,
        "total_retried_conflicts": total_retried_conflicts,
        "rows_affected": rows_affected,
        "rss_slope_mb_per_hour": rss_slope,
        "rss_per_generation_slopes_mb_per_hour": gen_slopes_mb_h,
        "rss_generation_baselines_kb": gen_baseline_rss,
        "fd_growth": fd_growth,
        "thread_growth": thread_growth,
        "disk_data_slope_mb_per_hour": disk_slope_mb_h,
        "disk_repo_slope_mb_per_hour": repo_slope_mb_h,
        "disk_data_growth_bytes": disk_growth_bytes,
        "disk_bytes_per_affected_row": disk_bytes_per_row,
        "backups_run": len(backups),
        "backups_ok": len(backups) - len(backup_failures),
        "restarts_run": len(restarts),
        "restarts_ok": len(restarts) - len(restart_failures),
        "offline_verify_cycles": len(restarts),
        "restored_verify_cycles": sum(1 for b in backups if b.get("restored_verify")),
        "workloads": workload_summary,
    }
    ok = not failures
    return {
        "ok": ok,
        "failures": failures,
        "warnings": warnings,
        "summary": summary,
        "workload_summary": workload_summary,
        "thresholds": thresholds,
    }


def fmt(value: Any, decimals: int = 1) -> str:
    if value is None:
        return "-"
    if isinstance(value, bool):
        return "yes" if value else "no"
    if isinstance(value, float):
        return f"{value:,.{decimals}f}"
    if isinstance(value, int):
        return f"{value:,}"
    return str(value)


def render_markdown(result: dict[str, Any]) -> str:
    meta = result["meta"]
    config = result["config"]
    analysis = result["analysis"]
    summary = analysis["summary"]
    thresholds = analysis["thresholds"]
    lines: list[str] = []
    lines.append("# AxionDB long-duration soak")
    lines.append("")
    lines.append(
        f"Host: {meta['platform']} | CPUs: {meta['cpu_count']} | Load: {meta['loadavg']} | "
        f"UTC: {meta['timestamp']}"
    )
    lines.append("")
    lines.append(
        f"Mode: `{config['mode']}` | target duration: {config['duration_secs']}s | "
        f"actual elapsed: {meta['actual_duration_secs']:.1f}s | phases: {summary['phases']} | "
        f"clients: {config['clients']} | phase_secs: {config['phase_secs']} | seed: {config['seed']}"
    )
    lines.append("")
    lines.append(f"**Overall: {'OK' if result['ok'] else 'FAIL'}**")
    if analysis["failures"]:
        lines.append("")
        lines.append("## Failures")
        lines.append("")
        for failure in analysis["failures"]:
            lines.append(f"- {failure}")
    lines.append("")
    lines.append("## Summary")
    lines.append("")
    lines.append("| Metric | Value |")
    lines.append("| --- | ---: |")
    rows = [
        ("Total ops", fmt(summary["total_ops"])),
        ("Successful ops", fmt(summary["successful_ops"])),
        ("Failed ops", fmt(summary["failed_ops"])),
        ("Retried 40001 conflicts (expected for contention)", fmt(summary["total_retried_conflicts"])),
        ("Rows affected (inserts/updates)", fmt(summary["rows_affected"])),
        ("RSS slope (worst generation, MB/h)", fmt(summary["rss_slope_mb_per_hour"], 2)),
        ("FD growth (max generation)", fmt(summary["fd_growth"])),
        ("Thread growth (max generation)", fmt(summary["thread_growth"])),
        ("Data-dir disk slope (MB/h)", fmt(summary["disk_data_slope_mb_per_hour"], 2)),
        ("Backup-repo disk slope (MB/h)", fmt(summary["disk_repo_slope_mb_per_hour"], 2)),
        ("Disk bytes / affected row", fmt(summary["disk_bytes_per_affected_row"], 1)),
        ("Online backup+verify+restore cycles", f"{summary['backups_ok']}/{summary['backups_run']} ok"),
        ("Restart+offline-verify cycles", f"{summary['restarts_ok']}/{summary['restarts_run']} ok"),
    ]
    for key, value in rows:
        lines.append(f"| {key} | {value} |")
    lines.append("")
    lines.append("Thresholds: ")
    lines.append(
        f"RSS slope <= {thresholds['max_rss_slope_mb_per_hour']} MB/h, "
        f"FD growth <= {thresholds['max_fd_growth']}, threads growth <= {thresholds['max_thread_growth']}, "
        f"disk slope <= {('disabled' if thresholds['max_disk_mb_per_hour'] <= 0 else str(thresholds['max_disk_mb_per_hour']) + ' MB/h')}, "
        f"disk bytes/row <= {thresholds['max_disk_bytes_per_row']}, "
        f"min ops/s >= {thresholds['min_ops_per_sec']}, "
        f"p99 degradation <= {thresholds['max_p99_degradation_ratio']}x, "
        f"throughput ratio >= {thresholds['min_throughput_ratio']}x."
    )
    lines.append("")
    lines.append("## Per-workload progress")
    lines.append("")
    lines.append(
        "| Workload | Phases | Ops/s first | Ops/s last | Throughput ratio | p95 first/last ms | "
        "p99 first/last ms | p99 ratio | p99 median ms |"
    )
    lines.append("| --- | ---: | ---: | ---: | ---: | --- | --- | ---: | ---: |")
    for workload, ws in summary["workloads"].items():
        lines.append(
            f"| {workload} | {ws['phases']} | {fmt(ws['ops_per_sec_first'])} | "
            f"{fmt(ws['ops_per_sec_last'])} | {fmt(ws['throughput_ratio'], 2)} | "
            f"{fmt(ws['p95_ms_first'], 3)} / {fmt(ws['p95_ms_last'], 3)} | "
            f"{fmt(ws['p99_ms_first'], 3)} / {fmt(ws['p99_ms_last'], 3)} | "
            f"{fmt(ws['p99_ratio'], 2)} | {fmt(ws['p99_ms_median'], 3)} |"
        )
    lines.append("")
    lines.append("## Phase timeline")
    lines.append("")
    lines.append(
        "| Phase | t (s) | Workload | Table | Ops/s | Ops | Failed | Retried conflicts | "
        "p50 ms | p95 ms | p99 ms | p99.9 ms | Rows affected | Inv |"
    )
    lines.append(
        "| ---: | ---: | --- | --- | ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | --- |"
    )
    for phase in result["phases"]:
        retried = phase.get("retried_conflicts_by_sqlstate") or {}
        lines.append(
            f"| {phase['phase']} | {fmt(phase.get('started_elapsed_s'), 1)} | {phase.get('workload')} | "
            f"{phase.get('table')} | {fmt(phase.get('ops_per_sec'))} | {fmt(phase.get('total_ops'))} | "
            f"{fmt(phase.get('failed_ops'))} | {retried or '{}'} | {fmt(phase.get('p50_ms'), 3)} | "
            f"{fmt(phase.get('p95_ms'), 3)} | {fmt(phase.get('p99_ms'), 3)} | "
            f"{fmt(phase.get('p99_9_ms'), 3)} | {fmt(phase.get('rows_affected'))} | "
            f"{'ok' if phase.get('ok') and phase.get('invariants_ok') else 'FAIL'} |"
        )
    lines.append("")
    lines.append("## Maintenance events")
    lines.append("")
    lines.append("### Online backup + verify + restore")
    lines.append("")
    if result["backups"]:
        lines.append(
            "| Cycle | Backup id | Kind | Files | Blobs written | Reused | Backup ms | "
            "Backup verify | Restore | Restored verify | Prune | OK |"
        )
        lines.append("| ---: | ---: | --- | ---: | ---: | ---: | ---: | --- | --- | --- | --- | --- |")
        for b in result["backups"]:
            s = b.get("summary", {})
            lines.append(
                f"| {b['cycle']} | {b.get('backup_id', '-')} | {s.get('kind', '-')} | "
                f"{fmt(s.get('files'))} | {fmt(s.get('blobs_written'))} | {fmt(s.get('blobs_reused'))} | "
                f"{fmt(b.get('backup_ms'), 1)} | {fmt(b.get('backup_verify', {}).get('ok'))} | "
                f"{fmt(b.get('restore', {}).get('ok'))} | "
                f"{fmt(b.get('restored_verify', {}).get('ok'))} | "
                f"{fmt(b.get('prune', {}).get('ok')) if b.get('prune') else '-'} | "
                f"{'ok' if b.get('ok') else 'FAIL'} |"
            )
    else:
        lines.append("No backup cycles were scheduled/run.")
    lines.append("")
    lines.append("### Offline verify + restart/reopen")
    lines.append("")
    if result["restarts"]:
        lines.append(
            "| Cycle | Stop ms | Verify ms | Active SSTs | WAL records | Restart ms | Data check | OK |"
        )
        lines.append("| ---: | ---: | ---: | ---: | ---: | ---: | --- | --- |")
        for r in result["restarts"]:
            v = r.get("offline_verify", {})
            parsed = v.get("verify", {})
            checks = r.get("data_checks", [])
            check_ok = all(c.get("ok") for c in checks) if checks else None
            lines.append(
                f"| {r['cycle']} | {fmt(r.get('stop', {}).get('stop_ms'), 1)} | "
                f"{fmt(v.get('elapsed_ms'), 1)} | {fmt(parsed.get('active_ssts'))} | "
                f"{fmt(parsed.get('wal_records'))} | {fmt(r.get('restart_ms'), 1)} | "
                f"{fmt(check_ok) if check_ok is not None else 'no tables yet'} | "
                f"{'ok' if r.get('ok') else 'FAIL'} |"
            )
    else:
        lines.append("No verify/restart cycles were scheduled/run.")
    lines.append("")
    lines.append("## Server checkpoint/compaction and resource samples")
    lines.append("")
    timeline = result["timeline"]
    step = max(1, len(timeline) // 60)
    selected = timeline[::step]
    if selected and selected[-1] is not timeline[-1]:
        selected.append(timeline[-1])
    lines.append(
        "| t (s) | Phase | Gen | RSS MB | FD | Threads | Data MB | SSTs (bytes) | WAL MB | "
        "WAL gen | Repo MB |"
    )
    lines.append("| ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: |")
    for p in selected:
        rss_mb = p["rss_kb"] / 1024.0 if p.get("rss_kb") is not None else None
        data_mb = p.get("disk_data_bytes", 0) / (1024.0 * 1024.0) if p.get("disk_data_bytes") is not None else None
        repo_mb = p.get("disk_repo_bytes", 0) / (1024.0 * 1024.0) if p.get("disk_repo_bytes") is not None else None
        sst = (
            f"{p.get('sst_count')} ({p.get('sst_bytes', 0) / (1024.0 * 1024.0):.1f} MB)"
            if p.get("sst_count") is not None
            else "-"
        )
        wal_mb = p.get("wal_bytes", 0) / (1024.0 * 1024.0) if p.get("wal_bytes") is not None else None
        lines.append(
            f"| {fmt(p.get('elapsed_s'), 1)} | {p.get('phase')} | {p.get('server_generation')} | "
            f"{fmt(rss_mb, 1)} | {fmt(p.get('fd_count'))} | {fmt(p.get('threads'))} | "
            f"{fmt(data_mb, 1)} | {sst} | {fmt(wal_mb, 1)} | {fmt(p.get('wal_generation'))} | "
            f"{fmt(repo_mb, 1)} |"
        )
    lines.append("")
    lines.append(
        f"Full timeline has {len(timeline)} samples in the JSON report. "
        "Markdown server samples are downsampled; JSON retains every sample."
    )
    lines.append("")
    lines.append("## Limits")
    lines.append("")
    lines.append(
        "- Latency percentiles are per-phase worst-op log-linear histogram bucket bounds from "
        "`axion-loadtest`; wall-clock timings are host-load dependent."
    )
    lines.append(
        "- Online backup+verify+restore and verify/restart cycles run at phase boundaries while "
        "`axion serve` is running (idle between phases, not during active client load)."
    )
    lines.append(
        "- Checkpoint/compaction stats are file-level SST/WAL/manifest counts/bytes plus offline "
        "`axion verify` `active_ssts`/`checked_ssts`/`wal_records`; the PGWire metrics endpoint "
        "does not expose engine compaction counters."
    )
    lines.append(
        "- A bounded smoke run is not proof of 24h stability; use the explicit 24h invocation and "
        "size disk/cleanup for table growth."
    )
    lines.append("")
    return "\n".join(lines)


def self_check() -> int:
    # Analysis checks: clean run passes; leaking/stalled/degraded run fails.
    base_phase = {
        "phase": 0,
        "workload": "mixed",
        "table": "t0",
        "ok": True,
        "invariants_ok": True,
        "failed_ops": 0,
        "transport_errors": 0,
        "successful_ops": 1000,
        "total_ops": 1000,
        "ops_per_sec": 1000.0,
        "p50_ms": 0.1,
        "p95_ms": 0.2,
        "p99_ms": 0.3,
        "rows_affected": 100,
    }
    config = {"duration_secs": 300}
    thresholds = {
        "max_rss_slope_mb_per_hour": 100.0,
        "max_fd_growth": 10,
        "max_thread_growth": 10,
        "max_disk_mb_per_hour": 1000.0,
        "max_disk_bytes_per_row": 10000.0,
        "min_ops_per_sec": 1.0,
        "max_p99_degradation_ratio": 5.0,
        "min_throughput_ratio": 0.1,
    }
    clean_timeline = [
        {
            "elapsed_s": float(i * 10),
            "phase": 0,
            "server_generation": 1,
            "rss_kb": 10000 + i,
            "fd_count": 20,
            "threads": 8,
            "disk_data_bytes": 1000 + i * 10,
            "disk_repo_bytes": 1000,
        }
        for i in range(10)
    ]
    clean_phases = [dict(base_phase, phase=i, ops_per_sec=1000.0 - i) for i in range(5)]
    clean = analyze_run(
        clean_phases,
        [{"ok": True, "cycle": 1}],
        [{"ok": True, "cycle": 1}],
        clean_timeline,
        config,
        thresholds,
    )
    assert clean["ok"], f"expected clean run ok: {clean['failures']}"

    leak_timeline = [dict(p) for p in clean_timeline]
    for i, p in enumerate(leak_timeline):
        p["rss_kb"] = 10000 + i * 2000  # ~703 MB/h
    bad = analyze_run(
        clean_phases,
        [{"ok": True, "cycle": 1}],
        [{"ok": False, "cycle": 1}],
        leak_timeline,
        config,
        thresholds,
    )
    assert not bad["ok"]
    assert any("RSS slope" in f for f in bad["failures"]), bad["failures"]
    assert any("restart/verify" in f for f in bad["failures"]), bad["failures"]

    stalled = [dict(base_phase, phase=0, successful_ops=0, ops_per_sec=0.0)]
    stalled_res = analyze_run(stalled, [], [], clean_timeline, config, thresholds)
    assert not stalled_res["ok"]
    assert any("no successful progress" in f for f in stalled_res["failures"])

    degraded = [
        dict(base_phase, phase=i, p99_ms=0.3 if i == 0 else 10.0)
        for i in range(5)
    ]
    degraded_res = analyze_run(degraded, [], [], clean_timeline, config, thresholds)
    assert not degraded_res["ok"]
    assert any("p99 degraded" in f for f in degraded_res["failures"]), degraded_res["failures"]

    assert ols_slope([0.0, 1.0, 2.0], [1.0, 3.0, 5.0]) == 2.0
    assert parse_verify_output(
        "verify prefix=axion ok=true manifest_ok=true active_ssts=2 checked_ssts=2 wal_records=7 snapshots=0"
    )["wal_records"] == 7
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--axion-bin", default="target/release/axion")
    parser.add_argument("--loadtest-bin", default="target/release/axion-loadtest")
    parser.add_argument("--out-dir", default="/tmp/opencode/long-soak")
    parser.add_argument("--json-out", default=None)
    parser.add_argument("--markdown-out", default=None)
    parser.add_argument("--work-dir", default=None)
    parser.add_argument("--keep-work-dir", action="store_true")
    parser.add_argument("--mode", choices=["serve", "embedded"], default="serve")
    parser.add_argument("--duration-secs", type=int, default=300)
    parser.add_argument("--phase-secs", type=int, default=15)
    parser.add_argument("--workloads", default=",".join(DEFAULT_WORKLOADS))
    parser.add_argument("--clients", type=int, default=4)
    parser.add_argument("--read-pct", type=int, default=70)
    parser.add_argument("--rows-prewarm", type=int, default=1000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--sample-secs", type=float, default=5.0)
    parser.add_argument("--backup-every-secs", type=int, default=60)
    parser.add_argument("--restart-every-secs", type=int, default=90)
    parser.add_argument("--backup-keep", type=int, default=0)
    parser.add_argument("--table-retention", type=int, default=0)
    parser.add_argument("--prefix", default="axion")
    parser.add_argument("--maintenance-interval-ms", type=int, default=1000)
    parser.add_argument("--startup-timeout-secs", type=float, default=30.0)
    parser.add_argument("--phase-timeout-grace-secs", type=float, default=60.0)
    parser.add_argument("--cli-timeout-secs", type=float, default=180.0)
    parser.add_argument("--max-rss-slope-mb-per-hour", type=float, default=256.0)
    parser.add_argument("--max-fd-growth", type=int, default=32)
    parser.add_argument("--max-thread-growth", type=int, default=32)
    parser.add_argument(
        "--max-disk-mb-per-hour",
        type=float,
        default=0.0,
        help="fail if data-dir disk slope exceeds this (0 disables; bytes/row always checked)",
    )
    parser.add_argument("--max-disk-bytes-per-row", type=float, default=8192.0)
    parser.add_argument("--min-ops-per-sec", type=float, default=1.0)
    parser.add_argument("--max-p99-degradation-ratio", type=float, default=5.0)
    parser.add_argument("--min-throughput-ratio", type=float, default=0.1)
    parser.add_argument("--self-check", action="store_true")
    args = parser.parse_args()

    if args.self_check:
        self_check()
        print("long_soak self-check: OK")
        return 0

    if args.duration_secs <= 0:
        parser.error("--duration-secs must be positive")
    if args.phase_secs <= 0:
        parser.error("--phase-secs must be positive")
    if args.clients <= 0:
        parser.error("--clients must be positive")
    if args.sample_secs <= 0:
        parser.error("--sample-secs must be positive")
    if args.backup_every_secs < 0 or args.restart_every_secs < 0:
        parser.error("backup/restart intervals must be >= 0")

    axion_bin = Path(args.axion_bin).resolve()
    loadtest_bin = Path(args.loadtest_bin).resolve()
    if not axion_bin.is_file():
        print(f"error: axion binary not found: {axion_bin}", file=sys.stderr)
        return 2
    if not loadtest_bin.is_file():
        print(f"error: axion-loadtest binary not found: {loadtest_bin}", file=sys.stderr)
        return 2
    if args.mode == "serve" and args.backup_every_secs > 0:
        pass  # workdir checked after creation below

    workloads = parse_csv(args.workloads)
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    json_out = Path(args.json_out) if args.json_out else out_dir / "long-soak.json"
    md_out = Path(args.markdown_out) if args.markdown_out else out_dir / "long-soak.md"
    work_dir = Path(args.work_dir) if args.work_dir else Path(
        tempfile.mkdtemp(prefix="axion-long-soak-", dir=tempfile.gettempdir())
    )
    work_dir.mkdir(parents=True, exist_ok=True)
    data_dir = work_dir / "data"
    repo_dir = work_dir / "backup_repo"
    log_path = work_dir / "axion-serve.log"
    token = "long-soak-admin-token"
    thresholds = {
        "max_rss_slope_mb_per_hour": args.max_rss_slope_mb_per_hour,
        "max_fd_growth": args.max_fd_growth,
        "max_thread_growth": args.max_thread_growth,
        "max_disk_mb_per_hour": args.max_disk_mb_per_hour,
        "max_disk_bytes_per_row": args.max_disk_bytes_per_row,
        "min_ops_per_sec": args.min_ops_per_sec,
        "max_p99_degradation_ratio": args.max_p99_degradation_ratio,
        "min_throughput_ratio": args.min_throughput_ratio,
    }

    phases: list[dict[str, Any]] = []
    backups: list[dict[str, Any]] = []
    restarts: list[dict[str, Any]] = []
    timeline: list[dict[str, Any]] = []
    verified_tables: list[dict[str, Any]] = []
    completed_tables: list[str] = []
    failures: list[str] = []

    run_start = time.monotonic()
    server: dict[str, Any] | None = None
    server_gen = 0
    phase_idx = 0
    next_backup = float(args.backup_every_secs) if args.backup_every_secs > 0 else None
    next_restart = float(args.restart_every_secs) if args.restart_every_secs > 0 else None
    backup_cycle = 0
    restart_cycle = 0
    run_ok = True

    try:
        if args.mode == "serve":
            repo_dir.mkdir(parents=True, exist_ok=True)
            server_gen = 1
            try:
                server = start_server(
                    axion_bin,
                    data_dir,
                    repo_dir,
                    log_path,
                    token,
                    args.startup_timeout_secs,
                    args.maintenance_interval_ms,
                )
            except Exception as exc:  # noqa: BLE001
                failures.append(f"initial server startup failed: {exc}")
                raise
            timeline.append(
                sample_server(
                    time.monotonic() - run_start,
                    phase_idx,
                    server_gen,
                    server["proc"].pid,
                    data_dir,
                    repo_dir,
                    server["admin_addr"],
                    token,
                )
            )
            print(
                f"long soak: serve ready pg={server['pg_addr']} admin={server['admin_addr']} "
                f"startup={server['startup_ms']:.1f}ms",
                flush=True,
            )
        else:
            print("long soak: embedded mode (each phase is a fresh embedded loadtest)", flush=True)

        while True:
            elapsed = time.monotonic() - run_start
            if elapsed >= args.duration_secs:
                break
            remaining = args.duration_secs - elapsed
            phase_duration = max(1, min(args.phase_secs, int(math.ceil(remaining))))
            phase_idx += 1
            workload = workloads[(phase_idx - 1) % len(workloads)]
            table = f"soak_{workload.replace('-', '_')}_{phase_idx:04d}_{args.seed}"
            report_path = work_dir / f"phase_{phase_idx:04d}.json"
            phase_log = work_dir / f"phase_{phase_idx:04d}.log"
            argv = [
                str(loadtest_bin),
                "--clients",
                str(args.clients),
                "--workload",
                workload,
                "--read-pct",
                str(args.read_pct),
                "--rows-prewarm",
                str(args.rows_prewarm),
                "--seed",
                str(args.seed),
                "--table",
                table,
                "--duration-secs",
                str(phase_duration),
                "--fail-fast",
                "--report-json",
                str(report_path),
            ]
            if args.mode == "serve":
                assert server is not None
                argv[1:1] = ["--addr", server["pg_addr"]]
            phase_started_elapsed = time.monotonic() - run_start
            print(
                f"long soak: phase {phase_idx} workload={workload} duration={phase_duration}s "
                f"table={table}",
                flush=True,
            )
            log_fh = open(phase_log, "w", encoding="utf-8")
            proc = subprocess.Popen(argv, stdout=log_fh, stderr=subprocess.STDOUT, text=True)
            last_sample = time.monotonic()
            timed_out = False
            deadline = time.monotonic() + phase_duration + args.phase_timeout_grace_secs
            while proc.poll() is None:
                now = time.monotonic()
                if now >= deadline:
                    timed_out = True
                    proc.kill()
                    proc.wait(timeout=10)
                    break
                if now - last_sample >= args.sample_secs:
                    last_sample = now
                    if args.mode == "serve":
                        assert server is not None
                        timeline.append(
                            sample_server(
                                now - run_start,
                                phase_idx,
                                server_gen,
                                server["proc"].pid,
                                data_dir,
                                repo_dir,
                                server["admin_addr"],
                                token,
                            )
                        )
                time.sleep(min(0.25, max(0.01, args.sample_secs / 4.0)))
            returncode = proc.wait()
            log_fh.close()
            if timed_out:
                returncode = 124
            if not report_path.is_file():
                report: dict[str, Any] = {}
            else:
                try:
                    report = json.loads(report_path.read_text())
                except ValueError:
                    report = {}
            phase_summary = load_phase_summary(report, returncode, report_path, phase_log)
            phase_summary["phase"] = phase_idx
            phase_summary["started_elapsed_s"] = round(phase_started_elapsed, 3)
            phase_summary["duration_secs"] = phase_duration
            phase_summary["timed_out"] = timed_out
            phase_summary["server_generation"] = server_gen
            phases.append(phase_summary)
            if report:
                inv = report.get("invariants", {})
                verified_tables.append(
                    {
                        "table": table,
                        "expected_rows": inv.get("actual_rows", 0),
                        "expected_sum_id": inv.get("actual_sum_id", 0),
                        "expected_sum_val": inv.get("actual_sum_val", 0),
                    }
                )
                completed_tables.append(table)
            print(
                f"long soak: phase {phase_idx} {workload} ops/s={fmt(phase_summary.get('ops_per_sec'))} "
                f"ops={fmt(phase_summary.get('total_ops'))} failed={fmt(phase_summary.get('failed_ops'))} "
                f"p99={fmt(phase_summary.get('p99_ms'), 3)}ms "
                f"{'ok' if phase_summary['ok'] and phase_summary['invariants_ok'] else 'FAIL'}",
                flush=True,
            )

            if args.mode == "embedded" and report:
                timeline.append(
                    sample_server(
                        time.monotonic() - run_start,
                        phase_idx,
                        server_gen,
                        None,
                        data_dir,
                        repo_dir,
                        None,
                        token,
                        embedded_report=report,
                    )
                )

            elapsed = time.monotonic() - run_start
            if args.mode == "serve":
                assert server is not None
                # Table cleanup is optional; DROP TABLE deletes rows individually, so keep it
                # disabled for large-table/long runs unless explicitly requested.
                if args.table_retention > 0 and len(completed_tables) > args.table_retention:
                    drop_names = completed_tables[: len(completed_tables) - args.table_retention]
                    try:
                        host, port = split_addr(server["pg_addr"])
                        client = PgWireClient(host, port, timeout=30.0)
                        try:
                            for drop_name in drop_names:
                                client.query(f"DROP TABLE IF EXISTS {drop_name};")
                        finally:
                            client.close()
                        dropped = set(drop_names)
                        completed_tables = completed_tables[len(drop_names):]
                        verified_tables = [t for t in verified_tables if t["table"] not in dropped]
                    except Exception as exc:  # noqa: BLE001
                        failures.append(f"table retention drop failed: {exc}")

                if elapsed < args.duration_secs and next_backup is not None and elapsed >= next_backup:
                    backup_cycle += 1
                    event = run_backup_cycle(
                        args,
                        axion_bin,
                        server["admin_addr"],
                        token,
                        repo_dir,
                        work_dir,
                        backup_cycle,
                    )
                    backups.append(event)
                    print(
                        f"long soak: backup {backup_cycle} id={event.get('backup_id')} "
                        f"{'ok' if event['ok'] else 'FAIL ' + '; '.join(event['errors'])}",
                        flush=True,
                    )
                    if not event["ok"]:
                        failures.extend(f"backup {backup_cycle}: {e}" for e in event["errors"])
                    next_backup = elapsed + args.backup_every_secs

                if elapsed < args.duration_secs and next_restart is not None and elapsed >= next_restart:
                    restart_cycle += 1
                    event, new_server = run_restart_cycle(
                        args,
                        axion_bin,
                        server,
                        data_dir,
                        repo_dir,
                        log_path,
                        token,
                        restart_cycle,
                        verified_tables,
                    )
                    restarts.append(event)
                    server = new_server
                    if event["ok"]:
                        server_gen += 1
                    else:
                        failures.extend(f"restart {restart_cycle}: {e}" for e in event["errors"])
                    print(
                        f"long soak: restart/verify {restart_cycle} "
                        f"{'ok' if event['ok'] else 'FAIL ' + '; '.join(event['errors'])} "
                        f"verify_ms={fmt(event.get('offline_verify', {}).get('elapsed_ms'), 1)}",
                        flush=True,
                    )
                    if event["ok"]:
                        timeline.append(
                            sample_server(
                                time.monotonic() - run_start,
                                phase_idx,
                                server_gen,
                                server["proc"].pid,
                                data_dir,
                                repo_dir,
                                server["admin_addr"],
                                token,
                            )
                        )
                    next_restart = elapsed + args.restart_every_secs

                # Always take a boundary sample so per-phase disk/row samples are complete.
                if elapsed < args.duration_secs:
                    timeline.append(
                        sample_server(
                            time.monotonic() - run_start,
                            phase_idx,
                            server_gen,
                            server["proc"].pid,
                            data_dir,
                            repo_dir,
                            server["admin_addr"],
                            token,
                        )
                    )

        # Ensure each configured maintenance feature ran at least once on short smokes.
        if args.mode == "serve":
            assert server is not None
            if next_backup is not None and not backups:
                backup_cycle += 1
                event = run_backup_cycle(
                    args, axion_bin, server["admin_addr"], token, repo_dir, work_dir, backup_cycle
                )
                backups.append(event)
                print(
                    f"long soak: final backup {backup_cycle} id={event.get('backup_id')} "
                    f"{'ok' if event['ok'] else 'FAIL'}",
                    flush=True,
                )
                if not event["ok"]:
                    failures.extend(f"backup {backup_cycle}: {e}" for e in event["errors"])
            if next_restart is not None and not restarts:
                restart_cycle += 1
                event, new_server = run_restart_cycle(
                    args,
                    axion_bin,
                    server,
                    data_dir,
                    repo_dir,
                    log_path,
                    token,
                    restart_cycle,
                    verified_tables,
                )
                restarts.append(event)
                server = new_server
                if event["ok"]:
                    server_gen += 1
                else:
                    failures.extend(f"restart {restart_cycle}: {e}" for e in event["errors"])
                print(
                    f"long soak: final restart/verify {restart_cycle} "
                    f"{'ok' if event['ok'] else 'FAIL'}",
                    flush=True,
                )
    except Exception as exc:  # noqa: BLE001
        failures.append(f"harness exception: {type(exc).__name__}: {exc}")
        run_ok = False
    finally:
        if server is not None:
            stop = stop_server(server)
            if not stop["graceful"]:
                failures.append(f"final server stop was not graceful: {stop}")

    actual_duration = time.monotonic() - run_start
    loadavg = None
    try:
        loadavg = Path("/proc/loadavg").read_text().strip()
    except OSError:
        pass
    config = {
        "mode": args.mode,
        "duration_secs": args.duration_secs,
        "phase_secs": args.phase_secs,
        "workloads": workloads,
        "clients": args.clients,
        "read_pct": args.read_pct,
        "rows_prewarm": args.rows_prewarm,
        "seed": args.seed,
        "sample_secs": args.sample_secs,
        "backup_every_secs": args.backup_every_secs,
        "restart_every_secs": args.restart_every_secs,
        "backup_keep": args.backup_keep,
        "table_retention": args.table_retention,
        "maintenance_interval_ms": args.maintenance_interval_ms,
    }
    analysis = analyze_run(phases, backups, restarts, timeline, config, thresholds)
    if failures:
        analysis["failures"] = failures + analysis["failures"]
        analysis["ok"] = False
        run_ok = False
    result = {
        "schema_version": 1,
        "ok": bool(analysis["ok"] and run_ok),
        "meta": {
            "timestamp": dt.datetime.now(dt.timezone.utc).isoformat(),
            "platform": platform.platform(),
            "python": platform.python_version(),
            "cpu_count": os.cpu_count(),
            "loadavg": loadavg,
            "actual_duration_secs": round(actual_duration, 3),
            "work_tree": str(work_dir) if args.keep_work_dir else None,
        },
        "config": config,
        "analysis": analysis,
        "phases": phases,
        "backups": backups,
        "restarts": restarts,
        "timeline": timeline,
    }
    json_out.parent.mkdir(parents=True, exist_ok=True)
    json_out.write_text(json.dumps(result, indent=2) + "\n")
    md_out.parent.mkdir(parents=True, exist_ok=True)
    md_out.write_text(render_markdown(result))
    print(
        f"long soak: {'OK' if result['ok'] else 'FAIL'} phases={len(phases)} "
        f"backups={len(backups)} restarts={len(restarts)} elapsed={actual_duration:.1f}s "
        f"-> {json_out} / {md_out}",
        flush=True,
    )
    for failure in analysis["failures"]:
        print(f"long soak failure: {failure}", flush=True)

    if not args.keep_work_dir:
        shutil.rmtree(work_dir, ignore_errors=True)
    return 0 if result["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
