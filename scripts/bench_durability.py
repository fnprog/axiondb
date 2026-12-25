#!/usr/bin/env python3
"""Durability comparisons for SQLite, optional PostgreSQL 17 (Docker tmpfs), and AxionDB crash/restart.

Stdlib only. SQLite comparisons use Python's ``sqlite3`` across journal_mode=WAL|delete and
synchronous=OFF|NORMAL|FULL with single-row inserts, batched inserts, transactions,
checkpoints, cold reopen, verify/repair (integrity_check + VACUUM), and backup. Optional
PostgreSQL uses a local ``postgres:17-alpine`` container with its data directory on tmpfs and
session synchronous_commit=off|local|on. The AxionDB crash loop starts release ``axion serve``
on a tmpfs data dir, commits rows over PGWire, SIGKILLs the process, runs offline ``axion verify``,
restarts, and verifies committed rows survived. All temporary data lives under ``--tmp-root``
and is removed on exit. See docs/durability-benchmarks.md for methodology and limitations.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import math
import os
import platform
import shutil
import socket
import sqlite3
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(SCRIPT_DIR))
from bench_compare import PgWireClient, PgWireError  # noqa: E402

LATENCY_KEYS = ("min_ms", "mean_ms", "p50_ms", "p95_ms", "p99_ms", "max_ms")


def value_for(seed: int, row_id: int, value_bytes: int) -> str:
    prefix = f"v-{seed}-{row_id:010}-"
    if len(prefix) < value_bytes:
        return prefix + "x" * (value_bytes - len(prefix))
    return prefix[:value_bytes]


def fnv_update(h: int, data: bytes) -> int:
    for b in data:
        h ^= b
        h = (h * 0x00000100000001B3) & 0xFFFFFFFFFFFFFFFF
    return h


def rows_checksum(rows: list[tuple[int, str]]) -> int:
    h = 0xCBF29CE484222325
    for row_id, val in rows:
        h = fnv_update(h, f"{row_id}:{val}".encode())
    return h


def expected_checksum(seed: int, count: int, value_bytes: int) -> int:
    h = 0xCBF29CE484222325
    for row_id in range(count):
        h = fnv_update(h, f"{row_id}:{value_for(seed, row_id, value_bytes)}".encode())
    return h


def latency_stats(samples_ns: list[int]) -> dict[str, Any]:
    if not samples_ns:
        return {"count": 0, **{k: 0.0 for k in LATENCY_KEYS}}
    ordered = sorted(samples_ns)
    n = len(ordered)

    def pct(p: int) -> float:
        rank = max(1, math.ceil(n * p / 100))
        return ordered[min(rank - 1, n - 1)] / 1_000_000.0

    return {
        "count": n,
        "min_ms": ordered[0] / 1_000_000.0,
        "mean_ms": (sum(ordered) / n) / 1_000_000.0,
        "p50_ms": pct(50),
        "p95_ms": pct(95),
        "p99_ms": pct(99),
        "max_ms": ordered[-1] / 1_000_000.0,
    }


def workload_report(
    name: str,
    ops: int,
    rows: int,
    payload_bytes: int,
    elapsed_ns: int,
    samples_ns: list[int],
    checks: dict[str, bool],
    note: str = "",
) -> dict[str, Any]:
    secs = elapsed_ns / 1e9
    invariant_ok = all(checks.values()) if checks else True
    return {
        "name": name,
        "ops": ops,
        "rows": rows,
        "payload_bytes": payload_bytes,
        "elapsed_ms": elapsed_ns / 1_000_000.0,
        "ops_per_sec": (ops / secs) if secs > 0 else 0.0,
        "rows_per_sec": (rows / secs) if secs > 0 else 0.0,
        "bytes_per_sec": (payload_bytes / secs) if secs > 0 else 0.0,
        "latency": latency_stats(samples_ns),
        "checks": checks,
        "invariant_ok": invariant_ok,
        "note": note,
    }


def check_expected_rows(
    rows: list[tuple[int, str]], expected_count: int, seed: int, value_bytes: int
) -> dict[str, bool]:
    return {
        "count_ok": len(rows) == expected_count,
        "checksum_ok": rows_checksum(rows) == expected_checksum(seed, expected_count, value_bytes),
    }


class Timer:
    def __init__(self) -> None:
        self.start_ns = time.perf_counter_ns()

    def ns(self) -> int:
        return time.perf_counter_ns() - self.start_ns


# ---------------------------------------------------------------------------
# SQLite
# ---------------------------------------------------------------------------


def sqlite_disk_bytes(path: Path) -> int:
    total = 0
    for suffix in ("", "-wal", "-journal"):
        p = Path(str(path) + suffix)
        if p.is_file():
            total += p.stat().st_size
    return total


def run_sqlite_case(
    base_dir: Path, journal_mode: str, synchronous: str, args: argparse.Namespace
) -> dict[str, Any]:
    db_path = base_dir / f"sqlite_{journal_mode}_{synchronous}.db"
    conn = sqlite3.connect(str(db_path), isolation_level=None, timeout=30.0)
    applied_journal = conn.execute(f"PRAGMA journal_mode={journal_mode}").fetchone()[0]
    conn.execute(f"PRAGMA synchronous={synchronous}")
    applied_sync = conn.execute("PRAGMA synchronous").fetchone()[0]
    conn.execute("CREATE TABLE bench_items (id INTEGER PRIMARY KEY, val TEXT NOT NULL)")
    seed = args.seed
    value_bytes = args.value_bytes
    workloads: dict[str, Any] = {}
    expected_count = 0

    def current_rows() -> list[tuple[int, str]]:
        return [(int(r[0]), str(r[1])) for r in conn.execute(
            "SELECT id, val FROM bench_items ORDER BY id"
        ).fetchall()]

    def check_current() -> dict[str, bool]:
        return check_expected_rows(current_rows(), expected_count, seed, value_bytes)

    # single-row autocommit inserts
    samples: list[int] = []
    start_id = expected_count
    t_all = time.perf_counter_ns()
    for i in range(args.rows):
        row_id = start_id + i
        params = (row_id, value_for(seed, row_id, value_bytes))
        t = time.perf_counter_ns()
        conn.execute("INSERT INTO bench_items (id, val) VALUES (?, ?)", params)
        samples.append(time.perf_counter_ns() - t)
    elapsed = time.perf_counter_ns() - t_all
    expected_count += args.rows
    workloads["single"] = workload_report(
        "single_row_insert",
        args.rows,
        args.rows,
        args.rows * value_bytes,
        elapsed,
        samples,
        check_current(),
        "autocommit INSERT per op",
    )

    # batched multi-row inserts
    batches = max(1, args.rows // args.batch_size)
    batch_rows = batches * args.batch_size
    samples = []
    start_id = expected_count
    t_all = time.perf_counter_ns()
    for b in range(batches):
        ids = [start_id + b * args.batch_size + j for j in range(args.batch_size)]
        placeholders = ",".join("(?,?)" for _ in ids)
        params: list[Any] = []
        for row_id in ids:
            params.extend([row_id, value_for(seed, row_id, value_bytes)])
        sql = f"INSERT INTO bench_items (id, val) VALUES {placeholders}"
        t = time.perf_counter_ns()
        conn.execute(sql, params)
        samples.append(time.perf_counter_ns() - t)
    elapsed = time.perf_counter_ns() - t_all
    expected_count += batch_rows
    workloads["batch"] = workload_report(
        "batched_insert",
        batches,
        batch_rows,
        batch_rows * value_bytes,
        elapsed,
        samples,
        check_current(),
        f"one multi-row INSERT of {args.batch_size} rows per op",
    )

    # explicit transactions
    txns = max(1, args.rows // args.txn_rows)
    txn_rows_total = txns * args.txn_rows
    samples = []
    start_id = expected_count
    t_all = time.perf_counter_ns()
    for tix in range(txns):
        statements = []
        for j in range(args.txn_rows):
            row_id = start_id + tix * args.txn_rows + j
            statements.append(
                ("INSERT INTO bench_items (id, val) VALUES (?, ?)",
                 (row_id, value_for(seed, row_id, value_bytes)))
            )
        t = time.perf_counter_ns()
        conn.execute("BEGIN IMMEDIATE")
        for sql, params in statements:
            conn.execute(sql, params)
        conn.execute("COMMIT")
        samples.append(time.perf_counter_ns() - t)
    elapsed = time.perf_counter_ns() - t_all
    expected_count += txn_rows_total
    workloads["txn"] = workload_report(
        "transaction",
        txns,
        txn_rows_total,
        txn_rows_total * value_bytes,
        elapsed,
        samples,
        check_current(),
        f"BEGIN IMMEDIATE + {args.txn_rows} INSERTs + COMMIT per op",
    )

    # WAL checkpoint workload (not applicable to rollback-journal delete mode)
    if applied_journal.lower() == "wal":
        samples = []
        total_ns = 0
        start_id = expected_count
        for r in range(args.checkpoint_rounds):
            rows_group = [
                (start_id + r * args.checkpoint_rows + j,
                 value_for(seed, start_id + r * args.checkpoint_rows + j, value_bytes))
                for j in range(args.checkpoint_rows)
            ]
            conn.execute("BEGIN IMMEDIATE")
            for row_id, val in rows_group:
                conn.execute("INSERT INTO bench_items (id, val) VALUES (?, ?)", (row_id, val))
            conn.execute("COMMIT")
            expected_count += args.checkpoint_rows
            t = time.perf_counter_ns()
            conn.execute("PRAGMA wal_checkpoint(FULL)").fetchall()
            d = time.perf_counter_ns() - t
            samples.append(d)
            total_ns += d
        workloads["checkpoint"] = workload_report(
            "checkpoint",
            args.checkpoint_rounds,
            args.checkpoint_rounds * args.checkpoint_rows,
            args.checkpoint_rounds * args.checkpoint_rows * value_bytes,
            total_ns,
            samples,
            check_current(),
            "PRAGMA wal_checkpoint(FULL) after untimed group insert",
        )
    else:
        # Keep row counts consistent if delete mode later gains a checkpoint analogue.
        pass
    disk_bytes = sqlite_disk_bytes(db_path)
    conn.close()

    # cold reopen: new connection, re-apply PRAGMAs, first count/sum query
    t = time.perf_counter_ns()
    conn = sqlite3.connect(str(db_path), isolation_level=None, timeout=30.0)
    conn.execute(f"PRAGMA journal_mode={journal_mode}")
    conn.execute(f"PRAGMA synchronous={synchronous}")
    row = conn.execute("SELECT COUNT(*), COALESCE(SUM(id), 0) FROM bench_items").fetchone()
    reopen_ns = time.perf_counter_ns() - t
    rows = current_rows()
    chk = check_expected_rows(rows, expected_count, seed, value_bytes)
    expected_sum = expected_count * (expected_count - 1) // 2
    reopen = {
        "open_and_first_query_ms": reopen_ns / 1_000_000.0,
        "expected_rows": expected_count,
        "actual_rows": int(row[0]),
        "sum_id_ok": int(row[1]) == expected_sum,
        "count_ok": chk["count_ok"],
        "checksum_ok": chk["checksum_ok"],
        "ok": (int(row[0]) == expected_count and int(row[1]) == expected_sum
               and chk["count_ok"] and chk["checksum_ok"]),
    }

    # verify / repair: PRAGMA integrity_check + VACUUM rebuild
    t = time.perf_counter_ns()
    integrity = conn.execute("PRAGMA integrity_check").fetchall()
    verify_ns = time.perf_counter_ns() - t
    verify_ok = len(integrity) == 1 and str(integrity[0][0]).lower() == "ok"
    t = time.perf_counter_ns()
    conn.execute("VACUUM")
    repair_ns = time.perf_counter_ns() - t
    integrity_after = conn.execute("PRAGMA integrity_check").fetchall()
    after_ok = len(integrity_after) == 1 and str(integrity_after[0][0]).lower() == "ok"
    rows_after = current_rows()
    chk_after = check_expected_rows(rows_after, expected_count, seed, value_bytes)
    verify_repair = {
        "integrity_check_ms": verify_ns / 1_000_000.0,
        "integrity_ok": verify_ok,
        "vacuum_repair_ms": repair_ns / 1_000_000.0,
        "integrity_after_ok": after_ok,
        "rows_intact": all(chk_after.values()),
        "ok": verify_ok and after_ok and all(chk_after.values()),
        "note": "VACUUM is a full database rebuild analogue, not corruption repair",
    }

    # online backup with sqlite3 backup API
    backup_path = db_path.with_suffix(".backup.db")
    if backup_path.exists():
        backup_path.unlink()
    dest = sqlite3.connect(str(backup_path), isolation_level=None)
    t = time.perf_counter_ns()
    conn.backup(dest)
    backup_ns = time.perf_counter_ns() - t
    dest.close()
    bconn = sqlite3.connect(str(backup_path), isolation_level=None)
    bintegrity = bconn.execute("PRAGMA integrity_check").fetchall()
    brows = [(int(r[0]), str(r[1])) for r in bconn.execute(
        "SELECT id, val FROM bench_items ORDER BY id"
    ).fetchall()]
    bconn.close()
    bcheck = check_expected_rows(brows, expected_count, seed, value_bytes)
    bbytes = backup_path.stat().st_size if backup_path.is_file() else 0
    backup_ok = (
        len(bintegrity) == 1
        and str(bintegrity[0][0]).lower() == "ok"
        and all(bcheck.values())
    )
    backup = {
        "backup_ms": backup_ns / 1_000_000.0,
        "backup_bytes": bbytes,
        "backup_mb_per_sec": (bbytes / (backup_ns / 1e9) / (1024 * 1024)) if backup_ns > 0 else 0.0,
        "integrity_ok": len(bintegrity) == 1 and str(bintegrity[0][0]).lower() == "ok",
        "count_ok": bcheck["count_ok"],
        "checksum_ok": bcheck["checksum_ok"],
        "ok": backup_ok,
    }
    conn.close()

    ok = (
        all(w["invariant_ok"] for w in workloads.values())
        and reopen["ok"]
        and verify_repair["ok"]
        and backup["ok"]
    )
    return {
        "journal_mode": journal_mode,
        "synchronous": synchronous,
        "applied_journal_mode": str(applied_journal),
        "applied_synchronous": int(applied_sync),
        "disk_bytes": disk_bytes,
        "workloads": workloads,
        "reopen": reopen,
        "verify_repair": verify_repair,
        "backup": backup,
        "ok": ok,
    }


def run_sqlite_suite(base_dir: Path, args: argparse.Namespace) -> list[dict[str, Any]]:
    cases = []
    for journal_mode in ("wal", "delete"):
        for synchronous in ("OFF", "NORMAL", "FULL"):
            case_dir = base_dir / f"sqlite_{journal_mode}_{synchronous}"
            case_dir.mkdir(parents=True, exist_ok=True)
            print(f"sqlite: journal_mode={journal_mode} synchronous={synchronous}", flush=True)
            try:
                case = run_sqlite_case(case_dir, journal_mode, synchronous, args)
            except Exception as exc:  # keep report honest if one mode fails
                case = {
                    "journal_mode": journal_mode,
                    "synchronous": synchronous,
                    "error": f"{type(exc).__name__}: {exc}",
                    "ok": False,
                }
            cases.append(case)
    return cases


# ---------------------------------------------------------------------------
# PostgreSQL 17 container (tmpfs)
# ---------------------------------------------------------------------------


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def docker_available(image: str) -> tuple[bool, str]:
    if shutil.which("docker") is None:
        return False, "docker executable not found"
    try:
        r = subprocess.run(
            ["docker", "image", "inspect", image],
            capture_output=True,
            text=True,
            timeout=15,
        )
    except Exception as exc:
        return False, f"docker inspect failed: {exc}"
    if r.returncode != 0:
        return False, f"local docker image {image} not available"
    return True, ""


def wait_pg(port: int, proc: subprocess.Popen[str] | None, timeout: float = 30.0) -> PgWireClient:
    deadline = time.monotonic() + timeout
    last: Exception | None = None
    while time.monotonic() < deadline:
        if proc is not None and proc.poll() is not None:
            raise RuntimeError(f"server exited with code {proc.returncode}")
        try:
            client = PgWireClient("127.0.0.1", port, "postgres", "postgres", None, timeout=10.0)
            client.query("SELECT 1;")
            return client
        except Exception as exc:
            last = exc
            time.sleep(0.1)
    raise RuntimeError(f"timed out waiting for PGWire on 127.0.0.1:{port}: {last}")


def pg_count_sum(client: PgWireClient, table: str = "bench_items") -> tuple[int, int]:
    res = client.query(f"SELECT COUNT(*), SUM(id) FROM {table};")
    row = res.rows[0]
    return int(row[0]), int(row[1] if row[1] is not None else 0)


def pg_rows(client: PgWireClient) -> list[tuple[int, str]]:
    res = client.query("SELECT id, val FROM bench_items ORDER BY id;")
    return [(int(r[0]), str(r[1])) for r in res.rows]


def run_pg_mode(
    client: PgWireClient, sync_mode: str, args: argparse.Namespace
) -> dict[str, Any]:
    client.query(f"SET synchronous_commit = '{sync_mode}';")
    shown_sync = client.query("SHOW synchronous_commit;").rows[0][0]
    shown_fsync = client.query("SHOW fsync;").rows[0][0]
    client.query("DROP TABLE IF EXISTS bench_items;")
    client.query("CREATE TABLE bench_items (id BIGINT PRIMARY KEY, val TEXT NOT NULL);")
    seed = args.seed
    value_bytes = args.value_bytes
    workloads: dict[str, Any] = {}
    expected_count = 0

    def count_check() -> dict[str, bool]:
        cnt, total = pg_count_sum(client)
        exp_sum = expected_count * (expected_count - 1) // 2
        return {"count_ok": cnt == expected_count, "sum_id_ok": total == exp_sum}

    # single-row autocommit inserts
    samples: list[int] = []
    start_id = expected_count
    t_all = time.perf_counter_ns()
    for i in range(args.rows):
        row_id = start_id + i
        sql = (
            f"INSERT INTO bench_items (id, val) VALUES "
            f"({row_id}, '{value_for(seed, row_id, value_bytes)}');"
        )
        t = time.perf_counter_ns()
        client.query(sql)
        samples.append(time.perf_counter_ns() - t)
    elapsed = time.perf_counter_ns() - t_all
    expected_count += args.rows
    workloads["single"] = workload_report(
        "single_row_insert",
        args.rows,
        args.rows,
        args.rows * value_bytes,
        elapsed,
        samples,
        count_check(),
        "autocommit INSERT per op over PGWire",
    )

    # batched multi-row inserts
    batches = max(1, args.rows // args.batch_size)
    batch_rows = batches * args.batch_size
    samples = []
    start_id = expected_count
    t_all = time.perf_counter_ns()
    for b in range(batches):
        ids = [start_id + b * args.batch_size + j for j in range(args.batch_size)]
        values = ", ".join(
            f"({row_id}, '{value_for(seed, row_id, value_bytes)}')" for row_id in ids
        )
        sql = f"INSERT INTO bench_items (id, val) VALUES {values};"
        t = time.perf_counter_ns()
        client.query(sql)
        samples.append(time.perf_counter_ns() - t)
    elapsed = time.perf_counter_ns() - t_all
    expected_count += batch_rows
    workloads["batch"] = workload_report(
        "batched_insert",
        batches,
        batch_rows,
        batch_rows * value_bytes,
        elapsed,
        samples,
        count_check(),
        f"one multi-row INSERT of {args.batch_size} rows per op",
    )

    # explicit transactions: one simple-query string with BEGIN/inserts/COMMIT
    txns = max(1, args.rows // args.txn_rows)
    txn_rows_total = txns * args.txn_rows
    samples = []
    start_id = expected_count
    t_all = time.perf_counter_ns()
    for tix in range(txns):
        parts = ["BEGIN;"]
        for j in range(args.txn_rows):
            row_id = start_id + tix * args.txn_rows + j
            parts.append(
                f"INSERT INTO bench_items (id, val) VALUES "
                f"({row_id}, '{value_for(seed, row_id, value_bytes)}');"
            )
        parts.append("COMMIT;")
        sql = " ".join(parts)
        t = time.perf_counter_ns()
        client.query(sql)
        samples.append(time.perf_counter_ns() - t)
    elapsed = time.perf_counter_ns() - t_all
    expected_count += txn_rows_total
    workloads["txn"] = workload_report(
        "transaction",
        txns,
        txn_rows_total,
        txn_rows_total * value_bytes,
        elapsed,
        samples,
        count_check(),
        f"single PGWire simple-query batch: BEGIN + {args.txn_rows} INSERTs + COMMIT",
    )

    # checkpoint
    samples = []
    total_ns = 0
    start_id = expected_count
    for r in range(args.pg_checkpoint_rounds):
        ids = [start_id + r * args.checkpoint_rows + j for j in range(args.checkpoint_rows)]
        values = ", ".join(
            f"({row_id}, '{value_for(seed, row_id, value_bytes)}')" for row_id in ids
        )
        client.query(f"INSERT INTO bench_items (id, val) VALUES {values};")
        expected_count += args.checkpoint_rows
        t = time.perf_counter_ns()
        client.query("CHECKPOINT;")
        d = time.perf_counter_ns() - t
        samples.append(d)
        total_ns += d
    workloads["checkpoint"] = workload_report(
        "checkpoint",
        args.pg_checkpoint_rounds,
        args.pg_checkpoint_rounds * args.checkpoint_rows,
        args.pg_checkpoint_rounds * args.checkpoint_rows * value_bytes,
        total_ns,
        samples,
        count_check(),
        "CHECKPOINT after untimed group insert",
    )

    # verify / repair: full scan checksum + VACUUM ANALYZE
    t = time.perf_counter_ns()
    rows = pg_rows(client)
    verify_ns = time.perf_counter_ns() - t
    vcheck = check_expected_rows(rows, expected_count, seed, value_bytes)
    t = time.perf_counter_ns()
    client.query("VACUUM ANALYZE bench_items;")
    repair_ns = time.perf_counter_ns() - t
    rows_after = pg_rows(client)
    after_check = check_expected_rows(rows_after, expected_count, seed, value_bytes)
    verify_repair = {
        "full_scan_verify_ms": verify_ns / 1_000_000.0,
        "count_ok": vcheck["count_ok"],
        "checksum_ok": vcheck["checksum_ok"],
        "vacuum_analyze_ms": repair_ns / 1_000_000.0,
        "rows_intact": all(after_check.values()),
        "ok": all(vcheck.values()) and all(after_check.values()),
        "note": "full table checksum + VACUUM ANALYZE; no corruption repair inject",
    }
    reopen = {
        "status": "skipped",
        "reason": "PostgreSQL container uses tmpfs and is not restarted per synchronous_commit mode",
    }
    backup = {
        "status": "skipped",
        "reason": "logical pg_dump backup not timed in this bounded comparison",
    }
    ok = all(w["invariant_ok"] for w in workloads.values()) and verify_repair["ok"]
    return {
        "synchronous_commit": sync_mode,
        "shown_synchronous_commit": shown_sync,
        "shown_fsync": shown_fsync,
        "workloads": workloads,
        "reopen": reopen,
        "verify_repair": verify_repair,
        "backup": backup,
        "ok": ok,
    }


def run_postgres_suite(base_dir: Path, args: argparse.Namespace) -> dict[str, Any]:
    if args.skip_postgres:
        return {"status": "skipped", "reason": "--skip-postgres"}
    available, reason = docker_available(args.postgres_image)
    if not available:
        return {"status": "skipped", "reason": reason}
    container = f"axion-durapg-{os.getpid()}"
    port = free_port()
    start = time.monotonic()
    cmd = [
        "docker", "run", "-d", "--rm", "--name", container,
        "-e", "POSTGRES_HOST_AUTH_METHOD=trust",
        "-e", "POSTGRES_USER=postgres",
        "-e", "POSTGRES_DB=postgres",
        "--tmpfs", f"/var/lib/postgresql/data:rw,size=512m",
        "-p", f"127.0.0.1:{port}:5432",
        args.postgres_image,
        "-c", "fsync=on",
        "-c", "synchronous_commit=on",
        "-c", "full_page_writes=on",
    ]
    log_path = base_dir / "postgres_docker.log"
    try:
        started = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
        if started.returncode != 0:
            return {
                "status": "failed",
                "reason": f"docker run failed: {started.stderr.strip()}",
            }
        client = wait_pg(port, None, timeout=args.pg_start_timeout_secs)
        startup_ms = (time.monotonic() - start) * 1000.0
        container_bytes = subprocess.run(
            ["docker", "exec", container, "df", "-h", "/var/lib/postgresql/data"],
            capture_output=True, text=True, timeout=10,
        )
        modes = []
        for sync_mode in ("off", "local", "on"):
            print(f"postgres: synchronous_commit={sync_mode}", flush=True)
            try:
                mode = run_pg_mode(client, sync_mode, args)
            except Exception as exc:
                mode = {
                    "synchronous_commit": sync_mode,
                    "error": f"{type(exc).__name__}: {exc}",
                    "ok": False,
                }
            modes.append(mode)
        client.close()
        return {
            "status": "ran",
            "image": args.postgres_image,
            "startup_ms": startup_ms,
            "tmpfs": "/var/lib/postgresql/data:rw,size=512m",
            "disk_usage": container_bytes.stdout.strip(),
            "modes": modes,
            "ok": all(m["ok"] for m in modes),
            "notes": [
                "Container data directory is tmpfs; fsync timings reflect tmpfs, not a power-loss device.",
                "Client-observed latency includes Python simple-query PGWire round-trips on loopback.",
                "Transaction workload sends BEGIN/M INSERTs/COMMIT as one simple-query string.",
                "Cold reopen/recovery and backup are skipped for PostgreSQL.",
            ],
        }
    except Exception as exc:
        logs = subprocess.run(
            ["docker", "logs", "--tail", "80", container],
            capture_output=True, text=True, timeout=10,
        ) if shutil.which("docker") else None
        if logs is not None:
            log_path.write_text((logs.stdout or "") + (logs.stderr or ""))
        return {
            "status": "failed",
            "reason": f"{type(exc).__name__}: {exc}",
            "log": str(log_path),
        }
    finally:
        if shutil.which("docker"):
            subprocess.run(["docker", "rm", "-f", container], capture_output=True, timeout=30)


# ---------------------------------------------------------------------------
# Axion serve crash/SIGKILL recovery loop
# ---------------------------------------------------------------------------


def start_axion_serve(
    axion_bin: Path, data_dir: Path, port: int, args: argparse.Namespace, log_path: Path
) -> subprocess.Popen[str]:
    cmd = [
        str(axion_bin), "serve",
        "--data-dir", str(data_dir),
        "--addr", f"127.0.0.1:{port}",
        "--shutdown-grace-ms", "500",
        "--maintenance-interval-ms", str(args.axion_maintenance_ms),
        "--state-flush-interval-ms", "0",
    ]
    log = open(log_path, "w")
    proc = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT, text=True)
    proc._durabench_log = log  # type: ignore[attr-defined]
    return proc


def stop_axion(proc: subprocess.Popen[str], kill: bool = False) -> None:
    try:
        if proc.poll() is None:
            if kill:
                proc.kill()
            else:
                proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=10)
    finally:
        log = getattr(proc, "_durabench_log", None)
        if log is not None:
            log.close()


def run_axion_crash_loop(base_dir: Path, args: argparse.Namespace) -> dict[str, Any]:
    if args.skip_axion_crash:
        return {"status": "skipped", "reason": "--skip-axion-crash"}
    axion_bin = Path(args.axion_bin).resolve()
    if not axion_bin.is_file():
        return {"status": "skipped", "reason": f"axion binary not found: {axion_bin}"}
    data_dir = base_dir / "axion_crash_data"
    if data_dir.exists():
        shutil.rmtree(data_dir)
    data_dir.mkdir(parents=True)
    seed = args.seed
    value_bytes = args.value_bytes
    rounds: list[dict[str, Any]] = []
    next_id = 0
    proc: subprocess.Popen[str] | None = None
    client: PgWireClient | None = None
    overall_ok = True
    try:
        port = free_port()
        log_path = base_dir / "axion_serve_round0.log"
        proc = start_axion_serve(axion_bin, data_dir, port, args, log_path)
        client = wait_pg(port, proc, timeout=args.axion_start_timeout_secs)
        client.query("CREATE TABLE crash_items (id INT PRIMARY KEY, val TEXT NOT NULL);")
        for round_idx in range(1, args.axion_crash_rounds + 1):
            print(f"axion crash: round {round_idx}/{args.axion_crash_rounds}", flush=True)
            assert client is not None and proc is not None
            samples: list[int] = []
            t_all = time.perf_counter_ns()
            for _ in range(args.axion_inserts_per_round):
                row_id = next_id
                sql = (
                    f"INSERT INTO crash_items (id, val) VALUES "
                    f"({row_id}, '{value_for(seed, row_id, value_bytes)}');"
                )
                t = time.perf_counter_ns()
                client.query(sql)
                samples.append(time.perf_counter_ns() - t)
                next_id += 1
            insert_elapsed = time.perf_counter_ns() - t_all
            committed_rows = next_id
            # Confirm the server acknowledged all rows before the hard kill.
            pre_count, pre_sum = pg_count_sum(client, "crash_items")
            expected_sum = committed_rows * (committed_rows - 1) // 2
            precheck_ok = pre_count == committed_rows and pre_sum == expected_sum

            stop_axion(proc, kill=True)  # SIGKILL, no graceful shutdown/flush
            proc = None
            client.close()
            client = None

            # Offline verify/repair check on the crashed data directory.
            verify_t = time.perf_counter_ns()
            vproc = subprocess.run(
                [str(axion_bin), "verify", "--data-dir", str(data_dir), "--prefix", "axion"],
                capture_output=True, text=True, timeout=30,
            )
            verify_ms = (time.perf_counter_ns() - verify_t) / 1_000_000.0
            verify_ok = vproc.returncode == 0

            # Restart and verify committed data survived.
            port = free_port()
            log_path = base_dir / f"axion_serve_round{round_idx}.log"
            restart_t = time.monotonic()
            proc = start_axion_serve(axion_bin, data_dir, port, args, log_path)
            client = wait_pg(port, proc, timeout=args.axion_start_timeout_secs)
            restart_ms = (time.monotonic() - restart_t) * 1000.0
            post_count, post_sum = pg_count_sum(client, "crash_items")
            survived_ok = post_count == committed_rows and post_sum == expected_sum
            last_id = next_id - 1
            last_row = client.query(
                f"SELECT val FROM crash_items WHERE id = {last_id};"
            ).rows
            last_ok = (
                len(last_row) == 1
                and str(last_row[0][0]) == value_for(seed, last_id, value_bytes)
            )
            round_ok = precheck_ok and survived_ok and last_ok and verify_ok
            overall_ok = overall_ok and round_ok
            rounds.append({
                "round": round_idx,
                "committed_rows": committed_rows,
                "rows_inserted_this_round": args.axion_inserts_per_round,
                "pre_kill_count_ok": precheck_ok,
                "survived_rows": post_count,
                "survived_sum_ok": post_sum == expected_sum,
                "last_committed_row_ok": last_ok,
                "verify_cli_ok": verify_ok,
                "verify_ms": verify_ms,
                "restart_ms": restart_ms,
                "insert_ops_per_sec": (
                    args.axion_inserts_per_round / (insert_elapsed / 1e9)
                    if insert_elapsed > 0 else 0.0
                ),
                "latency": latency_stats(samples),
                "ok": round_ok,
            })
        return {
            "status": "ran",
            "rounds": rounds,
            "round_count": args.axion_crash_rounds,
            "committed_rows_total": next_id,
            "survived_rows_final": rounds[-1]["survived_rows"] if rounds else 0,
            "sigkill_recovery_ok": overall_ok,
            "notes": [
                "SIGKILL tests process-crash WAL recovery; OS page cache still retains unsynced writes, "
                "so this does not prove power-loss durability of OnFlush.",
                "axion serve default OnFlush sync policy applies; verify CLI runs offline after SIGKILL.",
            ],
            "ok": overall_ok,
        }
    except Exception as exc:
        return {
            "status": "failed",
            "reason": f"{type(exc).__name__}: {exc}",
            "rounds": rounds,
            "ok": False,
        }
    finally:
        if client is not None:
            try:
                client.close()
            except Exception:
                pass
        if proc is not None:
            stop_axion(proc)


# ---------------------------------------------------------------------------
# Reporting
# ---------------------------------------------------------------------------


def fmt(value: Any, decimals: int = 2) -> str:
    if value is None:
        return "-"
    if isinstance(value, float):
        return f"{value:,.{decimals}f}"
    if isinstance(value, int):
        return f"{value:,}"
    return str(value)


def render_markdown(report: dict[str, Any]) -> str:
    lines: list[str] = []
    meta = report["meta"]
    cfg = report["config"]
    lines.append("# Durability benchmark comparisons")
    lines.append("")
    lines.append(
        f"Host: {meta['platform']} | CPUs: {meta['cpu_count']} | Load: {meta['loadavg']} | "
        f"UTC: {meta['timestamp']} | Python {meta['python']} | SQLite {meta['sqlite_version']}"
    )
    lines.append("")
    lines.append(
        "All temporary data lives under `--tmp-root` (often tmpfs on this host). "
        "**fsync/durability timings below therefore do not represent a power-loss durable device**; "
        "they compare relative engine overhead and behavior under the same filesystem constraints."
    )
    lines.append("")

    lines.append("## SQLite durability modes (embedded, `sqlite3`)")
    lines.append("")
    lines.append(
        "| journal_mode | synchronous | Workload | Ops/s | p50 ms | p95 ms | p99 ms | Bytes/s | Inv |"
    )
    lines.append("| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |")
    for case in report["sqlite"]:
        if "error" in case:
            lines.append(
                f"| {case['journal_mode']} | {case['synchronous']} | ERROR | - | - | - | - | - | {case['error']} |"
            )
            continue
        for key in ("single", "batch", "txn", "checkpoint"):
            if key not in case["workloads"]:
                continue
            w = case["workloads"][key]
            lat = w["latency"]
            lines.append(
                f"| {case['journal_mode']} | {case['synchronous']} | {key} | "
                f"{fmt(w['ops_per_sec'], 1)} | {fmt(lat['p50_ms'], 4)} | "
                f"{fmt(lat['p95_ms'], 4)} | {fmt(lat['p99_ms'], 4)} | "
                f"{fmt(w['bytes_per_sec'], 0)} | {'ok' if w['invariant_ok'] else 'FAIL'} |"
            )
    lines.append("")
    lines.append(
        "| journal_mode | synchronous | Reopen ms | Verify ms | VACUUM ms | Backup ms | Backup MB/s | OK |"
    )
    lines.append("| --- | --- | ---: | ---: | ---: | ---: | ---: | --- |")
    for case in report["sqlite"]:
        if "error" in case:
            continue
        lines.append(
            f"| {case['journal_mode']} | {case['synchronous']} | "
            f"{fmt(case['reopen']['open_and_first_query_ms'], 2)} | "
            f"{fmt(case['verify_repair']['integrity_check_ms'], 3)} | "
            f"{fmt(case['verify_repair']['vacuum_repair_ms'], 2)} | "
            f"{fmt(case['backup']['backup_ms'], 2)} | "
            f"{fmt(case['backup']['backup_mb_per_sec'], 2)} | "
            f"{'ok' if case['ok'] else 'FAIL'} |"
        )
    lines.append("")

    pg = report["postgres"]
    lines.append("## PostgreSQL 17 (`synchronous_commit`)")
    lines.append("")
    if pg["status"] == "skipped":
        lines.append(f"Skipped: {pg['reason']}")
    elif pg["status"] == "failed":
        lines.append(f"Failed: {pg.get('reason', 'unknown error')}")
    else:
        lines.append(
            f"Container image `{pg['image']}`; data dir tmpfs `{pg['tmpfs']}`; "
            f"startup {fmt(pg.get('startup_ms'), 1)} ms; `fsync=on`, `full_page_writes=on`."
        )
        lines.append("")
        lines.append(
            "| synchronous_commit | Shown | Workload | Ops/s | p50 ms | p95 ms | p99 ms | Bytes/s | Inv |"
        )
        lines.append("| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |")
        for mode in pg["modes"]:
            if "error" in mode:
                lines.append(
                    f"| {mode['synchronous_commit']} | - | ERROR | - | - | - | - | - | {mode['error']} |"
                )
                continue
            for key in ("single", "batch", "txn", "checkpoint"):
                w = mode["workloads"][key]
                lat = w["latency"]
                lines.append(
                    f"| {mode['synchronous_commit']} | {mode['shown_synchronous_commit']} | {key} | "
                    f"{fmt(w['ops_per_sec'], 1)} | {fmt(lat['p50_ms'], 3)} | "
                    f"{fmt(lat['p95_ms'], 3)} | {fmt(lat['p99_ms'], 3)} | "
                    f"{fmt(w['bytes_per_sec'], 0)} | {'ok' if w['invariant_ok'] else 'FAIL'} |"
                )
        lines.append("")
        lines.append("| synchronous_commit | full scan verify ms | VACUUM ANALYZE ms | reopen/backup | OK |")
        lines.append("| --- | ---: | ---: | --- | --- |")
        for mode in pg["modes"]:
            if "error" in mode:
                continue
            lines.append(
                f"| {mode['synchronous_commit']} | "
                f"{fmt(mode['verify_repair']['full_scan_verify_ms'], 3)} | "
                f"{fmt(mode['verify_repair']['vacuum_analyze_ms'], 2)} | skipped | "
                f"{'ok' if mode['ok'] else 'FAIL'} |"
            )
    lines.append("")

    ax = report["axion_crash_loop"]
    lines.append("## AxionDB `axion serve` SIGKILL crash/restart loop")
    lines.append("")
    if ax["status"] == "skipped":
        lines.append(f"Skipped: {ax['reason']}")
    elif ax["status"] == "failed":
        lines.append(f"Failed: {ax.get('reason', 'unknown error')}")
        for r in ax.get("rounds", []):
            lines.append(f"- round {r['round']}: ok={r['ok']} survived={r['survived_rows']}/{r['committed_rows']}")
    else:
        lines.append(
            "| Round | Inserted | Committed rows | Survived rows | Last row ok | Verify CLI | Verify ms | Restart ms | Ops/s | OK |"
        )
        lines.append("| ---: | ---: | ---: | ---: | --- | --- | ---: | ---: | ---: | --- |")
        for r in ax["rounds"]:
            lines.append(
                f"| {r['round']} | {r['rows_inserted_this_round']} | {r['committed_rows']} | "
                f"{r['survived_rows']} | {'ok' if r['last_committed_row_ok'] else 'FAIL'} | "
                f"{'ok' if r['verify_cli_ok'] else 'FAIL'} | {fmt(r['verify_ms'], 1)} | "
                f"{fmt(r['restart_ms'], 1)} | {fmt(r['insert_ops_per_sec'], 1)} | "
                f"{'ok' if r['ok'] else 'FAIL'} |"
            )
        lines.append("")
        lines.append(
            f"Final: {ax['survived_rows_final']}/{ax['committed_rows_total']} committed rows survived "
            f"across {ax['round_count']} SIGKILL/restart cycles."
        )
    lines.append("")

    lines.append("## Limitations")
    lines.append("")
    for item in [
        "SQLite runs embedded via Python's C extension (no IPC); PostgreSQL and AxionDB run over TCP PGWire with a Python stdlib client, so client/IPC/framing overhead is included only for the servers.",
        "Temporary data directories are under `--tmp-root` (tmpfs here). fsync on tmpfs is not a real disk flush; absolute latency/ops numbers are not power-loss durability measurements.",
        "AxionDB Rust LSM matrix results come from `axion-durability-bench` (see docs/durability-benchmarks.md); this script covers SQLite, PostgreSQL, and the axion serve crash loop.",
        "SQLite delete journal mode has no WAL checkpoint workload; PostgreSQL cold reopen/backup and SQLite repair semantics differ. PostgreSQL data on tmpfs is not restarted per mode.",
        "The AxionDB SIGKILL loop validates process-crash recovery (WAL replay) while OS page cache still holds unsynced writes; it does not prove power-loss durability of OnFlush.",
        "Workload sizes are small and bounded; percentiles from small samples are coarse. This is a relative harness, not an authoritative capacity benchmark.",
    ]:
        lines.append(f"- {item}")
    lines.append("")
    lines.append(f"**Overall: {'OK' if report['ok'] else 'FAIL'}**")
    lines.append("")
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=1000)
    parser.add_argument("--batch-size", type=int, default=50)
    parser.add_argument("--txn-rows", type=int, default=20)
    parser.add_argument("--value-bytes", type=int, default=64)
    parser.add_argument("--checkpoint-rounds", type=int, default=12)
    parser.add_argument("--checkpoint-rows", type=int, default=20)
    parser.add_argument("--pg-checkpoint-rounds", type=int, default=5)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--tmp-root", default="/tmp/axion-durability-bench-py")
    parser.add_argument("--json-out", default=None)
    parser.add_argument("--markdown-out", default=None)
    parser.add_argument("--skip-sqlite", action="store_true")
    parser.add_argument("--skip-postgres", action="store_true")
    parser.add_argument("--skip-axion-crash", action="store_true")
    parser.add_argument("--postgres-image", default="postgres:17-alpine")
    parser.add_argument("--pg-start-timeout-secs", type=float, default=30.0)
    parser.add_argument("--axion-bin", default="target/release/axion")
    parser.add_argument("--axion-crash-rounds", type=int, default=3)
    parser.add_argument("--axion-inserts-per-round", type=int, default=25)
    parser.add_argument("--axion-start-timeout-secs", type=float, default=15.0)
    parser.add_argument("--axion-maintenance-ms", type=int, default=1000)
    args = parser.parse_args()

    if args.rows <= 0 or args.batch_size <= 0 or args.txn_rows <= 0 or args.value_bytes < 16:
        print("error: rows/batch-size/txn-rows must be positive and value-bytes >= 16", file=sys.stderr)
        return 2
    if args.checkpoint_rounds <= 0 or args.checkpoint_rows <= 0 or args.pg_checkpoint_rounds <= 0:
        print("error: checkpoint counts must be positive", file=sys.stderr)
        return 2

    tmp_base = Path(args.tmp_root)
    if tmp_base.exists():
        shutil.rmtree(tmp_base)
    tmp_base.mkdir(parents=True)
    run_id = f"{os.getpid()}-{int(time.time())}"
    work_dir = tmp_base / f"run-{run_id}"
    work_dir.mkdir(parents=True)
    json_out = Path(args.json_out) if args.json_out else tmp_base / "durability.json"
    md_out = Path(args.markdown_out) if args.markdown_out else tmp_base / "durability.md"
    report: dict[str, Any] = {}
    try:
        try:
            with open("/proc/loadavg") as fh:
                loadavg = fh.read().strip()
        except OSError:
            loadavg = None
        report = {
            "schema_version": 1,
            "meta": {
                "timestamp": dt.datetime.now(dt.timezone.utc).isoformat(),
                "platform": platform.platform(),
                "python": platform.python_version(),
                "sqlite_version": sqlite3.sqlite_version,
                "cpu_count": os.cpu_count(),
                "loadavg": loadavg,
                "tmp_root": str(tmp_base),
            },
            "config": {
                "rows": args.rows,
                "batch_size": args.batch_size,
                "txn_rows": args.txn_rows,
                "value_bytes": args.value_bytes,
                "checkpoint_rounds": args.checkpoint_rounds,
                "checkpoint_rows": args.checkpoint_rows,
                "pg_checkpoint_rounds": args.pg_checkpoint_rounds,
                "seed": args.seed,
            },
            "sqlite": [] if args.skip_sqlite else run_sqlite_suite(work_dir / "sqlite", args),
            "postgres": run_postgres_suite(work_dir / "postgres", args),
            "axion_crash_loop": run_axion_crash_loop(work_dir / "axion", args),
        }
        sqlite_ok = all(c["ok"] for c in report["sqlite"])
        pg_ok = report["postgres"]["status"] in ("ran", "skipped") and report["postgres"].get("ok", True)
        ax_ok = report["axion_crash_loop"]["status"] in ("ran", "skipped") and report["axion_crash_loop"].get("ok", True)
        report["ok"] = sqlite_ok and pg_ok and ax_ok
        json_out.parent.mkdir(parents=True, exist_ok=True)
        json_out.write_text(json.dumps(report, indent=2) + "\n")
        md = render_markdown(report)
        md_out.write_text(md)
        print(md)
        print(f"wrote {json_out} and {md_out}")
        return 0 if report["ok"] else 1
    finally:
        shutil.rmtree(tmp_base, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
