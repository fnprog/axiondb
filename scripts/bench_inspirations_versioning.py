#!/usr/bin/env python3
"""Benchmark versioned table operations: Dolt vs Axion lakehouse.

Both engines use the same deterministic dataset and operation sequence:
  1. initial load/commit of N rows (schema events(id,grp,val,name))
  2. create 50 branches and 50 tags at the initial snapshot
  3. 50 batch upsert commits (5 existing-row updates + 5 new inserts per commit)
  4. 100 time-travel aggregate queries (COUNT(*), SUM(val)) at the initial snapshot
  5. 100 current-head aggregate queries
  6. 50 branch aggregate reads at a branch frozen at the initial snapshot

Dolt is driven through `dolt sql-server` over the MySQL protocol (pymysql) in a
temporary repository; every timed batch ends with DOLT_COMMIT, and one branch
checkout cycle probe is also measured separately. Axion is driven by the
release `lakehouse_version_bench` binary in-process over `LocalObjectStore`.
Timings are sequential wall-clock measurements and include the client/protocol
(SQL TCP for Dolt) or object-store file I/O (Lakehouse) overhead.

Cross-checks: Python computes the deterministic row checksums; the Lakehouse
binary must report the same initial/final checksums, and Dolt's initial snapshot,
branch, and head rows are fetched and hashed to match.

Usage:
  python3 scripts/bench_inspirations_versioning.py --self-check
  /tmp/opencode/insp-venv/bin/python scripts/bench_inspirations_versioning.py \
      --dolt-bin /tmp/opencode/insp-bench/dolt-linux-amd64/bin/dolt \
      --lakehouse-bin /tmp/opencode/axion-t-benchspecial2/release/lakehouse_version_bench \
      --counts 1000,10000 --json-out /tmp/opencode/insp-versioning.json \
      --markdown-out /tmp/opencode/insp-versioning.md
"""

from __future__ import annotations

import argparse
import datetime as _dt
import json
import math
import platform
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

SEED = 0x243F6A8885A308D3
MASK64 = (1 << 64) - 1
UPDATES = 50
QUERY_REPEATS = 100
BRANCH_REPEATS = 50
TAG_REPEATS = 50
BRANCH_READS = 50
BRANCH_CHECKOUTS = 20
FNV_OFFSET = 0xCBF29CE484222325
FNV_PRIME = 0x00000100000001B3

KNOWN_HASHES = {
    20: ("9761cf849e3e744d", "abe126830198e6a1"),
    1000: ("8adbac98aa8e4070", "fe4bfd72444ce544"),
    10000: ("bb1aadc838ce2f01", "93dd021c33feb7d0"),
}


def splitmix64(x: int) -> int:
    x = (x + 0x9E3779B97F4A7C15) & MASK64
    z = x
    z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) & MASK64
    z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & MASK64
    return (z ^ (z >> 31)) & MASK64


def dataset_row(i: int) -> list[Any]:
    x = splitmix64(SEED ^ i)
    grp = x % 10
    val = (x >> 20) % 1_000_000
    name = f"evt-{i}-{x & 0xFFFF:04x}"
    return [i, grp, val, name]


def dataset(n: int) -> list[list[Any]]:
    return [dataset_row(i) for i in range(1, n + 1)]


def update_batch(n: int, k: int) -> list[list[Any]]:
    rows: list[list[Any]] = []
    for j in range(5):
        i = 1 + ((k * 37 + j * 101) % n)
        row = dataset_row(i)
        row[2] = k * 100 + j
        rows.append(row)
    for j in range(5):
        i = n + (k - 1) * 5 + j + 1
        grp = (k + j) % 10
        val = 500_000 + k * 10 + j
        rows.append([i, grp, val, f"new-{i}"])
    return rows


def expected_final_rows(n: int) -> list[list[Any]]:
    rows = dataset(n)
    for k in range(1, UPDATES + 1):
        for j in range(5):
            i = 1 + ((k * 37 + j * 101) % n)
            row = dataset_row(i)
            row[2] = k * 100 + j
            rows[i - 1] = row
        for j in range(5):
            i = n + (k - 1) * 5 + j + 1
            grp = (k + j) % 10
            val = 500_000 + k * 10 + j
            rows.append([i, grp, val, f"new-{i}"])
    return rows


def fnv_rows(rows: list[list[Any]]) -> str:
    h = FNV_OFFSET
    for row in rows:
        for value in row:
            if isinstance(value, int):
                data = value.to_bytes(8, "little", signed=True)
            else:
                data = str(value).encode("utf-8")
            for byte in data:
                h ^= byte
                h = (h * FNV_PRIME) & MASK64
    return f"{h:016x}"


def rows_stats(rows: list[list[Any]]) -> tuple[int, int, str]:
    return len(rows), sum(int(r[2]) for r in rows), fnv_rows(rows)


def percentile_nearest_rank(sorted_values: list[float], pct: float) -> float:
    if not sorted_values:
        raise ValueError("no latency samples")
    rank = max(1, math.ceil((pct / 100.0) * len(sorted_values)))
    return sorted_values[min(rank, len(sorted_values)) - 1]


def summarize(latencies_ms: list[float]) -> dict[str, Any]:
    if not latencies_ms:
        return {"ops": 0, "total_ms": 0.0, "ops_per_sec": None, "latency_ms": {}}
    ordered = sorted(latencies_ms)
    total = sum(ordered)
    return {
        "ops": len(ordered),
        "total_ms": round(total, 6),
        "ops_per_sec": round(len(ordered) / (total / 1000.0), 2) if total > 0 else None,
        "latency_ms": {
            "p50": round(percentile_nearest_rank(ordered, 50), 6),
            "p95": round(percentile_nearest_rank(ordered, 95), 6),
            "p99": round(percentile_nearest_rank(ordered, 99), 6),
            "min": round(ordered[0], 6),
            "max": round(ordered[-1], 6),
        },
        "percentile_method": "nearest-rank",
    }


def timed(fn) -> tuple[Any, float]:
    start = time.perf_counter()
    out = fn()
    return out, (time.perf_counter() - start) * 1000.0


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def wait_tcp(host: str, port: int, timeout_s: float = 15.0) -> None:
    deadline = time.time() + timeout_s
    last_err: Exception | None = None
    while time.time() < deadline:
        try:
            with socket.create_connection((host, port), timeout=0.5):
                return
        except OSError as exc:
            last_err = exc
            time.sleep(0.05)
    raise RuntimeError(f"server did not open {host}:{port}: {last_err}")


class DoltServer:
    def __init__(self, dolt_bin: str, work_root: Path):
        self.dolt_bin = dolt_bin
        self.work_root = work_root
        self.proc: subprocess.Popen[str] | None = None
        self.log_handle = None
        self.repo_dir: Path | None = None
        self.port = free_port()
        self.database = "benchdb"

    def __enter__(self) -> "DoltServer":
        self.repo_dir = self.work_root / self.database
        self.repo_dir.mkdir(parents=True, exist_ok=True)
        subprocess.run(
            [self.dolt_bin, "init", "--name", "bench", "--email", "bench@example.com"],
            cwd=self.repo_dir,
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.STDOUT,
        )
        self.log_path = self.work_root / "dolt-server.log"
        self.log_handle = self.log_path.open("w", encoding="utf-8")
        self.proc = subprocess.Popen(
            [
                self.dolt_bin,
                "sql-server",
                "--host",
                "127.0.0.1",
                "--port",
                str(self.port),
            ],
            cwd=self.repo_dir,
            stdout=self.log_handle,
            stderr=subprocess.STDOUT,
            text=True,
        )
        try:
            wait_tcp("127.0.0.1", self.port)
            # Wait until MySQL protocol accepts a query.
            deadline = time.time() + 15.0
            last_err: Exception | None = None
            while time.time() < deadline:
                try:
                    import pymysql

                    conn = pymysql.connect(
                        host="127.0.0.1",
                        port=self.port,
                        user="root",
                        password="",
                        database=self.database,
                        connect_timeout=2,
                    )
                    conn.close()
                    return self
                except Exception as exc:  # noqa: BLE001
                    last_err = exc
                    if self.proc.poll() is not None:
                        break
                    time.sleep(0.05)
            log = self.log_path.read_text(encoding="utf-8", errors="replace")[-2000:]
            raise RuntimeError(f"dolt sql-server did not become ready: {last_err}\n{log}")
        except Exception:
            self.__exit__(None, None, None)
            raise

    def __exit__(self, exc_type, exc, tb) -> None:
        if self.proc is not None:
            if self.proc.poll() is None:
                self.proc.terminate()
                try:
                    self.proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    self.proc.kill()
                    self.proc.wait(timeout=5)
            self.proc = None
        if self.log_handle is not None:
            self.log_handle.close()
            self.log_handle = None


def connect_dolt(port: int, database: str):
    import pymysql

    return pymysql.connect(
        host="127.0.0.1",
        port=port,
        user="root",
        password="",
        database=database,
        autocommit=False,
        charset="utf8mb4",
    )


def fetch_one(cur, sql: str, params: tuple[Any, ...] = ()):
    cur.execute(sql, params)
    return cur.fetchone()


def fetch_rows(cur, sql: str) -> list[list[Any]]:
    cur.execute(sql)
    return [
        [int(row[0]), int(row[1]), int(row[2]), str(row[3])]
        for row in cur.fetchall()
    ]


def run_dolt(n: int, dolt_bin: str) -> dict[str, Any]:
    import pymysql  # noqa: F401

    initial_rows = dataset(n)
    initial_count, initial_sum, initial_hash = rows_stats(initial_rows)
    final_rows = expected_final_rows(n)
    final_count, final_sum, final_hash = rows_stats(final_rows)

    with tempfile.TemporaryDirectory(prefix=f"axion-dolt-versioning-{n}-") as tmp:
        with DoltServer(dolt_bin, Path(tmp)) as server:
            conn = connect_dolt(server.port, server.database)
            try:
                cur = conn.cursor()
                cur.execute(
                    "CREATE TABLE events ("
                    "id INT PRIMARY KEY, grp INT, val INT, name TEXT)"
                )
                conn.commit()

                def load_initial() -> str:
                    cur.execute("START TRANSACTION")
                    batch_size = 1000
                    for start in range(0, n, batch_size):
                        batch = initial_rows[start : start + batch_size]
                        placeholders = ",".join(["(%s,%s,%s,%s)"] * len(batch))
                        params: list[Any] = []
                        for row in batch:
                            params.extend(row)
                        cur.execute(
                            f"INSERT INTO events (id,grp,val,name) VALUES {placeholders}",
                            params,
                        )
                    cur.execute("CALL DOLT_ADD('events')")
                    cur.fetchall()
                    cur.execute("CALL DOLT_COMMIT('-m','initial-load')")
                    commit_hash = str(cur.fetchone()[0])
                    conn.commit()
                    return commit_hash

                initial_hash_commit, initial_load_ms = timed(load_initial)

                branch_ms: list[float] = []
                for k in range(BRANCH_REPEATS):
                    name = f"b{k}"
                    _, ms = timed(
                        lambda name=name: (
                            cur.execute("CALL DOLT_BRANCH(%s)", (name,)),
                            cur.fetchall(),
                        )
                    )
                    branch_ms.append(ms)
                tag_ms: list[float] = []
                for k in range(TAG_REPEATS):
                    name = f"t{k}"
                    _, ms = timed(
                        lambda name=name: (
                            cur.execute("CALL DOLT_TAG(%s)", (name,)),
                            cur.fetchall(),
                        )
                    )
                    tag_ms.append(ms)

                batch_ms: list[float] = []
                for k in range(1, UPDATES + 1):
                    rows = update_batch(n, k)
                    placeholders = ",".join(["(%s,%s,%s,%s)"] * len(rows))
                    params: list[Any] = []
                    for row in rows:
                        params.extend(row)
                    sql = (
                        f"INSERT INTO events (id,grp,val,name) VALUES {placeholders} "
                        "ON DUPLICATE KEY UPDATE grp=VALUES(grp), val=VALUES(val), name=VALUES(name)"
                    )

                    def one_batch(k=k, sql=sql, params=params) -> str:
                        cur.execute("START TRANSACTION")
                        cur.execute(sql, params)
                        cur.execute("CALL DOLT_COMMIT('-am', %s)", (f"upd-{k}",))
                        commit = cur.fetchone()
                        conn.commit()
                        if not commit or not commit[0]:
                            raise RuntimeError(f"DOLT_COMMIT returned no hash for batch {k}")
                        return str(commit[0])

                    _, ms = timed(one_batch)
                    batch_ms.append(ms)

                # Verification fetches (untimed): initial snapshot, branch, head.
                fetched_initial = fetch_rows(
                    cur,
                    f"SELECT id,grp,val,name FROM events AS OF '{initial_hash_commit}' ORDER BY id",
                )
                init_stats = rows_stats(fetched_initial)
                if init_stats != (initial_count, initial_sum, initial_hash):
                    raise RuntimeError(
                        f"Dolt initial snapshot checksum mismatch: {init_stats} != "
                        f"{(initial_count, initial_sum, initial_hash)}"
                    )
                fetched_branch = fetch_rows(
                    cur, "SELECT id,grp,val,name FROM events AS OF 'b0' ORDER BY id"
                )
                if rows_stats(fetched_branch) != init_stats:
                    raise RuntimeError("Dolt branch b0 checksum mismatch")
                fetched_final = fetch_rows(
                    cur, "SELECT id,grp,val,name FROM events ORDER BY id"
                )
                fin_stats = rows_stats(fetched_final)
                if fin_stats != (final_count, final_sum, final_hash):
                    raise RuntimeError(
                        f"Dolt final checksum mismatch: {fin_stats} != "
                        f"{(final_count, final_sum, final_hash)}"
                    )

                time_travel_ms: list[float] = []
                for _ in range(QUERY_REPEATS):
                    row, ms = timed(
                        lambda: fetch_one(
                            cur,
                            "SELECT COUNT(*), SUM(val) FROM events AS OF %s",
                            (initial_hash_commit,),
                        )
                    )
                    if (int(row[0]), int(row[1])) != (initial_count, initial_sum):
                        raise RuntimeError("Dolt time-travel aggregate mismatch")
                    time_travel_ms.append(ms)

                head_ms: list[float] = []
                for _ in range(QUERY_REPEATS):
                    row, ms = timed(
                        lambda: fetch_one(
                            cur, "SELECT COUNT(*), SUM(val) FROM events"
                        )
                    )
                    if (int(row[0]), int(row[1])) != (final_count, final_sum):
                        raise RuntimeError("Dolt head aggregate mismatch")
                    head_ms.append(ms)

                # Branch checkout cycles (b0 <-> main), ending on main.
                checkout_ms: list[float] = []
                for i in range(BRANCH_CHECKOUTS):
                    target = "b0" if i % 2 == 0 else "main"
                    _, ms = timed(
                        lambda target=target: (
                            cur.execute("CALL DOLT_CHECKOUT(%s)", (target,)),
                            cur.fetchall(),
                        )
                    )
                    checkout_ms.append(ms)
                # Branch read queries on checked-out b0, then return to main.
                cur.execute("CALL DOLT_CHECKOUT('b0')")
                cur.fetchall()
                branch_read_ms: list[float] = []
                for _ in range(BRANCH_READS):
                    row, ms = timed(
                        lambda: fetch_one(
                            cur, "SELECT COUNT(*), SUM(val) FROM events"
                        )
                    )
                    if (int(row[0]), int(row[1])) != (initial_count, initial_sum):
                        raise RuntimeError("Dolt branch aggregate mismatch")
                    branch_read_ms.append(ms)
                cur.execute("CALL DOLT_CHECKOUT('main')")
                cur.fetchall()
                head_check = fetch_one(cur, "SELECT COUNT(*), SUM(val) FROM events")
                if (int(head_check[0]), int(head_check[1])) != (final_count, final_sum):
                    raise RuntimeError("Dolt head aggregate mismatch after returning to main")

                cur.execute("SELECT COUNT(*) FROM dolt_log")
                log_count = int(cur.fetchone()[0])

                return {
                    "engine": "dolt",
                    "n": n,
                    "operations": {
                        "initial_load_commit": summarize([initial_load_ms]),
                        "branch_create": summarize(branch_ms),
                        "tag_create": summarize(tag_ms),
                        "batch_update_commit": summarize(batch_ms),
                        "time_travel_query_initial": summarize(time_travel_ms),
                        "head_query": summarize(head_ms),
                        "branch_read": summarize(branch_read_ms),
                        "branch_checkout": summarize(checkout_ms),
                    },
                    "verify": {
                        "ok": True,
                        "initial_count": initial_count,
                        "initial_sum": initial_sum,
                        "initial_hash": initial_hash,
                        "final_count": final_count,
                        "final_sum": final_sum,
                        "final_hash": final_hash,
                        "initial_commit_hash": initial_hash_commit,
                        "dolt_log_rows": log_count,
                        "fetched_initial_matches": True,
                        "fetched_branch_matches": True,
                        "fetched_final_matches": True,
                    },
                }
            finally:
                conn.close()


def run_lakehouse(n: int, bin_path: str) -> dict[str, Any]:
    proc = subprocess.run(
        [bin_path, "--n", str(n)],
        check=False,
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            f"lakehouse_version_bench failed (rc={proc.returncode}): {proc.stderr.strip()}"
        )
    try:
        return json.loads(proc.stdout)
    except json.JSONDecodeError as exc:
        raise RuntimeError(f"invalid JSON from lakehouse bench: {exc}\n{proc.stdout[:500]}")


def run_one(n: int, dolt_bin: str, lakehouse_bin: str) -> dict[str, Any]:
    expected_count, expected_sum, expected_final_hash = rows_stats(expected_final_rows(n))
    initial_count, initial_sum, initial_hash = rows_stats(dataset(n))
    lake = run_lakehouse(n, lakehouse_bin)
    dolt = run_dolt(n, dolt_bin)
    lv = lake["verify"]
    dv = dolt["verify"]
    checks = {
        "dataset_initial_hash_matches": lv["initial_hash"] == initial_hash
        and dv["initial_hash"] == initial_hash,
        "dataset_final_hash_matches": lv["final_hash"] == expected_final_hash
        and dv["final_hash"] == expected_final_hash,
        "counts_match": lv["initial_count"] == initial_count
        and dv["initial_count"] == initial_count
        and lv["final_count"] == expected_count
        and dv["final_count"] == expected_count,
        "sums_match": lv["initial_sum"] == initial_sum
        and dv["initial_sum"] == initial_sum
        and lv["final_sum"] == expected_sum
        and dv["final_sum"] == expected_sum,
    }
    if not all(checks.values()):
        raise RuntimeError(f"cross-engine verification failed: {checks}")
    return {
        "n": n,
        "lakehouse": lake,
        "dolt": dolt,
        "cross_check": {"ok": True, **checks},
        "expected": {
            "initial_count": initial_count,
            "initial_sum": initial_sum,
            "initial_hash": initial_hash,
            "final_count": expected_count,
            "final_sum": expected_sum,
            "final_hash": expected_final_hash,
        },
    }


def render_markdown(payload: dict[str, Any]) -> str:
    lines = [
        "# Inspiration benchmark: versioning (Dolt vs Axion lakehouse)",
        "",
        "| N | Engine | Operation | Ops/s | p50 (ms) | p95 (ms) | p99 (ms) | Verify |",
        "| ---: | --- | --- | ---: | ---: | ---: | ---: | --- |",
    ]
    order = [
        "initial_load_commit",
        "branch_create",
        "tag_create",
        "batch_update_commit",
        "time_travel_query_initial",
        "head_query",
        "branch_read",
        "branch_checkout",
    ]
    for run in payload["runs"]:
        n = run["n"]
        for engine in ("dolt", "lakehouse"):
            ops = run[engine]["operations"]
            verify = "OK" if run[engine]["verify"]["ok"] else "FAIL"
            for name in order:
                if name not in ops:
                    continue
                s = ops[name]
                if "latency_ms" in s:
                    lat = s["latency_ms"]
                else:
                    lat = {"p50": s["p50_ms"], "p95": s["p95_ms"], "p99": s["p99_ms"]}
                ops_s = s["ops_per_sec"]
                lines.append(
                    f"| {n} | {engine} | {name} | "
                    f"{ops_s if ops_s is not None else 'n/a'} | "
                    f"{lat.get('p50', 0):.4f} | {lat.get('p95', 0):.4f} | "
                    f"{lat.get('p99', 0):.4f} | {verify} |"
                )
    lines.append("")
    return "\n".join(lines)


def self_check() -> int:
    for n, (init_hash, final_hash) in KNOWN_HASHES.items():
        rows = dataset(n)
        ic, isum, ih = rows_stats(rows)
        final = expected_final_rows(n)
        fc, fsum, fh = rows_stats(final)
        assert ih == init_hash, (n, ih, init_hash)
        assert fh == final_hash, (n, fh, final_hash)
        assert ic == n and fc == n + UPDATES * 5
        assert isum > 0 and fsum > 0
        assert update_batch(n, 1)[0][0] == 1 + ((37 + 0) % n)
    first = dataset(1)[0]
    assert first == [1, first[1], first[2], first[3]]
    assert summarize([1.0, 2.0, 3.0, 4.0])["ops_per_sec"] == 400.0
    assert percentile_nearest_rank([1.0, 2.0, 3.0, 4.0], 95) == 4.0
    print("self-check: OK")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Benchmark Dolt versioning vs Axion lakehouse versioning."
    )
    parser.add_argument("--counts", type=lambda s: [int(x) for x in s.split(",") if x], default=[1000, 10000])
    parser.add_argument("--dolt-bin", default="dolt")
    parser.add_argument("--lakehouse-bin", default="lakehouse_version_bench")
    parser.add_argument("--json-out", default=None)
    parser.add_argument("--markdown-out", default=None)
    parser.add_argument("--self-check", action="store_true")
    args = parser.parse_args(argv)
    if args.self_check:
        return self_check()
    dolt_bin = shutil.which(args.dolt_bin) or args.dolt_bin
    lake_bin = shutil.which(args.lakehouse_bin) or args.lakehouse_bin
    if not Path(dolt_bin).exists():
        raise RuntimeError(f"dolt binary not found: {args.dolt_bin}")
    if not Path(lake_bin).exists():
        raise RuntimeError(f"lakehouse bench binary not found: {args.lakehouse_bin}")
    runs = []
    for n in args.counts:
        runs.append(run_one(n, dolt_bin, lake_bin))
    payload: dict[str, Any] = {
        "schema_version": 1,
        "generated_at_utc": _dt.datetime.now(_dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "environment": {
            "python": sys.version.split()[0],
            "platform": platform.platform(),
            "dolt": {"binary": dolt_bin, "mode": "dolt sql-server over MySQL protocol (pymysql), temp repo"},
            "axion-lakehouse": {
                "binary": lake_bin,
                "mode": "in-process release Rust lakehouse_version_bench over LocalObjectStore",
            },
        },
        "parameters": {
            "counts": args.counts,
            "seed": SEED,
            "updates": UPDATES,
            "update_batch_rows": 10,
            "query_repeats": QUERY_REPEATS,
            "branch_creates": BRANCH_REPEATS,
            "tag_creates": TAG_REPEATS,
            "branch_reads": BRANCH_READS,
            "branch_checkouts": BRANCH_CHECKOUTS,
        },
        "runs": runs,
        "notes": [
            "Dolt is a MySQL-protocol SQL server with transactional SQL and working-set/DOLT_COMMIT staging; Axion lakehouse is an in-process object-store columnar API with immutable segments, manifests, and branch-ref CAS.",
            "Every Dolt batch commit and the initial load are measured end-to-end through pymysql including network/SQL parsing/transaction handling; Axion lakehouse timings include LocalObjectStore file I/O but not a SQL layer.",
            "Lakehouse branch read resolves a branch ref on a frozen snapshot; Dolt branch read is a query after an explicit DOLT_CHECKOUT. Dolt branch_checkout is reported separately; lakehouse has no mutable checkout state.",
            "Lakehouse upsert replaces by primary key matching Dolt INSERT ... ON DUPLICATE KEY UPDATE; both append immutable segments/commits and neither engine ran compaction during this benchmark.",
            "Sequential local wall-clock measurements on a temporary directory (/tmp is tmpfs on the test host); not a durability or concurrency comparison.",
        ],
    }
    markdown = render_markdown(payload)
    if args.json_out:
        Path(args.json_out).write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    if args.markdown_out:
        Path(args.markdown_out).write_text(markdown, encoding="utf-8")
    sys.stdout.write(markdown)
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (RuntimeError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        raise SystemExit(1)
