#!/usr/bin/env python3
"""Benchmark Axion local-first sync primitives with the release `sync_bench` binary.

Runs `sync_bench` sequentially for each requested row count (default 1000,10000).
The Rust binary uses `axion-sync`'s `SyncAuthority` and `Replica` in-process over
an `OsEnv` temporary store and encodes/decodes every message through the
`axion-sync` binary wire codec:

- initial snapshot pull (`Read` -> `Rows`/`Settled` -> replica apply)
- single-row local commit push + authority fate/rows reply + replica apply
- 10-patch batch commit push + fate/rows reply
- query subscription initial snapshot (filter grp == 0)
- authority commit + query subscription delta sync (one new grp=0 row)
- incremental snapshot pull after ten commits
- local query evaluation over cached query rows

Outputs JSON/Markdown summaries with latency percentiles, ops/s, and wire byte
volumes. Verification checks counts/sums and query membership in the Rust binary;
this script additionally checks the reported verify fields before emitting results.

Mono/Replicache/Zero are client/server sync frameworks requiring an application
schema, server query/mutator endpoints, and client runtime; they are documented
separately in docs/inspiration-benchmarks.md rather than fabricated here.

Usage:
  python3 scripts/bench_inspirations_sync.py --self-check
  /tmp/opencode/insp-venv/bin/python scripts/bench_inspirations_sync.py \
      --sync-bench-bin /tmp/opencode/axion-t-benchspecial2/release/sync_bench \
      --counts 1000,10000 --json-out /tmp/opencode/insp-sync.json \
      --markdown-out /tmp/opencode/insp-sync.md
"""

from __future__ import annotations

import argparse
import datetime as _dt
import json
import math
import platform
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any

SEED = 0x243F6A8885A308D3
MASK64 = (1 << 64) - 1
DELTA_OPS = 50
PULL_OPS = 30
BATCH_OPS = 30
PUSH_OPS = 50


def splitmix64(x: int) -> int:
    x = (x + 0x9E3779B97F4A7C15) & MASK64
    z = x
    z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) & MASK64
    z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & MASK64
    return (z ^ (z >> 31)) & MASK64


def row_grp_val(i: int) -> tuple[int, int]:
    x = splitmix64(SEED ^ i)
    return x % 10, (x >> 20) % 1_000_000


def percentile_nearest_rank(sorted_values: list[float], pct: float) -> float:
    if not sorted_values:
        raise ValueError("no latency samples")
    rank = max(1, math.ceil((pct / 100.0) * len(sorted_values)))
    return sorted_values[min(rank, len(sorted_values)) - 1]


def summarize(latencies_ms: list[float]) -> dict[str, Any]:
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
        },
    }


def validate_run(run: dict[str, Any], n: int) -> None:
    v = run.get("verify", {})
    if not v.get("ok"):
        raise RuntimeError(f"sync_bench verify not ok for n={n}: {v}")
    if v.get("initial_rows") != n or v.get("snapshot_count") != n:
        raise RuntimeError(f"snapshot count mismatch for n={n}: {v}")
    expected_sum = sum(row_grp_val(i)[1] for i in range(1, n + 1))
    if v.get("snapshot_sum") != expected_sum:
        raise RuntimeError(
            f"snapshot sum mismatch for n={n}: {v.get('snapshot_sum')} != {expected_sum}"
        )
    expected_grp0 = sum(1 for i in range(1, n + 1) if row_grp_val(i)[0] == 0)
    if v.get("query_grp0_initial_members") != expected_grp0:
        raise RuntimeError(
            f"initial grp0 members mismatch for n={n}: "
            f"{v.get('query_grp0_initial_members')} != {expected_grp0}"
        )
    if v.get("query_grp0_after_delta") != expected_grp0 + DELTA_OPS:
        raise RuntimeError(f"grp0 delta count mismatch for n={n}: {v}")
    if v.get("incremental_pull_final_rows") != n + DELTA_OPS + BATCH_OPS * 10 + PULL_OPS * 10:
        raise RuntimeError(f"incremental pull final row mismatch for n={n}: {v}")
    if v.get("push_ops_confirmed") != PUSH_OPS or v.get("batch_ops_confirmed") != BATCH_OPS:
        raise RuntimeError(f"confirmed push/batch count mismatch for n={n}: {v}")
    if v.get("query_delta_avg_rows_returned") != 1.0:
        raise RuntimeError(f"delta rows per sync mismatch for n={n}: {v}")
    ops = run.get("operations", {})
    for name in (
        "snapshot_pull",
        "commit_push_fate",
        "batch10_push_fate",
        "query_subscribe_initial",
        "authority_commit",
        "query_delta_sync",
        "incremental_pull10",
        "local_query_eval",
    ):
        if name not in ops:
            raise RuntimeError(f"missing operation {name}")
        if not ops[name].get("ops"):
            raise RuntimeError(f"no samples for {name}")
    bytes_ = run.get("bytes", {})
    if bytes_.get("snapshot_pull_request", {}).get("avg_bytes", 0) <= 0:
        raise RuntimeError("missing snapshot request byte accounting")
    if bytes_.get("snapshot_pull_reply", {}).get("avg_bytes", 0) <= 0:
        raise RuntimeError("missing snapshot reply byte accounting")


def run_one(n: int, bin_path: str) -> dict[str, Any]:
    proc = subprocess.run(
        [bin_path, "--n", str(n)],
        check=False,
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            f"sync_bench failed (rc={proc.returncode}): {proc.stderr.strip()}"
        )
    try:
        run = json.loads(proc.stdout)
    except json.JSONDecodeError as exc:
        raise RuntimeError(f"invalid JSON from sync_bench: {exc}\n{proc.stdout[:400]}")
    validate_run(run, n)
    return run


def render_markdown(payload: dict[str, Any]) -> str:
    lines = [
        "# Inspiration benchmark: Axion local-first sync (`axion-sync`)",
        "",
        "| N | Operation | Ops/s | p50 (ms) | p95 (ms) | p99 (ms) | Avg request bytes | Avg reply bytes | Verify |",
        "| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |",
    ]
    byte_key = {
        "snapshot_pull": ("snapshot_pull_request", "snapshot_pull_reply"),
        "commit_push_fate": ("commit_push_request", "commit_push_reply"),
        "batch10_push_fate": ("batch10_push_request", "batch10_push_reply"),
        "query_subscribe_initial": ("query_initial_request", "query_initial_reply"),
        "authority_commit": ("delta_commit_request", "delta_commit_reply"),
        "query_delta_sync": ("query_delta_request", "query_delta_reply"),
        "incremental_pull10": ("incremental_pull_request", "incremental_pull_reply"),
        "local_query_eval": (None, None),
    }
    order = [
        "snapshot_pull",
        "commit_push_fate",
        "batch10_push_fate",
        "query_subscribe_initial",
        "authority_commit",
        "query_delta_sync",
        "incremental_pull10",
        "local_query_eval",
    ]
    for run in payload["runs"]:
        n = run["n"]
        for name in order:
            s = run["operations"][name]
            req_key, rep_key = byte_key[name]
            req = (
                f"{run['bytes'][req_key]['avg_bytes']:.1f}" if req_key else "n/a"
            )
            rep = (
                f"{run['bytes'][rep_key]['avg_bytes']:.1f}" if rep_key else "n/a"
            )
            lines.append(
                f"| {n} | {name} | {s['ops_per_sec']} | {s['p50_ms']:.4f} | "
                f"{s['p95_ms']:.4f} | {s['p99_ms']:.4f} | {req} | {rep} | OK |"
            )
    lines.append("")
    return "\n".join(lines)


def self_check() -> int:
    assert splitmix64(0) == 0xE220A8397B1DCDAF
    assert row_grp_val(1) == (row_grp_val(1)[0], row_grp_val(1)[1])
    n = 1000
    total_sum = sum(row_grp_val(i)[1] for i in range(1, n + 1))
    grp0 = sum(1 for i in range(1, n + 1) if row_grp_val(i)[0] == 0)
    assert total_sum == 478661181
    assert grp0 == 93
    assert summarize([1.0, 2.0, 3.0, 4.0])["ops_per_sec"] == 400.0
    assert percentile_nearest_rank([1.0, 2.0, 3.0, 4.0], 95) == 4.0
    print("self-check: OK")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Benchmark Axion local-first sync primitives (axion-sync)."
    )
    parser.add_argument("--counts", type=lambda s: [int(x) for x in s.split(",") if x], default=[1000, 10000])
    parser.add_argument("--sync-bench-bin", default="sync_bench")
    parser.add_argument("--json-out", default=None)
    parser.add_argument("--markdown-out", default=None)
    parser.add_argument("--self-check", action="store_true")
    args = parser.parse_args(argv)
    if args.self_check:
        return self_check()
    bin_path = shutil.which(args.sync_bench_bin) or args.sync_bench_bin
    if not Path(bin_path).exists():
        raise RuntimeError(f"sync_bench binary not found: {args.sync_bench_bin}")
    runs = [run_one(n, bin_path) for n in args.counts]
    payload: dict[str, Any] = {
        "schema_version": 1,
        "generated_at_utc": _dt.datetime.now(_dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "environment": {
            "python": sys.version.split()[0],
            "platform": platform.platform(),
            "axion-sync": {
                "binary": bin_path,
                "mode": "in-process release Rust sync_bench over axion-sync SyncAuthority/Replica on OsEnv, all messages through binary wire codec",
            },
        },
        "parameters": {
            "counts": args.counts,
            "seed": SEED,
            "push_ops": PUSH_OPS,
            "batch_ops": BATCH_OPS,
            "batch_patches": 10,
            "delta_ops": DELTA_OPS,
            "pull_ops": PULL_OPS,
            "pull_patches": 10,
        },
        "runs": runs,
        "notes": [
            "Axion sync benchmark is in-process and single-threaded over OsEnv; it measures local commit durability, wire codec, authority state machine, replica apply, and local storage persistence without TCP/HTTP/WebSocket stack overhead.",
            "Query subscribe/delta operations currently evaluate query shapes by scanning authority history/current rows; delta latency therefore grows with N (visible at 10000 rows).",
            "Local query evaluation scans the replica's cached confirmed rows plus pending patches; for the query benchmark that cache contains only the grp==0 query result set plus delta rows, not all N rows.",
            "No concurrency, multi-client fanout, network reordering/loss, or long-running soak was benchmarked; see docs/inspiration-benchmarks.md for caveats and the separate Zero/Mono/Replicache status.",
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
