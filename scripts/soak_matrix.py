#!/usr/bin/env python3
"""Bounded sequential multi-client soak matrix around the release axion-loadtest binary.

Runs (client count x workload) profiles one at a time against fresh embedded servers,
captures raw JSON reports plus a consolidated JSON/Markdown summary, and exits non-zero
if any run is not ok, fails invariants, or reports unexpected errors. Only Python stdlib.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import platform
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

DEFAULT_WORKLOADS = [
    "mixed",
    "read-only",
    "aggregate",
    "transaction-contention",
    "insert-only",
]


def parse_csv_ints(raw: str) -> list[int]:
    out = []
    for part in raw.split(","):
        part = part.strip()
        if not part:
            continue
        value = int(part)
        if value <= 0:
            raise ValueError(f"clients must be positive: {raw}")
        out.append(value)
    if not out:
        raise ValueError("no client counts supplied")
    return out


def parse_csv(raw: str) -> list[str]:
    out = [part.strip() for part in raw.split(",") if part.strip()]
    if not out:
        raise ValueError("empty list")
    return out


def load_summary(report: dict[str, Any], returncode: int, log_path: Path, argv: list[str]) -> dict[str, Any]:
    ops = report.get("ops", [])
    latencies = []
    for op in ops:
        lat = op.get("latency_ns", {})
        latencies.append(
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
    return {
        "workload": report.get("workload"),
        "clients": report.get("clients"),
        "returncode": returncode,
        "ok": bool(report.get("ok")) and returncode == 0,
        "invariants_ok": bool(inv.get("invariants_ok")),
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
        "rss_kb": report.get("rss_kb"),
        "peak_rss_kb": report.get("peak_rss_kb"),
        "ops": latencies,
        "report_path": str(log_path.with_suffix(".json")),
    }


def fmt(value: Any, decimals: int = 1) -> str:
    if value is None:
        return "-"
    if isinstance(value, float):
        return f"{value:,.{decimals}f}"
    if isinstance(value, int):
        return f"{value:,}"
    return str(value)


def render_markdown(summary: dict[str, Any]) -> str:
    lines: list[str] = []
    meta = summary["meta"]
    lines.append("# AxionDB multi-client soak matrix")
    lines.append("")
    lines.append(
        f"Host: {meta['platform']} | CPUs: {meta['cpu_count']} | Load: {meta['loadavg']} | "
        f"UTC: {meta['timestamp']}"
    )
    lines.append("")
    lines.append(
        f"Profiles: {len(summary['runs'])} sequential embedded runs; "
        f"read_pct={summary['config']['read_pct']}, rows_prewarm={summary['config']['rows_prewarm']}, "
        f"seed={summary['config']['seed']}."
    )
    lines.append("")
    lines.append("## Run summary")
    lines.append("")
    lines.append(
        "| Workload | Clients | Ops/s | Total ops | OK | Failed | Transport err | "
        "Retried conflicts | Errors by SQLSTATE | RSS MB | Peak RSS MB | Invariants | Run ms |"
    )
    lines.append("| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | ---: | ---: | --- | ---: |")
    for run in summary["runs"]:
        rss_mb = f"{run['rss_kb'] / 1024.0:.1f}" if run.get("rss_kb") is not None else "-"
        peak_mb = (
            f"{run['peak_rss_kb'] / 1024.0:.1f}" if run.get("peak_rss_kb") is not None else "-"
        )
        lines.append(
            f"| {run['workload']} | {run['clients']} | {fmt(run['ops_per_sec'])} | "
            f"{fmt(run['total_ops'])} | {fmt(run['successful_ops'])} | {fmt(run['failed_ops'])} | "
            f"{fmt(run['transport_errors'])} | {run['retried_conflicts_by_sqlstate'] or '{}'} | "
            f"{run['errors_by_sqlstate'] or '{}'} | {rss_mb} | {peak_mb} | "
            f"{'ok' if run['invariants_ok'] else 'FAIL'} | {fmt(run['run_ms'], 1)} |"
        )
    lines.append("")
    lines.append("## Per-operation latency")
    lines.append("")
    lines.append(
        "| Workload | Clients | Op | Attempts | Ops/s | p50 ms | p95 ms | p99 ms | p99.9 ms | Max ms |"
    )
    lines.append("| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
    for run in summary["runs"]:
        for op in run["ops"]:
            lines.append(
                f"| {run['workload']} | {run['clients']} | {op['op']} | {fmt(op['attempts'])} | "
                f"{fmt(op['ops_per_sec'])} | {fmt(op['p50_ms'], 3)} | {fmt(op['p95_ms'], 3)} | "
                f"{fmt(op['p99_ms'], 3)} | {fmt(op['p99_9_ms'], 3)} | {fmt(op['max_ms'], 3)} |"
            )
    lines.append("")
    lines.append("## Scaling (aggregate ops/s relative to smallest client count)")
    lines.append("")
    lines.append("| Workload | " + " | ".join(f"{c} clients" for c in summary["config"]["clients"]) + " |")
    lines.append("| --- | " + " | ".join("---:" for _ in summary["config"]["clients"]) + " |")
    for workload, rows in summary["scaling"].items():
        cells = []
        for c in summary["config"]["clients"]:
            row = rows.get(str(c))
            if row is None:
                cells.append("-")
            else:
                ratio = row.get("ratio_to_base")
                ratio_s = f" ({ratio:.2f}x)" if ratio is not None else ""
                cells.append(f"{row['ops_per_sec']:.1f}{ratio_s}")
        lines.append(f"| {workload} | " + " | ".join(cells) + " |")
    lines.append("")
    lines.append(
        "**Limitations:** embedded single-node runs are sequential and wall-clock/host-load dependent; "
        "percentiles are conservative log-linear histogram bucket bounds; latency includes client "
        "PGWire framing/TCP loopback overhead; `transaction-contention` intentionally reports retried "
        "40001 conflicts. This is a bounded soak/regression matrix, not a production capacity benchmark."
    )
    lines.append("")
    lines.append(f"**Overall: {'OK' if summary['ok'] else 'FAIL'}**")
    lines.append("")
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", default="target/release/axion-loadtest")
    parser.add_argument("--clients", default="1,4,8,16")
    parser.add_argument("--workloads", default=",".join(DEFAULT_WORKLOADS))
    parser.add_argument("--ops-per-client", type=int, default=500)
    parser.add_argument("--duration-secs", type=int, default=None)
    parser.add_argument("--rows-prewarm", type=int, default=1000)
    parser.add_argument("--read-pct", type=int, default=70)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--out-dir", default="/tmp/opencode/soak-matrix")
    parser.add_argument("--json-out", default=None)
    parser.add_argument("--markdown-out", default=None)
    parser.add_argument("--timeout-secs", type=int, default=180)
    args = parser.parse_args()

    clients = parse_csv_ints(args.clients)
    workloads = parse_csv(args.workloads)
    bin_path = Path(args.bin).resolve()
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    json_out = Path(args.json_out) if args.json_out else out_dir / "soak-matrix.json"
    md_out = Path(args.markdown_out) if args.markdown_out else out_dir / "soak-matrix.md"
    if not bin_path.is_file():
        print(f"error: axion-loadtest binary not found: {bin_path}", file=sys.stderr)
        return 2

    runs: list[dict[str, Any]] = []
    print(
        f"soak matrix: {len(workloads)} workloads x {len(clients)} client counts, "
        f"binary={bin_path}",
        flush=True,
    )
    for workload in workloads:
        for c in clients:
            report_path = out_dir / f"{workload}_c{c}.json"
            log_path = out_dir / f"{workload}_c{c}.log"
            argv = [
                str(bin_path),
                "--clients",
                str(c),
                "--workload",
                workload,
                "--read-pct",
                str(args.read_pct),
                "--rows-prewarm",
                str(args.rows_prewarm),
                "--seed",
                str(args.seed),
                "--fail-fast",
                "--report-json",
                str(report_path),
            ]
            if args.duration_secs is not None:
                argv += ["--duration-secs", str(args.duration_secs)]
            else:
                argv += ["--ops-per-client", str(args.ops_per_client)]
            started = time.monotonic()
            try:
                proc = subprocess.run(
                    argv,
                    capture_output=True,
                    text=True,
                    timeout=args.timeout_secs,
                )
                returncode = proc.returncode
                output = proc.stdout + proc.stderr
            except subprocess.TimeoutExpired as exc:
                returncode = 124
                output = (exc.stdout or "") + (exc.stderr or "")
            elapsed = time.monotonic() - started
            log_path.write_text(output)
            if report_path.is_file():
                try:
                    report = json.loads(report_path.read_text())
                except json.JSONDecodeError as exc:
                    print(f"error: bad JSON report {report_path}: {exc}", file=sys.stderr)
                    report = {}
            else:
                report = {}
            item = load_summary(report, returncode, log_path, argv)
            item["wall_secs"] = elapsed
            runs.append(item)
            status = "ok" if item["ok"] else "FAIL"
            print(
                f"  {workload:<22} clients={c:<2} ops/s={fmt(item['ops_per_sec'])} "
                f"total={fmt(item['total_ops'])} rss={fmt(item['rss_kb'])}KB {status} "
                f"({elapsed:.2f}s)",
                flush=True,
            )

    scaling: dict[str, dict[str, Any]] = {}
    for workload in workloads:
        rows: dict[str, Any] = {}
        base_ops = None
        for run in runs:
            if run["workload"] != workload:
                continue
            ops = run.get("ops_per_sec")
            if base_ops is None and ops is not None:
                base_ops = ops
            ratio = None
            if base_ops and ops:
                ratio = ops / base_ops
            rows[str(run["clients"])] = {"ops_per_sec": ops, "ratio_to_base": ratio}
        scaling[workload] = rows

    sky = None
    try:
        with open("/proc/loadavg") as fh:
            sky = fh.read().strip()
    except OSError:
        pass
    summary = {
        "schema_version": 1,
        "ok": all(run["ok"] and run["invariants_ok"] for run in runs),
        "meta": {
            "timestamp": dt.datetime.now(dt.timezone.utc).isoformat(),
            "platform": platform.platform(),
            "python": platform.python_version(),
            "cpu_count": os.cpu_count(),
            "loadavg": sky,
        },
        "config": {
            "bin": str(bin_path),
            "clients": clients,
            "workloads": workloads,
            "ops_per_client": None if args.duration_secs is not None else args.ops_per_client,
            "duration_secs": args.duration_secs,
            "rows_prewarm": args.rows_prewarm,
            "read_pct": args.read_pct,
            "seed": args.seed,
        },
        "runs": runs,
        "scaling": scaling,
    }
    json_out.write_text(json.dumps(summary, indent=2, sort_keys=False) + "\n")
    md = render_markdown(summary)
    md_out.write_text(md)
    print(f"soak matrix: {'OK' if summary['ok'] else 'FAIL'} -> {json_out} / {md_out}")
    return 0 if summary["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
