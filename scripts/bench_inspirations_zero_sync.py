#!/usr/bin/env python3
"""Benchmark a minimal @rocicorp/zero (v1.13.0) sync stack.

This script orchestrates the real Zero stack in temporary locations:
- a dedicated Postgres 17 container (docker) with wal_level=logical on a free port
- a tiny Node/HTTP API server implementing Zero query and mutate endpoints using
  @rocicorp/zero/server with the schema/query/mutator definitions in
  scripts/zero_sync_app/
- zero-cache (node_modules/.bin/zero-cache) replicating Postgres into SQLite
- a Node client using @rocicorp/zero with kvStore: 'mem' (no browser) that:
  * hydrates a grp=0 query subscription and verifies row count
  * runs 50 custom mutator calls (setVal) measuring local optimistic ack,
    server ack (zero-cache -> API server -> Postgres -> zero-cache -> client),
    and client view update latency
  * runs 50 direct upstream Postgres updates measuring Postgres commit latency
    and replication + IVM push delta latency into the client view

Dependencies are installed into a workspace directory outside the repository
(default /tmp/opencode/zero-bench) using npm cache /tmp/opencode/npm-cache.
The benchmark is sequential/single-client and uses a single Node process for
the client; it is a small local baseline, not a production Zero benchmark.

Usage:
  python3 scripts/bench_inspirations_zero_sync.py --self-check
  /tmp/opencode/insp-venv/bin/python scripts/bench_inspirations_zero_sync.py \
      --counts 1000,10000 --json-out /tmp/opencode/insp-zero.json \
      --markdown-out /tmp/opencode/insp-zero.md
"""

from __future__ import annotations

import argparse
import datetime as _dt
import json
import math
import os
import platform
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path
from typing import Any

SEED = 0x243F6A8885A308D3
MASK64 = (1 << 64) - 1
APP_SRC = Path(__file__).resolve().parent / "zero_sync_app"
ZERO_VERSION = "1.13.0"


def splitmix64(x: int) -> int:
    x = (x + 0x9E3779B97F4A7C15) & MASK64
    z = x
    z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) & MASK64
    z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & MASK64
    return (z ^ (z >> 31)) & MASK64


def dataset_stats(n: int) -> tuple[int, int]:
    total = 0
    grp0 = 0
    for i in range(1, n + 1):
        x = splitmix64(SEED ^ i)
        if x % 10 == 0:
            grp0 += 1
        total += (x >> 20) % 1_000_000
    return total, grp0


def percentile_nearest_rank(sorted_values: list[float], pct: float) -> float:
    if not sorted_values:
        raise ValueError("no latency samples")
    rank = max(1, math.ceil((pct / 100.0) * len(sorted_values)))
    return sorted_values[min(rank, len(sorted_values)) - 1]


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def wait_port(host: str, port: int, timeout_s: float = 30.0) -> None:
    deadline = time.time() + timeout_s
    last_err: Exception | None = None
    while time.time() < deadline:
        try:
            with socket.create_connection((host, port), timeout=0.5):
                return
        except OSError as exc:
            last_err = exc
            time.sleep(0.05)
    raise RuntimeError(f"port {host}:{port} not ready: {last_err}")


def wait_http_ok(url: str, timeout_s: float = 60.0) -> None:
    deadline = time.time() + timeout_s
    last_err: Exception | None = None
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=2) as resp:
                if resp.status == 200:
                    return
        except Exception as exc:  # noqa: BLE001
            last_err = exc
            time.sleep(0.2)
    raise RuntimeError(f"HTTP {url} not ready: {last_err}")


def shell_ok(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
    proc = subprocess.run(cmd, text=True, capture_output=True, **kwargs)
    if proc.returncode != 0:
        raise RuntimeError(
            f"command failed ({proc.returncode}): {' '.join(cmd)}\n"
            f"stdout: {proc.stdout[-1000:]}\nstderr: {proc.stderr[-1000:]}"
        )
    return proc


def prepare_workspace(workspace: Path, npm_cache: Path) -> None:
    workspace.mkdir(parents=True, exist_ok=True)
    if not (workspace / "node_modules" / "@rocicorp" / "zero").exists():
        if not (workspace / "package.json").exists():
            subprocess.run(
                ["npm", "init", "-y"], cwd=workspace, check=True,
                stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT,
            )
        subprocess.run(
            [
                "npm", "install", f"@rocicorp/zero@{ZERO_VERSION}", "pg", "zod",
                "--cache", str(npm_cache),
            ],
            cwd=workspace,
            check=True,
        )
    app_dir = workspace / "app"
    app_dir.mkdir(parents=True, exist_ok=True)
    for name in ("shared.mjs", "server.mjs", "bench_client.mjs"):
        shutil.copy2(APP_SRC / name, app_dir / name)


class Stack:
    def __init__(self, workspace: Path, upstream_db: str | None, tmpdir: Path):
        self.workspace = workspace
        self.upstream_db = upstream_db
        self.tmpdir = tmpdir
        self.pg_container: str | None = None
        self.api_proc: subprocess.Popen[str] | None = None
        self.cache_proc: subprocess.Popen[str] | None = None
        self.logs: list[Any] = []
        self.api_log: Path = tmpdir / "api.log"
        self.cache_log: Path = tmpdir / "zero-cache.log"

    def __enter__(self) -> "Stack":
        try:
            self._start_pg()
            self._start_api()
            self._start_cache()
            return self
        except Exception:
            self.__exit__(None, None, None)
            raise

    def _start_pg(self) -> None:
        if self.upstream_db is not None:
            return
        import psycopg  # noqa: F401

        pg_port = free_port()
        self.pg_container = f"axion-zero-bench-pg-{os.getpid()}"
        subprocess.run(["docker", "rm", "-f", self.pg_container], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        shell_ok(
            [
                "docker", "run", "--rm", "-d",
                "--name", self.pg_container,
                "-e", "POSTGRES_HOST_AUTH_METHOD=trust",
                "-e", "POSTGRES_DB=zero",
                "-p", f"127.0.0.1:{pg_port}:5432",
                "postgres:17-alpine",
                "postgres", "-c", "wal_level=logical",
                "-c", "max_replication_slots=20",
                "-c", "max_wal_senders=20",
            ]
        )
        deadline = time.time() + 60
        while time.time() < deadline:
            proc = subprocess.run(
                ["docker", "exec", self.pg_container, "pg_isready", "-U", "postgres", "-d", "zero"],
                capture_output=True, text=True,
            )
            if proc.returncode == 0:
                break
            time.sleep(0.25)
        else:
            raise RuntimeError("temporary Postgres container did not become ready")
        self.upstream_db = f"postgres://postgres@127.0.0.1:{pg_port}/zero"
        import psycopg

        conn = psycopg.connect(f"host=127.0.0.1 port={pg_port} user=postgres dbname=zero")
        conn.execute(
            "CREATE TABLE IF NOT EXISTS events ("
            "id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL, name TEXT NOT NULL)"
        )
        conn.commit()
        conn.close()

    def _start_api(self) -> None:
        self.api_port = free_port()
        env = os.environ.copy()
        env["ZERO_UPSTREAM_DB"] = self.upstream_db or ""
        env["API_PORT"] = str(self.api_port)
        api_out = self.api_log.open("w", encoding="utf-8")
        self.logs.append(api_out)
        self.api_proc = subprocess.Popen(
            ["node", "app/server.mjs"],
            cwd=self.workspace,
            env=env,
            stdout=api_out,
            stderr=subprocess.STDOUT,
            text=True,
            start_new_session=True,
        )
        wait_port("127.0.0.1", self.api_port, timeout_s=20)
        if self.api_proc.poll() is not None:
            raise RuntimeError(f"API server exited:\n{self.api_log.read_text(errors='replace')[-1000:]}")

    def _start_cache(self) -> None:
        self.cache_port = free_port()
        replica = self.tmpdir / "replica.db"
        env = os.environ.copy()
        env["ZERO_UPSTREAM_DB"] = self.upstream_db or ""
        cache_out = self.cache_log.open("w", encoding="utf-8")
        self.logs.append(cache_out)
        zero_cache_bin = self.workspace / "node_modules" / ".bin" / "zero-cache"
        self.cache_proc = subprocess.Popen(
            [
                str(zero_cache_bin),
                "--port", str(self.cache_port),
                "--admin-password", "benchpass",
                "--replica-file", str(replica),
                "--query-url", f"http://127.0.0.1:{self.api_port}/api/query",
                "--mutate-url", f"http://127.0.0.1:{self.api_port}/api/mutate",
            ],
            cwd=self.workspace,
            env=env,
            stdout=cache_out,
            stderr=subprocess.STDOUT,
            text=True,
            start_new_session=True,
        )
        try:
            wait_http_ok(f"http://127.0.0.1:{self.cache_port}/keepalive", timeout_s=60)
        except Exception as exc:
            tail = self.cache_log.read_text(errors="replace")[-3000:]
            raise RuntimeError(f"zero-cache failed to start: {exc}\n{tail}") from exc

    def run_bench(self, n: int, out_path: Path, timeout_s: int = 180) -> dict[str, Any]:
        env = os.environ.copy()
        env["ZERO_UPSTREAM_DB"] = self.upstream_db or ""
        env["ZERO_CACHE_URL"] = f"http://127.0.0.1:{self.cache_port}"
        proc = subprocess.run(
            ["node", "app/bench_client.mjs", str(n), str(out_path)],
            cwd=self.workspace,
            env=env,
            capture_output=True,
            text=True,
            timeout=timeout_s,
        )
        if proc.returncode != 0:
            raise RuntimeError(
                f"zero bench n={n} failed (rc={proc.returncode}):\n"
                f"stdout: {proc.stdout[-1000:]}\nstderr: {proc.stderr[-2000:]}"
            )
        return json.loads(out_path.read_text(encoding="utf-8"))

    def __exit__(self, exc_type, exc, tb) -> None:
        if self.api_proc is not None and self.api_proc.poll() is None:
            try:
                os.killpg(self.api_proc.pid, signal.SIGTERM)
                self.api_proc.wait(timeout=5)
            except Exception:  # noqa: BLE001
                try:
                    os.killpg(self.api_proc.pid, signal.SIGKILL)
                except Exception:  # noqa: BLE001
                    pass
        if self.cache_proc is not None and self.cache_proc.poll() is None:
            try:
                os.killpg(self.cache_proc.pid, signal.SIGTERM)
                self.cache_proc.wait(timeout=10)
            except Exception:  # noqa: BLE001
                try:
                    os.killpg(self.cache_proc.pid, signal.SIGKILL)
                except Exception:  # noqa: BLE001
                    pass
        if self.pg_container is not None:
            subprocess.run(
                ["docker", "rm", "-f", self.pg_container],
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
        for handle in self.logs:
            try:
                handle.close()
            except Exception:  # noqa: BLE001
                pass


def render_markdown(payload: dict[str, Any]) -> str:
    lines = [
        "# Inspiration benchmark: Zero local-first sync stack",
        "",
        "| N | Operation | Ops/s | p50 (ms) | p95 (ms) | p99 (ms) | Verify |",
        "| ---: | --- | ---: | ---: | ---: | ---: | --- |",
    ]
    order = [
        "initial_query_hydration",
        "local_optimistic_ack",
        "mutation_server_ack",
        "mutation_view_update",
        "pg_update_only",
        "upstream_to_view_delta",
    ]
    for run in payload["runs"]:
        n = run["n"]
        for name in order:
            s = run["operations"][name]
            ops_s = s["ops_per_sec"] if s["ops_per_sec"] is not None else "n/a"
            lines.append(
                f"| {n} | {name} | {ops_s} | {s['p50_ms']:.4f} | "
                f"{s['p95_ms']:.4f} | {s['p99_ms']:.4f} | OK |"
            )
    lines.append("")
    return "\n".join(lines)


def self_check() -> int:
    assert dataset_stats(1000) == (478661181, 93)
    assert dataset_stats(10000) == (4961030388, 960)
    assert percentile_nearest_rank([1.0, 2.0, 3.0, 4.0], 95) == 4.0
    for name in ("shared.mjs", "server.mjs", "bench_client.mjs"):
        assert (APP_SRC / name).is_file(), name
    print("self-check: OK")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Benchmark @rocicorp/zero sync stack.")
    parser.add_argument("--counts", type=lambda s: [int(x) for x in s.split(",") if x], default=[1000, 10000])
    parser.add_argument("--workspace-dir", default="/tmp/opencode/zero-bench")
    parser.add_argument("--npm-cache", default="/tmp/opencode/npm-cache")
    parser.add_argument("--upstream-db", default=None)
    parser.add_argument("--timeout", type=int, default=180)
    parser.add_argument("--json-out", default=None)
    parser.add_argument("--markdown-out", default=None)
    parser.add_argument("--self-check", action="store_true")
    args = parser.parse_args(argv)
    if args.self_check:
        return self_check()
    workspace = Path(args.workspace_dir)
    npm_cache = Path(args.npm_cache)
    npm_cache.mkdir(parents=True, exist_ok=True)
    prepare_workspace(workspace, npm_cache)

    runs = []
    with tempfile.TemporaryDirectory(prefix="axion-zero-sync-", dir="/tmp/opencode") as tmp:
        tmpdir = Path(tmp)
        with Stack(workspace, args.upstream_db, tmpdir) as stack:
            for n in args.counts:
                out_path = tmpdir / f"zero-{n}.json"
                run = stack.run_bench(n, out_path, timeout_s=args.timeout)
                if not run.get("verify", {}).get("ok"):
                    raise RuntimeError(f"Zero verify not ok for n={n}: {run.get('verify')}")
                if run["verify"]["postgres_count"] != n:
                    raise RuntimeError(f"Zero row count mismatch for n={n}: {run['verify']}")
                runs.append(run)

    payload: dict[str, Any] = {
        "schema_version": 1,
        "generated_at_utc": _dt.datetime.now(_dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "environment": {
            "python": sys.version.split()[0],
            "platform": platform.platform(),
            "zero": {
                "npm_package": f"@rocicorp/zero@{ZERO_VERSION}",
                "workspace": str(workspace),
                "mode": "Node client kvStore='mem' -> WebSocket -> zero-cache (SQLite replica) -> HTTP API server -> Postgres 17 (wal_level=logical) container",
            },
        },
        "parameters": {
            "counts": args.counts,
            "seed": SEED,
            "client_mutations": 50,
            "upstream_deltas": 50,
            "query": "eventsByGrp(grp=0) ordered by id",
            "mutator": "setVal(id,val) -> UPDATE events SET val WHERE id",
        },
        "runs": runs,
        "notes": [
            "Zero v1 requires an application schema, query/mutate endpoints, zero-cache, and a client; scripts/zero_sync_app contains the minimal Node implementation used here.",
            "The client uses Zero's in-memory KV store (kvStore: 'mem') rather than browser IndexedDB, and a Node WebSocket; latencies are against local loopback and local Postgres container.",
            "mutation_server_ack includes client -> zero-cache WebSocket push -> HTTP mutate endpoint -> Postgres UPDATE -> HTTP response -> zero-cache -> client; mutation_view_update also waits for the local view callback (optimistic update appears first).",
            "upstream_to_view_delta measures a direct Postgres UPDATE commit through logical replication and zero-cache IVM advancement into the client view; pg_update_only is the Postgres UPDATE round trip alone.",
            "Initial query hydration is measured once per N on a fresh connected client after seeding/replication warmup; the warmup time is reported separately and is not included in hydration latency.",
            "Sequential single-client loopback benchmark on a shared host; no browser UI, multiple clients, reconnect/offline, or production durability test.",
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
    except (RuntimeError, ValueError, subprocess.TimeoutExpired) as exc:
        print(f"error: {exc}", file=sys.stderr)
        raise SystemExit(1)
