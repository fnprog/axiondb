#!/usr/bin/env python3
"""Reproducible external benchmark comparison for AxionDB, SQLite, and optional PostgreSQL.

Uses only the Python standard library. AxionDB is spoken to through a minimal
PostgreSQL wire v3 client implemented below (StartupMessage, simple Query,
RowDescription, DataRow, CommandComplete, ErrorResponse). SQLite uses the
stdlib ``sqlite3`` module on a temporary on-disk database.

Methodology (also summarized in docs/benchmarks-and-status.md):
- One deterministic workload plan is generated per run from ``--seed``,
  ``--rows``, ``--repeat``, and ``--batch-size``. Both engines execute the same
  SQL text for the same workload, in the same order.
- Every workload uses a fresh table with the same schema and secondary index:
      bench_items_<workload> (id INT PRIMARY KEY, grp INT NOT NULL,
                              val INT NOT NULL, name TEXT NOT NULL)
      CREATE INDEX idx_bench_items_grp_<workload> ON bench_items_<workload> (grp)
- Schema creation and dataset preload for read workloads happen outside the
  timed region. Insert workloads time inserts into an empty indexed table.
- Both engines run in autocommit (one statement per commit/durable sync).
  SQLite uses its default journal mode and synchronous setting; AxionDB uses
  ``axion serve`` defaults. No engine-specific tuning is applied.
- Ops/sec is timed statements per wall-clock second for the timed loop (or the
  sum of psql ``\\timing`` durations for the psql fallback). p50/p95/p99 are
  nearest-rank percentiles of per-statement client-observed latencies in ms.
- Workloads:
  bulk_insert          multi-row INSERT statements of --batch-size rows
  individual_insert    one-row INSERT statements
  point_select         SELECT by primary key
  indexed_range        SELECT with an indexed range predicate on grp
  aggregate_group_by   SELECT grp, COUNT(*), SUM(val), AVG(val) ... GROUP BY grp
  mixed_read_write     alternating 50/50 point SELECT and one-row INSERT

Limitations:
- AxionDB here is a single node over TCP PGWire; SQLite is embedded and called
  through Python's C extension, so client/IPC overhead is part of the numbers.
- Queries are executed, but result sets are not cross-validated between engines.
- This is a small, self-contained harness, not an official benchmark; use it to
  track relative changes and to reproduce comparisons, not as a marketing claim.
- Optional PostgreSQL support uses psycopg/psycopg2 when installed, otherwise a
  one-session ``psql \\timing`` script fallback when psql is available and
  ``--postgres-url`` is given. SCRAM/TLS is not implemented in the built-in
  wire client, which targets local unauthenticated AxionDB (cleartext password
  is supported when --axion-password is supplied).

Usage:
  python3 scripts/bench_compare.py --axion-bin target/release/axion \
      --rows 1000 --repeat 100 --seed 42 \
      --json-out bench.json --markdown-out bench.md

  python3 scripts/bench_compare.py --axion-addr 127.0.0.1:5432 --skip-sqlite
  python3 scripts/bench_compare.py --self-check
"""

from __future__ import annotations

import argparse
import datetime as _dt
import hashlib
import json
import math
import os
import platform
import queue
import random
import re
import shutil
import socket
import sqlite3
import struct
import subprocess
import sys
import tempfile
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

PROTOCOL_V3 = 196608
GROUP_CARDINALITY = 64
RANGE_SPAN = 3
PRELOAD_BATCH_SIZE = 100
TIMING_RE = re.compile(r"^Time:\s+([0-9]+(?:\.[0-9]+)?)\s+ms$")


# ---------------------------------------------------------------------------
# Minimal PostgreSQL wire protocol v3 client (stdlib only)
# ---------------------------------------------------------------------------


class PgWireError(RuntimeError):
    pass


@dataclass
class PgResult:
    columns: list[str] = field(default_factory=list)
    rows: list[list[str | None]] = field(default_factory=list)
    command: str | None = None


class PgWireClient:
    def __init__(self, host: str, port: int, user: str = "axion",
                 database: str = "axion", password: str | None = None,
                 timeout: float = 120.0):
        self.host = host
        self.port = port
        self.user = user
        self.database = database
        self.password = password
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.sock.settimeout(timeout)
        try:
            self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass
        self._quickack = hasattr(socket, "TCP_QUICKACK")
        self._file = self.sock.makefile("rb")
        self._startup()

    # -- low-level framing -------------------------------------------------

    def _send(self, tag: bytes | None, body: bytes) -> None:
        if tag is None:
            packet = struct.pack("!I", len(body) + 4) + body
        else:
            packet = tag + struct.pack("!I", len(body) + 4) + body
        self.sock.sendall(packet)

    def _recv_exact(self, n: int) -> bytes:
        if self._quickack:
            # Best-effort Linux workaround: Axion's PGWire framing currently
            # writes tag/length/body separately, so delayed ACK + Nagle can add
            # ~40 ms per statement unless the client ACKs promptly.
            try:
                self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_QUICKACK, 1)
            except OSError:
                pass
        chunks = bytearray()
        while len(chunks) < n:
            chunk = self._file.read(n - len(chunks))
            if not chunk:
                raise PgWireError("connection closed by server")
            chunks.extend(chunk)
        return bytes(chunks)

    def _read_message(self) -> tuple[bytes, bytes]:
        header = self._recv_exact(5)
        tag = header[0:1]
        length = struct.unpack("!I", header[1:5])[0]
        if length < 4:
            raise PgWireError(f"invalid backend message length: {length}")
        body = self._recv_exact(length - 4) if length > 4 else b""
        return tag, body

    @staticmethod
    def _decode_error(body: bytes) -> tuple[str, str]:
        fields: dict[str, str] = {}
        i = 0
        while i < len(body) and body[i] != 0:
            key = chr(body[i])
            i += 1
            end = body.find(b"\x00", i)
            if end < 0:
                end = len(body)
            fields[key] = body[i:end].decode("utf-8", "replace")
            i = end + 1
        return fields.get("C", "XXXXX"), fields.get("M", "unknown error")

    # -- protocol phases ---------------------------------------------------

    def _startup(self) -> None:
        params = (
            b"user\x00" + self.user.encode("utf-8") + b"\x00"
            b"database\x00" + self.database.encode("utf-8") + b"\x00"
            b"application_name\x00bench_compare.py\x00"
            b"\x00"
        )
        body = struct.pack("!I", PROTOCOL_V3) + params
        self._send(None, body)
        while True:
            tag, body = self._read_message()
            if tag == b"R":
                if len(body) < 4:
                    raise PgWireError("truncated authentication message")
                auth_type = struct.unpack("!I", body[:4])[0]
                if auth_type == 0:
                    continue
                if auth_type == 3:
                    if self.password is None:
                        raise PgWireError(
                            "server requested cleartext password; pass --axion-password"
                        )
                    self._send(b"p", self.password.encode("utf-8") + b"\x00")
                    continue
                if auth_type == 10:
                    raise PgWireError(
                        "server requested SCRAM authentication; built-in client "
                        "supports only unauthenticated or cleartext local auth"
                    )
                raise PgWireError(f"unsupported authentication type: {auth_type}")
            if tag == b"E":
                code, message = self._decode_error(body)
                raise PgWireError(f"startup rejected: {code} {message}")
            if tag == b"Z":
                return
            # S (ParameterStatus), K (BackendKeyData), N (Notice) are ignored.

    def query(self, sql: str) -> PgResult:
        """Run one simple-query statement and return columns, rows, and tag."""
        self._send(b"Q", sql.encode("utf-8") + b"\x00")
        columns: list[str] = []
        rows: list[list[str | None]] = []
        command: str | None = None
        error: tuple[str, str] | None = None
        while True:
            tag, body = self._read_message()
            if tag == b"T":
                if len(body) < 2:
                    raise PgWireError("truncated RowDescription message")
                count = struct.unpack("!H", body[:2])[0]
                pos = 2
                parsed_columns: list[str] = []
                for _ in range(count):
                    end = body.find(b"\x00", pos)
                    if end < 0:
                        raise PgWireError("truncated RowDescription column name")
                    parsed_columns.append(body[pos:end].decode("utf-8", "replace"))
                    pos = end + 1 + 18  # table oid, attr, type oid/size/mod, format
                    if pos > len(body):
                        raise PgWireError("truncated RowDescription column metadata")
                columns = parsed_columns
            elif tag == b"C":
                command = body.rstrip(b"\x00").decode("utf-8", "replace")
            elif tag == b"D":
                if len(body) < 2:
                    raise PgWireError("truncated DataRow message")
                count = struct.unpack("!H", body[:2])[0]
                pos = 2
                row: list[str | None] = []
                for _ in range(count):
                    if pos + 4 > len(body):
                        raise PgWireError("truncated DataRow cell length")
                    cell_len = struct.unpack("!i", body[pos:pos + 4])[0]
                    pos += 4
                    if cell_len < 0:
                        row.append(None)
                        continue
                    if pos + cell_len > len(body):
                        raise PgWireError("truncated DataRow cell value")
                    row.append(body[pos:pos + cell_len].decode("utf-8", "replace"))
                    pos += cell_len
                rows.append(row)
            elif tag == b"E":
                error = self._decode_error(body)
            elif tag == b"Z":
                break
            # I (EmptyQueryResponse), N (Notice), and extended-query messages
            # need no extra handling for simple-query benchmarks.
        if error is not None:
            raise PgWireError(f"{error[0]}: {error[1]} (SQL: {sql[:200]})")
        return PgResult(columns=columns, rows=rows, command=command)

    def close(self) -> None:
        try:
            self._send(b"X", b"")
        except OSError:
            pass
        try:
            self._file.close()
        finally:
            self.sock.close()


def parse_host_port(addr: str) -> tuple[str, int]:
    addr = addr.strip()
    if addr.startswith("["):
        host, _, rest = addr[1:].partition("]")
        if not rest.startswith(":"):
            raise ValueError(f"invalid address: {addr}")
        return host, int(rest[1:])
    host, sep, port = addr.rpartition(":")
    if not sep or not host:
        raise ValueError(f"invalid address (expected host:port): {addr}")
    return host, int(port)


def connect_pg(host: str, port: int, user: str, database: str,
               password: str | None, timeout: float = 10.0) -> PgWireClient:
    deadline = time.monotonic() + timeout
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            return PgWireClient(host, port, user, database, password)
        except (OSError, PgWireError) as exc:
            last_error = exc
            # Authentication/protocol errors are not transient.
            if isinstance(exc, PgWireError) and "closed" not in str(exc):
                raise
            time.sleep(0.05)
    raise PgWireError(f"could not connect to {host}:{port}: {last_error}")


# ---------------------------------------------------------------------------
# AxionDB server launcher
# ---------------------------------------------------------------------------


class AxionServerProcess:
    def __init__(self, binary: str):
        self.binary = binary
        self.data_dir: str | None = None
        self.proc: subprocess.Popen[str] | None = None
        self.addr: tuple[str, int] | None = None
        self._stdout_lines: queue.Queue[str] = queue.Queue()
        self._stderr_lines: list[str] = []
        self._threads: list[threading.Thread] = []

    def start(self, ready_timeout: float = 30.0) -> tuple[str, int]:
        self.data_dir = tempfile.mkdtemp(prefix="axion-bench-data-")
        cmd = [
            self.binary,
            "serve",
            "--addr",
            "127.0.0.1:0",
            "--data-dir",
            self.data_dir,
        ]
        self.proc = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
        )

        def pump(stream, collect: Callable[[str], None]) -> None:
            try:
                for line in stream:
                    collect(line.rstrip("\n"))
            except (OSError, ValueError):
                pass

        out_thread = threading.Thread(
            target=pump,
            args=(self.proc.stdout, self._stdout_lines.put),
            daemon=True,
        )
        err_thread = threading.Thread(
            target=pump,
            args=(self.proc.stderr, self._stderr_lines.append),
            daemon=True,
        )
        out_thread.start()
        err_thread.start()
        self._threads = [out_thread, err_thread]

        deadline = time.monotonic() + ready_timeout
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                # Drain any final stderr lines.
                time.sleep(0.05)
                detail = " | ".join(self._stderr_lines[-5:]) or "no stderr output"
                raise RuntimeError(f"axion serve exited early with {self.proc.returncode}: {detail}")
            try:
                line = self._stdout_lines.get(timeout=0.1)
            except queue.Empty:
                continue
            match = re.search(r"listening on\s+([^\s]+)", line)
            if match:
                self.addr = parse_host_port(match.group(1))
                return self.addr
        raise RuntimeError("timed out waiting for axion serve to report its listening address")

    def stop(self) -> None:
        if self.proc is not None:
            if self.proc.poll() is None:
                self.proc.terminate()
                try:
                    self.proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    self.proc.kill()
                    self.proc.wait(timeout=5)
            for stream in (self.proc.stdout, self.proc.stderr):
                try:
                    if stream is not None:
                        stream.close()
                except OSError:
                    pass
            self.proc = None
        for thread in self._threads:
            thread.join(timeout=1)
        self._threads = []
        if self.data_dir:
            shutil.rmtree(self.data_dir, ignore_errors=True)
            self.data_dir = None


# ---------------------------------------------------------------------------
# Deterministic workload plan
# ---------------------------------------------------------------------------


@dataclass
class WorkloadPlan:
    name: str
    table: str
    index_name: str
    description: str
    unit: str
    setup: list[str]
    preload: list[str]
    timed: list[str]
    params: dict[str, Any] = field(default_factory=dict)
    rows_per_op: int | None = None

    def statement_plan_sha256(self) -> str:
        h = hashlib.sha256()
        for label, stmts in (("setup", self.setup), ("preload", self.preload), ("timed", self.timed)):
            h.update(label.encode() + b"\x00")
            for stmt in stmts:
                h.update(stmt.encode("utf-8") + b"\x00")
        return h.hexdigest()


def _sql_literal(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


def build_plans(rows: int, repeat: int, seed: int, batch_size: int) -> list[WorkloadPlan]:
    """Build the deterministic SQL workload plan shared by all engines."""
    if rows < 1 or repeat < 1 or batch_size < 1:
        raise ValueError("rows, repeat, and batch-size must be positive")

    data_rng = random.Random(f"{seed}:data")
    records: list[tuple[int, int, int, str]] = []
    for row_id in range(1, rows + 1):
        grp = data_rng.randrange(GROUP_CARDINALITY)
        val = data_rng.randrange(1_000_000)
        label = f"item-{row_id:07d}-{data_rng.randrange(10_000):04d}"
        records.append((row_id, grp, val, label))

    preload_batch = min(PRELOAD_BATCH_SIZE, max(1, batch_size))

    def schema(table: str, index_name: str) -> list[str]:
        return [
            f"DROP INDEX IF EXISTS {index_name}",
            f"DROP TABLE IF EXISTS {table}",
            (
                f"CREATE TABLE {table} ("
                "id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL, name TEXT NOT NULL)"
            ),
            f"CREATE INDEX {index_name} ON {table} (grp)",
        ]

    def value_tuple(rec: tuple[int, int, int, str]) -> str:
        row_id, grp, val, label = rec
        return f"({row_id}, {grp}, {val}, {_sql_literal(label)})"

    def insert_stmts(table: str, recs: list[tuple[int, int, int, str]], chunk: int) -> list[str]:
        stmts = []
        for start in range(0, len(recs), chunk):
            values = ", ".join(value_tuple(rec) for rec in recs[start:start + chunk])
            stmts.append(f"INSERT INTO {table} (id, grp, val, name) VALUES {values}")
        return stmts

    plans: list[WorkloadPlan] = []

    # Bulk insert: batch of --batch-size rows per statement.
    table = "bench_items_bulk_insert"
    index_name = "idx_bench_items_grp_bulk_insert"
    bulk_stmts = insert_stmts(table, records, batch_size)
    plans.append(WorkloadPlan(
        name="bulk_insert",
        table=table,
        index_name=index_name,
        description="Bulk INSERT of the dataset using multi-row INSERT statements",
        unit=f"batch statement ({batch_size} rows max)",
        setup=schema(table, index_name),
        preload=[],
        timed=bulk_stmts,
        params={"rows": rows, "batch_size": batch_size, "statements": len(bulk_stmts)},
        rows_per_op=batch_size,
    ))

    # Individual insert: one row per INSERT statement.
    table = "bench_items_individual_insert"
    index_name = "idx_bench_items_grp_individual_insert"
    single_stmts = [
        f"INSERT INTO {table} (id, grp, val, name) VALUES {value_tuple(rec)}"
        for rec in records
    ]
    plans.append(WorkloadPlan(
        name="individual_insert",
        table=table,
        index_name=index_name,
        description="Single-row INSERT statements (one row per statement)",
        unit="single-row insert statement",
        setup=schema(table, index_name),
        preload=[],
        timed=single_stmts,
        params={"rows": rows, "statements": len(single_stmts)},
        rows_per_op=1,
    ))

    # Point select by primary key.
    table = "bench_items_point_select"
    index_name = "idx_bench_items_grp_point_select"
    point_rng = random.Random(f"{seed}:point_select")
    point_ids = [point_rng.randint(1, rows) for _ in range(repeat)]
    plans.append(WorkloadPlan(
        name="point_select",
        table=table,
        index_name=index_name,
        description="Primary-key point SELECT",
        unit="query",
        setup=schema(table, index_name),
        preload=insert_stmts(table, records, preload_batch),
        timed=[
            f"SELECT id, grp, val, name FROM {table} WHERE id = {row_id}"
            for row_id in point_ids
        ],
        params={
            "rows": rows,
            "queries": repeat,
            "primary_key_ids": "deterministic random samples from 1..rows",
        },
    ))

    # Indexed range query on grp.
    table = "bench_items_indexed_range"
    index_name = "idx_bench_items_grp_indexed_range"
    range_rng = random.Random(f"{seed}:indexed_range")
    range_lows = [
        range_rng.randrange(0, GROUP_CARDINALITY - RANGE_SPAN)
        for _ in range(repeat)
    ]
    plans.append(WorkloadPlan(
        name="indexed_range",
        table=table,
        index_name=index_name,
        description="Indexed range SELECT on grp (inclusive [low, low+span])",
        unit="query",
        setup=schema(table, index_name),
        preload=insert_stmts(table, records, preload_batch),
        timed=[
            (
                f"SELECT id, grp, val FROM {table} "
                f"WHERE grp >= {low} AND grp <= {low + RANGE_SPAN}"
            )
            for low in range_lows
        ],
        params={
            "rows": rows,
            "queries": repeat,
            "group_cardinality": GROUP_CARDINALITY,
            "range_span": RANGE_SPAN,
            "ranges": "deterministic random lows in 0..group_cardinality-range_span-1",
        },
    ))

    # Aggregate / GROUP BY.
    table = "bench_items_aggregate_group_by"
    index_name = "idx_bench_items_grp_aggregate_group_by"
    agg_sql = (
        f"SELECT grp, COUNT(*), SUM(val), AVG(val) FROM {table} GROUP BY grp"
    )
    plans.append(WorkloadPlan(
        name="aggregate_group_by",
        table=table,
        index_name=index_name,
        description="GROUP BY aggregate over the full table",
        unit="query",
        setup=schema(table, index_name),
        preload=insert_stmts(table, records, preload_batch),
        timed=[agg_sql for _ in range(repeat)],
        params={
            "rows": rows,
            "queries": repeat,
            "group_cardinality": GROUP_CARDINALITY,
            "query": agg_sql,
        },
    ))

    # Mixed read/write: alternating point SELECT and single-row INSERT.
    table = "bench_items_mixed_read_write"
    index_name = "idx_bench_items_grp_mixed_read_write"
    mixed_rng = random.Random(f"{seed}:mixed_read_write")
    mixed_stmts: list[str] = []
    writes = 0
    for i in range(repeat):
        if i % 2 == 0:
            row_id = mixed_rng.randint(1, rows)
            mixed_stmts.append(
                f"SELECT id, grp, val, name FROM {table} WHERE id = {row_id}"
            )
        else:
            writes += 1
            new_id = rows + writes
            grp = mixed_rng.randrange(GROUP_CARDINALITY)
            val = mixed_rng.randrange(1_000_000)
            label = f"mixed-{new_id:07d}"
            mixed_stmts.append(
                f"INSERT INTO {table} (id, grp, val, name) VALUES "
                f"({new_id}, {grp}, {val}, {_sql_literal(label)})"
            )
    plans.append(WorkloadPlan(
        name="mixed_read_write",
        table=table,
        index_name=index_name,
        description="Alternating 50/50 point SELECT and single-row INSERT",
        unit="mixed operation",
        setup=schema(table, index_name),
        preload=insert_stmts(table, records, preload_batch),
        timed=mixed_stmts,
        params={
            "rows": rows,
            "operations": repeat,
            "reads": repeat - writes,
            "writes": writes,
            "pattern": "even index = point SELECT, odd index = single-row INSERT",
            "new_primary_key_range": f"{rows + 1}..{rows + writes}",
        },
    ))

    return plans


# ---------------------------------------------------------------------------
# Engines
# ---------------------------------------------------------------------------


class SqliteEngine:
    name = "sqlite"

    def __init__(self, workdir: str):
        self.db_path = os.path.join(workdir, "bench.sqlite3")
        # isolation_level=None means autocommit: one durable transaction per statement.
        self.conn = sqlite3.connect(self.db_path, isolation_level=None)
        self.cur = self.conn.cursor()
        self.info = {
            "driver": f"python sqlite3 (SQLite {sqlite3.sqlite_version})",
            "database": "temporary on-disk file",
            "settings": "autocommit (isolation_level=None), default journal/synchronous",
        }

    def execute(self, sql: str) -> Any:
        self.cur.execute(sql)
        return self.cur.fetchall()

    def close(self) -> None:
        self.conn.close()


class AxionEngine:
    name = "axion"

    def __init__(self, client: PgWireClient, info: dict[str, Any]):
        self.client = client
        self.info = info

    def execute(self, sql: str) -> Any:
        return self.client.query(sql)

    def close(self) -> None:
        self.client.close()


class PostgresPsycopgEngine:
    name = "postgres"

    def __init__(self, url: str, module_name: str, module: Any):
        self.url = url
        self.module_name = module_name
        if module_name == "psycopg":
            self.conn = module.connect(url, autocommit=True)
            self.info = {
                "driver": f"psycopg {getattr(module, '__version__', 'unknown')}",
                "url": redact_url(url),
                "settings": "autocommit=True (one transaction per statement)",
            }
        else:
            self.conn = module.connect(url)
            self.conn.autocommit = True
            self.info = {
                "driver": f"psycopg2 {getattr(module, '__version__', 'unknown')}",
                "url": redact_url(url),
                "settings": "autocommit=True (one transaction per statement)",
            }
        self.cur = self.conn.cursor()

    def execute(self, sql: str) -> Any:
        self.cur.execute(sql)
        if self.cur.description is None:
            return []
        return self.cur.fetchall()

    def close(self) -> None:
        try:
            self.conn.close()
        except Exception:
            pass


class PostgresPsqlEngine:
    """Fallback for environments with only the psql executable (no Python driver).

    Runs setup/preload/count/mixed statements in one psql session with
    ``\\timing on`` around the timed statements and parses the per-statement
    timings. This includes psql roundtrip/parse overhead but avoids spawning
    psql per query.
    """

    name = "postgres"

    def __init__(self, psql_bin: str, url: str | None):
        self.psql_bin = psql_bin
        self.url = url
        self.info = {
            "driver": f"psql fallback ({psql_bin} \\timing)",
            "url": redact_url(url) if url else "(psql default / PG* env / local socket)",
            "settings": "single psql session, autocommit per statement",
        }

    def run_workload(self, plan: WorkloadPlan) -> dict[str, Any]:
        with tempfile.NamedTemporaryFile(
            "w", suffix=".sql", prefix="axion-bench-psql-", delete=False
        ) as f:
            script_path = f.name
            for stmt in plan.setup:
                f.write(stmt.rstrip(";") + ";\n")
            for stmt in plan.preload:
                f.write(stmt.rstrip(";") + ";\n")
            f.write("\\timing on\n")
            for stmt in plan.timed:
                f.write(stmt.rstrip(";") + ";\n")
            f.write("\\timing off\n")
        env = dict(os.environ)
        env["LC_ALL"] = "C"
        cmd = [
            self.psql_bin, "-X", "-q", "-A", "-t",
            "-v", "ON_ERROR_STOP=1", "-P", "pager=off",
        ]
        if self.url:
            cmd += ["-d", self.url]
        cmd += ["-f", script_path]
        try:
            completed = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                env=env,
            )
        finally:
            try:
                os.unlink(script_path)
            except OSError:
                pass
        if completed.returncode != 0:
            raise RuntimeError(
                f"psql workload {plan.name} failed ({completed.returncode}): "
                f"{completed.stderr.strip()[:500]}"
            )
        latencies = []
        for line in completed.stdout.splitlines():
            match = TIMING_RE.match(line.strip())
            if match:
                latencies.append(float(match.group(1)))
        if len(latencies) != len(plan.timed):
            raise RuntimeError(
                f"psql workload {plan.name}: parsed {len(latencies)} timings, "
                f"expected {len(plan.timed)}"
            )
        return build_result("postgres", plan, latencies, sum(latencies))

    def close(self) -> None:
        pass


def redact_url(url: str) -> str:
    # Hide password if URL looks like postgresql://user:pass@host/db.
    return re.sub(r"(://[^:/@]+):([^@]*)@", r"\1:***@", url)


def percentile_nearest_rank(sorted_values: list[float], pct: float) -> float:
    if not sorted_values:
        raise ValueError("no latency samples")
    rank = max(1, math.ceil(pct / 100.0 * len(sorted_values)))
    return sorted_values[min(rank, len(sorted_values)) - 1]


def build_result(engine: str, plan: WorkloadPlan, latencies_ms: list[float],
                 total_ms: float) -> dict[str, Any]:
    ops = len(latencies_ms)
    if ops == 0:
        raise ValueError(f"workload {plan.name} measured zero operations")
    ordered = sorted(latencies_ms)
    ops_per_sec = ops / (total_ms / 1000.0) if total_ms > 0 else float("inf")
    result: dict[str, Any] = {
        "engine": engine,
        "workload": plan.name,
        "description": plan.description,
        "unit": plan.unit,
        "ops": ops,
        "total_ms": round(total_ms, 4),
        "ops_per_sec": round(ops_per_sec, 2),
        "latency_ms": {
            "p50": round(percentile_nearest_rank(ordered, 50), 6),
            "p95": round(percentile_nearest_rank(ordered, 95), 6),
            "p99": round(percentile_nearest_rank(ordered, 99), 6),
            "min": round(ordered[0], 6),
            "max": round(ordered[-1], 6),
        },
        "latency_percentile_method": "nearest-rank",
    }
    if plan.rows_per_op is not None and plan.rows_per_op > 0:
        if plan.name == "bulk_insert":
            total_rows = plan.params["rows"]
        else:
            total_rows = ops * plan.rows_per_op
        result["rows_per_sec"] = (
            round(total_rows / (total_ms / 1000.0), 2) if total_ms > 0 else None
        )
    return result


def run_timed_workload(engine_name: str, engine: Any, plan: WorkloadPlan) -> dict[str, Any]:
    if hasattr(engine, "run_workload"):
        return engine.run_workload(plan)
    for stmt in plan.setup:
        engine.execute(stmt)
    for stmt in plan.preload:
        engine.execute(stmt)
    latencies: list[float] = []
    start = time.perf_counter()
    for stmt in plan.timed:
        t0 = time.perf_counter()
        engine.execute(stmt)
        t1 = time.perf_counter()
        latencies.append((t1 - t0) * 1000.0)
    total_ms = (time.perf_counter() - start) * 1000.0
    return build_result(engine_name, plan, latencies, total_ms)


# ---------------------------------------------------------------------------
# Reporting
# ---------------------------------------------------------------------------


ENGINE_ORDER = {"axion": 0, "sqlite": 1, "postgres": 2}
WORKLOAD_ORDER = {
    "bulk_insert": 0,
    "individual_insert": 1,
    "point_select": 2,
    "indexed_range": 3,
    "aggregate_group_by": 4,
    "mixed_read_write": 5,
}


def render_markdown(payload: dict[str, Any]) -> str:
    params = payload["parameters"]
    lines = [
        "# AxionDB External Benchmark Comparison",
        "",
        f"- Generated (UTC): {payload['generated_at_utc']}",
        f"- Parameters: `rows={params['rows']}`, `repeat={params['repeat']}`, "
        f"`seed={params['seed']}`, `batch_size={params['batch_size']}`",
        f"- Query plan SHA-256 (deterministic): `{params['combined_statement_plan_sha256']}`",
        f"- Python: {payload['environment']['python']}; platform: "
        f"{payload['environment']['platform']}; SQLite: "
        f"{payload['environment']['sqlite_version']}",
        "",
        "| Workload | Engine | Ops/s | p50 (ms) | p95 (ms) | p99 (ms) | Ops | Unit |",
        "| --- | --- | ---: | ---: | ---: | ---: | ---: | --- |",
    ]
    results = sorted(
        payload["results"],
        key=lambda r: (WORKLOAD_ORDER.get(r["workload"], 99),
                       ENGINE_ORDER.get(r["engine"], 99)),
    )
    for r in results:
        lat = r["latency_ms"]
        lines.append(
            f"| {r['workload']} | {r['engine']} | {r['ops_per_sec']:,.2f} | "
            f"{lat['p50']:.4f} | {lat['p95']:.4f} | {lat['p99']:.4f} | "
            f"{r['ops']} | {r['unit']} |"
        )
    lines += [
        "",
        "## Workload Parameters",
        "",
        "| Workload | Ops | Description | Parameters |",
        "| --- | ---: | --- | --- |",
    ]
    for name in sorted(payload["workload_specs"], key=lambda n: WORKLOAD_ORDER.get(n, 99)):
        spec = payload["workload_specs"][name]
        param_str = ", ".join(f"`{k}={v}`" for k, v in spec["params"].items())
        lines.append(
            f"| {name} | {spec['ops']} | {spec['description']} | {param_str} |"
        )
    lines += ["", "## Engine Notes", ""]
    for name, info in payload["environment"]["engines"].items():
        details = "; ".join(f"{k}: {v}" for k, v in info.items())
        lines.append(f"- **{name}**: {details}")
    skipped = payload.get("skipped", {})
    if skipped:
        lines += ["", "## Skipped", ""]
        for name, reason in skipped.items():
            lines.append(f"- **{name}**: {reason}")
    lines += ["", "## Notes", ""]
    for note in payload.get("notes", []):
        lines.append(f"- {note}")
    lines.append("")
    return "\n".join(lines)


def positive_int(value: str) -> int:
    parsed = int(value)
    if parsed < 1:
        raise argparse.ArgumentTypeError("must be >= 1")
    return parsed


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Benchmark AxionDB vs SQLite (and optional PostgreSQL) over comparable workloads.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--rows", type=positive_int, default=1000,
                        help="dataset rows per workload (default: 1000)")
    parser.add_argument("--repeat", type=positive_int, default=100,
                        help="timed query/mixed operations per query workload (default: 100)")
    parser.add_argument("--seed", type=int, default=42,
                        help="deterministic seed for data and query parameters (default: 42)")
    parser.add_argument("--batch-size", type=positive_int, default=100,
                        help="rows per bulk_insert statement (default: 100)")
    parser.add_argument("--axion-bin", default="axion",
                        help="axion binary used to launch `axion serve` (default: axion on PATH)")
    parser.add_argument("--axion-addr", default=None,
                        help="use an already-running AxionDB PGWire server at host:port")
    parser.add_argument("--axion-password", default=None,
                        help="optional cleartext password for --axion-addr (not needed by default `axion serve`)")
    parser.add_argument("--skip-axion", action="store_true",
                        help="skip AxionDB benchmarks")
    parser.add_argument("--skip-sqlite", action="store_true",
                        help="skip SQLite benchmarks")
    parser.add_argument("--postgres-url", default=None,
                        help="optional PostgreSQL connection URL/conninfo for comparison")
    parser.add_argument("--pg-bin", default=None,
                        help="path/name of psql executable for the PostgreSQL fallback")
    parser.add_argument("--json-out", default=None,
                        help="write machine-readable JSON results to this path")
    parser.add_argument("--markdown-out", default=None,
                        help="write markdown results table to this path")
    parser.add_argument("--self-check", action="store_true",
                        help="run stdlib-only determinism/percentile/protocol helper checks and exit")
    return parser


def self_check() -> int:
    plans_a = build_plans(rows=37, repeat=11, seed=7, batch_size=10)
    plans_b = build_plans(rows=37, repeat=11, seed=7, batch_size=10)
    assert [p.statement_plan_sha256() for p in plans_a] == [
        p.statement_plan_sha256() for p in plans_b
    ], "workload plan must be deterministic"
    assert len(plans_a) == 6
    by_name = {p.name: p for p in plans_a}
    assert len(by_name["bulk_insert"].timed) == 4  # ceil(37 / 10)
    assert len(by_name["individual_insert"].timed) == 37
    assert len(by_name["point_select"].timed) == 11
    assert len(by_name["indexed_range"].timed) == 11
    assert len(by_name["aggregate_group_by"].timed) == 11
    assert len(by_name["mixed_read_write"].timed) == 11
    assert by_name["mixed_read_write"].params["writes"] == 5
    assert by_name["mixed_read_write"].params["reads"] == 6
    assert percentile_nearest_rank([1.0, 2.0, 3.0, 4.0], 50) == 2.0
    assert percentile_nearest_rank([1.0, 2.0, 3.0, 4.0], 95) == 4.0
    assert parse_host_port("127.0.0.1:5432") == ("127.0.0.1", 5432)
    assert parse_host_port("[::1]:5432") == ("::1", 5432)
    assert PgWireClient._decode_error(b"SERROR\x00C23505\x00Mduplicate\x00\x00") == (
        "23505", "duplicate"
    )
    print("self-check: OK")
    return 0


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.self_check:
        return self_check()
    if args.skip_axion and args.skip_sqlite and not args.postgres_url:
        print("error: --skip-axion and --skip-sqlite leave no engine to benchmark; "
              "provide --postgres-url or unskip one", file=sys.stderr)
        return 2

    plans = build_plans(args.rows, args.repeat, args.seed, args.batch_size)
    plan_sha = hashlib.sha256(
        "".join(p.statement_plan_sha256() for p in plans).encode()
    ).hexdigest()

    results: list[dict[str, Any]] = []
    skipped: dict[str, str] = {}
    engine_infos: dict[str, dict[str, Any]] = {}

    # --- SQLite -----------------------------------------------------------
    if not args.skip_sqlite:
        with tempfile.TemporaryDirectory(prefix="axion-bench-sqlite-") as sqlite_dir:
            sqlite_engine = SqliteEngine(sqlite_dir)
            try:
                for plan in plans:
                    results.append(run_timed_workload("sqlite", sqlite_engine, plan))
                engine_infos["sqlite"] = sqlite_engine.info
            finally:
                sqlite_engine.close()
    else:
        skipped["sqlite"] = "requested via --skip-sqlite"

    # --- AxionDB ----------------------------------------------------------
    if not args.skip_axion:
        server: AxionServerProcess | None = None
        client: PgWireClient | None = None
        try:
            if args.axion_addr:
                host, port = parse_host_port(args.axion_addr)
                axion_info = {
                    "mode": "external --axion-addr",
                    "addr": args.axion_addr,
                    "client": "stdlib PGWire v3 client",
                }
            else:
                binary = args.axion_bin
                resolved = shutil.which(binary) if os.sep not in binary else binary
                if not resolved or not os.path.exists(resolved):
                    raise RuntimeError(
                        f"axion binary not found: {binary!r}; pass --axion-bin <path>, "
                        "use --axion-addr, or pass --skip-axion"
                    )
                server = AxionServerProcess(resolved)
                host, port = server.start()
                axion_info = {
                    "mode": "launched `axion serve` on ephemeral port with temp data dir",
                    "binary": resolved,
                    "client": "stdlib PGWire v3 client",
                }
            client = connect_pg(
                host, port, "axion", "axion", args.axion_password, timeout=30.0
            )
            axion_engine = AxionEngine(client, axion_info)
            try:
                for plan in plans:
                    results.append(run_timed_workload("axion", axion_engine, plan))
                engine_infos["axion"] = axion_engine.info
            finally:
                axion_engine.close()
                client = None
        except Exception:
            if client is not None:
                client.close()
            raise
        finally:
            if server is not None:
                server.stop()
    else:
        skipped["axion"] = "requested via --skip-axion"

    # --- Optional PostgreSQL ---------------------------------------------
    psycopg_available = None
    if args.postgres_url:
        for name in ("psycopg", "psycopg2"):
            try:
                psycopg_available = (name, __import__(name))
                break
            except ImportError:
                continue
    if args.postgres_url and psycopg_available is not None:
        pg_name, pg_module = psycopg_available
        pg_engine = PostgresPsycopgEngine(args.postgres_url, pg_name, pg_module)
        try:
            for plan in plans:
                results.append(run_timed_workload("postgres", pg_engine, plan))
            engine_infos["postgres"] = pg_engine.info
        finally:
            pg_engine.close()
    elif args.postgres_url or args.pg_bin:
        psql_bin = args.pg_bin or shutil.which("psql")
        if psql_bin and (shutil.which(psql_bin) or os.path.exists(psql_bin)):
            pg_engine = PostgresPsqlEngine(psql_bin, args.postgres_url)
            for plan in plans:
                results.append(run_timed_workload("postgres", pg_engine, plan))
            engine_infos["postgres"] = pg_engine.info
        elif args.pg_bin:
            skipped["postgres"] = f"not run: psql executable not found: {args.pg_bin}"
        else:
            skipped["postgres"] = (
                "not run: psycopg/psycopg2 not installed and psql not found; "
                "install psycopg or pass --pg-bin <psql>"
            )
    else:
        skipped["postgres"] = (
            "not requested (optional; pass --postgres-url; uses psycopg/psycopg2 "
            "or psql via --pg-bin/PATH)"
        )

    payload: dict[str, Any] = {
        "schema_version": 1,
        "generated_at_utc": _dt.datetime.now(_dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "environment": {
            "python": sys.version.split()[0],
            "platform": platform.platform(),
            "sqlite_version": sqlite3.sqlite_version,
            "engines": engine_infos,
        },
        "parameters": {
            "rows": args.rows,
            "repeat": args.repeat,
            "seed": args.seed,
            "batch_size": args.batch_size,
            "group_cardinality": GROUP_CARDINALITY,
            "range_span": RANGE_SPAN,
            "preload_batch_size": min(PRELOAD_BATCH_SIZE, max(1, args.batch_size)),
            "mixed_read_write_pattern": "alternating 50/50 point SELECT / single-row INSERT",
            "latency_percentile_method": "nearest-rank",
            "timing_unit": "ms",
            "durability": "autocommit statements; SQLite defaults; AxionDB serve defaults",
            "combined_statement_plan_sha256": plan_sha,
        },
        "workload_specs": {
            p.name: {
                "table": p.table,
                "index": p.index_name,
                "description": p.description,
                "unit": p.unit,
                "ops": len(p.timed),
                "params": p.params,
                "setup_statement_count": len(p.setup),
                "preload_statement_count": len(p.preload),
                "statement_plan_sha256": p.statement_plan_sha256(),
            }
            for p in plans
        },
        "results": sorted(
            results,
            key=lambda r: (WORKLOAD_ORDER.get(r["workload"], 99),
                           ENGINE_ORDER.get(r["engine"], 99)),
        ),
        "skipped": skipped,
        "notes": [
            "AxionDB is a single node reached over TCP PGWire; SQLite is embedded via Python sqlite3, so client/IPC overhead is included for AxionDB.",
            "The Python PGWire client sets TCP_NODELAY and best-effort Linux TCP_QUICKACK while reading; without TCP_QUICKACK, AxionDB's current multi-write PGWire framing showed ~40 ms delayed-ACK stalls per statement on this host (also observed with psql).",
            "Schema creation and read-workload preload are untimed; insert workloads time inserts into an empty table with the index present.",
            "ops/s for bulk_insert counts multi-row INSERT statements (each up to batch_size rows); see rows_per_sec in JSON.",
            "Queries were executed successfully but result sets were not cross-validated between engines.",
            "Small local runs are non-authoritative; use a release build, larger --rows, and more --repeat for meaningful comparisons.",
        ],
    }

    markdown = render_markdown(payload)
    if args.json_out:
        out_path = Path(args.json_out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(payload, indent=2, sort_keys=False) + "\n", encoding="utf-8")
    if args.markdown_out:
        out_path = Path(args.markdown_out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(markdown, encoding="utf-8")
    sys.stdout.write(markdown)
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (RuntimeError, ValueError, PgWireError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        raise SystemExit(1)
