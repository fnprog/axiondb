#!/usr/bin/env python3
"""Deterministic differential SQL correctness test: AxionDB vs SQLite.

Uses only the Python standard library. AxionDB is started as a temporary
`axion serve` instance on an ephemeral loopback port with a temporary data
directory and spoken to through the minimal PostgreSQL wire v3 client copied
from ``scripts/bench_compare.py``. SQLite uses the stdlib ``sqlite3`` module
on an in-memory database.

Methodology:
- One deterministic schema and dataset are generated from ``--seed`` and
  ``--rows``. Both engines receive identical DDL, data, and SQL text except
  where a dialect difference is explicitly annotated (materialized views use a
  plain SQLite VIEW plus Axion REFRESH MATERIALIZED VIEW).
- Read-only query cases run against shared base tables. Stateful cases use
  dedicated table/view names and execute the same statement sequence on both
  engines (transactions, constraints/upsert, views, materialized views).
- Values are compared after documented type normalization:
  * Column names are compared case-insensitively; type OIDs/affinities are not
    compared.
  * PGWire text booleans ``t``/``f`` (Axion type OID 16) become ``1``/``0`` to
    match SQLite integer booleans.
  * Numeric cells are canonicalized through ``Decimal`` so ``20`` == ``20.0``;
    there is no epsilon tolerance and non-finite floats are not used.
  * Text/date/timestamp cells are compared as exact strings (ISO formats).
  * Queries without ORDER BY have their result rows sorted canonically before
    comparison; ORDER BY cases compare row order exactly.
- SQLite is configured with ``PRAGMA foreign_keys = ON`` and
  ``PRAGMA case_sensitive_like = ON`` so FK enforcement and ASCII LIKE case
  sensitivity match AxionDB. Data is ASCII-only; locale/Unicode collation
  differences are not asserted (column/index DDL and expression ASCII COLLATE
  NOCASE/BINARY are covered).
- Known dialect differences are skipped with an explicit reason and reported:
  ILIKE (SQLite lacks it), typed DATE/TIMESTAMP literals (SQLite rejects
  ``DATE '...'`` syntax), raw boolean literal output (PG ``t``/``f`` vs
  SQLite ``1``/``0``), and INTERSECT ALL/EXCEPT ALL. Scalar subqueries in the
  SELECT projection list, COUNT(DISTINCT ...), ON CONFLICT expression updates
  with ``excluded`` references, ASCII ``COLLATE NOCASE`` expressions, and
  column/index DDL ``COLLATE NOCASE``/``BINARY`` (including unique/PK/index
  storage) are covered in the main matrix.

This is a focused, non-exhaustive differential matrix, not a complete SQL
conformance suite.

Usage:
  python3 scripts/sql_diff_sqlite.py --axion-bin target/debug/axion \\
      --rows 32 --seed 42 --json-out sql-diff.json

  python3 scripts/sql_diff_sqlite.py --self-check

  # Deterministic randomized differential fuzz over generated queries and
  # stateful DML/transaction scenarios (seed controls the generators):
  python3 scripts/sql_diff_sqlite.py --axion-bin target/debug/axion \
      --seed 42 --fuzz 500 --json-out sql-fuzz.json
"""

from __future__ import annotations

import argparse
import datetime as _dt
import json
import math
import os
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
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

PROTOCOL_V3 = 196608
BOOL_OID = 16
NUMERIC_OIDS = {20, 21, 23, 700, 701, 1700}
NUMERIC_RE = re.compile(r"^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$")


# ---------------------------------------------------------------------------
# Minimal PostgreSQL wire protocol v3 client (copied/trimmed from
# scripts/bench_compare.py; adds column type OIDs to PgResult)
# ---------------------------------------------------------------------------


class PgWireError(RuntimeError):
    pass


@dataclass
class PgResult:
    columns: list[str] = field(default_factory=list)
    types: list[int] = field(default_factory=list)
    rows: list[list[str | None]] = field(default_factory=list)
    command: str | None = None


class PgWireClient:
    def __init__(self, host: str, port: int, user: str = "axion",
                 database: str = "axion", timeout: float = 120.0):
        self.host = host
        self.port = port
        self.user = user
        self.database = database
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.sock.settimeout(timeout)
        try:
            self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass
        self._quickack = hasattr(socket, "TCP_QUICKACK")
        self._file = self.sock.makefile("rb")
        self._startup()

    def _send(self, tag: bytes | None, body: bytes) -> None:
        if tag is None:
            packet = struct.pack("!I", len(body) + 4) + body
        else:
            packet = tag + struct.pack("!I", len(body) + 4) + body
        self.sock.sendall(packet)

    def _recv_exact(self, n: int) -> bytes:
        if self._quickack:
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

    def _startup(self) -> None:
        params = (
            b"user\x00" + self.user.encode("utf-8") + b"\x00"
            b"database\x00" + self.database.encode("utf-8") + b"\x00"
            b"application_name\x00sql_diff_sqlite.py\x00"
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
                raise PgWireError(
                    f"unsupported authentication type {auth_type}; "
                    "this harness targets local unauthenticated `axion serve`"
                )
            if tag == b"E":
                code, message = self._decode_error(body)
                raise PgWireError(f"startup rejected: {code} {message}")
            if tag == b"Z":
                return
            # S (ParameterStatus), K (BackendKeyData), N (Notice) are ignored.

    def query(self, sql: str) -> PgResult:
        self._send(b"Q", sql.encode("utf-8") + b"\x00")
        columns: list[str] = []
        types: list[int] = []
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
                parsed_types: list[int] = []
                for _ in range(count):
                    end = body.find(b"\x00", pos)
                    if end < 0:
                        raise PgWireError("truncated RowDescription column name")
                    parsed_columns.append(body[pos:end].decode("utf-8", "replace"))
                    pos = end + 1
                    if pos + 18 > len(body):
                        raise PgWireError("truncated RowDescription column metadata")
                    # table oid (4), attr (2), type oid (4), type size (2),
                    # type modifier (4), format code (2)
                    parsed_types.append(struct.unpack("!I", body[pos + 6:pos + 10])[0])
                    pos += 18
                columns = parsed_columns
                types = parsed_types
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
        if error is not None:
            raise PgWireError(f"{error[0]}: {error[1]} (SQL: {sql[:200]})")
        return PgResult(columns=columns, types=types, rows=rows, command=command)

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
               timeout: float = 30.0) -> PgWireClient:
    deadline = time.monotonic() + timeout
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            return PgWireClient(host, port, user, database)
        except (OSError, PgWireError) as exc:
            last_error = exc
            if isinstance(exc, PgWireError) and "closed" not in str(exc):
                raise
            time.sleep(0.05)
    raise PgWireError(f"could not connect to {host}:{port}: {last_error}")


class AxionServerProcess:
    """Launch `axion serve` on ephemeral loopback with a temp data directory."""

    def __init__(self, binary: str):
        self.binary = binary
        self.data_dir: str | None = None
        self.proc: subprocess.Popen[str] | None = None
        self.addr: tuple[str, int] | None = None
        self._stdout_lines: queue.Queue[str] = queue.Queue()
        self._stderr_lines: list[str] = []
        self._threads: list[threading.Thread] = []

    def start(self, ready_timeout: float = 30.0) -> tuple[str, int]:
        self.data_dir = tempfile.mkdtemp(prefix="axion-sqldiff-data-")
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

        def pump(stream: Any, collect: Any) -> None:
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
                time.sleep(0.05)
                detail = " | ".join(self._stderr_lines[-5:]) or "no stderr output"
                raise RuntimeError(
                    f"axion serve exited early with {self.proc.returncode}: {detail}"
                )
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
# Deterministic dataset
# ---------------------------------------------------------------------------


@dataclass
class Employee:
    id: int
    dept_id: int | None
    name: str
    salary: int
    bonus: int | None
    grade: str | None
    hired_on: str
    hired_ts: str
    active: bool


def sql_literal(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


def generate_dataset(rows: int, seed: int) -> tuple[list[tuple[int, str]], list[Employee]]:
    if rows < 1:
        raise ValueError("rows must be positive")
    rng = random.Random(f"{seed}:data")
    departments = [
        (1, "Engineering"),
        (2, "Sales"),
        (3, "Operations"),
        (4, "Support"),
        (5, "Research"),
    ]
    bases = ["Alice", "alice", "Bob", "bob", "Carol", "carol", "Dave", "dave", "Eve", "eve"]
    start = _dt.date(2018, 1, 1)
    employees: list[Employee] = []
    for i in range(1, rows + 1):
        base = bases[(i - 1) % len(bases)]
        name = f"{base} {i:03d}"
        dept_id = None if i % 5 == 0 else ((i - 1) % 5) + 1
        salary = 30000 + rng.randrange(0, 50000)
        bonus = None if i % 3 == 0 else rng.randrange(0, 10000, 500)
        grade = None if i % 4 == 0 else rng.choice(["A", "B", "C"])
        hired_on = start + _dt.timedelta(days=rng.randrange(0, 2500))
        secs = rng.randrange(0, 24 * 3600)
        hired_ts = (
            f"{hired_on.isoformat()} "
            f"{secs // 3600:02d}:{(secs % 3600) // 60:02d}:{secs % 60:02d}"
        )
        active = bool(rng.randrange(2))
        employees.append(Employee(
            id=i,
            dept_id=dept_id,
            name=name,
            salary=salary,
            bonus=bonus,
            grade=grade,
            hired_on=hired_on.isoformat(),
            hired_ts=hired_ts,
            active=active,
        ))

    # Keep per-dept AVG(salary) an exact integer so both engines compare
    # exactly without relying on floating-point formatting or tolerance.
    by_dept: dict[int | None, list[int]] = {}
    for idx, emp in enumerate(employees):
        by_dept.setdefault(emp.dept_id, []).append(idx)
    for idxs in by_dept.values():
        total = sum(employees[i].salary for i in idxs)
        remainder = total % len(idxs)
        if remainder:
            employees[idxs[-1]].salary += len(idxs) - remainder
    return departments, employees


def schema_statements() -> list[str]:
    return [
        "DROP TABLE IF EXISTS employees",
        "DROP TABLE IF EXISTS departments",
        (
            "CREATE TABLE departments ("
            "id INT PRIMARY KEY, name TEXT NOT NULL)"
        ),
        (
            "CREATE TABLE employees ("
            "id INT PRIMARY KEY, "
            "dept_id INT, "
            "name TEXT NOT NULL, "
            "salary INT NOT NULL CHECK (salary >= 0), "
            "bonus INT, "
            "grade TEXT, "
            "hired_on DATE, "
            "hired_ts TIMESTAMP, "
            "active BOOL NOT NULL, "
            "FOREIGN KEY (dept_id) REFERENCES departments(id))"
        ),
    ]


def data_statements(departments: list[tuple[int, str]],
                    employees: list[Employee]) -> list[str]:
    stmts: list[str] = []
    dept_values = ", ".join(
        f"({dept_id}, {sql_literal(name)})" for dept_id, name in departments
    )
    stmts.append(f"INSERT INTO departments (id, name) VALUES {dept_values}")

    def employee_tuple(emp: Employee) -> str:
        dept = "NULL" if emp.dept_id is None else str(emp.dept_id)
        bonus = "NULL" if emp.bonus is None else str(emp.bonus)
        grade = "NULL" if emp.grade is None else sql_literal(emp.grade)
        active = "TRUE" if emp.active else "FALSE"
        return (
            f"({emp.id}, {dept}, {sql_literal(emp.name)}, {emp.salary}, "
            f"{bonus}, {grade}, {sql_literal(emp.hired_on)}, "
            f"{sql_literal(emp.hired_ts)}, {active})"
        )

    chunk_size = 40
    for start in range(0, len(employees), chunk_size):
        chunk = employees[start:start + chunk_size]
        values = ", ".join(employee_tuple(emp) for emp in chunk)
        stmts.append(
            "INSERT INTO employees "
            "(id, dept_id, name, salary, bonus, grade, hired_on, hired_ts, active) "
            f"VALUES {values}"
        )
    return stmts


# ---------------------------------------------------------------------------
# Result normalization and comparison
# ---------------------------------------------------------------------------


def canonical_number(text: str) -> str:
    try:
        value = Decimal(text)
    except InvalidOperation:
        return text
    if not value.is_finite():
        return text
    if value == value.to_integral_value():
        return str(int(value))
    normalized = format(value.normalize(), "f")
    if "." in normalized:
        normalized = normalized.rstrip("0").rstrip(".")
    return normalized


def canonical_axion_cell(value: str | None, type_oid: int | None) -> str | None:
    if value is None:
        return None
    if type_oid == BOOL_OID:
        if value == "t":
            return "1"
        if value == "f":
            return "0"
    if type_oid in NUMERIC_OIDS and NUMERIC_RE.match(value):
        return canonical_number(value)
    return value


def canonical_sqlite_cell(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, bool):
        return "1" if value else "0"
    if isinstance(value, int):
        return canonical_number(str(value))
    if isinstance(value, float):
        if math.isnan(value) or math.isinf(value):
            return repr(value)
        return canonical_number(repr(value))
    if isinstance(value, str):
        return value
    if isinstance(value, (bytes, bytearray)):
        return "hex:" + bytes(value).hex()
    return str(value)


def normalize_columns(columns: list[str]) -> list[str]:
    return [col.strip().lower() for col in columns]


def row_sort_key(row: tuple[str | None, ...]) -> tuple[tuple[int, str], ...]:
    return tuple((0, "") if cell is None else (1, cell) for cell in row)


@dataclass
class NormalizedResult:
    columns: list[str]
    rows: list[tuple[str | None, ...]]

    def as_dict(self) -> dict[str, Any]:
        return {
            "columns": self.columns,
            "rows": [list(row) for row in self.rows],
        }


def normalize_axion_result(result: PgResult, ordered: bool) -> NormalizedResult:
    columns = normalize_columns(result.columns)
    rows: list[tuple[str | None, ...]] = []
    for raw_row in result.rows:
        row = []
        for idx, cell in enumerate(raw_row):
            oid = result.types[idx] if idx < len(result.types) else None
            row.append(canonical_axion_cell(cell, oid))
        rows.append(tuple(row))
    if not ordered:
        rows.sort(key=row_sort_key)
    return NormalizedResult(columns=columns, rows=rows)


def normalize_sqlite_result(columns: list[str], raw_rows: list[tuple[Any, ...]],
                            ordered: bool) -> NormalizedResult:
    norm_columns = normalize_columns(columns)
    rows = [tuple(canonical_sqlite_cell(cell) for cell in raw) for raw in raw_rows]
    if not ordered:
        rows.sort(key=row_sort_key)
    return NormalizedResult(columns=norm_columns, rows=rows)


def compare_normalized(axion: NormalizedResult, sqlite: NormalizedResult,
                       ordered: bool) -> tuple[bool, str | None, dict[str, Any] | None]:
    if len(axion.columns) != len(sqlite.columns):
        return (
            False,
            f"column count differs: axion={len(axion.columns)} sqlite={len(sqlite.columns)}",
            None,
        )
    if normalize_columns(axion.columns) != normalize_columns(sqlite.columns):
        return (
            False,
            f"column names differ: axion={axion.columns} sqlite={sqlite.columns}",
            None,
        )
    if len(axion.rows) != len(sqlite.rows):
        return (
            False,
            f"row count differs: axion={len(axion.rows)} sqlite={len(sqlite.rows)}",
            {"axion_rows": len(axion.rows), "sqlite_rows": len(sqlite.rows)},
        )
    for idx, (left, right) in enumerate(zip(axion.rows, sqlite.rows)):
        if left != right:
            return (
                False,
                f"row {idx} differs" + ("" if ordered else " (after canonical sort)"),
                {
                    "row_index": idx,
                    "axion": list(left),
                    "sqlite": list(right),
                },
            )
    return True, None, None


# ---------------------------------------------------------------------------
# Test case model
# ---------------------------------------------------------------------------


@dataclass
class Step:
    sql: str | dict[str, str]
    compare: bool = True
    expect_error: bool = False
    ordered: bool | None = None
    only: str | None = None  # "axion" or "sqlite" for annotated dialect steps


@dataclass
class Case:
    name: str
    category: str
    steps: list[Step]
    ordered: bool = False
    skip: str | None = None
    notes: str | None = None


def query_case(name: str, category: str, sql: str, ordered: bool = False,
               notes: str | None = None) -> Case:
    return Case(
        name=name,
        category=category,
        steps=[Step(sql=sql)],
        ordered=ordered,
        notes=notes,
    )


def skip_case(name: str, category: str, sql: str, reason: str) -> Case:
    return Case(
        name=name,
        category=category,
        steps=[Step(sql=sql)],
        skip=reason,
    )


def exec_step(sql: str | dict[str, str], *, only: str | None = None) -> Step:
    return Step(sql=sql, compare=False, only=only)


def expect_error_step(sql: str) -> Step:
    return Step(sql=sql, compare=False, expect_error=True)


def build_cases() -> list[Case]:
    cases: list[Case] = []

    # -- NULL / three-valued logic -----------------------------------------
    cat = "null_3vl"
    cases += [
        query_case("null_is_null", cat,
                   "SELECT id, bonus FROM employees WHERE bonus IS NULL ORDER BY id",
                   ordered=True),
        query_case("null_is_not_null", cat,
                   "SELECT id, bonus FROM employees WHERE bonus IS NOT NULL ORDER BY id",
                   ordered=True),
        query_case("null_eq_null_excludes_all", cat,
                   "SELECT id FROM employees WHERE bonus = NULL ORDER BY id",
                   ordered=True),
        query_case("null_ne_excludes_nulls", cat,
                   "SELECT id FROM employees WHERE bonus <> 1000 ORDER BY id",
                   ordered=True),
        query_case("null_not_eq", cat,
                   "SELECT id FROM employees WHERE NOT (bonus = 1000) ORDER BY id",
                   ordered=True),
        query_case("null_or_is_null", cat,
                   "SELECT id FROM employees WHERE bonus = 1000 OR bonus IS NULL ORDER BY id",
                   ordered=True),
        query_case("null_not_conjunction", cat,
                   "SELECT id FROM employees WHERE NOT (grade = 'A' AND bonus IS NOT NULL) "
                   "ORDER BY id",
                   ordered=True),
        query_case("null_and_or_precedence", cat,
                   "SELECT id FROM employees WHERE dept_id = 1 OR dept_id = 2 AND salary > 50000 "
                   "ORDER BY id",
                   ordered=True),
        query_case("null_paren_precedence", cat,
                   "SELECT id FROM employees WHERE (dept_id = 1 OR dept_id = 2) AND salary > 50000 "
                   "ORDER BY id",
                   ordered=True),
        query_case("null_unordered_filter", cat,
                   "SELECT id, dept_id FROM employees WHERE dept_id IS NOT NULL",
                   ordered=False),
    ]

    # -- LIKE (SQLite LIKE is forced case-sensitive) -----------------------
    cat = "like"
    cases += [
        query_case("like_upper_prefix", cat,
                   "SELECT id, name FROM employees WHERE name LIKE 'A%' ORDER BY id",
                   ordered=True,
                   notes="SQLite PRAGMA case_sensitive_like=ON aligns ASCII LIKE case sensitivity."),
        query_case("like_lower_prefix", cat,
                   "SELECT id, name FROM employees WHERE name LIKE 'a%' ORDER BY id",
                   ordered=True),
        query_case("like_underscore_wildcard", cat,
                   "SELECT id, name FROM employees WHERE name LIKE '_____ 0%' ORDER BY id",
                   ordered=True),
        query_case("like_contains", cat,
                   "SELECT id, name FROM employees WHERE name LIKE '%e 0%' ORDER BY id",
                   ordered=True),
        query_case("like_null_column", cat,
                   "SELECT id FROM employees WHERE grade LIKE 'A%' ORDER BY id",
                   ordered=True),
        query_case("not_like_excludes_null", cat,
                   "SELECT id, grade FROM employees WHERE grade NOT LIKE 'A%' ORDER BY id",
                   ordered=True),
        query_case("like_lower_function", cat,
                   "SELECT id FROM employees WHERE LOWER(name) LIKE 'a%' ORDER BY id",
                   ordered=True,
                   notes="Portable case-insensitive alternative to ILIKE."),
    ]

    # -- IN / BETWEEN ------------------------------------------------------
    cat = "in_between"
    cases += [
        query_case("in_list_with_null", cat,
                   "SELECT id FROM employees WHERE id IN (1, 3, 5, NULL) ORDER BY id",
                   ordered=True),
        query_case("not_in_with_null", cat,
                   "SELECT id FROM employees WHERE id NOT IN (1, NULL) ORDER BY id",
                   ordered=True),
        query_case("in_subquery", cat,
                   "SELECT id FROM employees WHERE dept_id IN "
                   "(SELECT id FROM departments WHERE name <> 'Sales') ORDER BY id",
                   ordered=True),
        query_case("not_in_subquery_nonnull", cat,
                   "SELECT id FROM employees WHERE id NOT IN "
                   "(SELECT dept_id FROM employees WHERE dept_id IS NOT NULL AND dept_id > 1) "
                   "ORDER BY id",
                   ordered=True),
        query_case("between_inclusive", cat,
                   "SELECT id FROM employees WHERE salary BETWEEN 45000 AND 60000 ORDER BY id",
                   ordered=True),
        query_case("not_between_nulls", cat,
                   "SELECT id FROM employees WHERE bonus NOT BETWEEN 500 AND 1500 ORDER BY id",
                   ordered=True),
        query_case("between_null_bound", cat,
                   "SELECT id FROM employees WHERE bonus BETWEEN NULL AND 1500 ORDER BY id",
                   ordered=True),
        query_case("between_null_bound_not_between", cat,
                   "SELECT id FROM employees WHERE bonus NOT BETWEEN NULL AND 1500 ORDER BY id",
                   ordered=True,
                   notes="3VL: x NOT BETWEEN NULL AND 1500 is true when x > 1500."),
    ]

    # -- Joins -------------------------------------------------------------
    cat = "joins"
    cases += [
        query_case("inner_join", cat,
                   "SELECT e.id, e.name, d.name AS dept_name FROM employees e "
                   "INNER JOIN departments d ON e.dept_id = d.id ORDER BY e.id",
                   ordered=True),
        query_case("left_join_employees", cat,
                   "SELECT e.id, d.name AS dept_name FROM employees e "
                   "LEFT JOIN departments d ON e.dept_id = d.id ORDER BY e.id",
                   ordered=True),
        query_case("left_join_departments", cat,
                   "SELECT d.id, d.name, e.id AS employee_id FROM departments d "
                   "LEFT JOIN employees e ON e.dept_id = d.id ORDER BY d.id, e.id",
                   ordered=True),
        query_case("left_join_aggregate", cat,
                   "SELECT d.name, COUNT(e.id) AS employee_count, "
                   "SUM(e.salary) AS total_salary FROM departments d "
                   "LEFT JOIN employees e ON e.dept_id = d.id "
                   "GROUP BY d.name ORDER BY d.name",
                   ordered=True),
        query_case("join_where_filter", cat,
                   "SELECT e.id, d.name AS dept_name FROM employees e "
                   "JOIN departments d ON e.dept_id = d.id "
                   "WHERE d.name LIKE 'S%' ORDER BY e.id",
                   ordered=True),
        query_case("join_unordered", cat,
                   "SELECT e.id, d.name AS dept_name FROM employees e "
                   "INNER JOIN departments d ON e.dept_id = d.id",
                   ordered=False),
    ]

    # -- GROUP BY / HAVING / aggregates ------------------------------------
    cat = "group_by"
    cases += [
        query_case("group_basic_aggregates", cat,
                   "SELECT dept_id, COUNT(*) AS row_count, COUNT(bonus) AS bonus_count, "
                   "SUM(salary) AS salary_sum, MIN(salary) AS salary_min, "
                   "MAX(salary) AS salary_max, AVG(salary) AS salary_avg "
                   "FROM employees GROUP BY dept_id ORDER BY dept_id",
                   ordered=True,
                   notes="Per-dept salary averages are exact integers by data construction."),
        query_case("group_having_count", cat,
                   "SELECT dept_id, COUNT(*) AS row_count FROM employees "
                   "GROUP BY dept_id HAVING COUNT(*) >= 2 ORDER BY dept_id",
                   ordered=True),
        query_case("group_having_sum", cat,
                   "SELECT dept_id, SUM(salary) AS total FROM employees "
                   "GROUP BY dept_id HAVING SUM(salary) > 50000 ORDER BY dept_id",
                   ordered=True),
        query_case("group_aggregate_expressions", cat,
                   "SELECT dept_id, SUM(salary) + 1 AS s1, COUNT(*) * 2 AS c2, "
                   "COALESCE(SUM(bonus), 0) AS bonus_or_zero, "
                   "CAST(SUM(salary) AS TEXT) AS sum_text, "
                   "MIN(salary) + MAX(salary) AS min_max "
                   "FROM employees GROUP BY dept_id ORDER BY dept_id",
                   ordered=True),
        query_case("group_having_aggregate_expression", cat,
                   "SELECT dept_id, COUNT(*) AS n, SUM(salary) + 1 AS total_plus "
                   "FROM employees GROUP BY dept_id "
                   "HAVING COALESCE(SUM(bonus), 0) >= 0 AND COUNT(*) * 2 >= 2 "
                   "ORDER BY SUM(salary) DESC, dept_id",
                   ordered=True),
        query_case("global_aggregate_expressions", cat,
                   "SELECT COUNT(*) + 1 AS n1, SUM(salary) - COUNT(*) AS s_adjust, "
                   "COALESCE(AVG(salary), 0) * 2 AS avg2 "
                   "FROM employees WHERE id > 0",
                   ordered=True),
        query_case("aggregate_expression_case_argument", cat,
                   "SELECT dept_id, SUM(CASE WHEN bonus IS NULL THEN 0 ELSE bonus END) AS bonus_sum "
                   "FROM employees GROUP BY dept_id ORDER BY dept_id",
                   ordered=True),
        query_case("group_multi_key", cat,
                   "SELECT dept_id, grade, COUNT(*) AS row_count FROM employees "
                   "GROUP BY dept_id, grade ORDER BY dept_id, grade",
                   ordered=True),
        query_case("group_by_grade", cat,
                   "SELECT grade, COUNT(*) AS row_count, SUM(salary) AS total "
                   "FROM employees GROUP BY grade ORDER BY grade",
                   ordered=True),
        query_case("count_distinct_global", cat,
                   "SELECT COUNT(*) AS n, COUNT(DISTINCT bonus) AS db, "
                   "COUNT(DISTINCT grade) AS dg FROM employees",
                   ordered=True),
        query_case("count_distinct_grouped", cat,
                   "SELECT dept_id, COUNT(DISTINCT grade) AS dg, "
                   "COUNT(DISTINCT bonus) AS db FROM employees "
                   "GROUP BY dept_id ORDER BY dept_id",
                   ordered=True),
        query_case("count_distinct_having_expression", cat,
                   "SELECT dept_id FROM employees GROUP BY dept_id "
                   "HAVING COUNT(DISTINCT grade) >= 1 ORDER BY dept_id",
                   ordered=True),
        query_case("count_distinct_expression_argument", cat,
                   "SELECT COUNT(DISTINCT CASE WHEN bonus IS NULL THEN 'none' "
                   "ELSE grade END) + 1 AS n FROM employees",
                   ordered=True),
        query_case("count_distinct_empty", cat,
                   "SELECT COUNT(DISTINCT bonus) AS db, COUNT(DISTINCT grade) AS dg "
                   "FROM employees WHERE id < 0",
                   ordered=True),
        query_case("group_global_empty", cat,
                   "SELECT COUNT(*) AS c_all, COUNT(bonus) AS c_bonus, "
                   "SUM(salary) AS s_salary, MIN(salary) AS min_salary, "
                   "MAX(salary) AS max_salary, AVG(salary) AS avg_salary "
                   "FROM employees WHERE id < 0",
                   ordered=True),
        query_case("group_unordered", cat,
                   "SELECT dept_id, COUNT(*) AS row_count FROM employees GROUP BY dept_id",
                   ordered=False),
    ]

    # -- DISTINCT / ORDER BY / LIMIT / OFFSET ------------------------------
    cat = "distinct_order_limit"
    cases += [
        query_case("distinct_dept", cat,
                   "SELECT DISTINCT dept_id FROM employees ORDER BY dept_id",
                   ordered=True),
        query_case("distinct_grade", cat,
                   "SELECT DISTINCT grade FROM employees ORDER BY grade",
                   ordered=True),
        query_case("distinct_multi_column", cat,
                   "SELECT DISTINCT dept_id, grade FROM employees ORDER BY dept_id, grade",
                   ordered=True),
        query_case("distinct_unordered_boolean", cat,
                   "SELECT DISTINCT active FROM employees",
                   ordered=False),
        query_case("order_multi_desc", cat,
                   "SELECT id, salary, bonus FROM employees "
                   "ORDER BY bonus DESC, id ASC",
                   ordered=True),
        query_case("order_ordinal", cat,
                   "SELECT id, name FROM employees ORDER BY 1 DESC LIMIT 3",
                   ordered=True),
        query_case("limit_only", cat,
                   "SELECT id FROM employees ORDER BY id LIMIT 5",
                   ordered=True),
        query_case("limit_offset", cat,
                   "SELECT id FROM employees ORDER BY id LIMIT 4 OFFSET 2",
                   ordered=True),
        query_case("limit_zero", cat,
                   "SELECT id FROM employees ORDER BY id LIMIT 0",
                   ordered=True),
        query_case("order_expression_alias", cat,
                   "SELECT id, salary + COALESCE(bonus, 0) AS total_comp FROM employees "
                   "ORDER BY total_comp DESC, id ASC LIMIT 5",
                   ordered=True),
    ]

    # -- Set operations ----------------------------------------------------
    cat = "set_ops"
    cases += [
        query_case("union", cat,
                   "SELECT dept_id AS x FROM employees WHERE dept_id IS NOT NULL "
                   "UNION SELECT id AS x FROM departments ORDER BY x",
                   ordered=True),
        query_case("union_all", cat,
                   "SELECT id AS x FROM employees WHERE id <= 2 "
                   "UNION ALL SELECT id AS x FROM departments ORDER BY x",
                   ordered=True),
        query_case("intersect", cat,
                   "SELECT dept_id AS x FROM employees WHERE dept_id IS NOT NULL "
                   "INTERSECT SELECT id AS x FROM departments ORDER BY x",
                   ordered=True),
        query_case("except", cat,
                   "SELECT id AS x FROM departments "
                   "EXCEPT SELECT dept_id AS x FROM employees WHERE dept_id IS NOT NULL "
                   "ORDER BY x",
                   ordered=True),
        query_case("union_in_cte", cat,
                   "WITH combined AS ("
                   "SELECT id AS x FROM departments "
                   "UNION SELECT dept_id AS x FROM employees WHERE dept_id IS NOT NULL"
                   ") SELECT x FROM combined ORDER BY x",
                   ordered=True),
    ]

    # -- CASE / CAST / arithmetic / scalar functions -----------------------
    cat = "expressions"
    cases += [
        query_case("arith_basic", cat,
                   "SELECT id, salary + 1000 AS s1, salary - COALESCE(bonus, 0) AS s2, "
                   "salary * 2 AS s3, salary / 1000 AS s4 FROM employees ORDER BY id",
                   ordered=True),
        query_case("arith_null_propagation", cat,
                   "SELECT id, salary + bonus AS plus_bonus, salary - bonus AS minus_bonus, "
                   "salary * bonus AS times_bonus FROM employees ORDER BY id",
                   ordered=True),
        query_case("arith_unary_parens", cat,
                   "SELECT id, -salary AS neg, (salary + 100) * 2 AS parens "
                   "FROM employees ORDER BY id",
                   ordered=True),
        query_case("case_searched", cat,
                   "SELECT id, CASE WHEN salary >= 60000 THEN 'high' "
                   "WHEN salary >= 45000 THEN 'mid' ELSE 'low' END AS band "
                   "FROM employees ORDER BY id",
                   ordered=True),
        query_case("case_null_handling", cat,
                   "SELECT id, CASE WHEN bonus IS NULL THEN -1 ELSE bonus END AS bonus_or_neg "
                   "FROM employees ORDER BY id",
                   ordered=True),
        query_case("case_simple", cat,
                   "SELECT id, CASE grade WHEN 'A' THEN 3 WHEN 'B' THEN 2 "
                   "WHEN 'C' THEN 1 ELSE 0 END AS grade_rank FROM employees ORDER BY id",
                   ordered=True),
        query_case("cast_values", cat,
                   "SELECT CAST(id AS TEXT) AS id_text, CAST(salary AS FLOAT) AS salary_float, "
                   "CAST(7 AS FLOAT) / 2 AS half_seven, CAST(2.9 AS INT) AS trunc_int "
                   "FROM employees WHERE id <= 3 ORDER BY id",
                   ordered=True),
        query_case("cast_text_to_int", cat,
                   "SELECT CAST('42' AS INT) AS n FROM employees WHERE id = 1",
                   ordered=True),
        query_case("scalar_functions", cat,
                   "SELECT id, LOWER(name) AS lower_name, UPPER(name) AS upper_name, "
                   "LENGTH(name) AS name_len, SUBSTR(name, 1, 3) AS prefix, "
                   "COALESCE(grade, 'none') AS grade_or_none FROM employees ORDER BY id",
                   ordered=True),
        query_case("round_function", cat,
                   "SELECT id, ROUND(10.0 / 3.0, 2) AS rounded FROM employees "
                   "WHERE id <= 3 ORDER BY id",
                   ordered=True),
    ]

    # -- Subqueries / CTEs -------------------------------------------------
    cat = "subqueries_cte"
    cases += [
        query_case("scalar_subquery_where", cat,
                   "SELECT id FROM employees "
                   "WHERE salary > (SELECT AVG(salary) FROM employees) ORDER BY id",
                   ordered=True),
        query_case("scalar_subquery_filtered", cat,
                   "SELECT id FROM employees WHERE salary > "
                   "(SELECT AVG(salary) FROM employees WHERE dept_id = 1) ORDER BY id",
                   ordered=True),
        query_case("exists_correlated", cat,
                   "SELECT e.id FROM employees e WHERE EXISTS "
                   "(SELECT 1 FROM departments d WHERE d.id = e.dept_id AND d.name = 'Sales') "
                   "ORDER BY e.id",
                   ordered=True),
        query_case("not_exists_correlated", cat,
                   "SELECT e.id FROM employees e WHERE NOT EXISTS "
                   "(SELECT 1 FROM departments d WHERE d.id = e.dept_id) ORDER BY e.id",
                   ordered=True),
        query_case("cte_single", cat,
                   "WITH dept_totals AS ("
                   "SELECT dept_id, SUM(salary) AS total FROM employees "
                   "WHERE dept_id IS NOT NULL GROUP BY dept_id"
                   ") SELECT dept_id, total FROM dept_totals "
                   "WHERE total > 100000 ORDER BY dept_id",
                   ordered=True),
        query_case("cte_chained", cat,
                   "WITH a AS ("
                   "SELECT dept_id, SUM(salary) AS total FROM employees "
                   "WHERE dept_id IS NOT NULL GROUP BY dept_id"
                   "), b AS (SELECT dept_id, total FROM a WHERE total >= 45000) "
                   "SELECT dept_id, total FROM b ORDER BY dept_id",
                   ordered=True),
        query_case("cte_join", cat,
                   "WITH dept_counts AS ("
                   "SELECT dept_id, COUNT(*) AS n FROM employees "
                   "WHERE dept_id IS NOT NULL GROUP BY dept_id"
                   ") SELECT d.name, COALESCE(c.n, 0) AS employee_count "
                   "FROM departments d LEFT JOIN dept_counts c ON c.dept_id = d.id "
                   "ORDER BY d.name",
                   ordered=True),
        query_case("scalar_subquery_projection_uncorrelated", cat,
                   "SELECT id, (SELECT MAX(salary) FROM employees) AS max_salary, "
                   "(SELECT COUNT(*) FROM departments) + 1 AS dept_count_plus "
                   "FROM employees ORDER BY id",
                   ordered=True),
        query_case("scalar_subquery_projection_correlated", cat,
                   "SELECT e.id, "
                   "(SELECT d.name FROM departments d WHERE d.id = e.dept_id) AS dept_name, "
                   "COALESCE((SELECT SUM(x.salary) FROM employees x "
                   "WHERE x.dept_id = e.dept_id), 0) AS dept_total "
                   "FROM employees e ORDER BY e.id",
                   ordered=True),
        query_case("scalar_subquery_projection_empty", cat,
                   "SELECT id, COALESCE((SELECT salary FROM employees WHERE 1 = 0), -1) AS missing "
                   "FROM employees ORDER BY id",
                   ordered=True),
    ]

    # -- Views -------------------------------------------------------------
    cat = "views"
    cases.append(Case(
        name="view_create_query_update",
        category=cat,
        steps=[
            exec_step("CREATE TABLE view_base (id INT PRIMARY KEY, grp TEXT, val INT)"),
            exec_step("INSERT INTO view_base VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30)"),
            exec_step("CREATE VIEW v_test AS SELECT grp, COUNT(*) AS n, SUM(val) AS total "
                      "FROM view_base GROUP BY grp"),
            Step(sql="SELECT grp, n, total FROM v_test ORDER BY grp"),
            exec_step("CREATE VIEW v_test_high AS SELECT grp, total FROM v_test WHERE total >= 30"),
            Step(sql="SELECT grp, total FROM v_test_high ORDER BY grp"),
            exec_step("INSERT INTO view_base VALUES (4, 'c', 40)"),
            Step(sql="SELECT grp, n, total FROM v_test ORDER BY grp"),
        ],
        ordered=True,
    ))

    # -- Materialized views (Axion) / plain view (SQLite) ------------------
    cat = "materialized_views"
    cases.append(Case(
        name="materialized_view_create_query_refresh",
        category=cat,
        notes=(
            "SQLite has no materialized views; SQLite side uses a plain VIEW that "
            "updates on query, while Axion side runs REFRESH MATERIALIZED VIEW "
            "before post-change comparisons."
        ),
        steps=[
            exec_step("CREATE TABLE mv_base (id INT PRIMARY KEY, grp TEXT, val INT)"),
            exec_step("INSERT INTO mv_base VALUES (1, 'a', 10), (2, 'b', 20)"),
            exec_step({
                "axion": "CREATE MATERIALIZED VIEW mv_test AS "
                         "SELECT grp, COUNT(*) AS n, SUM(val) AS total "
                         "FROM mv_base GROUP BY grp",
                "sqlite": "CREATE VIEW mv_test AS "
                          "SELECT grp, COUNT(*) AS n, SUM(val) AS total "
                          "FROM mv_base GROUP BY grp",
            }),
            Step(sql="SELECT grp, n, total FROM mv_test ORDER BY grp"),
            exec_step("INSERT INTO mv_base VALUES (3, 'a', 30), (4, 'c', 40)"),
            exec_step("REFRESH MATERIALIZED VIEW mv_test", only="axion"),
            Step(sql="SELECT grp, n, total FROM mv_test ORDER BY grp"),
            exec_step("UPDATE mv_base SET val = 99 WHERE id = 1"),
            exec_step("REFRESH MATERIALIZED VIEW mv_test", only="axion"),
            Step(sql="SELECT grp, n, total FROM mv_test ORDER BY grp"),
        ],
        ordered=True,
    ))

    # -- Transactions / rollback / savepoints ------------------------------
    cat = "transactions"
    cases.append(Case(
        name="transaction_rollback",
        category=cat,
        steps=[
            exec_step("CREATE TABLE tx_items (id INT PRIMARY KEY, v INT)"),
            exec_step("INSERT INTO tx_items VALUES (1, 10), (2, 20)"),
            exec_step("BEGIN"),
            exec_step("INSERT INTO tx_items VALUES (3, 30)"),
            exec_step("UPDATE tx_items SET v = 15 WHERE id = 1"),
            exec_step("DELETE FROM tx_items WHERE id = 2"),
            Step(sql="SELECT id, v FROM tx_items ORDER BY id"),
            exec_step("ROLLBACK"),
            Step(sql="SELECT id, v FROM tx_items ORDER BY id"),
        ],
        ordered=True,
    ))
    cases.append(Case(
        name="transaction_commit",
        category=cat,
        steps=[
            exec_step("CREATE TABLE tx_commit_items (id INT PRIMARY KEY, v INT)"),
            exec_step("INSERT INTO tx_commit_items VALUES (1, 10), (2, 20)"),
            exec_step("BEGIN"),
            exec_step("INSERT INTO tx_commit_items VALUES (3, 30)"),
            exec_step("UPDATE tx_commit_items SET v = 15 WHERE id = 1"),
            exec_step("COMMIT"),
            Step(sql="SELECT id, v FROM tx_commit_items ORDER BY id"),
        ],
        ordered=True,
    ))
    cases.append(Case(
        name="transaction_savepoint_rollback",
        category=cat,
        steps=[
            exec_step("CREATE TABLE tx_sp_items (id INT PRIMARY KEY, v INT)"),
            exec_step("INSERT INTO tx_sp_items VALUES (1, 10)"),
            exec_step("BEGIN"),
            exec_step("INSERT INTO tx_sp_items VALUES (2, 20)"),
            exec_step("SAVEPOINT sp1"),
            exec_step("INSERT INTO tx_sp_items VALUES (3, 30)"),
            exec_step("ROLLBACK TO SAVEPOINT sp1"),
            exec_step("COMMIT"),
            Step(sql="SELECT id, v FROM tx_sp_items ORDER BY id"),
        ],
        ordered=True,
    ))

    # -- Constraints / upsert ----------------------------------------------
    cat = "constraints_upsert"
    cases.append(Case(
        name="constraints_and_upsert",
        category=cat,
        notes="SQLite PRAGMA foreign_keys=ON; Axion enforces FK/UNIQUE/CHECK/NOT NULL.",
        steps=[
            exec_step("CREATE TABLE cs_parent (id INT PRIMARY KEY)"),
            exec_step("INSERT INTO cs_parent VALUES (1), (2)"),
            exec_step(
                "CREATE TABLE cs_items ("
                "id INT PRIMARY KEY, "
                "email TEXT UNIQUE, "
                "qty INT NOT NULL CHECK (qty >= 0), "
                "parent_id INT REFERENCES cs_parent(id))"
            ),
            exec_step("INSERT INTO cs_items VALUES (1, 'a@x', 10, 1), (2, 'b@x', 20, 2)"),
            exec_step("INSERT INTO cs_items VALUES (1, 'a@x', 15, 1) "
                      "ON CONFLICT (id) DO UPDATE SET qty = 15"),
            Step(sql="SELECT id, email, qty, parent_id FROM cs_items ORDER BY id"),
            exec_step("INSERT INTO cs_items VALUES (1, 'a@x', 99, 1) "
                      "ON CONFLICT (id) DO NOTHING"),
            exec_step("INSERT INTO cs_items VALUES (3, 'a@x', 30, 1) "
                      "ON CONFLICT (email) DO UPDATE SET qty = 55"),
            Step(sql="SELECT id, email, qty, parent_id FROM cs_items ORDER BY id"),
            expect_error_step("INSERT INTO cs_items VALUES (1, 'z@x', 1, 1)"),
            expect_error_step("INSERT INTO cs_items VALUES (4, 'd@x', -1, 1)"),
            expect_error_step("INSERT INTO cs_items VALUES (5, 'e@x', NULL, 1)"),
            expect_error_step("INSERT INTO cs_items VALUES (6, 'f@x', 1, 999)"),
            Step(sql="SELECT id, email, qty, parent_id FROM cs_items ORDER BY id"),
            exec_step("INSERT INTO cs_items VALUES (4, 'd@x', 0, 1)"),
            Step(sql="SELECT id, email, qty, parent_id FROM cs_items ORDER BY id"),
        ],
        ordered=True,
    ))
    cases.append(Case(
        name="update_delete_column_comparison_predicates",
        category=cat,
        notes="UPDATE/DELETE WHERE may compare two columns, matching SELECT semantics.",
        steps=[
            exec_step("CREATE TABLE cs_colcmp (id INT PRIMARY KEY, a INT, b INT, tag TEXT)"),
            exec_step(
                "INSERT INTO cs_colcmp VALUES "
                "(1, 5, 3, 'keep'), (2, 2, 9, 'drop'), "
                "(3, 4, 4, 'tie'), (4, NULL, 1, 'null')"
            ),
            exec_step("UPDATE cs_colcmp SET tag = 'gt' WHERE a > b"),
            Step(sql="SELECT id, a, b, tag FROM cs_colcmp ORDER BY id"),
            exec_step("UPDATE cs_colcmp SET tag = 'lt' WHERE a < b"),
            Step(sql="SELECT id, a, b, tag FROM cs_colcmp ORDER BY id"),
            exec_step("DELETE FROM cs_colcmp WHERE id > 1 AND a <= b"),
            Step(sql="SELECT id, a, b, tag FROM cs_colcmp ORDER BY id"),
        ],
        ordered=True,
    ))
    cases.append(Case(
        name="update_set_expressions",
        category=cat,
        notes="UPDATE SET arithmetic/scalar/CASE/CAST/CASE expressions and swaps.",
        steps=[
            exec_step("CREATE TABLE cs_upd (id INT PRIMARY KEY, a INT, b INT, name TEXT)"),
            exec_step(
                "INSERT INTO cs_upd VALUES "
                "(1, 10, NULL, 'Alice'), (2, 20, 5, 'bob'), (3, 0, -3, 'Carol')"
            ),
            exec_step(
                "UPDATE cs_upd SET a = a + 1, b = COALESCE(b, 0) - 1 WHERE id = 1"
            ),
            Step(sql="SELECT id, a, b, name FROM cs_upd ORDER BY id"),
            exec_step(
                "UPDATE cs_upd SET a = ABS(a - 25), name = UPPER(name) WHERE a > 5"
            ),
            Step(sql="SELECT id, a, b, name FROM cs_upd ORDER BY id"),
            exec_step(
                "UPDATE cs_upd SET a = CASE WHEN b IS NULL THEN a * 2 ELSE a + b END, "
                "b = a WHERE id = 2"
            ),
            Step(sql="SELECT id, a, b, name FROM cs_upd ORDER BY id"),
            exec_step("UPDATE cs_upd SET a = b, b = a WHERE id = 3"),
            Step(sql="SELECT id, a, b, name FROM cs_upd ORDER BY id"),
            Step(sql="SELECT (SELECT MAX(a) FROM cs_upd) AS max_a FROM cs_upd WHERE id = 1"),
        ],
        ordered=True,
    ))
    cases.append(Case(
        name="upsert_expression_updates",
        category=cat,
        notes="ON CONFLICT DO UPDATE SET expressions, excluded.* and target row references.",
        steps=[
            exec_step(
                "CREATE TABLE cs_up (id INT PRIMARY KEY, email TEXT UNIQUE NOT NULL, "
                "qty INT NOT NULL CHECK (qty >= 0), tag TEXT)"
            ),
            exec_step(
                "INSERT INTO cs_up VALUES (1, 'a@x', 10, 'x'), (2, 'b@x', 20, 'y')"
            ),
            exec_step(
                "INSERT INTO cs_up (id, email, qty, tag) VALUES (1, 'new@x', 5, 'z') "
                "ON CONFLICT (id) DO UPDATE SET "
                "qty = cs_up.qty + excluded.qty, email = excluded.email, "
                "tag = UPPER(COALESCE(excluded.tag, cs_up.tag))"
            ),
            Step(sql="SELECT id, qty, email, tag FROM cs_up ORDER BY id"),
            exec_step(
                "INSERT INTO cs_up (id, email, qty, tag) VALUES (2, 'ignored@x', 7, 'w') "
                "ON CONFLICT (id) DO UPDATE SET "
                "qty = CASE WHEN excluded.qty > qty THEN excluded.qty ELSE qty + 1 END, "
                "tag = CONCAT(excluded.tag, CAST(qty AS TEXT))"
            ),
            Step(sql="SELECT id, qty, email, tag FROM cs_up ORDER BY id"),
            exec_step(
                "INSERT INTO cs_up (id, email, qty, tag) VALUES (99, 'b@x', 3, 'q') "
                "ON CONFLICT (email) DO UPDATE SET "
                "qty = cs_up.qty + excluded.qty, tag = excluded.tag"
            ),
            Step(sql="SELECT id, qty, email, tag FROM cs_up ORDER BY id"),
            exec_step(
                "CREATE TABLE cs_up_excl (id INT PRIMARY KEY, excluded INT, tag TEXT)"
            ),
            exec_step("INSERT INTO cs_up_excl VALUES (1, 10, 'x')"),
            exec_step(
                "INSERT INTO cs_up_excl VALUES (1, 5, 'y') "
                "ON CONFLICT (id) DO UPDATE SET "
                "excluded = excluded + excluded.excluded, tag = UPPER(excluded.tag)"
            ),
            Step(sql="SELECT id, excluded, tag FROM cs_up_excl ORDER BY id"),
        ],
        ordered=True,
    ))
    cases.append(Case(
        name="collation_nocase_distinct_group",
        category=cat,
        notes="ASCII COLLATE NOCASE for comparisons, DISTINCT, GROUP BY, aggregates and DML.",
        steps=[
            exec_step("CREATE TABLE cs_collate (id INT PRIMARY KEY, name TEXT)"),
            exec_step(
                "INSERT INTO cs_collate VALUES "
                "(1, 'b'), (2, 'A'), (3, 'a'), (4, NULL), (5, 'B'), (6, 'Ab'), (7, 'ab')"
            ),
            Step(sql="SELECT id FROM cs_collate WHERE name = 'a' COLLATE NOCASE ORDER BY id"),
            Step(sql="SELECT id FROM cs_collate WHERE name COLLATE NOCASE = 'a' ORDER BY id"),
            Step(sql="SELECT id FROM cs_collate WHERE name COLLATE NOCASE IN ('A', 'B') ORDER BY id"),
            Step(sql="SELECT id FROM cs_collate WHERE name COLLATE NOCASE BETWEEN 'a' AND 'b' ORDER BY id"),
            Step(sql="SELECT id FROM cs_collate ORDER BY name COLLATE NOCASE, id"),
            Step(sql="SELECT DISTINCT name COLLATE NOCASE AS n FROM cs_collate ORDER BY n"),
            Step(sql="SELECT name COLLATE NOCASE AS n, COUNT(*) AS c FROM cs_collate "
                      "GROUP BY name COLLATE NOCASE ORDER BY n"),
            Step(sql="SELECT COUNT(DISTINCT name COLLATE NOCASE) AS n FROM cs_collate"),
            exec_step("UPDATE cs_collate SET name = 'Z' WHERE name COLLATE NOCASE = 'a'"),
            Step(sql="SELECT id, name FROM cs_collate ORDER BY id"),
            exec_step("DELETE FROM cs_collate WHERE name COLLATE NOCASE = 'AB'"),
            Step(sql="SELECT id, name FROM cs_collate ORDER BY id"),
        ],
        ordered=True,
    ))
    cases.append(Case(
        name="collation_column_and_index_ddl",
        category="collation",
        notes="Column/index DDL COLLATE NOCASE/BINARY: PK/UNIQUE/index storage, "
              "lookups, ORDER/GROUP/DISTINCT/MIN/MAX, CHECK, joins and DML.",
        steps=[
            exec_step(
                "CREATE TABLE cs_colcoll ("
                "id TEXT PRIMARY KEY COLLATE NOCASE, "
                "name TEXT COLLATE NOCASE UNIQUE, "
                "tag TEXT COLLATE NOCASE, "
                "code TEXT COLLATE BINARY)"
            ),
            exec_step(
                "CREATE INDEX idx_cs_colcoll_tag ON cs_colcoll (tag COLLATE NOCASE)"
            ),
            exec_step(
                "CREATE UNIQUE INDEX ux_cs_colcoll_code_ci ON cs_colcoll (code COLLATE NOCASE)"
            ),
            exec_step(
                "INSERT INTO cs_colcoll VALUES "
                "('A1', 'Alice', 'Red', 'X1'), "
                "('b2', 'Bob', 'blue', 'x2'), "
                "('C3', 'Carol', 'RED', 'Z3'), "
                "('d4', 'Dave', NULL, 'w4')"
            ),
            expect_error_step("INSERT INTO cs_colcoll VALUES ('a1', 'Other', 'r', 'q1')"),
            expect_error_step("INSERT INTO cs_colcoll VALUES ('E5', 'alice', 'r', 'q2')"),
            expect_error_step("INSERT INTO cs_colcoll VALUES ('E6', 'Eve', 'r', 'x1')"),
            Step(sql="SELECT id FROM cs_colcoll WHERE id = 'a1'"),
            Step(sql="SELECT id FROM cs_colcoll WHERE name = 'ALICE'"),
            Step(sql="SELECT id FROM cs_colcoll WHERE code COLLATE NOCASE = 'x1'"),
            Step(sql="SELECT id FROM cs_colcoll WHERE code = 'x1'"),
            Step(sql="SELECT id FROM cs_colcoll WHERE name IN ('alice', 'bob') ORDER BY id"),
            Step(sql="SELECT id FROM cs_colcoll WHERE tag BETWEEN 'a' AND 's' ORDER BY id"),
            Step(sql="SELECT id FROM cs_colcoll ORDER BY name"),
            Step(sql="SELECT id, tag FROM cs_colcoll ORDER BY tag, id"),
            Step(sql="SELECT DISTINCT tag FROM cs_colcoll ORDER BY tag"),
            Step(sql="SELECT COUNT(*) AS n, MIN(name) AS mn, MAX(name) AS mx "
                      "FROM cs_colcoll GROUP BY tag ORDER BY n DESC, mn"),
            Step(sql="SELECT COUNT(DISTINCT tag) AS n FROM cs_colcoll"),
            Step(sql="SELECT id FROM cs_colcoll WHERE tag = 'red' ORDER BY id"),
            exec_step("UPDATE cs_colcoll SET tag = 'Green' WHERE name = 'bob'"),
            Step(sql="SELECT id, tag FROM cs_colcoll ORDER BY id"),
            exec_step("UPDATE cs_colcoll SET name = 'BOB' WHERE id = 'b2'"),
            expect_error_step("UPDATE cs_colcoll SET name = 'ALICE' WHERE id = 'c3'"),
            Step(sql="SELECT id, name, tag FROM cs_colcoll ORDER BY id"),
            exec_step("DELETE FROM cs_colcoll WHERE name = 'carol'"),
            Step(sql="SELECT id FROM cs_colcoll ORDER BY id"),
            exec_step(
                "CREATE TABLE cs_col_join (id INT PRIMARY KEY, code TEXT COLLATE NOCASE)"
            ),
            exec_step("INSERT INTO cs_col_join VALUES (10, 'x1'), (20, 'z3')"),
            Step(sql="SELECT j.id, c.id FROM cs_col_join j "
                      "JOIN cs_colcoll c ON j.code = c.code ORDER BY j.id"),
            exec_step(
                "CREATE TABLE cs_col_check (id INT PRIMARY KEY, "
                "name TEXT COLLATE NOCASE CHECK (name = 'ok'))"
            ),
            exec_step("INSERT INTO cs_col_check VALUES (1, 'OK')"),
            expect_error_step("INSERT INTO cs_col_check VALUES (2, 'bad')"),
            exec_step("ALTER TABLE cs_colcoll ADD COLUMN alias TEXT COLLATE NOCASE"),
            exec_step("INSERT INTO cs_colcoll (id, name, tag, code, alias) "
                      "VALUES ('E7', 'Eve', 'red', 'Y7', 'MiXeD')"),
            Step(sql="SELECT id FROM cs_colcoll WHERE alias = 'mixed'"),
            Step(sql="SELECT id FROM cs_colcoll WHERE tag = 'RED' ORDER BY id"),
        ],
        ordered=True,
    ))
    cases.append(Case(
        name="self_referential_foreign_key_actions",
        category=cat,
        notes="Self-referential FKs: batch insert cycles, ON DELETE CASCADE, ON UPDATE CASCADE.",
        steps=[
            exec_step(
                "CREATE TABLE cs_self (id INT PRIMARY KEY, parent_id INT "
                "REFERENCES cs_self(id) ON DELETE CASCADE ON UPDATE CASCADE)"
            ),
            exec_step(
                "INSERT INTO cs_self VALUES (1, 1), (2, 1), (3, 2), (4, 5), (5, 4)"
            ),
            Step(sql="SELECT id, parent_id FROM cs_self ORDER BY id"),
            exec_step("UPDATE cs_self SET id = id + 10 WHERE id = 1"),
            Step(sql="SELECT id, parent_id FROM cs_self ORDER BY id"),
            exec_step("DELETE FROM cs_self WHERE id = 11"),
            Step(sql="SELECT id, parent_id FROM cs_self ORDER BY id"),
        ],
        ordered=True,
    ))

    # -- Date / timestamp basic comparisons --------------------------------
    cat = "dates"
    cases += [
        query_case("date_select", cat,
                   "SELECT id, hired_on, hired_ts FROM employees ORDER BY id",
                   ordered=True),
        query_case("date_range", cat,
                   "SELECT id, hired_on FROM employees "
                   "WHERE hired_on >= '2021-01-01' AND hired_on < '2023-01-01' ORDER BY id",
                   ordered=True,
                   notes="ISO string literals compare against DATE/TIMESTAMP columns on both engines."),
        query_case("date_between", cat,
                   "SELECT id, hired_on FROM employees "
                   "WHERE hired_on BETWEEN '2020-01-01' AND '2022-12-31' ORDER BY id",
                   ordered=True),
        query_case("timestamp_compare", cat,
                   "SELECT id, hired_ts FROM employees "
                   "WHERE hired_ts >= '2021-01-01 00:00:00' ORDER BY id",
                   ordered=True),
        query_case("date_order_desc", cat,
                   "SELECT id, hired_on FROM employees ORDER BY hired_on DESC, id ASC",
                   ordered=True),
        query_case("timestamp_order_limit", cat,
                   "SELECT id, hired_ts FROM employees ORDER BY hired_ts ASC, id ASC LIMIT 5",
                   ordered=True),
    ]

    # -- Window functions --------------------------------------------------
    cat = "windows"
    cases += [
        query_case("window_row_number", cat,
                   "SELECT ROW_NUMBER() OVER (ORDER BY salary DESC, id ASC) AS rn, id, salary "
                   "FROM employees ORDER BY rn",
                   ordered=True),
        query_case("window_rank", cat,
                   "SELECT id, dept_id, RANK() OVER (ORDER BY dept_id) AS rk "
                   "FROM employees ORDER BY id",
                   ordered=True),
        query_case("window_running_sum", cat,
                   "SELECT id, dept_id, "
                   "SUM(salary) OVER (PARTITION BY dept_id ORDER BY id) AS running_sum "
                   "FROM employees ORDER BY id",
                   ordered=True),
        query_case("window_running_count", cat,
                   "SELECT id, dept_id, "
                   "COUNT(*) OVER (PARTITION BY dept_id ORDER BY id) AS running_count "
                   "FROM employees ORDER BY id",
                   ordered=True),
        query_case("window_partition_count", cat,
                   "SELECT id, dept_id, "
                   "COUNT(*) OVER (PARTITION BY dept_id) AS partition_count "
                   "FROM employees ORDER BY id",
                   ordered=True),
        query_case("window_partition_sum_bonus", cat,
                   "SELECT id, dept_id, "
                   "SUM(bonus) OVER (PARTITION BY dept_id) AS partition_bonus "
                   "FROM employees ORDER BY id",
                   ordered=True),
        query_case("window_partition_avg", cat,
                   "SELECT id, dept_id, "
                   "AVG(salary) OVER (PARTITION BY dept_id) AS partition_avg "
                   "FROM employees ORDER BY id",
                   ordered=True,
                   notes="Per-dept salary averages are exact integers by data construction."),
        query_case("window_min_max", cat,
                   "SELECT id, MIN(salary) OVER (PARTITION BY dept_id) AS min_salary, "
                   "MAX(salary) OVER (PARTITION BY dept_id) AS max_salary "
                   "FROM employees ORDER BY id",
                   ordered=True),
    ]

    # -- Booleans (normalized t/f -> 1/0) ----------------------------------
    cat = "booleans"
    cases += [
        query_case("boolean_predicate", cat,
                   "SELECT id FROM employees WHERE active = TRUE ORDER BY id",
                   ordered=True,
                   notes="SQLite accepts TRUE as integer 1; Axion accepts boolean literal."),
        query_case("boolean_projection", cat,
                   "SELECT id, active FROM employees ORDER BY id",
                   ordered=True,
                   notes="Axion PGWire bool t/f normalized to 1/0 to match SQLite."),
        query_case("boolean_group", cat,
                   "SELECT active, COUNT(*) AS n FROM employees GROUP BY active ORDER BY active",
                   ordered=True),
    ]

    # -- Collation (ASCII bytewise / ASCII NOCASE) -------------------------
    cat = "collation"
    cases += [
        query_case("collation_ascii_order", cat,
                   "SELECT id, name FROM employees ORDER BY name ASC, id ASC",
                   ordered=True,
                   notes="ASCII bytewise ordering: SQLite BINARY matches Axion; locale/Unicode not asserted."),
        query_case("collation_nocase_order", cat,
                   "SELECT id FROM employees ORDER BY name COLLATE NOCASE, id",
                   ordered=True,
                   notes="ASCII NOCASE matches SQLite COLLATE NOCASE; non-ASCII/locale not asserted."),
        query_case("collation_nocase_compare_right", cat,
                   "SELECT id FROM employees WHERE name = 'ALICE 001' COLLATE NOCASE ORDER BY id",
                   ordered=True),
        query_case("collation_nocase_compare_left", cat,
                   "SELECT id FROM employees WHERE name COLLATE NOCASE = 'ALICE 001' ORDER BY id",
                   ordered=True),
        query_case("collation_nocase_in", cat,
                   "SELECT id FROM employees WHERE name COLLATE NOCASE IN ('ALICE 001', 'BOB 003') "
                   "ORDER BY id",
                   ordered=True),
        query_case("collation_nocase_between", cat,
                   "SELECT id FROM employees WHERE name COLLATE NOCASE BETWEEN 'ALICE 001' AND 'BOB 003' "
                   "ORDER BY id",
                   ordered=True),
        query_case("collation_nocase_binary_override", cat,
                   "SELECT id FROM employees WHERE name COLLATE BINARY = 'Alice 001' ORDER BY id",
                   ordered=True),
    ]

    # -- Explicitly skipped known dialect differences ----------------------
    cases += [
        skip_case(
            "ilike_case_insensitive",
            "skipped",
            "SELECT id FROM employees WHERE name ILIKE 'a%' ORDER BY id",
            "SQLite lacks ILIKE; portable LOWER(name) LIKE 'a%' is covered in like category.",
        ),
        skip_case(
            "boolean_literal_raw_output",
            "skipped",
            "SELECT TRUE AS flag FROM departments WHERE id = 1",
            "Axion emits PG boolean text t/f while SQLite emits integer 1/0; "
            "boolean columns are compared via documented normalization.",
        ),
        skip_case(
            "typed_date_timestamp_literals",
            "skipped",
            "SELECT id FROM employees WHERE hired_on >= DATE '2021-01-01' ORDER BY id",
            "SQLite rejects DATE '...' / TIMESTAMP '...' literal syntax; "
            "ISO string comparisons on DATE/TIMESTAMP columns are covered in dates category.",
        ),
        skip_case(
            "intersect_all_except_all",
            "skipped",
            "SELECT dept_id AS x FROM employees INTERSECT ALL "
            "SELECT id AS x FROM departments ORDER BY x",
            "SQLite lacks INTERSECT ALL / EXCEPT ALL multiset variants; "
            "INTERSECT and EXCEPT are covered in set_ops category.",
        ),
    ]

    return cases


# ---------------------------------------------------------------------------
# Deterministic randomized query + stateful DML generators (--fuzz)
# ---------------------------------------------------------------------------

_FUZZ_INTC = ["id", "salary", "bonus", "dept_id"]
_FUZZ_TEXTC = ["grade", "name"]
_FUZZ_INT_LITS = [
    "-10", "-1", "0", "1", "2", "3", "5", "7", "10", "100", "1000", "5000",
    "30000", "45000", "50000", "100000",
]
_FUZZ_TEXT_LITS = ["'A'", "'B'", "'C'", "'D'", "'a'", "'alice'", "'x'", "'Bob'", "''"]
_FUZZ_TEXTS = ["'a'", "'b'", "'c'", "'x'", "'y'", "'z'", "NULL", "''", "'aa'", "'ab'"]


def _fuzz_int_lit(rng: random.Random) -> str:
    return rng.choice(_FUZZ_INT_LITS)


def _fuzz_text_lit(rng: random.Random) -> str:
    return rng.choice(_FUZZ_TEXT_LITS)


def _fuzz_int_expr(rng: random.Random, depth: int = 0, qual: str = "") -> str:
    if depth > 2 or rng.random() < 0.45:
        r = rng.random()
        if r < 0.7:
            return qual + rng.choice(_FUZZ_INTC)
        if r < 0.85:
            return _fuzz_int_lit(rng)
        return "NULL"
    op = rng.choice(["+", "-", "*"])
    left = _fuzz_int_expr(rng, depth + 1, qual)
    right = _fuzz_int_expr(rng, depth + 1, qual)
    expr = f"({left} {op} {right})"
    if rng.random() < 0.12:
        expr = f"(-{expr})"
    return expr


def _fuzz_text_expr(rng: random.Random, depth: int = 0, qual: str = "") -> str:
    r = rng.random()
    if depth <= 1 and r < 0.25:
        return rng.choice([
            f"UPPER({qual}{rng.choice(_FUZZ_TEXTC)})",
            f"LOWER({qual}{rng.choice(_FUZZ_TEXTC)})",
            f"SUBSTR({qual}name, {rng.randint(1, 4)}, {rng.randint(0, 5)})",
            f"COALESCE({qual}{rng.choice(_FUZZ_TEXTC)}, 'none')",
            f"CAST({qual}{rng.choice(_FUZZ_INTC[:3])} AS TEXT)",
        ])
    if depth <= 1 and r < 0.40:
        pred = _fuzz_pred(rng, 1, qual)
        a = _fuzz_text_expr(rng, 2, qual)
        b = _fuzz_text_expr(rng, 2, qual)
        return f"(CASE WHEN {pred} THEN {a} ELSE {b} END)"
    if r < 0.75:
        return qual + rng.choice(_FUZZ_TEXTC)
    return _fuzz_text_lit(rng) if rng.random() < 0.8 else "NULL"


def _fuzz_pred(rng: random.Random, depth: int = 0, qual: str = "") -> str:
    if depth > 2 or rng.random() < 0.4:
        kind = rng.choice([
            "cmp_int", "cmp_text", "isnull", "in_int", "between", "like",
            "in_text", "bool", "litbool",
        ])
        if kind == "cmp_int":
            c = qual + rng.choice(_FUZZ_INTC)
            op = rng.choice(["=", "<>", "<", "<=", ">", ">="])
            rhs = rng.choice([
                _fuzz_int_lit(rng), "NULL", f"({_fuzz_int_expr(rng, 2, qual)})",
            ])
            return f"({c} {op} {rhs})"
        if kind == "cmp_text":
            c = qual + rng.choice(_FUZZ_TEXTC)
            op = rng.choice(["=", "<>", "<", "<=", ">", ">="])
            rhs = rng.choice([
                _fuzz_text_lit(rng), "NULL", qual + rng.choice(_FUZZ_TEXTC),
            ])
            return f"({c} {op} {rhs})"
        if kind == "isnull":
            c = qual + rng.choice(_FUZZ_INTC + _FUZZ_TEXTC + ["active"])
            return f"({c} IS {'NOT ' if rng.random() < 0.5 else ''}NULL)"
        if kind == "in_int":
            c = qual + rng.choice(_FUZZ_INTC)
            vals = [
                _fuzz_int_lit(rng) if rng.random() < 0.8 else "NULL"
                for _ in range(rng.randint(1, 4))
            ]
            return f"({c} {'NOT ' if rng.random() < 0.4 else ''}IN ({', '.join(vals)}))"
        if kind == "in_text":
            c = qual + rng.choice(_FUZZ_TEXTC)
            vals = [_fuzz_text_lit(rng) for _ in range(rng.randint(1, 3))]
            return f"({c} {'NOT ' if rng.random() < 0.4 else ''}IN ({', '.join(vals)}))"
        if kind == "between":
            if rng.random() < 0.25:
                c = qual + rng.choice(_FUZZ_TEXTC)
                a = rng.choice([_fuzz_text_lit(rng), "NULL"])
                b = rng.choice([_fuzz_text_lit(rng), "NULL"])
            else:
                c = qual + rng.choice(_FUZZ_INTC)
                a = rng.choice([_fuzz_int_lit(rng), "NULL"])
                b = rng.choice([_fuzz_int_lit(rng), "NULL"])
            return f"({c} {'NOT ' if rng.random() < 0.4 else ''}BETWEEN {a} AND {b})"
        if kind == "like":
            c = qual + rng.choice(_FUZZ_TEXTC)
            pat = rng.choice([
                "'A%'", "'a%'", "'%a%'", "'____%'", "'%0%'", "'%z%'", "'%e%'",
                "'_____%'", "'% 0%'", "'A____'", "'__%'",
            ])
            return f"({c} {'NOT ' if rng.random() < 0.4 else ''}LIKE {pat})"
        if kind == "litbool":
            return rng.choice(["TRUE", "FALSE"])
        return f"({qual}active = {'TRUE' if rng.random() < 0.5 else 'FALSE'})"
    op = rng.choice(["AND", "OR"])
    a = _fuzz_pred(rng, depth + 1, qual)
    b = _fuzz_pred(rng, depth + 1, qual)
    if rng.random() < 0.25:
        return f"(NOT {a})"
    return f"({a} {op} {b})"


def _fuzz_bool_expr(rng: random.Random, depth: int = 0, qual: str = "") -> str:
    if rng.random() < 0.65:
        return _fuzz_pred(rng, depth, qual)
    p = _fuzz_pred(rng, 1, qual)
    a = rng.choice(["TRUE", "FALSE", f"{qual}active", "NULL"])
    b = rng.choice(["TRUE", "FALSE", f"{qual}active", "NULL"])
    return f"(CASE WHEN {p} THEN {a} ELSE {b} END)"


def _fuzz_int_case(rng: random.Random, qual: str = "") -> str:
    p = _fuzz_pred(rng, 1, qual)
    a = _fuzz_int_expr(rng, 1, qual)
    b = _fuzz_int_expr(rng, 1, qual)
    return f"(CASE WHEN {p} THEN {a} ELSE {b} END)"


def _fuzz_scalar_agg(rng: random.Random) -> str:
    return rng.choice([
        "COUNT(*) AS val", "COUNT(bonus) AS val", "SUM(salary) AS val",
        "MIN(salary) AS val", "MAX(salary) AS val", "SUM(bonus) AS val",
        "AVG(salary) AS val", "MIN(name) AS val", "MAX(grade) AS val",
        "MIN(bonus) AS val", "MAX(bonus) AS val",
        "SUM(salary) + 1 AS val", "COUNT(*) * 2 AS val",
        "COALESCE(SUM(bonus), 0) AS val",
        "CAST(SUM(salary) AS TEXT) AS val",
        "MIN(salary) + MAX(salary) AS val",
        "SUM(CASE WHEN bonus IS NULL THEN 0 ELSE bonus END) AS val",
        "COUNT(DISTINCT bonus) AS val", "COUNT(DISTINCT grade) AS val",
        "COUNT(DISTINCT grade) + 1 AS val",
        "COALESCE(COUNT(DISTINCT bonus), 0) AS val",
    ])


def _fuzz_query_sql(rng: random.Random) -> tuple[str, str]:
    kind = rng.choice([
        "project", "project", "filter", "filter", "filter", "group", "agg",
        "join", "leftjoin", "distinct", "order", "in_subq", "scalar_subq",
        "cte", "setop",
    ])
    if kind == "project":
        parts = []
        for j in range(rng.randint(1, 4)):
            expr_kind = rng.choice(["int", "int", "text", "bool"])
            if expr_kind == "int":
                expr = _fuzz_int_expr(rng) if rng.random() < 0.7 else _fuzz_int_case(rng)
            elif expr_kind == "text":
                expr = _fuzz_text_expr(rng)
            else:
                expr = _fuzz_bool_expr(rng)
            parts.append(f"{expr} AS c{j}")
        sql = f"SELECT id, {', '.join(parts)} FROM employees ORDER BY id"
    elif kind == "filter":
        pred = _fuzz_pred(rng)
        if rng.random() < 0.75:
            sql = (
                "SELECT id, salary, bonus, grade, active FROM employees "
                f"WHERE {pred} ORDER BY id"
            )
        else:
            sql = f"SELECT {_fuzz_scalar_agg(rng)} FROM employees WHERE {pred}"
    elif kind == "group":
        group = rng.choice(["dept_id", "grade", "active", "dept_id, grade", "grade, active"])
        agg = rng.choice([
            "COUNT(*) AS c, COUNT(bonus) AS cb",
            "SUM(salary) AS s, MIN(salary) AS mn, MAX(salary) AS mx",
            "SUM(bonus) AS sb, AVG(salary) AS av",
            "COUNT(bonus) AS cb, SUM(salary) AS s, MIN(bonus) AS mnb",
            "SUM(salary) + 1 AS s1, COUNT(*) * 2 AS c2, COALESCE(SUM(bonus), 0) AS sb0",
            "COUNT(DISTINCT grade) AS dg, COUNT(DISTINCT bonus) AS db",
        ])
        having = rng.choice([
            "",
            f" HAVING COUNT(*) {rng.choice(['>=', '>', '<', '='])} {rng.randint(0, 4)}",
            f" HAVING SUM(salary) {rng.choice(['>=', '>', '<'])} {rng.randint(0, 120000)}",
            f" HAVING MIN(salary) {rng.choice(['>=', '<'])} {rng.randint(30000, 70000)}",
            f" HAVING COUNT(bonus) {rng.choice(['>=', '>', '<', '='])} {rng.randint(0, 4)}",
            f" HAVING COALESCE(SUM(bonus), 0) {rng.choice(['>=', '>', '<'])} {rng.randint(-100, 100)}",
            f" HAVING COUNT(*) * 2 {rng.choice(['>=', '>', '<'])} {rng.randint(0, 6)}",
            f" HAVING COUNT(DISTINCT grade) {rng.choice(['>=', '>', '<', '='])} {rng.randint(0, 3)}",
        ])
        sql = (
            f"SELECT {group}, {agg} FROM employees WHERE {_fuzz_pred(rng)} "
            f"GROUP BY {group}{having} ORDER BY {group}"
        )
    elif kind == "agg":
        sql = f"SELECT {_fuzz_scalar_agg(rng)} FROM employees WHERE {_fuzz_pred(rng)}"
    elif kind in ("join", "leftjoin"):
        jt = "JOIN" if kind == "join" else "LEFT JOIN"
        cond = rng.choice(["e.dept_id = d.id", "e.dept_id = d.id AND e.dept_id = d.id"])
        pred = _fuzz_pred(rng, 0, "e.")
        value_kind = rng.choice(["int", "text", "bool"])
        if value_kind == "int":
            val = _fuzz_int_expr(rng, 0, "e.") if rng.random() < 0.7 else _fuzz_int_case(rng, "e.")
        elif value_kind == "text":
            val = _fuzz_text_expr(rng, 0, "e.")
        else:
            val = _fuzz_bool_expr(rng, 0, "e.")
        # Departments has only id and name; keep references type-correct.
        sql = (
            f"SELECT e.id, d.name AS dn, {val} AS x FROM employees e {jt} departments d "
            f"ON {cond} WHERE {pred} ORDER BY e.id, d.name"
        )
    elif kind == "distinct":
        cols = rng.choice([
            "dept_id", "grade", "active", "dept_id, grade", "dept_id, active",
            "grade, active",
        ])
        sql = (
            f"SELECT DISTINCT {cols} FROM employees WHERE {_fuzz_pred(rng)} "
            f"ORDER BY {cols}"
        )
    elif kind == "order":
        expr = _fuzz_int_expr(rng) if rng.random() < 0.7 else _fuzz_int_case(rng)
        order = rng.choice([
            "id", "c0", "c0 DESC, id ASC", "bonus DESC, id ASC",
            "grade ASC, id DESC", "name COLLATE NOCASE, id ASC",
        ])
        sql = (
            f"SELECT id, {expr} AS c0, bonus, grade FROM employees ORDER BY {order} "
            f"LIMIT {rng.randint(0, 20)} OFFSET {rng.randint(0, 6)}"
        )
    elif kind == "in_subq":
        pred = _fuzz_pred(rng)
        op = rng.choice([">=", ">", "<=", "<>", "="])
        sql = (
            f"SELECT id FROM employees WHERE {pred} AND dept_id IN "
            f"(SELECT id FROM departments WHERE id {op} {rng.randint(1, 5)}) ORDER BY id"
        )
    elif kind == "scalar_subq":
        pred = _fuzz_pred(rng, 1, "e.")
        pred2 = _fuzz_pred(rng, 1, "x.")
        sql = (
            "SELECT e.id, "
            "(SELECT MAX(x.salary) FROM employees x) AS max_salary, "
            "(SELECT COUNT(*) FROM employees x WHERE x.dept_id = e.dept_id) + 1 AS dept_n, "
            "COALESCE((SELECT SUM(x.bonus) FROM employees x "
            "WHERE x.dept_id = e.dept_id AND x.id <= e.id), 0) AS running_bonus "
            "FROM employees e WHERE " + pred +
            " ORDER BY e.id"
        )
        _ = pred2
    elif kind == "cte":
        pred1 = _fuzz_pred(rng)
        pred2 = _fuzz_pred(rng)
        # CTE projects every referenced column (including name) to stay portable.
        sql = (
            "WITH f AS (SELECT id, dept_id, name, salary, bonus, grade, active "
            f"FROM employees WHERE {pred1}) "
            f"SELECT id, salary, bonus, grade FROM f WHERE {pred2} ORDER BY id"
        )
    else:
        op = rng.choice(["UNION", "UNION ALL", "INTERSECT", "EXCEPT"])
        pred = _fuzz_pred(rng)
        left = f"SELECT dept_id AS x FROM employees WHERE {pred} AND dept_id IS NOT NULL"
        right = (
            "SELECT id AS x FROM departments WHERE id "
            f"{rng.choice(['>=', '<=', '<>'])} {rng.randint(1, 5)}"
        )
        if rng.random() < 0.5:
            right = (
                "SELECT dept_id AS x FROM employees WHERE "
                f"{_fuzz_pred(rng)} AND dept_id IS NOT NULL"
            )
        sql = f"{left} {op} {right} ORDER BY x"
    return kind, sql


def fuzz_query_cases(seed: int, count: int) -> list[Case]:
    rng = random.Random(f"fuzz-query:{seed}")
    cases: list[Case] = []
    for i in range(count):
        kind, sql = _fuzz_query_sql(rng)
        cases.append(query_case(f"fuzz_query_{i:04d}_{kind}", "fuzz_query", sql, ordered=True))
    return cases


def _fuzz_state_pred(rng: random.Random) -> str:
    def leaf() -> str:
        kind = rng.choice(["id", "a", "b", "isnull", "text", "flag", "lit"])
        if kind == "id":
            op = rng.choice(["=", "<>", "<", "<=", ">", ">="])
            return f"id {op} {rng.randint(-2, 30)}"
        if kind == "a":
            op = rng.choice(["=", "<>", "<", "<=", ">", ">="])
            return f"a {op} {rng.choice(['NULL', str(rng.randint(-30, 30))])}"
        if kind == "b":
            op = rng.choice(["=", "<>", "<", "<=", ">", ">="])
            rhs = rng.choice(["NULL", str(rng.randint(-30, 30)), "a", "id"])
            return f"b {op} {rhs}"
        if kind == "isnull":
            c = rng.choice(["a", "b", "c"])
            return f"{c} IS {'NOT ' if rng.random() < 0.5 else ''}NULL"
        if kind == "text":
            op = rng.choice(["=", "<>", "<", "<=", ">", ">="])
            lhs = "c COLLATE NOCASE" if rng.random() < 0.25 else "c"
            return f"{lhs} {op} {rng.choice(_FUZZ_TEXTS)}"
        if kind == "flag":
            return f"flag = {'TRUE' if rng.random() < 0.5 else 'FALSE'}"
        return rng.choice(["TRUE", "FALSE"])

    if rng.random() < 0.6:
        return leaf()
    expr = f"({leaf()} {rng.choice(['AND', 'OR'])} {leaf()})"
    if rng.random() < 0.25:
        expr = f"(NOT {expr})"
    return expr


def _fuzz_state_row(rng: random.Random, rid: int) -> str:
    a = "NULL" if rng.random() < 0.25 else str(rng.randint(-20, 20))
    b = "NULL" if rng.random() < 0.25 else str(rng.randint(-20, 20))
    c = rng.choice(_FUZZ_TEXTS)
    flag = rng.choice(["TRUE", "FALSE"])
    return f"({rid}, {a}, {b}, {c}, {flag})"


def _fuzz_state_set(rng: random.Random) -> str:
    col = rng.choice(["a", "b", "c", "flag"])
    if col in ("a", "b"):
        val = rng.choice(["NULL", str(rng.randint(-20, 20))])
    elif col == "c":
        val = rng.choice(_FUZZ_TEXTS)
    else:
        val = rng.choice(["TRUE", "FALSE"])
    return f"{col} = {val}"


def _fuzz_upsert_set(rng: random.Random) -> str:
    col = rng.choice(["a", "b", "c", "flag"])
    if col in ("a", "b"):
        val = rng.choice([
            f"excluded.{col}",
            f"excluded.{col} + {rng.randint(-5, 5)}",
            f"COALESCE(excluded.{col}, 0) + COALESCE({col}, 0)",
            f"CASE WHEN excluded.{col} IS NULL THEN {col} ELSE excluded.{col} END",
            f"ABS(COALESCE(excluded.{col}, 0))",
        ])
    elif col == "c":
        val = rng.choice([
            "excluded.c",
            "UPPER(excluded.c)",
            "COALESCE(excluded.c, c, 'none')",
            "CASE WHEN excluded.c IS NULL THEN c ELSE excluded.c END",
            "LOWER(COALESCE(excluded.c, c))",
        ])
    else:
        val = rng.choice([
            "excluded.flag",
            "NOT excluded.flag",
            "excluded.flag OR flag",
            "CASE WHEN flag THEN excluded.flag ELSE flag END",
        ])
    return f"{col} = {val}"


def fuzz_stateful_cases(seed: int, count: int) -> list[Case]:
    rng = random.Random(f"fuzz-stateful:{seed}")
    cases: list[Case] = []
    for idx in range(count):
        table = f"fz_st_{abs(seed)}_{idx}"
        steps: list[Step] = [
            exec_step(
                f"CREATE TABLE {table} "
                "(id INT PRIMARY KEY, a INT, b INT, c TEXT, flag BOOL)"
            )
        ]
        used: set[int] = set()
        rows: list[str] = []
        for _ in range(rng.randint(4, 12)):
            rid = rng.randint(1, 25)
            if rid in used:
                continue
            used.add(rid)
            rows.append(_fuzz_state_row(rng, rid))
        if not rows:
            rows = ["(1, 1, 2, 'a', TRUE)"]
            used.add(1)
        steps.append(exec_step(f"INSERT INTO {table} VALUES {', '.join(rows)}"))
        next_id = max(used) + 1
        in_tx = False
        sp_counter = 0
        last_sp = ""
        for j in range(rng.randint(5, 12)):
            ch = rng.choice([
                "insert", "insert", "update", "update", "delete", "upsert_update",
                "upsert_nothing", "tx_begin", "tx_commit", "tx_rollback",
                "savepoint", "rollback_to",
            ])
            if ch == "insert":
                sql = f"INSERT INTO {table} VALUES {_fuzz_state_row(rng, next_id)}"
                next_id += 1
            elif ch == "update":
                cols = rng.sample(["a", "b", "c", "flag"], rng.randint(1, 3))
                sets = []
                for col in cols:
                    if col in ("a", "b"):
                        val = rng.choice([
                            "NULL", str(rng.randint(-20, 20)),
                            f"{col} + {rng.randint(-5, 5)}",
                            f"COALESCE({col}, 0) - {rng.randint(1, 5)}",
                            f"ABS({col})",
                            f"CASE WHEN {col} > 0 THEN {col} - 1 ELSE COALESCE({col}, 0) + 1 END",
                        ])
                    elif col == "c":
                        val = rng.choice([
                            rng.choice(_FUZZ_TEXTS),
                            "NULL",
                            f"UPPER({col})",
                            f"COALESCE({col}, 'none')",
                            f"CASE WHEN {col} IS NULL THEN 'n' ELSE LOWER({col}) END",
                        ])
                    else:
                        val = rng.choice(["TRUE", "FALSE", "NOT flag", "flag"])
                    sets.append(f"{col} = {val}")
                sql = (
                    f"UPDATE {table} SET {', '.join(sets)} WHERE {_fuzz_state_pred(rng)}"
                )
            elif ch == "delete":
                sql = f"DELETE FROM {table} WHERE {_fuzz_state_pred(rng)}"
            elif ch == "upsert_update":
                if used and rng.random() < 0.7:
                    rid = rng.choice(sorted(used))
                else:
                    rid = next_id
                    next_id += 1
                    used.add(rid)
                sql = (
                    f"INSERT INTO {table} VALUES {_fuzz_state_row(rng, rid)} "
                    f"ON CONFLICT (id) DO UPDATE SET {_fuzz_upsert_set(rng)}"
                )
            elif ch == "upsert_nothing":
                if used and rng.random() < 0.7:
                    rid = rng.choice(sorted(used))
                else:
                    rid = next_id
                    next_id += 1
                    used.add(rid)
                sql = (
                    f"INSERT INTO {table} VALUES {_fuzz_state_row(rng, rid)} "
                    "ON CONFLICT (id) DO NOTHING"
                )
            elif ch == "tx_begin":
                if in_tx:
                    sql = f"INSERT INTO {table} VALUES {_fuzz_state_row(rng, next_id)}"
                    next_id += 1
                else:
                    sql = "BEGIN"
                    in_tx = True
                    sp_counter = 0
            elif ch == "tx_commit":
                if in_tx:
                    sql = "COMMIT"
                    in_tx = False
                    sp_counter = 0
                else:
                    sql = (
                        f"UPDATE {table} SET {_fuzz_state_set(rng)} "
                        f"WHERE {_fuzz_state_pred(rng)}"
                    )
            elif ch == "tx_rollback":
                if in_tx:
                    sql = "ROLLBACK"
                    in_tx = False
                    sp_counter = 0
                else:
                    sql = f"DELETE FROM {table} WHERE {_fuzz_state_pred(rng)}"
            elif ch == "savepoint":
                if not in_tx:
                    steps.append(exec_step("BEGIN"))
                    in_tx = True
                    sp_counter = 0
                sp_counter += 1
                last_sp = f"sp_{idx}_{j}"
                sql = f"SAVEPOINT {last_sp}"
            else:
                if in_tx and sp_counter > 0:
                    sql = f"ROLLBACK TO SAVEPOINT {last_sp}"
                else:
                    sql = (
                        f"UPDATE {table} SET {_fuzz_state_set(rng)} "
                        f"WHERE {_fuzz_state_pred(rng)}"
                    )
            steps.append(exec_step(sql))
            steps.append(Step(
                sql=f"SELECT id, a, b, c, flag FROM {table} ORDER BY id",
                ordered=True,
            ))
        if in_tx:
            steps.append(exec_step("COMMIT"))
            steps.append(Step(
                sql=f"SELECT id, a, b, c, flag FROM {table} ORDER BY id",
                ordered=True,
            ))
        cases.append(Case(
            name=f"fuzz_stateful_{idx:03d}",
            category="fuzz_stateful",
            steps=steps,
            ordered=True,
        ))
    return cases


# ---------------------------------------------------------------------------
# Execution
# ---------------------------------------------------------------------------


def execute_axion(client: PgWireClient, sql: str) -> PgResult:
    return client.query(sql)


def execute_sqlite(conn: sqlite3.Connection, sql: str) -> tuple[list[str], list[tuple[Any, ...]]]:
    cur = conn.execute(sql)
    columns = [desc[0] for desc in cur.description] if cur.description else []
    rows = cur.fetchall() if cur.description else []
    return columns, rows


def setup_engines(client: PgWireClient, conn: sqlite3.Connection,
                  departments: list[tuple[int, str]],
                  employees: list[Employee]) -> None:
    for stmt in schema_statements() + data_statements(departments, employees):
        execute_axion(client, stmt)
        execute_sqlite(conn, stmt)


def result_summary(result: NormalizedResult, max_rows: int = 20) -> dict[str, Any]:
    rows = result.rows[:max_rows]
    return {
        "columns": result.columns,
        "row_count": len(result.rows),
        "rows": [list(row) for row in rows],
        "truncated": len(result.rows) > max_rows,
    }


def format_result_for_text(summary: dict[str, Any]) -> str:
    text = f"columns={summary['columns']} rows({summary['row_count']})="
    text += repr(summary["rows"])
    if summary.get("truncated"):
        text += " ..."
    return text


def run_case(case: Case, client: PgWireClient,
             conn: sqlite3.Connection) -> tuple[bool, int, int, list[dict[str, Any]]]:
    """Run one case. Returns (passed, checks_passed, checks_failed, failures)."""
    failures: list[dict[str, Any]] = []
    checks_passed = 0
    checks_failed = 0

    for step_index, step in enumerate(case.steps):
        sql_axion = step.sql if isinstance(step.sql, str) else step.sql["axion"]
        sql_sqlite = step.sql if isinstance(step.sql, str) else step.sql["sqlite"]
        ordered = case.ordered if step.ordered is None else step.ordered
        sql_display = (
            {"axion": sql_axion, "sqlite": sql_sqlite}
            if sql_axion != sql_sqlite
            else sql_axion
        )

        def record_failure(kind: str, reason: str,
                           axion_info: dict[str, Any] | None,
                           sqlite_info: dict[str, Any] | None,
                           first_diff: dict[str, Any] | None = None) -> None:
            failures.append({
                "case": case.name,
                "category": case.category,
                "step_index": step_index,
                "kind": kind,
                "ordered": ordered,
                "sql": sql_display,
                "reason": reason,
                "axion": axion_info,
                "sqlite": sqlite_info,
                "first_difference": first_diff,
            })

        # Execute on each requested engine.
        axion_result: PgResult | None = None
        axion_error: str | None = None
        if step.only != "sqlite":
            try:
                axion_result = execute_axion(client, sql_axion)
            except Exception as exc:  # noqa: BLE001 - report engine error as data
                axion_error = str(exc)

        sqlite_result: tuple[list[str], list[tuple[Any, ...]]] | None = None
        sqlite_error: str | None = None
        if step.only != "axion":
            try:
                sqlite_result = execute_sqlite(conn, sql_sqlite)
            except Exception as exc:  # noqa: BLE001
                sqlite_error = str(exc)

        if step.expect_error:
            engines = []
            if step.only != "sqlite":
                engines.append(("axion", axion_error))
            if step.only != "axion":
                engines.append(("sqlite", sqlite_error))
            missing = [name for name, err in engines if err is None]
            if not missing:
                checks_passed += 1
                continue
            checks_failed += 1
            record_failure(
                "expect_error",
                f"expected error but succeeded on: {', '.join(missing)}",
                {"error": axion_error} if axion_error else {"rows": "succeeded"},
                {"error": sqlite_error} if sqlite_error else {"rows": "succeeded"},
            )
            break

        # Non-error step: both requested engines must succeed.
        errors: list[str] = []
        if step.only != "sqlite" and axion_error is not None:
            errors.append(f"axion error: {axion_error}")
        if step.only != "axion" and sqlite_error is not None:
            errors.append(f"sqlite error: {sqlite_error}")
        if errors:
            checks_failed += 1
            record_failure(
                "query" if step.compare else "exec",
                "; ".join(errors),
                {"error": axion_error} if axion_error is not None else {"ok": True},
                {"error": sqlite_error} if sqlite_error is not None else {"ok": True},
            )
            break

        if not step.compare:
            checks_passed += 1
            continue

        # Compare query results. If only one engine ran, compare is invalid.
        if step.only is not None:
            checks_failed += 1
            record_failure(
                "query",
                f"compare step has only={step.only!r}; cannot compare single engine",
                None,
                None,
            )
            break

        assert axion_result is not None and sqlite_result is not None
        axion_norm = normalize_axion_result(axion_result, ordered)
        sqlite_norm = normalize_sqlite_result(sqlite_result[0], sqlite_result[1], ordered)
        ok, reason, first_diff = compare_normalized(axion_norm, sqlite_norm, ordered)
        if ok:
            checks_passed += 1
            continue
        checks_failed += 1
        record_failure(
            "query",
            reason or "results differ",
            result_summary(axion_norm),
            result_summary(sqlite_norm),
            first_diff,
        )
        break

    return (len(failures) == 0, checks_passed, checks_failed, failures)


def run_matrix(cases: list[Case], client: PgWireClient,
               conn: sqlite3.Connection) -> tuple[
                   list[dict[str, Any]], list[dict[str, Any]], int, int]:
    failures: list[dict[str, Any]] = []
    skipped: list[dict[str, Any]] = []
    checks_passed = 0
    checks_failed = 0
    for case in cases:
        if case.skip is not None:
            sql = case.steps[0].sql if case.steps else ""
            skipped.append({
                "name": case.name,
                "category": case.category,
                "sql": sql,
                "reason": case.skip,
            })
            continue
        _, case_passed, case_failed, case_failures = run_case(case, client, conn)
        checks_passed += case_passed
        checks_failed += case_failed
        failures.extend(case_failures)
    return failures, skipped, checks_passed, checks_failed


# ---------------------------------------------------------------------------
# CLI / reporting / self-check
# ---------------------------------------------------------------------------


def positive_int(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"expected positive integer, got {value!r}") from exc
    if parsed < 1:
        raise argparse.ArgumentTypeError(f"expected positive integer, got {value!r}")
    return parsed


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Deterministic differential SQL correctness test: AxionDB vs SQLite."
    )
    parser.add_argument("--axion-bin", default="axion",
                        help="axion binary used to launch `axion serve` (default: axion on PATH)")
    parser.add_argument("--rows", type=positive_int, default=32,
                        help="employee dataset rows (default: 32)")
    parser.add_argument("--seed", type=int, default=42,
                        help="deterministic seed for dataset generation (default: 42)")
    parser.add_argument("--json", action="store_true",
                        help="print machine-readable JSON result to stdout instead of text")
    parser.add_argument("--json-out", default=None,
                        help="write machine-readable JSON result to this path")
    parser.add_argument("--fuzz", nargs="?", const=200, default=0, type=positive_int,
                        metavar="N",
                        help="generate N deterministic random query cases plus N/10 "
                             "stateful DML/transaction scenarios (default N=200)")
    parser.add_argument("--self-check", action="store_true",
                        help="run stdlib-only normalization/determinism helper checks and exit")
    return parser


def self_check() -> int:
    assert canonical_number("20") == canonical_number("20.0") == "20"
    assert canonical_number("16666.67") == "16666.67"
    assert canonical_number("-0.0") == "0"
    assert canonical_axion_cell("t", BOOL_OID) == "1"
    assert canonical_axion_cell("f", BOOL_OID) == "0"
    assert canonical_axion_cell("t", 25) == "t"
    assert canonical_sqlite_cell(1) == "1"
    assert canonical_sqlite_cell(20.0) == "20"
    assert canonical_sqlite_cell("20.0") == "20.0"

    unsorted_rows = [("2",), ("1",)]
    unsorted_rows.sort(key=row_sort_key)
    axion = NormalizedResult(columns=["a"], rows=unsorted_rows)
    sqlite = NormalizedResult(columns=["A"], rows=[("1",), ("2",)])
    ok, _, _ = compare_normalized(axion, sqlite, ordered=False)
    assert ok, "unordered results should be sorted canonically"
    reversed_rows = NormalizedResult(columns=["a"], rows=[("2",), ("1",)])
    ok, _, _ = compare_normalized(reversed_rows, sqlite, ordered=True)
    assert not ok, "ordered results must preserve row order"

    data_a = generate_dataset(rows=17, seed=7)
    data_b = generate_dataset(rows=17, seed=7)
    assert data_a == data_b, "dataset generation must be deterministic"
    assert len(data_a[0]) == 5 and len(data_a[1]) == 17
    # Per-dept salary averages must be exact integers for AVG comparisons.
    by_dept: dict[int | None, list[int]] = {}
    for emp in data_a[1]:
        by_dept.setdefault(emp.dept_id, []).append(emp.salary)
    for salaries in by_dept.values():
        assert sum(salaries) % len(salaries) == 0

    cases_a = build_cases()
    cases_b = build_cases()
    assert [(c.name, c.category, c.skip) for c in cases_a] == [
        (c.name, c.category, c.skip) for c in cases_b
    ], "case matrix must be deterministic"
    required_categories = {
        "null_3vl", "like", "in_between", "joins", "group_by",
        "distinct_order_limit", "set_ops", "expressions", "subqueries_cte",
        "views", "materialized_views", "transactions", "constraints_upsert",
        "dates", "windows", "collation", "booleans",
    }
    present = {c.category for c in cases_a}
    assert required_categories <= present, f"missing categories: {required_categories - present}"
    skipped = [c for c in cases_a if c.skip is not None]
    assert len(skipped) >= 4, "known dialect differences must be explicitly skipped"
    for case in skipped:
        assert case.skip and case.steps, "skipped cases must document SQL and reason"
    for case in cases_a:
        if case.skip is None:
            assert case.steps, f"case {case.name} has no steps"

    fuzz_a = fuzz_query_cases(seed=123, count=25)
    fuzz_b = fuzz_query_cases(seed=123, count=25)
    assert [(c.name, c.steps) for c in fuzz_a] == [
        (c.name, c.steps) for c in fuzz_b
    ], "query fuzz generation must be deterministic"
    assert len(fuzz_a) == 25
    assert all(c.category == "fuzz_query" and c.steps for c in fuzz_a)
    assert any(c.steps[0].sql != fuzz_a[0].steps[0].sql for c in fuzz_a[1:])
    fuzz_other = fuzz_query_cases(seed=124, count=25)
    assert [c.steps[0].sql for c in fuzz_a] != [
        c.steps[0].sql for c in fuzz_other
    ], "different seeds should generate different query sequences"

    state_a = fuzz_stateful_cases(seed=123, count=5)
    state_b = fuzz_stateful_cases(seed=123, count=5)
    assert [(c.name, c.steps) for c in state_a] == [
        (c.name, c.steps) for c in state_b
    ], "stateful fuzz generation must be deterministic"
    assert len(state_a) == 5
    assert all(c.category == "fuzz_stateful" and len(c.steps) >= 3 for c in state_a)
    print("self-check: OK")
    return 0


def build_report(cases: list[Case], failures: list[dict[str, Any]],
                 skipped: list[dict[str, Any]], args: argparse.Namespace,
                 axion_info: dict[str, Any], checks_passed: int,
                 checks_failed: int) -> dict[str, Any]:
    skipped_names = {item["name"] for item in skipped}
    executed_cases = [c for c in cases if c.name not in skipped_names]
    failed_case_names = {f["case"] for f in failures}
    cases_passed = sum(1 for c in executed_cases if c.name not in failed_case_names)
    cases_failed = len(executed_cases) - cases_passed
    checks_total = checks_passed + checks_failed

    categories: dict[str, dict[str, int]] = {}
    for case in cases:
        entry = categories.setdefault(case.category, {"cases": 0, "skipped": 0})
        entry["cases"] += 1
        if case.skip is not None:
            entry["skipped"] += 1

    fuzz_n = getattr(args, "fuzz", 0) or 0
    payload: dict[str, Any] = {
        "ok": not failures,
        "config": {
            "seed": args.seed,
            "rows": args.rows,
            "fuzz_query_cases": fuzz_n,
            "fuzz_stateful_cases": max(1, fuzz_n // 10) if fuzz_n else 0,
        },
        "engines": {
            "axion": axion_info,
            "sqlite": {"python_module": "sqlite3", "sqlite_version": sqlite3.sqlite_version},
        },
        "summary": {
            "cases_total": len(cases),
            "cases_executed": len(executed_cases),
            "cases_passed": cases_passed,
            "cases_failed": cases_failed,
            "checks_total": checks_total,
            "checks_passed": checks_passed,
            "checks_failed": checks_failed,
            "skipped": len(skipped),
        },
        "categories": categories,
        "first_failure": failures[0] if failures else None,
        "failures": failures,
        "skipped": skipped,
        "notes": [
            "Non-exhaustive differential matrix over a portable SQL subset.",
            "SQLite pragmas: foreign_keys=ON, case_sensitive_like=ON (ASCII LIKE matches Axion).",
            "Normalization: column names case-insensitive; Axion bool t/f -> 1/0; "
            "numbers canonicalized via Decimal (20 == 20.0); text/date/timestamp exact strings; "
            "unordered result rows sorted canonically.",
            "Materialized views: Axion CREATE/REFRESH MATERIALIZED VIEW compared against a "
            "plain SQLite VIEW queried after each Axion refresh.",
            "Not asserted: non-ASCII/locale collation (ASCII NOCASE and column/index DDL "
            "COLLATE NOCASE/BINARY are asserted; UNICODE_NOCASE is Axion-only), typed "
            "DATE/TIMESTAMP literal syntax, ILIKE, INTERSECT ALL/EXCEPT ALL, raw boolean "
            "literal output, multi-argument COUNT(DISTINCT ...).",
            "With --fuzz the same normalization/dialect rules apply to deterministic generated "
            "SQL expressions, joins, aggregates, CTE/set operations, and stateful DML/savepoint "
            "sequences seeded by --seed.",
        ],
    }
    return payload


def print_text_report(report: dict[str, Any]) -> None:
    summary = report["summary"]
    config = report["config"]
    print("AxionDB vs SQLite differential SQL test")
    print(f"seed={config['seed']} rows={config['rows']}")
    print(
        f"cases: {summary['cases_passed']} passed, {summary['cases_failed']} failed, "
        f"{summary['skipped']} skipped "
        f"(executed {summary['cases_executed']}/{summary['cases_total']}); "
        f"checks: {summary['checks_passed']} passed, {summary['checks_failed']} failed"
    )
    print("categories:")
    for name in sorted(report["categories"]):
        entry = report["categories"][name]
        print(f"  {name}: {entry['cases']} cases ({entry['skipped']} skipped)")
    if report["ok"]:
        print("PASS")
    else:
        print("FAIL")
        failure = report["first_failure"]
        assert failure is not None
        print("first differing query/result:")
        print(f"  case: {failure['case']} [{failure['category']}] step {failure['step_index']}")
        print(f"  kind: {failure['kind']} ordered={failure['ordered']}")
        if isinstance(failure["sql"], dict):
            print(f"  sql (axion): {failure['sql']['axion']}")
            print(f"  sql (sqlite): {failure['sql']['sqlite']}")
        else:
            print(f"  sql: {failure['sql']}")
        print(f"  reason: {failure['reason']}")
        for engine in ("axion", "sqlite"):
            info = failure.get(engine)
            if info is None:
                continue
            if "error" in info:
                print(f"  {engine}: ERROR {info['error']}")
            elif "columns" in info:
                print(f"  {engine}: {format_result_for_text(info)}")
            else:
                print(f"  {engine}: {info}")
        if failure.get("first_difference") is not None:
            print(f"  first_difference: {failure['first_difference']}")
        if len(report["failures"]) > 1:
            print(f"  ... and {len(report['failures']) - 1} more failure(s)")
    if report["skipped"]:
        print("skipped cases:")
        for item in report["skipped"]:
            print(f"  - {item['name']}: {item['reason']}")


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.self_check:
        return self_check()

    departments, employees = generate_dataset(args.rows, args.seed)
    cases = build_cases()
    if args.fuzz:
        cases = cases + fuzz_query_cases(args.seed, args.fuzz)
        cases = cases + fuzz_stateful_cases(args.seed, max(1, args.fuzz // 10))

    binary = args.axion_bin
    resolved = shutil.which(binary) if os.sep not in binary else binary
    if not resolved or not os.path.exists(resolved):
        print(
            f"error: axion binary not found: {binary!r}; pass --axion-bin <path>",
            file=sys.stderr,
        )
        return 2

    server = AxionServerProcess(resolved)
    client: PgWireClient | None = None
    conn: sqlite3.Connection | None = None
    try:
        host, port = server.start()
        client = connect_pg(host, port, "axion", "axion")
        conn = sqlite3.connect(":memory:", isolation_level=None)
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("PRAGMA case_sensitive_like = ON")
        setup_engines(client, conn, departments, employees)
        failures, skipped, checks_passed, checks_failed = run_matrix(cases, client, conn)
        axion_info = {
            "mode": "launched `axion serve` on ephemeral loopback with temp data dir",
            "binary": resolved,
            "addr": f"{host}:{port}",
        }
        report = build_report(
            cases, failures, skipped, args, axion_info, checks_passed, checks_failed
        )
    except Exception as exc:  # noqa: BLE001 - fatal setup/runtime error
        print(f"error: differential SQL test failed to run: {exc}", file=sys.stderr)
        return 2
    finally:
        if conn is not None:
            conn.close()
        if client is not None:
            client.close()
        server.stop()

    if args.json_out:
        Path(args.json_out).write_text(
            json.dumps(report, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
    if args.json:
        print(json.dumps(report, indent=2, sort_keys=True))
    else:
        print_text_report(report)
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
