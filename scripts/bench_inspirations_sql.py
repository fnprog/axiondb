#!/usr/bin/env python3
"""Benchmark AxionDB (PGWire relational SQL) against inspiration databases.

Runs one deterministic relational SQL workload plan across AxionDB,
PostgreSQL, SQLite, Turso (pyturso), and DuckDB, using the same schema and
literal SQL text per operation for every engine. Optional engine modules are
skipped cleanly with a recorded reason when unavailable.

Engines:
  axion     launched through scripts/bench_compare.py's AxionServerProcess and
            minimal stdlib PGWire v3 simple-query client (literal SQL)
  postgres  psycopg3 (autocommit=True, prepare_threshold=None so no automatic
            server-side prepare; note psycopg3 still uses extended query
            protocol for each execute)
  sqlite    stdlib sqlite3 on a temporary on-disk file, isolation_level=None
            (autocommit)
  turso     pyturso on a temporary on-disk file, isolation_level=None
            (autocommit; SQLite-compatible SQL)
  duckdb    duckdb on a temporary on-disk file, default autocommit

Schema (portable across all five engines):
  <table> (id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL,
           name TEXT NOT NULL) with an index on grp
  join_lookup uses parents/children tables:
    parents  (id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL,
              name TEXT NOT NULL)
    children (id INT PRIMARY KEY, parent_id INT NOT NULL, val INT NOT NULL,
              name TEXT NOT NULL) with an index on parent_id

Methodology:
  - Deterministic data/operations from --seed, --rows, --repeat, and
    --batch-size. --repeat is the number of timed operations for every
    workload; bulk_insert inserts --batch-size rows per operation (so
    repeat * batch_size rows total), individual_insert inserts repeat rows,
    and transaction_insert runs repeat explicit BEGIN/COMMIT transactions of
    --batch-size rows each.
  - Schema setup, read-workload preload, teardown, and verification are
    untimed. All engines run autocommit (one durable statement per statement,
    or one explicit BEGIN/COMMIT per transaction_insert op). No tuning or
    engine-specific pragmas are applied.
  - Latency is per timed operation (a delete_insert op is DELETE+INSERT; a
    transaction_insert op includes BEGIN, all inserts, and COMMIT).
    p50/p95/p99 use nearest-rank percentiles over client-observed wall-clock
    latency in ms. ops/s is timed operations per wall second; rows/s is
    inserted rows per wall second (null for read/update-only workloads).
  - Verification: every timed SELECT result is compared against the
    independently computed expected rows, and after each timed loop the final
    table state is checked with
    SELECT COUNT(*), SUM(id), SUM(val), MIN(id), MAX(id), MIN(val), MAX(val).
    Values are normalized by schema kind (int/text/float); AVG is compared
    with a small float tolerance because PostgreSQL returns numeric while
    SQLite/DuckDB/Turso/Axion return float-like values. Any mismatch or SQL
    error makes the script exit non-zero.

Differences handled by the harness:
  - AxionDB's PGWire simple query returns every cell as text; PostgreSQL and
    DuckDB return typed Python objects; SQLite/Turso return DBAPI tuples.
  - DuckDB's Python cursor returns a one-column result even for DDL/DML;
    SQLite/Turso/psycopg have cursor.description=None for non-SELECT.
  - AVG(INT) is numeric/Decimal in PostgreSQL, double/float in SQLite/Turso/
    DuckDB, and float text in AxionDB; aggregate verification tolerates small
    representation differences while comparing group/count/sum exactly.

Usage:
  python3 scripts/bench_inspirations_sql.py --self-check
  python3 scripts/bench_inspirations_sql.py \
      --axion-bin target/release/axion \
      --postgres-url 'host=127.0.0.1 port=55432 user=postgres dbname=bench sslmode=disable' \
      --rows 1000 --repeat 500 --seed 42 --batch-size 100 \
      --json-out bench-insp.json --markdown-out bench-insp.md
  python3 scripts/bench_inspirations_sql.py --engines sqlite,duckdb --rows 100 --repeat 20
"""

from __future__ import annotations

import argparse
import datetime as _dt
import hashlib
import importlib.metadata as importlib_metadata
import json
import math
import os
import platform
import random
import re
import shutil
import sqlite3
import sys
import tempfile
import time
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from bench_compare import (  # noqa: E402
    AxionServerProcess,
    connect_pg,
    parse_host_port,
    percentile_nearest_rank,
    redact_url,
)

GROUP_CARDINALITY = 64
RANGE_SPAN = 3
PRELOAD_BATCH_SIZE = 100
DEFAULT_ENGINES = "axion,postgres,sqlite,turso,duckdb"
WORKLOAD_ORDER = {
    "point_select": 0,
    "indexed_range": 1,
    "aggregate_group_by": 2,
    "count_star": 3,
    "individual_insert": 4,
    "bulk_insert": 5,
    "mixed_read_write": 6,
    "update_point": 7,
    "delete_insert": 8,
    "join_lookup": 9,
    "transaction_insert": 10,
}
ENGINE_ORDER = {
    "axion": 0,
    "postgres": 1,
    "sqlite": 2,
    "turso": 3,
    "duckdb": 4,
}
ITEM_KINDS = ["int", "int", "int", "text"]
JOIN_KINDS = ["int", "int", "int", "text", "int", "int", "text"]
AGG_KINDS = ["int", "int", "int", "float"]
FINAL_KINDS = ["int"] * 7


def _sql_literal(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


# ---------------------------------------------------------------------------
# Deterministic workload plan
# ---------------------------------------------------------------------------


@dataclass
class TimedOp:
    statements: list[str]
    expected_rows: list[tuple[Any, ...]] | None = None
    row_kinds: list[str] | None = None


@dataclass
class VerificationSpec:
    label: str
    sql: str
    expected_rows: list[tuple[Any, ...]]
    row_kinds: list[str]


@dataclass
class WorkloadPlan:
    name: str
    description: str
    unit: str
    setup: list[str]
    preload: list[str]
    teardown: list[str]
    ops: list[TimedOp]
    verifications: list[VerificationSpec]
    params: dict[str, Any] = field(default_factory=dict)
    rows_per_op: int | None = None
    rows_inserted: int = 0

    def statement_plan_sha256(self) -> str:
        h = hashlib.sha256()
        for label, stmts in (
            ("setup", self.setup),
            ("preload", self.preload),
            ("teardown", self.teardown),
        ):
            h.update(label.encode() + b"\x00")
            for stmt in stmts:
                h.update(stmt.encode("utf-8") + b"\x00")
        h.update(b"ops\x00")
        for op in self.ops:
            for stmt in op.statements:
                h.update(stmt.encode("utf-8") + b"\x00")
            h.update(b"\x01")
        h.update(b"verification\x00")
        for spec in self.verifications:
            h.update(spec.sql.encode("utf-8") + b"\x00")
        return h.hexdigest()


def _make_records(count: int, seed: int) -> list[tuple[int, int, int, str]]:
    rng = random.Random(f"{seed}:data")
    records: list[tuple[int, int, int, str]] = []
    for row_id in range(1, count + 1):
        grp = rng.randrange(GROUP_CARDINALITY)
        val = rng.randrange(1_000_000)
        label = f"item-{row_id:07d}-{rng.randrange(10_000):04d}"
        records.append((row_id, grp, val, label))
    return records


def _items_setup(table: str, index_name: str) -> list[str]:
    return [
        f"DROP INDEX IF EXISTS {index_name}",
        f"DROP TABLE IF EXISTS {table}",
        (
            f"CREATE TABLE {table} ("
            "id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL, name TEXT NOT NULL)"
        ),
        f"CREATE INDEX {index_name} ON {table} (grp)",
    ]


def _items_teardown(table: str, index_name: str) -> list[str]:
    return [
        f"DROP INDEX IF EXISTS {index_name}",
        f"DROP TABLE IF EXISTS {table}",
    ]


def _insert_row_sql(table: str, rec: tuple[int, int, int, str]) -> str:
    row_id, grp, val, label = rec
    return (
        f"INSERT INTO {table} (id, grp, val, name) VALUES "
        f"({row_id}, {grp}, {val}, {_sql_literal(label)})"
    )


def _insert_batches(
    table: str,
    records: list[tuple[int, int, int, str]],
    chunk_size: int,
    columns: tuple[str, str, str, str] = ("id", "grp", "val", "name"),
) -> list[str]:
    column_list = ", ".join(columns)
    stmts: list[str] = []
    for start in range(0, len(records), chunk_size):
        values = ", ".join(
            f"({row_id}, {grp}, {val}, {_sql_literal(label)})"
            for row_id, grp, val, label in records[start:start + chunk_size]
        )
        stmts.append(f"INSERT INTO {table} ({column_list}) VALUES {values}")
    return stmts


def _final_aggregate_spec(
    label: str,
    table: str,
    rows: list[tuple[int, int, int, str]] | tuple[Any, ...],
) -> VerificationSpec:
    if isinstance(rows, tuple):
        state = [rows]
    else:
        state = rows
    ids = [int(row[0]) for row in state]
    vals = [int(row[2]) for row in state]
    expected = [(
        len(state),
        sum(ids),
        sum(vals),
        min(ids),
        max(ids),
        min(vals),
        max(vals),
    )]
    sql = (
        "SELECT COUNT(*), SUM(id), SUM(val), MIN(id), MAX(id), MIN(val), MAX(val) "
        f"FROM {table}"
    )
    return VerificationSpec(label, sql, expected, FINAL_KINDS)


def build_plans(rows: int, repeat: int, seed: int, batch_size: int) -> list[WorkloadPlan]:
    if rows < 1 or repeat < 1 or batch_size < 1:
        raise ValueError("rows, repeat, and batch-size must be positive")

    preload_chunk = min(PRELOAD_BATCH_SIZE, max(1, batch_size))
    plans: list[WorkloadPlan] = []

    # point_select ---------------------------------------------------------
    table = "bench_insp_point_select"
    index_name = "idx_bench_insp_point_select_grp"
    records = _make_records(rows, seed)
    rng = random.Random(f"{seed}:point_select")
    point_ids = [rng.randint(1, rows) for _ in range(repeat)]
    plans.append(WorkloadPlan(
        name="point_select",
        description="Primary-key point SELECT",
        unit="query",
        setup=_items_setup(table, index_name),
        preload=_insert_batches(table, records, preload_chunk),
        teardown=_items_teardown(table, index_name),
        ops=[
            TimedOp(
                [f"SELECT id, grp, val, name FROM {table} WHERE id = {row_id}"],
                expected_rows=[records[row_id - 1]],
                row_kinds=ITEM_KINDS,
            )
            for row_id in point_ids
        ],
        verifications=[_final_aggregate_spec("final table aggregate", table, records)],
        params={
            "rows": rows,
            "queries": repeat,
            "primary_key_ids": "deterministic random samples from 1..rows",
        },
    ))

    # indexed_range --------------------------------------------------------
    table = "bench_insp_indexed_range"
    index_name = "idx_bench_insp_indexed_range_grp"
    records = _make_records(rows, seed)
    rng = random.Random(f"{seed}:indexed_range")
    lows = [rng.randrange(0, GROUP_CARDINALITY - RANGE_SPAN) for _ in range(repeat)]
    range_ops: list[TimedOp] = []
    for low in lows:
        high = low + RANGE_SPAN
        expected = [rec for rec in records if low <= rec[1] <= high]
        range_ops.append(TimedOp(
            [
                f"SELECT id, grp, val, name FROM {table} "
                f"WHERE grp >= {low} AND grp <= {high} ORDER BY id"
            ],
            expected_rows=expected,
            row_kinds=ITEM_KINDS,
        ))
    plans.append(WorkloadPlan(
        name="indexed_range",
        description="Indexed range SELECT on grp (inclusive [low, low+span]), ordered by id",
        unit="query",
        setup=_items_setup(table, index_name),
        preload=_insert_batches(table, records, preload_chunk),
        teardown=_items_teardown(table, index_name),
        ops=range_ops,
        verifications=[_final_aggregate_spec("final table aggregate", table, records)],
        params={
            "rows": rows,
            "queries": repeat,
            "group_cardinality": GROUP_CARDINALITY,
            "range_span": RANGE_SPAN,
            "ranges": "deterministic random lows in 0..group_cardinality-range_span-1",
        },
    ))

    # aggregate_group_by ---------------------------------------------------
    table = "bench_insp_aggregate_group_by"
    index_name = "idx_bench_insp_aggregate_group_by_grp"
    records = _make_records(rows, seed)
    groups: dict[int, list[int]] = {}
    for _, grp, val, _ in records:
        entry = groups.setdefault(grp, [0, 0])
        entry[0] += 1
        entry[1] += val
    agg_expected = [
        (grp, count, sum_val, sum_val / count)
        for grp, (count, sum_val) in sorted(groups.items())
    ]
    agg_sql = (
        f"SELECT grp, COUNT(*), SUM(val), AVG(val) FROM {table} "
        "GROUP BY grp ORDER BY grp"
    )
    plans.append(WorkloadPlan(
        name="aggregate_group_by",
        description="GROUP BY aggregate (COUNT/SUM/AVG) over the full table",
        unit="query",
        setup=_items_setup(table, index_name),
        preload=_insert_batches(table, records, preload_chunk),
        teardown=_items_teardown(table, index_name),
        ops=[
            TimedOp([agg_sql], expected_rows=agg_expected, row_kinds=AGG_KINDS)
            for _ in range(repeat)
        ],
        verifications=[_final_aggregate_spec("final table aggregate", table, records)],
        params={
            "rows": rows,
            "queries": repeat,
            "group_cardinality": GROUP_CARDINALITY,
            "query": agg_sql,
        },
    ))

    # count_star -----------------------------------------------------------
    table = "bench_insp_count_star"
    index_name = "idx_bench_insp_count_star_grp"
    records = _make_records(rows, seed)
    count_sql = f"SELECT COUNT(*) FROM {table}"
    plans.append(WorkloadPlan(
        name="count_star",
        description="Full-table COUNT(*)",
        unit="query",
        setup=_items_setup(table, index_name),
        preload=_insert_batches(table, records, preload_chunk),
        teardown=_items_teardown(table, index_name),
        ops=[
            TimedOp([count_sql], expected_rows=[(rows,)], row_kinds=["int"])
            for _ in range(repeat)
        ],
        verifications=[_final_aggregate_spec("final table aggregate", table, records)],
        params={"rows": rows, "queries": repeat, "query": count_sql},
    ))

    # individual_insert ----------------------------------------------------
    table = "bench_insp_individual_insert"
    index_name = "idx_bench_insp_individual_insert_grp"
    records = _make_records(repeat, seed)
    plans.append(WorkloadPlan(
        name="individual_insert",
        description="Single-row INSERT statements into an empty indexed table",
        unit="single-row insert statement",
        setup=_items_setup(table, index_name),
        preload=[],
        teardown=_items_teardown(table, index_name),
        ops=[TimedOp([_insert_row_sql(table, rec)]) for rec in records],
        verifications=[_final_aggregate_spec("final table aggregate", table, records)],
        params={"statements": repeat, "rows_inserted": repeat},
        rows_per_op=1,
        rows_inserted=repeat,
    ))

    # bulk_insert ----------------------------------------------------------
    table = "bench_insp_bulk_insert"
    index_name = "idx_bench_insp_bulk_insert_grp"
    total_rows = repeat * batch_size
    records = _make_records(total_rows, seed)
    batch_ops = [
        TimedOp([sql])
        for sql in _insert_batches(table, records, batch_size)
    ]
    plans.append(WorkloadPlan(
        name="bulk_insert",
        description=f"Multi-row INSERT statements of {batch_size} rows into an empty indexed table",
        unit=f"batch statement ({batch_size} rows)",
        setup=_items_setup(table, index_name),
        preload=[],
        teardown=_items_teardown(table, index_name),
        ops=batch_ops,
        verifications=[_final_aggregate_spec("final table aggregate", table, records)],
        params={
            "batch_size": batch_size,
            "statements": repeat,
            "rows_inserted": total_rows,
        },
        rows_per_op=batch_size,
        rows_inserted=total_rows,
    ))

    # mixed_read_write -----------------------------------------------------
    table = "bench_insp_mixed_read_write"
    index_name = "idx_bench_insp_mixed_read_write_grp"
    inserts = repeat // 2
    max_id = rows + inserts
    records = _make_records(max_id, seed)
    rng = random.Random(f"{seed}:mixed_read_write")
    mixed_ops: list[TimedOp] = []
    reads = 0
    writes = 0
    for i in range(repeat):
        if i % 2 == 0:
            row_id = rng.randint(1, rows)
            reads += 1
            mixed_ops.append(TimedOp(
                [f"SELECT id, grp, val, name FROM {table} WHERE id = {row_id}"],
                expected_rows=[records[row_id - 1]],
                row_kinds=ITEM_KINDS,
            ))
        else:
            new_id = rows + (i // 2) + 1
            writes += 1
            mixed_ops.append(TimedOp([_insert_row_sql(table, records[new_id - 1])]))
    plans.append(WorkloadPlan(
        name="mixed_read_write",
        description="Alternating 50/50 point SELECT and single-row INSERT",
        unit="mixed operation",
        setup=_items_setup(table, index_name),
        preload=_insert_batches(table, records[:rows], preload_chunk),
        teardown=_items_teardown(table, index_name),
        ops=mixed_ops,
        verifications=[_final_aggregate_spec("final table aggregate", table, records)],
        params={
            "rows": rows,
            "operations": repeat,
            "reads": reads,
            "writes": writes,
            "pattern": "even index = point SELECT, odd index = single-row INSERT",
            "new_primary_key_range": f"{rows + 1}..{rows + writes}",
        },
        rows_inserted=writes,
    ))

    # update_point ---------------------------------------------------------
    table = "bench_insp_update_point"
    index_name = "idx_bench_insp_update_point_grp"
    records = _make_records(rows, seed)
    state = {rec[0]: rec for rec in records}
    rng = random.Random(f"{seed}:update_point")
    update_ops: list[TimedOp] = []
    for _ in range(repeat):
        row_id = rng.randint(1, rows)
        new_val = rng.randrange(1_000_000)
        old = state[row_id]
        state[row_id] = (old[0], old[1], new_val, old[3])
        update_ops.append(TimedOp([
            f"UPDATE {table} SET val = {new_val} WHERE id = {row_id}"
        ]))
    final_rows = list(state.values())
    plans.append(WorkloadPlan(
        name="update_point",
        description="UPDATE val by primary key",
        unit="point UPDATE statement",
        setup=_items_setup(table, index_name),
        preload=_insert_batches(table, records, preload_chunk),
        teardown=_items_teardown(table, index_name),
        ops=update_ops,
        verifications=[_final_aggregate_spec("final table aggregate", table, final_rows)],
        params={"rows": rows, "statements": repeat},
    ))

    # delete_insert --------------------------------------------------------
    table = "bench_insp_delete_insert"
    index_name = "idx_bench_insp_delete_insert_grp"
    records = _make_records(rows, seed)
    state = {rec[0]: rec for rec in records}
    rng = random.Random(f"{seed}:delete_insert")
    delete_insert_ops: list[TimedOp] = []
    for i in range(repeat):
        row_id = rng.randint(1, rows)
        new_grp = rng.randrange(GROUP_CARDINALITY)
        new_val = rng.randrange(1_000_000)
        replacement = (row_id, new_grp, new_val, f"repl-{row_id:07d}-{i:05d}")
        delete_insert_ops.append(TimedOp([
            f"DELETE FROM {table} WHERE id = {row_id}",
            _insert_row_sql(table, replacement),
        ]))
        state[row_id] = replacement
    final_rows = list(state.values())
    plans.append(WorkloadPlan(
        name="delete_insert",
        description="DELETE by primary key then INSERT replacement (two autocommit statements)",
        unit="statement pair (DELETE by PK + INSERT replacement)",
        setup=_items_setup(table, index_name),
        preload=_insert_batches(table, records, preload_chunk),
        teardown=_items_teardown(table, index_name),
        ops=delete_insert_ops,
        verifications=[_final_aggregate_spec("final table aggregate", table, final_rows)],
        params={"rows": rows, "operations": repeat, "rows_inserted": repeat},
        rows_inserted=repeat,
    ))

    # join_lookup ----------------------------------------------------------
    parent_table = "bench_insp_join_parents"
    child_table = "bench_insp_join_children"
    child_index = "idx_bench_insp_join_children_parent"
    parents_count = max(1, rows // 4)
    children_count = rows
    prng = random.Random(f"{seed}:join_parents")
    parents: list[tuple[int, int, int, str]] = []
    for parent_id in range(1, parents_count + 1):
        parents.append((
            parent_id,
            prng.randrange(GROUP_CARDINALITY),
            prng.randrange(1_000_000),
            f"parent-{parent_id:07d}-{prng.randrange(10_000):04d}",
        ))
    crng = random.Random(f"{seed}:join_children")
    children: list[tuple[int, int, int, str]] = []
    for child_id in range(1, children_count + 1):
        children.append((
            child_id,
            ((child_id - 1) % parents_count) + 1,
            crng.randrange(1_000_000),
            f"child-{child_id:07d}-{crng.randrange(10_000):04d}",
        ))
    children_by_parent: dict[int, list[tuple[int, int, int, str]]] = {}
    for child in children:
        children_by_parent.setdefault(child[1], []).append(child)
    join_setup = [
        f"DROP INDEX IF EXISTS {child_index}",
        f"DROP TABLE IF EXISTS {child_table}",
        f"DROP TABLE IF EXISTS {parent_table}",
        (
            f"CREATE TABLE {parent_table} ("
            "id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL, name TEXT NOT NULL)"
        ),
        (
            f"CREATE TABLE {child_table} ("
            "id INT PRIMARY KEY, parent_id INT NOT NULL, val INT NOT NULL, name TEXT NOT NULL)"
        ),
        f"CREATE INDEX {child_index} ON {child_table} (parent_id)",
    ]
    join_teardown = [
        f"DROP INDEX IF EXISTS {child_index}",
        f"DROP TABLE IF EXISTS {child_table}",
        f"DROP TABLE IF EXISTS {parent_table}",
    ]
    rng = random.Random(f"{seed}:join_lookup")
    join_ops: list[TimedOp] = []
    for _ in range(repeat):
        parent_id = rng.randint(1, parents_count)
        parent = parents[parent_id - 1]
        expected = [
            (
                parent[0], parent[1], parent[2], parent[3],
                child[0], child[2], child[3],
            )
            for child in children_by_parent.get(parent_id, [])
        ]
        join_ops.append(TimedOp(
            [
                f"SELECT p.id, p.grp, p.val, p.name, c.id, c.val, c.name "
                f"FROM {parent_table} p INNER JOIN {child_table} c "
                f"ON c.parent_id = p.id WHERE p.id = {parent_id} ORDER BY c.id"
            ],
            expected_rows=expected,
            row_kinds=JOIN_KINDS,
        ))
    plans.append(WorkloadPlan(
        name="join_lookup",
        description="Parent/child inner equi-join by parent primary key, ordered by child id",
        unit="query",
        setup=join_setup,
        preload=(
            _insert_batches(parent_table, parents, preload_chunk)
            + _insert_batches(
                child_table, children, preload_chunk,
                columns=("id", "parent_id", "val", "name"),
            )
        ),
        teardown=join_teardown,
        ops=join_ops,
        verifications=[
            _final_aggregate_spec("children final aggregate", child_table, children),
            _final_aggregate_spec("parents final aggregate", parent_table, parents),
        ],
        params={
            "parents": parents_count,
            "children": children_count,
            "queries": repeat,
            "parent_id_selection": f"deterministic random samples from 1..{parents_count}",
        },
    ))

    # transaction_insert ---------------------------------------------------
    table = "bench_insp_transaction_insert"
    index_name = "idx_bench_insp_transaction_insert_grp"
    total_rows = repeat * batch_size
    records = _make_records(total_rows, seed)
    tx_ops: list[TimedOp] = []
    for tx_idx in range(repeat):
        chunk = records[tx_idx * batch_size:(tx_idx + 1) * batch_size]
        stmts = ["BEGIN"]
        stmts.extend(_insert_row_sql(table, rec) for rec in chunk)
        stmts.append("COMMIT")
        tx_ops.append(TimedOp(stmts))
    plans.append(WorkloadPlan(
        name="transaction_insert",
        description=f"{batch_size} single-row INSERTs inside one explicit BEGIN/COMMIT per op",
        unit=f"transaction ({batch_size} rows)",
        setup=_items_setup(table, index_name),
        preload=[],
        teardown=_items_teardown(table, index_name),
        ops=tx_ops,
        verifications=[_final_aggregate_spec("final table aggregate", table, records)],
        params={
            "batch_size": batch_size,
            "transactions": repeat,
            "rows_inserted": total_rows,
        },
        rows_per_op=batch_size,
        rows_inserted=total_rows,
    ))

    return plans


# ---------------------------------------------------------------------------
# Result normalization and verification
# ---------------------------------------------------------------------------


def _to_int(value: Any) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, int):
        return value
    if isinstance(value, Decimal):
        if value != value.to_integral_value():
            raise ValueError(f"non-integral Decimal in int column: {value!r}")
        return int(value)
    if isinstance(value, float):
        if not value.is_integer():
            raise ValueError(f"non-integral float in int column: {value!r}")
        return int(value)
    if isinstance(value, (bytes, bytearray)):
        value = bytes(value).decode("utf-8")
    if isinstance(value, str):
        return int(value.strip())
    return int(value)


def _to_text(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, (bytes, bytearray)):
        return bytes(value).decode("utf-8")
    return str(value)


def _to_float(value: Any) -> float | None:
    if value is None:
        return None
    return float(value)


def normalize_rows(rows: list[Any], kinds: list[str]) -> list[tuple[Any, ...]]:
    normalized: list[tuple[Any, ...]] = []
    for row in rows:
        if len(row) != len(kinds):
            raise ValueError(
                f"expected {len(kinds)} columns, got {len(row)}: {row!r}"
            )
        cells: list[Any] = []
        for cell, kind in zip(row, kinds):
            if kind == "int":
                cells.append(_to_int(cell))
            elif kind == "text":
                cells.append(_to_text(cell))
            elif kind == "float":
                cells.append(_to_float(cell))
            else:
                raise ValueError(f"unknown kind: {kind}")
        normalized.append(tuple(cells))
    return normalized


def _canonical_sort(rows: list[tuple[Any, ...]]) -> list[tuple[Any, ...]]:
    def key(row: tuple[Any, ...]) -> tuple[tuple[int, Any], ...]:
        return tuple((1, 0) if value is None else (0, value) for value in row)

    return sorted(rows, key=key)


def compare_result_rows(
    actual_raw: list[Any],
    expected: list[tuple[Any, ...]],
    kinds: list[str],
) -> tuple[bool, str]:
    try:
        actual = normalize_rows(actual_raw, kinds)
        wanted = normalize_rows(expected, kinds)
    except Exception as exc:
        return False, f"normalization failed: {type(exc).__name__}: {exc}"
    if len(actual) != len(wanted):
        return False, f"row count mismatch: actual={len(actual)} expected={len(wanted)}"
    actual_sorted = _canonical_sort(actual)
    wanted_sorted = _canonical_sort(wanted)
    for row_idx, (actual_row, wanted_row) in enumerate(zip(actual_sorted, wanted_sorted)):
        for col_idx, (actual_cell, wanted_cell) in enumerate(zip(actual_row, wanted_row)):
            if kinds[col_idx] == "float":
                if actual_cell is None or wanted_cell is None:
                    if actual_cell is not wanted_cell:
                        return False, (
                            f"row {row_idx} col {col_idx}: "
                            f"actual={actual_cell!r} expected={wanted_cell!r}"
                        )
                    continue
                if not math.isclose(
                    float(actual_cell), float(wanted_cell), rel_tol=1e-6, abs_tol=1e-6
                ):
                    return False, (
                        f"row {row_idx} col {col_idx}: "
                        f"actual={actual_cell!r} expected={wanted_cell!r}"
                    )
            elif actual_cell != wanted_cell:
                return False, (
                    f"row {row_idx} col {col_idx}: "
                    f"actual={actual_cell!r} expected={wanted_cell!r}"
                )
    return True, ""


# ---------------------------------------------------------------------------
# Engine adapters
# ---------------------------------------------------------------------------


class EngineUnavailable(RuntimeError):
    pass


class Engine:
    name = "engine"

    def __init__(self, info: dict[str, Any]):
        self.info = info

    def execute(self, sql: str) -> list[Any]:
        raise NotImplementedError

    def close(self) -> None:
        pass


class SqliteEngine(Engine):
    name = "sqlite"

    def __init__(self, workdir: str):
        db_path = os.path.join(workdir, "bench.sqlite3")
        self.conn = sqlite3.connect(db_path, isolation_level=None)
        self.cur = self.conn.cursor()
        mode = self.cur.execute("PRAGMA journal_mode").fetchone()[0]
        sync = self.cur.execute("PRAGMA synchronous").fetchone()[0]
        page_size = self.cur.execute("PRAGMA page_size").fetchone()[0]
        super().__init__({
            "driver": f"python sqlite3 (SQLite {sqlite3.sqlite_version})",
            "database": "temporary on-disk file",
            "settings": (
                f"isolation_level=None autocommit; default journal_mode={mode}, "
                f"synchronous={sync}, page_size={page_size}"
            ),
        })

    def execute(self, sql: str) -> list[Any]:
        self.cur.execute(sql)
        if self.cur.description is None:
            return []
        return self.cur.fetchall()

    def close(self) -> None:
        self.conn.close()


class TursoEngine(Engine):
    name = "turso"

    def __init__(self, workdir: str, turso_module: Any):
        db_path = os.path.join(workdir, "bench.turso.db")
        self.conn = turso_module.connect(db_path, isolation_level=None)
        self.cur = self.conn.cursor()
        try:
            version = importlib_metadata.version("pyturso")
        except Exception:
            version = "unknown"
        super().__init__({
            "driver": f"pyturso {version} (Turso Python driver)",
            "database": "temporary on-disk file",
            "settings": "isolation_level=None autocommit; default settings",
        })

    def execute(self, sql: str) -> list[Any]:
        self.cur.execute(sql)
        if self.cur.description is None:
            return []
        return self.cur.fetchall()

    def close(self) -> None:
        self.conn.close()


class DuckDbEngine(Engine):
    name = "duckdb"

    def __init__(self, workdir: str, duckdb_module: Any):
        db_path = os.path.join(workdir, "bench.duckdb")
        self.conn = duckdb_module.connect(db_path)
        self.cur = self.conn.cursor()
        super().__init__({
            "driver": f"duckdb {duckdb_module.__version__} (Python driver)",
            "database": "temporary on-disk file",
            "settings": "default autocommit; default settings",
        })

    def execute(self, sql: str) -> list[Any]:
        self.cur.execute(sql)
        return self.cur.fetchall()

    def close(self) -> None:
        self.conn.close()


class PostgresEngine(Engine):
    name = "postgres"

    def __init__(self, url: str, psycopg_module: Any):
        self.conn = psycopg_module.connect(
            url, autocommit=True, prepare_threshold=None
        )
        self.cur = self.conn.cursor()
        self.cur.execute("SELECT version()")
        version = self.cur.fetchone()[0]
        super().__init__({
            "driver": f"psycopg {getattr(psycopg_module, '__version__', 'unknown')}",
            "url": redact_url(url),
            "server": version,
            "settings": (
                "autocommit=True, prepare_threshold=None (literal SQL per call, "
                "no automatic server-side prepare); psycopg3 extended query protocol"
            ),
        })

    def execute(self, sql: str) -> list[Any]:
        self.cur.execute(sql)
        if self.cur.description is None:
            return []
        return self.cur.fetchall()

    def close(self) -> None:
        try:
            self.conn.close()
        except Exception:
            pass


class AxionEngine(Engine):
    name = "axion"

    def __init__(self, client: Any, info: dict[str, Any], server: Any = None):
        self.client = client
        self.server = server
        super().__init__(info)

    def execute(self, sql: str) -> list[Any]:
        return self.client.query(sql).rows

    def close(self) -> None:
        try:
            self.client.close()
        finally:
            if self.server is not None:
                self.server.stop()


def _resolve_binary(binary: str) -> str | None:
    resolved = shutil.which(binary) if os.sep not in binary else binary
    if resolved and os.path.exists(resolved):
        return resolved
    return None


def open_engine(name: str, args: argparse.Namespace, workdir: str) -> Engine:
    if name == "sqlite":
        return SqliteEngine(workdir)

    if name == "turso":
        try:
            import turso as turso_module  # type: ignore
        except ImportError as exc:
            raise EngineUnavailable(f"pyturso module not installed ({exc})") from exc
        try:
            return TursoEngine(workdir, turso_module)
        except Exception as exc:
            raise EngineUnavailable(f"Turso unavailable: {type(exc).__name__}: {exc}") from exc

    if name == "duckdb":
        try:
            import duckdb as duckdb_module  # type: ignore
        except ImportError as exc:
            raise EngineUnavailable(f"duckdb module not installed ({exc})") from exc
        try:
            return DuckDbEngine(workdir, duckdb_module)
        except Exception as exc:
            raise EngineUnavailable(f"DuckDB unavailable: {type(exc).__name__}: {exc}") from exc

    if name == "postgres":
        url = args.postgres_url or os.environ.get("AXION_BENCH_POSTGRES_URL")
        if not url:
            raise EngineUnavailable(
                "no --postgres-url (or AXION_BENCH_POSTGRES_URL) supplied"
            )
        try:
            import psycopg  # type: ignore
        except ImportError as exc:
            raise EngineUnavailable(f"psycopg module not installed ({exc})") from exc
        try:
            return PostgresEngine(url, psycopg)
        except Exception as exc:
            raise EngineUnavailable(
                f"PostgreSQL connection failed: {type(exc).__name__}: {exc}"
            ) from exc

    if name == "axion":
        server = None
        client = None
        try:
            if args.axion_addr:
                host, port = parse_host_port(args.axion_addr)
                info = {
                    "mode": "external --axion-addr",
                    "addr": args.axion_addr,
                    "client": "stdlib PGWire v3 simple-query client",
                    "settings": "literal SQL per simple Query; server defaults",
                }
            else:
                resolved = _resolve_binary(args.axion_bin)
                if not resolved:
                    raise EngineUnavailable(
                        f"axion binary not found: {args.axion_bin!r}; "
                        "pass --axion-bin <path>, use --axion-addr, or omit axion from --engines"
                    )
                server = AxionServerProcess(resolved)
                host, port = server.start()
                info = {
                    "mode": "launched `axion serve` on ephemeral port with temp data dir",
                    "binary": resolved,
                    "client": "stdlib PGWire v3 simple-query client",
                    "settings": "literal SQL per simple Query; axion serve defaults",
                }
            client = connect_pg(
                host, port, "axion", "axion", args.axion_password, timeout=30.0
            )
            return AxionEngine(client, info, server)
        except EngineUnavailable:
            if client is not None:
                client.close()
            if server is not None:
                server.stop()
            raise
        except Exception as exc:
            if client is not None:
                try:
                    client.close()
                except Exception:
                    pass
            if server is not None:
                server.stop()
            raise EngineUnavailable(f"AxionDB unavailable: {type(exc).__name__}: {exc}") from exc

    raise EngineUnavailable(f"unknown engine: {name}")


# ---------------------------------------------------------------------------
# Timed execution and reporting
# ---------------------------------------------------------------------------


def _empty_verification(issue: str | None = None) -> dict[str, Any]:
    return {
        "ok": False,
        "timed_query_ops": 0,
        "timed_query_rows": 0,
        "final_state_checks": 0,
        "issues": [issue] if issue else [],
    }


def _build_result(
    engine_name: str,
    plan: WorkloadPlan,
    latencies_ms: list[float],
    total_ms: float,
    error: str | None,
    verification: dict[str, Any],
) -> dict[str, Any]:
    ops = len(latencies_ms)
    ops_per_sec = None
    if ops > 0 and total_ms > 0:
        ops_per_sec = round(ops / (total_ms / 1000.0), 2)
    if latencies_ms:
        ordered = sorted(latencies_ms)
        latency = {
            "p50": round(percentile_nearest_rank(ordered, 50), 6),
            "p95": round(percentile_nearest_rank(ordered, 95), 6),
            "p99": round(percentile_nearest_rank(ordered, 99), 6),
            "min": round(ordered[0], 6),
            "max": round(ordered[-1], 6),
        }
    else:
        latency = {
            "p50": None, "p95": None, "p99": None, "min": None, "max": None,
        }
    rows_per_sec = None
    if plan.rows_inserted > 0 and total_ms > 0:
        rows_per_sec = round(plan.rows_inserted / (total_ms / 1000.0), 2)
    return {
        "engine": engine_name,
        "workload": plan.name,
        "description": plan.description,
        "unit": plan.unit,
        "ops": ops,
        "expected_ops": len(plan.ops),
        "total_ms": round(total_ms, 4),
        "ops_per_sec": ops_per_sec,
        "rows_inserted": plan.rows_inserted,
        "rows_per_sec": rows_per_sec,
        "latency_ms": latency,
        "latency_percentile_method": "nearest-rank",
        "errors": 1 if error else 0,
        "error": error,
        "verification": verification,
    }


def run_workload(engine_name: str, engine: Engine, plan: WorkloadPlan) -> dict[str, Any]:
    latencies_ms: list[float] = []
    captured: list[tuple[int, list[Any]]] = []
    total_ms = 0.0
    error: str | None = None
    verification = _empty_verification()
    timed_start: float | None = None
    try:
        for stmt in plan.setup:
            engine.execute(stmt)
        for stmt in plan.preload:
            engine.execute(stmt)

        timed_start = time.perf_counter()
        for op_idx, op in enumerate(plan.ops):
            t0 = time.perf_counter()
            result: list[Any] = []
            for stmt in op.statements:
                result = engine.execute(stmt)
            t1 = time.perf_counter()
            latencies_ms.append((t1 - t0) * 1000.0)
            if op.expected_rows is not None:
                captured.append((op_idx, result))
        total_ms = (time.perf_counter() - timed_start) * 1000.0

        issues: list[str] = []
        query_ops = 0
        query_rows = 0
        for op_idx, actual in captured:
            op = plan.ops[op_idx]
            assert op.expected_rows is not None and op.row_kinds is not None
            ok, detail = compare_result_rows(actual, op.expected_rows, op.row_kinds)
            if not ok:
                if len(issues) < 10:
                    issues.append(f"timed op {op_idx}: {detail}")
            query_ops += 1
            query_rows += len(op.expected_rows)
        final_checks = 0
        for spec in plan.verifications:
            actual = engine.execute(spec.sql)
            ok, detail = compare_result_rows(actual, spec.expected_rows, spec.row_kinds)
            if not ok and len(issues) < 10:
                issues.append(f"{spec.label}: {detail}")
            final_checks += 1
        verification = {
            "ok": not issues,
            "timed_query_ops": query_ops,
            "timed_query_rows": query_rows,
            "final_state_checks": final_checks,
            "issues": issues,
        }
    except Exception as exc:
        error = f"{type(exc).__name__}: {exc}"
        if timed_start is not None:
            total_ms = (time.perf_counter() - timed_start) * 1000.0
        try:
            engine.execute("ROLLBACK")
        except Exception:
            pass
        verification = _empty_verification(error)
    finally:
        try:
            for stmt in plan.teardown:
                engine.execute(stmt)
        except Exception as cleanup_exc:
            if error is None:
                error = f"cleanup failed: {type(cleanup_exc).__name__}: {cleanup_exc}"
            if verification.get("ok"):
                verification["ok"] = False
                verification.setdefault("issues", []).append(error)
    return _build_result(engine_name, plan, latencies_ms, total_ms, error, verification)


def render_markdown(payload: dict[str, Any]) -> str:
    params = payload["parameters"]
    lines = [
        "# AxionDB Inspirations Relational SQL Benchmark",
        "",
        f"- Generated (UTC): {payload['generated_at_utc']}",
        f"- Parameters: `rows={params['rows']}`, `repeat={params['repeat']}`, "
        f"`seed={params['seed']}`, `batch_size={params['batch_size']}`",
        f"- Statement plan SHA-256 (deterministic): `{params['combined_statement_plan_sha256']}`",
        f"- Python: {payload['environment']['python']}; platform: "
        f"{payload['environment']['platform']}",
        "",
        "| Workload | Engine | Ops/s | Rows/s | p50 (ms) | p95 (ms) | p99 (ms) | Ops | Errors | Verify |",
        "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |",
    ]
    results = sorted(
        payload["results"],
        key=lambda r: (
            WORKLOAD_ORDER.get(r["workload"], 99),
            ENGINE_ORDER.get(r["engine"], 99),
        ),
    )
    for r in results:
        lat = r["latency_ms"]

        def fmt(value: Any, digits: int = 4) -> str:
            if value is None:
                return "—"
            return f"{value:,.{digits}f}"

        verify = "OK" if r["verification"].get("ok") else "FAIL"
        lines.append(
            f"| {r['workload']} | {r['engine']} | {fmt(r['ops_per_sec'], 2)} | "
            f"{fmt(r['rows_per_sec'], 2)} | {fmt(lat['p50'])} | "
            f"{fmt(lat['p95'])} | {fmt(lat['p99'])} | {r['ops']} | "
            f"{r['errors']} | {verify} |"
        )
    lines += [
        "",
        "## Workload Parameters",
        "",
        "| Workload | Ops | Description | Parameters |",
        "| --- | ---: | --- | --- |",
    ]
    for name in sorted(
        payload["workload_specs"], key=lambda n: WORKLOAD_ORDER.get(n, 99)
    ):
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
        description=(
            "Benchmark AxionDB PGWire relational SQL against PostgreSQL, SQLite, "
            "Turso, and DuckDB on identical deterministic SQL workloads."
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--rows", type=positive_int, default=1000,
                        help="dataset rows for preloaded workloads (default: 1000)")
    parser.add_argument("--repeat", type=positive_int, default=100,
                        help="timed operations per workload (default: 100)")
    parser.add_argument("--seed", type=int, default=42,
                        help="deterministic seed for data and operations (default: 42)")
    parser.add_argument("--batch-size", type=positive_int, default=100,
                        help="rows per bulk/transaction insert op (default: 100)")
    parser.add_argument("--engines", default=DEFAULT_ENGINES,
                        help=f"comma-separated engines to run (default: {DEFAULT_ENGINES})")
    parser.add_argument("--axion-bin", default="axion",
                        help="axion binary used to launch `axion serve` (default: axion on PATH)")
    parser.add_argument("--axion-addr", default=None,
                        help="use an already-running AxionDB PGWire server at host:port")
    parser.add_argument("--axion-password", default=None,
                        help="optional cleartext password for --axion-addr")
    parser.add_argument("--postgres-url", default=None,
                        help=(
                            "PostgreSQL URL/conninfo for psycopg "
                            "(or set AXION_BENCH_POSTGRES_URL; skipped if omitted)"
                        ))
    parser.add_argument("--json-out", default=None,
                        help="write machine-readable JSON results to this path")
    parser.add_argument("--markdown-out", default=None,
                        help="write markdown results table to this path")
    parser.add_argument("--self-check", action="store_true",
                        help="run deterministic-plan/verification helper checks and exit")
    return parser


def self_check() -> int:
    plans_a = build_plans(rows=37, repeat=11, seed=7, batch_size=10)
    plans_b = build_plans(rows=37, repeat=11, seed=7, batch_size=10)
    assert [p.statement_plan_sha256() for p in plans_a] == [
        p.statement_plan_sha256() for p in plans_b
    ], "workload plan must be deterministic"
    assert [p.name for p in plans_a] == list(WORKLOAD_ORDER), "workload order/names changed"
    by_name = {p.name: p for p in plans_a}
    assert len(by_name["bulk_insert"].ops) == 11
    assert by_name["bulk_insert"].rows_inserted == 110
    assert by_name["bulk_insert"].rows_per_op == 10
    assert len(by_name["individual_insert"].ops) == 11
    assert by_name["individual_insert"].rows_inserted == 11
    assert len(by_name["transaction_insert"].ops) == 11
    assert len(by_name["transaction_insert"].ops[0].statements) == 12  # BEGIN + 10 + COMMIT
    assert by_name["transaction_insert"].rows_inserted == 110
    assert len(by_name["point_select"].ops) == 11
    assert len(by_name["indexed_range"].ops) == 11
    assert len(by_name["aggregate_group_by"].ops) == 11
    assert len(by_name["count_star"].ops) == 11
    assert len(by_name["update_point"].ops) == 11
    assert len(by_name["delete_insert"].ops) == 11
    assert len(by_name["delete_insert"].ops[0].statements) == 2
    assert len(by_name["join_lookup"].ops) == 11
    assert by_name["mixed_read_write"].params["writes"] == 5
    assert by_name["mixed_read_write"].params["reads"] == 6
    assert by_name["join_lookup"].params["parents"] == 9
    assert by_name["join_lookup"].params["children"] == 37
    # Verification helpers normalize SQLite/PG/Axion text/numeric differences.
    assert compare_result_rows(
        [["1", "2", "3", "a"]], [(1, 2, 3, "a")], ITEM_KINDS
    )[0]
    assert not compare_result_rows(
        [["1", "2", "9", "a"]], [(1, 2, 3, "a")], ITEM_KINDS
    )[0]
    assert compare_result_rows(
        [(0, 1, 5, Decimal("2.5"))], [(0, 1, 5, 2.5)], AGG_KINDS
    )[0]
    assert compare_result_rows(
        [(0, 1, 5, 2.5000001)], [(0, 1, 5, 2.5)], AGG_KINDS
    )[0]
    assert not compare_result_rows(
        [(0, 1, 5, 2.6)], [(0, 1, 5, 2.5)], AGG_KINDS
    )[0]
    assert percentile_nearest_rank([1.0, 2.0, 3.0, 4.0], 50) == 2.0
    assert percentile_nearest_rank([1.0, 2.0, 3.0, 4.0], 95) == 4.0
    print("self-check: OK")
    return 0


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.self_check:
        return self_check()

    requested = [name.strip() for name in args.engines.split(",") if name.strip()]
    unknown = [name for name in requested if name not in ENGINE_ORDER]
    if unknown:
        print(f"error: unknown engine(s): {', '.join(unknown)}", file=sys.stderr)
        return 2
    if not requested:
        print("error: no engines selected", file=sys.stderr)
        return 2
    # Preserve canonical order regardless of CLI order, remove duplicates.
    requested = [name for name in ENGINE_ORDER if name in requested]

    plans = build_plans(args.rows, args.repeat, args.seed, args.batch_size)
    combined_sha = hashlib.sha256(
        "".join(p.statement_plan_sha256() for p in plans).encode()
    ).hexdigest()

    results: list[dict[str, Any]] = []
    skipped: dict[str, str] = {}
    engine_infos: dict[str, dict[str, Any]] = {}

    for engine_name in requested:
        with tempfile.TemporaryDirectory(
            prefix=f"axion-bench-insp-{engine_name}-"
        ) as workdir:
            try:
                engine = open_engine(engine_name, args, workdir)
            except EngineUnavailable as exc:
                skipped[engine_name] = str(exc)
                print(f"[skip] {engine_name}: {exc}")
                continue
            try:
                engine_infos[engine_name] = engine.info
                for plan in plans:
                    result = run_workload(engine_name, engine, plan)
                    results.append(result)
                    ok = result["verification"].get("ok") and result["errors"] == 0
                    status = "OK" if ok else "FAIL"
                    ops_s = (
                        f"{result['ops_per_sec']:,.2f}"
                        if result["ops_per_sec"] is not None else "—"
                    )
                    p50 = result["latency_ms"]["p50"]
                    print(
                        f"{engine_name:8} {plan.name:20} {ops_s:>14} ops/s "
                        f"p50={p50 if p50 is not None else '—'} ms "
                        f"errors={result['errors']} verify={status}"
                    )
                    if not ok:
                        detail = result.get("error") or "; ".join(
                            result["verification"].get("issues", [])
                        )
                        print(f"  detail: {detail}", file=sys.stderr)
            finally:
                engine.close()

    workload_specs = {
        plan.name: {
            "ops": len(plan.ops),
            "description": plan.description,
            "unit": plan.unit,
            "rows_per_op": plan.rows_per_op,
            "rows_inserted": plan.rows_inserted,
            "params": plan.params,
            "statement_plan_sha256": plan.statement_plan_sha256(),
        }
        for plan in plans
    }
    payload: dict[str, Any] = {
        "generated_at_utc": _dt.datetime.now(_dt.timezone.utc).isoformat(),
        "parameters": {
            "rows": args.rows,
            "repeat": args.repeat,
            "seed": args.seed,
            "batch_size": args.batch_size,
            "combined_statement_plan_sha256": combined_sha,
        },
        "environment": {
            "python": sys.version.split()[0],
            "platform": platform.platform(),
            "sqlite_version": sqlite3.sqlite_version,
            "engines": engine_infos,
        },
        "workload_specs": workload_specs,
        "results": results,
        "skipped": skipped,
        "verification_summary": {
            "all_ok": all(
                r["verification"].get("ok") and r["errors"] == 0 for r in results
            ) if results else False,
            "results": len(results),
            "verified": sum(
                1 for r in results
                if r["verification"].get("ok") and r["errors"] == 0
            ),
        },
        "notes": [
            "Wall-clock client-observed latencies include driver, IPC, and result serialization overhead; AxionDB and PostgreSQL are reached over loopback TCP PGWire, while SQLite/Turso/DuckDB are embedded in the Python process.",
            "All engines execute literal SQL per call in autocommit except transaction_insert (one explicit BEGIN/COMMIT per op); psycopg3 automatic prepare is disabled (prepare_threshold=None).",
            "Schema setup/preload, teardown, and verification are untimed; every timed SELECT result and each workload's final table aggregate are verified against independent expected values.",
            "Temporary databases for embedded engines and AxionDB live under the system temp directory; on the benchmark host /tmp is tmpfs, so fsync/durability timings do not represent physical disk.",
            "PostgreSQL uses server defaults with no engine tuning; the local Docker Postgres data directory may itself be backed by tmpfs while retaining default durability settings.",
            "p50/p95/p99 are nearest-rank percentiles of per-operation client latencies; delete_insert and transaction_insert execute multiple SQL statements per timed operation.",
            "Single-threaded single-connection measurements on a shared host; rerun on pinned hardware/builds before treating results as production baselines.",
        ],
    }

    if args.json_out:
        out_path = Path(args.json_out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(payload, indent=2) + "\n")
        print(f"wrote JSON: {out_path}")
    if args.markdown_out:
        out_path = Path(args.markdown_out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(render_markdown(payload))
        print(f"wrote Markdown: {out_path}")

    if not results:
        print("error: all requested engines were skipped; nothing benchmarked", file=sys.stderr)
        return 2
    summary = payload["verification_summary"]
    print(
        f"verification: {summary['verified']}/{summary['results']} results OK; "
        f"skipped={list(skipped)}"
    )
    return 0 if summary["all_ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
