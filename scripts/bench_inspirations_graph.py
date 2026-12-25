#!/usr/bin/env python3
"""Benchmark AxionDB SQL parent/child joins against Kuzu property-graph traversal.

Dataset and query parameters mirror `crates/axion-sql-bench`'s `join_lookup`:
  parents  = max(1, rows // 4)  rows: (id PK, grp, name)
  children = rows              rows: (id PK, parent_id, val, tag)
  child.parent_id = ((child_id - 1) % parents) + 1
Values use the same splitmix64 formulas as axion-sql-bench (`parent_row`,
`child_row`); deterministic parent-id queries use the same splitmix64 sequence
seeded from `join_lookup`. Results are verified against independently computed
expected rows (full ordered rows, checksum, and final child/parent counts).

Kuzu (`import kuzu`, embedded in-process Python): creates Parent/Child node
tables plus a HAS_PARENT relationship from Child to Parent. Timed queries run
`MATCH (p:Parent {id: <pid>})<-[:HAS_PARENT]-(c:Child) ... ORDER BY c.id` and a
filtered variant `WHERE c.val >= threshold`.

AxionDB: launches `axion serve` (temp data dir, ephemeral PGWire port) via
scripts/bench_compare.py's stdlib PGWire v3 client and runs equivalent SQL:
  SELECT p.id, p.grp, p.name, c.id, c.val, c.tag
  FROM bench_parents p INNER JOIN bench_children c ON c.parent_id = p.id
  WHERE p.id = <pid> [AND c.val >= threshold] ORDER BY c.id
with `bench_children(parent_id)` indexed.

Schema creation and preload are untimed. Timed latency is client-observed query
round-trip (including row fetch) in ms; percentiles are nearest-rank. Kuzu is
in-process embedded Python while AxionDB is reached over TCP PGWire with a
stdlib Python client, so client/IPC overhead is included for AxionDB.

Usage:
  python3 scripts/bench_inspirations_graph.py --self-check
  python3 scripts/bench_inspirations_graph.py \
      --axion-bin target/release/axion \
      --rows-list 1000,10000 --repeat 100 --seed 42 \
      --json-out graph.json --markdown-out graph.md
"""

from __future__ import annotations

import argparse
import datetime as _dt
import gc
import hashlib
import json
import os
import shutil
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from bench_compare import (  # noqa: E402
    AxionServerProcess,
    connect_pg,
    percentile_nearest_rank,
)

MASK64 = (1 << 64) - 1
GROUP_CARDINALITY = 64
FILTER_THRESHOLD = 500_000
JOIN_WORKLOAD_LEN = len("join_lookup")
PRELOAD_BATCH = 200
KINDS = ["int", "int", "text", "int", "int", "text"]


def splitmix64(z: int) -> int:
    z = (z + 0x9E3779B97F4A7C15) & MASK64
    z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) & MASK64
    z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & MASK64
    return (z ^ (z >> 31)) & MASK64


def join_parent_count(rows: int) -> int:
    return max(1, rows // 4)


def parent_row(seed: int, parent_id: int) -> tuple[int, int, str]:
    h1 = splitmix64(seed ^ ((parent_id * 0x9E3779B97F4A7C15) & MASK64))
    h = splitmix64(seed ^ ((parent_id * 0x94D049BB133111EB) & MASK64))
    return (parent_id, h1 % GROUP_CARDINALITY, f"parent-{parent_id}-{h % 10_000:04d}")


def child_row(seed: int, child_id: int, parent_count: int) -> tuple[int, int, int, str]:
    h = splitmix64(
        seed
        ^ ((child_id * 0xD1B54A32D192ED03) & MASK64)
        ^ 0x5A5A
    )
    parent_id = ((child_id - 1) % max(1, parent_count)) + 1
    return (child_id, parent_id, h % 1_000_000, f"tag-{child_id}-{((h >> 17) % 10_000):04d}")


def build_dataset(rows: int, seed: int) -> dict[str, Any]:
    parent_count = join_parent_count(rows)
    parents = [parent_row(seed, i) for i in range(1, parent_count + 1)]
    children = [child_row(seed, i, parent_count) for i in range(1, rows + 1)]
    by_parent: dict[int, list[tuple[int, int, int, str]]] = {}
    for child in children:
        by_parent.setdefault(child[1], []).append(child)
    return {
        "parents": parents,
        "children": children,
        "by_parent": by_parent,
    }


def query_parent_ids(rows: int, repeat: int, seed: int) -> list[int]:
    parent_count = join_parent_count(rows)
    rng = seed ^ ((JOIN_WORKLOAD_LEN * 0xD1B54A32D192ED03) & MASK64)
    ids: list[int] = []
    for _ in range(repeat):
        rng = splitmix64(rng)
        ids.append((rng % parent_count) + 1)
    return ids


def expected_rows(
    dataset: dict[str, Any],
    parent_ids: list[int],
    filtered: bool,
) -> list[list[tuple[Any, ...]]]:
    parents = {row[0]: row for row in dataset["parents"]}
    out: list[list[tuple[Any, ...]]] = []
    for pid in parent_ids:
        parent = parents[pid]
        rows = []
        for child in dataset["by_parent"].get(pid, []):
            if filtered and child[2] < FILTER_THRESHOLD:
                continue
            rows.append((
                parent[0], parent[1], parent[2],
                child[0], child[2], child[3],
            ))
        out.append(rows)
    return out


def _to_int(value: Any) -> int:
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if not value.is_integer():
            raise ValueError(f"non-integral float in int column: {value!r}")
        return int(value)
    if isinstance(value, (bytes, bytearray)):
        value = bytes(value).decode("utf-8")
    if isinstance(value, str):
        return int(value.strip())
    return int(value)


def _to_text(value: Any) -> str:
    if isinstance(value, (bytes, bytearray)):
        return bytes(value).decode("utf-8")
    return str(value)


def normalize_rows(rows: list[Any]) -> list[tuple[Any, ...]]:
    normalized = []
    for row in rows:
        if len(row) != len(KINDS):
            raise ValueError(f"expected {len(KINDS)} columns, got {len(row)}: {row!r}")
        cells = []
        for cell, kind in zip(row, KINDS):
            cells.append(_to_int(cell) if kind == "int" else _to_text(cell))
        normalized.append(tuple(cells))
    return normalized


def rows_checksum(rows_per_op: list[list[tuple[Any, ...]]]) -> str:
    h = hashlib.sha256()
    for rows in rows_per_op:
        for row in rows:
            h.update(json.dumps(row, separators=(",", ":")).encode("utf-8") + b"\n")
        h.update(b"\x00")
    return h.hexdigest()


def summarize_latencies(latencies_ms: list[float]) -> dict[str, Any]:
    ordered = sorted(latencies_ms)
    total_ms = sum(ordered)
    return {
        "queries": len(ordered),
        "total_ms": round(total_ms, 4),
        "ops_per_sec": round(len(ordered) / (total_ms / 1000.0), 2) if total_ms > 0 else None,
        "latency_ms": {
            "p50": round(percentile_nearest_rank(ordered, 50), 6),
            "p95": round(percentile_nearest_rank(ordered, 95), 6),
            "p99": round(percentile_nearest_rank(ordered, 99), 6),
            "min": round(ordered[0], 6),
            "max": round(ordered[-1], 6),
        },
        "percentile_method": "nearest-rank",
    }


def verify_results(
    engine: str,
    rows: int,
    workload: str,
    actual_per_op: list[list[tuple[Any, ...]]],
    expected_per_op: list[list[tuple[Any, ...]]],
) -> dict[str, Any]:
    if len(actual_per_op) != len(expected_per_op):
        raise RuntimeError(
            f"{engine} rows={rows} {workload}: op count mismatch "
            f"actual={len(actual_per_op)} expected={len(expected_per_op)}"
        )
    total_rows = 0
    for op_idx, (actual, expected) in enumerate(zip(actual_per_op, expected_per_op)):
        if actual != expected:
            raise RuntimeError(
                f"{engine} rows={rows} {workload} op {op_idx} mismatch: "
                f"actual_len={len(actual)} expected_len={len(expected)} "
                f"actual_head={actual[:2]!r} expected_head={expected[:2]!r}"
            )
        total_rows += len(actual)
    actual_checksum = rows_checksum(actual_per_op)
    expected_checksum = rows_checksum(expected_per_op)
    if actual_checksum != expected_checksum:
        raise RuntimeError(f"{engine} rows={rows} {workload} checksum mismatch")
    return {
        "ok": True,
        "query_rows_total": total_rows,
        "rows_per_query_avg": round(total_rows / len(actual_per_op), 3),
        "result_checksum_sha256": actual_checksum,
    }


def run_kuzu(
    rows: int,
    repeat: int,
    seed: int,
    dataset: dict[str, Any],
    parent_ids: list[int],
    expected: dict[str, list[list[tuple[Any, ...]]]],
) -> list[dict[str, Any]]:
    try:
        import kuzu  # type: ignore
    except ImportError as exc:
        raise RuntimeError(f"kuzu module not installed: {exc}") from exc

    tmpdir = tempfile.mkdtemp(prefix="axion-bench-kuzu-")
    db_path = os.path.join(tmpdir, "graph.kuzu")
    db = None
    conn = None
    try:
        db = kuzu.Database(db_path)
        conn = kuzu.Connection(db)
        conn.execute(
            "CREATE NODE TABLE Parent(id INT64, grp INT64, name STRING, PRIMARY KEY(id))"
        )
        conn.execute(
            "CREATE NODE TABLE Child(id INT64, val INT64, tag STRING, PRIMARY KEY(id))"
        )
        conn.execute("CREATE REL TABLE HAS_PARENT(FROM Child TO Parent)")

        preload_start = time.perf_counter()
        for start in range(0, len(dataset["parents"]), PRELOAD_BATCH):
            chunk = dataset["parents"][start:start + PRELOAD_BATCH]
            conn.execute(
                "UNWIND $rows AS row CREATE (:Parent {id: row.id, grp: row.grp, name: row.name})",
                {"rows": [
                    {"id": p[0], "grp": p[1], "name": p[2]} for p in chunk
                ]},
            )
        for start in range(0, len(dataset["children"]), PRELOAD_BATCH):
            chunk = dataset["children"][start:start + PRELOAD_BATCH]
            conn.execute(
                "UNWIND $rows AS row CREATE (:Child {id: row.id, val: row.val, tag: row.tag})",
                {"rows": [
                    {"id": c[0], "val": c[2], "tag": c[3]} for c in chunk
                ]},
            )
        child_parent_rows = [
            {"cid": child[0], "pid": child[1]} for child in dataset["children"]
        ]
        for start in range(0, len(child_parent_rows), PRELOAD_BATCH):
            chunk = child_parent_rows[start:start + PRELOAD_BATCH]
            conn.execute(
                "UNWIND $rows AS row MATCH (c:Child {id: row.cid}), "
                "(p:Parent {id: row.pid}) CREATE (c)-[:HAS_PARENT]->(p)",
                {"rows": chunk},
            )
        preload_ms = (time.perf_counter() - preload_start) * 1000.0

        count_rows = list(
            conn.execute("MATCH (c:Child) RETURN COUNT(*)")
        )
        count_rels = list(
            conn.execute("MATCH (c:Child)-[:HAS_PARENT]->(p:Parent) RETURN COUNT(*)")
        )
        if int(count_rows[0][0]) != len(dataset["children"]) or int(
            count_rels[0][0]
        ) != len(dataset["children"]):
            raise RuntimeError(
                f"Kuzu preload count mismatch: children={count_rows} rels={count_rels}"
            )

        results = []
        for workload, filtered in (("join_lookup", False), ("filtered_join", True)):
            where = f"WHERE c.val >= {FILTER_THRESHOLD} " if filtered else ""
            actual_per_op: list[list[tuple[Any, ...]]] = []
            latencies: list[float] = []
            for pid in parent_ids:
                sql = (
                    f"MATCH (p:Parent {{id: {pid}}})<-[:HAS_PARENT]-(c:Child) "
                    f"{where}"
                    "RETURN p.id, p.grp, p.name, c.id, c.val, c.tag ORDER BY c.id"
                )
                t0 = time.perf_counter()
                raw_rows = [list(row) for row in conn.execute(sql)]
                latencies.append((time.perf_counter() - t0) * 1000.0)
                actual_per_op.append(normalize_rows(raw_rows))
            verification = verify_results(
                "kuzu", rows, workload, actual_per_op, expected[workload]
            )
            summary = summarize_latencies(latencies)
            results.append({
                "rows": rows,
                "engine": "kuzu",
                "workload": workload,
                "description": (
                    "1-hop Parent<-HAS_PARENT-Child traversal"
                    + (f" filtered by child.val >= {FILTER_THRESHOLD}" if filtered else "")
                ),
                "latency": summary,
                "preload_ms": round(preload_ms, 3),
                "verification": verification,
            })
        return results
    finally:
        try:
            if conn is not None and hasattr(conn, "close"):
                conn.close()
        except Exception:
            pass
        try:
            if db is not None and hasattr(db, "close"):
                db.close()
        except Exception:
            pass
        del conn, db
        gc.collect()
        shutil.rmtree(tmpdir, ignore_errors=True)


def sql_literal(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


def insert_batches(
    table: str,
    columns: list[str],
    rows: list[tuple[Any, ...]],
    chunk_size: int,
) -> list[str]:
    col_list = ", ".join(columns)
    statements = []
    for start in range(0, len(rows), chunk_size):
        values = []
        for row in rows[start:start + chunk_size]:
            cells = []
            for cell in row:
                if isinstance(cell, str):
                    cells.append(sql_literal(cell))
                else:
                    cells.append(str(cell))
            values.append("(" + ", ".join(cells) + ")")
        statements.append(
            f"INSERT INTO {table} ({col_list}) VALUES " + ", ".join(values)
        )
    return statements


def run_axion(
    axion_bin: str,
    rows: int,
    seed: int,
    dataset: dict[str, Any],
    parent_ids: list[int],
    expected: dict[str, list[list[tuple[Any, ...]]]],
) -> list[dict[str, Any]]:
    server = AxionServerProcess(axion_bin)
    client = None
    try:
        host, port = server.start()
        client = connect_pg(host, port, "axion", "axion", None, timeout=30.0)
        for stmt in [
            "DROP INDEX IF EXISTS idx_bench_children_parent",
            "DROP TABLE IF EXISTS bench_children",
            "DROP TABLE IF EXISTS bench_parents",
            (
                "CREATE TABLE bench_parents ("
                "id INT PRIMARY KEY, grp INT NOT NULL, name TEXT NOT NULL)"
            ),
            (
                "CREATE TABLE bench_children ("
                "id INT PRIMARY KEY, parent_id INT NOT NULL, "
                "val INT NOT NULL, tag TEXT NOT NULL)"
            ),
            "CREATE INDEX idx_bench_children_parent ON bench_children (parent_id)",
        ]:
            client.query(stmt)
        preload_start = time.perf_counter()
        for stmt in insert_batches(
            "bench_parents",
            ["id", "grp", "name"],
            dataset["parents"],
            PRELOAD_BATCH,
        ):
            client.query(stmt)
        for stmt in insert_batches(
            "bench_children",
            ["id", "parent_id", "val", "tag"],
            dataset["children"],
            PRELOAD_BATCH,
        ):
            client.query(stmt)
        preload_ms = (time.perf_counter() - preload_start) * 1000.0

        count_children = int(client.query("SELECT COUNT(*) FROM bench_children").rows[0][0])
        count_parents = int(client.query("SELECT COUNT(*) FROM bench_parents").rows[0][0])
        if count_children != len(dataset["children"]) or count_parents != len(dataset["parents"]):
            raise RuntimeError(
                f"Axion preload count mismatch: parents={count_parents} children={count_children}"
            )

        results = []
        for workload, filtered in (("join_lookup", False), ("filtered_join", True)):
            extra = f" AND c.val >= {FILTER_THRESHOLD}" if filtered else ""
            actual_per_op: list[list[tuple[Any, ...]]] = []
            latencies: list[float] = []
            for pid in parent_ids:
                sql = (
                    "SELECT p.id, p.grp, p.name, c.id, c.val, c.tag "
                    "FROM bench_parents p INNER JOIN bench_children c "
                    "ON c.parent_id = p.id "
                    f"WHERE p.id = {pid}{extra} ORDER BY c.id"
                )
                t0 = time.perf_counter()
                raw_rows = client.query(sql).rows
                latencies.append((time.perf_counter() - t0) * 1000.0)
                actual_per_op.append(normalize_rows(raw_rows))
            verification = verify_results(
                "axion", rows, workload, actual_per_op, expected[workload]
            )
            summary = summarize_latencies(latencies)
            results.append({
                "rows": rows,
                "engine": "axion",
                "workload": workload,
                "description": (
                    "SQL parent/child inner equi-join on indexed children(parent_id)"
                    + (f" filtered by c.val >= {FILTER_THRESHOLD}" if filtered else "")
                ),
                "latency": summary,
                "preload_ms": round(preload_ms, 3),
                "verification": verification,
            })
        return results
    finally:
        if client is not None:
            try:
                client.close()
            except Exception:
                pass
        server.stop()


def render_markdown(payload: dict[str, Any]) -> str:
    params = payload["parameters"]
    lines = [
        "# AxionDB SQL Joins vs Kuzu Graph Traversal",
        "",
        f"- Generated (UTC): {payload['generated_at_utc']}",
        f"- Parameters: `rows_list={params['rows_list']}`, `repeat={params['repeat']}`, "
        f"`seed={params['seed']}`, `filter_threshold={params['filter_threshold']}`",
        f"- Python: {payload['environment']['python']}; platform: "
        f"{payload['environment']['platform']}",
        "",
        "| Rows | Workload | Engine | Ops/s | p50 (ms) | p95 (ms) | p99 (ms) | Avg rows | Verify |",
        "| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |",
    ]
    order = {"join_lookup": 0, "filtered_join": 1}
    for r in sorted(
        payload["results"],
        key=lambda r: (r["rows"], order.get(r["workload"], 9), r["engine"] == "kuzu"),
    ):
        latency = r["latency"]["latency_ms"]
        lines.append(
            f"| {r['rows']:,} | {r['workload']} | {r['engine']} | "
            f"{r['latency']['ops_per_sec']:,.2f} | {latency['p50']:.4f} | "
            f"{latency['p95']:.4f} | {latency['p99']:.4f} | "
            f"{r['verification']['rows_per_query_avg']:.2f} | "
            f"{'OK' if r['verification']['ok'] else 'FAIL'} |"
        )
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


def parse_rows_list(text: str) -> list[int]:
    values = [int(part.strip()) for part in text.split(",") if part.strip()]
    if not values or any(v < 1 for v in values):
        raise argparse.ArgumentTypeError("rows-list must be positive comma-separated ints")
    return values


def self_check() -> int:
    assert splitmix64(0) == 0xE220A8397B1DCDAF
    assert join_parent_count(1000) == 250
    dataset = build_dataset(37, 42)
    assert len(dataset["parents"]) == 9
    assert len(dataset["children"]) == 37
    assert all(child[1] == ((child[0] - 1) % 9) + 1 for child in dataset["children"])
    parents = {p[0]: p for p in dataset["parents"]}
    assert parents[1] == parent_row(42, 1)
    ids = query_parent_ids(37, 11, 42)
    assert ids == query_parent_ids(37, 11, 42)
    assert all(1 <= pid <= 9 for pid in ids)
    expected = expected_rows(dataset, ids, False)
    assert sum(len(rows) for rows in expected) > 0
    all_expected = expected_rows(dataset, list(range(1, 10)), False)
    assert sum(len(rows) for rows in all_expected) == 37
    checksum = rows_checksum([[tuple(all_expected[0][0])]])
    assert len(checksum) == 64
    # Normalization accepts Axion text cells and Kuzu typed cells.
    assert normalize_rows([["1", "2", "p", "3", "4", "t"]]) == [(1, 2, "p", 3, 4, "t")]
    assert normalize_rows([[1, 2, "p", 3, 4, "t"]]) == [(1, 2, "p", 3, 4, "t")]
    assert percentile_nearest_rank([1.0, 2.0, 3.0, 4.0], 50) == 2.0
    print("self-check: OK")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Benchmark AxionDB SQL parent/child joins against Kuzu graph traversal."
    )
    parser.add_argument("--rows-list", type=parse_rows_list, default=parse_rows_list("1000,10000"))
    parser.add_argument("--repeat", type=positive_int, default=100)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--axion-bin", default="axion")
    parser.add_argument("--skip-axion", action="store_true")
    parser.add_argument("--skip-kuzu", action="store_true")
    parser.add_argument("--json-out", default=None)
    parser.add_argument("--markdown-out", default=None)
    parser.add_argument("--self-check", action="store_true")
    args = parser.parse_args(argv)
    if args.self_check:
        return self_check()

    skipped: dict[str, str] = {}
    axion_bin = None
    if not args.skip_axion:
        resolved = shutil.which(args.axion_bin) if os.sep not in args.axion_bin else args.axion_bin
        if resolved and os.path.exists(resolved):
            axion_bin = resolved
        else:
            skipped["axion"] = f"axion binary not found: {args.axion_bin}"
    if not args.skip_kuzu:
        try:
            __import__("kuzu")
        except ImportError as exc:
            skipped["kuzu"] = f"kuzu module not installed: {exc}"
    if args.skip_kuzu:
        skipped["kuzu"] = "requested via --skip-kuzu"
    if args.skip_axion and "axion" not in skipped:
        skipped["axion"] = "requested via --skip-axion"

    results: list[dict[str, Any]] = []
    for rows in args.rows_list:
        dataset = build_dataset(rows, args.seed)
        parent_ids = query_parent_ids(rows, args.repeat, args.seed)
        expected = {
            "join_lookup": expected_rows(dataset, parent_ids, False),
            "filtered_join": expected_rows(dataset, parent_ids, True),
        }
        if "kuzu" not in skipped:
            print(f"[graph] Kuzu rows={rows} ...", file=sys.stderr, flush=True)
            try:
                results.extend(
                    run_kuzu(rows, args.repeat, args.seed, dataset, parent_ids, expected)
                )
            except Exception as exc:
                raise RuntimeError(f"Kuzu rows={rows} failed: {type(exc).__name__}: {exc}") from exc
        if axion_bin is not None:
            print(f"[graph] AxionDB rows={rows} ...", file=sys.stderr, flush=True)
            results.extend(
                run_axion(axion_bin, rows, args.seed, dataset, parent_ids, expected)
            )

    payload: dict[str, Any] = {
        "schema_version": 1,
        "generated_at_utc": _dt.datetime.now(_dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "environment": {
            "python": sys.version.split()[0],
            "platform": __import__("platform").platform(),
            "engines": {
                "kuzu": {
                    "mode": "embedded in-process Python (import kuzu)",
                    "schema": "Parent/Child node tables + HAS_PARENT rel table",
                    "module": getattr(__import__("kuzu") if "kuzu" not in skipped else object(), "__version__", "unknown") if "kuzu" not in skipped else "skipped",
                },
                "axion": {
                    "mode": "fresh `axion serve` process per size; temp data dir; TCP PGWire",
                    "client": "scripts/bench_compare.py PgWireClient simple Query",
                    "schema": "bench_parents / bench_children SQL tables + parent_id index",
                },
            },
        },
        "parameters": {
            "rows_list": args.rows_list,
            "repeat": args.repeat,
            "seed": args.seed,
            "filter_threshold": FILTER_THRESHOLD,
            "parents": "max(1, rows // 4)",
            "children": "rows, parent_id = ((child_id - 1) % parents) + 1",
            "parent_id_query_selection": "axion-sql-bench join_lookup splitmix64 sequence",
            "latency_percentile_method": "nearest-rank",
        },
        "results": results,
        "skipped": skipped,
        "notes": [
            "Kuzu runs embedded in-process Python over a temporary database directory; AxionDB runs as a separate `axion serve` process reached over loopback TCP PGWire with a stdlib Python client, so client/IPC overhead is included only for AxionDB.",
            "Kuzu adjacency traversal over a HAS_PARENT relationship and AxionDB SQL INNER JOIN on an indexed children(parent_id) column are structurally comparable 1-hop lookups but use different engines/query planners and storage.",
            "Schema creation and preload are untimed; preload_ms is recorded for context only and is not a comparable ingest benchmark (Kuzu builds relationship lists during UNWIND CREATE; AxionDB issues batched SQL INSERTs).",
            "Every timed query result is fully compared against independently computed expected ordered rows; counts, per-result checksum, and final child/parent counts are verified. Any mismatch exits non-zero.",
            "Local wall-clock numbers on a shared host are non-authoritative and include Python/Kuzu binding overhead or PGWire round-trip overhead as applicable.",
        ],
    }
    markdown = render_markdown(payload)
    if args.json_out:
        path = Path(args.json_out)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    if args.markdown_out:
        path = Path(args.markdown_out)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(markdown, encoding="utf-8")
    sys.stdout.write(markdown)
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (RuntimeError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        raise SystemExit(1)
