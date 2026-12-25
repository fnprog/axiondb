#!/usr/bin/env python3
"""Benchmark Axion columnar/analytical/Parquet features against DuckDB (and PyArrow).

Both sides use the same deterministic dataset formula (no RNG state):
  id BIGINT (0..N-1), grp BIGINT (id % 64), val DOUBLE (((id*37)%1000 - 500)/8),
  qty BIGINT ((id*17)%29 - 14), category VARCHAR ("Cat-00".."Cat-15"),
  payload VARCHAR ("payload-%08d-%04x", id, (id*2654435761)&0xffff)

Axion side:
  - `columnar_bench` (std-only release bin in axion-columnar): .axcol segment
    write/read/projected read, vectorized filter, grouped aggregate, full
    sort/top-K, hash join, expression projection on an in-memory ColumnBatch.
  - `parquet_bench` (release bin in axion-arrow, built with `--features parquet`):
    Parquet export (memory and memory+file write) and import with SNAPPY,
    65,536-row row groups, statistics; same dataset CRC32.

DuckDB side (in-process Python DBAPI, default `SET threads=1`):
  filter, group-by aggregate, full sort/top-K, hash join, expression projection,
  Parquet COPY write/read (SNAPPY, ROW_GROUP_SIZE 65536). PyArrow optionally
  writes/reads the same Arrow table as another Parquet baseline.

All dataset/result checksums are computed in Python from the deterministic
formula and compared against both engines. Timing is sequential wall clock per
operation, nearest-rank p50/p95/p99. Reports stay outside the repository.

Usage:
  python3 scripts/bench_inspirations_columnar.py --self-check
  /tmp/opencode/insp-venv/bin/python scripts/bench_inspirations_columnar.py \
      --columnar-bench-bin target/release/columnar_bench \
      --parquet-bench-bin target/release/parquet_bench \
      --rows-list 100000,1000000 --repeat 10 --k 100 \
      --json-out /tmp/opencode/insp-columnar.json \
      --markdown-out /tmp/opencode/insp-columnar.md
"""

from __future__ import annotations

import argparse
import datetime as _dt
import json
import math
import os
import platform
import shutil
import struct
import subprocess
import sys
import tempfile
import time
import zlib
from pathlib import Path
from typing import Any

FNV_OFFSET = 0xCBF29CE484222325
FNV_PRIME = 0x00000100000001B3
MASK64 = (1 << 64) - 1
DATASET_VERSION = "columnar-v1"
DEFAULT_ROWS = "100000,1000000"
DEFAULT_REPEAT = 10
DEFAULT_K = 100
PARQUET_ROW_GROUP_SIZE = 65536
AXION_PARQUET_OPTIONS = {
    "compression": "snappy",
    "row_group_rows": PARQUET_ROW_GROUP_SIZE,
    "statistics": True,
}
CORE_OPERATIONS = [
    "filter",
    "group_by",
    "sort_full",
    "top_k",
    "hash_join",
    "projection",
]
AXION_STORAGE_OPERATIONS = ["axcol_write", "axcol_read", "axcol_read_projected"]


def percentile_nearest_rank(sorted_values: list[float], pct: float) -> float:
    if not sorted_values:
        raise ValueError("no latency samples")
    rank = max(1, math.ceil((pct / 100.0) * len(sorted_values)))
    return sorted_values[min(rank, len(sorted_values)) - 1]


def summarize_latencies(latencies_ms: list[float]) -> dict[str, Any]:
    ordered = sorted(latencies_ms)
    total_ms = sum(ordered)
    return {
        "ops": len(ordered),
        "total_ms": round(total_ms, 6),
        "ops_per_sec": round(len(ordered) / (total_ms / 1000.0), 2) if total_ms > 0 else None,
        "p50_ms": round(percentile_nearest_rank(ordered, 50), 6),
        "p95_ms": round(percentile_nearest_rank(ordered, 95), 6),
        "p99_ms": round(percentile_nearest_rank(ordered, 99), 6),
        "min_ms": round(ordered[0], 6),
        "max_ms": round(ordered[-1], 6),
        "percentile_method": "nearest-rank",
    }


def summarize_native(summary: dict[str, Any]) -> dict[str, Any]:
    return {
        "ops": int(summary["ops"]),
        "total_ms": round(float(summary["total_ms"]), 6),
        "ops_per_sec": round(float(summary["ops_per_sec"]), 2),
        "p50_ms": round(float(summary["p50_ms"]), 6),
        "p95_ms": round(float(summary["p95_ms"]), 6),
        "p99_ms": round(float(summary["p99_ms"]), 6),
        "min_ms": round(float(summary["min_ms"]), 6),
        "max_ms": round(float(summary["max_ms"]), 6),
        "percentile_method": "nearest-rank",
    }


def fnv_bytes(h: int, data: bytes) -> int:
    for byte in data:
        h = ((h ^ byte) * FNV_PRIME) & MASK64
    return h


def fnv_i64(h: int, value: int) -> int:
    return fnv_bytes(h, struct.pack("<q", int(value)))


def fnv_f64(h: int, value: float) -> int:
    return fnv_bytes(h, struct.pack("<d", float(value)))


def fnv_text(h: int, value: str) -> int:
    return fnv_bytes(h, value.encode("utf-8"))


def fnv_ids(values) -> int:
    h = fnv_i64(FNV_OFFSET, len(values))
    if hasattr(values, "astype"):
        data = values.astype("<i8").tobytes()
        for byte in data:
            h = ((h ^ byte) * FNV_PRIME) & MASK64
    else:
        for value in values:
            h = fnv_i64(h, int(value))
    return h


def checksum_filter(count: int, sum_val: float, sum_qty: int, sum_id: int) -> int:
    h = fnv_i64(FNV_OFFSET, count)
    h = fnv_f64(h, sum_val)
    h = fnv_i64(h, sum_qty)
    h = fnv_i64(h, sum_id)
    return h


def checksum_group_rows(rows: list[tuple[int, int, float, int, float, float]]) -> int:
    h = FNV_OFFSET
    for grp, count, sum_val, sum_qty, min_val, max_val in rows:
        h = fnv_i64(h, grp)
        h = fnv_i64(h, count)
        h = fnv_f64(h, sum_val)
        h = fnv_i64(h, sum_qty)
        h = fnv_f64(h, min_val)
        h = fnv_f64(h, max_val)
    return h


def checksum_join(
    count: int, sum_val: float, sum_qty: int, sum_rid: int, sum_tag_len: int
) -> int:
    h = fnv_i64(FNV_OFFSET, count)
    h = fnv_f64(h, sum_val)
    h = fnv_i64(h, sum_qty)
    h = fnv_i64(h, sum_rid)
    h = fnv_i64(h, sum_tag_len)
    return h


def checksum_projection(
    count: int,
    sum_x: float,
    sum_y: int,
    sum_cq: int,
    sum_cat_len: int,
    min_cat: str,
    max_cat: str,
) -> int:
    h = fnv_i64(FNV_OFFSET, count)
    h = fnv_f64(h, sum_x)
    h = fnv_i64(h, sum_y)
    h = fnv_i64(h, sum_cq)
    h = fnv_i64(h, sum_cat_len)
    h = fnv_text(h, min_cat)
    h = fnv_text(h, max_cat)
    return h


def dataset_crc32(ids, grp, val, qty, category: list[str], payload: list[str]) -> int:
    import numpy as np

    buffers = [
        np.asarray(ids, dtype="<i8").tobytes(),
        np.asarray(grp, dtype="<i8").tobytes(),
        np.asarray(val, dtype="<f8").tobytes(),
        np.asarray(qty, dtype="<i8").tobytes(),
        "".join(category).encode("utf-8"),
        "".join(payload).encode("utf-8"),
    ]
    h = 0
    for buf in buffers:
        h = zlib.crc32(struct.pack("<Q", len(buf)), h)
        h = zlib.crc32(buf, h)
    return h & 0xFFFFFFFF


def build_dataset(n: int) -> dict[str, Any]:
    import numpy as np
    import pyarrow as pa

    idx = np.arange(n, dtype=np.int64)
    ids = idx
    grp = (idx % 64).astype(np.int64)
    val = ((((idx * 37) % 1000).astype(np.float64) - 500.0) / 8.0).astype(np.float64)
    qty = (((idx * 17) % 29).astype(np.int64) - 14).astype(np.int64)
    cat_values = [f"Cat-{k:02d}" for k in range(16)]
    category = [cat_values[i % 16] for i in range(n)]
    payload = [
        f"payload-{i:08d}-{((i * 2654435761) & 0xFFFF):04x}" for i in range(n)
    ]
    crc = dataset_crc32(ids, grp, val, qty, category, payload)
    raw_cat_min = min(category) if category else ""
    raw_cat_max = max(category) if category else ""
    lower_cat_min = raw_cat_min.lower()
    lower_cat_max = raw_cat_max.lower()
    payload_min = min(payload) if payload else ""
    payload_max = max(payload) if payload else ""
    table = pa.table(
        {
            "id": pa.array(ids),
            "grp": pa.array(grp),
            "val": pa.array(val),
            "qty": pa.array(qty),
            "category": pa.array(category, type=pa.string()),
            "payload": pa.array(payload, type=pa.string()),
        }
    )
    return {
        "n": n,
        "ids": ids,
        "grp": grp,
        "val": val,
        "qty": qty,
        "category": category,
        "payload": payload,
        "table": table,
        "dataset_crc32": crc,
        "raw_cat_min": raw_cat_min,
        "raw_cat_max": raw_cat_max,
        "lower_cat_min": lower_cat_min,
        "lower_cat_max": lower_cat_max,
        "payload_min": payload_min,
        "payload_max": payload_max,
    }


def expected_checksums(data: dict[str, Any], k: int) -> dict[str, Any]:
    import numpy as np

    n = int(data["n"])
    ids = data["ids"]
    grp = data["grp"]
    val = data["val"]
    qty = data["qty"]
    k_eff = min(k, n)

    mask = (grp < 32) & (val >= 0.0) & ((ids % 16) != 3)
    f_count = int(mask.sum())
    f_checksum = checksum_filter(
        f_count,
        float(val[mask].sum()),
        int(qty[mask].sum()),
        int(ids[mask].sum()),
    )

    group_rows: list[tuple[int, int, float, int, float, float]] = []
    for g in range(64):
        sel = grp == g
        if not sel.any():
            continue
        vals_g = val[sel]
        group_rows.append(
            (
                g,
                int(sel.sum()),
                float(vals_g.sum()),
                int(qty[sel].sum()),
                float(vals_g.min()),
                float(vals_g.max()),
            )
        )
    g_checksum = checksum_group_rows(group_rows)

    order = np.lexsort((ids, -val))
    sorted_ids = ids[order]
    sort_checksum = fnv_ids(sorted_ids)
    topk_checksum = fnv_ids(sorted_ids[:k_eff])

    right_count = n // 4
    rid = np.arange(right_count, dtype=np.int64) * 4
    join_checksum = checksum_join(
        right_count,
        float(val[rid].sum()) if right_count else 0.0,
        int(qty[rid].sum()) if right_count else 0,
        int(rid.sum()) if right_count else 0,
        right_count * len("tag-00"),
    )

    x = val * qty + ids
    y = qty + 1
    proj_checksum = checksum_projection(
        n,
        float(x.sum()),
        int(y.sum()),
        int(qty.sum()),
        n * 6,
        data["lower_cat_min"],
        data["lower_cat_max"],
    )
    return {
        "filter": f_checksum,
        "group_by": g_checksum,
        "sort_full": sort_checksum,
        "top_k": topk_checksum,
        "hash_join": join_checksum,
        "projection": proj_checksum,
        "filter_row": (f_count, float(val[mask].sum()), int(qty[mask].sum()), int(ids[mask].sum())),
        "group_rows": group_rows,
        "sort_ids": sorted_ids,
        "top_k_ids": sorted_ids[:k_eff].tolist(),
        "parquet_content": (
            n,
            float(val.sum()),
            int(qty.sum()),
            int(ids.sum()),
            n * 6,
            n * 21,
            data["raw_cat_min"],
            data["raw_cat_max"],
            data["payload_min"],
            data["payload_max"],
        ),
    }


def timed(fn):
    start = time.perf_counter()
    out = fn()
    return out, (time.perf_counter() - start) * 1000.0


def run_axion_columnar_binary(bin_path: str, n: int, repeat: int, k: int) -> dict[str, Any]:
    proc = subprocess.run(
        [bin_path, "--rows", str(n), "--repeat", str(repeat), "--k", str(k)],
        check=False,
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            f"columnar_bench failed (rc={proc.returncode}): {proc.stderr.strip()[:1000]}"
        )
    try:
        return json.loads(proc.stdout)
    except json.JSONDecodeError as exc:
        raise RuntimeError(f"invalid columnar_bench JSON: {exc}\n{proc.stdout[:500]}") from exc


def run_axion_parquet_binary(bin_path: str, n: int, repeat: int) -> dict[str, Any]:
    proc = subprocess.run(
        [bin_path, "--rows", str(n), "--repeat", str(repeat)],
        check=False,
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            f"parquet_bench failed (rc={proc.returncode}): {proc.stderr.strip()[:1000]}"
        )
    try:
        return json.loads(proc.stdout)
    except json.JSONDecodeError as exc:
        raise RuntimeError(f"invalid parquet_bench JSON: {exc}\n{proc.stdout[:500]}") from exc


def duck_fetch_arrow(con, sql: str):
    cur = con.execute(sql)
    if hasattr(cur, "to_arrow_table"):
        return cur.to_arrow_table()
    return cur.fetch_arrow_table()


def run_duckdb(
    data: dict[str, Any],
    expected: dict[str, Any],
    repeat: int,
    k: int,
    threads: int,
    temp_dir: str,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    import duckdb

    n = int(data["n"])
    con = duckdb.connect()
    try:
        con.execute(f"SET threads={threads}")
        con.register("src_arrow", data["table"])
        con.execute("CREATE TABLE t AS SELECT * FROM src_arrow")
        con.unregister("src_arrow")
        con.execute(
            "CREATE TABLE dim AS SELECT (i * 4)::BIGINT AS rid, "
            "printf('tag-%02d', i % 16) AS tag "
            f"FROM range(0, {n // 4}) r(i)"
        )

        # Untimed dataset sanity check via SQL aggregates.
        ds = con.execute(
            "SELECT COUNT(*), COALESCE(SUM(id),0), COALESCE(SUM(grp),0), "
            "COALESCE(SUM(val),0.0), COALESCE(SUM(qty),0) FROM t"
        ).fetchone()
        expect_ds = (
            n,
            int(data["ids"].sum()),
            int(data["grp"].sum()),
            float(data["val"].sum()),
            int(data["qty"].sum()),
        )
        got_ds = (int(ds[0]), int(ds[1]), int(ds[2]), float(ds[3]), int(ds[4]))
        if got_ds != expect_ds:
            raise RuntimeError(f"DuckDB dataset mismatch: {got_ds} != {expect_ds}")

        results: list[dict[str, Any]] = []
        checksums: dict[str, int] = {}

        def record(op: str, fields: dict[str, Any], samples: list[float], checksum: int, expected_ck: int):
            if checksum != expected_ck:
                raise RuntimeError(
                    f"DuckDB {op} checksum mismatch: {checksum:016x} != {expected_ck:016x}"
                )
            checksums[op] = checksum
            summary = summarize_latencies(samples)
            row = {
                "n": n,
                "engine": "duckdb",
                "operation": op,
                "checksum": f"{checksum:016x}",
                "verified": True,
                **fields,
                "summary": summary,
                "ops": summary["ops"],
                "p50_ms": summary["p50_ms"],
                "p95_ms": summary["p95_ms"],
                "p99_ms": summary["p99_ms"],
                "ops_per_sec": summary["ops_per_sec"],
            }
            results.append(row)

        # filter
        sql_filter = (
            "SELECT COUNT(*), COALESCE(SUM(val),0.0), COALESCE(SUM(qty),0), "
            "COALESCE(SUM(id),0) FROM t "
            "WHERE grp < 32 AND val >= 0.0 AND category <> 'Cat-03'"
        )
        samples: list[float] = []
        last = None
        for _ in range(repeat):
            last, ms = timed(lambda: con.execute(sql_filter).fetchall()[0])
            samples.append(ms)
        count, sum_val, sum_qty, sum_id = (
            int(last[0]),
            float(last[1]),
            int(last[2]),
            int(last[3]),
        )
        ck = checksum_filter(count, sum_val, sum_qty, sum_id)
        record(
            "filter",
            {"rows": count, "extra": {"count": count, "sum_val": sum_val, "sum_qty": sum_qty, "sum_id": sum_id}},
            samples,
            ck,
            expected["filter"],
        )

        # group_by
        sql_group = (
            "SELECT grp, COUNT(*), COALESCE(SUM(val),0.0), COALESCE(SUM(qty),0), "
            "COALESCE(MIN(val),0.0), COALESCE(MAX(val),0.0) FROM t "
            "GROUP BY grp ORDER BY grp"
        )
        samples = []
        last_rows = None
        for _ in range(repeat):
            last_rows, ms = timed(lambda: con.execute(sql_group).fetchall())
            samples.append(ms)
        group_rows = [
            (int(r[0]), int(r[1]), float(r[2]), int(r[3]), float(r[4]), float(r[5]))
            for r in last_rows
        ]
        ck = checksum_group_rows(group_rows)
        record("group_by", {"groups": len(group_rows), "extra": {"groups": len(group_rows)}}, samples, ck, expected["group_by"])

        # sort_full
        sql_sort = "SELECT id FROM t ORDER BY val DESC, id ASC"
        samples = []
        arrow_table = None
        for _ in range(repeat):
            arrow_table, ms = timed(lambda: duck_fetch_arrow(con, sql_sort))
            samples.append(ms)
        sorted_np = arrow_table.column("id").to_numpy()
        ck = fnv_ids(sorted_np)
        record("sort_full", {"rows": int(len(sorted_np))}, samples, ck, expected["sort_full"])

        # top_k
        sql_topk = f"SELECT id FROM t ORDER BY val DESC, id ASC LIMIT {k}"
        samples = []
        top_ids: list[int] = []
        for _ in range(repeat):
            rows, ms = timed(lambda: con.execute(sql_topk).fetchall())
            samples.append(ms)
            top_ids = [int(r[0]) for r in rows]
        ck = fnv_ids(top_ids)
        record("top_k", {"k": k, "rows": len(top_ids)}, samples, ck, expected["top_k"])

        # hash_join
        sql_join = (
            "SELECT COUNT(*), COALESCE(SUM(t.val),0.0), COALESCE(SUM(t.qty),0), "
            "COALESCE(SUM(d.rid),0), COALESCE(SUM(LENGTH(d.tag)),0) "
            "FROM t JOIN dim d ON t.id = d.rid"
        )
        samples = []
        last = None
        for _ in range(repeat):
            last, ms = timed(lambda: con.execute(sql_join).fetchall()[0])
            samples.append(ms)
        count, sum_val, sum_qty, sum_rid, sum_tag_len = (
            int(last[0]),
            float(last[1]),
            int(last[2]),
            int(last[3]),
            int(last[4]),
        )
        ck = checksum_join(count, sum_val, sum_qty, sum_rid, sum_tag_len)
        record(
            "hash_join",
            {"rows": count},
            samples,
            ck,
            expected["hash_join"],
        )

        # projection (expressions + scalar verification aggregation; no row transfer)
        sql_proj = (
            "SELECT COUNT(*), COALESCE(SUM(val * qty + id),0.0), "
            "COALESCE(SUM(qty + 1),0), COALESCE(SUM(COALESCE(qty,0)),0), "
            "COALESCE(SUM(LENGTH(lower(category))),0), "
            "COALESCE(MIN(lower(category)),''), COALESCE(MAX(lower(category)),'') FROM t"
        )
        samples = []
        last = None
        for _ in range(repeat):
            last, ms = timed(lambda: con.execute(sql_proj).fetchall()[0])
            samples.append(ms)
        count = int(last[0])
        sum_x = float(last[1])
        sum_y = int(last[2])
        sum_cq = int(last[3])
        sum_cat_len = int(last[4])
        min_cat = str(last[5])
        max_cat = str(last[6])
        ck = checksum_projection(
            count, sum_x, sum_y, sum_cq, sum_cat_len, min_cat, max_cat
        )
        record(
            "projection",
            {
                "rows": count,
                "extra": {
                    "sum_x": sum_x,
                    "sum_y": sum_y,
                    "sum_coalesce": sum_cq,
                    "sum_cat_len": sum_cat_len,
                    "min_cat": min_cat,
                    "max_cat": max_cat,
                },
            },
            samples,
            ck,
            expected["projection"],
        )

        # DuckDB Parquet export/import (SNAPPY, row_group_size=65536).
        parquet_results: list[dict[str, Any]] = []
        parquet_path = os.path.join(temp_dir, f"duckdb-{n}.parquet")
        sql_copy = (
            f"COPY t TO '{parquet_path}' "
            f"(FORMAT PARQUET, COMPRESSION SNAPPY, ROW_GROUP_SIZE {PARQUET_ROW_GROUP_SIZE})"
        )
        samples = []
        for _ in range(repeat):
            _, ms = timed(lambda: con.execute(sql_copy))
            samples.append(ms)
        size_bytes = os.path.getsize(parquet_path)
        verify_sql = (
            "SELECT COUNT(*), COALESCE(SUM(val),0.0), COALESCE(SUM(qty),0), "
            "COALESCE(SUM(id),0), COALESCE(SUM(LENGTH(category)),0), "
            "COALESCE(SUM(LENGTH(payload)),0), MIN(category), MAX(category), "
            "MIN(payload), MAX(payload) "
            f"FROM read_parquet('{parquet_path}')"
        )
        vrow = con.execute(verify_sql).fetchone()
        got_content = (
            int(vrow[0]),
            float(vrow[1]),
            int(vrow[2]),
            int(vrow[3]),
            int(vrow[4]),
            int(vrow[5]),
            str(vrow[6]),
            str(vrow[7]),
            str(vrow[8]),
            str(vrow[9]),
        )
        if got_content != expected["parquet_content"]:
            raise RuntimeError(
                f"DuckDB parquet content mismatch: {got_content} != {expected['parquet_content']}"
            )
        summary = summarize_latencies(samples)
        parquet_results.append(
            {
                "n": n,
                "engine": "duckdb",
                "operation": "parquet_export_snappy",
                "file_size_bytes": size_bytes,
                "checksum": f"{data['dataset_crc32']:08x}",
                "verified": True,
                "summary": summary,
                "ops": summary["ops"],
                "p50_ms": summary["p50_ms"],
                "p95_ms": summary["p95_ms"],
                "p99_ms": summary["p99_ms"],
                "ops_per_sec": summary["ops_per_sec"],
            }
        )
        samples = []
        for _ in range(repeat):
            row, ms = timed(lambda: con.execute(verify_sql).fetchone())
            samples.append(ms)
        vrow = row
        got_content = (
            int(vrow[0]),
            float(vrow[1]),
            int(vrow[2]),
            int(vrow[3]),
            int(vrow[4]),
            int(vrow[5]),
            str(vrow[6]),
            str(vrow[7]),
            str(vrow[8]),
            str(vrow[9]),
        )
        if got_content != expected["parquet_content"]:
            raise RuntimeError("DuckDB parquet read content mismatch")
        summary = summarize_latencies(samples)
        parquet_results.append(
            {
                "n": n,
                "engine": "duckdb",
                "operation": "parquet_import_snappy",
                "file_size_bytes": size_bytes,
                "checksum": f"{data['dataset_crc32']:08x}",
                "verified": True,
                "summary": summary,
                "ops": summary["ops"],
                "p50_ms": summary["p50_ms"],
                "p95_ms": summary["p95_ms"],
                "p99_ms": summary["p99_ms"],
                "ops_per_sec": summary["ops_per_sec"],
            }
        )
        con.execute("DROP TABLE IF EXISTS t")
        con.execute("DROP TABLE IF EXISTS dim")
        return results, parquet_results
    finally:
        con.close()


def build_arrow_parquet_results(
    data: dict[str, Any], expected: dict[str, Any], repeat: int, temp_dir: str
) -> list[dict[str, Any]]:
    import pyarrow.parquet as pq

    n = int(data["n"])
    table = data["table"]
    parquet_path = os.path.join(temp_dir, f"pyarrow-{n}.parquet")
    samples: list[float] = []
    for _ in range(repeat):
        _, ms = timed(
            lambda: pq.write_table(
                table,
                parquet_path,
                compression="snappy",
                row_group_size=PARQUET_ROW_GROUP_SIZE,
            )
        )
        samples.append(ms)
    size_bytes = os.path.getsize(parquet_path)
    read_table = pq.read_table(parquet_path)
    if read_table.num_rows != n or not read_table.equals(table):
        # Fall back to column-wise comparison with clear error context.
        same_cols = read_table.num_columns == table.num_columns and all(
            read_table.column(i).equals(table.column(i))
            for i in range(table.num_columns)
        )
        if not same_cols or read_table.num_rows != n:
            raise RuntimeError("PyArrow Parquet roundtrip mismatch")
    results = []
    summary = summarize_latencies(samples)
    results.append(
        {
            "n": n,
            "engine": "pyarrow",
            "operation": "parquet_export_snappy",
            "file_size_bytes": size_bytes,
            "checksum": f"{data['dataset_crc32']:08x}",
            "verified": True,
            "summary": summary,
            "ops": summary["ops"],
            "p50_ms": summary["p50_ms"],
            "p95_ms": summary["p95_ms"],
            "p99_ms": summary["p99_ms"],
            "ops_per_sec": summary["ops_per_sec"],
        }
    )
    samples = []
    last_table = None
    for _ in range(repeat):
        last_table, ms = timed(lambda: pq.read_table(parquet_path))
        samples.append(ms)
    if last_table.num_rows != n or not last_table.equals(table):
        same_cols = last_table.num_columns == table.num_columns and all(
            last_table.column(i).equals(table.column(i))
            for i in range(table.num_columns)
        )
        if not same_cols or last_table.num_rows != n:
            raise RuntimeError("PyArrow Parquet read mismatch")
    summary = summarize_latencies(samples)
    results.append(
        {
            "n": n,
            "engine": "pyarrow",
            "operation": "parquet_import_snappy",
            "file_size_bytes": size_bytes,
            "checksum": f"{data['dataset_crc32']:08x}",
            "verified": True,
            "summary": summary,
            "ops": summary["ops"],
            "p50_ms": summary["p50_ms"],
            "p95_ms": summary["p95_ms"],
            "p99_ms": summary["p99_ms"],
            "ops_per_sec": summary["ops_per_sec"],
        }
    )
    return results


def render_markdown(payload: dict[str, Any]) -> str:
    params = payload["parameters"]
    env = payload["environment"]
    lines = [
        "# Axion Columnar vs DuckDB / PyArrow",
        "",
        f"- Generated (UTC): {payload['generated_at_utc']}",
        f"- Dataset: {params['dataset_version']}, rows={params['rows_list']}, "
        f"repeat={params['repeat']}, k={params['k']}",
        f"- Python: {env['python']}; platform: {env['platform']}; "
        f"DuckDB {env.get('duckdb_version')}; PyArrow {env.get('pyarrow_version')}; "
        f"NumPy {env.get('numpy_version')}",
        f"- Axion bins: columnar=`{env.get('columnar_bench_bin')}`, "
        f"parquet=`{env.get('parquet_bench_bin')}`",
        f"- DuckDB threads: {params['duckdb_threads']}; Parquet SNAPPY, row group "
        f"{PARQUET_ROW_GROUP_SIZE}, statistics on (Axion/DuckDB)",
        "",
    ]
    lines += ["## Dataset CRC32", "", "| N | CRC32 |", "| ---: | --- |"]
    for n_str, crc in payload["dataset_crc32"].items():
        lines.append(f"| {int(n_str):,} | `{crc}` |")
    lines += ["", "## Core columnar operations", ""]
    lines.append(
        "| N | Engine | Operation | Ops/s | p50 (ms) | p95 (ms) | p99 (ms) | Checksum | Verify |"
    )
    lines.append("| ---: | --- | --- | ---: | ---: | ---: | ---: | --- | --- |")
    for row in payload["results"]:
        lines.append(
            f"| {row['n']:,} | {row['engine']} | {row['operation']} | "
            f"{row['ops_per_sec']:,.2f} | {row['p50_ms']:.4f} | {row['p95_ms']:.4f} | "
            f"{row['p99_ms']:.4f} | `{row['checksum']}` | "
            f"{'OK' if row['verified'] else 'FAIL'} |"
        )
    if payload.get("axion_storage"):
        lines += ["", "## Axion `.axcol` storage operations", ""]
        lines.append(
            "| N | Operation | Size (bytes) | Ops/s | p50 (ms) | p95 (ms) | p99 (ms) | Checksum | Verify |"
        )
        lines.append("| ---: | --- | ---: | ---: | ---: | ---: | ---: | --- | --- |")
        for row in payload["axion_storage"]:
            lines.append(
                f"| {row['n']:,} | {row['operation']} | {row.get('size_bytes', 0):,} | "
                f"{row['ops_per_sec']:,.2f} | {row['p50_ms']:.4f} | {row['p95_ms']:.4f} | "
                f"{row['p99_ms']:.4f} | `{row['checksum']}` | "
                f"{'OK' if row['verified'] else 'FAIL'} |"
            )
    lines += ["", "## Parquet (SNAPPY, row group 65536)", ""]
    lines.append(
        "| N | Engine | Operation | Size (bytes) | Ops/s | p50 (ms) | p95 (ms) | p99 (ms) | Verify |"
    )
    lines.append("| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |")
    for row in payload["parquet_results"]:
        lines.append(
            f"| {row['n']:,} | {row['engine']} | {row['operation']} | "
            f"{row.get('file_size_bytes', 0):,} | {row['ops_per_sec']:,.2f} | "
            f"{row['p50_ms']:.4f} | {row['p95_ms']:.4f} | {row['p99_ms']:.4f} | "
            f"{'OK' if row['verified'] else 'FAIL'} |"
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


def parse_rows_list(text: str) -> list[int]:
    values = [int(part.strip()) for part in text.split(",") if part.strip()]
    if not values or any(v < 1 for v in values):
        raise argparse.ArgumentTypeError("rows-list must be positive comma-separated ints")
    return values


def positive_int(value: str) -> int:
    parsed = int(value)
    if parsed < 1:
        raise argparse.ArgumentTypeError("must be >= 1")
    return parsed


def run_benchmark(args: argparse.Namespace) -> dict[str, Any]:
    rows_list = parse_rows_list(args.rows_list)
    notes: list[str] = []
    skipped: dict[str, str] = {}
    results: list[dict[str, Any]] = []
    axion_storage: list[dict[str, Any]] = []
    parquet_results: list[dict[str, Any]] = []
    dataset_crcs: dict[str, str] = {}

    try:
        import duckdb  # noqa: F401
        import numpy as np
        import pyarrow as pa  # noqa: F401

        duckdb_version = duckdb.__version__
        pyarrow_version = pa.__version__
        numpy_version = np.__version__
    except Exception as exc:  # noqa: BLE001
        raise RuntimeError(f"DuckDB/PyArrow/NumPy imports required: {exc}") from exc

    columnar_bin = args.columnar_bench_bin
    parquet_bin = args.parquet_bench_bin
    if columnar_bin and not Path(columnar_bin).exists():
        skipped["axion-columnar"] = f"columnar_bench binary not found: {columnar_bin}"
        columnar_bin = None
    if parquet_bin and not Path(parquet_bin).exists():
        skipped["axion-arrow-parquet"] = f"parquet_bench binary not found: {parquet_bin}"
        parquet_bin = None

    with tempfile.TemporaryDirectory(prefix="axion-columnar-insp-") as temp_dir:
        for n in rows_list:
            data = build_dataset(n)
            expected = expected_checksums(data, args.k)
            dataset_crcs[str(n)] = f"{data['dataset_crc32']:08x}"

            if columnar_bin:
                native = run_axion_columnar_binary(columnar_bin, n, args.repeat, args.k)
                if int(native["n"]) != n:
                    raise RuntimeError("columnar_bench n mismatch")
                if native["dataset_crc32"] != f"{data['dataset_crc32']:08x}":
                    raise RuntimeError(
                        "columnar_bench dataset CRC32 mismatch: "
                        f"{native['dataset_crc32']} != {data['dataset_crc32']:08x}"
                    )
                if not native.get("verify", {}).get("ok"):
                    raise RuntimeError("columnar_bench verify flag is not ok")
                for op in CORE_OPERATIONS:
                    op_data = native["operations"][op]
                    checksum_hex = op_data["checksum"]
                    checksum_int = int(checksum_hex, 16)
                    if checksum_int != expected[op]:
                        raise RuntimeError(
                            f"columnar_bench {op} checksum mismatch: "
                            f"{checksum_hex} != {expected[op]:016x}"
                        )
                    summary = summarize_native(op_data["summary"])
                    row = {
                        "n": n,
                        "engine": "axion-columnar",
                        "operation": op,
                        "checksum": checksum_hex,
                        "verified": True,
                        **({k: v for k, v in op_data.items() if k not in ("summary", "checksum")}),
                        "summary": summary,
                        "ops": summary["ops"],
                        "p50_ms": summary["p50_ms"],
                        "p95_ms": summary["p95_ms"],
                        "p99_ms": summary["p99_ms"],
                        "ops_per_sec": summary["ops_per_sec"],
                    }
                    results.append(row)
                write_checksum = native["operations"]["axcol_write"]["checksum"]
                read_checksum = native["operations"]["axcol_read"]["checksum"]
                axcol_file_size = native["operations"]["axcol_write"].get("size_bytes")
                if write_checksum != read_checksum:
                    raise RuntimeError("columnar_bench axcol read/write checksum mismatch")
                for op in AXION_STORAGE_OPERATIONS:
                    op_data = native["operations"][op]
                    summary = summarize_native(op_data["summary"])
                    axion_storage.append(
                        {
                            "n": n,
                            "engine": "axion-columnar",
                            "operation": op,
                            "checksum": op_data["checksum"],
                            "size_bytes": op_data.get("size_bytes", axcol_file_size),
                            "rows": op_data.get("rows"),
                            "verified": True,
                            "summary": summary,
                            "ops": summary["ops"],
                            "p50_ms": summary["p50_ms"],
                            "p95_ms": summary["p95_ms"],
                            "p99_ms": summary["p99_ms"],
                            "ops_per_sec": summary["ops_per_sec"],
                        }
                    )

            duck_results, duck_parquet = run_duckdb(
                data, expected, args.repeat, args.k, args.duckdb_threads, temp_dir
            )
            results.extend(duck_results)
            parquet_results.extend(duck_parquet)

            try:
                pyarrow_parquet = build_arrow_parquet_results(
                    data, expected, args.repeat, temp_dir
                )
                parquet_results.extend(pyarrow_parquet)
            except Exception as exc:  # noqa: BLE001
                skipped["pyarrow-parquet"] = str(exc)

            if parquet_bin:
                native_parquet = run_axion_parquet_binary(parquet_bin, n, args.repeat)
                if int(native_parquet["n"]) != n:
                    raise RuntimeError("parquet_bench n mismatch")
                if native_parquet["dataset_crc32"] != f"{data['dataset_crc32']:08x}":
                    raise RuntimeError(
                        "parquet_bench dataset CRC32 mismatch: "
                        f"{native_parquet['dataset_crc32']} != {data['dataset_crc32']:08x}"
                    )
                if not native_parquet.get("verify", {}).get("ok"):
                    raise RuntimeError("parquet_bench verify flag is not ok")
                for op in (
                    "parquet_export_snappy",
                    "parquet_export_file_snappy",
                    "parquet_import_snappy",
                ):
                    op_data = native_parquet["operations"][op]
                    summary = summarize_native(op_data["summary"])
                    parquet_results.append(
                        {
                            "n": n,
                            "engine": "axion-arrow",
                            "operation": op,
                            "file_size_bytes": op_data.get("size_bytes"),
                            "checksum": op_data.get("checksum"),
                            "verified": True,
                            "summary": summary,
                            "ops": summary["ops"],
                            "p50_ms": summary["p50_ms"],
                            "p95_ms": summary["p95_ms"],
                            "p99_ms": summary["p99_ms"],
                            "ops_per_sec": summary["ops_per_sec"],
                        }
                    )
                notes.append(
                    f"Axion Parquet row groups at N={n}: "
                    f"{native_parquet['operations']['parquet_export_snappy']['row_groups']} "
                    f"(row_group_rows="
                    f"{native_parquet['operations']['parquet_export_snappy']['row_group_rows']})"
                )

    if columnar_bin is None:
        skipped.setdefault("axion-columnar", "no --columnar-bench-bin supplied")
    if parquet_bin is None:
        skipped.setdefault("axion-arrow-parquet", "no --parquet-bench-bin supplied")

    notes.extend(
        [
            "Axion measures raw in-process Rust operator calls over an in-memory ColumnBatch "
            "(`axion-columnar`); `.axcol` write/read use `OsEnv` under a temporary directory "
            "on tmpfs-backed /tmp with fsync/rename and CRC32C verification.",
            "DuckDB measures SQL text planning/execution through the embedded Python DBAPI "
            "with `SET threads=1`; result conversion/materialization (Arrow/py lists), SQL "
            "planning, and scalar aggregation used for checksums are included in its latency.",
            "Projection for DuckDB is an expression projection plus checksum aggregate query "
            "(scalar aggregate over projected expressions, no 1M-row Python transfer), while "
            "Axion times `project_batch` materializing all projected columns.",
            "Parquet exports use SNAPPY, 65,536-row row groups, and statistics where supported; "
            "Axion `parquet_export_snappy` returns in-memory bytes, `parquet_export_file_snappy` "
            "also writes the temporary file, while DuckDB `COPY` and PyArrow write a file. "
            "Encoders/dictionaries/metadata differ, so file sizes are not byte-identical.",
            "Python/PyArrow/DuckDB/NumPy are in-process on the same host; only sequential, "
            "single-threaded operation (except DuckDB internal threads forced to 1) was run. "
            "No concurrency, TPC-H SF dataset, remote object store, or cloud/network test was run.",
        ]
    )
    return {
        "benchmark": "inspirations_columnar",
        "generated_at_utc": _dt.datetime.now(_dt.timezone.utc).isoformat(),
        "environment": {
            "python": sys.version.split()[0],
            "platform": platform.platform(),
            "machine": platform.machine(),
            "duckdb_version": duckdb_version,
            "pyarrow_version": pyarrow_version,
            "numpy_version": numpy_version,
            "columnar_bench_bin": args.columnar_bench_bin,
            "parquet_bench_bin": args.parquet_bench_bin,
        },
        "parameters": {
            "rows_list": rows_list,
            "repeat": args.repeat,
            "k": args.k,
            "duckdb_threads": args.duckdb_threads,
            "dataset_version": DATASET_VERSION,
            "dataset_formula": (
                "id=i; grp=i%64; val=(((i*37)%1000)-500)/8; qty=((i*17)%29)-14; "
                "category='Cat-%02d'%(i%16); payload='payload-%08d-%04x'%(i,(i*2654435761)&0xffff)"
            ),
            "parquet_row_group_size": PARQUET_ROW_GROUP_SIZE,
            "axion_parquet_options": AXION_PARQUET_OPTIONS,
        },
        "dataset_crc32": dataset_crcs,
        "results": results,
        "axion_storage": axion_storage,
        "parquet_results": parquet_results,
        "skipped": skipped,
        "notes": notes,
    }


def self_check() -> int:
    assert percentile_nearest_rank([1.0, 2.0, 3.0, 4.0], 50) == 2.0
    assert percentile_nearest_rank([1.0, 2.0, 3.0, 4.0], 95) == 4.0
    summary = summarize_latencies([1.0, 2.0, 3.0, 4.0])
    assert summary["ops_per_sec"] == 400.0
    h = FNV_OFFSET
    h = fnv_i64(h, 42)
    h = fnv_f64(h, 1.5)
    h = fnv_text(h, "Cat-03")
    assert h == 0x4D60A61E1DDB78D4, f"unexpected canonical hash {h:016x}"
    assert fnv_ids([3, 1, 2]) == 0xDA2A926D35E0C7C6
    assert checksum_filter(2, 1.5, -3, 10) == 0xE5A84EFE3B9ECBBE
    assert zlib.crc32(b"123456789") == 0xCBF43926
    print("self-check: OK")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Benchmark Axion columnar/Parquet operations against DuckDB and PyArrow."
    )
    parser.add_argument("--self-check", action="store_true")
    parser.add_argument("--rows-list", default=DEFAULT_ROWS)
    parser.add_argument("--repeat", type=positive_int, default=DEFAULT_REPEAT)
    parser.add_argument("--k", type=positive_int, default=DEFAULT_K)
    parser.add_argument("--duckdb-threads", type=positive_int, default=1)
    parser.add_argument("--columnar-bench-bin", default=None)
    parser.add_argument("--parquet-bench-bin", default=None)
    parser.add_argument("--json-out", default=None)
    parser.add_argument("--markdown-out", default=None)
    args = parser.parse_args(argv)

    if args.self_check:
        return self_check()
    payload = run_benchmark(args)
    if args.json_out:
        Path(args.json_out).write_text(
            json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
    if args.markdown_out:
        Path(args.markdown_out).write_text(render_markdown(payload), encoding="utf-8")
    print(json.dumps(payload["dataset_crc32"]))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
