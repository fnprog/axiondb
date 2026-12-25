#!/usr/bin/env python3
"""Benchmark Axion search vector indexing against LanceDB in-process.

Both engines use the same deterministic clustered float32 dataset and query
set as `axion-search`'s `vector_bench` (and the existing `search_bench` LCG
generator): 8 clusters, vectors of dimension 32, `center + LCG noise` values,
8-shifted cluster centers, L2 metric. The script cross-checks the FNV-1a-64
dataset/query checksums from the Rust helper against Python's generator.

LanceDB (Python in-process, temporary on-disk directory):
  - flat (no vector index)
  - IVF_FLAT (`IvfFlat`, num_partitions=ceil(sqrt(N)), nprobes=8)
  - IVF_PQ (`IvfPq`, num_partitions=ceil(sqrt(N)), num_sub_vectors=4,
    nprobes=8, refine_factor=4)
  - HNSW_SQ (`HnswSq`, m=16, ef_construction=100, query ef=64)
Each reports table ingest time, index build time (if any), query latency
p50/p95/p99 and recall@k against an independent numpy L2 brute force.

Axion `axion-search` (release Rust bin `vector_bench`, in-process):
  - exact flat `VectorIndex` (IvfConfig clusters=None)
  - IVF `VectorIndex` (auto ceil(sqrt(N)) clusters, nprobe=8, default rerank)
  - HNSW-style `HnswIndex` (m=16, ef_construction=100, ef_search=64,
    quantization=None)
It reports build time, query latency p50/p95/mean and recall@k against its
exact flat baseline. All queries are run sequentially (no concurrency).

Usage:
  python3 scripts/bench_inspirations_vector.py --self-check
  /tmp/opencode/insp-venv/bin/python scripts/bench_inspirations_vector.py \
      --vector-bench-bin target/release/vector_bench \
      --n-list 1000,10000 --dims 32 --clusters 8 --queries 100 --k 10 \
      --json-out vector.json --markdown-out vector.md
"""

from __future__ import annotations

import argparse
import datetime as _dt
import json
import math
import os
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

MASK64 = (1 << 64) - 1
DATASET_SEED = 0x51A7_0000_1234_5678
QUERY_SEED = 0x9E37_79B9_7F4A_7C15
IVF_NPROBE = 8
HNSW_M = 16
HNSW_EF_CONSTRUCTION = 100
HNSW_EF_SEARCH = 64
FNV_OFFSET = 0xCBF2_9CE4_8422_2325
FNV_PRIME = 0x0000_0100_0000_01B3


def percentile_nearest_rank(sorted_values: list[float], pct: float) -> float:
    if not sorted_values:
        raise ValueError("no latency samples")
    rank = max(1, math.ceil((pct / 100.0) * len(sorted_values)))
    return sorted_values[min(rank, len(sorted_values)) - 1]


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


def generate_vectors_numpy(n: int, dims: int, clusters: int):
    import numpy as np

    state = DATASET_SEED
    out = np.empty((n, dims), dtype=np.float32)
    for i in range(n):
        cluster = i % clusters
        for d in range(dims):
            state = (state * 6364136223846793005 + 1442695040888963407) & MASK64
            bits = (state >> 40) & 0xFFFFFF
            value = np.float32(bits) / np.float32(1 << 24) - np.float32(0.5)
            center = np.float32(8.0 if d % clusters == cluster else 0.0)
            out[i, d] = center + value
    return out


def generate_queries_numpy(count: int, dims: int, clusters: int):
    import numpy as np

    state = QUERY_SEED
    out = np.empty((count, dims), dtype=np.float32)
    for qi in range(count):
        cluster = qi % clusters
        for d in range(dims):
            state = (state * 6364136223846793005 + 1442695040888963407) & MASK64
            bits = (state >> 40) & 0xFFFFFF
            value = np.float32(bits) / np.float32(1 << 24) - np.float32(0.5)
            center = np.float32(8.0 if d % clusters == cluster else 0.0)
            out[qi, d] = center + (value * np.float32(2.0))
    return out


def fnv_f32s(vectors) -> int:
    import numpy as np

    data = np.ascontiguousarray(vectors, dtype="<f4").tobytes()
    h = FNV_OFFSET
    for byte in data:
        h ^= byte
        h = (h * FNV_PRIME) & MASK64
    return h


def exact_topk_sets(vectors, queries, k: int) -> list[set[int]]:
    import numpy as np

    v = vectors.astype(np.float64)
    q = queries.astype(np.float64)
    norms_v = (v * v).sum(axis=1)
    norms_q = (q * q).sum(axis=1)
    distances = norms_q[:, None] + norms_v[None, :] - 2.0 * (q @ v.T)
    return [set(np.argsort(row)[:k].tolist()) for row in distances]


def compute_recall(got_sets, exact_sets, k: int) -> float:
    found = 0
    total = 0
    for got, expected in zip(got_sets, exact_sets):
        found += len(got & expected)
        total += k
    return found / total if total else 0.0


def run_lancedb(
    n: int,
    dims: int,
    clusters: int,
    query_count: int,
    k: int,
    vectors,
    queries,
    exact_sets: list[set[int]],
) -> dict[str, Any]:
    import numpy as np
    import pyarrow as pa
    import lancedb
    from lancedb.index import HnswSq, IvfFlat, IvfPq

    table_arrow = pa.table({
        "id": pa.array([f"doc-{i:04d}" for i in range(n)], type=pa.string()),
        "vector": pa.array(
            vectors.tolist(), type=pa.list_(pa.float32(), dims)
        ),
    })
    partitions = max(1, int(math.ceil(math.sqrt(n))))
    configs: list[tuple[str, Any, dict[str, Any]]] = [
        ("flat", None, {}),
        (
            "ivf_flat",
            IvfFlat(distance_type="l2", num_partitions=partitions),
            {"nprobes": IVF_NPROBE},
        ),
        (
            "ivf_pq_refine4",
            IvfPq(
                distance_type="l2",
                num_partitions=partitions,
                num_sub_vectors=4,
            ),
            {"nprobes": IVF_NPROBE, "refine_factor": 4},
        ),
        (
            "hnsw_sq",
            HnswSq(distance_type="l2", m=HNSW_M, ef_construction=HNSW_EF_CONSTRUCTION),
            {"ef": HNSW_EF_SEARCH},
        ),
    ]
    results = []
    ingest_ms = None
    for config_idx, (config_name, index_config, query_options) in enumerate(configs):
        tmpdir = tempfile.mkdtemp(prefix="axion-bench-lance-")
        try:
            db = lancedb.connect(tmpdir)
            if config_idx == 0:
                t0 = time.perf_counter()
                table = db.create_table("vectors", table_arrow)
                ingest_ms = (time.perf_counter() - t0) * 1000.0
            else:
                table = db.create_table("vectors", table_arrow)
            build_ms = 0.0
            if index_config is not None:
                t0 = time.perf_counter()
                table.create_index("vector", config=index_config)
                build_ms = (time.perf_counter() - t0) * 1000.0

            latencies_ms = []
            got_sets: list[set[int]] = []
            verified = True
            for query in queries:
                q = np.asarray(query, dtype=np.float32)
                t0 = time.perf_counter()
                builder = table.search(q).limit(k)
                if "nprobes" in query_options:
                    builder = builder.nprobes(int(query_options["nprobes"]))
                if "refine_factor" in query_options:
                    builder = builder.refine_factor(int(query_options["refine_factor"]))
                if "ef" in query_options:
                    builder = builder.ef(int(query_options["ef"]))
                arrow = builder.to_arrow()
                ids = arrow.column("id").to_pylist()
                latencies_ms.append((time.perf_counter() - t0) * 1000.0)
                if len(ids) != k:
                    verified = False
                got = set()
                for doc_id in ids:
                    try:
                        got.add(int(str(doc_id).split("-")[1]))
                    except (IndexError, ValueError):
                        verified = False
                got_sets.append(got)
            recall = compute_recall(got_sets, exact_sets, k)
            summary = summarize_latencies(latencies_ms)
            results.append({
                "n": n,
                "engine": "lancedb",
                "config": config_name,
                "index_type": type(index_config).__name__ if index_config is not None else "flat",
                "index_config": {
                    "distance_type": "l2",
                    **(
                        {
                            "num_partitions": partitions,
                            "num_sub_vectors": 4,
                            "nprobes": IVF_NPROBE,
                            "refine_factor": 4,
                        }
                        if config_name.startswith("ivf")
                        else {}
                    ),
                    **(
                        {
                            "m": HNSW_M,
                            "ef_construction": HNSW_EF_CONSTRUCTION,
                            "ef": HNSW_EF_SEARCH,
                        }
                        if config_name == "hnsw_sq"
                        else {}
                    ),
                },
                "ingest_ms": round(ingest_ms or 0.0, 4),
                "build_ms": round(build_ms, 4),
                "queries": query_count,
                "ops_per_sec": summary["ops_per_sec"],
                "latency": summary,
                "latency_ms": summary["latency_ms"],
                "recall_at_k": round(recall, 6),
                "verified": verified,
            })
        finally:
            shutil.rmtree(tmpdir, ignore_errors=True)
    return {"results": results}


def run_axion_bin(
    binary: str,
    n: int,
    dims: int,
    clusters: int,
    query_count: int,
    k: int,
    expected_dataset_checksum: int,
    expected_queries_checksum: int,
) -> dict[str, Any]:
    with tempfile.TemporaryDirectory(prefix="axion-bench-vector-json-") as tmpdir:
        json_path = os.path.join(tmpdir, "vector_bench.json")
        command = [
            binary,
            "--n", str(n),
            "--dims", str(dims),
            "--clusters", str(clusters),
            "--queries", str(query_count),
            "--k", str(k),
            "--metric", "l2",
            "--json-out", json_path,
        ]
        completed = subprocess.run(
            command, capture_output=True, text=True, timeout=1800
        )
        if completed.returncode != 0:
            raise RuntimeError(
                f"vector_bench failed ({completed.returncode}): "
                f"{completed.stderr.strip()[:800]}"
            )
        payload = json.loads(Path(json_path).read_text(encoding="utf-8"))
    actual_dataset = int(payload["dataset_checksum_fnv1a64"], 16)
    actual_queries = int(payload["queries_checksum_fnv1a64"], 16)
    if actual_dataset != expected_dataset_checksum:
        raise RuntimeError(
            f"dataset checksum mismatch: Rust={actual_dataset:016x} "
            f"Python={expected_dataset_checksum:016x}"
        )
    if actual_queries != expected_queries_checksum:
        raise RuntimeError(
            f"query checksum mismatch: Rust={actual_queries:016x} "
            f"Python={expected_queries_checksum:016x}"
        )
    results = []
    for row in payload["results"]:
        lat = row["latency_ms"]
        results.append({
            "n": n,
            "engine": "axion-search",
            "config": row["config"],
            "index_type": row["config"],
            "index_config": payload["parameters"],
            "ingest_ms": None,
            "build_ms": row["build_ms"],
            "queries": row["queries"],
            "ops_per_sec": row["ops_per_sec"],
            "latency": {
                "queries": row["queries"],
                "ops_per_sec": row["ops_per_sec"],
                "latency_ms": lat,
                "percentile_method": "nearest-rank",
            },
            "latency_ms": lat,
            "recall_at_k": row["recall_at_k"],
            "verified": row["verified"],
        })
    return {"results": results}


def render_markdown(payload: dict[str, Any]) -> str:
    params = payload["parameters"]
    lines = [
        "# Axion `axion-search` vs LanceDB Vector Search",
        "",
        f"- Generated (UTC): {payload['generated_at_utc']}",
        f"- Parameters: `n_list={params['n_list']}`, `dims={params['dims']}`, "
        f"`clusters={params['clusters']}`, `queries={params['queries']}`, "
        f"`k={params['k']}`, metric=`l2`",
        f"- Deterministic dataset seed `0x{params['dataset_seed']:016x}`; query seed "
        f"`0x{params['query_seed']:016x}`; Python: {payload['environment']['python']}; "
        f"platform: {payload['environment']['platform']}",
        "",
        "| N | Engine | Config | Build (ms) | Ops/s | p50 (ms) | p95 (ms) | Recall@k | Verify |",
        "| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |",
    ]
    for r in payload["results"]:
        lat = r["latency_ms"]
        lines.append(
            f"| {r['n']:,} | {r['engine']} | {r['config']} | "
            f"{r['build_ms']:,.3f} | {r['ops_per_sec']:,.2f} | "
            f"{lat['p50']:.4f} | {lat['p95']:.4f} | "
            f"{r['recall_at_k']:.4f} | {'OK' if r['verified'] else 'FAIL'} |"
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


def parse_n_list(text: str) -> list[int]:
    values = [int(part.strip()) for part in text.split(",") if part.strip()]
    if not values or any(v < 1 for v in values):
        raise argparse.ArgumentTypeError("n-list must be positive comma-separated ints")
    return values


def self_check() -> int:
    state = DATASET_SEED
    state = (state * 6364136223846793005 + 1442695040888963407) & MASK64
    bits = (state >> 40) & 0xFFFFFF
    assert bits == 0xFE6839  # deterministic first LCG draw from fixed seed
    assert percentile_nearest_rank([1.0, 2.0, 3.0, 4.0], 50) == 2.0
    assert percentile_nearest_rank([1.0, 2.0, 3.0, 4.0], 95) == 4.0
    summary = summarize_latencies([1.0, 2.0, 3.0, 4.0])
    assert summary["ops_per_sec"] == 400.0
    assert len(f"{DATASET_SEED:016x}") == 16
    print("self-check: OK")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Benchmark Axion axion-search vector indexing against LanceDB."
    )
    parser.add_argument("--n-list", type=parse_n_list, default=parse_n_list("1000,10000"))
    parser.add_argument("--dims", type=positive_int, default=32)
    parser.add_argument("--clusters", type=positive_int, default=8)
    parser.add_argument("--queries", type=positive_int, default=100)
    parser.add_argument("--k", type=positive_int, default=10)
    parser.add_argument("--vector-bench-bin", default="vector_bench")
    parser.add_argument("--skip-axion", action="store_true")
    parser.add_argument("--skip-lancedb", action="store_true")
    parser.add_argument("--json-out", default=None)
    parser.add_argument("--markdown-out", default=None)
    parser.add_argument("--self-check", action="store_true")
    args = parser.parse_args(argv)
    if args.self_check:
        return self_check()

    try:
        import numpy  # noqa: F401
        import pyarrow  # noqa: F401
        import lancedb  # noqa: F401
        lancedb_error = None
    except ImportError as exc:
        lancedb_error = f"Python modules unavailable: {exc}"

    skipped: dict[str, str] = {}
    if args.skip_lancedb:
        skipped["lancedb"] = "requested via --skip-lancedb"
    elif lancedb_error:
        skipped["lancedb"] = lancedb_error

    axion_bin = None
    if args.skip_axion:
        skipped["axion-search"] = "requested via --skip-axion"
    else:
        resolved = (
            shutil.which(args.vector_bench_bin)
            if os.sep not in args.vector_bench_bin
            else args.vector_bench_bin
        )
        if resolved and os.path.exists(resolved):
            axion_bin = resolved
        else:
            skipped["axion-search"] = f"vector_bench binary not found: {args.vector_bench_bin}"

    results: list[dict[str, Any]] = []
    if "lancedb" not in skipped or axion_bin is not None:
        import numpy as np

        for n in args.n_list:
            print(f"[vector] N={n} ...", file=sys.stderr, flush=True)
            vectors = generate_vectors_numpy(n, args.dims, args.clusters)
            queries = generate_queries_numpy(args.queries, args.dims, args.clusters)
            dataset_checksum = fnv_f32s(vectors)
            queries_checksum = fnv_f32s(queries)
            exact_sets = exact_topk_sets(vectors, queries, args.k)
            if "lancedb" not in skipped:
                results.extend(
                    run_lancedb(
                        n, args.dims, args.clusters, args.queries, args.k,
                        vectors, queries, exact_sets,
                    )["results"]
                )
            if axion_bin is not None:
                results.extend(
                    run_axion_bin(
                        axion_bin, n, args.dims, args.clusters, args.queries, args.k,
                        dataset_checksum, queries_checksum,
                    )["results"]
                )

    payload: dict[str, Any] = {
        "schema_version": 1,
        "generated_at_utc": _dt.datetime.now(_dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "environment": {
            "python": sys.version.split()[0],
            "platform": __import__("platform").platform(),
            "engines": {
                "lancedb": {
                    "mode": "embedded Python lancedb on temporary on-disk directory",
                    "version": (
                        getattr(__import__("lancedb"), "__version__", "unknown")
                        if "lancedb" not in skipped else "skipped"
                    ),
                },
                "axion-search": {
                    "mode": "release Rust binary vector_bench, in-process axion-search",
                    "binary": axion_bin,
                },
            },
        },
        "parameters": {
            "n_list": args.n_list,
            "dims": args.dims,
            "clusters": args.clusters,
            "queries": args.queries,
            "k": args.k,
            "metric": "l2",
            "dataset_seed": DATASET_SEED,
            "query_seed": QUERY_SEED,
            "ivf_nprobe": IVF_NPROBE,
            "hnsw_m": HNSW_M,
            "hnsw_ef_construction": HNSW_EF_CONSTRUCTION,
            "hnsw_ef_search": HNSW_EF_SEARCH,
            "lancedb_indexes": "flat; IVF_FLAT; IVF_PQ refine_factor=4; HNSW_SQ ef=64",
            "axion_indexes": "exact flat; IVF auto clusters nprobe=8; HNSW quantization=None",
        },
        "results": results,
        "skipped": skipped,
        "notes": [
            "Axion vector_bench is in-process Rust (axion-search) while LanceDB is in-process Python (lancedb/pyarrow); Python binding and Arrow conversion overhead is included in LanceDB per-query latency.",
            "Both engines use the same deterministic float32 clustered dataset and query set; FNV-1a-64 dataset/query checksums are cross-checked between Python and Rust before results are emitted.",
            "LanceDB IVF configs use num_partitions=ceil(sqrt(N)); LanceDB may train fewer partitions on small datasets (its k-means sample-rate behavior is logged by the library). IVF_PQ recall is measured with refine_factor=4; HNSW_SQ uses ef=64. Other tuning choices can change the latency/recall tradeoff.",
            "Axion exact/IVF/HNSW recall is measured against the exact flat VectorIndex top-k baseline; LanceDB recall is measured against an independent numpy L2 brute force. Ties/recall are compared as top-k ID sets.",
            "All measurements are sequential local wall-clock timings on a shared host and are non-authoritative; no concurrency, persistence/reopen, or filtered vector queries are benchmarked here.",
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
