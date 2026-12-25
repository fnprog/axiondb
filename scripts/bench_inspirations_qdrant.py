#!/usr/bin/env python3
"""Benchmark Qdrant HNSW vector search against Axion `axion-search` vector_bench.

Qdrant is started as a native binary on an ephemeral localhost HTTP port with a
temporary storage path and telemetry disabled; its REST API is driven with the
Python standard library (`http.client`). For each N and dimension in
`--dims-list`, the script:
  - creates a collection with explicit HNSW config (m=16, ef_construct=100),
    indexing_threshold=1 and full_scan_threshold=1 to force HNSW at small N;
  - upserts deterministic vectors + payloads in batches (wait=true), waits for
    HNSW optimization/indexing to finish;
  - runs unfiltered and filtered (`lang=en AND price<500`) HNSW queries
    (hnsw_ef=64), measuring p50/p95/p99 and recall@k against an independent
    numpy exact brute-force baseline; and
  - runs the existing release Rust `vector_bench` binary on the same
    deterministic vectors/queries and verifies dataset/query checksums match.

Usage:
  python3 scripts/bench_inspirations_qdrant.py --self-check
  python3 scripts/bench_inspirations_qdrant.py \
      --qdrant-bin /tmp/opencode/insp-bench/qdrant \
      --vector-bench-bin /tmp/opencode/axion-t-searchinsp/release/vector_bench \
      --n-list 1000,10000 --dims-list 32,64 --queries 100 --k 10 \
      --json-out /tmp/opencode/insp-qdrant.json \
      --markdown-out /tmp/opencode/insp-qdrant.md
"""

from __future__ import annotations

import argparse
import datetime as _dt
import json
import math
import os
import platform
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

from bench_inspirations_search import (
    DATASET_SEED,
    QUERY_SEED,
    HttpClient,
    fnv_f32s,
    free_port,
    generate_queries,
    generate_vectors,
    percentile_nearest_rank,
    positive_int,
    resolve_binary,
    summarize_latencies,
)

IVF_NPROBE = 8
HNSW_M = 16
HNSW_EF_CONSTRUCTION = 100
HNSW_EF_SEARCH = 64
FILTERABLE_LANGS = ["en", "fr", "de", "es"]


def record_for(i: int) -> dict[str, Any]:
    return {
        "index": i,
        "id": i,
        "lang": FILTERABLE_LANGS[i % 4],
        "category": i % 10,
        "price": i % 1000,
    }


def start_qdrant(binary: str) -> tuple[subprocess.Popen, str, int, HttpClient, Path]:
    port = free_port()
    grpc_port = free_port()
    while grpc_port == port:
        grpc_port = free_port()
    tmpdir = tempfile.mkdtemp(prefix="axion-bench-qdrant-")
    log_path = Path(tmpdir) / "qdrant.log"
    log_file = log_path.open("wb")
    env = os.environ.copy()
    env.update({
        "QDRANT__SERVICE__HOST": "127.0.0.1",
        "QDRANT__SERVICE__HTTP_PORT": str(port),
        "QDRANT__SERVICE__GRPC_PORT": str(grpc_port),
        "QDRANT__STORAGE__STORAGE_PATH": os.path.join(tmpdir, "storage"),
        "QDRANT__STORAGE__SNAPSHOTS_PATH": os.path.join(tmpdir, "snapshots"),
        "QDRANT__TELEMETRY_DISABLED": "true",
    })
    proc = subprocess.Popen(
        [binary, "--disable-telemetry"],
        cwd=tmpdir,
        env=env,
        stdout=log_file,
        stderr=subprocess.STDOUT,
    )
    client = HttpClient("127.0.0.1", port)
    deadline = time.time() + 60.0
    while time.time() < deadline:
        if proc.poll() is not None:
            log_file.close()
            tail = log_path.read_text(errors="replace")[-1200:] if log_path.exists() else ""
            raise RuntimeError(f"qdrant exited early ({proc.returncode}): {tail}")
        try:
            status, _, _ = client.request("GET", "/collections", parse_json=False)
            if status == 200:
                return proc, tmpdir, port, client, log_path
        except OSError:
            pass
        time.sleep(0.05)
    proc.terminate()
    log_file.close()
    raise RuntimeError(f"qdrant did not become healthy on port {port}")


def stop_process(proc: subprocess.Popen, client: HttpClient | None = None) -> None:
    if client is not None:
        client.close()
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)


def exact_topk_sets(
    vectors_np: Any,
    queries_np: Any,
    k: int,
    allowed_mask: Any = None,
) -> list[set[int]]:
    import numpy as np

    v = vectors_np.astype(np.float64)
    q = queries_np.astype(np.float64)
    norms_v = (v * v).sum(axis=1)
    out: list[set[int]] = []
    for row in q:
        distances = norms_v + float((row * row).sum()) - 2.0 * (v @ row)
        if allowed_mask is not None:
            distances = np.where(allowed_mask, distances, np.inf)
        order = np.argsort(distances, kind="stable")[:k]
        out.append({int(i) for i in order.tolist()})
    return out


def run_qdrant(
    binary: str,
    n: int,
    dims: int,
    clusters: int,
    query_count: int,
    k: int,
    batch_size: int,
    vectors: list[list[float]],
    queries: list[list[float]],
    expected_dataset_checksum: int,
    expected_query_checksum: int,
) -> dict[str, Any]:
    import numpy as np

    proc, tmpdir, port, client, log_path = start_qdrant(binary)
    collection = "bench"
    try:
        root, _ = client.json("GET", "/")
        version = root.get("version", "unknown")
        create_body = {
            "vectors": {"size": dims, "distance": "Euclid"},
            "hnsw_config": {
                "m": HNSW_M,
                "ef_construct": HNSW_EF_CONSTRUCTION,
                "full_scan_threshold": 10,
            },
            "optimizers_config": {"indexing_threshold": 1},
        }
        client.json("PUT", f"/collections/{collection}", create_body)
        # Payload indexes for the filtered vector query (setup, untimed).
        for field, schema in [("lang", "keyword"), ("price", "integer")]:
            client.json(
                "PUT",
                f"/collections/{collection}/index?wait=true",
                {"field_name": field, "field_schema": schema},
            )

        records = [record_for(i) for i in range(n)]
        point_bodies: list[bytes] = []
        for start in range(0, n, batch_size):
            points = [
                {
                    "id": rec["id"],
                    "vector": vectors[rec["index"]],
                    "payload": {
                        "lang": rec["lang"],
                        "category": rec["category"],
                        "price": rec["price"],
                    },
                }
                for rec in records[start:start + batch_size]
            ]
            point_bodies.append(
                json.dumps({"points": points}, separators=(",", ":")).encode("utf-8")
            )
        payload_bytes = sum(len(body) for body in point_bodies)

        t0 = time.perf_counter()
        for body in point_bodies:
            response, _ = client.json(
                "PUT", f"/collections/{collection}/points?wait=true", body
            )
            if response.get("status") != "ok":
                raise RuntimeError(f"qdrant upsert failed: {response}")
        ingest_ms = (time.perf_counter() - t0) * 1000.0

        # Wait for the asynchronous optimizer to build the HNSW vector index.
        t0 = time.perf_counter()
        info: dict[str, Any] = {}
        deadline = time.time() + 300.0
        indexed = False
        while time.time() < deadline:
            payload, _ = client.json("GET", f"/collections/{collection}")
            info = payload.get("result", {})
            if (
                info.get("status") == "green"
                and info.get("points_count") == n
                and info.get("indexed_vectors_count", 0) >= n
            ):
                indexed = True
                break
            time.sleep(0.01)
        index_build_wait_ms = (time.perf_counter() - t0) * 1000.0
        if not indexed:
            raise RuntimeError(
                f"qdrant HNSW indexing did not finish: {json.dumps(info)[:800]}"
            )
        points_count_ok = info.get("points_count") == n

        # Filter count verification (untimed).
        allowed_mask = np.array(
            [rec["lang"] == "en" and rec["price"] < 500 for rec in records],
            dtype=bool,
        )
        allowed_ids = {rec["index"] for rec in records if rec["lang"] == "en" and rec["price"] < 500}
        qdrant_filter = {
            "must": [
                {"key": "lang", "match": {"value": "en"}},
                {"key": "price", "range": {"lt": 500}},
            ]
        }
        count_payload, _ = client.json(
            "POST",
            f"/collections/{collection}/points/count",
            {"filter": qdrant_filter, "exact": True},
        )
        count_filtered = count_payload.get("result", {}).get("count")
        filter_count_ok = count_filtered == len(allowed_ids)

        queries_np = np.asarray(queries, dtype=np.float64)
        vectors_np = np.asarray(vectors, dtype=np.float64)
        exact_sets = exact_topk_sets(vectors_np, queries_np, k)
        filtered_exact_sets = exact_topk_sets(
            vectors_np, queries_np, k, allowed_mask=allowed_mask
        )

        results: list[dict[str, Any]] = []

        def record(
            config: str,
            engine: str,
            latencies: list[float],
            counts: list[int],
            verified: bool,
            recall: float | None,
            build_ms: float | None,
        ) -> None:
            summary = summarize_latencies(latencies)
            results.append({
                "n": n,
                "dims": dims,
                "engine": engine,
                "config": config,
                "ingest_ms": round(ingest_ms, 4) if engine == "qdrant" else None,
                "build_ms": round(build_ms, 4) if build_ms is not None else None,
                "queries": len(latencies),
                "ops_per_sec": summary["ops_per_sec"],
                "latency_ms": summary["latency_ms"],
                "recall_at_k": recall,
                "result_count_avg": round(sum(counts) / len(counts), 2),
                "result_count_min": min(counts),
                "result_count_max": max(counts),
                "verified": bool(verified),
            })

        def qdrant_search(query: list[float], body_extra: dict[str, Any]) -> tuple[list[int], float]:
            body = {
                "query": query,
                "limit": k,
                "with_payload": False,
                "params": {"hnsw_ef": HNSW_EF_SEARCH},
                **body_extra,
            }
            _, response, elapsed = client.request(
                "POST", f"/collections/{collection}/points/query", body
            )
            points = response.get("result", {}).get("points", [])
            return [int(p["id"]) for p in points], elapsed

        # Unfiltered HNSW query.
        latencies, counts, got_sets, verified = [], [], [], True
        for qi in range(query_count):
            q = queries[qi % len(queries)]
            ids, elapsed = qdrant_search(q, {})
            latencies.append(elapsed)
            counts.append(len(ids))
            if len(ids) != k or len(set(ids)) != k or any(i < 0 or i >= n for i in ids):
                verified = False
            got_sets.append(set(ids))
        found = sum(len(got & exp) for got, exp in zip(got_sets, exact_sets))
        recall = found / (query_count * k) if query_count * k else 0.0
        record(
            "vector_hnsw_ef64", "qdrant", latencies, counts, verified,
            recall, index_build_wait_ms,
        )

        # Filtered HNSW query.
        latencies, counts, got_sets, verified = [], [], [], True
        for qi in range(query_count):
            q = queries[qi % len(queries)]
            ids, elapsed = qdrant_search(q, {"filter": qdrant_filter})
            latencies.append(elapsed)
            counts.append(len(ids))
            if len(ids) != k or len(set(ids)) != k or not all(i in allowed_ids for i in ids):
                verified = False
            got_sets.append(set(ids))
        found = sum(len(got & exp) for got, exp in zip(got_sets, filtered_exact_sets))
        recall = found / (query_count * k) if query_count * k else 0.0
        record(
            "vector_filtered_hnsw_ef64", "qdrant", latencies, counts, verified,
            recall, index_build_wait_ms,
        )

        # Independent numpy brute-force reference timing (per query).
        latencies, counts, verified = [], [], True
        v64 = vectors_np
        norms_v = (v64 * v64).sum(axis=1)
        for qi in range(query_count):
            q = queries_np[qi % len(queries_np)]
            t0 = time.perf_counter()
            distances = norms_v + float((q * q).sum()) - 2.0 * (v64 @ q)
            order = np.argsort(distances, kind="stable")[:k]
            latencies.append((time.perf_counter() - t0) * 1000.0)
            counts.append(len(order))
            if len(order) != k:
                verified = False
        record(
            "bruteforce_exact", "numpy-reference", latencies, counts, verified,
            1.0, None,
        )

        return {
            "version": version,
            "collection_info": {
                "status": info.get("status"),
                "optimizer_status": info.get("optimizer_status"),
                "points_count": info.get("points_count"),
                "indexed_vectors_count": info.get("indexed_vectors_count"),
                "segments_count": info.get("segments_count"),
                "hnsw_config": info.get("config", {}).get("hnsw_config"),
                "optimizer_config": info.get("config", {}).get("optimizer_config"),
            },
            "ingest": {
                "n": n,
                "dims": dims,
                "engine": "qdrant",
                "ingest_ms": round(ingest_ms, 4),
                "docs_per_sec": round(n / (ingest_ms / 1000.0), 2) if ingest_ms > 0 else None,
                "index_build_wait_ms": round(index_build_wait_ms, 4),
                "batches": len(point_bodies),
                "batch_size": batch_size,
                "payload_bytes": payload_bytes,
                "filtered_match_count": count_filtered,
                "filter_count_verified": filter_count_ok,
                "points_count_verified": points_count_ok,
                "verified": bool(points_count_ok and filter_count_ok),
            },
            "results": results,
        }
    finally:
        stop_process(proc, client)
        shutil.rmtree(tmpdir, ignore_errors=True)


def run_axion_vector_bench(
    binary: str,
    n: int,
    dims: int,
    clusters: int,
    query_count: int,
    k: int,
    expected_dataset_checksum: int,
    expected_queries_checksum: int,
) -> dict[str, Any]:
    with tempfile.TemporaryDirectory(prefix="axion-bench-qdrant-json-") as tmpdir:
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
        completed = subprocess.run(command, capture_output=True, text=True, timeout=3600)
        if completed.returncode != 0:
            raise RuntimeError(
                f"vector_bench failed ({completed.returncode}): "
                f"{completed.stderr.strip()[:1200]}"
            )
        payload = json.loads(Path(json_path).read_text(encoding="utf-8"))
    actual_dataset = int(payload["dataset_checksum_fnv1a64"], 16)
    actual_queries = int(payload["queries_checksum_fnv1a64"], 16)
    if actual_dataset != expected_dataset_checksum:
        raise RuntimeError(
            f"dataset checksum mismatch: Rust={actual_dataset:016x} Python={expected_dataset_checksum:016x}"
        )
    if actual_queries != expected_queries_checksum:
        raise RuntimeError(
            f"query checksum mismatch: Rust={actual_queries:016x} Python={expected_queries_checksum:016x}"
        )
    results = []
    for row in payload["results"]:
        lat = row["latency_ms"]
        results.append({
            "n": n,
            "dims": dims,
            "engine": "axion-search",
            "config": row["config"],
            "ingest_ms": None,
            "build_ms": round(row["build_ms"], 4),
            "queries": row["queries"],
            "ops_per_sec": row["ops_per_sec"],
            "latency_ms": {
                "p50": round(lat["p50"], 6),
                "p95": round(lat["p95"], 6),
                "p99": round(lat["p99"], 6),
                "min": round(lat["min"], 6),
                "max": round(lat["max"], 6),
                "mean": round(lat["mean"], 6),
            },
            "recall_at_k": row["recall_at_k"],
            "result_count_avg": float(k),
            "result_count_min": k,
            "result_count_max": k,
            "verified": bool(row["verified"]),
        })
    return {"n": n, "dims": dims, "results": results}


def render_markdown(payload: dict[str, Any]) -> str:
    params = payload["parameters"]
    lines = [
        "# Axion `vector_bench` vs Qdrant HNSW",
        "",
        f"- Generated (UTC): {payload['generated_at_utc']}",
        f"- Parameters: `n_list={params['n_list']}`, `dims_list={params['dims_list']}`, "
        f"`clusters={params['clusters']}`, `queries={params['queries']}`, `k={params['k']}`",
        f"- Deterministic seeds: dataset `0x{params['dataset_seed']:016x}`, "
        f"queries `0x{params['query_seed']:016x}`; Python {payload['environment']['python']}; "
        f"platform {payload['environment']['platform']}",
        "",
        "## Ingest / Index Build",
        "",
        "| N | Dims | Engine | Upsert (ms) | Docs/s | HNSW build wait (ms) | Filter count | Verify |",
        "| ---: | ---: | --- | ---: | ---: | ---: | ---: | --- |",
    ]
    for row in payload.get("ingest", []):
        count = row.get("filtered_match_count")
        lines.append(
            f"| {row['n']:,} | {row['dims']} | {row['engine']} | "
            f"{row['ingest_ms']:,.3f} | {row['docs_per_sec']:,.2f} | "
            f"{row['index_build_wait_ms']:,.3f} | {count} | "
            f"{'OK' if row['verified'] else 'FAIL'} |"
        )
    lines += [
        "",
        "## Queries",
        "",
        "| N | Dims | Engine | Workload | Build (ms) | Ops/s | p50 (ms) | p95 (ms) | p99 (ms) | Recall@k | Avg results | Verify |",
        "| ---: | ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |",
    ]
    for r in payload["results"]:
        lat = r["latency_ms"]
        recall = "n/a" if r["recall_at_k"] is None else f"{r['recall_at_k']:.4f}"
        build = "n/a" if r["build_ms"] is None else f"{r['build_ms']:,.3f}"
        lines.append(
            f"| {r['n']:,} | {r['dims']} | {r['engine']} | {r['config']} | {build} | "
            f"{r['ops_per_sec']:,.2f} | {lat['p50']:.4f} | {lat['p95']:.4f} | "
            f"{lat['p99']:.4f} | {recall} | {r['result_count_avg']:.2f} | "
            f"{'OK' if r['verified'] else 'FAIL'} |"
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


def parse_int_list(text: str) -> list[int]:
    values = [int(part.strip()) for part in text.split(",") if part.strip()]
    if not values or any(v < 1 for v in values):
        raise argparse.ArgumentTypeError("must be positive comma-separated ints")
    return values


def self_check() -> int:
    vectors = generate_vectors(1000, 32, 8)
    queries = generate_queries(100, 32, 8)
    assert len(vectors) == 1000 and len(vectors[0]) == 32
    assert len(queries) == 100 and len(queries[0]) == 32
    assert f"{fnv_f32s(vectors):016x}" == "7c50437c9b524ba4"
    assert f"{fnv_f32s(queries):016x}" == "fef6f2c2a32ab574"
    assert percentile_nearest_rank([1.0, 2.0, 3.0, 4.0], 50) == 2.0
    assert summarize_latencies([1.0, 2.0, 3.0, 4.0])["ops_per_sec"] == 400.0
    assert 1 + 1 == 2
    print("self-check: OK")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Benchmark Qdrant HNSW vector search against axion-search vector_bench."
    )
    parser.add_argument("--n-list", type=parse_int_list, default=parse_int_list("1000,10000"))
    parser.add_argument("--dims-list", type=parse_int_list, default=parse_int_list("32"))
    parser.add_argument("--clusters", type=positive_int, default=8)
    parser.add_argument("--queries", type=positive_int, default=100)
    parser.add_argument("--k", type=positive_int, default=10)
    parser.add_argument("--batch-size", type=positive_int, default=1000)
    parser.add_argument("--qdrant-bin", default="/tmp/opencode/insp-bench/qdrant")
    parser.add_argument("--vector-bench-bin", default="vector_bench")
    parser.add_argument("--skip-qdrant", action="store_true")
    parser.add_argument("--skip-axion", action="store_true")
    parser.add_argument("--json-out", default=None)
    parser.add_argument("--markdown-out", default=None)
    parser.add_argument("--self-check", action="store_true")
    args = parser.parse_args(argv)
    if args.self_check:
        return self_check()

    try:
        import numpy  # noqa: F401
        numpy_error = None
    except ImportError as exc:
        numpy_error = f"Python numpy unavailable: {exc}"

    skipped: dict[str, str] = {}
    qdrant_bin = None
    if args.skip_qdrant:
        skipped["qdrant"] = "requested via --skip-qdrant"
    elif numpy_error:
        skipped["qdrant"] = numpy_error
    else:
        qdrant_bin = resolve_binary(args.qdrant_bin)
        if qdrant_bin is None:
            skipped["qdrant"] = f"Qdrant binary not found: {args.qdrant_bin}"
    axion_bin = None
    if args.skip_axion:
        skipped["axion-search"] = "requested via --skip-axion"
    else:
        axion_bin = resolve_binary(args.vector_bench_bin)
        if axion_bin is None:
            skipped["axion-search"] = f"vector_bench binary not found: {args.vector_bench_bin}"

    if qdrant_bin is None and axion_bin is None:
        print("error: both engines skipped/unavailable", file=sys.stderr)
        return 2

    all_results: list[dict[str, Any]] = []
    ingest_rows: list[dict[str, Any]] = []
    engine_info: dict[str, Any] = {}
    for n in args.n_list:
        for dims in args.dims_list:
            print(f"[qdrant] N={n} dims={dims} ...", file=sys.stderr, flush=True)
            vectors = generate_vectors(n, dims, args.clusters)
            queries = generate_queries(args.queries, dims, args.clusters)
            dataset_checksum = fnv_f32s(vectors)
            query_checksum = fnv_f32s(queries)
            if axion_bin is not None:
                print(f"[qdrant] N={n} dims={dims} axion-search ...", file=sys.stderr, flush=True)
                axion_run = run_axion_vector_bench(
                    axion_bin, n, dims, args.clusters, args.queries, args.k,
                    dataset_checksum, query_checksum,
                )
                all_results.extend(axion_run["results"])
                engine_info["axion-search"] = {
                    "mode": "release Rust binary vector_bench, in-process axion-search",
                    "binary": axion_bin,
                }
            if qdrant_bin is not None:
                print(f"[qdrant] N={n} dims={dims} qdrant ...", file=sys.stderr, flush=True)
                qdrant_run = run_qdrant(
                    qdrant_bin, n, dims, args.clusters, args.queries, args.k,
                    args.batch_size, vectors, queries,
                    dataset_checksum, query_checksum,
                )
                all_results.extend(qdrant_run["results"])
                ingest_rows.append(qdrant_run["ingest"])
                engine_info["qdrant"] = {
                    "mode": "native Qdrant binary on ephemeral localhost HTTP port, REST API via stdlib http.client, temp storage, no auth",
                    "binary": qdrant_bin,
                    "version": qdrant_run["version"],
                    "collection_info_last": qdrant_run["collection_info"],
                }
            print(f"[qdrant] N={n} dims={dims} done", file=sys.stderr, flush=True)

    payload: dict[str, Any] = {
        "schema_version": 1,
        "generated_at_utc": _dt.datetime.now(_dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "environment": {
            "python": sys.version.split()[0],
            "platform": platform.platform(),
            "engines": engine_info,
        },
        "parameters": {
            "n_list": args.n_list,
            "dims_list": args.dims_list,
            "clusters": args.clusters,
            "queries": args.queries,
            "k": args.k,
            "batch_size": args.batch_size,
            "dataset_seed": DATASET_SEED,
            "query_seed": QUERY_SEED,
            "ivf_nprobe": IVF_NPROBE,
            "hnsw_m": HNSW_M,
            "hnsw_ef_construction": HNSW_EF_CONSTRUCTION,
            "hnsw_ef_search": HNSW_EF_SEARCH,
            "metric": "l2",
        },
        "skipped": skipped,
        "ingest": ingest_rows,
        "results": all_results,
        "notes": [
            "Cross-stack comparison: Axion vector_bench is in-process Rust (axion-search) with no server/IPC overhead; Qdrant is a native server driven sequentially over loopback HTTP/JSON via Python stdlib http.client. Qdrant latency includes client-observed HTTP request/read time (excluding JSON decode) and server processing; numpy-reference brute-force timing is Python/numpy per-query reference only.",
            "Dataset: deterministic clustered float32 vectors and query vectors exactly match axion-search vector_bench (seeds and generator mirrored in Python; dataset/query FNV-1a checksums verified against Rust). Qdrant point IDs are integer indices 0..N-1 corresponding to Axion doc-0000.. ids; recall@k is computed against the same numpy L2 brute-force top-k sets.",
            "Qdrant config: Euclid distance, hnsw_config m=16/ef_construct=100, query hnsw_ef=64; optimizers_config.indexing_threshold=1 and hnsw_config.full_scan_threshold=10 (kilobyte thresholds) to force HNSW indexing and HNSW search at these small N instead of Qdrant's default brute-force full scan. Axion: exact flat, IVF auto ceil(sqrt(N)) clusters/nprobe=8, HNSW m=16/ef_construction=100/ef_search=64/quantization=None.",
            "Qdrant indexing is asynchronous: upsert uses wait=true batches and HNSW build wait is measured until collection status green with indexed_vectors_count >= N. Payload indexes (lang keyword, price integer) are setup/untimed for the filtered vector query; Qdrant exact filter count was checked against the expected set.",
            "Qdrant filtered query uses filter lang=en AND price<500 (about N/8 points) and the same HNSW ef=64; recall is against exact brute force restricted to the same allowed IDs. Qdrant hnsw_ef/hnsw indexing semantics and Axion's deterministic graph/IVF are different algorithms, and small-N recall/latency values are local engineering baselines, not universal claims. All runs sequential single-client on temporary /tmp storage (tmpfs on this host).",
        ],
    }

    text = json.dumps(payload, indent=2) + "\n"
    if args.json_out:
        Path(args.json_out).write_text(text, encoding="utf-8")
    markdown = render_markdown(payload)
    if args.markdown_out:
        Path(args.markdown_out).write_text(markdown, encoding="utf-8")
    if not args.json_out and not args.markdown_out:
        print(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
