#!/usr/bin/env python3
"""Benchmark Axion search features against Meilisearch on a deterministic corpus.

Covers the search features borrowed from Meilisearch: BM25 full-text search,
metadata filters, facet distributions, sorting (Meilisearch), regex (Axion),
geo radius/bounding-box filters, hybrid vector+text fusion (Axion), and
vector exact/IVF/HNSW retrieval on the same deterministic dataset. The Rust
helper is `crates/axion-search/src/bin/search_features_bench.rs` (in-process,
release build); Meilisearch is driven over its localhost REST API with stdlib
HTTP only. Servers run on ephemeral ports with temporary data dirs, no auth,
and are cleanly stopped after each workload/run.

Usage:
  python3 scripts/bench_inspirations_search.py --self-check
  python3 scripts/bench_inspirations_search.py \
      --meili-bin /tmp/opencode/insp-bench/meilisearch \
      --search-bench-bin /tmp/opencode/axion-t-searchinsp/release/search_features_bench \
      --n-list 1000,10000 --queries 100 --k 10 \
      --json-out /tmp/opencode/insp-search.json \
      --markdown-out /tmp/opencode/insp-search.md
"""

from __future__ import annotations

import argparse
import datetime as _dt
import http.client
import json
import math
import os
import platform
import shutil
import socket
import struct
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
SF_LAT = 37.7749
SF_LON = -122.4194
TEXT_QUERIES = [
    "quick brown fox",
    "vector database",
    "phoenix",
    "rare keyword",
    "alpha beta",
]


def f32(value: float) -> float:
    return struct.unpack("<f", struct.pack("<f", value))[0]


def lcg_value(state: int) -> tuple[int, float]:
    state = (state * 6364136223846793005 + 1442695040888963407) & MASK64
    bits = (state >> 40) & 0xFFFFFF
    value = f32(f32(f32(bits) / f32(1 << 24)) - f32(0.5))
    return state, value


def generate_vectors(n: int, dims: int, clusters: int) -> list[list[float]]:
    state = DATASET_SEED
    out: list[list[float]] = []
    for i in range(n):
        cluster = i % clusters
        row = [0.0] * dims
        for d in range(dims):
            state, value = lcg_value(state)
            center = 8.0 if d % clusters == cluster else 0.0
            row[d] = f32(center + value)
        out.append(row)
    return out


def generate_queries(count: int, dims: int, clusters: int) -> list[list[float]]:
    state = QUERY_SEED
    out: list[list[float]] = []
    for q in range(count):
        cluster = q % clusters
        row = [0.0] * dims
        for d in range(dims):
            state, value = lcg_value(state)
            center = 8.0 if d % clusters == cluster else 0.0
            row[d] = f32(center + f32(value * f32(2.0)))
        out.append(row)
    return out


def fnv_f32s(vectors: list[list[float]]) -> int:
    h = 0xCBF2_9CE4_8422_2325
    for vector in vectors:
        for value in vector:
            for byte in struct.pack("<f", value):
                h ^= byte
                h = (h * 0x0000_0100_0000_01B3) & MASK64
    return h


def text_for(i: int) -> str:
    text = f"alpha beta gamma delta doc{i:04d} code{(i * 17) % 1000:03d}"
    if i % 7 == 0:
        text += " quick brown fox searchable benchmark text"
    if i % 5 == 0:
        text += " vector database hybrid search"
    if i % 11 == 0:
        text += f" phoenix phoenix{i % 100:02d}"
    if i % 13 == 0:
        text += " rare keyword nebula"
    return text


def geo_for(i: int) -> tuple[float, float]:
    bases = [
        (37.7749, -122.4194),
        (40.7128, -74.0060),
        (51.5074, -0.1278),
        (35.6762, 139.6503),
    ]
    lat, lon = bases[i % len(bases)]
    dlat = (((i * 13) % 101) - 50) * 0.001
    dlon = (((i * 7) % 101) - 50) * 0.001
    return lat + dlat, lon + dlon


def generate_records(n: int, dims: int, clusters: int) -> list[dict[str, Any]]:
    vectors = generate_vectors(n, dims, clusters)
    records = []
    for i, vector in enumerate(vectors):
        lat, lon = geo_for(i)
        records.append({
            "index": i,
            "id": i,
            "axion_id": f"doc-{i:04d}",
            "vector": vector,
            "text": text_for(i),
            "lang": ["en", "fr", "de", "es"][i % 4],
            "category": i % 10,
            "price": i % 1000,
            "lat": round(lat, 6),
            "lon": round(lon, 6),
        })
    return records


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6371.0088
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = p2 - p1
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(min(1.0, max(0.0, a))))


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
            "mean": round(total_ms / len(ordered), 6),
        },
        "percentile_method": "nearest-rank",
    }


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


class HttpClient:
    def __init__(self, host: str, port: int, timeout: float = 120.0):
        self.host = host
        self.port = port
        self.timeout = timeout
        self.conn: http.client.HTTPConnection | None = None

    def close(self) -> None:
        if self.conn is not None:
            try:
                self.conn.close()
            except OSError:
                pass
            self.conn = None

    def request(
        self,
        method: str,
        path: str,
        body: Any = None,
        parse_json: bool = True,
    ) -> tuple[int, Any, float]:
        data: bytes | None = None
        headers = {"Accept": "application/json"}
        if body is not None:
            if isinstance(body, (bytes, bytearray)):
                data = bytes(body)
            else:
                data = json.dumps(body, separators=(",", ":")).encode("utf-8")
            headers["Content-Type"] = "application/json"
        last_error: Exception | None = None
        for attempt in range(2):
            try:
                if self.conn is None:
                    self.conn = http.client.HTTPConnection(
                        self.host, self.port, timeout=self.timeout
                    )
                start = time.perf_counter()
                self.conn.request(method, path, body=data, headers=headers)
                response = self.conn.getresponse()
                raw = response.read()
                elapsed_ms = (time.perf_counter() - start) * 1000.0
                status = response.status
                if response.getheader("Connection", "").lower() == "close":
                    self.close()
                break
            except (http.client.HTTPException, OSError) as exc:
                last_error = exc
                self.close()
                if attempt == 1:
                    raise
        else:  # pragma: no cover - loop always returns/raises
            raise RuntimeError(str(last_error))
        parsed: Any = raw
        if parse_json and raw:
            try:
                parsed = json.loads(raw.decode("utf-8"))
            except json.JSONDecodeError:
                parsed = raw.decode("utf-8", errors="replace")
        return status, parsed, elapsed_ms

    def json(self, method: str, path: str, body: Any = None) -> tuple[Any, float]:
        status, parsed, elapsed_ms = self.request(method, path, body)
        if status >= 400:
            raise RuntimeError(
                f"HTTP {status} {method} {path}: {str(parsed)[:500]}"
            )
        return parsed, elapsed_ms


def start_meilisearch(binary: str) -> tuple[subprocess.Popen, str, int, HttpClient, Path]:
    port = free_port()
    tmpdir = tempfile.mkdtemp(prefix="axion-bench-meili-")
    log_path = Path(tmpdir) / "meilisearch.log"
    log_file = log_path.open("wb")
    proc = subprocess.Popen(
        [
            binary,
            "--http-addr", f"127.0.0.1:{port}",
            "--db-path", os.path.join(tmpdir, "data.ms"),
            "--env", "development",
            "--no-analytics",
        ],
        stdout=log_file,
        stderr=subprocess.STDOUT,
    )
    client = HttpClient("127.0.0.1", port)
    deadline = time.time() + 60.0
    while time.time() < deadline:
        if proc.poll() is not None:
            log_file.close()
            tail = log_path.read_text(errors="replace")[-1200:] if log_path.exists() else ""
            raise RuntimeError(f"meilisearch exited early ({proc.returncode}): {tail}")
        try:
            status, _, _ = client.request("GET", "/health", parse_json=False)
            if status == 200:
                return proc, tmpdir, port, client, log_path
        except OSError:
            pass
        time.sleep(0.05)
    proc.terminate()
    log_file.close()
    raise RuntimeError(f"meilisearch did not become healthy on port {port}")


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


def wait_meili_task(client: HttpClient, task_uid: int, timeout: float = 600.0) -> dict[str, Any]:
    deadline = time.time() + timeout
    while time.time() < deadline:
        payload, _ = client.json("GET", f"/tasks/{task_uid}")
        status = payload.get("status")
        if status == "succeeded":
            return payload
        if status in ("failed", "canceled"):
            raise RuntimeError(f"meilisearch task {task_uid} {status}: {payload.get('error')}")
        time.sleep(0.002)
    raise TimeoutError(f"meilisearch task {task_uid} timed out")


def meili_submit_and_wait(client: HttpClient, method: str, path: str, body: Any) -> tuple[dict[str, Any], float]:
    response, elapsed_ms = client.json(method, path, body)
    task_uid = response["taskUid"]
    task = wait_meili_task(client, task_uid)
    return task, elapsed_ms


def run_meilisearch(
    binary: str,
    n: int,
    dims: int,
    clusters: int,
    query_count: int,
    k: int,
    batch_size: int,
    records: list[dict[str, Any]],
) -> dict[str, Any]:
    proc, tmpdir, port, client, log_path = start_meilisearch(binary)
    index_uid = "books"
    try:
        # Server version.
        version_payload, _ = client.json("GET", "/version")
        version = version_payload.get("pkgVersion", "unknown")
        create_task, create_req_ms = meili_submit_and_wait(
            client, "POST", "/indexes", {"uid": index_uid, "primaryKey": "id"}
        )
        settings = {
            "searchableAttributes": ["text"],
            "filterableAttributes": ["lang", "category", "price", "_geo"],
            "sortableAttributes": ["price"],
            "faceting": {"maxValuesPerFacet": 100},
        }
        settings_task, settings_req_ms = meili_submit_and_wait(
            client, "PATCH", f"/indexes/{index_uid}/settings", settings
        )

        # Pre-serialize document batches so ingest timing isolates HTTP + Meili indexing.
        docs_payload = [
            {
                "id": rec["id"],
                "text": rec["text"],
                "lang": rec["lang"],
                "category": rec["category"],
                "price": rec["price"],
                "_geo": {"lat": rec["lat"], "lng": rec["lon"]},
            }
            for rec in records
        ]
        batch_bodies: list[bytes] = []
        for start in range(0, n, batch_size):
            batch = docs_payload[start:start + batch_size]
            batch_bodies.append(json.dumps(batch, separators=(",", ":")).encode("utf-8"))
        payload_bytes = sum(len(body) for body in batch_bodies)

        t0 = time.perf_counter()
        for body in batch_bodies:
            response, _ = client.json(
                "POST", f"/indexes/{index_uid}/documents?primaryKey=id", body
            )
            wait_meili_task(client, response["taskUid"])
        ingest_ms = (time.perf_counter() - t0) * 1000.0

        stats, _ = client.json("GET", f"/indexes/{index_uid}/stats")
        docs_indexed_ok = stats.get("numberOfDocuments") == n
        index_size_bytes = stats.get("indexSize")

        results: list[dict[str, Any]] = []

        def record(
            config: str,
            latencies: list[float],
            counts: list[int],
            verified: bool,
            recall: float | None = None,
        ) -> None:
            summary = summarize_latencies(latencies)
            results.append({
                "n": n,
                "engine": "meilisearch",
                "config": config,
                "ingest_ms": round(ingest_ms, 4),
                "build_ms": None,
                "queries": query_count,
                "ops_per_sec": summary["ops_per_sec"],
                "latency_ms": summary["latency_ms"],
                "recall_at_k": recall,
                "result_count_avg": round(sum(counts) / len(counts), 2),
                "result_count_min": min(counts),
                "result_count_max": max(counts),
                "verified": bool(verified),
            })

        # Text search.
        latencies, counts, verified = [], [], True
        for qi in range(query_count):
            q = TEXT_QUERIES[qi % len(TEXT_QUERIES)]
            _, response, elapsed = client.request(
                "POST", f"/indexes/{index_uid}/search", {"q": q, "limit": k}
            )
            latencies.append(elapsed)
            hits = response.get("hits", [])
            counts.append(len(hits))
            ids = {hit.get("id") for hit in hits}
            if len(hits) != k or len(ids) != len(hits) or not all(
                q.lower() in str(hit.get("text", "")).lower() for hit in hits
            ):
                verified = False
        record("text_search", latencies, counts, verified)

        # Metadata filter.
        latencies, counts, verified = [], [], True
        narrow_filter = "lang = en AND price < 500"
        for _ in range(query_count):
            _, response, elapsed = client.request(
                "POST",
                f"/indexes/{index_uid}/search",
                {"q": "alpha", "filter": narrow_filter, "limit": k},
            )
            latencies.append(elapsed)
            hits = response.get("hits", [])
            counts.append(len(hits))
            if len(hits) != k or not all(
                hit.get("lang") == "en" and hit.get("price", 10**9) < 500 for hit in hits
            ):
                verified = False
        record("metadata_filter", latencies, counts, verified)

        # Facet distribution.
        expected_categories: dict[str, int] = {}
        expected_langs: dict[str, int] = {}
        for rec in records:
            expected_categories[str(rec["category"])] = expected_categories.get(str(rec["category"]), 0) + 1
            expected_langs[rec["lang"]] = expected_langs.get(rec["lang"], 0) + 1
        latencies, counts, verified = [], [], True
        for _ in range(query_count):
            _, response, elapsed = client.request(
                "POST",
                f"/indexes/{index_uid}/search",
                {"q": "", "facets": ["category", "lang"], "limit": 0},
            )
            latencies.append(elapsed)
            distribution = response.get("facetDistribution", {})
            category = distribution.get("category", {})
            lang = distribution.get("lang", {})
            counts.append(len(category) + len(lang))
            if category != expected_categories or lang != expected_langs:
                verified = False
        record("facets_terms", latencies, counts, verified)

        # Sort by metadata.
        latencies, counts, verified = [], [], True
        for _ in range(query_count):
            _, response, elapsed = client.request(
                "POST",
                f"/indexes/{index_uid}/search",
                {"q": "alpha", "sort": ["price:asc"], "limit": k},
            )
            latencies.append(elapsed)
            hits = response.get("hits", [])
            counts.append(len(hits))
            prices = [hit.get("price") for hit in hits]
            if len(hits) != k or any(
                prices[i] > prices[i + 1] for i in range(len(prices) - 1)
            ):
                verified = False
        record("sort", latencies, counts, verified)

        # Geo radius.
        latencies, counts, verified = [], [], True
        radius_filter = f"_geoRadius({SF_LAT}, {SF_LON}, 20000)"
        for _ in range(query_count):
            _, response, elapsed = client.request(
                "POST",
                f"/indexes/{index_uid}/search",
                {"q": "alpha", "filter": radius_filter, "limit": k},
            )
            latencies.append(elapsed)
            hits = response.get("hits", [])
            counts.append(len(hits))
            if len(hits) != k:
                verified = False
            for hit in hits:
                geo = hit.get("_geo", {})
                if haversine_km(SF_LAT, SF_LON, geo.get("lat", 0.0), geo.get("lng", 0.0)) > 20.0:
                    verified = False
        record("geo_radius", latencies, counts, verified)

        # Geo bounding box (Meilisearch syntax: [top-right], [bottom-left]).
        latencies, counts, verified = [], [], True
        bbox_filter = "_geoBoundingBox([37.85, -122.35], [37.70, -122.50])"
        for _ in range(query_count):
            _, response, elapsed = client.request(
                "POST",
                f"/indexes/{index_uid}/search",
                {"q": "alpha", "filter": bbox_filter, "limit": k},
            )
            latencies.append(elapsed)
            hits = response.get("hits", [])
            counts.append(len(hits))
            if len(hits) != k:
                verified = False
            for hit in hits:
                geo = hit.get("_geo", {})
                lat, lon = geo.get("lat", 0.0), geo.get("lng", 0.0)
                if not (37.70 <= lat <= 37.85 and -122.50 <= lon <= -122.35):
                    verified = False
        record("geo_bbox", latencies, counts, verified)

        return {
            "version": version,
            "ingest": {
                "n": n,
                "engine": "meilisearch",
                "ingest_ms": round(ingest_ms, 4),
                "docs_per_sec": round(n / (ingest_ms / 1000.0), 2) if ingest_ms > 0 else None,
                "batches": len(batch_bodies),
                "batch_size": batch_size,
                "payload_bytes": payload_bytes,
                "index_size_bytes": index_size_bytes,
                "setup_ms": round(create_req_ms + settings_req_ms, 4),
                "create_task_ms": create_task.get("duration"),
                "settings_task_ms": settings_task.get("duration"),
                "verified": docs_indexed_ok,
            },
            "results": results,
        }
    finally:
        stop_process(proc, client)
        shutil.rmtree(tmpdir, ignore_errors=True)


def resolve_binary(value: str) -> str | None:
    if os.sep in value:
        return value if os.path.exists(value) else None
    return shutil.which(value)


def run_axion_search_binary(
    binary: str,
    n: int,
    dims: int,
    clusters: int,
    query_count: int,
    k: int,
    expected_dataset_checksum: int,
    expected_queries_checksum: int,
) -> dict[str, Any]:
    with tempfile.TemporaryDirectory(prefix="axion-bench-search-json-") as tmpdir:
        json_path = os.path.join(tmpdir, "search_features_bench.json")
        command = [
            binary,
            "--n", str(n),
            "--dims", str(dims),
            "--clusters", str(clusters),
            "--queries", str(query_count),
            "--k", str(k),
            "--json-out", json_path,
        ]
        completed = subprocess.run(command, capture_output=True, text=True, timeout=3600)
        if completed.returncode != 0:
            raise RuntimeError(
                f"search_features_bench failed ({completed.returncode}): "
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
    ingest_ms = payload["ingest_ms"]
    rebuild_ms = payload["search_index_rebuild_ms"]
    results = []
    for row in payload["results"]:
        is_vector = row["config"].startswith("vector_")
        lat = row["latency_ms"]
        results.append({
            "n": n,
            "engine": "axion-search",
            "config": row["config"],
            "ingest_ms": round(ingest_ms, 4),
            "build_ms": round(row["build_ms"] if is_vector else rebuild_ms, 4),
            "queries": row["queries"],
            "ops_per_sec": row["ops_per_sec"],
            "latency_ms": lat,
            "recall_at_k": row["recall_at_k"],
            "result_count_avg": row["result_count_avg"],
            "result_count_min": row["result_count_min"],
            "result_count_max": row["result_count_max"],
            "verified": bool(row["verified"]),
        })
    return {
        "n": n,
        "ingest": {
            "n": n,
            "engine": "axion-search",
            "ingest_ms": round(ingest_ms, 4),
            "docs_per_sec": round(payload["docs_per_sec"], 2),
            "search_index_rebuild_ms": round(rebuild_ms, 4),
            "verified": all(r["verified"] for r in results),
        },
        "results": results,
        "parameters": payload["parameters"],
    }


def render_markdown(payload: dict[str, Any]) -> str:
    params = payload["parameters"]
    lines = [
        "# Axion Search Features vs Meilisearch",
        "",
        f"- Generated (UTC): {payload['generated_at_utc']}",
        f"- Parameters: `n_list={params['n_list']}`, `dims={params['dims']}`, "
        f"`clusters={params['clusters']}`, `queries={params['queries']}`, `k={params['k']}`",
        f"- Deterministic seeds: dataset `0x{params['dataset_seed']:016x}`, "
        f"queries `0x{params['query_seed']:016x}`; Python {payload['environment']['python']}; "
        f"platform {payload['environment']['platform']}",
        "",
        "## Ingest / Build",
        "",
        "| N | Engine | Ingest (ms) | Docs/s | Index build (ms) | Verify |",
        "| ---: | --- | ---: | ---: | ---: | --- |",
    ]
    for row in payload.get("ingest", []):
        build = row.get("search_index_rebuild_ms")
        build_text = f"{build:,.3f}" if build is not None else "n/a"
        lines.append(
            f"| {row['n']:,} | {row['engine']} | {row['ingest_ms']:,.3f} | "
            f"{row['docs_per_sec']:,.2f} | {build_text} | "
            f"{'OK' if row['verified'] else 'FAIL'} |"
        )
    lines += [
        "",
        "## Queries",
        "",
        "| N | Engine | Workload | Ops/s | p50 (ms) | p95 (ms) | p99 (ms) | Recall@k | Avg results | Verify |",
        "| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |",
    ]
    for r in payload["results"]:
        lat = r["latency_ms"]
        recall = "n/a" if r["recall_at_k"] is None else f"{r['recall_at_k']:.4f}"
        lines.append(
            f"| {r['n']:,} | {r['engine']} | {r['config']} | {r['ops_per_sec']:,.2f} | "
            f"{lat['p50']:.4f} | {lat['p95']:.4f} | {lat['p99']:.4f} | {recall} | "
            f"{r['result_count_avg']:.2f} | {'OK' if r['verified'] else 'FAIL'} |"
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


def parse_int_list(text: str) -> list[int]:
    values = [int(part.strip()) for part in text.split(",") if part.strip()]
    if not values or any(v < 1 for v in values):
        raise argparse.ArgumentTypeError("must be positive comma-separated ints")
    return values


def self_check() -> int:
    state = DATASET_SEED
    state = (state * 6364136223846793005 + 1442695040888963407) & MASK64
    bits = (state >> 40) & 0xFFFFFF
    assert bits == 0xFE6839, hex(bits)
    vectors = generate_vectors(4, 4, 2)
    queries = generate_queries(2, 4, 2)
    assert vectors[0][0] == f32(8.0 + f32(f32(f32(bits) / f32(1 << 24)) - f32(0.5)))
    assert len(vectors) == 4 and len(vectors[0]) == 4 and len(queries[0]) == 4
    assert fnv_f32s(vectors) == fnv_f32s(generate_vectors(4, 4, 2))
    assert percentile_nearest_rank([1.0, 2.0, 3.0, 4.0], 50) == 2.0
    assert percentile_nearest_rank([1.0, 2.0, 3.0, 4.0], 95) == 4.0
    assert summarize_latencies([1.0, 2.0, 3.0, 4.0])["ops_per_sec"] == 400.0
    assert text_for(11).endswith("phoenix phoenix11")
    lat, lon = geo_for(0)
    assert abs(lat - 37.7249) < 1e-9 and abs(lon + 122.4694) < 1e-9
    assert haversine_km(37.7749, -122.4194, 37.7749, -122.4194) == 0.0
    print("self-check: OK")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Benchmark axion-search features against Meilisearch."
    )
    parser.add_argument("--n-list", type=parse_int_list, default=parse_int_list("1000,10000"))
    parser.add_argument("--dims", type=positive_int, default=32)
    parser.add_argument("--clusters", type=positive_int, default=8)
    parser.add_argument("--queries", type=positive_int, default=100)
    parser.add_argument("--k", type=positive_int, default=10)
    parser.add_argument("--batch-size", type=positive_int, default=1000)
    parser.add_argument("--meili-bin", default="/tmp/opencode/insp-bench/meilisearch")
    parser.add_argument("--search-bench-bin", default="search_features_bench")
    parser.add_argument("--skip-meili", action="store_true")
    parser.add_argument("--skip-axion", action="store_true")
    parser.add_argument("--json-out", default=None)
    parser.add_argument("--markdown-out", default=None)
    parser.add_argument("--self-check", action="store_true")
    args = parser.parse_args(argv)
    if args.self_check:
        return self_check()

    skipped: dict[str, str] = {}
    meili_bin = None
    if args.skip_meili:
        skipped["meilisearch"] = "requested via --skip-meili"
    else:
        meili_bin = resolve_binary(args.meili_bin)
        if meili_bin is None:
            skipped["meilisearch"] = f"Meilisearch binary not found: {args.meili_bin}"
    axion_bin = None
    if args.skip_axion:
        skipped["axion-search"] = "requested via --skip-axion"
    else:
        axion_bin = resolve_binary(args.search_bench_bin)
        if axion_bin is None:
            skipped["axion-search"] = (
                f"search_features_bench binary not found: {args.search_bench_bin}"
            )

    if meili_bin is None and axion_bin is None:
        print("error: both engines skipped/unavailable", file=sys.stderr)
        return 2

    all_results: list[dict[str, Any]] = []
    ingest_rows: list[dict[str, Any]] = []
    engine_info: dict[str, Any] = {}
    for n in args.n_list:
        print(f"[search] N={n} ...", file=sys.stderr, flush=True)
        records = generate_records(n, args.dims, args.clusters)
        vectors = generate_vectors(n, args.dims, args.clusters)
        queries = generate_queries(args.queries, args.dims, args.clusters)
        dataset_checksum = fnv_f32s(vectors)
        query_checksum = fnv_f32s(queries)
        if axion_bin is not None:
            print(f"[search] N={n} axion-search ...", file=sys.stderr, flush=True)
            axion_run = run_axion_search_binary(
                axion_bin, n, args.dims, args.clusters, args.queries, args.k,
                dataset_checksum, query_checksum,
            )
            all_results.extend(axion_run["results"])
            ingest_rows.append(axion_run["ingest"])
            engine_info["axion-search"] = {
                "mode": "release Rust binary search_features_bench, in-process axion-search",
                "binary": axion_bin,
            }
        if meili_bin is not None:
            print(f"[search] N={n} meilisearch ...", file=sys.stderr, flush=True)
            meili_run = run_meilisearch(
                meili_bin, n, args.dims, args.clusters, args.queries, args.k,
                args.batch_size, records,
            )
            all_results.extend(meili_run["results"])
            ingest_rows.append(meili_run["ingest"])
            engine_info["meilisearch"] = {
                "mode": "native Meilisearch binary on ephemeral localhost port, REST API via stdlib http.client, temp data dir, development mode/no master key",
                "binary": meili_bin,
                "version": meili_run["version"],
            }
        print(f"[search] N={n} done", file=sys.stderr, flush=True)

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
            "dims": args.dims,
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
            "Cross-stack comparison: Axion search_features_bench is in-process Rust with no HTTP/JSON server layer; Meilisearch is a native server driven sequentially over loopback HTTP/JSON via Python stdlib http.client. Latencies include client-observed HTTP/request overhead for Meilisearch and in-process call overhead for Axion.",
            "Dataset: deterministic shared text/metadata/geo/vector fields (N docs; vector LCG cluster generator identical to vector_bench, text/geo formulas mirrored in Rust and Python). Checksums from both generators were verified equal before reporting.",
            "Meilisearch settings: searchable text, filterable lang/category/price/_geo, sortable price, maxValuesPerFacet=100; documents added in batches of batch_size with task completion awaited; index creation/settings are untimed setup except where task durations are recorded. Meilisearch index build is integrated into asynchronous document indexing; Axion reports separate in-memory upsert ingest and explicit rebuild times.",
            "Meilisearch regex is not a native full-text query feature in this benchmark, and Meilisearch has no native vector search in this setup; Axion's regex and vector exact/IVF/HNSW rows are included for feature coverage and are not paired Meilisearch timings. Meilisearch sort has no separate Axion sort API in axion-search.",
            "Latencies are sequential single-client/in-process samples, nearest-rank percentiles, on temporary local storage (/tmp, tmpfs on this host); not hardware-independent or production claims.",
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
