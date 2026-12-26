---
title: Analytics, hybrid & lakehouse
description: Columnar execution, HybridTable row/columnar/cold routing, the object-store lakehouse, Parquet and optional DataFusion integration.
---

AxionDB's analytical pieces are optional crates and feature gates layered over the same
authoritative row engine. Nothing in the default embedded build pulls in Arrow or DataFusion.

## Columnar engine (`axion-columnar`)

- Arrow-layout column buffers (`NullBitmap`, `ColumnBatch`) with deterministic projection,
  3-valued filter predicates, scalar expressions, sort/top-K, typed hash aggregation and
  equi-join execution over bitmaps.
- `.axcol` segment format with projection pushdown and per-column zone maps.
- A feature-gated `axion-arrow` bridge adds Apache Arrow `RecordBatch` helpers and a std-only
  deterministic Arrow IPC stream writer used by HTTP/analytics endpoints.

## HybridTable (`axion-hybrid`)

`HybridTable` keeps an authoritative `TableEngine` row store hot and maintains checksummed
`.axcol` **v2** materialized projections as a sidecar with atomic manifests (manifest v3
persists row-group stats):

- projection and filter pushdown, vectorized aggregates/top-K, row-group stats/pruning and
  late materialization;
- explicit refresh, incremental ordered-append delta segments and compaction heuristics,
  `RefreshPolicy::auto()` / optional background materializer;
- manifest freshness tracking (`history_seq`, schema, row count, built-at ticks); stale,
  missing or corrupt projections fall back to the row engine and self-heal when policy allows;
- independent row oracle checks and benchmarks;
- facade features `hybrid` / `hybrid-lakehouse` route eligible **single-table SQL SELECTs**
  across row, columnar and cold paths with source/fallback reporting. The same router is wired
  into PGWire, SQL HTTP and the analytics listener when the process profile includes `hybrid`.

**Limits:** hybrid SQL routing is deliberately conservative (eligible single-table query
shapes with fallback to rows). Broad planner/DataFusion integration, every join/aggregate shape
across tiers and full automatic materializer scheduling are still roadmap work. The warm/cold
claim is "checksummed deterministic projection with fallback", not "eventually consistent
analytics warehouse".

## Lakehouse cold tier (`axion-lakehouse`)

A std-only local/HTTP object-store lakehouse provides:

- memory / `OsEnv` / `SimEnv` stores and an HTTP object store with CAS + range reads;
- append-only columnar segments, versioned manifests, branches, tags and time travel, additive
  schema evolution, filter/projection/aggregate scans;
- std-only AWS SigV4 signing, retrying/redirect-resigning HTTP object store with S3 multipart
  uploads;
- cold-tier integration in `HybridTable` (feature `lakehouse`): refresh/diff-apply, schema
  evolution, checksum/tamper checks, bounded segment cache, retention/GC dry-run/prune, cold
  status/verify and historical snapshot reads.

Optional features on `axion-lakehouse`:

- `http-transport` — plain HTTP/1.1 TCP transport (`std::net`)
- `http-tls` — rustls HTTPS support (implies `http-transport`)

**Limits:** remote HTTP lakehouse transport/TLS are off-by-default features; lakehouse serving
beyond the hybrid SQL subset remains separate/in progress; real object-store production usage
was not validated against every cloud provider. See
[`docs/lakehouse.md`](https://github.com/fnprog/axiondb/blob/main/docs/lakehouse.md) and
[`docs/hybrid-table.md`](https://github.com/fnprog/axiondb/blob/main/docs/hybrid-table.md).

## Parquet & DataFusion (optional)

`axion-arrow` is feature-gated and never enters kernel traits:

- `--features arrow` — Apache Arrow interop helpers/tests.
- `--features parquet` (implies `arrow`) — flat-scalar Parquet export/import with SNAPPY or
  uncompressed pages, row-group statistics and metadata.
- `--features datafusion` — `LakehouseTableProvider` with projection/filter/limit pushdown.

```sh
# tests
cargo test -p axion-arrow --features arrow
cargo test -p axion-arrow --features parquet
cargo test -p axion-arrow --features datafusion
cargo test -p axion-lakehouse --features http-transport
cargo test -p axion-lakehouse --features http-tls

# CLI lakehouse commands are only built when the matching features are enabled
cargo run -p axion-cli --features lakehouse-parquet,lakehouse-datafusion -- \
  lakehouse --help
```

**Limits:** Parquet support is a flat-scalar subset; DataFusion is an optional provider, not
the default planner/executor; default builds remain dependency-free.

## Read-only analytics HTTP listener

When the process profile includes `analytics` and `--analytics-addr <host:port>` is configured,
`axion serve` exposes a read-only analytics HTTP listener:

- strict single-statement read-only SQL gate (`SELECT`/`WITH`/`SHOW`/`EXPLAIN`), rejecting
  mutating/DDL keywords, multi-statement text and unterminated literals;
- `POST /query` JSON rows, `POST /query-arrow` (and `/adbc`) deterministic Arrow IPC streams,
  `GET /metadata`, public `GET /health`;
- routes hybrid warm/cold when profile includes `hybrid`;
- **TLS-only when `tls_cert`/`tls_key` are configured** and **no bound query parameters** on
  this listener (programmatic callers can use `AnalyticsHttpConfig::with_tls_config`).
  Non-loopback binds require an analytics token or TLS; otherwise bind to loopback/private
  networks or front it with TLS.

## Running it

```sh
# analytics listener alongside the main server
cargo run -p axion-cli -- serve --profile server,analytics,hybrid \
  --addr 127.0.0.1:5432 --data-dir ./axion_data \
  --analytics-addr 127.0.0.1:8081
```

The process always needs the selected capabilities compiled into the binary; requesting an
uncompiled capability fails closed before bind. See
[Compiler, manifest & advisor](../compiler/) for `.axion` layout/projection descriptors and the
[CLI reference](../../reference/cli/) for command names.
