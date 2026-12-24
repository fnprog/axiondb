# Lakehouse Tier (`axion-lakehouse`)

`axion-lakehouse` is a std-only local object-store columnar lakehouse layer. It keeps table state
in immutable versioned manifests and append-only columnar segments, so branches, tags, and time
travel are cheap pointer/lineage operations over immutable objects.

## Object store contract

`ObjectStore` exposes `put`, `put_if_absent`, versioned `cas(key, expected, data)`, `get`,
`get_range`, `head`, `list(prefix)`, and `delete`. `MemoryObjectStore` is an in-memory sorted map;
`LocalObjectStore` stores objects in a directory through `axion-hal::OsEnv`; `EnvObjectStore`
wraps any `Environment`, including `SimEnv` for crash-ish deterministic tests (committed writes
are `sync_all`ed and survive `SimEnv::crash`).

Object payloads are wrapped with an 8-byte monotonic version header. Local/Env writes stage via a
`.tmp/` object, `sync_all`, then `rename_file` into place.

## Layout

```
tables/<table>/next_id              CAS-allocated id/epoch counter
tables/<table>/manifests/<id>.mf    immutable versioned manifest (+ parent lineage)
tables/<table>/data/<id>.seg        immutable CRC32C columnar append segment
tables/<table>/indexes/<id>.idx     immutable index-epoch key bounds metadata
tables/<table>/refs/heads/<branch>  mutable branch head (CAS updated)
tables/<table>/refs/tags/<tag>      immutable tag -> snapshot id
```

Manifest includes schema (`ColumnSpec`), primary key name, ordered segment refs (kind Insert /
Upsert / Delete, epoch, row count, min/max key), and index refs. Commit flow: load head manifest,
validate rows, allocate epoch id, write immutable data + index + manifest objects, then CAS the
branch ref to the new manifest id. CAS conflicts reload the head and retry (up to 64 attempts).

## Query and evolution

`scan_rows` merges segments in order: insert/upsert replaces by encoded primary key, delete removes
it; output is primary-key sorted. `scan_batch` builds a `ColumnBatch` and applies
`axion_columnar::FilterExpr` plus optional projection; `aggregate` runs `axion_columnar::AggFunc`
over the filtered batch. `add_column` extends manifest schema; older segments fill missing columns
with the column default or `NULL`.

## Limitations / design-only hooks

- No external Parquet/Arrow/DataFusion dependency is allowed in the kernel. A future `ParquetHook`
  can encode a manifest schema + segment batch to Parquet and register partition metadata in the
  index epoch; the current format is deterministic and self-describing instead.
- No compaction yet; each mutation appends a segment. Deleting all rows leaves tombstones in the
  segment log. Future compaction can rewrite old epochs into a new immutable epoch.
- No cross-process lock; single-writer CAS on branch refs is enforced against the store's current
  object version. Multi-writer deployment needs a store backend with atomic CAS.

## Parquet export/import (`axion-arrow` feature `parquet`)

The std-only kernel stays dependency-free. Parquet support lives in `axion-arrow` behind the
off-by-default `parquet` feature (it enables the `arrow` feature and the optional `parquet` 60
crate with `default-features = false, features = ["arrow", "snap"]`, plus `bytes`).

```rust
use axion_arrow::{export_lakehouse_parquet, import_lakehouse_parquet};
use axion_arrow::{ParquetExportOptions, ParquetImportOptions};
use axion_lakehouse::TableRef;

let bytes = export_lakehouse_parquet(&mut lakehouse, "events", &TableRef::main(), &ParquetExportOptions::default())?;
let manifest_id = import_lakehouse_parquet(&mut lakehouse, "events_copy", "main", &bytes, &ParquetImportOptions::default())?;
```

- Schema mapping: `Int -> Int64`, `Float -> Float64`, `Bool -> Boolean`, `Text -> Utf8`,
  `Blob -> Binary`, `Date -> Date32`, `Timestamp -> Timestamp(Microsecond, None)`. Nullability is
  preserved on export and restored on import; unsupported Arrow types are rejected explicitly.
- Writer options: SNAPPY (default) or UNCOMPRESSED pages, configurable row-group row count,
  row-group column-chunk statistics (`EnabledStatistics::Chunk`) or none, and extra key-value
  metadata. The footer always records `axion.format_version=1`; lakehouse export adds
  `axion.primary_key` and preserves arbitrary caller metadata.
- `export_table_engine_parquet` exports Axion `TableEngine` tables via `TableColumnarExport`;
  `export_column_batch_parquet` / `export_record_batch_parquet` cover raw batches.
- Import: `import_lakehouse_parquet` creates a table on `main` when absent (using
  `axion.primary_key` metadata or `ParquetImportOptions::primary_key`) or maps columns by name
  onto an existing manifest schema (missing columns use the column default or NULL). Append
  rejects duplicate keys; `ParquetImportMode::Upsert` replaces by primary key. Corrupt input,
  type mismatches, missing primary keys, non-nullable missing columns, and zero-sized row groups
  return typed `ParquetConnectorError`s. Empty Parquet files with a valid schema are supported.
- Limitations: flat scalar columns only (no nested/list/map/struct), no encryption, no dictionary
  filter pruning, and no logical-type aliases beyond the listed Arrow types (for example
  `Timestamp` with timezone or millisecond units is rejected). Export materializes the snapshot
  rows before writing.

## DataFusion integration (`axion-arrow` feature `datafusion`)

`register_lakehouse_table(&ctx, "events", lakehouse, "events", TableRef::main())` wraps a
lakehouse branch/tag/snapshot in `LakehouseTableProvider` implementing DataFusion's
`TableProvider`. The provider exposes the manifest Arrow schema with preserved nullability and
supports:

- Projection pushdown: only projected columns are materialized through
  `Lakehouse::scan_batch`.
- Filter pushdown (classified as `Inexact` so DataFusion always re-checks): comparisons
  (`=`, `!=`, `<`, `<=`, `>`, `>=`) between a column and a scalar literal, `IS NULL` /
  `IS NOT NULL`, and `AND` / `OR` / `NOT` trees over those predicates. Unsupported expressions
  are left to DataFusion.
- Limit pushdown (applied after filters) and snapshot time travel via `TableRef::{Branch,Tag,Snapshot}`.

`query_lakehouse_sql` / `query_lakehouse_sql_sync` register one table and return typed columns
and rows (`LakehouseQueryResult`). The provider holds the lakehouse behind a mutex; scans are
single-writer snapshots. The `datafusion` feature also pulls the optional `async-trait` and
`tokio` (current-thread runtime helper) crates; neither is enabled by default.

## Remote HTTP / S3-compatible object store (`axion-lakehouse`)

`HttpObjectStore<T: HttpTransport>` maps `ObjectStore` operations to HTTP requests over an
injectable transport and `RequestSigner` hook:

- `PUT` with `If-None-Match: *` / `If-Match: "<version>"`, `GET` with `Range`,
  `HEAD`, `DELETE`, and list requests `GET <prefix>/?list=1&prefix=...` returning tab-separated
  `key\tversion\tsize` lines. Responses carry `x-axion-version` (and
  `x-axion-actual-version` on conflicts). Keys are percent-encoded in paths and validated
  against control characters.
- `MockHttpTransport` is a deterministic in-process server backing the whole contract and the
  lakehouse table layer in tests. `HttpObjectStore::with_signer` runs a `RequestSigner` over the
  fully-built request before every send.
- S3 signing hook: implement `RequestSigner::sign` with AWS SigV4 using the request method,
  percent-encoded path, sorted query string, canonical headers (`host`, `x-amz-date`,
  `x-amz-content-sha256`), and body hash. The adapter's conditional headers (`If-Match`,
  `If-None-Match`) and `Range` requests are already populated when the signer runs. Real S3
  ignores the custom `x-axion-version` header; a production signer/transport should map object
  versioning/ETags onto that header or use bucket version IDs. No TLS or SigV4 implementation
  is bundled.
- `http-transport` optional feature adds plain-HTTP/1.1 `TcpHttpTransport` using `std::net`
  (no TLS, no auth, assumes `Content-Length`/connection-close responses and no chunked
  transfer encoding); it is off by default and only lives in this edge crate.

## CLI (`axion` features `lakehouse`, `lakehouse-parquet`, `lakehouse-datafusion`)

`axion-cli` keeps default builds unchanged; enable features to add lakehouse commands:

```bash
cargo run -p axion-cli --features lakehouse-parquet -- lakehouse export-parquet \
  --store-dir ./lake --table events --out events.parquet \
  --compression snappy --row-group-rows 1000 --metadata owner=team

cargo run -p axion-cli --features lakehouse-parquet -- lakehouse import-parquet \
  --store-dir ./lake --table events --in events.parquet --mode upsert

cargo run -p axion-cli --features lakehouse-datafusion -- lakehouse query \
  --store-dir ./lake --table events --branch main \
  --sql "SELECT region, SUM(amount) AS total FROM events GROUP BY region ORDER BY region"
```

All commands take `--store-dir`, `--table`, and optional `--branch` / `--tag` / `--snapshot`;
query prints tab-separated headers/rows with `NULL` for nulls.
