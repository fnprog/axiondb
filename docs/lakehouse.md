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
tables/<table>/data/<id>.seg        immutable CRC32C columnar append segment (v1 or v2)
tables/<table>/indexes/<id>.idx     immutable index-epoch key bounds metadata
tables/<table>/refs/heads/<branch>  mutable branch head (CAS updated)
tables/<table>/refs/tags/<tag>      immutable tag -> snapshot id
```

Manifest (magic `AXLM`, v2; v1 legacy manifests decode with no segment stats) includes schema
(`ColumnSpec`), primary key name, ordered segment refs (kind Insert / Upsert / Delete, epoch, row
count, min/max key, and an optional CRC-verified `SegmentStatsSummary`), and index refs. Stats
summaries persist per-row-group min/max/null counts + chunk byte lengths in the manifest so stats
are available without opening every segment; decode validates summary shape/types/row-count sums,
and scans cross-check the summary against the authoritative segment header stats (mismatch ->
`Corrupt`). Commit flow: load head manifest, validate rows, allocate epoch id, write immutable
data + index + manifest objects, then CAS the branch ref to the new manifest id. CAS conflicts
reload the head and retry (up to 64 attempts).

## Segment format and persisted row-group statistics

Segments are immutable CRC32C-framed objects (magic `AXLS`) decoded deterministically. Version 1
(old format) stores a whole-segment columnar batch (`num_rows`, schema, per-column payloads).
Version 2 is emitted by `encode_segment` / `encode_segment_with_row_group_rows` and splits rows
into deterministic row groups (default `DEFAULT_SEGMENT_ROW_GROUP_ROWS = 1024` rows):

- header: magic, version `2`, `num_rows`, schema, `num_row_groups`, per-group row counts;
- directory: for every `(row group, column)`, relative chunk offset and byte length (contiguous,
  validated against the object end);
- persisted stats: for every `(row group, column)`, `null_count`, optional typed `min`/`max`
  values, plus chunk byte length exposed as `ColumnStats::byte_len`;
- chunk payloads: per row group, per column (`encode_column` payload), then trailing CRC32C.

`SegmentReader::open(bytes)` verifies the CRC and parses header/directory/stats without decoding
column data; `segment_stats(bytes)` returns `SegmentStats { version, num_rows, schema,
row_groups: Option<Vec<RowGroupStats>> }` (`None` for legacy v1). `SegmentReader` exposes
`row_group_count`/`row_group_row_count`, `decode_row_group_projected` (late materialization /
page-level reads), and `decode_all`/`decode_all_projected`. Persisted stats are validated
fail-closed at open: `null_count <= row_count`, non-null groups require typed non-null `min`/`max`
with `min <= max`, all-null groups require absent bounds, and directory offsets must be
contiguous/in-bounds with no trailing bytes. Full decoded columns are also cross-checked against
persisted stats and return `Corrupt` on mismatch. Legacy v1 segments remain readable and return
`row_groups: None`; no existing v1 bytes are rewritten unless the table is rebuilt/compacted.

## Query, pushdown, and evolution

`scan_rows` merges segments in order: insert/upsert replaces by encoded primary key, delete removes
it; output is primary-key sorted. `scan_batch` now executes the **pushdown scan** rather than
materializing all rows:

- `scan_batch_with_stats(table, ref, filter, projection, limit) -> (ColumnBatch, ScanStats)`
  returns counters: `segments_total/scanned/pruned`, `row_groups_scanned/pruned`,
  `columns_decoded`, `bytes_read`, `rows_scanned`. `scan_batch`/`scan_batch_limit` wrap it.
- `scan_top_k_with_stats(..., order_by, limit, offset)` applies filter/projection pushdown then
  sorts the projected batch (indices refer to the projected schema).
- `aggregate_with_stats(table, ref, filter, aggs)` pushes no-filter all-Insert
  `COUNT(*)`/`MIN`/`MAX` down to persisted row-group stats with **zero columns decoded** (segments
  are still read and header stats cross-checked; stats-only path requires v2 stats summaries,
  otherwise falls back to decoded scan). Filtered/other aggregates decode only operand columns
  plus filter/PK columns.
- Supported filter shapes: `= != < <= > >=`, `IS [NOT] NULL`, `IS [NOT] TRUE/FALSE`,
  `[NOT] IN (values...)`, `[NOT] BETWEEN low AND high` (NULL 3VL), `LIKE`/`ILIKE` with `\`
  escapes, `AND`/`OR`/`NOT`, and scalar-expression predicates (`Compare`, `IsNull`, `IsBool`,
  `Like`). Zone-map pruning covers column comparisons plus `IN`/`BETWEEN`/literal-prefix `LIKE`/
  `IS TRUE/FALSE`; scalar-expression predicates are evaluated after staged decode and are not
  zone-pruned.
- Pruning/late materialization: whole segments are pruned from manifest `SegmentStatsSummary`
  only when their key range cannot shadow an earlier kept segment (or the single-Insert fast path);
  row groups are pruned from authoritative v2 segment-header stats (manifest summaries are
  cross-checked against segment headers whenever the segment is opened). Stage decode reads PK +
  filter columns first; projection-only columns decode only for row groups with at least one
  matching row. Limit truncates the single-Insert fast path early (stops decoding later groups);
  general key-merge scans still merge all segments and apply limit at the end. Unsorted single
  Insert segments fall back to the general key-merge path.
- Shadowing semantics: an `Upsert` segment may contain duplicate keys within one batch (last
  row wins); filtered pushdown disables group pruning for non-Insert segments and processes all
  rows in order so non-matching later rows still shadow/remove earlier matching rows. Insert
  segments reject duplicate keys and keep the late-materialization fast path.
- `add_column` extends manifest schema; older segments fill missing columns with the column
  default or `NULL`. Pushdown scan synthesizes default columns for pruning/decoding (default zone
  maps) and handles schema evolution across branches/tags/snapshots. Corrupt manifests/segment
  CRCs and header-stat mismatches fail closed (`Corrupt`); a valid-CRC forged manifest summary
  could still prune an unopened segment (same documented limit as warm hybrid zone maps), while
  decoded groups are cross-checked against persisted header stats.

## Retention and safe GC

`RetentionPolicy` configures `keep_last_snapshots: Option<usize>` (None retains all reachable
history), `retain_tag_history` / `retain_branch_history` (default protect only the tag target /
branch head), and `protect_snapshots: BTreeSet<u64>`. `Lakehouse::plan_retention(table, policy)`
is a non-mutating dry run returning `RetentionPlan` (`protected_snapshots`, `protected_refs`,
`delete_snapshots`, `delete_segment_keys`, `delete_index_keys`, `bytes_reclaimed`).
`prune_retention` recomputes the plan, writes a CRC-checked monotonic prune marker
(`tables/<table>/gc/pruned`, magic `AXGP`) before deletion, then removes only planned manifest and
unreferenced segment/index objects. `retention_metrics()` returns cumulative
`plans/applies/deleted_snapshots/deleted_segments/deleted_indexes/bytes_reclaimed`.

Safety/failure behavior:

- Corrupt refs, manifests, prune markers, out-of-scope object keys, or candidate objects missing
  from the store fail closed (`Corrupt`/`NotFound`) before any deletion.
- Branch heads, tag targets, and explicit protected snapshots are always retained; refs and
  `next_id` are never deleted. Retention lineage walks stop cleanly at recorded prune markers;
  unmarked missing parents or cycles fail closed.
- `history()` accepts missing parent manifests only when the id is present in the prune marker.
- Honest limit: manifests are log-structured and retained heads still reference historical
  segments, so pruning old manifest snapshots typically reclaims manifest objects (plus segments
  and indexes no retained manifest references, including abandoned branch-only data). Physical
  segment compaction/rewrite is not implemented; retention does not delete tags/branches and has
  no wall-clock TTL (counts/explicit ids only, deterministic).

## Limitations / design-only hooks

- The kernel lakehouse format remains deterministic and self-describing and dependency-free;
  Parquet and DataFusion integrations live in `axion-arrow` behind off-by-default features (below).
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
- `export_table_engine_parquet` exports Axion `TableEngine` tables via `TableColumnarExport`,
  preserving column nullability and `axion.primary_key` metadata when the primary-key column is
  included; `export_column_batch_parquet` / `export_record_batch_parquet` cover raw batches.
- Import: `import_lakehouse_parquet` creates a table on `main` when absent (using
  `axion.primary_key` metadata or `ParquetImportOptions::primary_key`) or maps columns by name
  onto an existing manifest schema (missing columns use the column default or NULL). Append
  rejects duplicate keys; `ParquetImportMode::Upsert` replaces by primary key. Corrupt input,
  type mismatches, missing primary keys, non-nullable missing columns, and zero-sized row groups
  return typed `ParquetConnectorError`s. Empty Parquet files with a valid schema are supported.
- TableEngine import: `import_table_engine_parquet(&mut engine, table, &bytes, &options)`
  creates the table from the Parquet schema when absent (PK metadata/override, DATE/TIMESTAMP
  Arrow mapping, preserved nullability, PK forced non-nullable) or maps columns by name onto an
  existing table schema, filling missing columns from defaults/NULL. It converts losslessly
  where the engine supports coercion (`INT -> FLOAT`, `TEXT -> DATE/TIMESTAMP`), enforces
  `NOT NULL`/`UNIQUE`/`CHECK`/foreign-key/generated-column rules, and runs in one explicit
  transaction that rolls back on any error. `ParquetTableImportMode`: `Insert` is strict SQL
  insert (duplicates fail), `Append` skips rows whose primary key already exists (or repeats
  earlier in the file) while still enforcing other constraints, and `Upsert` replaces rows
  matched by primary key and inserts missing ones. `ParquetTableImportSummary` reports
  `inserted`/`updated`/`skipped` counts and whether the table was created. Existing-table PK
  metadata mismatch, missing non-nullable columns, incompatible types, corrupt input, and
  empty input return typed errors; successful imports persist across engine reopen/recovery.
- Limitations: flat scalar columns only (no nested/list/map/struct), no encryption, no dictionary
  filter pruning, and no logical-type aliases beyond the listed Arrow types (for example
  `Timestamp` with timezone or millisecond units is rejected). Export materializes the snapshot
  rows before writing. TableEngine import does not create foreign-key/check/generated expressions
  from Parquet metadata; create constraints on an existing table first if needed.

## DataFusion integration (`axion-arrow` feature `datafusion`)

`register_lakehouse_table(&ctx, "events", lakehouse, "events", TableRef::main())` wraps a
lakehouse branch/tag/snapshot in `LakehouseTableProvider` implementing DataFusion's
`TableProvider`. The provider exposes the manifest Arrow schema with preserved nullability and
supports:

- Projection pushdown: only projected columns are materialized through
  `Lakehouse::scan_batch`.
- Filter pushdown (classified as `Inexact` so DataFusion always re-checks): comparisons
  (`=`, `!=`, `<`, `<=`, `>`, `>=`), `IS [NOT] NULL`, `IS [NOT] TRUE/FALSE`, `IN`/`NOT IN`,
  `BETWEEN`/`NOT BETWEEN`, `LIKE`/`ILIKE` literal patterns, and `AND` / `OR` / `NOT` trees over
  those predicates. Scalar-expression/unsupported filters are left to DataFusion.
- Projection and limit pushdown: provider `scan` passes projection + `limit` into
  `scan_batch_with_stats`, and `LakehouseTableProvider::last_scan_stats()` exposes the latest
  `ScanStats` for pruning/decoding diagnostics. Snapshot time travel uses
  `TableRef::{Branch,Tag,Snapshot}`; schema evolution defaults and Parquet roundtrip paths are
  covered by tests (`parquet_roundtrip_after_schema_evolution_queries_through_datafusion`).
- Limit pushdown at the provider only narrows scans when DataFusion sends `fetch` to the table
  scan (unordered top-level `LIMIT`); ordered queries still sort above the provider (top-K uses
  `scan_top_k_with_stats` explicitly).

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
- `MockHttpTransport` is a deterministic in-process server backing the whole contract, S3
  multipart upload protocol (ETag/part checksum validation), scripted fault/redirect responses,
  and the lakehouse table layer in tests. `HttpObjectStore::with_signer` runs a `RequestSigner`
  over the fully-built request before every send and redirect hop.
- AWS SigV4 signer: `AwsSigV4Signer` / `AwsCredentials` are std-only (built-in SHA-256,
  HMAC-SHA256, canonical request/string-to-sign/signing key) and implement `RequestSigner`.
  Configure region/service/credentials, optional session token, optional fixed timestamp via
  `with_timestamp("YYYYMMDDTHHMMSSZ")` (otherwise current UTC is snapshotted at construction),
  and a `with_host(...)` fallback when requests lack a `Host` header. Signing adds
  `x-amz-date`, `x-amz-content-sha256` (disable for non-S3 services with
  `with_content_sha256(false)`), optional `x-amz-security-token`, and `Authorization`; canonical
  query keys/values are percent-encoded and sorted, headers are lowercased/sorted with
  normalized whitespace, and the already percent-encoded request path is used as canonical URI.
  The signer runs after the adapter adds `If-Match`/`If-None-Match`/`Range`. Real S3 ignores the
  custom `x-axion-version` header; a production transport should map object versioning/ETags
  onto that header or use bucket version IDs.
- Redirects: `HttpTransport::send_with_signer` receives the signer; `TcpHttpTransport` and
  `MockHttpTransport` re-sign after every redirect so the signature covers the final URL/query
  and Host. HTTPS-to-HTTP redirects are always rejected (no downgrade); redirects to a different
  scheme/host/port are rejected by default unless `with_cross_host_redirects(true)` is set, and
  an authority change always strips `Authorization`, cookies, and `x-amz-*` auth headers before
  re-signing. Bounded to 5 hops.
- Retry/backoff: `HttpObjectStore` retries transient transport I/O errors and HTTP 429/5xx on
  idempotent operations (`GET`, `HEAD`, `DELETE`, conditional `PUT` with `If-Match` /
  `If-None-Match`, multipart `UploadPart`, abort) using deterministic exponential backoff
  (`RetryConfig { max_attempts, initial_backoff, max_backoff }`, default 4 attempts, 100ms
  doubling to 2s). A numeric `Retry-After` seconds header overrides the delay when longer.
  Unconditional `put`, multipart create/complete, and other non-idempotent operations are not
  retried. Use `with_retry_config` / `without_retry` to configure; `RetryConfig::delay_for_attempt`
  and `parse_retry_after` are pure helpers for deterministic tests.
- Multipart uploads: automatic in `put`/`put_if_absent`/`cas` above `MultipartConfig.threshold`
  (default 8 MiB) with deterministic `part_size` chunks (default 8 MiB; keep >= 5 MiB for real
  AWS S3), or explicit `put_multipart`. Uses S3-compatible `POST ?uploads` (Create),
  `PUT ?partNumber=N&uploadId=...` (UploadPart, ETag from response), `POST ?uploadId=...` with
  `<CompleteMultipartUpload>` XML, and `DELETE ?uploadId=...` (AbortMultipartUpload) on any
  failure; conditional headers are applied on Complete. Mock validates each part's SHA-256 ETag
  and reassembles the object. Parts are uploaded sequentially from the in-memory payload (one
  part body buffered at a time; this is not a streaming file uploader yet). XML parsing is a
  small subset for UploadId/Part/ETag/Error; 10,000-part S3 limit enforced.
- `http-transport` optional feature adds HTTP/1.1 `TcpHttpTransport` using `std::net` (no auth,
  no proxy): supports `Content-Length`, chunked transfer decoding, connection-close bodies,
  bounded redirects, and configurable connect/read/write timeouts (default 30s). `http-tls`
  (implies `http-transport`) adds optional `rustls` HTTPS using `ring` and `rustls-pemfile`:
  `load_tls_client_config` (CA PEM), `load_tls_client_config_from_file`, optional
  `load_tls_client_config_from_system_roots` (common Unix CA bundle paths, no extra crate), and
  `load_tls_client_config_with_identity` (client cert/key PEM). `TcpHttpTransport::with_tls`
  enables HTTPS with default SNI/hostname verification against the connect host;
  `with_tls_server_name` overrides SNI/cert name for the base host. Certificate/hostname
  failures are rejected by rustls. Both features are off by default and live only in this edge
  crate; default builds remain std-only and kernel crates stay free of `std::net`/OS I/O.

## CLI (`axion` features `lakehouse`, `lakehouse-parquet`, `lakehouse-datafusion`)

`axion-cli` keeps default builds unchanged; enable features to add lakehouse commands:

```bash
cargo run -p axion-cli --features lakehouse-parquet -- lakehouse export-parquet \
  --store-dir ./lake --table events --out events.parquet \
  --compression snappy --row-group-rows 1000 --metadata owner=team

cargo run -p axion-cli --features lakehouse-parquet -- lakehouse import-parquet \
  --store-dir ./lake --table events --in events.parquet --mode upsert

cargo run -p axion-cli --features lakehouse-parquet -- lakehouse import-table-parquet \
  --data-dir ./data --prefix axion --table events --in events.parquet \
  --primary-key id --mode append

cargo run -p axion-cli --features lakehouse-datafusion -- lakehouse query \
  --store-dir ./lake --table events --branch main \
  --sql "SELECT region, SUM(amount) AS total FROM events GROUP BY region ORDER BY region"
```

Lakehouse commands take `--store-dir`, `--table`, and optional `--branch` / `--tag` / `--snapshot`;
query prints tab-separated headers/rows with `NULL` for nulls. `import-table-parquet` targets an
Axion `TableEngine` prefix with `--data-dir`/`--prefix` and accepts `--mode insert|append|upsert`
(default `append`), `--primary-key`, and `--no-create`.
