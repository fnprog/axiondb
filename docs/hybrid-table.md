# HybridTable — Row/Columnar Prototype (Phase 2)

Status: prototype implemented in `crates/axion-hybrid` (std-only, deterministic, no external
dependencies). This is the Phase 2 `HybridTable` building block from
[adaptive-plan.md](adaptive-plan.md); full SQL planner/DataFusion integration remains future work.

## API and layout

`HybridTable<E: Environment>` owns a `TableEngine<E>` (opened with `open_owned`) plus one
materialized `.axcol` projection for a single table. The hot row engine is authoritative; the
columnar sidecar is derived state.

```rust
let mut ht = HybridTable::open(env, "db", "events")?;
ht.execute_sql("CREATE TABLE events (...);")?;
ht.execute_sql("INSERT INTO events ...;")?;
let manifest = ht.refresh()?;                  // full materialization + atomic manifest swap
let status = ht.projection_status()?;          // Missing | Fresh { .. } | Stale(reason)
let rows = ht.scan_rows()?;                    // authoritative row path
let batch = ht.scan_batches(Some(&["id", "val"]), Some(&filter), ReadConsistency::Auto)?;
let result = ht.analytical_scan(&query, ReadConsistency::Auto)?;
let route = ht.prepare_select(&query, ReadConsistency::Auto)?; // routing hint (not SQL text)
let ok = ht.verify_query_oracle(&query)?;      // columnar vs independent row oracle
let report = ht.verify_projection()?;          // full segment/row/seq/fingerprint audit
```

Key API pieces:

- `execute_sql`/`begin_transaction`/`commit_transaction`/`rollback_transaction` forward to
  `TableEngine`; `engine()`/`engine_mut()` expose the underlying row engine.
- `refresh()` scans the committed row state, pivots all columns via
  `axion-columnar::pivot_rows_to_batch`, writes a CRC32C-verified `.axcol` segment with
  `write_segment` (temp + `sync_all` + rename), and atomically replaces the sidecar manifest
  (temp + `sync_all` + rename). Old segments and stale temp files are removed only after the
  manifest swap; `refresh()` returns `TransactionActive` while a transaction is open.
- `RefreshPolicy { after_changes, interval_ticks }` optionally triggers an existing stale
  projection's refresh during `Auto` analytical reads/`prepare_select` or via
  `refresh_if_due()`. `after_changes` compares `history_seq` delta; `interval_ticks` compares
  `Environment::now()` against the manifest's deterministic `built_at_ticks`. Structural staleness
  (schema change, missing/truncated segment, corrupt manifest) and corruption self-heal while a
  policy is enabled. A missing projection is never built implicitly.
- `AnalyticalQuery` supports projection, `FilterExpr` predicates with SQL three-valued NULL logic,
  global/grouped `Count`/`Sum`/`Min`/`Max`/`Avg`, multi-key `SortKey` ordering/top-K, and `limit`.
  Filter/group/aggregate indices refer to source schema columns; `order_by` refers to output
  columns. All seven `ColumnType`s and `Value` variants (including NULLs) are materialized.
  Unsupported aggregate/query shapes return `HybridError::Unsupported`/`InvalidQuery`.

## Sidecar layout and manifest

Files live in the prefix namespace:

- `{prefix}.hybrid.{hex(table)}.manifest` — magic `AXHM`, format version 1, embedded CRC32C.
  Records: table name/id, schema CRC (columns + types + PK index), history sequence, row count,
  FNV-1a row fingerprint, deterministic build timestamp ticks, segment file name/length/CRC32C,
  and the column schema.
- `{prefix}.hybrid.{hex(table)}.{history_seq}.{row_fingerprint:016x}.axcol` — immutable `.axcol`
  segment produced by `axion-columnar` (internal CRC32C as well as the manifest CRC32C).

`projection_status()` marks a projection `Fresh` only when the manifest table id/schema match
the current table, `history_seq` and `row_count` match the row engine, and the segment file
exists with the expected length. Segment bytes and the manifest CRC are checked on load;
`verify_projection()` additionally reloads every row and compares schema, sequence, row count,
row fingerprint, and exact row values.

## Consistency and fallback semantics

- `ReadConsistency::Row` always scans `TableEngine` rows.
- `ReadConsistency::Auto` uses the columnar projection only when fresh and readable; stale,
  missing, corrupt-manifest, or corrupt-segment state falls back deterministically to the row
  path (and row fallback still returns a result if auto-refresh fails). Results report
  `path: Row | Columnar` and `snapshot_seq`.
- `ReadConsistency::Columnar` requires a fresh, valid projection and returns
  `MissingProjection`/`StaleProjection`/`CorruptProjection`/`ManifestCorrupt` instead of falling
  back. It never triggers side effects.
- While any transaction is active, `Auto`/`Row` use the row path (so uncommitted transaction
  overlays are respected); strict `Columnar` returns `TransactionActive`.
- `scan_batches` projection/filter requests load only the needed segment columns (predicate
  columns are pushed into the projected read even when not output). Columnar evaluation uses
  `filter_batch_expr`, `aggregate`, `hash_group_by_aggregate`, `sort_batch`/`top_k_batch`;
  row evaluation is an independent oracle implementation. `verify_query_oracle` checks both.

## Measured results and limits

Measured with `cargo run --release -p axion-hybrid --example hybrid_bench`; see
[benchmarks-and-status.md](benchmarks-and-status.md) section 4.3 for the release table.

Prototype limits (intentional for Phase 2):

- One full segment per table; no incremental/delta segments, zone maps, late materialization,
  or cached batch; each columnar load validates the manifest segment CRC and rereads the segment
  through `axion-columnar` projected decode (two reads).
- Refresh/row scans/verification materialize the whole table in memory; no background
  materializer or bounded memory/spill path.
- No joins, expressions/scalar functions, HAVING, SQL text routing, Parquet/lakehouse tiering,
  time travel across tiers, or catalog/materialized-view integration yet. `prepare_select` routes
  `AnalyticalQuery` objects; SQL `SELECT` still executes through the row `TableEngine` executor.
- Single-threaded ownership assumes `Environment`/`TableEngine` synchronization is handled by
  the caller; sidecar I/O goes only through `Environment` (deterministic SimEnv/OsEnv).
