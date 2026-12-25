# HybridTable — Row/Columnar HTAP Prototype

Status: prototype advanced in `crates/axion-hybrid` (std-only, deterministic, no external
dependencies). It is the Phase 2 `HybridTable` building block from
[adaptive-plan.md](adaptive-plan.md); it now includes conservative SQL `SELECT` routing,
segmented/incremental append materialization, compaction, and per-segment column zone maps.

## API and layout

`HybridTable<E: Environment>` owns a `TableEngine<E>` (opened with `open_owned`) plus immutable
`.axcol` segments for a single table. The hot row engine is authoritative; the columnar sidecar
is derived state.

```rust
let mut ht = HybridTable::open(env, "db", "events")?;
ht.execute_sql("CREATE TABLE events (...);")?;
ht.execute_sql("INSERT INTO events ...;")?;
let manifest = ht.refresh()?;                  // full materialization / compaction
let status = ht.projection_status()?;          // Missing | Fresh { .. } | Stale(reason)
let rows = ht.scan_rows()?;                    // authoritative row path
let batch = ht.scan_batches(Some(&["id", "val"]), Some(&filter), ReadConsistency::Auto)?;
let result = ht.analytical_scan(&query, ReadConsistency::Auto)?;
let route = ht.prepare_select(&query, ReadConsistency::Auto)?; // routing hint (not SQL text)
let plan = ht.plan_sql("SELECT id, val FROM events WHERE val >= 10 ORDER BY val DESC LIMIT 5")?;
let sql_res = ht.query_sql("SELECT id, val FROM events WHERE val >= 10 ORDER BY val DESC LIMIT 5")?;
// sql_res.path = Row | Columnar, sql_res.reason, sql_res.snapshot_seq,
// sql_res.fallback_reason (Some(..) when planner chose row fallback)
let ok = ht.verify_query_oracle(&query)?;      // columnar vs independent row oracle
let report = ht.verify_projection()?;          // full segment/row/seq/fingerprint audit
let inc = ht.refresh_incremental()?;           // Some(delta manifest) or None => full refresh
let compacted = ht.compact()?;                 // merge segments into one full segment
```

Key API pieces:

- `execute_sql`/`begin_transaction`/`commit_transaction`/`rollback_transaction` forward to
  `TableEngine`; `engine()`/`engine_mut()` expose the underlying row engine.
- `refresh()` scans the committed row state, writes one new zone-mapped `.axcol` segment with
  `write_segment` (temp + `sync_all` + rename), atomically swaps the sidecar manifest, and
  cleans unreferenced old segments/temp files. `compact()` is the explicit merge/full-refresh
  entry point.
- `refresh_incremental()` (and `refresh_adaptive()`, which tries incremental then falls back)
  reads committed table history via `TableEngine::history_after(table, manifest.history_seq)`.
  When the delta contains only inserts whose primary keys strictly extend the previous scan
  order, it writes one delta `.axcol` segment keyed by history sequence and appends it to the
  manifest; manifest row/zone metadata and the chainable row fingerprint are updated without
  rescanning the full table. Updates/deletes, interleaving keys, schema/table changes, legacy
  manifests, or structurally invalid projections return `Ok(None)`/fall back to full refresh.
- `RefreshPolicy { after_changes, interval_ticks }` optionally triggers refresh during `Auto`
  analytical/SQL reads or via `refresh_if_due()`; it uses `refresh_adaptive()`. `after_changes`
  compares `history_seq` delta; `interval_ticks` compares `Environment::now()` against
  `built_at_ticks`. Structural staleness (schema change, missing/truncated segment, corrupt
  manifest) and corruption self-heal while a policy is enabled. A missing projection is never
  built implicitly.
- `AnalyticalQuery` supports projection, `FilterExpr` predicates with SQL three-valued NULL logic,
  global/grouped `Count`/`Sum`/`Min`/`Max`/`Avg`, multi-key `SortKey` ordering/top-K, and `limit`.
  Filter/group/aggregate indices refer to source schema columns; `order_by` refers to output
  columns. All seven `ColumnType`s and `Value` variants (including NULLs) are materialized.
  Unsupported aggregate/query shapes return `HybridError::Unsupported`/`InvalidQuery`.

## SQL routing (`query_sql`)

`HybridTable::query_sql(sql)` executes a single SQL query and returns
`SqlQueryResult { columns, rows, path, reason, snapshot_seq, fallback_reason }`.
`query_sql_with_consistency(sql, consistency)` and
`query_sql_with_row_filters(sql, &[RowFilter], consistency)` expose strictness/RLS behavior.

The conservative planner (`plan_sql` / `plan_analytical_sql`) maps only this single-table subset
to an `AnalyticalQuery`:

```
SELECT * | <column list> | <aggregates>
FROM <table>
[WHERE <col> (=|!=|<>|<|<=|>|>=) <literal> (AND ...) | <col> IS [NOT] NULL]
[GROUP BY <columns>]
[ORDER BY <output-column | ordinal> [ASC|DESC], ...]
[LIMIT <n>]
```

- Aggregates: `COUNT(*)`, `SUM(col)`, `MIN(col)`, `MAX(col)`, `AVG(col)`.
  `COUNT(col)` is intentionally ineligible because it skips NULLs (unlike `AnalyticalQuery::Count`).
- Aggregate select lists must be exactly `[GROUP BY columns in order..., aggregates...]`.
- Literals: signed ints/floats, single-quoted strings, `TRUE`/`FALSE`, `DATE '...'`,
  `TIMESTAMP '...'`; predicate literals are coerced to the column type (e.g. `INT` to `FLOAT`,
  date/timestamp text) and predicates with NULL comparison literals are ineligible.
- ORDER BY follows row SQL's `cmp_value` ordering: ASC puts NULLs first, DESC puts NULLs last.
  ORDER BY may reference output column names (first match) or positive ordinals.
- Everything else is ineligible and runs through the row SQL engine: joins, aliases, DISTINCT,
  HAVING, OFFSET, OR/NOT, parenthesized predicates, expressions/functions, subqueries, `COUNT(col)`,
  INSERT/UPDATE/DDL, multi-statement text, unknown tables/columns, incompatible literals, etc.
  `plan_sql` returns `SqlPlan::RowFallback { reason }`; `query_sql` reports
  `RouteReason::SqlIneligible` plus `fallback_reason` and returns the row result (including any
  `SchemaError`, e.g. `ParseError`/`TableNotFound`/`ColumnNotFound`).

Routing/consistency semantics:

- `ReadConsistency::Auto` (used by `query_sql`): eligible SELECT runs over fresh columnar
  segments (`path: Columnar`, `reason: ProjectionFresh`). Stale/missing/corrupt projections,
  active transactions, and row filters run through row SQL with their reason
  (`ProjectionStale`/`ProjectionMissing`/`ProjectionCorrupt`/`TransactionActive`/`RowFilters`).
  A projection read failure during evaluation also falls back to row SQL. Results always match
  the row SQL oracle (columns, rows, NULL/order/limit semantics).
- `ReadConsistency::Row`: always row SQL. `ReadConsistency::Columnar`: requires an eligible
  shape, no row filters, fresh projection, and no active transaction; otherwise returns explicit
  errors (`Unsupported`, `MissingProjection`, `StaleProjection`, `CorruptProjection`,
  `ManifestCorrupt`, `TransactionActive`) instead of falling back.
- Row filters (`RowFilter` lists from RLS/auth paths) always force row execution and are never
  evaluated columnar-only.

## Sidecar layout, segments, and manifest

Files live in the prefix namespace:

- `{prefix}.hybrid.{hex(table)}.manifest` — magic `AXHM`, format version 2, embedded CRC32C.
  Records: table name/id, schema CRC, history sequence, row count, chainable FNV-1a row
  fingerprint/state, deterministic build timestamp ticks, optional last primary key, column
  schema, and an ordered segment list. Decoding version 1 manifests (single segment) is supported
  read-only and upgrades on full refresh; future format versions fail closed.
- Each segment entry records file name/length/CRC32C, row count, materialization history
  sequence, segment row fingerprint, and one zone map per column
  `{ min: Option<Value>, max: Option<Value>, null_count }`.
- `{prefix}.hybrid.{hex(table)}.{history_seq}.{fingerprint:016x}.axcol` — immutable `.axcol`
  segment produced by `axion-columnar` (internal CRC32C plus manifest CRC32C). Multiple segments
  are concatenated in manifest order, which equals row scan order (primary-key order) for the
  append-only fast path.

`projection_status()` marks a projection `Fresh` only when the manifest table id/schema match
the current table, `history_seq` and `row_count` match the row engine, and every segment file
exists with its expected length. Segment bytes and the manifest CRC are checked on load;
`verify_projection()` reloads every segment, checks manifest/segment checksums and schema,
and compares every row plus sequence, row count, row fingerprint, and exact row values.

Zone maps prune segments for filter predicates before reading/decoding them. Pruning is
conservative (never skips a segment that could match): `IS NULL`/`IS NOT NULL` use null counts;
comparisons skip when the literal is outside `[min, max]`, when all rows are NULL, or (for `NEQ`)
when the segment is non-NULL and constant equal to the literal; `AND` requires all children
potentially matching, `OR` any, and `NOT` is never pruned. A corrupted segment excluded by zone
maps is not read; a filter overlapping it falls back to row SQL in `Auto`.

## Incremental materialization and compaction

- `refresh_incremental()` appends a delta segment for ordered pure-insert history since the
  manifest sequence, updates manifest history/fingerprints/zone maps, and leaves base segments
  intact. `refresh()`/`compact()` rewrites one full segment and removes old ones after the
  atomic manifest swap. Crash/reopen and tamper tests cover orphan temps, failed manifest rename,
  corrupt segment bytes, missing segments, and zone-map-pruned corrupt segments.
- Fingerprint v2 hashes canonical rows in scan order and appends the row count suffix so append
  deltas can chain `row_hash_state`; v1 manifests use the legacy fingerprint layout for verify.
- Incremental append is O(delta rows) for historical inserts plus segment write; full refresh is
  O(table rows) plus pivot/segment write. Measure with the bench's `incremental_refresh_ms` vs
  `full_refresh_ms`.

## Cold tier / Parquet-lakehouse next step

The hybrid crate stays a std-only deterministic dependency of `axion-hal`, `axion-schema`, and
`axion-columnar` per the repository crate-boundary decision, so Parquet/lakehouse export is not
linked into `axion-hybrid` directly. The exact hook using existing crates is:

1. Export a point-in-time snapshot with `axion-arrow` (feature `parquet`):
   `axion_arrow::export_table_engine_parquet(hybrid.engine(), "events", None, &ParquetExportOptions::default())`
   — or load the fresh combined batch/rows and call `export_column_batch_parquet`; persist the
   bytes via `axion-lakehouse` (`Lakehouse::create_table` + `append_rows`, or the lakehouse
   object store) or write them as an object-store cold object with a checksummed manifest.
2. Add a feature-gated `cold`/`parquet` adapter in an edge crate (or a future optional feature
   on `axion-hybrid` if the crate-boundary decision is amended) that records the cold snapshot's
   manifest history sequence/checksum. Read-only cold fallback should be used only in
   `Auto` when the warm projection is unavailable and the row engine is not required for
   transaction/RLS semantics; strict `Columnar` should report the tier explicitly, and a warm
   refresh/compaction should leave cold snapshots immutable until retention/GC.
3. Keep row engine authoritative: cold export never mutates rows, and reopening/tamper checks
   verify the cold object checksum before scanning. Do not use cold Parquet to satisfy
   transaction visibility or RLS row filters.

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
- `scan_batches` projection/filter requests load only the needed segment columns across
  segments (predicate columns are pushed into the projected read even when not output).
  Columnar evaluation uses `filter_batch_expr`, `aggregate`, `hash_group_by_aggregate`,
  `sort_batch`/`top_k_batch`; row evaluation is an independent oracle implementation.
  `verify_query_oracle` checks both.

## Measured results and limits

Measured with `cargo run --release -p axion-hybrid --example hybrid_bench`; see
[benchmarks-and-status.md](benchmarks-and-status.md) section 4.3 for the release tables,
including row SQL vs hybrid routed SQL and incremental vs full refresh.

Prototype limits (intentional for Phase 2/next increment):

- Incremental append only supports ordered pure inserts (strictly increasing primary key) since
  the last manifest sequence; updates/deletes, interleaving keys, and schema changes require
  full `refresh()`/`compact()`. Segments are immutable and never overwritten; compaction
  rewrites one full segment from the row store.
- Zone maps prune whole segments only (no row-group/page-level pruning, Bloom filters, or
  late materialization); `OR`/`NOT` and unsupported predicate shapes are not pruned. Segment
  reads still decode selected columns and verify the full segment CRC.
- Refresh/row scans/verification materialize the whole table in memory; no background
  materializer/thread or bounded memory/spill path. Auto-refresh policies are synchronous.
- SQL routing is a conservative textual parser subset (no cached prepared plans, joins,
  expressions/functions, HAVING, DISTINCT, OFFSET, OR/NOT, aliases, subqueries, NULL comparison
  literals, or `COUNT(col)`); ineligible SQL always falls back to the row engine. SQL aggregate
  output column names follow row SQL (`count`, `sum`, ...), while `AnalyticalQuery` uses
  `sum(col)` style names.
- No Parquet/lakehouse cold tier is linked in; see the exact next step above.
- Single-threaded ownership assumes `Environment`/`TableEngine` synchronization is handled by
  the caller; sidecar I/O goes only through `Environment` (deterministic SimEnv/OsEnv).
