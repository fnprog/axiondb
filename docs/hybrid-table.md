# HybridTable — Row/Columnar HTAP Table with Optional Lakehouse Cold Tier

Status: prototype advanced in `crates/axion-hybrid` (2026-12-25, `feat/hybrid3`; cold-tier cached decode/zone-map pruning/aggregate pushdown in `feat/coldopt`; normal-SQL facade routing in `feat/w5-hybsql`; shared server-frontend routing in `feat/w6-hybserver`; broadened expression/predicate/aggregate SQL routing and lakehouse pushdown in `feat/w7-lakepush`). Default builds
remain std-only, deterministic, and external-dependency-free over path crates `axion-hal`,
`axion-schema`, and `axion-columnar`. Off-by-default feature `lakehouse` adds the std-only path
dependency `axion-lakehouse` for a versioned cold snapshot tier; off-by-default feature
`parquet` (implies `lakehouse`) additionally links `axion-arrow/parquet` for optional cold
Parquet export. Kernel crates remain dependency-free and deterministic. The `axion` facade
exposes optional features `hybrid` (`axion-hybrid`) and `hybrid-lakehouse`
(`hybrid` + `axion-hybrid/lakehouse`), owns one `HybridTable` around its authoritative
`TableEngine` when profile `hybrid` is active, and routes normal facade SQL through the
conservative planner (see "Facade and normal SQL wiring" below).

## API and layout

`HybridTable<E: Environment>` owns a `TableEngine<E>` (opened with `open_owned`) plus immutable
`.axcol` segments for a single table. The hot row engine is authoritative; warm columnar
segments and the cold lakehouse snapshot are derived state.

```rust
let mut ht = HybridTable::open(env, "db", "events")?;
ht.execute_sql("CREATE TABLE events (...);")?;
let routed = ht.execute_sql_routed("SELECT id FROM events ORDER BY id;", &[], ReadConsistency::Auto)?;
// routed.path/reason/snapshot_seq/fallback_reason record normal SQL execution;
// ht.route_query_sql(...) and ht.switch_table("other") handle target-table selection.
ht.execute_sql("INSERT INTO events ...;")?;
let manifest = ht.refresh()?;                  // full materialization / compaction
let status = ht.projection_status()?;          // Missing | Fresh { .. } | Stale(reason)
let rows = ht.scan_rows()?;                    // authoritative row path
let batch = ht.scan_batches(Some(&["id", "val"]), Some(&filter), ReadConsistency::Auto)?;
let result = ht.analytical_scan(&query, ReadConsistency::Auto)?;
let route = ht.prepare_select(&query, ReadConsistency::Auto)?; // routing hint (not SQL text)
let plan = ht.plan_sql("SELECT id, val FROM events WHERE (val >= 10 OR id = 1) ORDER BY val DESC LIMIT 5 OFFSET 1;")?;
let sql_res = ht.query_sql("SELECT id, val FROM events WHERE val >= 10 ORDER BY val DESC LIMIT 5")?;
// sql_res.path = Row | Columnar | Cold, reason, snapshot_seq, fallback_reason
let ok = ht.verify_query_oracle(&query)?;      // columnar vs independent row oracle
let report = ht.verify_projection()?;          // full segment/row/seq/fingerprint audit
let inc = ht.refresh_incremental()?;           // Some(delta manifest) or None => full refresh
let compacted = ht.compact()?;                 // merge segments into one full segment
let stats = ht.stats()?;                       // counters + projection/manifest metrics

// feature = "lakehouse"
let cold = ht.refresh_cold()?;                 // export/diff-apply to versioned lakehouse snapshot
let cs = ht.cold_status()?;                    // Missing | Fresh { .. } | Stale(reason)
let verify = ht.verify_cold()?;                // cold rows/fingerprint vs hot row store
let cold_sql = ht.query_sql_with_consistency(sql, ReadConsistency::Cold)?;
ht.cold_create_tag("v1")?;
ht.cold_create_branch("frozen", &ColdSnapshotRef::tag("v1"))?;
let old = ht.cold_scan_rows_at(&ColdSnapshotRef::tag("v1"))?;
let all_hist = ht.cold_history(&ColdSnapshotRef::main())?;
let cache_cfg = ht.cold_cache_config();        // ColdCacheConfig { max_bytes, max_entries }
ht.set_cold_cache_config(ColdCacheConfig::new(64 * 1024 * 1024, 256));
let cstats = ht.cold_cache_stats();            // hits, misses, evictions, segments/row-groups/columns decoded+pruned
let cm = ht.cold_stats();                      // refresh/rebuild/compact/stale/retention metrics
ht.clear_cold_cache();
let plan = ht.prune_cold_dry_run(&RetentionPolicy::keep_last(2))?;
let report = ht.prune_cold(&RetentionPolicy::keep_last(2))?; // safe GC, protects active refs
```

Key API pieces:

- `from_engine(engine, prefix, table, policy)` wraps an existing owned `TableEngine` (empty
  `table` defers selection); `switch_table(table)` switches per-table sidecar state;
  `execute_sql_routed`/`route_query_sql` route normal SQL and report the chosen path/reason.
- `execute_sql`/`begin_transaction`/`commit_transaction`/`rollback_transaction` forward to
  `TableEngine`; `engine()`/`engine_mut()` expose the underlying row engine. With
  `RefreshPolicy::auto_refresh`, successful non-transactional `execute_sql` and
  `commit_transaction` calls run best-effort incremental maintenance after the write (see
  maintenance section).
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
- `RefreshPolicy { after_changes, interval_ticks, auto_refresh, compact_after_segments }`
  optionally triggers refresh during `Auto` analytical/SQL reads or via `refresh_if_due()`;
  `RefreshPolicy::auto()` enables `after_changes = 1` + `auto_refresh` +
  `compact_after_segments = Some(8)`. `after_changes` compares `history_seq` delta;
  `interval_ticks` compares `Environment::now()` against `built_at_ticks`. Structural staleness
  (schema change, missing/truncated segment, corrupt manifest) and (with `auto_refresh` or
  explicit thresholds) history staleness self-heal while a policy is enabled. A missing
  projection is never built implicitly.
- `AnalyticalQuery` supports projection, `FilterExpr` predicates with SQL three-valued NULL logic
  (`AND`/`OR`/`NOT`), global/grouped `Count`/`Sum`/`Min`/`Max`/`Avg`, multi-column
  `group_by`, multi-key `SortKey` ordering/top-K, `distinct`, `offset`, `limit`, and `having`
  (a `FilterExpr` over aggregate output columns `[group_by..., aggregates...]`). Filter/group/
  aggregate indices refer to source schema columns; `order_by`/`having` refer to output columns
  (`order_by` indices refer to `[group_by..., aggregates...]` for aggregates). All seven
  `ColumnType`s and `Value` variants (including NULLs) are materialized. Unsupported
  aggregate/query shapes return `HybridError::Unsupported`/`InvalidQuery`.
- `HybridStats` from `stats()` exposes row/history counts, `ProjectionStatus`, manifest segment
  count/bytes/history seq/row count/built-at ticks, maintenance counters
  (`full_refreshes`, `incremental_refreshes`, `compactions`, `auto_write_refreshes`,
  `auto_compactions`), and (with `lakehouse`) `cold_status`, `cold_stats`, and `cold_cache`.
  `cold_stats()` reports `refreshes`, `rebuilds`, `compactions`, `stale_checks`,
  `stale_detections`, last snapshot/segment count/bytes/row count/ticks, retention metrics
  (`retention_plans`, `prunes`, `pruned_snapshots`, `pruned_segments`, `reclaimed_bytes`), and
  cache counters; `cold_cache_stats()` reports current bounded entries/bytes, limits,
  hits/misses/evictions, decoded segments/columns, pruned segments, and row groups
  scanned/pruned (`row_groups_scanned`, `row_groups_pruned`). `HybridStats` additionally exposes
  warm row-group counters `warm_segments_pruned`, `warm_row_groups_scanned`,
  `warm_row_groups_pruned`, and `warm_columns_decoded`.

## SQL routing (`query_sql`)

`HybridTable::query_sql(sql)` executes a single SQL query and returns
`SqlQueryResult { columns, rows, path, reason, snapshot_seq, fallback_reason }`.
`query_sql_with_consistency(sql, consistency)` and
`query_sql_with_row_filters(sql, &[RowFilter], consistency)` expose strictness/RLS behavior.

The conservative planner (`plan_sql` / `plan_analytical_sql`) maps this single-table
subset to an `AnalyticalQuery` (falling back to the row SQL engine for anything else):

```
SELECT [DISTINCT] (* | <expr> [AS alias], ...)
FROM <table>
[WHERE <bool-expr>]
[GROUP BY <expr> [, ...]]
[HAVING <bool-expr>]
[ORDER BY <expr | alias | ordinal> [ASC|DESC], ...]
[LIMIT <n>] [OFFSET <n>]      -- LIMIT/OFFSET accepted in either order; either may be omitted
```

Supported exact shapes (wave 7 broadened):

| Shape | Supported | Notes / parity |
| --- | --- | --- |
| Projection | `*`, source columns, scalar expressions, aliases | `+ - * /`, unary `-`, `lower`/`upper`/`length`/`abs`/`round`/`coalesce`/`concat`/`substr`/`trim`/`ltrim`/`rtrim`, `CASE` (simple/searched), `CAST`; output names match row engine defaults/aliases |
| WHERE boolean | comparisons (`=`, `!=`, `<>`, `<`, `<=`, `>`, `>=`), `IS [NOT] NULL`, `IS [NOT] TRUE/FALSE`, `LIKE`/`ILIKE` (backslash escapes), `[NOT] IN (literals)`, `[NOT] BETWEEN`, `AND`/`OR`/`NOT`, parentheses | general scalar comparison predicates (`col + 1 >= 3`, `lower(col) LIKE 'a%'`, `CAST(col AS TEXT) = '3'`) compile to scalar-expression predicates; SQL three-valued NULL logic including NULL IN lists/NULL bounds; literals coerced to column types where the column side is direct |
| Aggregate functions | `COUNT(*)`, `COUNT(col)`, `COUNT(DISTINCT col)`, `SUM(col)`, `MIN(col)`, `MAX(col)`, `AVG(col)` | NULL-skipping counts; `SUM`/`AVG` numeric; `COUNT(DISTINCT)` binary-collation keys; aggregate output names `count`/`sum`/... or alias |
| GROUP BY | columns, scalar expressions, ordinals | selected non-aggregate expressions must match GROUP BY keys exactly (order may differ; selected output order is used); plain-column groups use columnar `group_by`, expression groups evaluate group columns then hash-group |
| HAVING | boolean predicates over selected group/aggregate output columns and aliases | aliases and source group expressions resolve to output indices; aggregate must also be selected; supports `LIKE`/`IN`/`BETWEEN`/`IS TRUE/FALSE` on outputs |
| DISTINCT | SELECT-level distinct output rows | applied after ordering/projection, before OFFSET/LIMIT; works with GROUP BY/aggregates/expressions |
| ORDER BY | output alias/name, positive ordinal, source columns/expressions (non-aggregate), `ASC`/`DESC` | non-aggregate source expressions (including unselected source columns) evaluate via `order_by_exprs`; ASC NULLs first, DESC NULLs last matching row engine; aggregate ORDER BY must resolve to a selected output; `NULLS FIRST/LAST`/`COLLATE` clauses fallback |
| LIMIT / OFFSET | non-negative integer literals; either order | OFFSET applied after distinct/order, then LIMIT; OFFSET without LIMIT supported |

Deliberately ineligible shapes fall back to the row SQL engine (planner returns
`RowFallback { reason }`): joins between tables (including hybrid tables), table aliases or
qualified column names, subqueries/`EXISTS`/`IN (SELECT ...)`, scalar boolean comparisons in
SELECT outside `CASE` conditions (e.g. `SELECT (a > 1)`), multi-column/`DISTINCT` non-COUNT
aggregates, nested aggregates, aggregate expressions not representable as simple
column arguments, unselected HAVING aggregates, sparse/extra GROUP BY keys not selected,
single aggregate ordering/selection interleaving (plain group items must precede aggregates
in SELECT), `NULLS FIRST/LAST`/`COLLATE` syntax, set operations (`UNION`/`INTERSECT`/`EXCEPT`),
`NULL` comparison literals, multi-statement text, INSERT/UPDATE/DDL, unknown tables/columns,
incompatible literals, syntax errors, and tables with non-binary column collations (row SQL
remains authoritative; direct analytical queries reject non-binary collations fail-closed while
materialization still stores rows/schema CRC). Ineligible SQL always falls back to the
authoritative row engine with `RouteReason::SqlIneligible` + `fallback_reason` (including row
SQL errors/semantics); strict `Columnar`/`Cold` return `Unsupported`.

Routing/consistency semantics:

- `ReadConsistency::Auto` (used by `query_sql`): eligible SELECT runs over fresh warm segments
  (`path: Columnar`, `reason: ProjectionFresh`). If the warm projection is stale/missing/corrupt
  (and `lakehouse` is enabled) a fresh cold snapshot is used (`path: Cold`,
  `reason: ColdFresh`); otherwise it falls back to row SQL with the warm reason
  (`ProjectionStale`/`ProjectionMissing`/`ProjectionCorrupt`). If a cold read fails verification
  in `Auto`, row SQL fallback reports `reason: ColdCorrupt` and `fallback_reason`. Results always
  match the row SQL oracle (columns, rows, NULL/order/limit/distinct/having semantics).
- `ReadConsistency::Row`: always row SQL. `ReadConsistency::Columnar`: requires an eligible
  shape, no row filters, fresh warm projection, and no active transaction; otherwise returns
  explicit errors (`Unsupported`, `MissingProjection`, `StaleProjection`, `CorruptProjection`,
  `ManifestCorrupt`, `TransactionActive`) instead of falling back. Never reads cold.
- `ReadConsistency::Cold` (feature `lakehouse`): requires an eligible shape, no row filters, no
  active transaction, and a fresh/verified cold snapshot; otherwise returns `Unsupported`,
  `TransactionActive`, `ColdMissing`, `ColdStale(..)`, or `ColdCorrupt(..)`. Never falls back.
- Row filters (`RowFilter` lists from RLS/auth paths) always force row execution and are never
  evaluated warm- or cold-only; strict modes reject them with `Unsupported`.
- While any transaction is active `Auto`/`Row` use the row path so uncommitted overlays are
  respected; strict modes return `TransactionActive`.

## Facade and normal SQL wiring (`axion` features `hybrid` / `hybrid-lakehouse`)

`axion` exposes optional path dependencies behind off-by-default features:

- `hybrid` → `axion-hybrid` (default std-only build unchanged, no external deps)
- `hybrid-lakehouse` → `hybrid` + `axion-hybrid/lakehouse`

Capability `hybrid` (dependency `embedded`, status `Experimental`, feature gate `hybrid`)
can be selected with profile `hybrid` / `open_with_profile(path, "hybrid")` or included in
`server,hybrid`. The facade wraps the same authoritative `TableEngine` in a `HybridTable`
(`HybridTable::from_engine`) for disk and deterministic memory handles; if the profile does
not include `hybrid`, the facade keeps the plain row engine and path/row behavior is unchanged.

Wired normal-SQL behavior:

- `Axion::execute_sql` and `Axion::query` route single-statement `SELECT`s through
  `HybridTable::execute_sql_routed` (`Auto`): eligible fresh warm projections use `Columnar`,
  fresh lakehouse snapshots use `Cold` when available, and missing/stale/corrupt projections
  fall back to `Row` with the recorded reason. Ineligible SQL shapes (joins, expressions,
  aliases, multi-statement text, commands/DDL/DML) execute on the authoritative row engine.
- `Axion::execute_sql_routed(sql, row_filters, consistency)` returns both normal engine
  `QueryResult`s and route metadata (`path`, `reason`, `snapshot_seq`, `fallback_reason`).
  `Axion::execute_sql_with_row_filters` routes Auto SQL while honoring equality RLS filters
  (non-empty filters always execute on the row engine).
- `Axion::query_routed(sql)`, `query_routed_with_consistency(sql, consistency)`, and
  `query_routed_with_row_filters(sql, filters, consistency)` return `SqlQueryResult` for one
  SELECT. Strict `Columnar`/`Cold` reject ineligible shapes, row filters, and active
  transactions with `HybridError` variants via `AxionError::Hybrid`; row SQL errors keep
  `AxionError::Schema`.
- `Axion::refresh_hybrid(table)`, `hybrid_stats(table)`, `set_hybrid_policy`, and (feature
  `hybrid-lakehouse`) `refresh_hybrid_cold(table)` expose explicit materialization/maintenance
  through the facade. The default policy is `RefreshPolicy::manual()`: projections are built
  and refreshed explicitly (or after `set_hybrid_policy(RefreshPolicy::auto())`).
- Multi-table selection: `HybridTable` saves per-table manifest/error/counters/cold state and
  reloads sidecars when switching tables, so one facade handle can route across multiple tables
  without opening duplicate engines.
- Transactions/savepoints/checkpoint/reopen stay on the authoritative row engine. While a
  transaction is active, `Auto` routes to `Row` with `TransactionActive` (strict modes reject),
  and reopen reloads sidecars from the data directory. Uncommitted writes/rollbacks are never
  served from warm/cold segments.
- Manifest/compiler hints: `axion::apply_manifest` materializes a warm projection for tables
  whose layout is `Hybrid`/`Lakehouse`/`Columnar` or that declare a materialized projection
  when the active profile includes `hybrid`. `open_with_manifest`/`open_memory_with_manifest`
  select the `hybrid` profile automatically when the manifest requests capability `hybrid`
  (otherwise `embedded`, preserving fail-closed validation). `@layout(hybrid)`/`@projection`
  compiler output is unchanged.
- CLI: `axion-cli` compiles `axion` with `hybrid` and `hybrid-lakehouse` so profile `hybrid`
  validates in `serve`/`schema apply`/manifest validation workflows.

Honest limits of this wiring:

- The facade handle and unified server frontends route SQL when the active profile includes
  `hybrid`. `AxionServer`/`axion serve` build one shared `HybridServerRouter` (a placeholder
  engine plus `HybridTable` sidecar state) and pass routing hooks to PGWire (`PgServer::
  bind_with_config_and_router`), SQL HTTP (`SqlHttpServer::bind_shared_with_shutdown_and_router`),
  and the opt-in analytics listener (`AnalyticsHttpServer`). Every routed call swaps the real
  shared `TableEngine` into the hybrid table only while the shared engine mutex is held, then
  swaps it back, so writes, transactions, WAL capture, HA replication hooks, online backup, and
  sync mirroring still use the exact same authoritative engine/mutex. Route counters and last
  decision are exposed via `AxionServer::hybrid_route_stats`; `AxionServer::refresh_hybrid[_cold]`
  and `hybrid_stats` operate on the shared state. `Axion::into_engine` still returns only the raw
  row engine for callers that bind frontends themselves.
- Server routing is limited to the same conservative single-statement `SELECT` subset with
  `Auto` consistency. Only single-statement SELECTs scanned by `sql::single_select_table` are
  offered to the router; non-SELECT/write/DDL/multi-statement/search SQL returns `Ok(None)` and
  runs through normal row frontend execution (preserving group commit and HA WAL capture).
  Empty row-filter lists are required (RLS row filters always fall back to row execution), and
  active transactions bypass the hook entirely so uncommitted overlays stay row-authoritative.
  Ineligible SELECT shapes still route via `HybridTable`'s row fallback with recorded reason
  (`SqlIneligible`/`ProjectionMissing`/...). SQL HTTP parameters are substituted before routing,
  so eligible parameterized SELECTs can route as literals; analytics HTTP requests have no SQL
  parameters.
- Routing is the conservative single-table textual `SELECT` subset in this crate. It is not a
  general planner/optimizer, does not stage columnar execution for joins/subqueries/expressions,
  and does not implement cross-tier snapshots/time travel through normal SQL (time-travel
  methods remain explicit `HybridTable` APIs).
- Normal-SQL writes do not implicitly build a missing projection and default policy is manual;
  with auto policy, write-time maintenance runs against the active table and other tables
  self-heal on later `Auto` reads.
- Columnar/cold decoding for the rich types added in the latest schema commit (`TimestampTz`,
  `Uuid`, `Jsonb`, `Array`, `Inet`) is covered for materialization/encoding, but filter/order
  semantics on those types are not part of the tested parity matrix; conservative fallback is
  to use `ReadConsistency::Row` or avoid projections containing them for now.

## Sidecar layout, segments, and warm manifest

Files live in the prefix namespace:

- `{prefix}.hybrid.{hex(table)}.manifest` — magic `AXHM`, format version 3, embedded CRC32C.
  Records: table name/id, schema CRC, history sequence, row count, chainable FNV-1a row
  fingerprint/state, deterministic build timestamp ticks, optional last primary key, column
  schema, and an ordered segment list. Decoding version 1 and 2 manifests (whole-segment zone
  maps only) remains supported; new writes emit v3 with per-row-group stats summaries. Future
  format versions fail closed.
- Each segment entry records file name/length/CRC32C, row count, materialization history
  sequence, segment row fingerprint, one whole-segment zone map per column
  `{ min: Option<Value>, max: Option<Value>, null_count }`, and a v3 `row_groups` list with
  per-row-group row counts and column zone maps. Manifest decode validates zone-map column
  counts, null counts, typed min/max presence/order, and row-group row-count sums; valid-CRC
  semantically invalid summaries fail closed (`ManifestCorrupt`).
- `{prefix}.hybrid.{hex(table)}.{history_seq}.{fingerprint:016x}.axcol` — immutable `.axcol`
  segment produced by `axion-columnar` (internal CRC32C plus manifest CRC32C). Version 2
  segments split rows into deterministic 1,024-row groups with persisted per-group column
  min/max/null-count stats and chunk byte ranges; legacy v1 segments remain readable with one
  implicit group and no persisted row-group stats. New writes always emit v2. Multiple segments
  are concatenated in manifest order, which equals row scan order (primary-key order) for the
  append-only fast path.
- Manifest row-group stats are a summary for pruning without opening segments; the segment
  header stats remain authoritative. Opening a segment cross-checks manifest row-group counts and
  min/max/null stats against the v2 segment header (mismatch -> `CorruptProjection`, Auto falls
  back to rows, strict Columnar errors), and decoded groups re-check persisted stats against
  decoded values. Legacy v1/v2 manifests without row-group summaries fall back to whole-segment
  pruning/header stats.

`projection_status()` marks a projection `Fresh` only when the manifest table id/schema match
the current table, `history_seq` and `row_count` match the row engine, and every segment file
exists with its expected length. Segment bytes and the manifest CRC are checked on load;
`verify_projection()` reloads every segment, checks manifest/segment checksums and schema,
and compares every row plus sequence, row count, row fingerprint, and exact row values.

Zone maps prune segments and row groups for filter predicates before reading/decoding them.
Pruning is conservative (never skips a segment/group that could match): `IS NULL`/`IS NOT NULL`
use null counts; comparisons skip when the literal is outside `[min, max]`, when all rows are
NULL, or (for `NEQ`) when the range is non-NULL and constant equal to the literal; `AND`
requires all children potentially matching, `OR` any, and `NOT` is never pruned. Warm scans first
apply whole-segment zone maps (`warm_segments_pruned`), then persisted row-group stats
(`warm_row_groups_scanned`/`warm_row_groups_pruned`). Matching groups decode only filter columns
first; projection-only columns are decoded only when at least one row matches (late
materialization, counted by `warm_columns_decoded`). A corrupted segment excluded by zone maps
is not read; a filter overlapping it falls back to row SQL in `Auto`. `verify_projection()`
counts its scan in these readiness counters because it exercises the same decode path.

## Incremental materialization, auto-refresh, and compaction heuristics

- `refresh_incremental()` appends a delta segment for ordered pure-insert history since the
  manifest sequence, updates manifest history/fingerprints/zone maps, and leaves base segments
  intact. `refresh()`/`compact()` rewrites one full segment and removes old ones after the
  atomic manifest swap. Crash/reopen and tamper tests cover orphan temps, failed manifest rename,
  corrupt segment bytes, missing segments, and zone-map-pruned corrupt segments.
- Fingerprint v2 hashes canonical rows in scan order and appends the row count suffix so append
  deltas can chain `row_hash_state`; v1 manifests use the legacy fingerprint layout for verify.
- `auto_refresh` (synchronous path; an optional edge worker is described below, with no
  background thread/runtime inside `axion-hybrid`): after each successful non-transactional
  `execute_sql`/`commit_transaction`, if a warm manifest exists and the projection is stale only
  by `HistorySeq`, the table attempts `refresh_incremental()`. Ordered pure inserts update the
  sidecar immediately (`auto_write_refreshes`); non-appendable updates/deletes leave the
  projection stale (row reads stay authoritative; the next `Auto` analytical/SQL read or
  `refresh_if_due` performs `refresh_adaptive()` full repair because `auto_refresh` makes
  history staleness due). Missing projections are never built by writes/reads implicitly.
- Compaction heuristic: `compact_after_segments` (or default 8 when `auto_refresh` is true)
  triggers `compact()` after incremental maintenance when the manifest reaches that segment
  count (`auto_compactions`); `compact_if_needed()` is also exposed for explicit/manual policy
  control. Explicit `refresh()`/`compact()` still work regardless of policy.
- Maintenance counters and manifest metrics are available via `stats()`. Direct mutations via
  `engine_mut()` bypass write-time hooks and are reconciled on the next `Auto` read /
  `refresh_if_due` when the policy is enabled.

## Optional background/async materializer (`axion` facade, `hybrid` feature)

Kernel `HybridTable` APIs stay synchronous and deterministic. The optional edge worker lives in
`axion::hybrid_worker` (`HybridMaterializer`, `HybridWorkerConfig`, `HybridWorkerMetrics`,
`MaterializeTarget`, `MaterializeOutcome`) behind the facade `hybrid` feature:

```rust
let shared = Arc::new(Mutex::new(hybrid));
let mut worker = HybridMaterializer::for_table(
    Arc::clone(&shared),
    HybridWorkerConfig::new(Duration::from_millis(50), Duration::from_secs(1)),
);
worker.start()?;
// ... concurrent users lock the same table handle for reads/writes ...
worker.drain(Duration::from_secs(5));
worker.stop()?;
```

- The default `Arc<Mutex<HybridTable<E>>>` target checks `projection_status` and calls
  `refresh_if_due` (so it respects the table's `RefreshPolicy`; missing projections are never
  built implicitly). Custom targets implement `MaterializeTarget::tick`.
- Lifecycle is bounded: at most one tick in flight, no command/result queue, `start` is
  idempotent, `stop` signals + joins (waiting for the in-flight tick) and recovers the target so
  the worker can be restarted, `drain` waits for an in-flight tick with a caller timeout, and
  `Drop` stops. Errors are counted, truncated to a bounded message, and retried with exponential
  backoff capped at `max_backoff`; a successful tick resets the error streak.
- The worker owns no kernel state and never runs inside `axion-hybrid`/deterministic kernels;
  tick scheduling uses wall-clock waits and OS threads only in this opt-in facade API. Existing
  synchronous `auto_refresh`/`refresh_if_due` behavior is unchanged. Honest limits: one shared
  table target per worker, work is serialized by the caller's `Mutex` (no parallel materializer
  pool), and stale detection requires an enabled `RefreshPolicy`.

## Cold lakehouse tier (`lakehouse` / `parquet` features)

### Exact semantics

- Feature flags: `lakehouse` enables the path dependency `axion-lakehouse` (std-only); `parquet`
  implies `lakehouse` and links `axion-arrow/parquet`. Default builds do not compile or link any
  external dependency and reject `ReadConsistency::Cold` with `ColdMissing`.
- Layout: cold sidecar `{prefix}.hybridcold.{hex(table)}.manifest` (magic `AXHC`, version 1,
  CRC32C). Records table/id/schema CRC, history sequence, row count, row fingerprint, build ticks,
  lakehouse snapshot id, and columns. Cold lakehouse objects live under
  `{prefix}.hybridcold.{hex(table)}/tables/cold/...` in the same `Environment` via a borrowed
  `ObjectStore` adapter (`EnvColdStore`), using lakehouse's versioned CRC32C-framed manifests,
  immutable data/index segments, branch/tag refs, and CAS branch heads.
- `refresh_cold()` requires no active transaction and scans committed hot rows:
  - Missing cold table: `create_table` + `append_rows` on cold `main` (empty table stays at
    manifest snapshot id 1).
  - Same schema: reconciles by primary key. Deleted keys become lakehouse tombstones
    (`delete_keys`); new keys use `append_rows` when no existing key changed; updates (and
    mixed new+updated rows) use `upsert_rows`. Unchanged rows are not rewritten. Every change
    commits a new immutable lakehouse snapshot; no change still refreshes sidecar metadata
    against the current head.
  - Append-only schema evolution (`ALTER TABLE ADD COLUMN`): lakehouse `add_column` adds each
    new column (historical segments read the SQL default/NULL) and the row diff upserts rows
    whose values differ. Incompatible schema changes (drop/reorder/type/nullability change,
    missing default for a required new column), a cold table whose id no longer matches the
    reopened/recreated hot table, missing/corrupt lakehouse objects, or any reconcile error
    trigger a deterministic full rebuild (wipe this table's cold namespace, create table,
    append all hot rows). Rebuild resets cold branch/tag/snapshot lineage; compatible refreshes
    preserve lineage.
  - `rebuild_cold()`/`compact_cold()` force that full rebuild from authoritative hot rows and
    write a single insert snapshot.
  - Sidecar commit is temp + `sync_all` + rename after lakehouse commit; a crash between them
    leaves the old sidecar stale while older snapshots stay valid, and the next `refresh_cold`
    reconciles. Stale cold temp files and manifest temps are cleaned on reopen.
- `cold_status()` checks table existence, table id, schema CRC/columns, history sequence, row
  count, lakehouse snapshot manifest existence/schema/primary key, that main branch head equals
  the sidecar snapshot id, and that every referenced segment object exists. `Fresh` means cold
  metadata matches current hot state; otherwise
  `Stale(ColdStaleReason::{ManifestCorrupt, TableMissing, TableIdChanged, SchemaChanged,
  HistorySeq, RowCount, SnapshotMissing, SnapshotHead, Corrupt})` or `Missing`. Stale checks
  and detections are counted in `cold_stats()`.
- Cold reads (`ReadConsistency::Cold`, or `Auto` when warm is unavailable and cold is fresh)
  verify the cold manifest + lakehouse manifest schema/primary key, use the bounded cold
  segment cache, apply projection/filter/average/count/min/max/sum pushdown where safe, and
  compare against hot state only via the freshness metadata (full row comparison is
  `verify_cold()`). Cold read never mutates rows or sidecar state. Row filters/transactions are
  never served cold; stale/missing/corrupt cold never serves a result in `Auto` (falls back to
  rows) and is an explicit error in strict `Cold`. `refresh_cold` is explicit—there is no
  automatic cold refresh/thread.
- Cold cache/pruning/pushdown (`feat/coldopt`; persisted row-group stats/late materialization
  `feat/w5-lakehouse`):
  - `ColdCacheConfig { max_bytes, max_entries }` (defaults 64 MiB / 256 entries) bounds a
    deterministic in-memory segment cache keyed by cold snapshot id, manifest/segment epoch,
    segment key/row count/kind, and segment payload CRC32C checksum. Cache entries hold only
    previously decoded row-group columns (row-group projected decode reads just requested
    columns) plus per-row-group min/max/null zone maps. Lakehouse v2 segments persist per-row-
    group column min/max/null counts and chunk byte ranges in the CRC-verified segment header
    (default 1,024 rows per row group), so the cache populates row-group stats from metadata
    without decoding any column payload. Entries are invalidated on `refresh_cold`,
    `rebuild_cold`, `compact_cold`, tag/branch creation, manifest reload, and explicit
    `clear_cold_cache`; overflow evicts deterministically by LRU update sequence then key. Hits
    are checksum-verified: tampering with a cached segment invalidates the entry and returns
    `ColdCorrupt` (Auto falls back to rows); missing/truncated objects do the same.
  - Row-group pruning: for filters, each row group's persisted stats (with manifest default/NULL
    zone maps for columns absent from older segments) are checked before decode; non-matching
    groups are skipped and counted in `row_groups_pruned`. For a single Insert segment a matching
    group decodes filter+PK columns first and projection-only columns only when at least one row
    matches (late materialization); groups with zero matches skip projection decode entirely.
    General multi-segment scans use row-group pruning only for non-overlapping segments and still
    process shadowing/tombstone rows conservatively: non-matching groups skip projection decode
    but remove shadowed keys. Multi-segment scans merge by key with tombstones/upserts; a single
    Insert segment takes a sorted-PK fast path without key-map materialization.
  - Legacy v1 lakehouse segments decode unchanged: they have no persisted row-group stats, so
    cold scans fall back to lazy zone maps computed from decoded columns/whole-segment decode
    (row-group metadata then has one implicit group). Tampered persisted stats fail closed:
    CRC/semantic validation rejects invalid null counts/min-max/types/framing at parse time, and
    decoded row groups are cross-checked against persisted stats (`ColdCorrupt`; strict `Cold`
    errors, `Auto` falls back to rows). Only newly written v2 segments (and newly rebuilt/appended
    cold snapshots) carry persisted stats; existing v1 cold segments remain readable.
  - Global no-filter aggregates over all-Insert snapshots push down to persisted/cached stats:
    `COUNT(*)` from row counts, `MIN`/`MAX` from persisted row-group zone maps without decoding
    those columns on v2 segments, `SUM`/`AVG` from decoded numeric row-group columns (falling back
    to `axion-columnar` evaluation when filters, grouping, or non-Insert mutation segments are
    present).
  - `refresh_cold`/rebuild/compact metrics and last snapshot segment count/bytes/ticks, cache
    hits/misses/evictions/decoded/pruned counters (including row groups scanned/pruned), and
    stale checks/detections are exposed via `cold_stats()`/`cold_cache_stats()` and `HybridStats`.
- Branch/tag/time travel: `cold_create_tag` (current sidecar snapshot) or
  `cold_create_tag_snapshot(tag, ref)`, `cold_create_branch(branch, from)` (from branch/tag/
  snapshot), `cold_list_branches`, `cold_list_tags`, `cold_history(ref)`, `cold_scan_rows_at(ref)`,
  `cold_scan_batch_at(ref, filter, projection)` use `ColdSnapshotRef::{main,branch,tag,snapshot}`.
  Cold writes from `refresh_cold` always target `main`; branches/tags are immutable views.
  `export_cold_parquet(ref)` (feature `parquet`) exports a cold snapshot via
  `axion_arrow::export_lakehouse_parquet` preserving `axion.primary_key` metadata.
- Cold sidecar manifests are magic `AXHC` v2 (v1 decodes without segment summaries). Sidecar v2
  persists the lakehouse head's segment summaries (key/epoch/row count/kind + stats summary).
  `cold_status()` verifies sidecar segment metadata matches the lakehouse manifest exactly and
  `cold_scan` cross-checks lakehouse manifest segment stats against the authoritative segment
  header; mismatch/corruption fails closed (`ColdStale(Corrupt)`/`ColdCorrupt`; Auto falls back
  to rows). `ColdManifest::decode` also validates summary shape/types/row-count sums.
- Cold historical SQL: hybrid cold sidecar records `history_seq -> snapshot_id` mappings (alongside schema CRC); `query_sql` / `query_sql_with_consistency` routes single-table analytical and multi-table JOIN/CTE `AS OF <seq|TIMESTAMP>` / `FOR SYSTEM_TIME AS OF <seq|TIMESTAMP>` queries to matching immutable lakehouse snapshots (each referenced base table must have a recorded cold snapshot for that sequence; matched snapshots are materialized into a temporary in-memory row engine and execute the normalized query there, routing data access to the lakehouse tier without warm columnar pushdown) (`RouteReason::ColdHistory`), even when the active cold head is stale. `FOR SYSTEM_TIME BETWEEN` / `ONLY FROM...TO` version streams route through recorded cold snapshots too: each stored Insert/Update version is sourced from the earliest recorded snapshot at or after its commit sequence and before that primary key's next change (append-only schema evolution pads missing trailing columns with `NULL`), and version timelines (Insert/Update ordering and hidden period bounds/clamping for single-table analytical queries) come from retained history metadata. Single-table version streams support hidden `_system_from`/`_system_to`; multi-table JOIN/CTE version streams materialize version rows in a temporary engine with a synthetic row identity (hidden columns there fall back to rows). Missing snapshots covering a needed version fall back to row history in `Auto` (`ColdHistoryMissing`) and fail `Cold` reads with `ColdMissing`; strict `Columnar` rejects multi-version streams. Timestamp points resolve to the matching sequence; unmatched snapshots and unsupported shapes fall back to row history in `Auto` and error under strict modes.
- Cold retention/GC: `axion_lakehouse::RetentionPolicy` (`keep_last_snapshots`,
  `retain_tag_history`, `retain_branch_history`, `protect_snapshots`) and
  `Lakehouse::{plan_retention, prune_retention, retention_metrics}` are exposed through
  `HybridTable::{cold_plan_retention, prune_cold_dry_run, prune_cold, cold_prune_retention}`
  plus cumulative `ColdStats` counters (`retention_plans`, `prunes`, `pruned_snapshots`,
  `pruned_segments`, `reclaimed_bytes`). Dry-run planning never mutates objects; destructive
  pruning recomputes a plan, validates every ref/manifest (corrupt/missing/unexpected keys fail
  closed), writes a CRC-checked prune marker before deleting, protects branch heads, tag targets,
  explicit protected ids, and always the active cold sidecar snapshot, and never deletes refs,
  `next_id`, or `main`/branch/tag targets. `cold_history` stops cleanly at recorded retention
  boundaries and still fails closed on unmarked missing parents or corrupt manifests. Honest
  limits: lakehouse manifests are log-structured and retain references to historical segments,
  so pruning old snapshots mainly reclaims manifest objects (and only segments no retained
  manifest references); physical segment compaction/rewrite is not implemented, refs/tags/branches
  are never deleted by GC, and policy is count/explicit-id based (deterministic, no wall-clock
  TTL).
- Cold verification: `verify_cold()` checks sidecar table/id/schema/sequence/row count/
  fingerprint and scans every lakehouse row, comparing exact rows and recomputed fingerprint
  against the hot row store.

## Consistency and fallback semantics (warm)

- `ReadConsistency::Row` always scans `TableEngine` rows.
- `ReadConsistency::Auto` uses the columnar projection when fresh and readable; stale,
  missing, corrupt-manifest, or corrupt-segment state falls back deterministically to the row
  path (or to a fresh cold snapshot when `lakehouse` is enabled). Results report
  `path` and `snapshot_seq`.
- `ReadConsistency::Columnar` requires a fresh, valid warm projection and returns
  `MissingProjection`/`StaleProjection`/`CorruptProjection`/`ManifestCorrupt` instead of falling
  back. It never triggers side effects.
- While any transaction is active, `Auto`/`Row` use the row path; strict modes return
  `TransactionActive`.
- `scan_batches` projection/filter requests load only the needed segment columns across
  segments (predicate columns are pushed into the projected read even when not output).
  Columnar evaluation uses `filter_batch_expr`, `aggregate`, `hash_group_by_aggregate`,
  `sort_batch`/`top_k_batch`; row evaluation is an independent oracle implementation.
  `verify_query_oracle` checks both.

## Measured results and limits

Measured with `cargo run --release -p axion-hybrid --features lakehouse --example hybrid_bench`;
see [benchmarks-and-status.md](benchmarks-and-status.md) section 4.3 for warm row/columnar,
SQL routing (including OR/NOT, DISTINCT+OFFSET, HAVING), incremental vs full refresh, and
lakehouse cold export/read results.

Prototype limits (intentional):

- Incremental warm append only supports ordered pure inserts (strictly increasing primary key)
  since the last manifest sequence; updates/deletes, interleaving keys, and schema changes
  require full `refresh()`/`compact()` or auto-refresh repair. Segments are immutable and never
  overwritten; compaction rewrites one full segment from the row store.
- Warm `.axcol` v2 segments and lakehouse cold v2 segments prune per row group from persisted
  stats and late-materialize projection columns at row-group granularity; a matching row group
  still decodes whole selected column chunks (no sub-page skipping, distinct/Bloom filters, or
  partial string decoding), and aggregate `SUM`/`AVG` decodes their columns. `OR`/`NOT` and
  unsupported predicate shapes are not pruned. Persisted stats are trusted when the segment CRC
  and semantic checks pass; a valid-CRC forged row-group stat for a group that is pruned or only
  used for `MIN`/`MAX` cannot be detected without decoding (decoded groups are cross-checked and
  fail closed; manifest summaries are cross-checked against segment headers on open). Segment
  reads verify the full segment CRC. HAVING/distinct/offset are evaluated after materializing
  grouped/projected rows.
- Refresh/row scans/verification materialize the whole table in memory; the optional facade
  background materializer is single-target, serialized by the shared table handle, and
  policy-gated (no parallel materializer pool or spill path). Auto-refresh maintenance itself
  remains synchronous.
- SQL routing remains a conservative textual parser subset (no cached prepared plans, join
  pushdown, table aliases/qualified names, subqueries, unselected HAVING aggregates,
  scalar boolean projections outside CASE, `NULL` comparison literals, or set operations);
  joins between tables always execute on the row engine. In wave 7, expressions (arithmetic,
  scalar functions, `CASE`, `CAST`), `LIKE`/`ILIKE`, `IN`/`BETWEEN`, `IS [NOT] TRUE/FALSE`,
  `COUNT(col)`, `COUNT(DISTINCT col)`, aliases, expression/ordinal/alias/source ORDER BY, and
  expression GROUP BY/HAVING aliases route warm/cold; expression evaluation uses columnar scalar
  kernels with an independent row oracle. For some shapes (e.g. `LIKE` over unselective text or
  expression GROUP BY) columnar dynamic expression evaluation can be slower than the row SQL
  engine on small/random data (see `docs/benchmarks-and-status.md` §4.3.4).
- Cold reads use a bounded in-memory segment cache; cache hits still read/verify segment bytes
  to detect tampering, and multi-segment snapshots merge key maps per query. Cache bounds are
  configured per table in memory (no shared/process-global cache), and cold p50 can remain
  slower than warm columnar scans on very small data or filters requiring full-row decoding.
  Persisted stats live in v2 lakehouse segment headers and are summarized in v2 lakehouse
  manifests and v2 cold sidecars (CRC-verified and cross-checked), so stats are available
  without opening segments; decoding/pruning groups still opens and CRC-verifies segment
  objects. Old v1 segments only get decoded-column zone maps and one implicit row group.
  Row-group stats are per column per page (min/max/null count + chunk byte length, no distinct
  count); matching pages decode whole column chunks. Global aggregate pushdown is limited to
  no-filter all-Insert snapshots; filtered/grouped aggregates use cached columnar batches.
  Incompatible cold schema changes/rebuild reset cold lineage. Cold retention/GC is
  count/explicit-id based (no TTL), does not delete refs, and reclaims manifest lineage objects
  (physical segments referenced by retained heads remain until compaction is implemented).
- Single-threaded ownership assumes `Environment`/`TableEngine` synchronization is handled by
  the caller; sidecar and cold I/O go only through `Environment` (deterministic SimEnv/OsEnv).

## Historical SQL routing matrix

| Path | Supported historical forms | Fallback |
| --- | --- | --- |
| Hot row engine (`TableEngine`) | `AS OF <seq\|TIMESTAMP>`, `FOR SYSTEM_TIME AS OF/ALL/BETWEEN/ONLY FROM...TO`, hidden period columns, temporal DML | authoritative semantics |
| Warm columnar projection | single-table analytical `AS OF` / `FOR SYSTEM_TIME AS OF` when the active warm manifest's `history_seq` matches the requested sequence (even if stale relative hot) | Auto falls back to row; strict `Columnar` errors if no matching manifest |
| Cold lakehouse snapshot | single-table analytical and multi-table `JOIN`/simple `CTE` `AS OF` / `FOR SYSTEM_TIME AS OF` with matching recorded snapshots (seq or timestamp); `FOR SYSTEM_TIME BETWEEN` / `ONLY FROM...TO` version streams when recorded cold snapshots cover every needed version (single table supports hidden period columns; JOIN/CTE materializes version rows without hidden-column pushdown) | `Auto` falls back to row history (`ColdHistoryMissing`, `ColdCorrupt`, or explicit shape reason); strict `Cold` returns `ColdMissing`/`ColdCorrupt` or errors for unsupported shapes; strict `Columnar` rejects multi-version streams |
| Warm columnar projection `BETWEEN` / `ONLY FROM...TO` | not served (a warm manifest represents one point sequence, not a version stream) | row-engine fallback with explicit reason |
| `axion-lakehouse` direct APIs | branches, tags, explicit snapshot ids, retention | no SQL AS OF rewrite |
| `axion-sync` authority | `row_as_of`, `branch_view`, row history | separate sync snapshot API |

Warm historical routing reads the existing immutable `.axcol` segment files referenced by the matching manifest without rebuilding; if those files are gone/corrupt, `Auto` falls back to rows and strict `Columnar` errors. Cold JOIN/CTE historical routing materializes the matched immutable lakehouse snapshots into a temporary in-memory row engine and executes the normalized query there; it chooses the lakehouse tier for data access but does not preserve warm columnar pushdown. A matching snapshot is selected by the recorded `history_seq -> snapshot_id` map (or the active sidecar manifest for the same sequence); for version streams each version is matched to a recorded snapshot in `[version_seq, next_same_pk_change_seq)`, so snapshots need not exist at every global sequence, but a version with no covering snapshot triggers fallback/error. Schema mismatch, missing objects, or unsupported SQL shapes never corrupt the hot tier and fall back according to the requested consistency mode.
