# Axion Facade and Manifest (Phase 0/1)

Status: embedded facade + manifest core implemented (2026-12-25); optional
capability crates are feature-gated adapters. Profile-driven HA (`ha`/`cluster`
require complete HA config), compiled `analytics` serving APIs, and a standalone
sharded SQL router prototype (`axion-sharding::SqlShardCluster`) are in place;
hybrid planner execution and wiring the sharded SQL router into `axion serve`
remain planned. See [adaptive-plan.md](adaptive-plan.md) for the full roadmap.

## Embedded API (`crates/axion`)

The default `axion` build is `std`-only over workspace kernel crates
(`axion-hal`, `axion-schema`, `axion-storage`, `axion-manifest`). It does not
pull in network, server, Arrow/DataFusion, or external crates.

```rust
use axion::{Axion, Value};

let mut db = Axion::open("./app")?;              // disk directory (default embedded profile)
db.execute_sql("CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL, qty INT NOT NULL)")?;
db.execute_sql("INSERT INTO items VALUES (1, 'widget', 5)")?;

// Transactions, savepoints, checkpoint, and reopen.
db.begin_transaction()?;
db.execute_sql("INSERT INTO items VALUES (2, 'gadget', 3)")?;
db.savepoint("sp1")?;
db.execute_sql("DELETE FROM items WHERE id = 2")?;
db.rollback_to_savepoint("sp1")?;
db.commit_transaction()?;

let rows: Vec<Vec<Value>> = db.query("SELECT id, name FROM items ORDER BY id")?;
db.checkpoint()?;
db.reopen()?;                                    // closes and reopens the on-disk engine

let mem = Axion::open_memory(42)?;               // deterministic SimEnv-backed database
let schema = mem.schema("items").ok();           // catalog inspection
let manifest = db.manifest()?;                   // versioned v1 AxionManifest from live catalog
```

Key APIs:

- `Axion::open(path)`, `open_with_profile(path, "server,sync")`
- `Axion::open_memory(seed)`, `open_memory_with_profile(seed, profile)`
- `execute_sql(&mut self, sql) -> Result<Vec<QueryResult>, AxionError>`
- `query(&mut self, sql) -> Result<Vec<Vec<Value>>, AxionError>` (last row result; errors on non-row SQL)
- `begin_transaction`, `begin_transaction_with_isolation`, `commit_transaction`,
  `rollback_transaction`, `savepoint`, `rollback_to_savepoint`,
  `release_savepoint`, `in_transaction`
- `checkpoint`, `reopen`, `list_tables`, `schema`
- `profile()`, `capabilities()`, `manifest()`
- With Cargo feature `graph` (optional path dep `axion-graph`): `graph()`, `graph_mut()`,
  `save_graph()`, `graph_snapshot_path()`, `execute_graph_query(&GraphQuery)` for the
  deterministic `graph.snap` sidecar in the data dir; `GraphQuery` covers neighbors,
  shortest path (unweighted/weighted), PageRank, and triangles. Disk `reopen()`/fresh opens
  reload the sidecar; `checkpoint()` does not save graph state automatically, and memory handles
  return `MemoryBackendNotPersistent` from `save_graph()`. See [graph.md](graph.md).
- With Cargo feature `compiler` (optional path dep `axion-compiler`):
  `open_with_manifest(path, &AxionManifest)`, `open_memory_with_manifest(seed,
  &AxionManifest)`, `apply_manifest(&mut self, &AxionManifest)`,
  `validate_manifest(&AxionManifest)`, and re-export `axion::compiler`. See
  [compiler.md](compiler.md#facade-integration-axion-feature-compiler).
- With Cargo feature `analytics` (optional path deps `axion-columnar`, `axion-arrow`,
  `axion-lakehouse`): `analytics_query(&mut self, sql)` executes read-only
  `SELECT`/`WITH`/`SHOW`/`EXPLAIN` SQL via a lexical gate and returns
  `AnalyticsQueryResult { columns, rows, ipc_stream }` with a deterministic
  std-only Arrow IPC stream; `analytics_table_batch(table, projection)` exports
  current rows as a projected `axion_columnar::ColumnBatch` plus IPC stream.
  Both APIs fail closed with `CapabilityNotEnabled("analytics")` unless the handle
  profile includes `analytics`. This is an embedded facade API, not a separate
  analytics HTTP/PGWire listener, and it does not integrate the `HybridTable`
  planner/Lakehouse tier.
- `into_engine()` (consumes the handle, returns the owned disk
  `TableEngine<OsEnv>`; in-memory handles return `MemoryBackendNotShareable`)
- `serve(ServeConfig)` / `AxionServer::from_axion` / `AxionServer::from_engine`
  behind the optional `server`/`sql-http` features (see below)
- Errors are unified in `AxionError` (I/O, SQL/schema, manifest, profile and
  capability errors). `AxionManifest` errors are re-exported via
  `axion::manifest`.

Limits of this phase: online backup/restore is not wrapped yet (use
`axion-backup` directly); `reopen` only applies to on-disk handles; the facade
server currently shares one disk engine only (in-memory `SimEnv` handles cannot
be served).

## Unified server surface (`server` / `sql-http` features)

The default embedded build still compiles no server code and adds no
dependencies. Enabling `server` (which implies `sql-http`) adds the facade
server over the same owned disk `TableEngine<OsEnv>` used by PGWire and SQL
HTTP; `sql-http` alone compiles a SQL-HTTP-only surface without linking
PGWire.

```rust
use axion::{Axion, ServeConfig};

let mut db = Axion::open_with_profile("./app", "server,search")?;
db.execute_sql("CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL)")?;
db.execute_sql("INSERT INTO items VALUES (1, 'widget')")?;
let config = ServeConfig::default()
    .with_pg_addr("127.0.0.1:0")          // ephemeral port; default 127.0.0.1:5432
    .with_sql_http_addr("127.0.0.1:0")    // optional SQL HTTP on the same engine
    .with_admin_addr("127.0.0.1:0")       // optional admin surface via PgServer
    .with_sync_addr("127.0.0.1:0");       // optional sync HTTP/WS/SSE (sync feature)
let mut server = db.serve(config)?;       // AxionServer::from_axion / from_engine
let pg_addr = server.pg_addr().unwrap();
let http_addr = server.sql_http_addr().unwrap();
let sync_addr = server.sync_addr().unwrap();
server.flush()?;                          // flush ops state + checkpoint engine
server.stop()?;                           // shared shutdown flag, join/drain, flush, checkpoint
```

- `ServeConfig` fields: `profile: Option<String>`, `pg_addr: Option<String>`,
  `sql_http_addr: Option<String>` (`sql-http` feature), `admin_addr:
  Option<String>`, `pg: PgServerConfig` (`server` feature), `sql_http:
  SqlHttpConfig` (`sql-http` feature), and (`sync` feature) `sync_addr:
  Option<String>`, `sync_data_dir: Option<PathBuf>`, `sync_static_root:
  Option<PathBuf>`. Builders: `with_profile`, `with_pg_addr`, `without_pg`,
  `with_sql_http_addr`, `with_admin_addr`, and (`sync` feature)
  `with_sync_addr`, `with_sync_data_dir`, `with_sync_static_root`. For
  `AxionServer::from_axion`, `profile = None` uses the facade handle's profile
  and `sync_data_dir = None` defaults to `<db data_dir>/sync`; for `from_engine`,
  the profile defaults to `server` and `sync_addr` requires an explicit
  `sync_data_dir` (the engine handle does not carry its directory path).
- Validation runs before any listener is bound and fails closed:
  `Profile::parse_validated` rejects unknown and uncompiled capabilities
  (`UnsupportedCapability`); endpoints not enabled by the profile return
  `CapabilityNotEnabled` (`server` for `pg_addr`/`admin_addr`, `sql-http` for
  `sql_http_addr`); `admin_addr` requires `pg_addr` because admin is served by
  `PgServer`; at least one endpoint is required; a `sql-http`-only build can
  serve `profile = "sql-http"` with `without_pg()`.
- Binding happens synchronously in `from_engine`/`from_axion`, so returned
  endpoint addresses are immediately usable (including ephemeral `:0`), bind
  errors propagate, and there is no background startup race. `profile()`
  exposes the validated profile.
- Shared lifecycle: all frontends use one `shutdown: Arc<AtomicBool>`
  (`shutdown_flag()` returns a clone for external signal handlers;
  `request_shutdown()` sets it without blocking). PGWire, SQL HTTP, and admin
  share the same engine `Arc<Mutex<TableEngine<OsEnv>>>`; the sync authority
  runs its own `SyncAuthority<OsEnv>` over its separate `RowStore`/data dir in
  the same process and shares the shutdown flag, not the SQL engine mutex.
  `is_ready()` is true while listeners are bound and not stopping;
  `is_shutting_down()` reports the flag. SQL HTTP `/health`, sync `/health`
  (`{"ok":true,"seq":N}`), and admin `/health` are readiness HTTP endpoints.
- `stop()` (also called by `Drop`) sets the shutdown flag, stops SQL HTTP and
  admin accept loops, stops/drains the sync server (joins its accept thread and
  wakes SSE streams), joins the PGWire loop (draining within
  `shutdown_grace`), flushes PGWire operational state, checkpoints the SQL
  engine, and drops listeners; `flush()` flushes ops state and checkpoints
  without stopping. Both are idempotent. `stop()` returns an error if a
  listener loop failed/panicked or flush/checkpoint fails.
- Admin uses `PgServer::spawn_admin_http_server_with_shutdown` (same shared
  flag). SQL HTTP uses `SqlHttpServer::bind_shared` /
  `bind_shared_with_shutdown` from `axion-sql-http` so existing
  `SqlHttpServer::bind` callers are unchanged.
- Sync storage relationship (important): the sync authority uses
  `SyncAuthority`/`RowStore` with prefix `sync_auth` under its own data dir
  (`<data_dir>/sync` by default for `Axion::serve`, or `sync_data_dir`). It is
  **not** automatically the same `TableEngine` tables/catalog: rows written
  through SQL/PGWire/SQL HTTP are not sync tables, and sync commits are not SQL
  rows. Sync data is not included in `TableEngine` checkpoints, online backups,
  or HA WAL replication. `sync_static_root` defaults to `sync_data_dir` (no
  implicit repo-root static serving in the facade/CLI; use it explicitly to
  serve the example web client). The sync server preserves `/sync`,
  `/sync/chunked`, `/ws`, `/sync/sse`, `/health`, `/search/*`, and safe static
  file serving.
- Limits of the facade server: one single-writer SQL engine mutex shared by
  PGWire/SQL HTTP/admin; `sync` starts the local-first authority (feature
  `sync`, profile capability `sync`) with a separate plaintext `RowStore`, no
  TLS/auth, and no encrypted-data-dir support yet; `analytics` is compiled and
  profile-validated but this surface does not start an analytics listener (use
  the facade analytics APIs above); `ha`/`cluster` profiles now require complete
  HA configuration and start HA through `axion serve` (legacy `server` + explicit
  `--ha-*` flags still start HA; the sharded SQL router is not yet wired into
  `axion serve`, so `cluster` remains a server+HA composition gate); `search` is validated as a
  compiled/profile capability and works through PGWire's existing `SEARCH` SQL
  routing (and sync `/search/*` uses its own snapshot dir); SQL HTTP has no
  TLS (use loopback or a token, and the CLI enforces a token for non-loopback
  `sql_http_addr`); SQL HTTP connection handler threads are detached, so
  `stop()` joins the accept loop but does not drain in-flight HTTP requests;
  admin accepts stop via the shared flag without a join handle; sync `stop()`
  drains active connections up to 2 s then detaches long-lived handlers.

## Capability profiles and Cargo features

The capability registry (`capability_registry()`) lists id, version,
description, dependencies, Cargo feature gate, maturity status
(`Stable`/`Experimental`/`Planned`), and whether it is compiled in the current
build.

| Profile/capability | Dependencies | Cargo feature | Status | Notes |
| --- | --- | --- | --- | --- |
| `embedded` | — | always compiled | Stable | Row SQL engine, transactions, WAL/LSM |
| `sql-http` | `embedded` | `sql-http` → `axion-sql-http` | Stable | JSON-over-HTTP SQL frontend |
| `server` | `embedded`, `sql-http` | `server` → `axion-pgwire`, `axion-sql-http` | Stable | Local server profile |
| `analytics` | `embedded` | `analytics` → `axion-columnar`, `axion-arrow`, `axion-lakehouse` | Experimental | Compiled crates plus facade `analytics_query`/`analytics_table_batch` Arrow IPC serving APIs; no separate listener or hybrid planner integration |
| `search` | `embedded` | `search` → `axion-search` | Stable | Search index crate compiled |
| `sync` | `embedded` | `sync` → `axion-sync`, `axion-sync-server` | Stable | Sync state machines + HTTP/WS/SSE authority server |
| `ha` | `embedded` | `ha` → `axion-ha` | Stable | Synchronous HA adapter compiled; `ha`/`cluster` profiles require complete HA config and start HA |
| `graph` | `embedded` | `graph` → `axion-graph` | Experimental | Property graph facade/sidecar + typed `GraphQuery`; SQL/PGQ parser/planner not yet wired |
| `cluster` | `server`, `ha` | `server` + `ha` | Planned | Server+HA composition gate requiring complete HA config; standalone sharded SQL router prototype lives in `axion-sharding::SqlShardCluster` (not wired into serve) |
| `full` | all capabilities | all of the above | — | Profile alias expanding to every capability |

Parsing accepts comma- or whitespace-separated tokens (case-insensitive),
resolves dependencies, and defaults to `embedded`. Validation fails closed with
`AxionError::UnsupportedCapability { capability, feature_gate }` when a
requested capability was not compiled. `Capabilities::validate_manifest`
additionally rejects manifests requesting unknown, uncompiled, or
profile-disabled capabilities.

Config resolution helper (`resolve_profile` / `resolve_capabilities`) applies
precedence **CLI > config > environment > default `embedded`**, treating empty
strings as unset:

```rust
let profile = axion::resolve_profile(cli_flag, config_profile, env_profile)?;
```

`axion serve --profile ...` uses this helper with precedence CLI/config >
`AXION_PROFILE` > `server` (the existing serve default, preserving behavior),
and `prepare_serve` calls `Profile::validate` before binding/opening. The CLI
binary enables `axion` features `server`, `search`, `sync`, `ha`, `graph`, and `compiler`;
requesting uncompiled capabilities (`analytics`) fails closed before bind.
Sync starts only when `sync_addr` is set (plaintext RowStore, no TLS/auth); graph serving
over SQL/PGQ is not started by the profile yet (facade graph API only).
`cluster` resolves only as the compiled `server`+`ha` composition gate; no
sharded router or HA service is started by the profile. The `server` profile
remains required because `axion serve` always starts PGWire; `--profile
embedded`/`sql-http` are rejected. SQL HTTP starts only when `sql_http_addr`
is configured (profile `server` resolves `sql-http` automatically). Sync
starts only when `sync_addr` is set and `profile` includes `sync`; the CLI
additionally rejects non-loopback `sync_addr` unless `--allow-insecure` and
fails closed when `data_key_*` encrypted storage is configured (the sync
store is plaintext `OsEnv`). HA still requires `--ha-*` flags (profile
validation does not start HA); analytics/lakehouse remain separate
features/services until later phases.

## AxionManifest v1 (`crates/axion-manifest`)

Deterministic binary format:

```text
"AXMF" | format_version u16 (=1) | payload_len u32 | payload | crc32c u32 (covers header+payload)
```

The payload contains a schema revision, canonical sorted capability list,
canonical table map, and extension metadata. Each table entry stores the
existing `axion_schema::TableSchema` encoded with its compatible schema codec
(validated on decode for duplicate columns/indexes, bad primary key index, and
missing referenced columns) plus:

- `layout`: `Row` (default), `Columnar`, `Hybrid`, `Lakehouse` (external)
- `indexes`: name, kind (`Btree`/`FullText`/`Vector`/`ZoneMap`), columns,
  uniqueness, sorted parameters
- `projections`: name, columns, layout, materialized flag, optional filter
- `policies`: name, kind (`Rls`/`Conflict`/`Consistency`), expression
- `replication`: optional mode (`Sync`/`Async`), factor ≥ 1, read consistency
  (`Strong`/`Snapshot`/`FollowerRead`/`Local`)
- `tiering`: optional hot/warm/cold tier assignment with duplicate tiers rejected
- `retention`: optional positive `max_rows`/`max_age_secs` and `erase_on_delete`
- `extensions`: sorted key/value map for forward-compatible metadata; reserved
  `graph.<name>.snapshot` / `graph.<name>.node.<label>` / `graph.<name>.edge.<label>` keys back
  typed `GraphDescriptor` (`set_graph_descriptor`/`graph_descriptors`, capability `graph`
  required, v1 wire format unchanged)

API: `AxionManifest::new/default`, `validate`, `encode`, `decode`,
`fingerprint` (CRC32C of canonical bytes), `missing_capabilities`. Encoding
sorts descriptor collections by name and rejects duplicate names/validation
errors, so insertion order never changes bytes or fingerprint. Decoding rejects
bad magic, unsupported format versions (fail closed rather than guessing),
checksum mismatches, truncation, trailing bytes, non-canonical/duplicate keys,
invalid UTF-8/tags/booleans, and invalid embedded schemas. Unknown extension keys
are preserved round-trip. Structural format changes require a format version
bump with an explicit migration chain; v1 manifests remain readable by future
versions.

## Contract prototypes (`axion::contracts`)

Documented, not yet wired into `TableEngine`:

- `TableProvider`: schema, layout, primary-key lookup, ordered row scan with
  optional snapshot/projection/limit (columnar batch/search/time-travel methods
  arrive with the hybrid table).
- `StorageTier`: tier kind, synchronization flag, materialization by snapshot
  LSN, compaction.
- `ReplicationLog`: append entry → LSN, read entries after LSN with bound,
  commit LSN.

## Verification

- `cargo test -p axion-manifest` — roundtrip, tamper/checksum, version,
  canonical-order determinism, duplicate/malformed decode rejection.
- `cargo test -p axion` — embedded CRUD/tx/savepoints/checkpoint/reopen/memory,
  profile parsing/dependency closure/compiled validation, manifest validation,
  config precedence, contract stubs.
- `cargo test -p axion --features server --test server` — in-process PGWire +
  SQL HTTP shared-table visibility both directions, `/health` readiness,
  profile gating (disabled/uncompiled/admin-without-PG), shared shutdown,
  checkpoint/reopen persistence, and `MemoryBackendNotShareable`;
  `--features sql-http` covers the SQL-HTTP-only surface.
- Feature-matrix compile checks: default (embedded), and each optional feature
  (`search`, `sync`, `ha`, `graph`, `analytics`, `sql-http`, `server`,
  `compiler`). The profile test asserts compiled flags track the actual Cargo
  feature set.
- `cargo test -p axion --features graph` — graph facade capability gating, memory
  queries/capability mismatch, sidecar save/checkpoint/reopen/fresh-open persistence,
  corrupt-sidecar fail-closed open, manifest graph descriptor roundtrip; default
  feature build confirms `graph` fails closed and stays dependency-free.
- `cargo test -p axion --features compiler` — manifest-driven open/apply,
  SQL DDL round-trip, capability/profile mismatch and malformed manifest fail-
  closed behavior (see [compiler.md](compiler.md)).
- `cargo test -p axion --features analytics` — `analytics_query` read-only SQL
  gate/Arrow IPC stream determinism, projected `analytics_table_batch`, and
  capability/profile fail-closed behavior (`tests/analytics.rs`).
- `axion-cli` compiler tests (`tests/compiler_cli.rs`) cover `axion compile
  --manifest-out`/`--manifest-stdout`, `axion manifest validate`, and `axion
  schema apply` round-trip/reopen and fail-closed errors; serve tests cover
  strict JSON/CLI parsing for `profile`,
  `sql_http_*`, profile compile validation, `server,analytics` validation,
  profile-driven HA requirement (missing/partial `server,ha`/`cluster` config
  fails closed; complete config starts HA; legacy `server`+`--ha-*` preserved),
  token/loopback/limit fail-closed rules, and a shared-engine SQL HTTP smoke request.
