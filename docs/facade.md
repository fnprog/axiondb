# Axion Facade and Manifest (Phase 0/1)

Status: embedded facade + manifest core implemented (2026-12-25); optional
capability crates are feature-gated adapters. Normal-SQL hybrid routing is wired
in the facade behind optional `hybrid`/`hybrid-lakehouse` features; profile-driven
HA (`ha`/`cluster` require complete HA config), compiled `analytics` serving APIs,
and a sharded SQL router (`axion-sharding::SqlShardCluster`, including physical
online SQL row resharding and a quorum-replicated coordinator journal) is in
place. PGWire/SQL HTTP/analytics server frontends route eligible hybrid SELECTs
when profile `hybrid` is active (via the shared `HybridServerRouter`), and the
separate read-only analytics HTTP listener (`analytics_addr`) is wired into
`AxionServer`/`axion serve`. Sharded SQL is exposed over SQL HTTP and PostgreSQL Wire
Protocol through `axion` feature `cluster` (`ShardedSqlServer`) and `axion serve
--profile cluster` with `cluster_*` options, with optional networked Raft
metadata/2PC control plane and bounded synchronous shard replication; see the
sharded section below. See [adaptive-plan.md](adaptive-plan.md) for the full
roadmap.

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
  shortest path (unweighted/weighted), PageRank, and triangles. `execute_graph_sql(&str)`/
  `execute_graph_sql_script(&str)` execute bounded SQL/PGQ scripts (`MATCH`/`OPTIONAL
  MATCH`/`WITH`/`UNION [ALL]`/`CALL GRAPH`, scalar expressions/functions, aggregates with
  implicit grouping, variable-length simple paths, `CREATE`/`DELETE`/`SET` node/edge,
  `BEGIN`/`COMMIT`/`ROLLBACK`/savepoints) returning `GraphSqlResult` (last) or all results;
  `prepare_graph_sql`/`plan_prepared_graph_sql`/`execute_prepared_graph_sql(_script)` expose
  prepared/normalized plans. `plan_graph_sql(&str)` returns a `GraphSqlPlan` routing
  supported graph statements to `Graph` and non-graph/unsupported forms to `RowFallback`
  with diagnostics. Disk `reopen()`/fresh opens reload the sidecar; committed graph SQL
  mutations auto-save `graph.snap` (save failure restores in-memory state), while typed
  `graph_mut()` mutations still require `save_graph()`; memory handles return
  `MemoryBackendNotPersistent` from `save_graph()`. `GraphSqlService`/`GraphSidecar`/
  `OsGraphSidecar` provide the shared graph backend used by PGWire/SQL HTTP hooks (and can
  be passed to `ServeConfig::with_graph_service`). See [graph.md](graph.md).
- With Cargo feature `analytics` (optional path deps `axion-columnar`, `axion-arrow`,
  `axion-lakehouse`): `analytics_query(&mut self, sql)` executes strictly
  validated single-statement read-only `SELECT`/`WITH`/`SHOW`/`EXPLAIN` SQL and
  returns `AnalyticsQueryResult { columns, rows, ipc_stream, route_path, route_reason,
  fallback_reason }` with a deterministic std-only Arrow IPC stream. The validator tokenizes
  SQL with comment/string/quoted-identifier awareness, rejects multi-statement text,
  unterminated literals/comments, and mutating/transaction/DDL keywords anywhere
  (including CTE write smuggling and `SELECT INTO`), while allowing keywords
  inside string literals and `CASE ... END`; with profile `hybrid` eligible single-table
  SELECTs execute through the warm/cold routed path and report route/fallback metadata
  (`columnar`/`cold`/`row`). `analytics_table_batch(table, projection)` exports
  current rows as a projected `axion_columnar::ColumnBatch` plus IPC stream.
  Both APIs fail closed with `CapabilityNotEnabled("analytics")` unless the handle
  profile includes `analytics`. Optional Cargo feature `analytics-parquet` (off-by-default,
  implies `analytics`) adds `analytics_table_parquet(table, projection)` and the HTTP
  `POST /export-parquet` endpoint (`{"table":"t","projection":["id",...]}` → Parquet bytes
  preserving `axion.primary_key`; `axion-cli` exposes `analytics-parquet` and
  `lakehouse-parquet` enables it). The separate HTTP listener below is opt-in
  (`analytics_addr`); responses include `route` JSON and `X-Axion-Route` Arrow headers, and
  `/metadata` advertises `parquet-export`/`/export-parquet` only when compiled in.
- With Cargo feature `hybrid` (optional path dep `axion-hybrid`; `hybrid-lakehouse`
  also enables its cold lakehouse tier): capability/profile `hybrid`, normal
  `execute_sql`/`query` routing for eligible single-table SELECTs, `execute_sql_routed`,
  `execute_sql_with_row_filters`, `query_routed`, `query_routed_with_consistency`,
  `query_routed_with_row_filters`, `refresh_hybrid(table)`, `hybrid_stats(table)`,
  `set_hybrid_policy`, and (`hybrid-lakehouse`) `refresh_hybrid_cold(table)`. Disk/memory
  reopen, transactions, checkpoint, RLS row filters, and schema errors preserve row-engine
  semantics. See [hybrid-table.md](hybrid-table.md#facade-and-normal-sql-wiring-axion-features-hybrid--hybrid-lakehouse).
- With Cargo feature `compiler` (optional path dep `axion-compiler`):
  `open_with_manifest(path, &AxionManifest)`, `open_memory_with_manifest(seed,
  &AxionManifest)`, `apply_manifest(&mut self, &AxionManifest)`,
  `validate_manifest(&AxionManifest)`, `advisor_manifest`, `advisor_stats`,
  `advisor_history`, `advisor_audit`, `advisor_plan`, `advisor_apply`,
  `advisor_create_job`, `advisor_step`, `advisor_run`, `advisor_status`,
  `advisor_job`, `advisor_cancel`, `advisor_record_sql`,
  `advisor_record_stats` (state persists atomically to `<data_dir>/advisor.state`),
  and re-export `axion::compiler`. See
  [compiler.md](compiler.md#facade-integration-axion-feature-compiler).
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
be served). With profile `hybrid`, facade `execute_sql`/`query`/`query_routed`
route eligible single-table SELECTs, and `AxionServer`/`axion serve` now keep a
shared `HybridServerRouter` (placeholder engine swapped in under the shared
engine mutex) so PGWire, SQL HTTP, the analytics listener, and CLI serve route
eligible single-table `SELECT`s through `HybridTable` warm/cold paths with
`Auto` consistency; writes, transactions, row filters, search SQL, and
non-SELECT/ineligible shapes fall back to the authoritative row engine. Route
counters/last path are exposed by `AxionServer::hybrid_route_stats`;
`AxionServer::refresh_hybrid[_cold]`/`hybrid_stats` mutate/read the shared
hybrid state. Raw `Axion::into_engine` still returns only the row engine
(documented in [hybrid-table.md](hybrid-table.md)).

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
    .with_analytics_addr("127.0.0.1:0")   // optional read-only analytics HTTP (analytics feature)
    .with_sync_addr("127.0.0.1:0");       // optional sync HTTP/WS/SSE (sync feature)
let mut server = db.serve(config)?;       // AxionServer::from_axion / from_engine
let pg_addr = server.pg_addr().unwrap();
let http_addr = server.sql_http_addr().unwrap();
let analytics_addr = server.analytics_addr().unwrap();
let sync_addr = server.sync_addr().unwrap();
server.flush()?;                          // flush ops state + checkpoint engine
server.stop()?;                           // shared shutdown flag, join/drain, flush, checkpoint
```

- `ServeConfig` fields: `profile: Option<String>`, `pg_addr: Option<String>`,
  `sql_http_addr: Option<String>` (`sql-http` feature), `admin_addr:
  Option<String>`, `pg: PgServerConfig` (`server` feature), `sql_http:
  SqlHttpConfig` (`sql-http` feature), (`analytics` feature) `analytics_addr:
  Option<String>`, `analytics_auth_token: Option<String>`, `analytics:
  AnalyticsHttpConfig`, and (`sync` feature) `sync_addr: Option<String>`,
  `sync_data_dir: Option<PathBuf>`, `sync_static_root: Option<PathBuf>`. Builders: `with_profile`, `with_pg_addr`, `without_pg`,
  `with_sql_http_addr`, `with_admin_addr`, (`analytics` feature)
  `with_analytics_addr`, `with_analytics_auth_token`, and (`sync` feature)
  `with_sync_addr`, `with_sync_data_dir`, `with_sync_static_root`. For
  `AxionServer::from_axion`, `profile = None` uses the facade handle's profile
  and `sync_data_dir = None` defaults to `<db data_dir>/sync`; for `from_engine`,
  the profile defaults to `server` and `sync_addr` requires an explicit
  `sync_data_dir` (the engine handle does not carry its directory path).
- Validation runs before any listener is bound and fails closed:
  `Profile::parse_validated` rejects unknown and uncompiled capabilities
  (`UnsupportedCapability`); endpoints not enabled by the profile return
  `CapabilityNotEnabled` (`server` for `pg_addr`/`admin_addr`, `sql-http` for
  `sql_http_addr`, `analytics` for `analytics_addr`); `admin_addr` requires
  `pg_addr` because admin is served by `PgServer`; analytics-only endpoints
  work with `without_pg()` and a profile containing `analytics`; non-loopback
  `analytics_addr` fails closed without `analytics_auth_token` or a configured
  `tls_cert`/`tls_key` pair (analytics HTTP is TLS-only when TLS is configured, otherwise
  plaintext loopback/token-gated), and analytics options without `analytics_addr` are rejected; at
  least one endpoint is required. If the validated profile includes `hybrid`,
  the server builds one shared `HybridServerRouter` (placeholder engine plus
  sidecar state) and passes routing hooks to PGWire/SQL HTTP/analytics while
  keeping the single authoritative `TableEngine` mutex for all writes,
  transactions, HA WAL capture, backup, and sync mirroring.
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
  `bind_shared_with_shutdown` / `bind_shared_with_shutdown_and_router` from
  `axion-sql-http` so existing `SqlHttpServer::bind` callers are unchanged, and
  PGWire adds `PgServer::bind_with_config_and_router`. The opt-in analytics
  listener (`AnalyticsHttpServer`, `analytics_addr`) shares the same engine and
  shutdown flag and exposes read-only modes: `POST /query` (JSON request
  `{"sql":...,"max_rows":N}` -> JSON `{columns,rows,row_count,truncated}`),
  `POST /query-arrow` and `POST /adbc` alias (same request -> deterministic
  Arrow IPC stream with `X-Axion-IPC-Format`/`X-Axion-Row-Count`/
  `X-Axion-Truncated` headers), `GET /metadata`, and public `GET /health`. It
  applies the strict read-only SQL validator, requires `Authorization: Bearer`
  or `X-API-Key` on every endpoint except `/health` when `analytics_auth_token`
  is set, and enforces request/SQL/result/response limits. Client modes are
  exact: JSON-over-HTTP and Arrow IPC stream over HTTP/1.1; there is no ADBC
  driver, TLS termination, SQL parameters in analytics requests, or write
  endpoint.
- Sync storage relationship and SQL bridge: the sync authority still uses
  `SyncAuthority`/`RowStore` with prefix `sync_auth` under its own data dir
  (`<data_dir>/sync` by default for `Axion::serve`, or `sync_data_dir`), but the
  facade attaches `axion_sync_server::bridge::SqlSyncMirror` over the shared
  `TableEngine`: accepted sync row post-images and authority seq are mirrored
  into deterministic SQL tables `axion_sync_rows`/`axion_sync_meta`; complete
  durable authority state (immutable history, accepted commit dedupe log,
  query/subscription/CVR metadata, maintained views, policies, schemas/lenses/
  strategies, parked/prepared commits) into `axion_sync_state`; search snapshots
  into `axion_sync_search`; and a CRC32C/format-versioned `axion_sync_bridge_meta`
  digest, all using typed declarative row writes (never SQL/client-mutator
  replay), so they are included in SQL checkpoints, online backup/restore, and
  HA WAL replication when the primary mirror captures frames. Startup verifies
  checksums/format, reconciles a lagging mirror from the authority, restores an
  empty authority + missing search snapshots from the SQL mirror (including
  history/dedupe/query metadata/policies/schemas), rejects partial/tampered
  mirror tables, and fails closed on corruption, divergence, or a SQL mirror seq
  ahead of the authority. A mirror apply failure after authority acceptance
  records durable pending retry state (`.axion-sync-mirror.pending`) and fails
  closed; the next request/health check automatically reconciles from the
  durable authority/search state without restart (or stays degraded closed),
  and rows written directly through SQL/PGWire/SQL HTTP are still separate
  tables. `sync_static_root` defaults to `sync_data_dir` (no
  implicit repo-root static serving in the facade/CLI; use it explicitly to
  serve the example web client). The sync server preserves `/sync`,
  `/sync/chunked`, `/ws`, `/sync/sse`, `/health`, `/search/*`, and safe static
  file serving; with `sync_auth_token` set every endpoint except `GET /health`
  requires `Authorization: Bearer <token>` (constant-time SHA-256 compare);
  `sync_tls_cert`/`sync_tls_key` make the listener rustls TLS-only with no
  plaintext fallback; `sync_tls_ca` plus `sync_tls_require_client_auth` add
  client-certificate verification/mTLS (require fails closed without CA);
  `sync_auth_max_failures`/`sync_auth_failure_window_secs`/`sync_auth_lockout_secs`
  (default 10/300/30, max-failures 0 disables) bound per-peer failed-auth state
  and return 429 on lockout; `sync_data_key` encrypts the authority store and
  search snapshots via `axion-crypto::EncryptedEnv` with a fail-closed mode
  marker. Sync TLS cert/key/CA/require can be swapped on `SyncServer::reload_tls`
  and through `axion serve` SIGHUP for new connections; existing connections
  keep their session. Builders include `with_sync_tls_client_ca(ca, require)`
  and `with_sync_auth_rate_limit(max, window, lockout)`; CLI JSON/flag names are
  `sync_tls_ca`, `sync_tls_require`, `sync_auth_max_failures`,
  `sync_auth_failure_window_secs`, `sync_auth_lockout_secs`.
- Limits of the facade server: one single-writer SQL engine mutex shared by
  PGWire/SQL HTTP/analytics/admin; `sync` starts the local-first authority (feature
  `sync`, profile capability `sync`) with optional bearer auth, rustls TLS,
  encrypted store, and the SQL mirror bridge (default XChaCha20-Poly1305 for
  `sync_data_key`; facade does not start HA itself, so mirrored writes are only
  WAL-replicated when CLI `--ha-*` attaches the primary replicator); `analytics`
  is compiled and profile-validated but this surface does not start an analytics
  listener (use the facade analytics APIs above); `ha`/`cluster` profiles require
  complete HA configuration and start HA through `axion serve` when no sharded
  cluster options are configured (legacy `server` + explicit `--ha-*` flags still
  start HA; `--profile cluster` with `cluster_*` options starts the dedicated
  sharded SQL HTTP frontend instead); `search`
  is validated as a compiled/profile capability and works through PGWire's
  existing `SEARCH` SQL routing (and sync `/search/*` uses its own snapshot dir);
  SQL HTTP is TLS-only when `tls_cert`/`tls_key` (or `SqlHttpConfig::with_tls`) are configured,
  otherwise plaintext (use loopback or a token; the CLI requires a token or TLS for
  non-loopback `sql_http_addr`); SQL HTTP `stop()`/`Drop` joins the accept loop and
  drains active connection handlers up to `drain_timeout` (default 5 s; handlers still
  blocked past the deadline are left to their socket timeouts);
  admin accepts stop via the shared flag without a join handle; analytics HTTP drains
  active handlers the same way (default 5 s) before the accept loop returns; sync `stop()` drains active
  connections up to 2 s then detaches long-lived handlers. Hybrid server routing
  is limited to the conservative single-statement SELECT subset with `Auto`
  consistency; active transactions, row filters, search SQL, writes, and
  ineligible shapes execute on the authoritative row path, and the router
  reloads sidecar manifests from the data directory on server startup (route
  counters start at zero).

## Sharded SQL frontend (`cluster` feature + `serve` profile)

Enabling optional Cargo feature `cluster` (implies `server` + `ha` and adds the
optional path dependency `axion-sharding`; default embedded builds stay
dependency-free) exposes `axion::ShardedSqlServer` / `ShardedClusterServeConfig`
/ `ShardedPgConfig` / `ShardedClusterNodeServeConfig` and `axion serve --profile
cluster` sharded mode. Sharded mode is selected unambiguously when any `cluster_*`
option is present; without those options, `profile=cluster` / `server,ha` keeps
the existing complete-HA-config requirement and HA startup.

- Config: `cluster_http_addr` and/or `cluster_pg_addr` (at least one listener),
  `cluster_shard_count` (`> 0`, `<= 1024`; default shard dirs
  `<cluster_data_dir>/shard-0..N-1`), `cluster_data_dir` (default
  `<data_dir>/cluster`), optional explicit `cluster_shard_dirs` (count must match
  if both set), optional `cluster_coordinator_dirs` (mirrored coordinator journal
  dirs, majority quorum; default `<cluster_data_dir>/coordinator`). SQL HTTP
  reuses `sql_http_token*`, `sql_http_read_only`, and `sql_http_max_*` for
  bearer/X-API-Key auth, read-only enforcement, and request/SQL/row/response/
  statement limits. PGWire reuses `users`/`user_file`, `tls_cert`/`tls_key`/
  `require_tls`, `require_auth`, JWT/OIDC/LDAP settings, `max_connections`,
  socket timeouts, SCRAM/RBAC/RLS policy checks and QoS/quotas; `sql_http_max_sql_bytes`
  also caps sharded PGWire SQL text. `cluster_control_addr` + `cluster_node_id`
  (plus optional `cluster_peers` `id=addr` list, `cluster_token*`, and
  `cluster_control_data_dir`, default `<cluster_data_dir>/control-<node_id>`)
  enable the networked control plane. `cluster_shard_replicas` (`shard=addr`
  entries) and `cluster_replica_token*` enable synchronous shard replication;
  `axion cluster replica --shard <n> --addr <host:port> --data-dir <dir>
  [--tls-cert <pem> --tls-key <pem>]` launches a replica process. When
  `tls_cert`/`tls_key` are configured, the control-plane listener, peer RPCs,
  client/bridge transports, and configured shard replicas are TLS-only with
  certificate verification; `cluster_tls_ca` (JSON/`--cluster-tls-ca`) supplies
  the CA bundle for peer verification (default: system roots), and replica/status
  TLS flags use `--tls-cert`/`--tls-key`/`--tls-ca`/`--tls-server-name`.
- SQL HTTP frontend: dedicated SQL HTTP listener (not the single-engine SQL
  HTTP listener): `POST /query` accepts `{"sql":"...","max_rows":N}` (no
  positional `params`; inline literals), `GET /health` is public, and
  `GET /metadata` / `GET /tables` describe the sharded instance/limits/tables
  (internal `__axion_sql_*` tables hidden); `/metadata` includes `control_plane`
  diagnostics when enabled. It serves the documented `SqlShardCluster` subset:
  PK-keyed INSERT/UPDATE/DELETE, broadcast CREATE/DROP TABLE, scatter SELECT with
  ORDER/LIMIT/OFFSET/DISTINCT, mergeable COUNT/SUM/MIN/MAX/AVG/GROUP BY;
  joins/CTEs/subqueries/set ops/HAVING/non-PK DML/expression aggregates fail
  closed.
- PGWire frontend: `axion-pgwire::PgBackendServer` exposes the same protocol
  connection frontend as `PgServer` (startup, SCRAM/API-key/JWT/LDAP/TLS auth,
  RBAC/RLS policy checks, simple + extended query protocol, positional
  parameters, COPY, QoS/audit/metrics) with SQL execution delegated to a
  callback. Sharded PGWire serves the same `SqlShardCluster` SQL subset with
  simple/extended queries/params and text/CSV `COPY TO/FROM` (including buffered
  transaction participation and quoted table/column identifiers); SQLSTATEs map unsupported statements to
  `0A000`, conflict to `40001`, invalid transaction state to `25001`, read-only/
  permission/RLS rejection to `42501`, transaction-aborted to `25P02`, and
  common router SQL errors heuristically to `23505`/`23502`/`42P01`/`42601`.
  `BEGIN`/`COMMIT`/`ROLLBACK` are handled per connection: buffered DML commits
  atomically through `SqlShardCluster::execute_transaction` (shard-local engine
  transaction or cross-shard 2PC via the coordinator journal); SELECTs see only
  committed state; `SAVEPOINT`/`ROLLBACK TO [SAVEPOINT]`/`RELEASE [SAVEPOINT]`
  track buffered DML positions and rollback-to-savepoint clears the aborted
  transaction state; DDL-only transactions buffer `CREATE`/`DROP` statements
  and commit them atomically across all shards at COMMIT (rolling all shards
  back on any failure, with savepoints able to discard pending DDL), while
  mixing DDL with DML or reading pending DDL fails closed with `0A000`;
  buffered DML command tags are generic until COMMIT; aborted transactions reject
  further statements until ROLLBACK; at most 4096 session states are retained
  (idle entries cleared). Sessions buffer client-side; commit serializes on the
  cluster mutex and there is no MVCC conflict isolation beyond last-writer-wins/
  prepared-txn exclusion. RLS/tenant policies are rejected fail-closed (`42501`)
  rather than silently ignored. Durable API-key/audit/quota/metrics state files
  and admin listeners/tokens are not supported in sharded cluster mode; PGWire
  does not use the group-committer queue (`max_pending_queries` unused), and
  sharded mode has no SIGHUP reload.
- Networked control plane (`axion-sharding::control`): a deterministic Raft
  metadata/journal group over std TCP using `axion-consensus::RaftNode` on
  `OsEnv` per node with persisted WAL/hard state/snapshots and
  `InstallSnapshot` catch-up; committed log entries apply a `ClusterMetadata`
  state machine (membership metadata, versioned routing table, coordinator 2PC
  intents/decisions, txn-id high-water, revision). Writes commit through Raft
  quorum; metadata/journal reads use a quorum-confirmed barrier log entry;
  leader election/failover, client NotLeader redirection/address retry,
  crash/restart replay, snapshot compaction (default every 32 entries and on
  shutdown), snapshot-install catch-up (workers materialize the replicated
  `ClusterMetadata` snapshot before applying suffix entries), and
  quorum-loss fail-closed behavior are implemented. Client-facing
  APIs: `ControlPlaneClient` (`status`, `metadata`, `propose`, `allocate_txn_id`,
  `put_intent`, `delete_intent`, `set_routing_table`, `upsert_member`,
  `remove_member`) and `RemoteCoordinator` attached to `SqlShardCluster` via
  `open_disk_dirs_with_network`/`from_envs_with_network`, which routes 2PC
  intents/decisions/high-water and routing-table updates through the control
  plane instead of only local mirrored dirs. Bounds: active Raft voter set is
  fixed at startup (membership commands replicate metadata/placement, not joint
  consensus voter reconfiguration); there is one TCP connection/request per RPC,
  no batching/pipelining, a 4MiB command/payload and 8MiB frame limit, pending
  requests cap/timeout, and reads pay a barrier log entry (no ReadIndex lease
  optimization). Control-plane wire auth is an optional shared token checked in
  constant time (peer/client frames); non-loopback listener/peer config fails
  closed without a token. With the optional `tls` feature and
  `ControlPlaneConfig::with_tls(server, client, server_name)`, the listener,
  peer RPCs, and clients are TLS-only (no plaintext fallback) using rustls
  certificate verification; tokens remain required for non-loopback listeners
  and peers, and there is still no application-frame replay protection beyond
  TLS, so use loopback or a trusted TLS network. Local pending reshard
  progress still lives in local coordinator dirs while completed routing-table
  versions replicate through the control plane.
- Bounded synchronous shard replication (`axion-sharding::shard_replica`):
  `TcpShardReplicator`/`ShardReplicaServer` capture exact per-shard WAL frames
  after mutations (execute_sql/transactions/prepare/commit/abort/recover/reshard),
  ship them synchronously over framed TCP, and require a majority of configured
  replicas together with the primary (`(n+1)/2` acks for `n` replicas) before
  returning success. Replicas own `TableEngine<OsEnv>` data dirs with the primary
  shard engine prefix (`axion_sql_shard_N`), apply raw WAL frames with LSN
  continuity checks and flush, and bootstrap from an exported CRC32C snapshot
  when behind (on the next replicated mutation; no background catch-up).
  Non-loopback replica addrs require `cluster_replica_token` (shared token);
  with the optional `tls` feature, `ShardReplicaConfig::tls_server` and
  `TcpShardReplicator::with_tls` make the listener/client transports TLS-only
  with certificate verification (CLI `tls_cert`/`tls_key` + `cluster_tls_ca`, or
  replica `--tls-cert`/`--tls-key`). Replication failure fails closed but the local primary engine
  may already have applied the mutation (no rollback; operator repair/retry or
  snapshot catch-up is required); replicas are failover copies and do not serve
  SQL reads; promotion is manual (stop the replica server and point a new
  primary's `cluster_shard_dirs` at the replica dirs); there is no automatic
  shard-group election/failover or cascading replication.
- Safety/lifecycle: sharded mode requires profile `cluster` (compiled
  capability), fails closed if combined with HA options, `sql_http_addr`,
  admin/sync listeners, `data_key_*` encryption, or online backup options;
  non-loopback `cluster_http_addr` requires `sql_http_token` or TLS (`tls_cert`/`tls_key`;
  sharded SQL HTTP is TLS-only when configured);
  non-loopback `cluster_pg_addr` requires TLS with `require_tls` or explicit
  `--allow-insecure`; non-loopback control-plane/shard-replica listeners require
  tokens (TLS is additionally TLS-only when configured). SIGINT/SIGTERM stops accepting, drains in-flight HTTP requests and
  active PGWire connections up to `shutdown_grace_ms` (detaching beyond),
  checkpoints shard engines, then stops the control-plane node; SIGHUP reload is
  not implemented in sharded mode. `axion cluster status --addr ... [--token*]
  [--tls-ca <pem>] [--tls-server-name <name>] [--json]` prints per-node topology/leader/term/epoch/commit/applied/log/
  snapshot/metadata revision/routing version/high-water/intent/member/quorum
  diagnostics.
- Remaining limits: SQL subset above; online SQL resharding is exposed through
  `SqlShardCluster` library APIs (`begin_reshard`/`reshard_copy_snapshot`/
  `reshard_cutover`/`reshard_cleanup`/`run_reshard`), not HTTP/PG admin; it
  requires single-PK user tables, one reshard operation in flight, and staging
  tables are columns-only; sharded SQL server does not support
  joins/CTEs/subqueries/set ops/HAVING/params over SQL HTTP; sharded PGWire has
  no mixed DDL+DML transactions, reads of pending DDL, or isolation beyond
  committed reads + buffered commit (savepoints cover buffered DML only; COPY
  text/CSV and DDL-only CREATE/DROP transactions work); control plane has no dynamic voter reconfiguration/automatic snapshot
  restore after state loss (TLS is available only when configured; token
  authentication remains required for non-loopback listeners/peers); shard
  replication is bounded manual-failover WAL/snapshot mirroring without replica
  reads or automatic failover.

## Capability profiles and Cargo features

The capability registry (`capability_registry()`) lists id, version,
description, dependencies, Cargo feature gate, maturity status
(`Stable`/`Experimental`/`Planned`), and whether it is compiled in the current
build.

| Profile/capability | Dependencies | Cargo feature | Status | Notes |
| --- | --- | --- | --- | --- |
| `embedded` | — | always compiled | Stable | Row SQL engine, transactions, WAL/LSM |
| `sql-http` | `embedded` | `sql-http` → `axion-sql-http` (`tls` feature adds optional rustls TLS) | Stable | JSON-over-HTTP SQL frontend; TLS-only when `SqlHttpConfig::with_tls`/`ServeConfig` `tls_cert`+`tls_key` configured |
| `server` | `embedded`, `sql-http` | `server` → `axion-pgwire`, `axion-sql-http` | Stable | Local server profile |
| `analytics` | `embedded` | `analytics` → `axion-columnar`, `axion-arrow`, `axion-lakehouse`; `analytics-parquet` also enables Parquet | Experimental | Strict read-only SQL validation + facade `analytics_query`/`analytics_table_batch` Arrow IPC APIs (with hybrid route metadata), optional `analytics-parquet` facade/HTTP Parquet export, and opt-in `analytics_addr` HTTP listener (JSON rows + Arrow IPC stream + optional `/export-parquet`, bearer token, loopback/token or TLS fail-closed; optional TLS via `AnalyticsHttpConfig::with_tls_config`/`ServeConfig` `tls_cert`+`tls_key`; routes hybrid warm/cold when profile also has `hybrid`; no bound params/multi-statement) |
| `search` | `embedded` | `search` → `axion-search` | Stable | Search index crate compiled |
| `sync` | `embedded` | `sync` → `axion-sync`, `axion-sync-server` | Stable | Sync state machines + HTTP/WS/SSE authority server with optional auth/TLS/encryption and SQL mirror bridge |
| `ha` | `embedded` | `ha` → `axion-ha` | Stable | Synchronous HA adapter compiled; `ha`/`cluster` profiles require complete HA config and start HA when no sharded `cluster_*` options are present (sharded profile `cluster` starts the dedicated SQL HTTP frontend instead) |
| `graph` | `embedded` | `graph` → `axion-graph` | Experimental | Property graph facade/sidecar + typed `GraphQuery` + bounded SQL/PGQ/Cypher-like engine (pattern-level SET/DELETE, DISTINCT/GROUP BY/HAVING, CASE/IN/LIKE/BETWEEN/IS, list/map indexing, correlated EXISTS, MERGE NODE/EDGE, label DDL with optional property schemas, `$param` bindings, WITH ORDER/LIMIT/OFFSET, UNION type checks, snapshot v2 catalog with v1 decode, mutations/transactions/prepared plans, CLI `axion graph query|exec|plan --param`); PGWire/SQL HTTP hooks route graph SQL when profile includes `graph` with RBAC/read-only/RLS fail-closed checks (no SQL-table joins/full Cypher/general subqueries, no graph WAL/HA replication) |
| `hybrid` | `embedded` | `hybrid` → `axion-hybrid` (`hybrid-lakehouse` adds cold tier) | Experimental | Facade normal-SQL routing to warm/cold projections plus shared `HybridServerRouter` routing for PGWire/SQL HTTP/analytics/`axion serve` single-table SELECTs; writes/txns/row filters fall back to row engine |
| `cluster` | `server`, `ha` | `cluster` (implies `server` + `ha`, adds `axion-sharding`) | Experimental | Sharded SQL HTTP (TLS-only when `tls_cert`/`tls_key` configured) and/or PGWire frontend over `SqlShardCluster` with disk shards, optional networked Raft metadata/2PC control plane, and bounded synchronous shard replication (`cluster_http_addr`/`cluster_pg_addr`/`cluster_control_*`/`cluster_shard_replicas`); PGWire reuses SCRAM/TLS/RBAC/extended query/params, explicit txns buffer and commit via 2PC; limits documented above; without sharded options `cluster` remains the server+HA composition gate requiring complete HA config |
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
binary enables `axion` features `server`, `search`, `sync`, `ha`, `analytics`, `graph`,
`compiler`, `hybrid`, and `hybrid-lakehouse`; requesting uncompiled capabilities fails closed before bind.
Sync starts only when `sync_addr` is set (plaintext by default; bearer token/TLS/encrypted store via `sync_token*`/`sync_tls_*`/`data_key_*`; SQL mirror enabled);
graph SQL/PGQ is available through the embedded facade (`execute_graph_sql(_script)`/`plan_graph_sql`/prepared plans), the CLI
`axion graph query|exec|plan` subcommand, and PGWire/SQL HTTP (`POST /query` dispatch plus
`POST /graph/query`) when the profile includes `graph` (e.g. `server,graph`); `AxionServer`
and CLI `axion serve` install a shared `GraphSqlService` sidecar backend, enforce
read-only/RBAC/RLS fail-closed policy decisions, and auto-persist committed graph mutations.
`ha`/`cluster` profiles require complete `--ha-*` configuration and start HA when
no `cluster_*` sharded options are configured; with `cluster_*` options, profile
`cluster` starts the sharded SQL HTTP frontend (see previous section). The `server` profile
remains required because `axion serve` always starts PGWire; `--profile
embedded`/`sql-http` are rejected. SQL HTTP starts only when `sql_http_addr`
is configured (profile `server` resolves `sql-http` automatically). Sync
starts only when `sync_addr` is set and `profile` includes `sync`; the CLI
additionally rejects non-loopback `sync_addr` unless a sync bearer token or
sync TLS is configured (or `--allow-insecure`), encrypts the sync store/search
snapshots when `data_key_file`/`data_key_env` is set (same key/cipher as the
engine; fails closed without the key on an encrypted store), and mirrors sync
rows into SQL tables for backup/HA. `ha`/`cluster` profiles require complete
`--ha-*` configuration and start HA when no `cluster_*` sharded options are
configured; legacy `server` with explicit `--ha-*` flags remains supported; with
`cluster_*` options, profile `cluster` starts the dedicated sharded SQL HTTP
frontend. Analytics is compiled and profile-validated; `axion serve
--analytics-addr ...` (or strict config key `analytics_addr`, optional
`analytics_token`/`_file`/`_env`) starts the separate read-only analytics HTTP
listener only when profile includes `analytics` (non-loopback requires an
analytics token or TLS via `tls_cert`/`tls_key`; TLS-only when configured),
serving JSON rows or Arrow IPC for strictly validated
read-only SQL, and routes eligible SELECTs through `HybridTable` when profile
also includes `hybrid` (warm/cold tier). Lakehouse remains a separate tier/API
feature until later phases.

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
`decode_with_migration`, `migrate`, `fingerprint` (CRC32C of canonical bytes),
`missing_capabilities`; `SUPPORTED_MANIFEST_FORMAT_VERSIONS = &[1]`.
Encoding sorts descriptor collections by name and rejects duplicate
names/validation errors (including materialized projections using `Row`
layout), so insertion order never changes bytes or fingerprint. Decoding runs
the explicit envelope migration pipeline: version 0/unknown/newer versions fail
closed (`UnsupportedVersion`), checksums/truncation/trailing bytes/non-canonical
or duplicate keys/invalid UTF-8/tags/booleans/embedded schemas are rejected,
and older supported versions would be migrated through the ordered `MIGRATIONS`
chain before canonical decode/validation (`ManifestMigrationReport`). v1 is
current so the chain is empty and `migrate` is a canonical no-op. Unknown
extension keys are preserved round-trip. `axion manifest migrate` exposes the
pipeline (see [compiler.md](compiler.md)); structural format changes bump the
version and add an explicit migration step while keeping v1 readable.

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
  canonical-order determinism, duplicate/malformed decode rejection, v1
  migration pipeline/no-op canonicalization, unknown/future version fail-closed,
  and materialized row-projection rejection.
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
  corrupt-sidecar fail-closed open, manifest graph descriptor roundtrip, plus
  `execute_graph_sql`/`plan_graph_sql` queries, planning, read-only rejection, reopened-
  sidecar SQL queries, and wave7 DDL catalog/MERGE/pattern mutations/advanced query/
  parameter/prepared/sidecar save-failure coverage; default feature build confirms `graph`
  fails closed and stays dependency-free.
- `cargo test -p axion-cli --test graph_cli` — `axion graph query|exec` against a saved
  `graph.snap` (MATCH/CALL/mutations/transactions/persistence), `axion graph plan`
  Graph/RowFallback diagnostics, malformed SQL failure, and embedded-profile capability
  gating; `serve_cli.rs` covers `axion serve --profile server,graph` PGWire routing and
  sidecar persistence.
- `cargo test -p axion --all-features --test graph_server` — real TCP PGWire/SQL HTTP graph
  routing, `/graph/query`, sidecar reopen, auth/read-only `42501`, RBAC roles, RLS
  fail-closed, and graph-disabled fail-closed checks.
- `cargo test -p axion-sharding` — deterministic SQL sharded routing/2PC,
  online SQL row resharding (split/move, dual-write shadow copy, crash/resume at
  every phase, cutover/cleanup parity vs single engine), and replicated
  coordinator journal quorum/failover/idempotent recovery tests
  (`tests/sql_reshard_ha.rs`).
- `cargo test -p axion --features cluster --test ...` / `cargo test -p axion-cli --test sharded_serve`
  — sharded SQL HTTP/PGWire config validation (fail-closed combinations,
  generated/explicit shard dirs, token loopback/TLS rules), real loopback server
  auth/limits/unsupported-SQL rejection/SIGTERM drain/restart persistence/
  read-only enforcement; `cluster_pgwire.rs` covers SCRAM/TLS, simple+extended
  queries/params, buffered explicit transactions/2PC/rollback, error SQLSTATEs,
  RLS fail-closed and persistence; `sharded_serve.rs` covers sharded PGWire CLI
  process + control-plane status + shard replica promotion.
- `cargo test -p axion-sharding` — adds loopback multi-node TCP control-plane
  Raft tests (`tests/control_plane.rs`: real sockets/threads, leader election,
  metadata/2PC journal replication, follower redirect, quorum loss fail-closed,
  crash/restart catch-up, network coordinator with SQL cluster failover/recovery)
  and bounded synchronous shard replication tests (`tests/shard_replication.rs`:
  quorum ACK/fail-closed, snapshot catch-up, promotion, token auth/validation).
  It also retains deterministic SQL sharded routing/2PC, online SQL row
  resharding and local mirrored coordinator journal tests.
- `cargo test -p axion --features compiler` — manifest-driven open/apply,
  SQL DDL round-trip, capability/profile mismatch and malformed manifest fail-
  closed behavior (see [compiler.md](compiler.md)).
- `cargo test -p axion --features hybrid,hybrid-lakehouse,compiler` — hybrid
  capability gating, normal-SQL routing parity across Row/Columnar/Cold,
  multi-table switching, transactions/row-filter/reopen/error semantics, and
  manifest layout-hint projection materialization; default build confirms
  `hybrid` fails closed and stays dependency-free.
- `axion-cli` compiler tests (`tests/compiler_cli.rs`) cover `axion compile
  --manifest-out`/`--manifest-stdout`, `axion manifest validate`, and `axion
  schema apply` round-trip/reopen and fail-closed errors; serve tests cover
  strict JSON/CLI parsing for `profile`,
  `sql_http_*`, profile compile validation, token/loopback/limit fail-closed
  rules, and a shared-engine SQL HTTP smoke request.
