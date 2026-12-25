# AxionDB Adaptive / Compiled Database Plan

Status: Wave 7 (2026-12-25) extends hybrid SQL routing and lakehouse/analytics pushdown: arithmetic/scalar functions/CASE/CAST expressions, LIKE/ILIKE/IN/BETWEEN/IS predicates, COUNT(col)/COUNT(DISTINCT col), aliases/expression ORDER BY/GROUP BY/HAVING, 3VL parity, lakehouse ScanStats-assisted filter/limit/top-K/stats-only COUNT/MIN/MAX pushdown, DataFusion/Parquet predicate/projection/limit pushdown, analytics route metadata and optional analytics-parquet export (`analytics-parquet`). It also extends graph SQL/PGQ with DISTINCT/GROUP BY/HAVING, CASE/IN/LIKE/BETWEEN/IS truth predicates, list/map expressions/indexing, correlated EXISTS pattern predicates, WITH ORDER BY/LIMIT/OFFSET, UNION static type/column checks, pattern-level MATCH SET/DELETE/DETACH DELETE, label DDL with optional strict property schemas (snapshot v2, v1 decode compatible), explicit-id MERGE NODE|EDGE, named `$param` bindings and deterministic caps; adds deterministic graph WAL (`graph.wal`/snapshot v2 with legacy v1 decode, atomic checkpoint compaction, torn-tail recovery/fail-closed tamper), facade/CLI/server graph WAL transaction durability, graph sidecar backup/restore + encrypted rekey coverage, and opaque graph aux-frame replication with aux snapshot bootstrap in `axion serve --ha-*` (quorum-synchronous batches, idempotent standby apply, read-only standby rejection, failover persistence, multi-process graph HA test). Remaining graph gaps: SQL-table join bridge, full Cypher/PGQ/general subqueries, and per-session graph transactions. Wave 6 (2026-12-25) lands the adaptive capability set across the facade/runtime. Core SQL schema v12 supports column/index DDL collations (`BINARY`/ASCII `NOCASE`/`UNICODE_NOCASE`) with legacy decode; manifest/compiler includes durable online advisor jobs (build/validate/activate/cancel/rollback + query history/workload stats) and explicit manifest migration; `HybridTable` has warm `.axcol` v2 row-group stats/pruning/late materialization, projection v3/lakehouse manifest v2 persisted stats, an optional bounded background materializer, cold retention/GC, and normal-SQL routing in the facade and shared PGWire/SQL HTTP/analytics server frontends (`HybridServerRouter`); analytics has strict single-statement read-only validation, Arrow IPC APIs, and an opt-in read-only `analytics_addr` HTTP listener (JSON/Arrow IPC, bearer auth, profile-gated). Graph supports bounded SQL/PGQ (`MATCH`/`OPTIONAL MATCH`/`WITH`/`UNION`, expressions/aggregates, variable paths, `CREATE`/`DELETE`/`SET`, graph transactions/savepoints, prepared plans), CLI `query|exec|plan`, and PGWire/SQL HTTP graph routing with auth/RBAC/RLS fail-closed checks (limits: not full Cypher/PGQ; Wave 7 adds graph WAL + HA aux replication). Sync mirrors full authority state/history/dedupe/query metadata/policies/schemas/search snapshots into SQL tables with CRC/version checks and automatic pending-failure recovery, adds mTLS/lockout/SIGHUP TLS reload, and `axion rekey` migrates encrypted `<data_dir>/sync`; HA adds durable joint-consensus `Joint`/`Final`/`Abort` membership with both-quorum rollback/recovery, status-hint election stabilization, repeated process-level failover/asymmetric-fault tests, and kernel netem single-host loopback and 3-namespace/veth/bridge multi-host failover/heal validation (unprivileged `unshare -Urn`). Sharding adds physical online SQL row resharding (dual-write/cutover/crash resume), a real std-TCP Raft metadata/coordinator control plane over `axion-consensus::RaftNode`/`OsEnv` (persisted WAL/snapshots, quorum writes/barrier reads, election/failover, redirecting client, routing-table/2PC/reshard metadata replication, quorum-loss fail-closed, `axion cluster status`), a dedicated `axion serve --profile cluster` sharded frontend over SQL HTTP and PGWire (`PgBackendServer` reuse: SCRAM/TLS/RBAC/extended params/buffered transactions/2PC, SQLSTATE/read-only/RLS fail-closed), and bounded synchronous TCP shard replication (`TcpShardReplicator`/`ShardReplicaServer`, WAL frames + CRC snapshot bootstrap + majority ACK, `cluster_shard_replicas`/CLI, manual promotion). Limits: fixed startup Raft voter set/no control-plane TLS, PGWire buffered DML/savepoint/DDL-in-txn/MVCC/COPY limits, manual shard promotion/no replica reads/background catch-up. Remaining planned: full relational join/subquery planner/DataFusion rewrite (joins/table aliases/subqueries fall back to row SQL), dynamic Raft voter reconfiguration/control-plane TLS, PGWire savepoints/DDL-in-txn/MVCC isolation/COPY limits, automatic shard failover/replica reads/background catch-up, graph↔SQL-table join bridge/full Cypher/PGQ/general subqueries/per-session graph transactions, external multi-host/FIPS/pen-test/24h-soak validation.


Wave 7 (`feat/w7-lakepush`, 2026-12-25) closes the documented broad analytics/lakehouse pushdown gap: hybrid SQL routing now supports arithmetic/scalar-function/CASE/CAST expressions in SELECT/WHERE/ORDER BY/GROUP BY/HAVING (documented subset), LIKE/ILIKE/IN/BETWEEN/IS [NOT] TRUE/FALSE, COUNT(col)/COUNT(DISTINCT col), aliases, expression/alias/ordinal/source-column ORDER BY, expression GROUP BY and alias HAVING with row-oracle parity warm/cold; `axion-lakehouse` exposes `ScanStats` pushdown APIs (`scan_batch_with_stats`, `scan_batch_limit`, `scan_top_k_with_stats`, `aggregate_with_stats`) with segment/row-group pruning, late materialization, limit/top-K, stats-only COUNT/MIN/MAX, schema-evolution/branch/tag/time-travel parity and corrupt-metadata fail-closed checks; DataFusion `LakehouseTableProvider` pushes new predicates/projection/limit and exposes `last_scan_stats`; analytics facade/HTTP reports hybrid routes and optional `analytics-parquet` export. Tables joins/table aliases/subqueries remain row-SQL fallback; full relational/DataFusion query planning and network-Raft cluster control plane remain future work.

Wave 6 validation status (2026-12-25): `cargo check --workspace --all-targets`, `cargo test --workspace --no-fail-fast` (all suites), `cargo run -p axion-cli -- sim --cycles 100000 --seed 42`, `cargo test -p axion --all-features`, SQLite differential (`--self-check`, fixed matrix, `--fuzz 100 --seed 42`: 0 failures), 11 benchmark/inspiration script self-checks, HA netem/netns self-checks plus real 3-namespace/veth/bridge/kernel-netem multi-host failover/heal validation inside unprivileged `unshare -Urn`, Docker smoke `--dry-run`, and a 200-second bounded long-soak (10 phases, ~404k ops, 0 failed, 3 online backup/verify/restore cycles; restart-covered 45-second run passed restart/verify with no failures but tripped only the startup-amortized RSS-slope threshold) all ran and passed. Host/external-only validation not runnable here remains explicit: real 24h soak, physical multi-machine/WAN network validation (single-host namespaces validated), external pen-test, FIPS 140 certification/HSM, full source-build Docker/live Kubernetes/Compose/systemd-PID1, and full external inspiration-benchmark runs requiring installed third-party engines.

Inputs: `GOAL.md`, `TOGET.md`, `docs/architecture.md`, benchmark and durability reports in `docs/`.

## 1. North Star

**AxionDB should feel like one database that adapts to the user:**

- As simple as SQLite/DuckDB for an embedded app: one file/directory, zero config, no network,
  tiny dependency surface, fast open, SQL.
- As capable as PostgreSQL for a local/server app when needed: PGWire/SQL HTTP, ACID,
  transactions/savepoints, RLS/auth, backups/DR, CDC, search/vector, observability.
- As analytical as a lakehouse/DuckDB/ClickHouse tier when needed: columnar scans, Parquet/Arrow,
  DataFusion/own vectorized execution, versioned manifests, object-store cold tier.
- As local-first as Replicache/Zero when needed: offline replicas, query subscriptions,
  optimistic local commits, conflict policies, E2EE, sync server/relay/FFI/TS client.
- As available as a real production DB when needed: synchronous quorum replication,
  fencing/leases, automatic failover, read consistency levels, online resharding, DR,
  rolling upgrades, durable backup/PITR.

**Compiled-to-your-data** is the mechanism that ties these together:

1. **Compile-time profile** — capabilities are selected with Cargo features and a generated
   manifest. Embedded builds do not link consensus/HTTP/search/vector code; full builds include
   only requested modules.
2. **Schema/workload compile** — `.axion` schemas or SQL DDL compile into a versioned
   `AxionManifest`: layouts, codecs, indexes, projections, RLS policies, conflict policies,
   replication/tiering policy, typed SDKs, and specialized fast paths.
3. **Runtime adaptation** — stats/cost model choose row vs columnar vs lakehouse plans,
   index/projection candidates, materialized views, cache/tiering and compaction; users can
   review (`EXPLAIN`, compile reports) and opt in/out.

Non-negotiable guardrails:

- Kernel (`axion-hal/wal/storage/consensus/db/schema` core) stays deterministic and
  dependency-free; optional capabilities live in edge crates and never leak into `StorageEngine`.
- A profile must be able to strip unused capabilities and still pass the same correctness/durability
  suites.
- No silent consistency downgrade: every read/write exposes its consistency mode.
- No fake certification: FIPS/KMS/security are fail-closed and externally validated where required.
- Backward/forward-compatible on-disk schemas and manifests with explicit upgrade paths.

## 2. User-Facing Modes and Growth Path

The same schema and application API should support progressively stronger deployments:

| Mode | Experience | Capabilities compiled in | Data path |
| --- | --- | --- | --- |
| **Embedded** (default) | `axion::open("./app.db")`; SQLite-like | row SQL, WAL/LSM, optional local search/analytics feature flags | local file/memory |
| **Local server** | `axion serve --profile server` | PGWire/SQL HTTP, auth/RLS, backups, admin, optional sync/search | local disk + online backup |
| **Sync / local-first** | `axion serve --profile server,sync` or sync-server | sync authority/replicas, query subscriptions, E2EE/RLS, local clients | row store + sync log |
| **Analytics / lakehouse** | `profile=analytics` or manifest-declared projections | columnar segments, Parquet/Arrow/DataFusion, lakehouse/object store | hot row + cold columnar/object tier |
| **HA** | `--profile server,ha --ha-role=primary|standby` | synchronous quorum WAL replication, leases/fencing, follower reads | replicated WAL/state machine |
| **Cluster / scale-out** | `profile=cluster` | sharded SQL router, distributed transactions, resharding, placement | replicated shards + lakehouse |

Durability/consistency defaults are explicit:

- Embedded/local: local durability policy (`OnFlush`/`Always`/`EveryN`), no network.
- Server HA: `sync` quorum commit; `async` DR optional; `read` consistency
  (`Strong`, `Snapshot`, `FollowerRead { max_staleness }`, `Local`).
- A 2-node pair requires an external arbiter/operator fence for promotion; automatic election
  requires quorum membership (3/5 voters).

Example target experience (not implemented yet):

```rust
let db = axion::open("./app")?;            // embedded profile
let db = db.profile("analytics,search");   // compile/runtime capability selection
let db = db.serve("0.0.0.0:5432")?;        // unified server: PGWire + HTTP + sync + admin
```

## 3. Layered Architecture

```text
┌──────────────────────────────────────────────────────────────────────────────┐
│ Facade & Runtime (`axion` crate / `axion` binary)                           │
│  open()/embedded API • profile resolver • lifecycle • capability registry    │
│  config/JSON/env merge • health/readiness • shutdown/drain • migrations      │
└───────────────┬───────────────────────────────────────────────┬──────────────┘
                │                                               │
┌───────────────▼──────────────────────┐        ┌───────────────▼──────────────┐
│ Frontends / Adapters                 │        │ Ops / AI / Tooling           │
│ PGWire • SQL HTTP • Arrow IPC/ADBC   │        │ admin HTTP • metrics/OTel    │
│ sync WS/SSE/chunked • CLI • SDKs     │        │ OpenAPI/schema introspection │
│ OpenAI/agent/MCP-style tool API      │        │ diagnostics • benchmark CLI  │
└───────────────┬──────────────────────┘        └───────────────┬──────────────┘
                │                                               │
┌───────────────▼───────────────────────────────────────────────▼──────────────┐
│ Catalog, Schema Compiler & Query Layer                                      │
│  AxionManifest (schema, layout, indexes, RLS, policies, replication, tiers) │
│  SQL parser/planner/optimizer/stats • plan/statement cache                  │
│  logical plan → physical providers (row, columnar, lakehouse, vector, text, │
│  graph, time-series) • transactions/MVCC/snapshots • time travel            │
└───────────────┬───────────────────────────────────────────────┬──────────────┘
                │                                               │
┌───────────────▼──────────────────────┐        ┌───────────────▼──────────────┐
│ Unified HTAP Table Layer             │        │ Availability / Replication   │
│ HybridTable / TableProvider          │        │ Fabric                       │
│ hot row ↔ warm columnar ↔ cold lake  │        │ WAL log entries + snapshots  │
│ index registry: PK/secondary, FTS,   │        │ quorum commit / Raft control │
│ vector, geo, bitmap, zone-map, graph │        │ leases/epochs/fencing        │
│ background compactor/materializer    │        │ follower reads/closed ts     │
└───────────────┬──────────────────────┘        │ sharding/2PC/reshard/DR      │
                │                               └───────────────┬──────────────┘
┌───────────────▼───────────────────────────────────────────────▼──────────────┐
│ Storage & Capability Modules (compiled in/out)                               │
│ row/LSM/WAL • .axcol/columnar • lakehouse/object store • search/vector       │
│ sync/E2EE • CDC/streams • crypto/KMS • backup/DR • consensus/sharding        │
└───────────────┬──────────────────────────────────────────────────────────────┘
                │
┌───────────────▼──────────────────────────────────────────────────────────────┐
│ Deterministic Kernel (`axion-hal`/WAL/storage/consensus/schema codecs/crypto)│
│ SimEnv/SimNetwork • OsEnv/io_uring/direct • DST/property/Kani verification   │
└──────────────────────────────────────────────────────────────────────────────┘
```

### 3.1 Core contracts to introduce

- **`Capability`**: stable name, version, required/optional dependencies, Cargo feature gate,
  config schema, health/metrics hooks, manifest contribution. Example: `analytics.columnar`,
  `search.vector`, `sync.local_first`, `availability.sync_ha`, `storage.lakehouse`.
- **`AxionManifest`**: compiled, versioned, checksummed description of a database:
  active capabilities, table schemas/layouts, index definitions, projections/materialized views,
  RLS/auth policy refs, conflict/merge strategies, replication/tiering/retention settings.
  Persisted with schema version + migration chain; regenerable from `.axion`/SQL DDL.
- **`TableProvider` / `HybridTable`**: one logical table API across row, columnar, lakehouse,
  and specialized index access paths:
  - point/range writes with transaction/snapshot context,
  - `scan_rows` and `scan_batches(projection, filter, snapshot, limit)` returning Arrow/columnar
    batches or row batches,
  - `search_text/search_vector/search_hybrid`, `time_travel(as_of)`, `schema_evolution`.
- **`StorageTier`**: hot WAL/LSM row tier, warm local columnar tier, cold object-store lakehouse
  tier, plus optional cache tiers; async materialization/compaction with crash-safe manifests,
  never blocking the hot write path except when policy explicitly requires sync.
- **`ReplicationLog` / `AvailabilityFabric`**: log entries, snapshots, membership/epoch/lease
  metadata, commit decisions; shared by sync/HA/DR/sharding/CDC.
- **`QueryBackend`**: row interpreter for transactional point/range, vectorized batch engine for
  pushes into columnar scans/aggregates; optional DataFusion/Arrow execution backend behind feature
  flag. Planner chooses backend per plan fragment, not per database.

### 3.2 Compile/codegen loop

```text
app.axion / DDL + workload manifest
        │
        ▼
axion-compiler ──► AxionManifest (layout, indexes, projections, policies, replication)
        │          ├─ generated Rust typed APIs/codecs/fast paths
        │          ├─ generated TS/WASM/FFI SDK types
        │          └─ compile report / EXPLAIN of generated access paths
        ▼
axion runtime ──► open + validate manifest vs compiled capabilities
        │          └─ fail closed if requested capability not compiled
        ▼
runtime advisor (stats/workload) ──► proposed manifest upgrades (index/projection/tiering)
        │                              online build/cancel + migration/backfill
        ▼
planner/executor uses compiled hints + cost model
```

Start from existing `axion-codegen`/`parse_schema`/`generate_rust` and schema-DDL parser; extend
it into a real manifest compiler rather than creating a second schema language.

## 4. Availability Architecture (a first-class spine)

Availability must be designed into the table/catalog/log contracts from day one, not bolted on.

### 4.1 Availability tiers and failure model

- **Local-durable**: process crash and power-cut safety via WAL/fsync/dir-fsync/repair; no
  HA availability.
- **Synchronous standby / quorum (RPO=0)**: committed write is acknowledged only after a
  configurable quorum of replicas has durably appended and fsynced it.
- **Read-only followers**: replicas serve reads at a declared consistency:
  `Strong` (leader/lease), `Snapshot` (MVCC at LSN), `FollowerRead { max_staleness }`
  (lease/closed timestamp bound), `Local` (may be stale; explicit).
- **DR**: asynchronous cross-region/backup replication with epoch fencing, promotion runbook,
  restore verification; RPO bounded by configured cadence.
- **Scale-out**: range/shard placement with per-shard quorum; cross-shard transactions use 2PC
  (with intent/resolution recovery), routing-table versions, online reshard dual-write/cutover.

### 4.2 Data plane

- One append-only replicated log abstraction for every table/shard mutation:
  `LogEntry { term, index, lsn, format_version, metadata, payload, crc }`.
- Primary/leader serializes commits (group commit batch), writes locally, sends to voters;
  a write is visible/acknowledged only after quorum durable append; followers apply
  deterministically under the same engine state machine (reuse `axion-ha`
  WAL-frame capture/replay and `LsmStore::apply_replicated_wal_frame`).
- Log compaction via snapshots: checkpoint/online backup produces a snapshot manifest;
  snapshot streaming + log-tail catch-up (planned beyond current offline backup bootstrap).
- Replay/idempotence: cumulative ack, exact `(term,index,lsn)` matching, duplicate rejection,
  gap/reorder handling, crash-safe pending-apply intent, byte/checksum state verification.
- Multi-tier writes: hot row log is authoritative; columnar/lakehouse projections are derived
  asynchronously from committed LSNs with their own snapshots/crash recovery.

### 4.3 Control plane

- Use Raft (`axion-consensus`) or equivalent quorum membership/election service for:
  cluster membership, shard assignment, epochs/terms, leader leases, routing tables, and
  configuration/manifest versioning.
- **Fencing**: persistent epoch/term on replicated metadata; grants only to a quorum-elected
  leader; old leaders reject writes after lease/epoch loss; split-brain prevention tests.
- **Lease/closed timestamps**: lease-based serving and closed-timestamp watermark for
  bounded-staleness follower reads; explicit degradation when quorum/lease expires.
- **2PC/distributed transactions**: coordinator with parallel commit/pipelining (future),
  durable intents, conflict detection, recovery/resolution, savepoint semantics; range
  tombstones/protected timestamps for MVCC GC.
- **Resharding**: versioned token/range routing, snapshot/dual-write/cutover, idempotent
  resume after crash, stale-copy cleanup (already prototyped in `axion-sharding`).

### 4.4 Operations and testing

- Operator + admin visibility: `axion-ha status`, cluster topology, replication lag, lease/epoch,
  quorum health, follower-read staleness, snapshot/log disk usage, per-node metrics.
- Failure drills in CI/nightly: multi-node seed matrix (partitions, asymmetric network,
  crash/restart, disk corruption, stalled node), rolling upgrade tests, QEMU/power-cut,
  long soak with failover/failback, backup/restore while serving, DR promotion with fencing.
- Start from existing `axion-ha` (synchronous quorum primary/standby, fencing/promotion) and
  `axion-dr-agent`; close current limits first:
  1. TLS/mTLS + encrypted data-dir HA,
  2. automatic election/leases + dynamic membership,
  3. log compaction + snapshot/stream bootstrap,
  4. multi-shard SQL routing + distributed transactions,
  5. follower reads/closed timestamps/rolling upgrades,
  6. operational runbooks and failure-drill automation.

## 5. How `TOGET.md` Features Slot In

| TOGET area | Slot in adaptive architecture | Existing foundation | Phase |
| --- | --- | --- | --- |
| 1. SQL depth/correctness | Core SQL parser/planner + manifest-declared types/collations/constraints; differential/fuzz gates | `axion-schema`, sqlite differential/oracle suites, SQL gaps closed | M1–M2, continuous |
| 2. Planner/execution performance | Multi-backend planner (`Row`, `Columnar`, `DataFusion`, `Vector`, `Graph`, `TS`); stats/rules/Cascades; compiled fast paths | optimizer, stats, `axion-columnar`, Arrow/DataFusion | M2–M3 |
| 3. Search/vector/full-text SQL | Capability `search.*` registers indexes/planner/executor; transactional index maintenance; embedder/reranker hooks; facets/geo/regex/trigram | `axion-search`, SQL `SEARCH`, HNSW/IVF/BM25, CDC auto-refresh | M2/M6 |
| 4. Bitemporal/time travel | Versioned MVCC/log layer + valid-time columns; retention/ERASE as table policy; time-travel pushdown across row/columnar/lakehouse/sync | `AS OF`, valid time, history, lakehouse branches | M2–M3 |
| 5. Object-store columnar/lakehouse | `StorageTier::Lakehouse`; immutable manifests/CAS, branches/tags, Parquet/Iceberg/Delta, range reads, tiered cache; SQL scans over lakehouse | `axion-lakehouse`, Parquet/DataFusion, SigV4/HTTP store | M2/M5 |
| 6. Specialized indexes/analytics | Index-registry capability (fulltext/json/bitmap/zone-map/covering/vector/geo); time-series table mode/partitions/O3; graph module/CSR/PGQ | search engines, columnar, sharding; `axion-graph` facade/manifest/compiler wiring + bounded SQL/PGQ/Cypher-like engine with advanced clauses, mutations/DDL/MERGE/transactions/prepared plans/params/PGWire/SQL HTTP routing (`GraphSqlPlan`, facade/CLI/`/graph/query`) + graph WAL/checkpoint/backup/HA aux replication landed; SQL-table joins, full Cypher/PGQ/general subqueries and per-session graph txns next | M5–M6 |
| 7. CDC/external streaming | Unified committed-log outbox/changefeed API shared by sync/HA/CDC; schema feed; PG logical replication/Kafka/connectors | CDC log, changefeeds, connectors | M2/M6 |
| 8. Backup/DR/cluster lifecycle | Snapshot/backup managers over all tiers; follower reads/leases/closed ts; reshard/rebalance; DR orchestration | `axion-backup`, DR agent, HA, sharding prototypes | M4–M5 |
| 9. Storage polish/durability | Compaction registry per tier; repair/scrub/verify all tiers; QEMU/power-cut/ENOSPC battery; encryption/KMS | WAL/LSM, compaction, verify/repair, physical/QEMU tests | M0–M5, continuous |
| 10. Enterprise security/ops | Capability-scoped auth/RLS/quotas/QoS; OIDC/LDAP/KMS/FIPS; admin/OpenAPI/console/OTel/diagnostics | pgwire security, admin, metrics, audit, KMS/FIPS hooks | M1/M5–M6 |
| 11. Transactions/consistency | MVCC/transaction context shared by row/columnar; distributed coordinator/2PC/intents/parallel commit/uncertainty intervals/range tombstones | SQL txs/savepoints, sharding 2PC, MVCC hooks | M4–M5 |
| 12. Protocols/bindings/verification | Facade adapters + generated SDKs; PGWire/SQL HTTP/Arrow IPC/ADBC/OpenAPI/gRPC/JDBC; SQLancer/soak/kvnemesis/TLA | PGWire, SQL HTTP, Arrow IPC, FFI/TS, benchmarks/DST | M1/M6–M7 |

## 6. Phased Delivery Plan

### Phase 0 — Contracts and facade skeleton (start here)
- Add `axion` facade crate + `Capability` registry + feature profile config; keep existing crates
  as internal adapters (no rewrite).
- Define `AxionManifest`, `TableProvider`, `StorageTier`, `ReplicationLog`/`AvailabilityFabric`
  contracts in docs + trait prototypes; add feature-matrix CI (`embedded`/`server`/`analytics`/
  `search`/`sync`/`cluster`) and config-schema unification.
- Write ADR/decision log for consistency levels, manifest versioning, and HA membership.
- **Exit**: embedded/server skeleton compiles without optional deps; contracts/tests exist;
  no existing behavior changes.

### Phase 1 — One simple binary, one embedded API
- **Status (2026-12-25)**: embedded API and unified server/profile surface landed:
  `axion` facade server (`AxionServer`/`ServeConfig`, `Axion::serve`/`from_axion`/
  `from_engine`) runs PGWire + optional SQL HTTP + admin over one shared disk engine, and
  can start the local-first sync HTTP/WS/SSE authority (`sync` feature; separate plaintext
  `RowStore` under `<data_dir>/sync` or `sync_data_dir`) with a shared shutdown flag,
  readiness endpoints, and drain/stop; `axion serve` accepts strict `profile`/`--profile`
  (CLI > config > `AXION_PROFILE` > default `server`, compiled-capability validation, fails
  closed on uncompiled capabilities) plus optional `sql_http_*` and `sync_*`
  (`--sync-addr`, `--sync-data-dir`, `--sync-static-root`, `--sync-token*`,
  `--sync-tls-cert`/`--sync-tls-key`) config with graceful shutdown for all frontends. Sync
  hardening: bearer token auth (constant-time compare; only `GET /health` public), rustls TLS
  with no plaintext fallback, encrypted `EncryptedEnv` authority/search store with fail-closed
  marker (reusing `data_key_*`), non-loopback requires token or TLS unless `--allow-insecure`,
  and a typed declarative full SQL mirror bridge (`axion_sync_rows`/`axion_sync_meta` plus
  `axion_sync_state`/`axion_sync_search`/`axion_sync_bridge_meta`) that carries current sync
  rows+seq, history, accepted commit dedupe, query/subscription metadata, policies/schemas,
  and search snapshots (CRC32C/versioned, partial/tamper fail-closed, automatic pending
  retry/reconcile after apply failure) through SQL checkpoints, online backup/restore, and
  HA WAL capture (`axion_cli` primary; standby mirror is read-only/fail-closed), with sync
  mTLS, bounded failed-auth lockout, SIGHUP TLS hot reload, and `axion rekey` sync-subtree
  migration. Limits: standalone `axion-sync-server` has no SQL mirror; profile-driven HA
  (`ha`/`cluster` with complete config) and the opt-in read-only `analytics_addr` listener
  are wired into `axion serve`; `axion-cli` compiles `sync`, `analytics`, `hybrid`,
  `graph`, and `cluster`, with sharded `cluster` mode using its dedicated SQL HTTP frontend
  rather than HA/PGWire; standalone lakehouse serving/pushdown beyond the conservative
  hybrid/analytics subset remains separate.
- `axion` embedded API (`open`, transactions, SQL) with row profile; unified server binary
  exposing PGWire + SQL HTTP + sync + search/admin under profile flags and one config schema;
  profile-driven HA wiring and compiled `server,analytics` validation plus facade analytics
  IPC APIs and the separate read-only `analytics_addr` listener (CLI + `AxionServer`) landed,
  along with shared hybrid server-frontend routing for profiles including `hybrid`.
- Zero-config embedded defaults; deployment smoke and feature-matrix packaging; embedded
  performance gates vs SQLite on core CRUD/range/aggregate/insert workloads.
- **Exit**: single binary can start simple server with only server profile; embedded profile
  stays dependency-free and within latency/memory budgets; no regressions in existing tests.

### Phase 2 — Unified HTAP table + analytics tier
- **Status (2026-12-25, `feat/hybrid3`; cold cache/pruning/pushdown `feat/coldopt`; facade normal-SQL routing `feat/w5-hybsql`)**: prototype `HybridTable` in `crates/axion-hybrid`
  (default std-only/deterministic; off-by-default `lakehouse`/`parquet` features): row
  `TableEngine` + checksummed `.axcol` segments/manifests (v2 multi-segment with per-column zone
  maps, v1 read compatibility), all seven column types/NULLs, history-sequence/schema/row-count
  staleness with corrupt/stale row fallback, explicit/auto `after_changes`/`interval_ticks`
  refresh + `auto_refresh` write-time incremental maintenance/repair and compaction heuristics
  (`RefreshPolicy::auto`, `compact_if_needed`, `stats()`), incremental ordered-append delta
  segments via `TableEngine::history_after` + compaction, projection pushdown, zone-map segment
  pruning, vectorized filter/aggregate/top-K, conservative SQL `SELECT` routing now supporting
  `OR`/`NOT`/parentheses, `DISTINCT`, `OFFSET`, `HAVING` (selected aggregates), multi-column
  `GROUP BY`, and `LIMIT`/`OFFSET` ordering with explicit `Row`/`Columnar`/`Cold` path and
  fallback reason semantics, feature-gated versioned lakehouse cold tier (`refresh_cold` diff
  append/upsert/delete, schema evolution `add_column`, incompatible-schema/corrupt rebuild,
  `cold_status`/`verify_cold`, branch/tag/time-travel snapshot reads, `ReadConsistency::Cold`,
  optional Parquet snapshot export), bounded deterministic cold segment cache with
  checksum/tamper verification, lazy projected segment decode, cold zone-map/key-range segment
  pruning, lakehouse v2 segments with persisted per-row-group min/max/null stats and chunk byte
  ranges (CRC + fail-closed semantic validation, legacy v1 decode preserved), cold row-group
  stats pruning and row-group-granular late materialization with row-group counters, global
  COUNT/SUM/MIN/MAX/AVG pushdown over persisted/cached stats, cold refresh/compact/stale/cache
  metrics, independent row oracle verification, and an extended release benchmark (10k/100k/1M
  rows, warm row/columnar + SQL routing wins, incremental append vs full compaction, cold
  export/read/cache/pruning; see [hybrid-table.md](hybrid-table.md) and
  [benchmarks-and-status.md](benchmarks-and-status.md#43-hybridtable-row-vs-columnar-projection-and-sql-routing-axion-hybrid)).
  Normal facade SQL wiring landed in `feat/w5-hybsql`: optional `axion` features
  `hybrid`/`hybrid-lakehouse`, profile/capability `hybrid`, `HybridTable::from_engine` /
  multi-table `switch_table` / `execute_sql_routed` / `route_query_sql`, facade
  `execute_sql`/`query` routing and `query_routed*`/`refresh_hybrid`/`hybrid_stats` APIs,
  manifest layout/projection materialization, CLI profile compilation, and cross-tier parity
  tests. Warm `.axcol` v2 row-group stats/pruning/late materialization, persisted segment stats
  summaries in projection v3 manifests/cold sidecar v2/lakehouse manifest v2 (CRC-verified and
  cross-checked against authoritative segment headers), the optional bounded
  `axion::hybrid_worker::HybridMaterializer` facade worker (start/stop/drain, backoff, metrics),
  and count/explicit-id cold retention/GC (`RetentionPolicy`, dry-run plans, prune markers,
  fail-closed corrupt metadata, metrics) also landed. Remaining for this phase: broad SQL
  planner/DataFusion integration, server-frontend (PGWire/SQL HTTP) hybrid routing, and
  search/vector transactional maintenance.
- Implement `HybridTable` over `TableEngine` hot row + `.axcol`/Columnar/Lakehouse cold/warm
  segments; row→columnar projections/materialization via commit LSN; SQL planner chooses
  columnar/DataFusion/row paths with projection/predicate pushdown, zone maps, late
  materialization, top-K/aggregates; Parquet export/import and DataFusion `TableProvider`.
- Integrate search/vector index maintenance transactionally or via durable CDC/materializer;
  add hybrid read consistency/snapshot semantics across tiers.
- **Exit**: same SQL works over hybrid table with checksums matched across row/columnar;
  analytics benchmarks within agreed DuckDB/DataFusion envelope; crash consistency and
  time-travel across tiers pass DST.

### Phase 3 — Compiled schema/workload layer
- **Status (2026-12-25)**: prototype landed in std-only `crates/axion-compiler`:
  `.axion` annotations (layout/index/projection/policy/replication/tiering/retention/
  defaults/extensions) and SQL DDL subset → deterministic `AxionManifest` v1 with
  encode/decode/fingerprint validation, generated typed Rust via `axion-codegen`,
  compile report with capability checks, manifest applier to `TableEngine`, and a
  deterministic workload advisor (`suggest`/`apply_recommendations`) with tests;
  optional `axion` feature `compiler` adds manifest-driven facade `open_with_manifest`/
  `apply_manifest`/`validate_manifest` (default embedded build stays dependency-free),
  and `axion-cli` adds `compile --manifest-out/--manifest-stdout/--profile`,
  `manifest validate`, `manifest migrate`, and `schema apply` with round-trip/fail-closed
  tests; see [compiler.md](compiler.md). Wave 6 advisor/migration extension: durable
  deterministic advisor jobs (`AdvisorState`, atomic `advisor.state` sidecar, chunked
  progress steps, pre-activation validation, cancel/rollback/cleanup, crash/restart
  resumption, status/metrics/audit), bounded query-history/stats auto-collection from
  facade SQL, tiering/compaction recommendations, additive manifest B-tree/zone-map index
  application, hybrid projection cleanup on rollback, explicit manifest envelope migration
  pipeline/registry (v1 current/no-op, unknown versions fail closed), and CLI
  `advisor plan|apply|status|step|cancel`/`manifest migrate`. Remaining: non-hybrid SQL
  planner consumption of layout/projection metadata, truly incremental concurrent index
  build, SQL DDL annotation extensions, and history stats beyond a single-node sidecar.
- Extend `axion-codegen` into `axion-compiler`: `.axion`/DDL → `AxionManifest` + generated
  typed APIs/codecs/fast paths/SDKs; manifest checksum/version/migration; failure if requested
  capabilities are not compiled.
- Workload advisor from stats/query history: propose/recommend/create/drop indexes, columnar
  projections, rollups/materialized views, vector/text indexes, tiering/compaction; online
  build/cancel with backfill/validation.
- Add plan/statement cache and prepared fast paths; compile report/EXPLAIN diagnostics.
- **Exit**: one schema file generates runtime manifest + client types; generated fast path beats
  interpreted baseline on benchmark suite; migrations preserve data/checksums.

### Phase 4 — Availability fabric v2 (HA/cluster foundation)
- **Status (2026-12-25, `feat/w5-ha`)**: `axion-ha` has automatic lease/quorum
  election with pre-vote, durable joint-consensus dynamic membership (`Joint`/`Final`
  membership log records ordered with WAL frames, state v5 with v1-v4 decode
  compatibility, both old/new majorities during joint phase, crash recovery that keeps
  joint/discards uncommitted final, stale/concurrent rejection), drain/targeted handoff,
  TLS/mTLS, encrypted HA files, compaction/snapshot streaming, online backup bootstrap,
  read-only follower diagnostics, automatic safe joint-phase abort/rollback (both old+new
  quorum `Abort` log records, startup recovery rollback, deferred diagnostics when new
  majority is lost, compaction during active joint state), and packet-proxy partition
  tests plus real unprivileged multi-process loopback failover/SIGSTOP-quorum-loss/
  restart-heal and process-level TCP proxy asymmetric-partition/packet-fault tests;
  optional root-gated `scripts/ha_netem_test.sh` (single-host loopback only) and
  `scripts/ha_netns_test.sh` (3 process netns/veth/bridge + per-node kernel netem;
  real failover/heal validated unprivileged inside `unshare -Urn` on 2026-12-25). Remaining:
  physical multi-machine/WAN and larger fault-matrix runs,
  physical multi-host/WAN soak, closed timestamps/strong follower reads, rolling
  upgrades/online rekey, full physical-backup streaming, and sharded SQL/2PC.
- Evolve `axion-ha` into full availability fabric: automatic election/leases via Raft/control
  plane (or lease+quorum), static/dynamic membership, TLS/mTLS, encrypted data dirs,
  log compaction/snapshot streaming, online backup bootstrap, read-only followers with explicit
  consistency/closed timestamps, rolling upgrades/drain, operator diagnostics/runbooks.
- Multi-shard SQL placement/router + online reshard/rebalance + distributed transaction
  coordinator/intents/2PC recovery/parallel commit hooks.
  - **Status (2026-12-25, wave 6)**: `axion-sharding::SqlShardCluster` implements
    deterministic PK routing over shard-local `TableEngine<E>`s, scatter/gather SELECT
    with deterministic merge/parity, mergeable aggregates/grouping, shard-local
    transactions, a quorum-replicated coordinator journal (prepare/commit/abort intents,
    commit decisions, txn-id high-water, reshard state; `__axion_sql_txn_applied` markers
    for idempotent recovery, failover/crash/fault-injection/quorum-loss tests,
    active-txn conflict rejection), physical online SQL row resharding
    (`Split`/`Move`/`Merge` snapshot copy to shadow tables + dual writes + cutover/cleanup,
    crash-resumable), and a dedicated cluster frontend
    (`axion::cluster::ShardedSqlServer`, `axion serve --profile cluster` with `cluster_*`
    config and graceful drain/checkpoint; SQL HTTP + optional sharded PGWire via
    `PgBackendServer` with SCRAM/TLS/RBAC/extended query/params and buffered explicit
    transactions/2PC; error SQLSTATE mapping; read-only/RLS fail-closed; optional
    networked Raft metadata/2PC control plane over std TCP with persisted log/snapshot,
    quorum writes/barrier reads, leader election/failover, routing/journal replication,
    `ControlPlaneClient`, `axion cluster status`; bounded synchronous shard replication
    with WAL frame replication, snapshot catch-up, majority ACK, CLI replica process and
    manual promotion). Remaining: dynamic control-plane voter reconfiguration and
    control-plane TLS, PGWire savepoints/DDL-in-txn/MVCC isolation, automatic shard
    failover/replica reads/background catch-up, parallel commit/pipelining, FK-aware
    resharding/rebalance planner, and MVCC conflict detection beyond shard-level
    prepared-txn exclusion. See `docs/facade.md` for exact protocol/API/limits.
- **Exit**: 3/5-node automatic failover under real TCP partitions/crashes with RPO=0 committed
  writes, no split-brain in tested fault matrix, verified state checksums, documented read
  consistency and operational failover/failback; physical/QEMU durability and multi-host tests.

### Phase 5 — Scale-out storage/lakehouse/DR tier
- Object-store-backed lakehouse as first-class cold/columnar table tier with metadata CAS,
  Parquet/Arrow/DataFusion execution, cache/DRAM/NVMe/object tiers, compaction, retention,
  Iceberg/Delta export connectors; cross-region async followers/DR/promotion; resource
  budgets and tenant placement.
- **Exit**: hot→warm→cold lifecycle verified; SQL query plans across tiers; multi-node reshard,
  follower reads and DR promotion tested with crash/partition DST; performance/cost budgets.

### Phase 6 — Capability ecosystem (from TOGET)
- Transactional search/vector/embedder hooks; bitemporal retention/ERASE; time-series mode
  (`SAMPLE BY`, `LATEST ON`, `ASOF`, arrays, row expiry, partitioning/O3); graph module
  (property graph/CSR/algorithms; `axion-graph` wired into `axion` `graph` feature/profile,
  `graph.snap` sidecar, `GraphQuery` typed facade API, `GraphDescriptor` manifest extensions,
  compiler `@graph`, bounded SQL/PGQ engine with mutations/transactions/prepared plans,
  and PGWire/SQL HTTP graph routing with RBAC/read-only/RLS fail-closed checks); CDC/logical
  replication/streaming
  connectors; specialized
  indexes/zone maps/online build; protocols/bindings/OpenAPI/console/OTel; AI-facing schema/
  query tool APIs.
- Each capability ships as a `Capability` crate with planner/executor/storage hooks, tests,
  benchmark, and compile-time feature gate.

### Phase 7 — Continuous verification and release gates
- Per-profile performance/memory regression budgets; SQLancer/differential/property fuzzing;
  multi-seed crash/network/partition/power-cut DST; long-duration soak; HA failover drills;
  TLA+/Allium-style safety specs where valuable; external security/FIPS review where required.
- **Exit**: release checklist prevents profile bloat, format breaks, unbounded memory/queues,
  unverified durability, or untested cross-capability interactions.

## 7. Performance, Memory, and Verification Budgets

Budgets must be explicit per profile and checked in CI (not just microbench snaps):

- **Embedded build**: no external deps in default; binary/dependency gate; cold open latency;
  SQL CRUD/range/aggregate/insert p50 vs SQLite (regression budget).
- **Server**: PGWire p50/p95/p99 at 1/4/16 clients, throughput, RSS slope/FD/thread bounds,
  overload rejection behavior; streaming/backpressure limits.
- **Analytics**: scan/aggregate/sort/join and Parquet export/import vs DuckDB/DataFusion;
  spill/memory cap; cache hit behavior.
- **Search/vector**: recall@k, query p50/p95, build time, persistence/reopen, filter+vector
  correctness vs brute force.
- **Availability**: quorum commit p50/p99, failover time/RPO, standby lag, snapshot bootstrap
  time, reshard duration, read consistency checks; no ack before quorum durability.
- **Durability**: physical-disk fsync/power-cut (QEMU + real disk), encrypted overhead,
  backup/restore/PITR verification.
- **Correctness gates**: differential SQL, optimizer on/off equivalence, SIMD/CRC reference checks,
  property fuzz for search/vector/columnar/lakehouse, crash/partition/power-cut DST, auth/RLS
  fuzzing, independent security review where possible.

Memory rules: centralized budget manager per server/query/session (`max_pending_queries`,
`max_connections`, audit ring, cache bytes, columnar batch/spill limits, vector index memory);
all queues/caches/retention bounded and observable; large sorts/joins spill or stream.

## 8. Risks and Anti-Goals

- **Complexity explosion**: every capability adds surfaces; require `Capability` metadata,
  feature-gate, cross-feature test matrix, and removal of dead paths.
- **Accidental kernel coupling**: enforce crate dependency rules; no Arrow/HTTP/consensus/vector
  types in kernel storage traits.
- **Semantics drift**: don't silently change consistency/durability during tiering; every plan
  reports row/columnar/lakehouse source and snapshot LSN.
- **Format/upgrade risk**: manifest and schema versioning + backward decode tests; never
  rewrite all data for a profile change; offline/online migration with rollback.
- **Benchmark theater**: keep reproducible fair harnesses and honest cross-stack caveats
  (`docs/benchmarks-and-status.md`, `docs/durability-physical.md`, `docs/inspiration-benchmarks.md`);
  optimize real bottlenecks, not one machine.
- **AI hype over correctness**: AI/user-friendly APIs must still validate SQL, enforce RLS/auth,
  expose EXPLAIN/consistency, and fail closed.
- **Out of scope until later**: arbitrary client mutator replay on authority, order-preserving
  encryption, fake FIPS certification, distributed consensus on embedded single-node builds.

## 9. First Sprint Backlog (concrete)

1. Create `crates/axion` facade skeleton with `Axion::open`, profiles, capability registry,
   error/config types; add workspace dependency/feature-matrix tests.
2. Define trait stubs + docs for `AxionManifest`, `TableProvider`, `StorageTier`,
   `ReplicationLog`, `Capability`; add manifest encode/decode/versioning skeleton.
3. Add `profile` resolution in `axion serve`/library (compile-time feature check + runtime config
   JSON) and unify config schema with docs/generated help.
4. **Done (prototype + cold tier/SQL extensions + facade normal SQL):** `HybridTable` row + `.axcol` columnar scan/filter/aggregate/top-K/distinct/offset/having behind one SQL/analytical path with manifest freshness/fallback, auto-refresh/compaction/stats, oracle, extended benchmark, and feature-gated versioned lakehouse cold tier/time-travel/Parquet export (`crates/axion-hybrid`, [docs/hybrid-table.md](hybrid-table.md)); `axion` optional `hybrid`/`hybrid-lakehouse` features route normal facade SQL across Row/Columnar/Cold with multi-table switching, RLS filters, transactions, reopen, manifest hints, and parity tests (`crates/axion/tests/hybrid.rs`; [docs/facade.md](facade.md)). Server-frontend (PGWire/SQL HTTP) hybrid routing, broad SQL/DataFusion planner integration, and lakehouse serving integration remain.
5. **Done (prototype + facade/CLI integration):** `axion-compiler` emits deterministic `AxionManifest` from `.axion` (and SQL DDL) with PK/unique/secondary/specialized index descriptors, layout/projection/policy/replication/tiering/retention metadata, defaults, generated Rust, capability checks, manifest application to `TableEngine`, and a deterministic advisor heuristic; facade `compiler` feature (`open_with_manifest`, `apply_manifest`, `validate_manifest`) and CLI `compile --manifest-out/--manifest-stdout`, `manifest validate`, `schema apply` are wired (`crates/axion-compiler`, `crates/axion`, `crates/axion-cli`, [docs/compiler.md](compiler.md)); planner wiring and online advisor execution remain.
6. Availability contract PR: wrap `axion-ha` behind `ReplicationLog`/`AvailabilityFabric`,
   list concrete gap issues (TLS, snapshot streaming/log compaction, auto election, encrypted
   dir HA, read consistency) with tests-first plan.
7. Add feature-matrix/perf smoke CI entries and budget baselines; document how each TOGET
   capability registers and gets benchmarked.

## 10. Definition of Mission Success

The mission is achieved when a new app can:

1. Start with `axion::open` in one line and get SQLite-like simplicity and performance with no
   external deps, then enable analytics/search/vector/sync/HA by changing a profile/manifest
   without changing application schema or rewriting data.
2. Put one `.axion` schema (or SQL DDL) through the compiler and receive typed SDKs, chosen
   layouts/indexes/projections, RLS/auth/replication/retention policy, and inspectable plans.
3. Query row + columnar + lakehouse data through one SQL/API plane with transparent snapshots,
   time travel, search/vector/graph/time-series capabilities, and predictable performance
   budgets on each profile.
4. Grow from embedded → server → synchronous HA → multi-node/lakehouse/DR with the same
   conceptual model, documented consistency choices, tested failover/backup/upgrade paths, and
   no silent data loss or consistency surprises.
5. Rely on reproducible benchmarks, fuzzing, power-cut/partition DST, and security/durability
   evidence to justify every claim—without building a monolith or faking certifications.
