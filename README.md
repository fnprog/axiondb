# AxionDB

[![License: Apache-2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![CI](https://github.com/fnprog/axiondb/actions/workflows/ci.yml/badge.svg)](https://github.com/fnprog/axiondb/actions/workflows/ci.yml)
[![Status: alpha](https://img.shields.io/badge/status-alpha%20%2F%20developer%20preview-orange)](https://fnprog.github.io/axiondb/docs/reference/status/)
[![Website](https://img.shields.io/badge/website-axiondb-1c241c)](https://fnprog.github.io/axiondb/)
[![Docs](https://img.shields.io/badge/docs-read%20the%20docs-2f4a3a)](https://fnprog.github.io/axiondb/docs/)

**Website:** <https://fnprog.github.io/axiondb/> · **Documentation:** <https://fnprog.github.io/axiondb/docs/> · **Releases:** <https://github.com/fnprog/axiondb/releases>

One database that starts as a single embedded file and grows with your needs — SQL server,
local-first sync, search and vectors, graph, analytics and high availability as compiled
capabilities, verified in deterministic simulation.

> [!WARNING]
> **AxionDB is alpha / developer-preview software.** Do not use it as the only copy of
> production data yet. It has not been independently security-audited or FIPS-certified.
> See [Status & limitations](https://fnprog.github.io/axiondb/docs/reference/status/) and
> [`docs/deployment.md`](docs/deployment.md#explicit-known-production-limitations) for
> the honest list of what works and what is still open.

## Start here

Clone, build, and start a local single-node server (plaintext on loopback — for production
deployments use the strict `--config` schema and TLS/auth documented in
[`docs/deployment.md`](docs/deployment.md)):

```sh
git clone https://github.com/fnprog/axiondb.git
cd axiondb
cargo run -p axion-cli -- serve --addr 127.0.0.1:5432 --data-dir ./axion_data
```

Connect with any PostgreSQL client (`psql "host=127.0.0.1 port=5432"`) or start with the
[Quickstart docs](https://fnprog.github.io/axiondb/docs/start/quickstart/). Prebuilt alpha
binaries, checksums, and SBOMs are attached to
[GitHub Releases](https://github.com/fnprog/axiondb/releases). Container images are
published to `ghcr.io/fnprog/axiondb`.

> **Next mission / architecture plan:** [docs/adaptive-plan.md](docs/adaptive-plan.md) — one
> adaptive, compiled database layer from SQLite-like embedded use to server, local-first sync,
> analytics/lakehouse, search/vector/AI, and synchronous HA/cluster deployments.

Project docs: [Contributing](CONTRIBUTING.md) · [Security policy](SECURITY.md) ·
[Code of Conduct](CODE_OF_CONDUCT.md) · [Changelog](CHANGELOG.md) · [Apache-2.0 License](LICENSE).

## Core Principles

- **Deterministic Simulation Testing (DST) first**: All disk, network, clock, and scheduling interactions flow through `axion-hal`. Kernel logic can be fuzzed across hundreds of thousands of simulated crashes, torn writes, I/O errors, and bit-flips with 100% seed reproducibility.
- **Zero-dependency core kernel**: Pure Rust `std` across all core kernel crates—no external async runtimes or hidden non-determinism inside the core state machine. Security dependencies (`ring`, `rustls`, `base64`, `subtle`, `rustls-pemfile`) are confined to the edge `axion-pgwire` and `axion-cdc-connectors` crates, optional Arrow/DataFusion dependencies are confined to the off-by-default `axion-arrow` features, and `chacha20poly1305` is confined to the edge `axion-crypto` crate.
- **Minimal modular boundaries**: Core OLTP storage traits (`StorageEngine`) stay clean and decoupled from optional analytical/columnar extensions (`ColumnarExport`) and the optional search module (`axion-search`).

## Workspace Crates

| Crate | Purpose |
| --- | --- |
| `axion-hal` | Hardware Abstraction Layer (`Environment`, `StorageFile`, `AsyncStorageFile`, `Scheduler`, `Network`), `SimEnv` fault-injecting simulator with async buffer-ownership checks, `OsEnv` filesystem + Linux `io_uring` prototype backend, Castagnoli CRC32C, and Xoshiro256++ `DeterministicRng`. |
| `axion-wal` | Write-Ahead Log with 20-byte CRC32C-framed records, torn-tail truncation recovery, and the DST crash-recovery harness. |
| `axion-storage` | Minimal `StorageEngine` trait, decoupled `ColumnarExport` trait, disk-spilling `LsmStore` (WAL memtable + checksummed/Bloom-filtered SSTables), and WAL-backed `RowStore` with checkpoints, MVCC, and PITR. |
| `axion-json` | Std-only deterministic JSON parser/serializer and canonical binary JSONB codec (sorted object keys, normalized `-0.0`, type-tagged byte ordering) shared by document and SQL layers. |
| `axion-doc` | Embedded JSONB document store over `LsmStore`: implicit collections, auto/`_id` documents, dotted field-path indexes, equality `find`, transactions, and WAL-backed durability. See [docs/doc.md](docs/doc.md). |
| `axion-backup` | Full/incremental backup and restore of `TableEngine`/`RowStore` physical files (SST/WAL/manifest/snapshot) with schemas, checksums, LSN/checkpoint basis, PITR, manifest chains, retention pruning, scheduling helpers, optional `axion-crypto` envelope/KMS encryption, repository-wide resumable key rewrap (`axion backup rewrap`), and primary→standby DR replication with verified promotion. |
| `axion-dr-agent` | Edge network DR agent for backup repositories: read-only authenticated framed-TCP primary server with optional TLS/mTLS, token file/env support, persisted epochs/fencing/lease state and opt-in auto-promotion, polling standby replicator with atomic blob/manifest commits, CRC/size verification, resume state and reconnects, plus offline `promote` restore into a new empty data directory with durable epoch increment. |
| `axion-ha` | Synchronous HA/failover for SQL: exact WAL-frame capture with quorum acknowledgment (RPO 0), durable HA log streaming over framed TCP, optional fail-closed TLS/mTLS (`rustls`), log compaction with durable snapshots and chunked CRC32C-checked online snapshot bootstrap (automatic promotion-base snapshot, on-demand creation for lagging standbys), read-only standby engines with identical LSM state, crash-safe pending-apply/snapshot resume, duplicate/gap handling, backup-restore bootstrap, epoch voting/fencing with non-mutating pre-vote, opt-in majority automatic election/failover with persisted terms and leader leases/heartbeats (3/5-node; 2-node auto rejected), quorum-approved dynamic membership add/remove (state v4), drain and targeted leadership transfer, packet-level TCP proxy partition/fault tests, follower read-consistency status/wait-for-index/LSN and bounded-staleness read guard, `axion serve --ha-*` flags/JSON keys, `axion-ha status|state|add-member|remove-member|drain|promote-other` CLI. |
| `axion-consensus` | Single-threaded durable Raft state machine with `InstallSnapshot` log compaction and multi-node DST harness. |
| `axion-db` | Replicated KV engine (`ReplicatedKvNode`) wiring `RaftNode` and `RowStore` together, with durable 2PC prepare/commit/abort commands. |
| `axion-sync` | Deterministic client-local-first sync foundation: `SyncAuthority`/`Replica` state machines, immutable row images/history, column LWW, counter-delta, text-merge, and set-union merge strategies with separate deletion register, pending local commits, serializable read proofs and rejected retry storage, idempotent `TxId` dedupe, query-driven desired/got subscriptions with `AccessLost`, content-addressed schema catalogue with migration lenses, claim-bound RLS policies shipped atomically, query includes/aggregates, shared client groups, and shape coverage/eviction policy, and versioned wire framing over `RowStore`. |
| `axion-sync-server` | Std-only HTTP sync authority library + binary for local-first apps: `SyncServerConfig`/`SyncServer` (`bind`/`bind_shared`/`start`, `local_addr`, `shutdown_flag`, `stop`/`drain`), `POST /sync` length-prefixed `SyncMessage` batches, `/sync/chunked` streaming pokes, `/ws` WebSocket transport, `/sync/sse` event streaming, `/health`, `/search/*` persisted search endpoints, and static file serving with configurable data dir/static root. |
| `axion-sync-ffi` | Std-only C ABI / WASM-compatible bindings over `axion-sync` wire codec and in-memory authority handle; optional `napi` feature exports a Node-API addon surface. |
| `axion-sync-e2ee` | Field-level end-to-end encryption helpers for `axion-sync` cells using `axion-crypto` XChaCha20-Poly1305 authenticated envelopes, with keyed blind-index equality tokens and Paillier server-side encrypted sum aggregates. |
| `axion-sync-sharded` | Deterministic table-sharded multi-authority routing wrapper around `axion-sync` with fan-in reads and metadata fan-out. |
| `axion-sync-relay` | Std-only HTTP relay tier proxying sync batches to an upstream authority. |
| `axion-sharding` | Deterministic CRC32C shard router, multi-Raft shard-group simulator, fault injection, cross-shard two-phase-commit transactions, versioned token routing with split/move/merge resharding, and bounded-staleness follower reads; `SqlShardCluster` adds deterministic sharded SQL routing/2PC over `TableEngine`s, physical online SQL row resharding (shadow snapshot copy + dual writes + cutover/cleanup, crash-resumable), and a quorum-replicated coordinator journal (intents, commit decisions, txn-id high-water, reshard state) with replica failover and idempotent recovery. |
| `axion-manifest` | Std-only deterministic, versioned `AxionManifest` v1: capability list, tables with existing `TableSchema` encode/decode compatibility, layout/index/projection/policy/replication/tiering/retention descriptors, canonical ordering, CRC32C checksum/fingerprint, strict decode/validation, and forward-compatible extension maps. |
| `axion` | Embedded-first facade (`Axion::open`/`open_memory`) over `TableEngine` with SQL/query/transactions/savepoints/checkpoint/reopen, compiled capability `Profile`/`Capabilities` registry (fails closed on uncompiled features), manifest generation, optional `compiler` feature manifest-driven open/apply/validate plus durable advisor jobs/stats/migration, optional `graph` feature property-graph handle/sidecar/`GraphQuery` plus bounded SQL/PGQ with mutations/transactions and PGWire/SQL HTTP routing, optional `hybrid`/`hybrid-lakehouse` features for normal-SQL warm/cold projection routing (facade + shared server frontends via `HybridServerRouter`), optional `analytics` feature strict read-only validation + facade Arrow IPC APIs + opt-in `analytics_addr` read-only HTTP listener, `ShardedSqlServer` sharded SQL HTTP + PGWire frontends (feature `cluster`), and `AxionServer`/`ServeConfig`/`Axion::serve`/`into_engine` (feature-gated `server`/`sql-http`/`sync`) serving PGWire + SQL HTTP + admin + optional analytics + optional sync over one shared disk engine with shared shutdown/readiness/flush. Default build is std-only; optional capabilities are feature-gated. See [docs/facade.md](docs/facade.md). |
| `axion-schema` | Durable table catalog (schema v13 with v1–v12 decode and column/index `BINARY`/`NOCASE`/`UNICODE_NOCASE` collations), typed rows, order-preserving key codec, atomic secondary indexes, and SQL engine with materialized views, `CASE`/`CAST`/arithmetic expressions in projections and `UPDATE ... SET`, aggregate expressions, scalar subqueries in projection/UPDATE, self-referential foreign keys, opt-in system-time/valid-time bitemporal queries, per-session interactive transactions/isolation levels, triggers, UDFs, generated columns and CDC/history. |
| `axion-pgwire` | PostgreSQL Wire Protocol v3 frontend (`PgServer`, `serve_stream`, `PgClient`) with SCRAM-SHA-256/TLS, `COPY TO/FROM` text/CSV, extended-protocol binary result formats, scoped salted-hash API keys and tenant tokens, JWT HS256/RS256/ES256 (static JWKS or OIDC discovery) and LDAP/password authenticators (StartTLS/LDAPS/search), RBAC/table/index scopes, claim and tenant-isolation RLS, per-session transactions, deterministic quotas and QoS classes/timeouts/cancellation, audit log, `SHOW API_KEYS`/`SHOW QUOTAS`/`SHOW QOS`, std-only HTTP/JSON admin endpoints, and `CREATE SEARCH INDEX` / `SEARCH` SQL routing with RBAC and RLS-aware result filtering. |
| `axion-sql-http` | Std-only JSON-over-HTTP SQL API over `TableEngine`: `POST /query` with positional params/max rows, `POST /query-arrow` (alias `/adbc`) deterministic Arrow IPC stream responses, `GET /schema-arrow?table=<name>`, `GET /metadata`, `GET /health`, `/tables`, `/schema`, optional token/API-key auth, read-only mode, request/result limits, SQLSTATE errors, and a minimal `axion-sql-client` CLI. |
| `axion-cdc-connectors` | Blocking external CDC sources and sinks: tailed NDJSON files with offset/dedupe checkpoints, HTTP cursor polling, PostgreSQL logical-replication (`pgoutput`) over TCP/TLS with cleartext/MD5/SCRAM-SHA-256 auth and atomic bounded transactions, Kafka wire-protocol source/sink over TCP/TLS with SASL PLAIN/SCRAM-SHA-256, gzip/snappy record-batch compression (no lz4/zstd), single-topic consumer-group coordination (heartbeat during poll only), idempotent/transactional producer subset (transaction v0; no end-to-end exactly-once), rotating JSONL sink, retrying HTTP webhook sink, and checkpointed at-least-once `SinkDispatcher` over `ChangeSink`/`deliver_changes`/changefeeds. |
| `axion-columnar` | Arrow-layout column buffers (`NullBitmap`, `ColumnBatch`), `.axcol` segments with projection pushdown, and vectorized filter/group-by execution. |
| `axion-hybrid` | `HybridTable`: authoritative `TableEngine` row store plus checksummed `.axcol` v2 materialized projections with row-group stats/pruning/late materialization, atomic sidecar manifests (v3 persisted stats), optional lakehouse cold tier (v2 persisted stats, cache, retention/GC), stale/corrupt fallback, projection/filter/aggregate/top-K analytical scans, independent row oracle, auto-refresh/compaction policies, and normal-SQL routing through the facade/shared server frontends (`HybridServerRouter`). See [docs/hybrid-table.md](docs/hybrid-table.md). |
| `axion-graph` | Std-only deterministic property graph capability integrated behind `axion` feature `graph`: typed `Int`/`Str` node/edge ids with `axion_schema::Value` properties, validation/referential deletes, lazy CSR adjacency/label indices, filters, BFS/DFS, unweighted/weighted shortest paths, weak/strong components, PageRank, triangle count, versioned CRC32C snapshots with atomic `Environment` save/load, facade `graph()/graph_mut()/save_graph()/execute_graph_query` with deterministic `graph.snap` sidecar and `GraphQuery` (neighbors/path/PageRank/triangles), manifest `GraphDescriptor` extensions, compiler `@graph`, and `GraphCapability` planner hooks, plus wave-6 bounded SQL/PGQ (`OPTIONAL MATCH`/`WITH`/`UNION [ALL]`/expressions/aggregates/variable paths), graph mutations/transactions/savepoints/prepared plans, CLI `query|exec|plan`, and PGWire/SQL HTTP graph routing with auth/RBAC/RLS fail-closed checks (full Cypher/PGQ and graph WAL/HA replication remain open). See [docs/graph.md](docs/graph.md). |
| `axion-lakehouse` | Std-only local/HTTP object-store lakehouse: memory/`OsEnv`/`SimEnv` and HTTP object stores with CAS/range reads, append-only columnar segments, versioned manifests, branches/tags/time travel, schema evolution, filter/projection/aggregate scans, std-only AWS SigV4 signing, retrying/redirect-resigning HTTP object store with S3 multipart uploads, optional `http-transport` TCP and `http-tls` rustls HTTPS features. |
| `axion-parallel` | Optional std-only deterministic parallel query helpers: bounded scoped-thread work splitting, ordered row/columnar filter/map/aggregate, hash/index join probes, top-K, and an Environment-backed row table helper. |
| `axion-tpch-bench` | Deterministic TPC-H-style benchmark and validation harness with generated datasets, adapted analytical queries, checksums, timings, and a CLI. |
| `axion-loadtest` | Std-only PGWire load/soak/benchmark edge crate: embedded (`TableEngine<OsEnv>` + `PgServer`) or remote client modes, deterministic per-client key ranges, mixed/insert/read/aggregate/contention workloads, bounded latency histograms, SQLSTATE counters, checksum invariants, JSON reports, and `scripts/soak.sh` / `scripts/soak_matrix.py` / `scripts/long_soak.py`. |
| `axion-durability-bench` | Std-only LSM/TableEngine durability edge benchmark: `SyncPolicy::OnFlush`/`Always`/`EveryN`/periodic-checkpoint modes, plaintext vs `EncryptedEnv` data, single/batch/transaction/checkpoint/cold-reopen/verify-repair workloads, and online full/incremental backup+restore with checksum invariants, JSON/Markdown reports, and `--self-check`. |
| `axion-search` | Optional deterministic search module: BM25 with phrase/prefix/trigram boosts, deterministic HNSW vector index with quantization/incremental persistence, bitset filter planner, exact/IVF vectors with residual prefilters and rerank, metadata filters, hybrid RRF/weighted fusion, checksummed snapshots, and SQL/CLI/HTTP integration (`__cat:search:*` persisted catalog keys). |
| `axion-arrow` | Feature-gated external Apache Arrow / Parquet / DataFusion bridge plus std-only deterministic Arrow IPC stream writer (`rows_to_ipc_stream`); `--features arrow` adds Arrow `RecordBatch` and IPC stream helpers, `--features parquet` adds flat-scalar SNAPPY/uncompressed Parquet export/import, `--features datafusion` adds `LakehouseTableProvider` with projection/filter/limit pushdown. |
| `axion-crypto` | XChaCha20-Poly1305 authenticated encryption at rest: file/snapshot envelopes, transparent `EncryptedEnv` block encryption, and KMS-style key providers (`KeyProvider`, in-memory/env/file, rotation, envelope seal/open/rewrap, FIPS fail-closed policy), with deterministic Environment-sourced nonces. |
| `axion-metrics` | `std`-only structured counters/gauges with labels, deterministic sorted JSON/Prometheus rendering, metrics HTTP exporter, deterministic per-user/tenant/role quota registry (`QuotaLimits`, `QuotaRegistry`), and QoS service-class limits/cancellation (`QosRegistry`, `CancellationToken`). |
| `axion-codegen` | Declarative `.axion` schema parser (legacy attributes, defaults, annotations) and strongly-typed Rust database code generator. |
| `axion-compiler` | Std-only compiler: `.axion`/SQL DDL → deterministic `AxionManifest` + generated Rust + capability checks, additive manifest applier, bounded query history/workload stats, and durable online advisor jobs (build/validate/activate/cancel/rollback, CLI) plus `manifest migrate`. See [docs/compiler.md](docs/compiler.md). |
| `axion-cli` | CLI runner (`axion sim`, `axion cluster-sim`, `axion bench`, `axion serve` with strict JSON config, compiled capability `--profile`, optional shared-engine SQL HTTP (`--sql-http-*`), optional sharded cluster SQL HTTP (`--cluster-http-addr`/`--cluster-shard-count` or `--cluster-shard-dir`/`--cluster-data-dir`/`--cluster-coordinator-dir`, profile `cluster`), optional analytics HTTP listener, optional sync authority (`--sync-addr`/`--sync-data-dir`/`--sync-static-root`, profile `sync`), TLS/mTLS/SCRAM/JWT/OIDC/LDAP, admin HTTP(S), SIGHUP hot reload (including sync TLS), durable state, online backups, `axion compile`, `axion manifest validate|migrate`, `axion schema apply`, `axion advisor ...`, `axion graph query|exec|plan`, `axion backup ...`, `axion restore ...`, `axion rekey`, `axion search`, `axion verify`, plus feature-gated `axion lakehouse ...`). |

## Quickstart

Embedded usage (default build is std-only, no network/server dependencies):

```rust
let mut db = axion::Axion::open("./app")?;
db.execute_sql("CREATE TABLE items (id INT PRIMARY KEY, name TEXT)")?;
db.execute_sql("INSERT INTO items VALUES (1, 'widget')")?;
let rows = db.query("SELECT name FROM items WHERE id = 1")?;
println!("{rows:?}");
```

Run all unit tests and deterministic simulation tests (including the 100,000-op crash-recovery run):

```powershell
cargo test --workspace
```

Capability profiles and optional feature gates (a profile that requests an uncompiled capability fails closed):

```sh
cargo test -p axion
cargo test -p axion --features search
cargo test -p axion --features search,sync,ha,analytics,graph
cargo test -p axion --features server
cargo test -p axion --features server --test server
cargo test -p axion --features sql-http --test server
```

Serve PGWire + SQL HTTP over one engine with a validated profile (default profile is `server`;
`profile`/`--profile` accepts comma/space-separated compiled capabilities and fails closed on
uncompiled requests):

```sh
cargo run -p axion-cli -- serve --config deploy/axion.example.json --profile server
# optional local JSON-over-HTTP SQL on the same engine:
cargo run -p axion-cli -- serve --addr 127.0.0.1:5432 --profile server,search \
  --sql-http-addr 127.0.0.1:8080 --sql-http-read-only
# optional local-first sync HTTP/WS/SSE authority alongside PGWire/SQL HTTP:
cargo run -p axion-cli -- serve --profile server,sync \
  --sync-addr 127.0.0.1:8787 --sync-data-dir ./axion_data/sync
# dedicated sharded SQL HTTP/PGWire over disk shards (profile cluster; optional control plane/replicas):
cargo run -p axion-cli -- serve --profile cluster \
  --data-dir ./axion_cluster --cluster-shard-count 3 \
  --cluster-http-addr 127.0.0.1:8089 --sql-http-token "$TOKEN" \
  --cluster-pg-addr 127.0.0.1:5433
```

Run the CLI simulator directly with a specific seed and operation count:

```powershell
cargo run -p axion-cli -- sim --cycles 100000 --seed 42
```

Run the optional Arrow / DataFusion bridge tests (external crates only compile when enabled):

```powershell
cargo test -p axion-arrow --features arrow
cargo test -p axion-arrow --features parquet
cargo test -p axion-arrow --features datafusion
cargo test -p axion-lakehouse --features http-transport
cargo test -p axion-lakehouse --features http-tls
cargo test -p axion-cli --features lakehouse-parquet,lakehouse-datafusion --test lakehouse_cli
```

Test the HTTP Arrow IPC endpoint and protocol conformance matrices:

```powershell
cargo test -p axion-sql-http
cargo test -p axion-sql-http -p axion-arrow --features arrow
cargo test -p axion-pgwire --test protocol_conformance
cargo test -p axion-schema --test sql_ecosystem_matrix
```

## CI & Soak Automation

GitHub Actions workflows live in `.github/workflows/`:

- `ci.yml` (push/PR): `cargo nextest run --workspace`, workspace doctests, `cargo deny check` supply-chain policy, deterministic CLI WAL simulation (`axion sim --cycles 100000 --seed 42`), a `qa-tools` job (builds `axion-cli` and `axion-loadtest`, runs the Python harness self-checks including `long_soak.py --self-check`, a 12-row SQL differential smoke, and a 2-client x 100-op embedded mixed loadtest smoke, uploading JSON reports as artifacts), feature-gated tests (`axion-arrow` `arrow`/`parquet`/`datafusion`, `axion-lakehouse` `http-transport`/`http-tls`, and the lakehouse CLI with `lakehouse-parquet,lakehouse-datafusion`), and bounded Kani proofs (`cargo kani -p axion-hal`, `-p axion-schema`, `-p axion-sync`) using a pinned Kani 0.68.0 install. Rust dependencies/targets are cached with `Swatinem/rust-cache`.
- `soak.yml` (nightly schedule + manual `workflow_dispatch` with optional `long_soak_secs` input, default `0` = skip): runs the workspace tests, a lightweight multi-seed simulation matrix over release `axion sim` (500k ops), `axion cluster-sim` (5 nodes, 20k ticks), and a seeded WAL crash-recovery DST test for seeds `1, 42, 1337, 424242`, plus a `qa-soak` job that runs the harness self-checks (including `scripts/long_soak.py --self-check`), the 64-row SQL differential matrix, a bounded release embedded mixed soak via `scripts/soak.sh` (8 clients x 2000 ops), and a small `scripts/bench_compare.py` run (PostgreSQL is skipped unless `--postgres-url` is passed; there is no separate `--skip-postgres` flag), uploading JSON/Markdown reports as artifacts. A manual-only `long-soak` job runs `scripts/long_soak.py` against release `axion serve` for the requested duration (validated `1..=18000` seconds; hosted runners have a ~6 h limit, so 24 h runs need local/self-hosted hardware; default nightly remains bounded).

Local equivalents of the QA workflow commands:

```sh
python3 scripts/bench_compare.py --self-check
python3 scripts/long_soak.py --self-check
python3 scripts/sql_diff_sqlite.py --self-check
cargo build -p axion-cli -p axion-loadtest
python3 scripts/sql_diff_sqlite.py --rows 12 --seed 42 \
  --axion-bin target/debug/axion --json-out sql-diff-ci.json
./target/debug/axion-loadtest --clients 2 --ops-per-client 100 \
  --workload mixed --seed 42 --report-json loadtest-ci.json

# bounded local soak equivalent (release in CI; --profile debug also works)
scripts/soak.sh --runs 1 --profile release -- \
  --clients 8 --ops-per-client 2000 --workload mixed \
  --read-pct 70 --rows-prewarm 1000 --seed 42 --fail-fast

# bounded long-soak smoke against release axion serve (default duration 300s; 180s example)
python3 scripts/long_soak.py \
  --axion-bin target/release/axion --loadtest-bin target/release/axion-loadtest \
  --duration-secs 180 --phase-secs 15 --clients 4 --sample-secs 5 \
  --backup-every-secs 30 --restart-every-secs 60 --backup-keep 4 \
  --out-dir /tmp/opencode/long-soak-180

# 24h invocation (not run in CI; local/self-hosted, size disk/cleanup for table growth)
python3 scripts/long_soak.py \
  --axion-bin target/release/axion --loadtest-bin target/release/axion-loadtest \
  --duration-secs 86400 --phase-secs 60 --clients 8 --sample-secs 30 \
  --backup-every-secs 900 --restart-every-secs 3600 \
  --workloads mixed,read-only,aggregate,transaction-contention \
  --out-dir /tmp/opencode/long-soak-24h
```

Observed locally with a debug build: both self-checks (including `long_soak.py --self-check`) print `self-check: OK`; the SQL differential run at rows=12 and rows=64, seed=42 reports **118 cases passed, 0 failed, 4 skipped; 253/253 checks passed** (and `--fuzz 200` seeds 42/2026: **338 passed, 0 failed, 4 skipped**); the 2x100 mixed loadtest reports **200/200 successful ops, 0 errors, invariants `all_ok=true`**; and a debug `scripts/soak.sh --runs 1 -- --clients 2 --ops-per-client 20` reports 40/40 ops and `all_ok=true`. A local release 180 s `scripts/long_soak.py` run (12 phases, 2,144,964 ops, 5/5 online backup+verify+restore, 2/2 verify+restart) passed all functional/invariant checks but failed its RSS-slope threshold due to the then-unbounded in-memory audit log; the `feat/scaling` bounded audit ring (default 10,000 entries) addresses that leak (not re-run as a 24 h soak here); see [docs/durability-benchmarks.md](docs/durability-benchmarks.md) section 4 for exact results and the 24 h caveats. These CI/soak jobs are bounded smoke/regression checks with no latency-threshold assertions, not a long-duration production soak. The SQL matrix is non-exhaustive (four known dialect skips) and `bench_compare.py` is a small, non-authoritative comparison; see [docs/testing-dst.md](docs/testing-dst.md) and [docs/benchmarks-and-status.md](docs/benchmarks-and-status.md).

## Protocols, Arrow IPC & Clients

- `axion-sql-http` serves deterministic JSON at `POST /query` and Arrow IPC stream bytes at
  `POST /query-arrow` (alias `/adbc`), with `GET /schema-arrow?table=<name>` and
  `GET /metadata` for ADBC-style schema/capability discovery. All endpoints share token/API-key
  auth, read-only enforcement, and request/SQL/statement/row/response limits.
- The Arrow IPC writer is std-only and deterministic by default; `--features arrow` enables
  Apache Arrow reader/writer interop in `axion-arrow` for roundtrip tests without changing the
  default build's dependency-free status.
- `axion-sql-client` is a minimal CLI client (`--addr`, `--token`, `--api-key`, `--params`,
  `--max-rows`, `--arrow`). Example:
  ```sh
  cargo run -p axion-sql-http --bin axion-sql-client -- \
    --addr 127.0.0.1:8080 --params '[1]' "SELECT id FROM items WHERE id = $1"
  ```
- PGWire extended protocol edge cases (portal suspension, Describe/Close, binary parameters,
  error/Sync recovery, unsupported COPY/result formats) and common SQL client flows are covered
  by conformance tests. PGWire also supports simple-query `COPY TO/FROM` text/CSV and
  extended-protocol binary result formats (see [docs/protocols.md](docs/protocols.md) for
  endpoints, feature flags, examples, and current limitations such as no Flight SQL/JDBC/gRPC
  adapter).

Back up, verify, restore, and prune a data directory from the CLI:

```sh
cargo run -p axion-cli -- backup create --data-dir ./axion_data --repo ./axion_backup
cargo run -p axion-cli -- backup verify --repo ./axion_backup
cargo run -p axion-cli -- restore --repo ./axion_backup --data-dir ./axion_restored
cargo run -p axion-cli -- backup prune --repo ./axion_backup --keep 3
```

Encrypted offline workflow (same data key semantics as `axion serve`; separate backup key):

```sh
export AXION_DATA_KEY='<64-hex-data-key>'      # or --data-key-file <path>
export AXION_BACKUP_KEY='active=b1;b1=<64-hex>' # backup repository key ring
cargo run -p axion-cli -- backup create --data-dir ./axion_data --repo ./axion_backup \
  --incremental --data-key-env AXION_DATA_KEY --key-env AXION_BACKUP_KEY
cargo run -p axion-cli -- backup verify --repo ./axion_backup --key-env AXION_BACKUP_KEY
cargo run -p axion-cli -- restore --repo ./axion_backup --data-dir ./axion_restored \
  --data-key-env AXION_DATA_KEY --key-env AXION_BACKUP_KEY
cargo run -p axion-cli -- verify --data-dir ./axion_data --prefix axion --data-key-env AXION_DATA_KEY
cargo run -p axion-cli -- verify --data-dir ./axion_data --prefix axion --repair --data-key-env AXION_DATA_KEY
```

`serve`, `backup create`, `restore`, `verify`/repair, and `rekey` hold an exclusive advisory
lock on `<data_dir>/.axion.lock`, so concurrent server/offline operations fail fast. `restore`
refuses a non-empty target directory unless `--force` is passed; `--force` only
overwrites/cleans target-prefix files and leaves unrelated files alone. Without
`--data-key-file`/`--data-key-env`, offline tooling operates on plaintext data directories as
before. See `docs/backup.md` for repository layout, library APIs, PITR, encryption, and
limitations.

`axion serve` can also run **online backups** while serving by configuring
`online_backup_repo` (plus optional `online_backup_prefix`, `online_backup_incremental`,
`online_backup_async`, `online_backup_max_jobs`, `online_backup_jobs_file`, `online_backup_key_file`/`online_backup_key_env`)
and calling `POST /backups`, `GET /backups`, or the job endpoints (`GET /backups/jobs`,
`GET /backups/jobs/{id}`, `POST /backups/jobs/{id}/cancel`) on the admin HTTP(S) listener.
Synchronous backups return `201`; async requests (`{"async":true}` or
`online_backup_async: true`) return `202` with a job id and report progress/cancellation
(queued/running/succeeded/failed/cancelled). The engine mutex is held only for snapshot
staging (flush/sync, metadata/catalog capture, SST hardlink/copy and mutable manifest/WAL
copy); repository copy/encryption/commit runs outside the lock while SQL executes, with the
legacy lock-held copy as fallback when staging is unavailable. Active transactions are
rejected. Job history is bounded and can be persisted across restarts with
`online_backup_jobs_file` (atomic JSON, mode `0600` Unix, corrupt state fails bind closed;
in-progress jobs restore as failed with an interruption note). Both modes write the same
repository layout readable by offline
`backup list|verify|restore`. See `docs/backup.md` for repository layout, online backup
APIs/endpoints, PITR, encryption, and limitations.

Network disaster recovery (`axion-dr-agent`, blocking TLS/mTLS via rustls, no async runtime)
can poll a backup repository from a separate standby host:

```sh
# on the primary host, alongside axion serve's online_backup_repo
# (prefer --token-file with mode 0600 or --token-env; --token is visible in argv)
cargo run -p axion-dr-agent -- primary --repo ./axion_backup \
  --listen 10.0.0.10:7654 --token-file /etc/axion/dr.token \
  [--tls-cert server-chain.pem --tls-key server-key.pem [--tls-ca client-ca.pem]]
# on the standby host (add --key/--key-file/--key-env for encrypted repositories)
cargo run -p axion-dr-agent -- standby --primary primary-host:7654 \
  --token-file /etc/axion/dr.token --repo ./axion_backup --state ./standby.state \
  --interval-secs 30 --tls-ca ca.pem --tls-server-name primary.example.com \
  [--tls-client-cert client.pem --tls-client-key client-key.pem]
# during an outage, offline: verify the standby repo and restore into a new empty dir
# (increments the durable promotion epoch/fence marker in the repository)
cargo run -p axion-dr-agent -- promote --repo ./axion_backup \
  --data-dir ./axion_promoted --prefix axion
```

Replication is **asynchronous and backup-based** (RPO is bounded by backup cadence + poll
interval + transfer time; it is not SQL/WAL streaming). Optional `--auto-promote` requires a
shared `--lease-file` (advisory flock, not a quorum/consensus protocol) and increments the
persisted epoch/fence marker; old primaries are fenced on next contact and should also be
fenced externally. See `docs/backup.md` and `docs/deployment.md` for the protocol, TLS/mTLS,
token, fencing/auto-promotion semantics, runbooks, and limits.

Synchronous RPO-0 SQL replication (`axion-ha`, `axion serve --ha-*`): acknowledge a SQL
write batch only after a majority of active voter members (or `--ha-sync-replicas`) has durably
applied the exact WAL frames; standbys hold identical `TableEngine`/`LsmStore` state, serve
read-only SQL, persist crash-safe pending-apply state, resume/reconnect from the primary's
durable HA log, compact old log entries after checkpointing a durable snapshot, bootstrap
online from a streamed chunked snapshot (or offline `axion backup create` + `axion restore`),
and are promoted at `epoch+1` with majority voting that fences a reachable old primary.
Opt-in `--ha-auto-election` (3+ voters) adds heartbeat-driven standby election using the
same persisted term/vote/log-up-to-date rules with pre-vote, majority leader leases that
fence an old primary on quorum/lease loss, automatic writable-primary handoff, and read-only
old-primary rejoin; 2-node auto election is rejected (use external arbiter/operator
`--ha-force-promote`). Dynamic membership (`axion-ha add-member|remove-member|drain|
promote-other` and `HaPrimary`/`HaStandby` APIs) uses a persisted quorum-approved old+new
majority prepare/commit sequence (single change at a time, no full joint-consensus log) with
draining and targeted auto-standby handoff; both manual and auto promotion create a base
snapshot so lagging/diverged standbys resnapshot online without backup restore. Standbys
expose applied index/LSN, `wait_for_index`/`wait_for_lsn`, lag/contact diagnostics, and an
optional `--ha-read-max-staleness-ms` bounded read guard (follower reads remain
asynchronous, not linearizable). HA RPCs support fail-closed TLS/mTLS; packet-level
link proxy/partition/delay/drop/reorder/duplicate tests cover 3/5-node majority/minority
behavior. See [docs/ha.md](docs/ha.md) for flags, runbook, tested failure/partition
behavior, and exact limits (single-change membership constraints without joint log, in-memory
snapshot transfer/512MiB cap, HA at-rest encryption with local per-node keys/offline rekey
and wire payloads plaintext unless TLS).

Offline data-directory key rotation (stop server; source stays untouched; output must be
absent/empty unless `--force` cleans only a prior marked rekey output):

```sh
export AXION_DATA_KEY='<old-64-hex-data-key>'
export AXION_DATA_KEY_NEW='<new-64-hex-data-key>'   # openssl rand -hex 32
cargo run -p axion-cli -- rekey --data-dir ./axion_data --out ./axion_data.rekey \
  --prefix axion --old-data-key-env AXION_DATA_KEY --new-data-key-env AXION_DATA_KEY_NEW
cargo run -p axion-cli -- verify --data-dir ./axion_data.rekey --prefix axion \
  --data-key-env AXION_DATA_KEY_NEW
# swap while stopped: mv ./axion_data ./axion_data.old && mv ./axion_data.rekey ./axion_data
# then point serve at the new key; rollback = move ./axion_data.old back and restore old key
```

For an encrypted HA data directory, `.axion-ha-*` files are re-encrypted with the new HA
key/cipher; pass `--old-ha-key-file`/`--old-ha-key-env` and `--new-ha-key-file`/
`--new-ha-key-env` when `ha_key_*` differs from `data_key_*` (defaults to the data keys).

`rekey` locks source and target, fails closed on plaintext/wrong-old-key/corrupt/non-regular
source entries, re-encrypts each regular file (skipping `.axion.lock`) via synced temp file
and atomic rename, then structurally verifies the output with the new key and `TableEngine`.
Failures leave the output with `.axion-rekey.state` (`status=failed` plus the owned file
list) for inspection/cleanup; `--force` cleans only files recorded by a prior marked rekey
run and refuses unmarked non-empty directories. See `docs/deployment.md` for the exact swap,
rollback, and backup-key separation procedure.

Reproduce a specific failure seed in the test suite:

```powershell
$env:AXION_SEED = "42"
cargo test -p axion-wal --test dst_crash_recovery
```

## Load, Soak & Benchmarks

`axion-loadtest` is a std-only edge crate that drives AxionDB through PGWire with deterministic
per-client key ranges and verifies table row-count/sum invariants at the end.

```sh
# embedded: fresh temp OsEnv + TableEngine + PgServer on ephemeral 127.0.0.1
cargo run -p axion-loadtest -- --clients 4 --ops-per-client 200 --workload mixed \
  --read-pct 70 --rows-prewarm 1000 --report-json /tmp/loadtest.json

# optional embedded SCRAM auth
cargo run -p axion-loadtest -- --user postgres --password secret --clients 2 --ops-per-client 100

# remote PGWire server
cargo run -p axion-loadtest -- --addr 127.0.0.1:5432 --user postgres --password secret \
  --workload mixed --clients 8 --duration-secs 30 --table soak_items --report-json /tmp/remote.json

# repeated soak with JSON reports, failing on non-zero exit or invariant/error problems
scripts/soak.sh --runs 3 -- --clients 4 --ops-per-client 500 --workload mixed --fail-fast
```

Modes are `mixed`, `insert-only`, `read-only`, `aggregate`, and `transaction-contention`.
Remote runs require a fresh empty table (`CREATE TABLE IF NOT EXISTS` is run, then setup refuses
non-empty tables) so end-of-run checksums are verifiable. See
[docs/benchmarks-and-status.md](docs/benchmarks-and-status.md) for flags, report fields, and Linux
soak examples.

Durability, crash-recovery, SQLite/PostgreSQL durability modes, and a bounded multi-client soak
matrix are documented in [docs/durability-benchmarks.md](docs/durability-benchmarks.md):

```sh
# LSM/TableEngine sync-policy, encryption, checkpoint, reopen/verify/repair, online backup matrix
cargo run --release -p axion-durability-bench -- --json-out /tmp/durability.json

# SQLite WAL/delete x synchronous OFF/NORMAL/FULL, PostgreSQL 17 synchronous_commit,
# and axion serve SIGKILL recovery loop (uses local postgres:17-alpine if present)
python3 scripts/bench_durability.py --axion-bin target/release/axion \
  --json-out /tmp/durability-py.json --markdown-out /tmp/durability-py.md

# bounded sequential 1/4/8/16-client soak matrix with per-op p99.9, RSS, errors, invariants
python3 scripts/soak_matrix.py --bin target/release/axion-loadtest \
  --clients 1,4,8,16 --ops-per-client 2000 \
  --json-out /tmp/soak-matrix.json --markdown-out /tmp/soak-matrix.md
```

Limitations: benchmark data is written under `/tmp` (tmpfs on this host), so `fsync` timings are
not physical-disk/power-loss durability numbers; SQLite is embedded while AxionDB/PostgreSQL use
loopback TCP PGWire; and the shared-host soak results are wall-clock/load dependent. See the doc
for methodology, exact commands, full result tables, contention observations, and caveats.
Real-filesystem fsync/durability, SIGKILL/torn-WAL repair, adversarial power-loss DST, and a
bounded QEMU VM power-cut run are in [docs/durability-physical.md](docs/durability-physical.md)
(`OsEnv` fsyncs affected parent directories after rename/unlink and durable directory/file creation).

Compare relational SQL against PostgreSQL, SQLite, Turso, and DuckDB with the deterministic
cross-engine harness (`psycopg`/`turso`/`duckdb` modules are optional; missing engines skip cleanly):

```sh
python3 scripts/bench_inspirations_sql.py --self-check
python3 scripts/bench_inspirations_sql.py \
  --axion-bin target/release/axion \
  --postgres-url 'host=127.0.0.1 port=55432 user=postgres dbname=bench sslmode=disable' \
  --rows 1000 --repeat 500 --seed 42 --batch-size 100 \
  --json-out /tmp/bench-insp.json --markdown-out /tmp/bench-insp.md
```

It covers `point_select`, `indexed_range`, `aggregate_group_by`, `count_star`,
`individual_insert`, `bulk_insert`, `mixed_read_write`, `update_point`, `delete_insert`,
`join_lookup`, and `transaction_insert`, and verifies timed SELECT results plus final table
state aggregates per engine. See [docs/benchmarks-and-status.md](docs/benchmarks-and-status.md#43-inspirations-relational-sql-benchmark-postgresql-sqlite-turso-duckdb-axiondb)
for methodology and measured results.

Compare features borrowed from TigerBeetle, Kuzu, LanceDB, Dolt, Zero, Meilisearch, Qdrant,
and DuckDB columnar analytics with eight sequential harnesses (methodology, observed local
results, and caveats in
[docs/inspiration-benchmarks.md](docs/inspiration-benchmarks.md)):

```sh
# TigerBeetle ledger (needs a TigerBeetle 0.18.x binary) vs Axion SQL transactions
/tmp/opencode/insp-venv/bin/python scripts/bench_inspirations_ledger.py \
  --axion-bin target/release/axion --tigerbeetle-bin /path/to/tigerbeetle --counts 1000,10000

# Kuzu embedded graph traversal vs Axion SQL indexed join (needs Python kuzu)
/tmp/opencode/insp-venv/bin/python scripts/bench_inspirations_graph.py \
  --axion-bin target/release/axion --rows-list 1000,10000 --repeat 100 --seed 42

# LanceDB vector search vs axion-search vector_bench (needs lancedb/pyarrow/numpy)
CARGO_INCREMENTAL=0 CARGO_PROFILE_RELEASE_DEBUG=0 cargo build --release -p axion-search --bin vector_bench
/tmp/opencode/insp-venv/bin/python scripts/bench_inspirations_vector.py \
  --vector-bench-bin target/release/vector_bench --n-list 1000,10000 --queries 100 --k 10

# Dolt branching/commits/time travel vs Axion lakehouse (needs dolt + pymysql)
CARGO_INCREMENTAL=0 CARGO_PROFILE_RELEASE_DEBUG=0 cargo build --release -p axion-lakehouse --bin lakehouse_version_bench
/tmp/opencode/insp-venv/bin/python scripts/bench_inspirations_versioning.py \
  --dolt-bin /path/to/dolt --lakehouse-bin target/release/lakehouse_version_bench \
  --counts 1000,10000

# Axion sync baseline (script) and real @rocicorp/zero stack (needs Node/npm + Docker Postgres)
CARGO_INCREMENTAL=0 CARGO_PROFILE_RELEASE_DEBUG=0 cargo build --release -p axion-sync-server --bin sync_bench
/tmp/opencode/insp-venv/bin/python scripts/bench_inspirations_sync.py \
  --sync-bench-bin target/release/sync_bench --counts 1000,10000
/tmp/opencode/insp-venv/bin/python scripts/bench_inspirations_zero_sync.py \
  --counts 1000,10000 --workspace-dir /tmp/opencode/zero-bench --npm-cache /tmp/opencode/npm-cache

# Meilisearch-style search features vs in-process Rust search_features_bench (needs Meilisearch binary)
CARGO_INCREMENTAL=0 CARGO_PROFILE_RELEASE_DEBUG=0 \
  cargo build --release -p axion-search --bin search_features_bench --bin vector_bench
python3 scripts/bench_inspirations_search.py --self-check
python3 scripts/bench_inspirations_search.py \
  --meili-bin /path/to/meilisearch --search-bench-bin target/release/search_features_bench \
  --n-list 1000,10000 --queries 100 --k 10 --json-out /tmp/bench-search.json

# Qdrant HNSW style vector search vs axion-search vector_bench (needs Qdrant binary + numpy)
python3 scripts/bench_inspirations_qdrant.py --self-check
python3 scripts/bench_inspirations_qdrant.py \
  --qdrant-bin /path/to/qdrant --vector-bench-bin target/release/vector_bench \
  --n-list 1000,10000 --dims-list 32,64 --queries 100 --k 10 --json-out /tmp/bench-qdrant.json

# DuckDB/PyArrow columnar + Parquet vs Axion columnar_bench/parquet_bench (needs duckdb/pyarrow/numpy)
CARGO_INCREMENTAL=0 CARGO_PROFILE_RELEASE_DEBUG=0 cargo build --release -p axion-columnar --bin columnar_bench
CARGO_INCREMENTAL=0 CARGO_PROFILE_RELEASE_DEBUG=0 cargo build --release -p axion-arrow --features parquet --bin parquet_bench
/tmp/opencode/insp-venv/bin/python scripts/bench_inspirations_columnar.py \
  --columnar-bench-bin target/release/columnar_bench \
  --parquet-bench-bin target/release/parquet_bench \
  --rows-list 100000,1000000 --repeat 10 --k 100
```

`scripts/zero_sync_app/` holds the minimal Zero schema/query/mutator API server and Node client
used by the Zero orchestration script.

Each script supports `--self-check`, `--json-out`, and `--markdown-out`.

## Operations, Security & Multi-Tenancy

- **Scoped API keys** (`axk_<id>_<base64url-secret>`): minted via `ApiKeyStore::create(ApiKeySpec)`, stored only as salted PBKDF2-HMAC-SHA256 hashes (constant-time verify), with role, table/index scopes (exact, `*`, or `prefix*`), optional claims, expiry, revoke/list metadata (never secrets/hashes). Clients connect with `PgClient::connect_with_api_key` / `connect_with_tenant_token`; startup accepts `api_key` or `tenant_token` alongside existing SCRAM/TLS.
- **Tenant/claim RLS**: `PgServerConfig::with_tenant_policy(table, column)` enforces strict `tenant` isolation (denies sessions without a tenant claim; tenantless admins manage schema), and `with_claim_row_policy(claim, table, column)` injects equality filters from API-key claims. API-key metadata accepts `tenant`, and keys with a tenant work as tenant tokens.
- **Quotas**: `QuotaLimits { max_queries, max_rows, max_bytes }` via `PgServerConfig::with_quota(user, ..)`, `with_tenant_quota(tenant, ..)`, and `with_role_quota(role, ..)` (stricter component-wise limits apply). Exceeding a quota returns SQLSTATE `53400` with a clear message, records an audit failure, and increments `pgwire_quota_rejections_total{subject,resource}`. Counters reset with `QuotaRegistry::reset`/`reset_all` or admin HTTP.
- **Admin HTTP/JSON** (`PgServer::spawn_admin_http_server`): `GET /health`, `/metrics`, `/metrics/prometheus`, `/config`, `/audit`, `/keys`, `/backups`, `/backups/jobs`, `/backups/jobs/{id}`, `/quotas`, `/qos`; `POST /keys`, `POST /keys/{id}/revoke`, `POST /backups`, `POST /backups/jobs/{id}/cancel`, `POST /quotas/reset`, `POST /quotas/{subject}/reset`, `/qos/cancel|clear/*`, `/qos/cancel-all`. `/health` is public. Bearer auth is enabled when `with_admin_token` (legacy full-access token) or scoped `with_admin_token_scoped`/`with_admin_token_entry` (`AdminScopes`: `read`, `ops`, `keys`, `backup`, `full`/`admin`; bitflags) is configured; missing/wrong token returns `401`, insufficient scope returns `403` JSON, all configured tokens are compared in constant time in deterministic order, and tokens are never logged. Scope map: `read` = all non-health GET routes, `keys` = key create/revoke, `ops` = quota reset + QoS cancel/clear/cancel-all, `backup` = backup create/cancel, `full`/`admin` = everything. Admin mutations and denials are audited with token label (`admin:<label>`, never token) and counted in `pgwire_admin_requests_total{route,status}`. Optional admin TLS via `with_admin_tls(cert_pem, key_pem)` wraps accepted admin connections with rustls (HTTPS); plaintext remains the default when unset. `POST /backups` runs an online backup (optional body `{"incremental":true|false,"async":true|false}`, `201` summary or `202` job record; 409 active transaction; 400 no backup configured); the engine lock is held only for snapshot staging, then blob copy/encrypt/commit runs concurrently with SQL (fallback lock-held copy when staging is unavailable); async workers report progress/cancellation (`preparing`/`staging`/`copying`/`committing`/`complete`). `GET /backups` lists repository manifests with the configured key/provider. SQL introspection: `SHOW API_KEYS` (admin), `SHOW QUOTAS` (own subject; admin sees all), `SHOW QOS`.
- **Enterprise auth & key management**: JWT HS256/RS256/ES256 validation with static keys/JWKS or OIDC discovery/JWKS fetch over std HTTP(S) with ETag/expiry/NextUpdate caching, unknown-kid refresh/rotation, optional background refresh (`with_background_refresh`, wall clock, stopped on drop) + `refresh_now`, bounded redirects (5 default, HTTPS->HTTP downgrade rejected, credential stripping), HTTP(S) proxies (`HTTP_PROXY`/`HTTPS_PROXY`, CONNECT for HTTPS, optional basic proxy auth, TLS-over-TLS to HTTPS proxies), CA file/system roots (`SSL_CERT_FILE` or `/etc/ssl/certs/ca-certificates.crt`, explicit wins), mTLS client identity, and fail-closed errors; issuer/audience/expiry/nbf checks, role/tenant/RLS/service-class claim mapping; pluggable password and LDAP v3 authenticators with simple bind, StartTLS/LDAPS via rustls, search/bind-or-search group lookup, compound AND/OR/NOT/equality/present/substring/range filters, RFC 2696 paged results with entry/page limits, LDAP SASL PLAIN over StartTLS/LDAPS, and opt-in anonymous recursive referral following with loop/hop limits; KMS-style key providers (in-memory/env/file/HTTP KMS) with XChaCha20-Poly1305 and AES-256-GCM v2 envelopes, rotation/rewrap hooks, and fail-closed FIPS policy (operator-attested external KMS only; no certification). See [docs/enterprise.md](docs/enterprise.md) and [docs/fips-kms.md](docs/fips-kms.md).
- **QoS & service classes**: `ServiceClass::{Low,Normal,High}` per-tenant/subject concurrency, rows/bytes, timeouts and cancellation tokens, with SQLSTATEs `53400`/`57014`, `SHOW QOS`, admin `/qos` endpoints, metrics, and audit entries.
- **Scaling & overload protection**: bounded group-commit query queue (`max_pending_queries`, default `1024`, SQLSTATE `53300` overflow, audit/metric `pgwire_query_queue_rejections_total{reason,class}`, depth/limit gauges), bounded FIFO batches with high-class priority, bounded in-memory audit ring (`audit_max_entries`, default `10000`, durable file append preserved), allocation-free hot metrics path, and reduced ReadCommitted commit-history overhead; see `docs/operations.md` and `docs/benchmarks-and-status.md` for soak numbers and remaining single-engine-mutex limits.
- **CLI**: `axion serve --config serve.json` configures production PGWire, compiled capability `profile` (`--profile`, fail-closed validation), optional shared-engine SQL HTTP (`sql_http_addr` + token/read-only/limit fields, optional TLS via `tls_cert`/`tls_key`, graceful shutdown via the same shutdown flag), optional sharded cluster SQL HTTP/PGWire (`cluster_http_addr`/`cluster_pg_addr` + `cluster_shard_count` or `cluster_shard_dirs`, `cluster_data_dir`, `cluster_coordinator_dirs`, optional networked control plane `cluster_control_addr`/`cluster_node_id`/`cluster_peers`/`cluster_token*`/`cluster_tls_ca`/`cluster_control_data_dir`, bounded sync shard replicas `cluster_shard_replicas`/`cluster_replica_token*`; profile `cluster`, SQL HTTP reuses `sql_http_token*`/`sql_http_read_only`/`sql_http_max_*`, PGWire reuses SCRAM/TLS/RBAC/extended query; `axion cluster status|replica` diagnostics/process; limits in `docs/facade.md`; no HA/admin/sync/encryption in sharded mode), optional local-first sync authority (`sync_addr`/`sync_data_dir`/`sync_static_root`/`sync_token*`/`sync_tls_*`, profile `sync`, separate RowStore with optional bearer auth/rustls TLS/encrypted store, SQL mirror tables for backup/HA, shared shutdown, non-loopback requires token or TLS or `--allow-insecure`), TLS, SCRAM users, JWT/OIDC (including CA file/system roots, HTTP(S) proxies, redirect limit defaults, and optional background refresh), LDAP v3 (URL/TLS CA/system roots/mTLS, direct or search bind, SASL PLAIN, group/tenant maps, paging, bounded recursive anonymous referrals with loop detection), encrypted storage with `data_cipher` (`xchacha20-poly1305` default or `aes-256-gcm`; `fips_mode` fails closed for raw data keys), failed-login lockout (`auth_max_failures`/`auth_failure_window_secs`/`auth_lockout_secs`), admin HTTP/TLS (optional `admin_tls_cert`/`admin_tls_key`), durable operational state files (`api_keys_file`/`audit_file`/`quota_file`/`metrics_file`/`online_backup_jobs_file`), bounded in-memory audit ring (`audit_max_entries`, default `10000`), bounded pending query queue (`max_pending_queries`, default `1024`; overload `53300`), online backup repository/key/KMS (`online_backup_*` plus cipher and strict `online_backup_fips_mode`), synchronous HA primary/standby replication (`--ha-*`/`ha_*` keys including `--ha-key-file`/`--ha-key-env`, optional TLS/mTLS, encrypted HA at-rest files with encrypted data dirs, log compaction and online snapshot bootstrap, opt-in majority auto-election/leases with pre-vote, quorum-approved dynamic membership/drain/transfer via `axion-ha` CLI, follower read staleness diagnostics/guard), scoped admin tokens (`admin_tokens` and file/env sources), connection cap/socket timeouts, graceful SIGINT/SIGTERM drain (`shutdown_grace_ms`), periodic dirty-state flush (`state_flush_interval_ms`, default `5000`, `0` disables), and SIGHUP hot reload of TLS/users/admin TLS/admin token/JWT/OIDC/LDAP settings; CLI flags override config values. Sharded cluster mode (`profile=cluster` + `cluster_*` options) serves the documented fail-closed SQL subset from `SqlShardCluster` over disk shards with SQL HTTP and/or PGWire (`PgBackendServer` reuse: SCRAM/TLS/RBAC/extended query/params, buffered explicit transactions/2PC, SQLSTATE mapping, RLS fail-closed), optional networked Raft metadata/2PC control plane (`axion-sharding::control`, persisted log/snapshot, quorum writes/barrier reads, election/failover, `axion cluster status`), bounded synchronous shard replication (`cluster_shard_replicas`, `axion cluster replica`, manual promotion), mirrored local coordinator dirs fallback, online SQL row reshard APIs/step/cutover/cleanup, and graceful SIGINT/SIGTERM drain; no HA/admin/sync/encrypted shards/online backup/SIGHUP, SQL subset limits, fixed control-plane voters with optional TLS-only control/replica transports (tokens required; no plaintext fallback when cluster TLS is configured), sharded PGWire savepoints over buffered DML, text/CSV COPY, and DDL-only CREATE/DROP transactions supported, no mixed DDL+DML/MVCC/replica reads, and shard replication fails closed without automatic failover or background catch-up. See the schema below for the fail-closed startup rules and `docs/deployment.md` for the production runbook.
- See [docs/operations.md](docs/operations.md), [docs/enterprise.md](docs/enterprise.md), and [docs/security-audit.md](docs/security-audit.md) for API examples and limitations (OIDC in-process cache, no HTTP/2/revocation, LDAP SASL PLAIN over TLS only with bounded recursive referrals but no SASL EXTERNAL, AES-256-GCM/HTTP KMS/attestation hooks are operator-attested and not FIPS-certified, operational state persisted only when `*_file` paths are configured, quota/metrics flushed on reset/periodic `state_flush_interval_ms`/flush/shutdown rather than every query, rows/bytes charged after execution, QoS/session runtime state stays in memory, QoS preemption boundaries, admin scopes are route-level not per-key/table ACLs, failed-login lockout is per-username in-memory per-process).
- **Final production-wave limits (honest)**: the Phase 1 unified runtime serves PGWire + optional SQL HTTP + optional local-first sync HTTP/WS/SSE + admin/search in one process (sync authority rows+seq are mirrored into SQL `axion_sync_rows`/`axion_sync_meta` tables for checkpoints/backup/HA primary replication; the full durable sync mirror also carries history/commit dedupe/query metadata/policies/schemas/search snapshots with CRC/version checks, auto-recovers mirror failures on the next request/startup, and supports sync mTLS/rate limiting/TLS reload and `axion rekey` sync-subtree migration); analytics reads are served by the opt-in read-only `analytics_addr` HTTP listener (strict single-statement read-only gate, JSON rows/Arrow IPC, optional TLS via `tls_cert`/`tls_key`, no bound params) when profile `analytics` is enabled; hybrid warm/cold routing is active for profiles including `hybrid` over PGWire/SQL HTTP/analytics; profile-driven HA (`ha`/`cluster`) requires complete `--ha-*` config and starts HA when no sharded `cluster_*` options are present; sharded SQL is served by the dedicated profile `cluster` SQL HTTP frontend; analytics/lakehouse pushdown beyond the conservative hybrid subset remains separate, the sync server supports optional bearer auth, rustls TLS, and encrypted at-rest store/search snapshots (non-loopback requires token or TLS unless `--allow-insecure`; unconfigured loopback remains plaintext/unauthenticated), SQL HTTP and analytics are plaintext unless `tls_cert`/`tls_key` are configured (then both listeners are TLS-only with no plaintext fallback) and drain active connection handlers up to their 5 s `drain_timeout` on shutdown (still-blocked handlers are left to socket timeouts), and facade `Axion::into_engine`/server rejects in-memory `SimEnv` handles. `axion serve --ha-*` provides synchronous majority-quorum SQL/WAL replication and epoch-fenced promotion, with optional fail-closed TLS/mTLS, bounded HA log compaction via durable snapshots with chunked online snapshot bootstrap, and opt-in majority automatic election/failover with leader leases/heartbeats (3+ voters; 2-node auto rejected, operator `--ha-force-promote` with external fencing required); remaining limits are single-in-flight durable joint-consensus membership with automatic safe both-quorum abort/rollback or deferred rollback when a quorum is unavailable (running/caught-up voter prerequisite, immutable member addresses, isolated removed nodes must be stopped/cleaned, best-effort commit propagation healed by heartbeat; `promote_other` requires an auto-election target), packet-level partitions are tested with an in-process TCP proxy harness/process-level asymmetric-fault proxy loopback kernel netem, and real kernel netem across 3 process network namespaces/veths/bridge (single-host namespaces validated inside unprivileged `unshare -Urn`), old fenced primaries rejoin read-only and lagging/diverged standbys recover via automatic snapshot when the new leader has its snapshot/log (missing/corrupt snapshot or lost primary state still fails closed to backup), follower reads are asynchronous (max-staleness guard is bounded-known-lag, not linearizable), snapshot transfer is in-memory on the primary/standby (512MiB cap) and both manual/auto promotion create a base snapshot (with lazy creation if absent), and HA at-rest encryption supports encrypted data directories (`AXHE` authenticated state/log/snapshot, data key or separate `ha_key_*`, local per-node keys/offline `axion rekey`, fail-closed wrong key/tamper/truncation, payloads plaintext on the wire unless TLS/mTLS). `axion-dr-agent` is asynchronous backup-repository DR (RPO bounded by backup cadence + poll/transfer time) with epoch/fence metadata and optional advisory `flock` lease-gated auto-promotion; it is not quorum fencing and critical failover needs external fencing plus manual promotion. Online backups hold the engine lock only for snapshot staging, then copy/commit outside the lock (legacy lock-held fallback), reject active transactions, cancel cooperatively between files/blobs, and persist bounded job history only with `online_backup_jobs_file` (no durable job queue/resumable cancel/scheduler). At-rest/backup crypto supports XChaCha20-Poly1305 and AES-256-GCM plus an optional HTTP KMS provider with operator attestation fields; FIPS mode is fail-closed and relies on an operator-attested external KMS/HSM (no built-in FIPS certification/validated module and no HSM client library). CDC Kafka stays at-least-once with limited transaction support (no TxnOffsetCommit/read_committed/multi-broker coordinator), gzip/snappy only (no lz4/zstd), no SASLprep/NFC normalization, and no background heartbeat thread. Release signatures are optional and use operator keys; Docker full build/smoke requires a Docker daemon, and Helm chart rendering requires the `helm` CLI (dry-run/static checks do not build or render). Deployment artifacts were runtime-validated on 2026-12-25/26: release `axion` compiled from source inside an Ubuntu 24.04 container and Docker prebuilt runtime smoke passed on Ubuntu 24.04 (`scripts/docker_smoke.sh --prebuilt`, admin HTTPS/auth, real `psql` TLS SQL, persistent volume reopen, SIGTERM/state flush, no baked secrets; static musl build unavailable without musl-gcc, and exact `docker build .` with `rust:1.85-bookworm`/Debian runtime was not completed), Helm lint/template (default + feature fixture, kubeconform valid), rendered config startup against the real binary, raw manifest config startup, and systemd unit/backup-script checks; real 3-network-namespace/veth/bridge kernel-netem multi-host HA failover/heal was also validated unprivileged inside `unshare -Urn` (`scripts/ha_netns_test.sh`). Live Kubernetes apply/rollout, Compose `up`, and real systemd PID1 remain host/cluster-only (details in `docs/deployment.md`).

`release.yml` builds and packages tagged `v*` releases (release archive, checksums, CycloneDX
SBOM, GitHub Release) and publishes `ghcr.io/fnprog/axiondb` container images. `pages.yml`
builds the Astro landing website (`website/`) and Astro Starlight documentation site
(`docs-site/`) and deploys them to GitHub Pages; when Actions is unavailable, Pages can be
served from the `gh-pages` branch built and pushed by `scripts/deploy_pages.sh`. See
[CHANGELOG.md](CHANGELOG.md).

## Deployment

Production deployment artifacts and runbook (single-node artifacts; synchronous HA is
configured via `axion serve --ha-*` and documented in [docs/ha.md](docs/ha.md)). Release
signatures are optional and use operator-provided GPG/OpenSSL keys; a full Docker
build/smoke requires a Docker daemon (runtime smoke was validated with `--prebuilt`),
and Helm chart rendering/validation requires the `helm` CLI (also run in CI):

- [docs/deployment.md](docs/deployment.md) — prerequisites/build, secure config
  generation, credentials/key permissions, TLS/firewall, data/PVC sizing,
  backup/verify/restore/rewrap/PITR, repair, upgrades, monitoring, incident recovery,
  security checklist, and known production limitations.
- [Dockerfile](Dockerfile), [.dockerignore](.dockerignore), and
  [deploy/docker-compose.yml](deploy/docker-compose.yml)
- [deploy/axion.example.json](deploy/axion.example.json) — secure config placeholders
- [deploy/systemd/axion.service](deploy/systemd/axion.service),
  [axion-backup.service](deploy/systemd/axion-backup.service), and
  [axion-backup.timer](deploy/systemd/axion-backup.timer) — hardened unit plus scheduled
  encrypted incremental backup/verify/prune
- [deploy/kubernetes/axion.yaml](deploy/kubernetes/axion.yaml) and
  [deploy/kubernetes/README.md](deploy/kubernetes/README.md) — single-node manifest
- [deploy/helm/axion](deploy/helm/axion) — production Helm chart (Deployment,
  Service, PVC, ServiceAccount, NetworkPolicy, PodDisruptionBudget, existingSecret
  admin/data/users/JWT/TLS support, schema/validation notes)
- [scripts/docker_smoke.sh](scripts/docker_smoke.sh) — Docker build or `--prebuilt`
  runtime image + TLS/admin/HTTPS/psql-or-stdlib SQL smoke test, persistence/reopen,
  graceful SIGTERM/state flush, no-baked-secret checks, and `--dry-run` static checks;
  [scripts/pgwire_smoke.py](scripts/pgwire_smoke.py) is the stdlib SCRAM smoke client
  fallback when libpq/psql SCRAM is rejected.
- [scripts/package_release.sh](scripts/package_release.sh) — release tar.gz +
  `SHA256SUMS` packaging for binary/config/docs/systemd/Kubernetes/Helm, with
  optional deterministic CycloneDX SBOM (`--sbom`) and detached GPG/OpenSSL
  signatures (`--sign-gpg`/`--sign-openssl`)
- [scripts/generate_sbom.py](scripts/generate_sbom.py) — stdlib deterministic
  CycloneDX 1.5 SBOM generator from `Cargo.lock`
- [deploy/healthcheck.sh](deploy/healthcheck.sh) — dependency-free admin health probe

## Time Travel, CDC, Lakehouse & Transactions

- **System + valid time**: opt-in per-table `WITH SYSTEM_TIME [RETENTION n]` history with `AS OF <seq|TIMESTAMP>`, `FOR SYSTEM_TIME AS OF|ONLY AS OF|ALL|BETWEEN`, hidden `_system_from`/`_system_to` projection columns, per-key history index, retention with baseline/watermark, `ERASE FROM table [WHERE ...]`, plus `WITH VALID TIME (vf, vt)` tables, `FOR VALID_TIME CURRENT|ALL|AS OF|ONLY FROM...TO`, hidden `_valid_from`/`_valid_to`, parameterized temporal tokens (`execute_sql_with_params`, including `BLOB`), split-safe valid-time `UNIQUE` columns, hidden period predicates in DML, hybrid cold historical JOIN/CTE snapshot routing plus cold `BETWEEN`/`ONLY` version-stream routing, and atomic `UPDATE/DELETE ... FOR PORTION OF VALID_TIME` period splitting/coalescing with `(primary key, valid-from)` row identity; schema encoding v13 with v1-v12 decode compatibility. See [docs/bitemporal.md](docs/bitemporal.md).
- **CDC connectors**: `axion-cdc-connectors` tails NDJSON files (offset/dedupe checkpoints), cursor-polling HTTP sources, PostgreSQL logical replication (`pgoutput`) over TCP/TLS with SCRAM-SHA-256/MD5/cleartext auth and atomic bounded transactions, and Kafka-wire topic partitions over TCP/TLS with SASL PLAIN/SCRAM-SHA-256, gzip/snappy compression, single-topic consumer-group offset coordination, and an idempotent/transactional producer subset into tables, and delivers changefeeds to rotating JSONL, retrying webhook, or Kafka-wire sinks with at-least-once cursor dispatch. See [docs/cdc-connectors.md](docs/cdc-connectors.md) for Kafka's limited transaction subset, no lz4/zstd or SASLprep, poll-driven heartbeats, and other limits.
- **Hybrid cold time travel**: `HybridTable::query_sql` routes single-table analytical `AS OF <seq>` / `FOR SYSTEM_TIME AS OF <seq>` queries to matching cold lakehouse snapshots when recorded (schema-checked, works against stale active heads; otherwise falls back to row history in `Auto`), in addition to existing cold branches/tags/snapshot APIs.
- **Lakehouse**: local/HTTP object-store lakehouse with Parquet export/import (`axion-arrow --features parquet`), DataFusion provider (`--features datafusion`), and feature-gated CLI commands. See [docs/lakehouse.md](docs/lakehouse.md).
- **Transactions & sharding**: per-session PGWire transactions, savepoints, `READ COMMITTED`/`REPEATABLE READ`/`SERIALIZABLE` snapshot semantics, token-route resharding and follower reads, plus DR replication/failover. See [docs/transactions.md](docs/transactions.md) and `docs/architecture.md`.

## Real-World Example Apps

| Example | Scenario | Exercises |
| --- | --- | --- |
| `examples/todo-app` | Personal task tracker | SQL CRUD, secondary indexes, benchmarks, and columnar `GROUP BY` analytics |
| `examples/expense-ledger` | Personal/business expense ledger | Joins, CTEs, window functions, correlated subqueries, indexed date-range planner, crash persistence |
| `examples/helpdesk-pgwire` | Multi-tenant support desk | PGWire simple/extended queries, SCRAM auth, RBAC, per-user RLS, audit logs |
| `examples/field-service-sync` | Offline technician job sync | Two offline devices, counter + three-way text merge, RLS claims, maintained aggregate views, encrypted customer notes |
| `examples/warehouse-inventory` | Sharded warehouse stock transfers | Multi-Raft shards, cross-shard 2PC transfers, insufficient-stock rejection, leader failover |
| `examples/sync-notes` | Local-first browser notes | HTTP sync server, TypeScript client, query subscriptions, `AccessLost`, reconnect/resume |

## Search SQL, CLI, and HTTP

`axion-search` is wired into PGWire SQL, the CLI, and the sync HTTP server without adding
dependencies to kernel crates. Search index snapshots are checksummed `axion-search` snapshots;
SQL-created indexes are stored under reserved `__cat:search:index:*` keys in the shared
`TableEngine` WAL/LSM store, while CLI/HTTP snapshots live under the configured data directory.

### PGWire SQL

```sql
CREATE TABLE docs (id INT PRIMARY KEY, body TEXT, embedding TEXT, lang TEXT, price INT);
INSERT INTO docs VALUES
  (1, 'quick brown walrus', '[1.0, 0.0]', 'en', 10),
  (2, 'walrus walrus walrus', '[0.0, 1.0]', 'fr', 20),
  (3, 'slow turtle', '[0.9, 0.1]', 'en', 30);

CREATE SEARCH INDEX docs_idx ON docs TEXT body VECTOR embedding
  METADATA lang, price
  WITH (metric = 'cosine', k1 = 1.2, b = 0.75);

-- BM25 text with metadata AND/OR/NOT/IN/comparison filters
SEARCH docs_idx TEXT 'walrus' FILTER lang = 'en' AND price >= 10 LIMIT 5;

-- exact or IVF vector search (configure clusters/nprobe/rerank with WITH (...))
SEARCH docs_idx VECTOR '[1.0, 0.0]' FILTER lang != 'fr' LIMIT 2;

-- hybrid RRF or weighted fusion
SEARCH docs_idx TEXT 'walrus' VECTOR '[1.0, 0.0]'
  HYBRID RRF K 60 LIMIT 3;
SEARCH docs_idx TEXT 'walrus' VECTOR '[1.0, 0.0]'
  HYBRID WEIGHTED 0.5 0.5 LIMIT 3;

SEARCH REFRESH docs_idx;   -- rebuild after table writes (table indexes are explicit-refresh)
SHOW SEARCH INDEXES;
DROP SEARCH INDEX docs_idx;
```

Recent SQL expression coverage includes `COUNT(DISTINCT expr[, ...])` (NULL-skipping, including multi-argument distinct tuples), `INSERT ... ON CONFLICT ... DO UPDATE SET <expression>` with target-row and `excluded.<col>` references (arithmetic/scalar/`CAST`/`CASE`/`COALESCE`, preserving constraints/RLS/triggers/history/CDC/indexes/transactions), and expression `COLLATE NOCASE`/`COLLATE BINARY` for ASCII case-insensitive comparisons, `IN`/`BETWEEN`, `ORDER BY`, `GROUP BY`, `DISTINCT`, and `COUNT(DISTINCT)`. Column/index DDL `COLLATE BINARY`/`NOCASE`/`UNICODE_NOCASE` is persisted in schema v12 (v1-v11 decode) and enforced for PK/UNIQUE/FK/index storage, lookups, ordering/grouping/windows/min-max, joins, constraints, views/CTEs, stats/history/backup, and hybrid row fallback; locale-specific collations and set-operation collation dedup remain unsupported/fail closed. `ON CONFLICT` still targets one PK/UNIQUE column and rejects aggregate/subquery SET expressions. See [docs/bug-hunt.md](docs/bug-hunt.md) for details and limits.

Search result columns are `id, score, vector_score, text_score, text`. `CREATE/DROP SEARCH INDEX`
are Admin DDL; `SEARCH` queries are read-only; `SEARCH REFRESH` is a write. For table-bound
indexes, PGWire equality row-level security filters are re-applied at query time so restricted
rows never leak in hits. Metadata filter values support strings, numbers, booleans, NULL,
`DATE '...'`, and `TIMESTAMP '...'`. Supported `WITH` options: `metric` (`cosine`/`dot`/`l2`),
`k1`/`bm25_k1`, `b`/`bm25_b`, `clusters`/`ivf_clusters` (`none` for exact, `0` for auto IVF),
`nprobe`/`ivf_nprobe`, `rerank`/`ivf_rerank`. Vector columns are `TEXT` containing `[x, y, ...]`.

### CLI

```sh
axion search init --data-dir ./search_data --index docs --metric cosine
axion search upsert --data-dir ./search_data --index docs --id 1 \
  --text "quick brown walrus" --vector "[1.0, 0.0]" --attr lang=en --attr price=10
axion search query --data-dir ./search_data --index docs \
  --text walrus --filter "lang = 'en' AND price >= 10" --limit 5
axion search query --data-dir ./search_data --index docs \
  --text walrus --vector "[1.0, 0.0]" --hybrid rrf --limit 3
axion search delete --data-dir ./search_data --index docs --id 1
axion search show --data-dir ./search_data --index docs
axion search list --data-dir ./search_data
```

CLI snapshots are written atomically as `search_<name>.snap` in `--data-dir` and reload on every
invocation; `--clusters auto|none|<n>`, `--nprobe`, `--rerank none|<n>`, `--k1`, and `--b`
configure the deterministic BM25/vector index.

### Production `axion serve`

`axion serve --config <serve.json> [override flags...]` accepts a strict JSON object.
Unknown keys, duplicate keys, wrong types, bad TLS/credential files, and insecure
non-loopback binds fail with a non-zero exit before binding or opening the data dir.
The config parser is std-only; no new dependencies were added.

| JSON key | Type | Meaning |
| --- | --- | --- |
| `addr` | string | PGWire listen `host:port` (default `127.0.0.1:5432`) |
| `data_dir` | string | Storage directory (default `./axion_data`) |
| `profile` | string | Compiled capability profile (comma/whitespace separated; precedence CLI/config > `AXION_PROFILE` > default `server`). `axion serve` starts PGWire so `server` is required; this binary compiles `embedded`, `sql-http`, `server`, `search`, `sync`, `ha`, `cluster`, `analytics`, `graph`, `hybrid`, and `lakehouse` (`compiler` and `hybrid-lakehouse` are Cargo/facade feature names, not profile tokens; `doc` is not compiled into this CLI). `ha`/`cluster` require complete HA config and start HA when no sharded cluster options are present; with sharded cluster options (`cluster_http_addr` etc.) profile `cluster` starts the dedicated sharded SQL HTTP frontend instead (no HA/PGWire requirement). Analytics starts only when `analytics_addr` is set and profile includes `analytics`; `hybrid` routes eligible single-table SELECTs across PGWire/SQL HTTP/analytics; graph SQL/PGQ is served over PGWire/SQL HTTP when profile includes `graph`; sync starts only when `sync_addr` is set |
| `sql_http_addr` | string | Optional JSON-over-HTTP SQL listener `host:port` over the same `TableEngine` (profile `server` resolves `sql-http`; requires compiled `sql-http`). TLS-only when `tls_cert`/`tls_key` are configured; otherwise plaintext and non-loopback requires `sql_http_token*` (or configure TLS) |
| `sql_http_token` / `sql_http_token_file` / `sql_http_token_env` | string | SQL HTTP bearer/X-API-Key token source (mutually exclusive; file requires mode `0600` on Unix; never logged/redacted in Debug); required for non-loopback `sql_http_addr` |
| `sql_http_read_only` | bool | Restrict SQL HTTP to read-only statements (default `false`) |
| `analytics_addr` | string | Optional read-only analytics HTTP listener `host:port` (profile `analytics` required; strict single-statement read-only SQL; `POST /query` JSON rows, `POST /query-arrow`/`POST /adbc` Arrow IPC stream, `GET /metadata`, public `GET /health`; TLS-only when `tls_cert`/`tls_key` are configured, otherwise no TLS; no bound params). Non-loopback requires `analytics_token*` or TLS; routes hybrid warm/cold when profile also has `hybrid` |
| `analytics_token` / `analytics_token_file` / `analytics_token_env` | string | Analytics HTTP bearer/X-API-Key token source (mutually exclusive; file mode `0600`; required for non-loopback `analytics_addr`) |
| `sql_http_max_request_bytes`, `sql_http_max_sql_bytes`, `sql_http_max_result_rows`, `sql_http_max_response_bytes`, `sql_http_max_statements` | u64 | Optional SQL HTTP request/SQL/row/response/statement limits (defaults `1MiB`/`64KiB`/`1000`/`1MiB`/`16`; must be `> 0`); also apply to sharded cluster SQL HTTP |
| `cluster_http_addr` | string | Optional dedicated sharded SQL HTTP listener (`host:port`) over `SqlShardCluster`; requires profile `cluster` and sharded options. Reuses `sql_http_token*`/`sql_http_read_only`/`sql_http_max_*`; TLS-only when `tls_cert`/`tls_key` are configured, otherwise plaintext and non-loopback requires token; supports `POST /query` (`{"sql":"...","max_rows":N}`), `GET /health`, `/metadata`, `/tables` over the documented sharded SQL subset. Cannot be combined with HA/PGWire `sql_http_addr`/admin/sync/analytics/encryption/online-backup options |
| `cluster_shard_count` | u64 | Number of sharded SQL shards (`> 0`, max 1024); default shard dirs are `<cluster_data_dir>/shard-0..N-1` |
| `cluster_data_dir` | string | Base directory for generated shard dirs and default coordinator dir (default `<data_dir>/cluster`) |
| `cluster_shard_dirs` | array of strings | Explicit per-shard data directories (optional; if `cluster_shard_count` is also set it must match); overrides generated `shard-N` dirs |
| `cluster_coordinator_dirs` | array of strings | Mirrored coordinator journal directories for 2PC intents/commit decisions/txn-id high-water/reshard state (majority quorum write/read; default `<cluster_data_dir>/coordinator`). In-process mirrored directories, not network Raft/election |
| `cluster_pg_addr` | string | Optional sharded PostgreSQL Wire Protocol listener (`host:port`). Reuses PGWire auth/TLS/roles/QoS/timeouts; non-loopback requires TLS+`require_tls` or `--allow-insecure`; simple+extended query/params, buffered explicit transactions/2PC, RLS/tenant policies fail closed |
| `cluster_control_addr`, `cluster_node_id`, `cluster_peers`, `cluster_token*`, `cluster_control_data_dir` | string/u64/array/string/string | Optional networked Raft control plane listener/node id/peers (`id=addr`)/shared token/token sources/state dir (default `<cluster_data_dir>/control-<node_id>`); non-loopback needs token; TLS-only when `tls_cert`/`tls_key` are configured (peer certs verified via `cluster_tls_ca` or system roots); replicates membership metadata/routing table/2PC intents+decisions+high-water |
| `cluster_shard_replicas`, `cluster_replica_token*`, `cluster_tls_ca` | array/string/string | Optional bounded synchronous shard replica endpoints (`shard_index=host:port`); majority replica ACK + primary required, WAL frames + CRC32C snapshot catch-up, non-loopback needs replica token; TLS-only when cluster TLS identity/CA are configured (replica process: `--tls-cert`/`--tls-key`; status: `--tls-ca`/`--tls-server-name`); manual promotion only |
| `sync_addr` | string | Optional local-first sync authority HTTP/WS/SSE listener `host:port` (`/sync`, `/sync/chunked`, `/ws`, `/sync/sse`, `/health`, `/search/*`). Requires compiled/profile-enabled `sync`; non-loopback requires `sync_token*` or `sync_tls_*` unless CLI-only `--allow-insecure`; supports bearer auth, rustls TLS, encrypted store using `data_key_*`, and SQL mirror tables for backup/HA |
| `sync_data_dir` | string | Sync authority `RowStore` directory (default `<data_dir>/sync`; separate from the `TableEngine` data/prefix; encrypted when `data_key_*` is set; requires `sync_addr`) |
| `sync_static_root` | string | Static example file root for the sync server (default `sync_data_dir`; standalone `axion-sync-server` defaults to the current directory for examples; requires `sync_addr`) |
| `sync_token` / `sync_token_file` / `sync_token_env` | string | Sync bearer token source (mutually exclusive; file mode `0600`; all endpoints except `GET /health` require `Authorization: Bearer`) |
| `sync_tls_cert` / `sync_tls_key` | string | Sync listener rustls certificate chain/private key PEM (paired; TLS-only, no plaintext fallback; key mode `0600`; hot-reloaded on SIGHUP) |
| `sync_tls_ca` / `sync_tls_require` | string / bool | Optional sync mTLS client CA PEM and required-client-cert flag (`require` fails closed without `sync_tls_ca`; hot-reloaded on SIGHUP) |
| `sync_auth_max_failures` / `sync_auth_failure_window_secs` / `sync_auth_lockout_secs` | integer | Bounded per-peer failed sync bearer-auth lockout (defaults 10/300/30; max-failures 0 disables; 429 + Retry-After) |
| `maintenance_interval_ms` | u64 | Background checkpoint interval (default `1000`, `0` disables) |
| `state_flush_interval_ms` | u64 | Periodic flush of dirty operational state (quota/metrics snapshots) while serving (default `5000`, `0` disables; max `86400000`) |
| `admin_addr` | string | Optional admin HTTP(S)/JSON `host:port` (plain HTTP unless `admin_tls_*` is set) |
| `admin_token` | string | Optional legacy full-access bearer token for admin endpoints except `/health` |
| `admin_token_file` / `admin_token_env` | string | Read the legacy full-access admin token from a file or env var (mutually exclusive with `admin_token`; trailing CR/LF trimmed) |
| `admin_tokens` | array of objects | Scoped admin tokens: `[{"token":"...","scopes":["read","keys"],"label":"ci"}]`; each source is exactly one of `token`, `token_env`, or `token_file`; scopes `read`, `ops`, `keys`, `backup`, `full`/`admin` (additive); optional `label` defaults to `token-N` and is used in audit records, never the token value |
| `admin_tokens_file` | string | JSON file containing an array of scoped token objects (same format as `admin_tokens`); entries and inline `admin_tokens` are combined; re-read on SIGHUP |
| `admin_tls_cert`, `admin_tls_key` | string | Optional PEM certificate chain and private key enabling HTTPS on `admin_addr`; must be paired and requires `admin_addr` |
| `tls_cert`, `tls_key` | string | PEM certificate chain and private key; must be set as a pair |
| `require_tls` | bool | Require TLS on every PGWire connection (default: `true` when cert/key set) |
| `users` | array of strings | SCRAM users as `user:role:password` (`read_only`, `read_write`, `admin`) |
| `user_file` | string | File with `user:role:password` lines (blank lines and `#` comments skipped) |
| `jwt_hs256_secret` / `jwt_hs256_secret_file` | string | JWT HS256 shared secret (mutually exclusive; file trailing newline trimmed) |
| `jwks_file` | string | Static JWKS JSON file for JWT verification |
| `oidc_discovery_url` | string | OIDC discovery document URL (JWKS fetched via discovery) |
| `oidc_tls_ca_file` | string | Optional CA PEM trusted for HTTPS OIDC/JWKS; requires `oidc_discovery_url` |
| `oidc_system_roots` | bool | Use system CA roots (`SSL_CERT_FILE` or `/etc/ssl/certs/ca-certificates.crt`) for OIDC HTTPS when no CA file is set; requires `oidc_discovery_url` |
| `oidc_http_proxy`, `oidc_https_proxy` | string | Optional `http://`/`https://` proxy URL overrides for OIDC/JWKS (`""` disables env proxy; HTTPS uses CONNECT; optional `user:pass@` basic proxy auth); require `oidc_discovery_url` |
| `oidc_background_refresh_secs` | u64 | Optional background OIDC/JWKS refresh interval in seconds (`0` disables); requires `oidc_discovery_url` |
| `jwt_issuer`, `jwt_audience` | string | Expected JWT issuer (also OIDC discovery issuer) and audience |
| `ldap_url` | string | LDAP URL `ldap://host[:port]` or `ldaps://host[:port]` (default ports 389/636; no path, query, fragment, or credentials) |
| `ldap_base_dn` | string | LDAP base DN (required with LDAP configuration) |
| `ldap_tls_mode` | string | `plain`, `start_tls`, or `ldaps` (default `plain` for `ldap://`, `ldaps` for `ldaps://`; must match the URL scheme) |
| `ldap_tls_ca_file` | string | CA PEM trusted for LDAP StartTLS/LDAPS (explicit CA wins over `ldap_tls_system_roots`) |
| `ldap_tls_system_roots` | bool | Use system CA roots (`SSL_CERT_FILE` or `/etc/ssl/certs/ca-certificates.crt`) when no `ldap_tls_ca_file` is set |
| `ldap_tls_client_cert`, `ldap_tls_client_key` | string | Optional paired client certificate/key PEM paths for LDAP mTLS |
| `ldap_tls_server_name` | string | Optional TLS SNI/verification server name override (default: URL host) |
| `ldap_connect_timeout_secs`, `ldap_io_timeout_secs` | u64 | LDAP TCP connect and socket read/write timeouts in seconds (`> 0`, default `5`) |
| `ldap_bind_dn_template` | string | Direct simple-bind DN template with `{user}`/`{base_dn}` (default `uid={user},{base_dn}`) |
| `ldap_search_bind_dn`, `ldap_search_bind_password` | string | Service-account bind DN and non-empty password for search (paired; requires a user or group search base) |
| `ldap_user_search_base`, `ldap_user_search_filter` | string | Search-then-bind base and filter template (`{user}`/`{base_dn}` filter-escaped; filter syntax validated at startup) |
| `ldap_user_groups_attribute` | string | User-entry attribute listing groups (default `memberOf`; requires `ldap_user_search_base`) |
| `ldap_group_search_base`, `ldap_group_search_filter`, `ldap_group_attribute` | string | Group search base/filter/attribute (`{dn}`/`{user}`/`{base_dn}` filter-escaped; defaults `(member={dn})` and `cn`; `dn` uses entry DN) |
| `ldap_group_roles` | object | Group to role map (`read_only`, `read_write`, `admin`); highest mapped role wins, unmapped groups ignored, default `read_only` |
| `ldap_group_tenants` | object | Group to tenant map (lexicographically first matching group wins; `ldap_tenant_attribute` takes precedence) |
| `ldap_tenant_attribute` | string | User-entry attribute supplying the tenant (requires `ldap_user_search_base`) |
| `ldap_page_size` | u64 | RFC 2696 paged-results page size (`0` disables paging) |
| `ldap_max_search_entries`, `ldap_max_search_pages` | u64 | LDAP search entry/page caps (`> 0`, defaults `1024`/`64`) |
| `ldap_follow_referrals` | bool | Follow `ldap://`/`ldaps://` referrals recursively with anonymous bind, loop detection, and bounded hops (default `false`: ignored, never followed) |
| `ldap_sasl` | string | Optional `plain` for LDAP SASL PLAIN bind; requires StartTLS/LDAPS (rejected over plain LDAP), SASL EXTERNAL unsupported |
| `data_key_file` / `data_key_env` | string | Single 64-hex data key (file or env var; mutually exclusive) enabling `EncryptedEnv` storage |
| `data_cipher` | string | Cipher for new data-dir files: `xchacha20-poly1305` (default) or `aes-256-gcm`; existing headers auto-detected |
| `fips_mode` | bool | Strict FIPS policy gate; fails closed on serve because raw data-dir keys/plaintext are not provider-attested (use online backup KMS path) |
| `require_auth` | bool | Refuse startup unless SCRAM users, JWT/OIDC, API keys, or LDAP auth is configured |
| `api_keys_file` | string | Optional durable API-key state JSON file (loaded/created atomically at bind, persisted per create/revoke) |
| `audit_file` | string | Optional durable audit JSONL file (loaded at bind, append+fsync per record, atomic rewrite on flush/shutdown) |
| `audit_max_entries` | u64 | Optional in-memory audit ring cap (`> 0`, production default `10000`; newest kept, `audit_file` append history preserved) |
| `quota_file` | string | Optional durable quota state JSON file (loaded at bind, persisted on resets/periodic dirty flush/flush/shutdown) |
| `metrics_file` | string | Optional durable metrics snapshot JSON file (loaded at bind, periodic dirty flush/flush/shutdown) |
| `max_connections` | u64 | Optional concurrent PGWire connection cap (must be `> 0`; excess get SQLSTATE `53300` and close) |
| `max_pending_queries` | u64 | Optional pending query queue/in-flight batch cap (`> 0`, default `1024`; overflow fails fast `53300`, metric/audit) |
| `auth_max_failures` | u64 | Failed logins per username within the window before lockout (`0` disables, default `10`; immutable on reload) |
| `auth_failure_window_secs`, `auth_lockout_secs` | u64 | Failed-login counting window and lockout/backoff duration in seconds (`> 0`, defaults `300`/`30`; immutable on reload) |
| `read_timeout_ms`, `write_timeout_ms` | u64 | Optional socket read/write timeouts in ms (must be `> 0`) |
| `idle_timeout_ms` | u64 | Optional idle timeout combined with read timeout using the smaller value (must be `> 0`) |
| `shutdown_grace_ms` | u64 | Grace period to drain active handlers on SIGINT/SIGTERM (default `5000`, `0` = detach immediately) |
| `online_backup_repo` | string | Optional backup repository directory enabling admin online backups (`POST /backups`) |
| `online_backup_prefix` | string | Storage prefix for online backups (default `axion`) |
| `online_backup_incremental` | bool | Default online backups to incremental/reuse blobs (default `false`; first backup is still full) |
| `online_backup_async` | bool | Default `POST /backups` to background jobs (returns `202` + job id; request body `async` overrides; default `false`) |
| `online_backup_max_jobs` | u64 | Retained online-backup job records (default `100`, must be `> 0`) |
| `online_backup_jobs_file` | string | Optional durable job history JSON (loaded at bind; atomic mode `0600` writes; corrupt fails closed; in-progress jobs restore failed with interruption note) |
| `online_backup_key_file` / `online_backup_key_env` | string | Optional backup key-ring file/env var for encrypted online backup blobs/manifests (mutually exclusive with each other and KMS URL; uses `data_key_*` for the source env) |
| `online_backup_cipher` | string | Online backup cipher: `xchacha20-poly1305` (default) or `aes-256-gcm` |
| `online_backup_kms_url`, `online_backup_kms_timeout_ms`, `online_backup_kms_token_env` | string/u64/string | External HTTP KMS provider for online backup envelope keys (plain HTTP; optional bearer token env var; timeout default `5000` ms) |
| `online_backup_fips_mode` | bool | Strict FIPS policy for online backups: requires KMS URL, `online_backup_cipher: aes-256-gcm`, and complete operator attestation fields |
| `online_backup_kms_attestation_provider` / `_module` / `_certificate` | string | Operator-declared attestation metadata (all three required together and only with KMS URL; not code-verified certification) |
| `ha_role`, `ha_node_id`, `ha_listen` | string | Enable synchronous HA: `primary`, `standby`, or `auto` (standby + auto election), stable voter node id, HA replication/vote listener `host:port` |
| `ha_peers` | array of strings | Bootstrap/legacy voter addresses (`id=host:port`); must include this node; immutable on reload; committed dynamic membership in state v4 overrides it after add/remove (manage with `axion-ha add-member/remove-member/drain/promote-other`) |
| `ha_primary_addr`, `ha_sync_replicas`, `ha_promote`, `ha_force_promote` | string/u64/bool/bool | Standby preferred primary address, standby ACK count (default majority), promotion modes (`ha_force_promote` requires `ha_promote` and primary role) |
| `ha_quorum_timeout_ms`, `ha_io_timeout_ms`, `ha_token`/`ha_token_file`/`ha_token_env` | u64/string | HA timeout defaults (`5000` ms), shared HA RPC token source (mandatory for non-loopback `ha_listen`; token redacted in debug output) |
| `ha_key_file` / `ha_key_env` | string | Optional separate 64-hex at-rest key for encrypted `.axion-ha-state`/`.axion-ha-log`/`.axion-ha-snapshot` files (defaults to `data_key_*`; mutually exclusive; `0600` on Unix; each node local; offline `axion rekey` with `--old-ha-key-*`/`--new-ha-key-*`) |
| `ha_tls_cert`, `ha_tls_key`, `ha_tls_ca`, `ha_tls_require` | string/bool | HA listener TLS cert/key and peer CA PEM; any TLS setting enables fail-closed TLS with no plaintext fallback; `ha_tls_require` enables required mTLS client certificates (client identity must also be configured); Unix key files need mode `0600` |
| `ha_tls_client_cert`, `ha_tls_client_key`, `ha_tls_server_name` | string | Outbound HA mTLS client identity pair and optional TLS server-name/SNI override (defaults to peer address host) |
| `ha_compact_after_entries`, `ha_compact_after_bytes` | u64 | Automatic HA log compaction thresholds (defaults `1024` entries and `64MiB`; `0` disables the respective trigger); compaction checkpoints a durable `.axion-ha-snapshot`, advances `base_index`/`base_lsn`, and truncates covered log entries |
| `ha_auto_election` | bool | Opt-in automatic standby election/primary lease renewal (requires >=3 voters; rejects 2-node auto mode) |
| `ha_election_timeout_ms`, `ha_heartbeat_interval_ms`, `ha_leader_lease_ms` | u64 | Election timeout (default `1500`), primary heartbeat/lease-renew interval (default `100`), leader lease before self-fence (default `800`); require `heartbeat < lease` and `election_timeout >= lease + heartbeat` |
| `ha_read_max_staleness_ms` | u64 | Optional standby SQL bounded-staleness guard (waits for fresh primary contact and zero known advertised lag, then fails closed; still asynchronous/not linearizable) |

CLI override flags mirror the keys: `--addr`, `--data-dir`, `--profile`, `--sql-http-addr`,
`--sql-http-token`, `--sql-http-token-file`, `--sql-http-token-env`, `--sql-http-read-only`,
`--sql-http-max-request-bytes`, `--sql-http-max-sql-bytes`, `--sql-http-max-result-rows`,
`--sql-http-max-response-bytes`, `--sql-http-max-statements`,
`--cluster-http-addr`, `--cluster-shard-count`, `--cluster-data-dir`,
repeatable `--cluster-shard-dir`, repeatable `--cluster-coordinator-dir`,
`--sync-addr`, `--sync-data-dir`, `--sync-static-root`, `--maintenance-interval-ms`,
`--state-flush-interval-ms`, `--admin-addr`, `--admin-token`, `--admin-token-file`,
`--admin-token-env`, `--admin-tokens-file`, repeatable `--admin-readonly-token`,
`--admin-tls-cert`,
`--admin-tls-key`, `--tls-cert`, `--tls-key`, `--require-tls`, repeatable
`--user user:role:password` (replaces config `users`), `--user-file`,
`--jwt-hs256-secret`, `--jwt-hs256-secret-file`, `--jwks-file`, `--oidc-discovery-url`,
`--oidc-tls-ca-file`, `--oidc-system-roots`, `--oidc-http-proxy`, `--oidc-https-proxy`,
`--oidc-background-refresh-secs`, `--jwt-issuer`, `--jwt-audience`, `--ldap-url`,
`--ldap-base-dn`, `--ldap-tls-mode`, `--ldap-tls-ca-file`, `--ldap-tls-system-roots`,
`--ldap-tls-client-cert`, `--ldap-tls-client-key`, `--ldap-tls-server-name`,
`--ldap-connect-timeout-secs`, `--ldap-io-timeout-secs`, `--ldap-bind-dn-template`,
`--ldap-search-bind-dn`, `--ldap-search-bind-password`, `--ldap-user-search-base`,
`--ldap-user-search-filter`, `--ldap-user-groups-attribute`, `--ldap-group-search-base`,
`--ldap-group-search-filter`, `--ldap-group-attribute`, repeatable
`--ldap-group-role group=role` / `--ldap-group-tenant group=tenant` (each replaces the
config map), `--ldap-tenant-attribute`, `--ldap-page-size`, `--ldap-max-search-entries`,
`--ldap-max-search-pages`, `--ldap-follow-referrals`, `--ldap-sasl`,
`--data-key-file`, `--data-key-env`, `--data-cipher`, `--fips-mode`,
`--require-auth`, `--api-keys-file`, `--audit-file`, `--audit-max-entries`,
`--quota-file`, `--metrics-file`, `--max-connections`, `--max-pending-queries`,
`--auth-max-failures`, `--auth-failure-window-secs`, `--auth-lockout-secs`,
`--read-timeout-ms`, `--write-timeout-ms`, `--idle-timeout-ms`,
`--shutdown-grace-ms`, `--online-backup-repo`, `--online-backup-prefix`,
`--online-backup-incremental`, `--online-backup-async`, `--online-backup-max-jobs`,
`--online-backup-jobs-file`, `--online-backup-key-file`, `--online-backup-key-env`,
`--online-backup-cipher`, `--online-backup-kms-url`, `--online-backup-kms-timeout-ms`,
`--online-backup-kms-token-env`, `--online-backup-fips-mode`,
`--online-backup-kms-attestation-provider`/`-module`/`-certificate`,
`--ha-role`, `--ha-node-id`, `--ha-listen`, repeatable `--ha-peer`, `--ha-primary-addr`,
`--ha-sync-replicas`, `--ha-promote`, `--ha-force-promote`, `--ha-quorum-timeout-ms`,
`--ha-io-timeout-ms`, `--ha-token`/`--ha-token-file`/`--ha-token-env`,
`--ha-key-file`/`--ha-key-env`,
`--ha-tls-cert`/`--ha-tls-key`/`--ha-tls-ca`/`--ha-tls-require`,
`--ha-tls-client-cert`/`--ha-tls-client-key`/`--ha-tls-server-name`,
`--ha-compact-after-entries`/`--ha-compact-after-bytes`, `--ha-auto-election`,
`--ha-election-timeout-ms`/`--ha-heartbeat-interval-ms`/`--ha-leader-lease-ms`,
`--ha-read-max-staleness-ms`, and `--allow-insecure`. `allow_insecure` is CLI-only and is rejected as an unknown key if
placed in JSON.

Fail-closed behavior:

- Non-loopback `addr` (anything other than `127.0.0.0/8`, `::1`, or literal `localhost`)
  requires TLS cert/key with `require_tls` enabled, unless `--allow-insecure` is passed.
- Non-loopback `admin_addr` requires a non-empty `admin_token` or at least one scoped entry in `admin_tokens`/`admin_tokens_file` (no `--allow-insecure` bypass). Empty, duplicate, scope-less, or unknown-scope admin token entries fail closed before bind, and errors never include token values.
- `profile`/`--profile` resolves to a compiled `axion::Profile` (unknown token, uncompiled capability, or missing `server` capability fails closed before bind). `sql_http_*` options other than `sql_http_addr` require `sql_http_addr`; non-loopback `sql_http_addr` requires `sql_http_token` or a configured `tls_cert`/`tls_key` pair (TLS-only listener; no `--allow-insecure` bypass); conflicting token sources and zero limits fail closed. `profile`, `sql_http_addr`, token sources, read-only, and limit keys are immutable across SIGHUP reload.
- Sharded cluster options (`cluster_http_addr`, `cluster_shard_count`, `cluster_data_dir`, `cluster_shard_dirs`, `cluster_coordinator_dirs`) require profile `cluster` (compiled `cluster` feature) and `cluster_http_addr`; non-loopback `cluster_http_addr` requires `sql_http_token` or TLS (`tls_cert`/`tls_key`; sharded SQL HTTP is TLS-only when configured); `cluster_shard_count` must be `> 0` (<= 1024) or match `cluster_shard_dirs`; sharded mode fails closed if combined with HA options, `sql_http_addr`, admin/sync listeners, `data_key_*`/encryption, `online_backup_repo`, or PGWire auth/admin options (`users`/JWT/LDAP/admin; `tls_cert`/`tls_key` also secure sharded SQL HTTP and cluster PGWire when configured). Sharded config fields are immutable across SIGHUP; sharded mode does not implement SIGHUP reload. Without any sharded cluster option, `profile=cluster`/`server,ha` keeps the existing complete-HA-config behavior.
- `tls_cert`/`tls_key` must be paired and parse via `load_tls_config`; `require_tls` without
  cert/key fails. Non-loopback with explicit `require_tls: false` is refused unless
  `--allow-insecure`.
- `admin_tls_cert`/`admin_tls_key` must be paired, parse via `load_tls_config`, and require
  `admin_addr`; malformed cert/key fails startup closed.
- On Unix, `user_file` must be a regular file with no group/other permission bits
  (`chmod 600`); duplicates across `users`/`user_file` and invalid roles/lines fail.
- State file paths must be non-empty, unique across the four keys, and must not be
  directories; an existing parent path must be a directory (missing parent directories are
  created on persistence). Existing corrupt state files fail bind closed. A state file path
  that is valid but absent is created atomically when first persisted (`api_keys_file` at
  bind for API keys; others on flush/reset/close).
- `max_connections` must be `> 0`; `read_timeout_ms`/`write_timeout_ms`/`idle_timeout_ms`
  must be `> 0`; `state_flush_interval_ms` must be `<= 86400000` (`0` disables periodic
  flush); wrong JSON types/negatives/floats fail parsing. `shutdown_grace_ms: 0` is
  accepted (immediate detach).
- JWT settings without a key source or OIDC discovery fail; `require_auth` without
  SCRAM/JWT/API-key/LDAP auth fails. OIDC CA/system-roots/proxy/background-refresh keys
  require `oidc_discovery_url`; `online_backup_max_jobs` must be `> 0`,
  `online_backup_jobs_file` follows the same regular-file/uniqueness validation as other
  state files, and every `online_backup_*` key except the repo requires
  `online_backup_repo`. Errors exit non-zero before bind.
- Any `ldap_*` setting requires `ldap_url` (`ldap://` or `ldaps://`, strict host/port, no
  path/query/credentials) and non-empty `ldap_base_dn`. `ldap_tls_mode` must agree with the
  scheme (`ldaps://` requires `ldaps`; `ldap://` allows `plain`/`start_tls`). StartTLS/LDAPS
  require `ldap_tls_ca_file` or `ldap_tls_system_roots` and reject TLS fields with plain
  mode; client cert/key must be paired PEM and readable. Search bind DN/password must be
  paired, non-empty, and backed by a search base; user/group filter templates and
  `ldap_group_roles`/`ldap_group_tenants` entries are validated at startup (filters via the
  LDAP `encode_filter` parser). `ldap_sasl` accepts only `plain` and requires
  StartTLS/LDAPS. Timeouts and max entry/page caps must be `> 0`;
  `ldap_page_size` must fit `u32`; unbracketed IPv6 and port `0` URLs are rejected.
- `data_cipher` accepts only `xchacha20-poly1305` or `aes-256-gcm`; `fips_mode` fails
  closed on serve raw-key/plaintext paths. `online_backup_cipher` accepts the same two
  algorithms; `online_backup_fips_mode` requires a KMS URL, `aes-256-gcm`, and all three
  attestation fields; KMS URL is mutually exclusive with backup key file/env. Attestation
  fields require KMS URL and are operator-declared metadata, not certification.
- `auth_failure_window_secs`/`auth_lockout_secs` must be `> 0`; `auth_max_failures=0`
  disables lockout. Secret/key files on Unix must be regular files with no group/world
  permission bits (user_file, data/jwt/jwks/tls/admin/LDAP/online-backup/DR key files).
- HA keys require `ha_role` (`primary`/`standby`/`auto`), `ha_node_id`, `ha_listen`, and
  `ha_peers` including this node; non-loopback `ha_listen` requires `ha_token` source;
  `ha_force_promote` requires `ha_promote` on a primary; `ha_auto_election` (or
  `ha_role=auto`) requires >=3 voters (2-node auto mode rejected: use external
  arbiter/operator `--ha-force-promote`) and `heartbeat_interval_ms < leader_lease_ms`
  with `election_timeout_ms >= leader_lease_ms + heartbeat_interval_ms`;
  `ha_read_max_staleness_ms` applies to standby/auto standby roles; partial/invalid HA
  TLS settings (cert/key/CA/mTLS identity) fail closed before bind; encrypted data dirs
  are supported with `EncryptedEnv<OsEnv>` plus authenticated `AXHE` encryption of HA
  state/log/snapshot (data key by default or separate `ha_key_file`/`ha_key_env`; wrong
  key/tamper/truncation and plaintext/encrypted downgrade fail closed; plaintext HA dirs
  remain legacy-compatible; HA payloads stay plaintext on the wire unless TLS/mTLS). All
  HA keys are immutable across SIGHUP.
- Authentication precedence when several sources are configured: API key/tenant token
  startup parameter first, then JWT startup parameter, then the pluggable password
  authenticator (LDAP when configured), then SCRAM password auth. LDAP can be combined with
  JWT and SCRAM in config, but LDAP shadows SCRAM for password logins; remove LDAP to use
  SCRAM password logins.
- Without `data_key_file`/`data_key_env`, storage stays plaintext. With a key, the server
  runs `PgServer<EncryptedEnv<OsEnv>>` with the same `TableEngine` schema. The key is used
  directly (single 64-hex key), not as a multi-key ring; use a separate backup key ring.
- On Unix, `axion serve` installs a std-only SIGINT/SIGTERM handler and runs
  `PgServer::serve_with_shutdown`: it stops accepting, drains active connections up to
  `shutdown_grace_ms`, flushes configured operational state, and exits 0. Handlers still
  blocked past the grace are detached. Non-Unix builds rely on default process termination
  (the accept loop still flushes state on normal exit). Shutdown does not force a final
  storage checkpoint; durability relies on committed WAL syncs and recovery.
- Crash durability window: API-key create/revoke and per-record audit appends are
  synchronous fsync writes. Quota and metrics snapshots are written only when dirty, at
  most every `state_flush_interval_ms` while serving (and on explicit flush/graceful
  shutdown), so a hard crash can lose up to roughly the configured interval (default
  5 s) plus the in-flight flush. Audit appends are not lost on crash; shutdown's atomic
  audit rewrite is unnecessary for already-appended records. QoS policy/session runtime
  state is in memory and is not persisted by these files.
- On Unix, `SIGHUP` re-reads the same `--config` file (re-applying startup CLI overrides) and
  atomically reloads `tls_cert`/`tls_key`, `require_tls`, `users`/`user_file`, JWT/OIDC keys
  and issuer/audience/transport settings, all `ldap_*` settings (URL, bind/search config,
  maps, credentials, timeouts, TLS CA/client files), `admin_tls_cert`/`admin_tls_key`, and
  `admin_token`/`admin_tokens` (including re-reading `admin_token_file`/`admin_token_env`/
  `admin_tokens_file` sources) for new connections/admin requests via `PgServer::reload_config`.
  Existing connections keep their old TLS/auth snapshot. Invalid config/TLS/credential/LDAP
  files or immutable key changes (`addr`, `data_dir`, `profile`, `sql_http_*` settings,
  `admin_addr`, maintenance/state-flush timers/timeouts, max_connections,
  max_pending_queries, audit_max_entries, auth rate-limit settings, state/backup paths,
  online-backup async/max-jobs/jobs-file/key/cipher/KMS settings, data key/cipher/FIPS
  mode, HA settings) log an error and leave the previous config active.
  `require_auth` is validated on reload; `addr` listener and data directory never change
  without a restart.

### HTTP (`axion-sync-server`)

- `POST /search/index`: `{"index":"docs","metric":"cosine"}` (optional `k1`, `b`, `clusters`, `nprobe`, `rerank`)
- `POST /search/upsert`: `{"index":"docs","id":"1","text":"...","vector":[1,0],"attributes":{"lang":"en","price":10}}`
- `POST /search/delete`: `{"index":"docs","id":"1"}`
- `POST /search/query`: `{"index":"docs","text":"walrus","vector":[1,0],"filter":"lang = 'en'","hybrid":{"method":"rrf","k":60},"limit":5}`
- `GET /search/indexes`: `{"indexes":["docs"]}`

Table-bound SQL indexes support opt-in `WITH (auto_refresh = true)` incremental CDC-backed
refresh, explicit `SEARCH REFRESH [INCREMENTAL|FULL]`, deterministic regex (`SEARCH ... REGEX`),
geo filters (`WITHIN ... KM OF`, `IN BBOX`), and term/range `FACET` queries. Limitations: direct
CLI/HTTP snapshots are independent of SQL table indexes; SQL search statements cannot be mixed
with normal statements in one multi-statement query; vector columns in SQL tables are
text-encoded arrays; incremental refresh falls back to a full rebuild if the CDC cursor has been
pruned. SQL and HTTP metadata filters are pushed into the deterministic `axion-search` filter
evaluator over declared metadata attributes.

## Local-First Web Example & TypeScript Client

Run the local-first collaborative notes example (server + static app from the repo root):

```sh
cargo run -p axion-sync-server
# open http://127.0.0.1:8787/examples/sync-notes/
```

- `examples/sync-notes/`: browser app exercising offline local writes, query subscriptions, `AccessLost` eviction, and counter merge (`notes.likes`).
- `packages/axion-sync-client/`: TypeScript local-first client package (`@axiondb/sync-client`) implementing the v5 sync wire protocol, localStorage/MemoryStorage persistence, query subscriptions, and pending overlays. Build with `npx tsc -p packages/axion-sync-client/tsconfig.json`.
- `crates/axion-sync-server/`: std-only HTTP authority adapter over `axion-sync` and `OsEnv`.
- Run the Node integration smoke test against a server: see `packages/axion-sync-client/test/smoke.mjs` and `examples/sync-notes/README.md`.
