# TOGET — Turso vs AxionDB Gap Analysis & Backlog

> Source: read-only inspection of the Turso checkout at `inspo/turso` in this repository
> (`/home/eva/Documents/code/axiondb/inspo/turso`), workspace version `0.9.0-pre.9`
> (`inspo/turso/Cargo.toml`). References below are paths relative to the repository root.
> No Turso source was modified.

## Summary

Turso is much deeper as a SQL engine and as a SQLite/PostgreSQL-compatible database.
AxionDB is stronger in deterministic simulation, built-in consensus/sharding, security,
and local-first sync/E2EE.

Focus on adopting Turso's **SQL depth, extension system, verification pyramid, and
developer ecosystem** without giving up AxionDB's **deterministic HAL/DST, Raft/sharding,
security, and sync** advantages.

## Source references (Turso)

Start with these files/directories in `inspo/turso`:

| Topic | Reference paths |
| --- | --- |
| Product overview, features, roadmap | `inspo/turso/README.md` |
| Workspace crate layout | `inspo/turso/Cargo.toml` |
| Contribution/eng rules | `inspo/turso/AGENTS.md`, `inspo/turso/CONTRIBUTING.md` |
| Core engine feature flags | `inspo/turso/core/Cargo.toml` |
| Core modules | `inspo/turso/core/` — especially `vdbe/`, `mvcc/`, `storage/`, `io/`, `cdc.rs`, `incremental/`, `incremental_blob.rs`, `vector/`, `index_method/`, `schema/`, `security/`, `functions/`, `vtab.rs`, `multiprocess_tests.rs` |
| SQLite compatibility | `inspo/turso/COMPAT.md` |
| SQLite frontend/parser | `inspo/turso/sqlite/frontend/`, `inspo/turso/sqlite/parser/` |
| Postgres compatibility | `inspo/turso/postgres/COMPAT.md` |
| Postgres frontend/parser/catalog/server | `inspo/turso/postgres/frontend/`, `inspo/turso/postgres/parser/`, `inspo/turso/postgres/catalog/`, `inspo/turso/postgres/server/`, `inspo/turso/postgres/client/`, `inspo/turso/postgres/cli/`, `inspo/turso/postgres/typing/`, `inspo/turso/postgres/regress/` |
| IVM / materialized views | `inspo/turso/IVM_COMPAT.md`, `inspo/turso/core/incremental/`, `inspo/turso/docs/ivm-vdbe-rewrite-writeup.md` |
| Extensions | `inspo/turso/extensions/` — `core/`, `crypto/`, `csv/`, `ipaddr/`, `regexp/`, `fuzzy/`, `completion/` |
| Language bindings | `inspo/turso/bindings/` — `c/`, `rust/`, `javascript/`, `python/`, `java/`, `dotnet/`, `go/`, `react-native/`, `tcl/` |
| Sync engine / SDK | `inspo/turso/sync/engine/`, `inspo/turso/sync/sdk-kit/`, `inspo/turso/sync/ENCRYPTION.md` |
| Serverless protocol/clients | `inspo/turso/serverless/PROTOCOL.md`, `inspo/turso/serverless/rust/`, `inspo/turso/serverless/go/`, `inspo/turso/serverless/python/`, `inspo/turso/serverless/javascript/` |
| Testing & oracles | `inspo/turso/testing/` — `simulator/`, `stress/`, `concurrent-simulator/`, `differential-oracle/`, `query-result-oracle/`, `sqltest/`, `sqltest-pg/`, `sqltest-sqlite/`, `synctest/`, `sqlancer/`, `sqlright/`, `antithesis/`, `conformance/` |
| Formal/spec artifacts | `inspo/turso/tlaplus/`, `inspo/turso/core/AGENTS`-level spec annotations (`#[turso_macros::spec(...)]`) |
| Fuzzing | `inspo/turso/fuzz/`, `inspo/turso/postgres/dump-fuzzer/` |
| Performance suites | `inspo/turso/benches/`, `inspo/turso/perf/` (`throughput/`, `latency/`, `tatp/`, `fts/`, `join-benchmark/`, `encryption/`, `memory/`, `query-batch/`) |
| Docs/manual/reference | `inspo/turso/docs/manual.md`, `inspo/turso/docs/language-reference/`, `inspo/turso/docs/sql-reference/`, `inspo/turso/docs/internals/` (`mvcc/`, `namespaces/`, `arrays/`) |
| FTS/vector/CDC references | `inspo/turso/docs/fts.md`, `inspo/turso/core/vector/`, `inspo/turso/core/cdc.rs`, `inspo/turso/core/Cargo.toml` (`fts`, `simd`, `io_uring` features) |
| SQL generation tooling | `inspo/turso/sql_generation/`, `inspo/turso/tools/dbhash/`, `inspo/turso/scripts/diff.sh` |

AxionDB comparison references in this repo:

- `Cargo.toml` (workspace members)
- `crates/axion-*` (core crates)
- `docs/architecture.md`
- `docs/benchmarks-and-status.md`
- `docs/testing-dst.md`
- `TODO.md`
- `AGENTS.md` / `AGENT.md`

## Comparison

| Dimension | Turso (`inspo/turso`) | AxionDB today |
| --- | --- | --- |
| Engine architecture | Bytecode VM (`VDBE`) with SQL compiled to bytecode; multiple frontends share one core. SQLite primary frontend; Postgres separate parser/frontend/catalog/server. | Direct recursive-descent SQL parser + AST interpreter/executor in `axion-schema`. No bytecode VM or shared multi-dialect engine. |
| SQL compatibility | Tracks SQLite 3.50.4; SQLite file format, C API, and dialect compatibility explicit (`COMPAT.md`). Postgres frontend uses real PostgreSQL grammar via `pg_query`, tracks PostgreSQL 18.7 (`postgres/COMPAT.md`). | Custom SQL subset: CRUD, joins, correlated/uncorrelated subqueries, CTEs, window functions, cost-based planner, indexes. Missing much SQL surface (see gaps below). |
| Storage engine | SQLite-compatible B-tree storage, WAL, multiprocess WAL `.tshm`, MVCC, `BEGIN CONCURRENT`, async I/O/io_uring, encryption at rest, CDC. | Custom `RowStore`/`LsmStore` (WAL memtable + SSTables/Bloom/compaction), MVCC/PITR, snapshots, `O_DIRECT`/io_uring, deterministic fault injection. No SQLite format/C API, no multiprocess WAL, no CDC. |
| Query/analytics | General IVM/materialized views (DBSP-style) with broad SQL coverage; vector exact search; FTS via Tantivy; JSON, regexp, UUID, time, CSV, percentile, IP, fuzzy, completion extensions. | Maintained sync query-shape views (filters/includes/aggregates, atomic commit maintenance); `.axcol` columnar buffers/aggregations; optional Arrow/DataFusion bridge. No FTS, vector search, CDC, JSON/date/UUID/regexp built-ins, or general SQL materialized views. |
| Consensus/distribution | Embedded/single-node database plus serverless/sync protocol layers; cloud/replication outside built-in Raft engine. | Built-in durable single-threaded Raft, `InstallSnapshot`, log repair, multi-Raft sharding, durable cross-shard 2PC, deterministic partition/duplicate/reorder/crash DST. |
| Client-local sync | `sync/engine`, `sync/sdk-kit`, encryption docs, `serverless/` protocol with Rust/Go/Python/JS clients. | Query-driven sync with `AccessLost`, serializable read proofs, retry storage, schema catalogue/lenses/parked commits, claim-bound RLS, maintained views, shared groups, TTL/eviction, field-level E2EE/blind indexes/Paillier sums, multi-authority 2PC. Edge: HTTP/chunked/WS/SSE server, relay, TS client/browser example, C/WASM FFI, NAPI feature. |
| Security | Encryption at rest (experimental), broad SQLite/Postgres auth ecosystem via frontends; no comparable first-party RBAC/RLS/audit suite in this snapshot. | SCRAM-SHA-256, rustls TLS, RBAC, per-user RLS, structured audit logs, deterministic JSON/Prometheus/snapshot metrics, encrypted storage, E2EE sync. |
| Extensions/bindings | Extensions: completion, crypto, csv, ipaddr, regexp, fuzzy. Bindings: C, Go, Java, JS, Python, .NET, Rust, React Native, Tcl; WASM/browser. | No SQL extension/virtual-table/loadable-extension framework. Bindings: Rust crates, PGWire client/server, TS client package, C/WASM FFI, NAPI feature, example apps; no C SQLite API/.NET/Java/Go/Python/Tcl bindings. |
| Testing/verification | SQLite TCL suite, `.sqltest`, Postgres `.sqltest`, differential oracles, SQLancer/SQLRight, fuzzers, simulator/stress, Antithesis, Loom/Shuttle, TLA+, extensive perf suites. | Strong deterministic DST for WAL/storage/Raft/sharding/sync, decoder fuzzing, mutation/crash matrix, pinned wire corpus, 100k-op CLI sim, targeted Kani proofs. Smaller SQL conformance/differential/fuzz/perf corpus. |
| Maturity/ecosystem | Production-used, many bindings, manuals/reference, release tooling, CLI (`tursodb`, `tursopg`), large changelog/docs. | Broad custom feature surface and strong determinism; narrower SQL compatibility/ecosystem/docs/production mileage. |

## What Turso has that AxionDB does not

1. **SQL compatibility and engine depth**
   - SQLite file format + C API + SQLite dialect compatibility.
   - VDBE bytecode execution model.
   - PostgreSQL frontend with real grammar and broad compatibility.
   - Missing relational SQL surface: grouping/aggregation (`GROUP BY`, `HAVING`, aggregate functions outside windows), `DISTINCT`, set operations, views/triggers, schemas, broad DDL (`ALTER`, FKs, `CHECK`, generated columns), types/collations, UDFs, virtual tables.

2. **Search and specialized data features**
   - Full-text search (Tantivy).
   - Vector search + vector indexing roadmap.
   - CDC.
   - JSON/date-time/UUID/regexp/percentile/series/IP/fuzzy/CSV extensions.
   - Loadable/virtual-table extension framework.

3. **Production storage/IPC features**
   - Multiprocess WAL coordination (`.tshm`).
   - SQLite-compatible B-tree storage and file format.
   - Broad incremental view maintenance coverage.
   - Rich perf/benchmark infrastructure and large SQLite/Postgres differential suites.

4. **Ecosystem**
   - Many language bindings and C API compatibility.
   - Mature CLI/manual/compatibility docs and release infrastructure.

## What AxionDB has that Turso does not

- First-class deterministic simulation (`SimEnv`/`SimNetwork`) with fault injection and reproducible crash/partition DST.
- Built-in Raft consensus, multi-Raft sharding, and durable cross-shard 2PC.
- PGWire security stack: SCRAM, TLS, RBAC, RLS, audit logs, group commit.
- Rich client-local-first sync model: query-driven CVR/subscriptions, serializable read proofs, retry storage, schema catalogue/lenses, maintained sync views, shared groups, TTL/eviction, field-level E2EE/blind indexes/Paillier aggregates.
- Zero-dependency deterministic kernel crates; optional Arrow/DataFusion bridge; columnar `.axcol`; `.axion` schema codegen.
- Targeted Kani proofs and deterministic invariant testing.

## Suggested roadmap (prioritized)

Do not clone SQLite compatibility wholesale immediately. Close the gaps that unlock realistic
applications and stronger verification first.

### P0 — SQL depth
- `GROUP BY`, `HAVING`, aggregate functions (`COUNT`/`SUM`/`AVG`/`MIN`/`MAX`) outside windows.
- `DISTINCT`, `OR`, `BETWEEN`, `IN (list)`, `IS NULL`/`IS NOT NULL` combinations.
- Views, transactions/savepoints, broader DDL (`ALTER`, foreign keys, `CHECK`, generated columns).
- Common scalar/date/JSON functions and `COLLATE`/strict typing semantics.

### P1 — Extensibility
- User-defined scalar/aggregate functions.
- Virtual tables or pluggable table/index extension trait.
- Optional text-search or vector module behind a feature/crate boundary.

### P2 — Storage & analytics
- General materialized SQL views / IVM (evolve current maintained sync views).
- CDC stream/hooks.
- Multiprocess WAL coordination if multi-process local access is needed.

### P3 — Verification & performance
- Differential oracle against SQLite/Postgres for our supported SQL subset.
- More fuzzers, stress/soak tests, broader Kani proofs.
- Dedicated perf benchmarks beyond current baselines (join, query batch, encryption, memory).

### Keep (do not regress)
- Deterministic HAL/DST, Raft/sharding/2PC, RLS/audit/PGWire security, local-first sync/E2EE, zero-dependency kernel crates.

---

# TigerBeetle vs AxionDB Gap Analysis & Backlog

> Source: read-only inspection of the TigerBeetle checkout at `inspo/tigerbeetle`
> in this repository (`/home/eva/Documents/code/axiondb/inspo/tigerbeetle`).
> References below are paths relative to the repository root. No TigerBeetle
> source was modified.

## Summary

TigerBeetle is a specialized, mission-critical financial transactions database
(double-entry accounting ledger) built in Zig around determinism, static memory
allocation, a single-threaded event loop, VSR consensus, a single copy-on-write
checksummed data file, and extreme testing discipline (VOPR simulation, fuzzers,
assertions, deterministic physical layout and peer repair).

AxionDB is a general-purpose modular database framework with SQL, PGWire,
Raft/sharding, local-first sync, columnar analytics, and E2EE. We should adopt
TigerBeetle's **engineering discipline, invariant/assertion density, bounded
resource model, deterministic physical storage verification, and domain-specific
financial primitives/testing**, without trying to replace our SQL/general-purpose
surface.

## Source references (TigerBeetle)

Start with these files/directories in `inspo/tigerbeetle`:

| Topic | Reference paths |
| --- | --- |
| Project overview | `inspo/tigerbeetle/README.md` |
| Architecture, design decisions, constraints | `inspo/tigerbeetle/docs/ARCHITECTURE.md` |
| Engineering style / safety rules | `inspo/tigerbeetle/docs/TIGER_STYLE.md` |
| Industry/accounting docs | `inspo/tigerbeetle/docs/coding/` — `financial-accounting.md`, `two-phase-transfers.md`, `linked-events.md`, `reliable-transaction-submission.md`, `system-architecture.md`, `recipes/` |
| Product reference (accounts/transfers) | `inspo/tigerbeetle/docs/reference/` — `account.md`, `transfer.md`, `account-balance.md`, `account-filter.md`, `query-filter.md`, `sessions.md`, `requests/` |
| Internals overview | `inspo/tigerbeetle/docs/internals/` — `ARCHITECTURE.md`, `data_file.md`, `lsm.md`, `vsr.md`, `sync.md`, `vopr.md`, `testing.md`, `HACKING.md`, `upgrades.md` |
| Operating docs | `inspo/tigerbeetle/docs/operating/` — `cluster.md`, `cdc.md`, `monitoring.md`, `recovering.md`, `hardware.md`, `deploying/`, `upgrading.md` |
| Core state machine | `inspo/tigerbeetle/src/state_machine.zig`, `src/state_machine/auditor.zig`, `src/state_machine/workload.zig` |
| VSR / consensus | `inspo/tigerbeetle/src/vsr/` — `replica.zig`, `client.zig`, `journal.zig`, `superblock.zig`, `superblock_quorums.zig`, `grid.zig`, `grid_scrubber.zig`, `repair_budget.zig`, `client_sessions.zig`, `client_replies.zig`, `clock.zig`, `fault_detector.zig` |
| Single data file / WAL | `inspo/tigerbeetle/src/storage.zig`, `src/aof.zig`, `src/constants.zig`, `src/vsr/superblock.zig`, `src/vsr/journal.zig`, `src/vsr/grid.zig` |
| LSM forest / compaction / scans | `inspo/tigerbeetle/src/lsm/` — `forest.zig`, `groove.zig`, `tree.zig`, `table.zig`, `manifest.zig`, `manifest_level.zig`, `compaction.zig`, `scan_*.zig`, `k_way_merge.zig`, `set_associative_cache.zig` |
| Static allocation / memory / stdx | `inspo/tigerbeetle/src/static_allocator.zig`, `src/counting_allocator.zig`, `src/stdx/` (`bounded_array.zig`, `ring_buffer.zig`, `queue.zig`, `priority_queue.zig`, `mutex.zig`, `io.zig`, `net.zig`, `time.zig`) |
| Message bus / networking | `inspo/tigerbeetle/src/message_bus.zig`, `src/message_pool.zig`, `src/message_buffer.zig`, `src/vsr/message_header.zig` |
| Deterministic simulation | `inspo/tigerbeetle/src/vopr.zig`, `src/testing/cluster.zig`, `src/testing/packet_simulator.zig`, `src/testing/storage.zig`, `src/testing/exhaustigen.zig`, `src/testing/fixtures.zig` |
| Fuzzers | `inspo/tigerbeetle/src/storage_fuzz.zig`, `src/state_machine_fuzz.zig`, `src/fuzz_tests.zig`, `src/message_bus_fuzz.zig`, `src/ewah_fuzz.zig`, `src/vsr/*_fuzz.zig`, `src/lsm/*_fuzz.zig` (`forest_fuzz.zig`, `tree_fuzz.zig`, `manifest_log_fuzz.zig`, `scan_fuzz.zig`, `cache_map_fuzz.zig`, etc.) |
| Client libraries | `inspo/tigerbeetle/src/clients/` — `c/`, `dotnet/`, `go/`, `java/`, `node/`, `python/`, `ruby/`, `rust/`, `docs_types.zig` |
| CDC / message queue streaming | `inspo/tigerbeetle/src/cdc/amqp.zig`, `src/cdc/runner.zig`, `docs/operating/cdc.md` |
| CLI / REPL / inspection | `inspo/tigerbeetle/src/tigerbeetle/` — `main.zig`, `cli.zig`, `inspect.zig`, `inspect_integrity.zig`, `benchmark_driver.zig`, `benchmark_load.zig`, `libtb_client.zig`; `src/repl.zig`, `src/repl/` |
| Observability | `inspo/tigerbeetle/src/trace.zig`, `src/trace/event.zig`, `src/trace/statsd.zig`, `docs/operating/monitoring.md` |
| Build/test CI | `inspo/tigerbeetle/build.zig`, `src/unit_tests.zig`, `src/integration_tests.zig`, `src/state_machine_tests.zig`, `src/vsr/replica_test.zig`, `.github/workflows/` |

AxionDB comparison references in this repo:

- `crates/axion-hal`, `crates/axion-wal`, `crates/axion-storage`, `crates/axion-consensus`, `crates/axion-db`, `crates/axion-sharding`
- `crates/axion-schema`, `crates/axion-pgwire`, `crates/axion-sync*`, `crates/axion-crypto`, `crates/axion-columnar`, `crates/axion-arrow`, `crates/axion-codegen`, `crates/axion-metrics`
- `docs/architecture.md`, `docs/testing-dst.md`, `docs/benchmarks-and-status.md`, `TODO.md`, `GOAL.md`

## Comparison

| Dimension | TigerBeetle (`inspo/tigerbeetle`) | AxionDB today |
| --- | --- | --- |
| Domain model | Specialized financial transactions database: immutable double-entry accounts/transfers, ledgers/codes, flags, pending/post/void two-phase transfers, balance bounds, linked atomic event chains, account/transfer filters, client idempotency/sessions. Fixed structured state machine (swappable in principle). | General-purpose database: flexible SQL tables/indexes, KV row store, LSM storage, PGWire, local-first sync, columnar/Arrow analytics. No native financial ledger data model, two-phase pending/post transfers, balance-bound primitives, or linked-event batch semantics; can be modeled in SQL/app logic only. |
| Language / execution model | Zig, single-threaded event loop, static memory allocation at startup, no runtime heap allocation, no dependencies beyond OS/kernel/Zig std, io_uring, aggressive assertions kept in production, strict TigerStyle (bounded loops, no recursion, ≤70-line functions, pair assertions, compile-time assertions). | Rust, multi-crate std-only kernel, dynamic `Vec`/`BTreeMap`/`String` allocation, threads/mutexes in PGWire/serve, PGWire group-commit thread, `std` + edge dependencies. Strong determinism in HAL but not static-memory all-bounded design or TigerStyle assertion density. No Zig/low-level kernel-direct io_uring-only runtime. |
| SQL / query API | No SQL; typed account/transfer API over custom binary client protocol; REPL with create/lookup/query commands. | Rich SQL subset (CRUD, joins, subqueries, CTEs, windows, cost planner, indexes, SQL native types) + PGWire v3 simple/extended protocol, optional Postgres-ish compatibility only at wire level. Much broader query flexibility; no SQLite/Postgres full dialect like Turso. |
| Consensus | VSR (Viewstamped Replication), not Raft: fixed cluster of 6 replicas, pipelined primary batching (up to 8k transfers), chain prepare/prepare_ok, view-change protocol, recovery through persisted superblock state (no separate recovery protocol), client sessions/reply repair, liveness under asymmetric partitions (ExitView). | Raft (durable single-threaded state machine) with `InstallSnapshot`, log repair, multi-Raft sharding, cross-shard durable 2PC. Different consensus algorithm (Raft vs VSR); supports multiple shard groups; TigerBeetle has a single fixed cluster and emphasizes pipelined batch ledger throughput. |
| Storage layout / durability | Single `.tigerbeetle` data file split into WAL ring buffers, superblock (4 copies, 2-of-4 durability), and 512 KiB copy-on-write grid blocks with 128-bit content checksums. Functional persistent LSM forest with deterministic physical layout; byte-identical storage across replicas enables block-level state sync and automatic peer repair of corrupted blocks. | WAL segments + `LsmStore` SSTables + manifest/lifecycle files, separate snapshot/WAL files, deterministic SimEnv/OsEnv HAL; torn-write/corruption handling and Raft log repair/`InstallSnapshot`; no single-file copy-on-write grid storage, no block-level peer repair of local storage bit-rot via deterministic physical layout, no 4-copy superblock quorum. |
| LSM design | In-memory mutable/immutable tables, 7 levels, incremental beat/bar compaction driven by commit op, least-overlap table selection, move-table optimization, manifest as in-grid linked log, snapshot min/max visibility, grid cache/free set, block checksum repair. | WAL memtable + multi-level SSTables (default compaction threshold, streaming k-way compaction), Bloom filters, tombstones, background maintenance in `axion serve`. Simpler than TigerBeetle's deterministic copy-on-write grid/manifest/repair architecture. |
| Transactions / concurrency | Non-interactive server-side validation batches (atomic multi-object transfers/linked chains) executed deterministically in single thread; high contention optimized; no interactive transactions over network. | SQL statements auto-commit through engine mutex/group commit; RowStore MVCC/PITR and WriteBatch atomicity; cross-shard 2PC; no user-facing interactive SQL transactions/savepoints/rollback; local-first sync commit units with serializable proofs. |
| Financial primitives / CDC | Native accounts/transfers with balance checks, pending/void/post, expiry, linked chains, idempotency IDs, query filters; AMQP 0.9.1 CDC streaming events/balance snapshots. | No native ledger primitives or CDC transport; sync messages/sync watch/history can approximate change streams; examples include an expense ledger SQL example, not TigerBeetle-grade accounting engine. |
| Deterministic simulation & fuzzing | VOPR: deterministic seed+commit replay, accelerated time, injects packet loss/reorder/partition, storage corruption/bit rot, crashes/restarts, byte-identical replica data file checks; state-machine exhaustive generator; many dedicated fuzzers for storage, forest, manifest, scan, cache, message bus, EWAH, free set; assertions everywhere. | Strong `SimEnv`/`SimNetwork` DST with torn writes, partial writes, bit flips, partitions, duplicate/reorder, Raft/sharding/sync; decoder fuzzing; Kani target proofs; VOPR-style liveness + byte-identical replicated image tests. Still smaller in scope/number of component fuzzers and lacks storage block-repair/exhaustive state-machine generator style. |
| Client libraries / ecosystem | C, .NET, Go, Java, Node, Python, Ruby, Rust bindings; generated client docs; CLI, REPL, integrity inspect, benchmark driver/load; systemd/Docker/hardware/deployment/upgrade/recovery docs; StatsD/DogStatsD monitoring. | Rust crates, PGWire client/server, HTTP/WS/SSE sync server, HTTP relay, TS client package, C/WASM FFI, NAPI feature, examples; no C-compatible TigerBeetle-style client protocol, no Ruby/.NET/Java/Go/Python native bindings, smaller operator docs/deployment ecosystem. |
| Engineering discipline | `TIGER_STYLE.md`: safety first, zero technical debt policy, bounded everything, static allocation, assertions as force multiplier, pair assertions, compile-time assertions, strict lint/AST rules, very high test/assertion density. | Pragmatic Ponytail-style incremental implementation, many deterministic tests, but fewer production assertions/invariants, dynamic allocations, no enforced bounded queues/loops policy or comprehensive error-path assertions. |

## What TigerBeetle has that AxionDB does not

Highest-impact gaps and borrowable ideas:

1. **Deterministic physical storage & repair architecture**
   - Single data file with WAL ring, 4-copy superblock, copy-on-write 512 KiB grid, 128-bit block references/checksums, deterministic layout, byte-identical replicas.
   - Block-level peer state sync and automatic repair of corrupted blocks/local bit rot using cluster redundancy.
   - Incremental beat-based LSM compaction with manifest log, snapshots, move-table optimization, free-set reservation.

2. **Specialized financial ledger semantics**
   - Native Accounts/Transfers, double-entry invariants, balance bounds/flags, pending/post/void/expiry two-phase transfers, linked atomic event chains, idempotency keys/sessions, account/transfer query filters and balances.
   - AMQP CDC streaming with resumable timestamps and event schema.

3. **Engineering discipline / runtime model**
   - Static memory allocation / bounded resources / backpressure-by-limits.
   - Single-threaded event loop with io_uring, production assertions (assert positive and negative space), compile-time assertions, function/size/style linting (TigerStyle).
   - Extensive deterministic simulator (VOPR) with time acceleration, storage bit-rot/corruption and byte-identical file checkers, exhaustive state-machine generator, and per-component fuzzers.

4. **Client/operations surface**
   - Broad language client support (C/.NET/Go/Java/Node/Python/Ruby/Rust), generated docs, CLI/REPL/inspection/benchmark tools, StatsD monitoring, detailed operating/deployment/recovery/hardware/upgrade documentation and coding recipes for financial patterns.

## What AxionDB has that TigerBeetle does not

- General-purpose SQL engine with joins, subqueries, CTEs, window functions, cost-based planner, secondary indexes, typed schema/catalog.
- PGWire protocol with SCRAM auth, TLS, RBAC, per-user RLS, audit logs, extended query protocol, group commit.
- Built-in Raft consensus (TigerBeetle uses VSR), multi-Raft sharding, cross-shard durable 2PC, and sharded sync authority.
- Client-local-first sync with query subscriptions, serializable read proofs/retry storage, schema catalogue/lenses, maintained views, shared groups, TTL/eviction, E2EE/blind indexes/Paillier aggregates.
- Columnar `.axcol`, optional Arrow/DataFusion bridge, `.axion` schema DSL/codegen, metrics/Prometheus/HTTP exporter.
- Deterministic `Environment` HAL abstraction with portable `SimEnv`/`OsEnv` (TigerBeetle stubs OS directly in Zig testing), encryption-at-rest transparent environments, and multi-language edge adapters (HTTP/WS/SSE/relay/TS/FFI/NAPI).
- Flexible row/KV/wide-column/analytical use cases beyond financial ledger.

## Suggested roadmap if using TigerBeetle as reference

### P0 — Adopt TigerBeetle discipline where it pays off
- Strengthen assertion/invariant density in `axion-storage`, `axion-wal`, `axion-consensus`, `axion-sharding`, `axion-sync` (assert positive and negative space, pair assertions, compile-time invariants).
- Add more component-level fuzzers and exhaustive state-machine generators (WAL/storage batch, LSM manifest/scan, Raft/VSR message handling, sync document/query state).
- Make bounded queues/backpressure explicit in Raft, sync, PGWire, and maintenance paths; avoid unbounded growth.
- Expand VOPR-style simulation: time acceleration, storage bit-rot/partial-write/corruption matrix, byte-identical replica/data-file checks, recovery/failover determinism.

### P1 — Storage durability/repair improvements
- Add deterministic physical storage layout verification and hash-chained block references/checksums for SST/manifest/data segments.
- Explore peer repair/state sync for local SST/manifest corruption (using Raft/shard replicas) and superblock/quorum metadata durability.
- Adopt incremental/bounded compaction budgeting with explicit latency bounds and free-space accounting.

### P2 — Financial/ledger domain extension (if desired)
- Build an optional double-entry ledger module/example with immutable accounts/transfers, pending/post/void, balance bounds, linked atomic chains, idempotency keys, account/transfer query filters.
- Add CDC abstraction (generic event stream + AMQP adapter) and client session/reply-repair semantics where needed.
- Provide a high-throughput batch API and generated clients for common languages.

### P3 — Operations/ecosystem
- Add CLI subcommands for integrity inspection/snapshot inspection/benchmark load.
- Document deployment/hardware/recovery/upgrade/monitoring playbooks; add StatsD/Prometheus export for replica status, request timing, cache hits.
- Generate client docs/examples consistently across bindings.

### Keep (do not regress)
- SQL/PGWire/security/RLS/audit, Raft/multi-shard 2PC, deterministic HAL/DST, sync/E2EE, columnar/Arrow/codegen, zero-dependency kernel crates.

---

# Rocicorp Mono (Zero + Replicache) vs AxionDB Gap Analysis & Backlog

> Source: read-only inspection of the Rocicorp monorepo checkout at `inspo/mono`
> in this repository (`/home/eva/Documents/code/axiondb/inspo/mono`).
> References below are relative to the repository root. No mono source was
> modified. Note from `inspo/mono/README.md`: tests for `zero-cache`, `zql`
> (including IVM), `zqlite`, and some other packages are not included in this
> published snapshot (removed 2026-09-30); `zero-client`, `replicache`,
> `zero-events`, `zero-react`, `zero-solid`, `shared`, and `go` tests are
> included.

## Summary

Rocicorp's mono repo contains **Replicache** (a JavaScript client-local-first
key-value sync framework with client mutators, push/pull/poke, conflict
resolution by optimistic rebase) and **Zero** (a serverless web framework built
on Replicache with a typed query language, full incremental view maintenance on
client and server, PostgreSQL-backed change replication, permissions, schema,
React/Solid/React Native bindings, and production multi-worker sync services).

AxionDB already has a similar local-first sync core (`axion-sync`) and
QueryShape/CVR/ROLS/E2EE features, but Zero/Replicache are much deeper in:
TypeScript query/IVM engine, typed client UX, row/cell-level permissions and
auth transforms, server-side query IVM pipelines, production Postgres change
replication/multi-worker architecture, protocol evolution, and browser/client
ecosystem.

## Source references (Rocicorp mono)

| Topic | Reference paths |
| --- | --- |
| Monorepo overview, packages, published-test note | `inspo/mono/README.md`, `inspo/mono/package.json`, `inspo/mono/pnpm-workspace.yaml` |
| Replicache client library | `inspo/mono/packages/replicache/src/` — `impl.ts`, `replicache.ts`, `puller.ts`, `pusher.ts`, `sync/`, `persist/`, `kv/`, `mutators.ts` (or similar), `scan-*`, `subscriptions` |
| Replicache concepts/docs | `inspo/mono/packages/replicache-doc/docs/` — `concepts/how-it-works.md`, `concepts/consistency.md`, `concepts/isolation.md`, `concepts/offline.md`, `reference/server-pull.md`, `reference/server-push.md`, `byob/`, `strategies/` (global-version, per-space-version, row-version, reset), `howto/` |
| Zero client | `inspo/mono/packages/zero-client/src/client/` — `zero.ts`, `connection.ts`, `zero-poke-handler.ts`, `query-manager.ts`, `mutation-tracker.ts`, `mutator-proxy.ts`, `crud.ts`, `zero-rep.ts`, `reconnect-backoff.ts`, `active-clients-manager.ts`, `delete-clients-manager.ts`, `worker.test.ts`, stress tests |
| Zero cache server | `inspo/mono/packages/zero-cache/src/` — `server/main.ts`, `server/syncer.ts`, `server/change-streamer.ts`, `server/replicator.ts`, `server/reaper.ts`, `server/shadow-syncer.ts`, `server/write-worker.ts`, `services/view-syncer/` (`view-syncer.ts`, `pipeline-driver.ts`, `snapshotter.ts`, `snapshot-row-cache.ts`, `batch-pacer.ts`, `deferred-writes-budget.ts`, `connection-context-manager.ts`), `services/change-source/` |
| Postgres change replication | `inspo/mono/packages/zero-cache/src/services/change-source/pg/` — `change-source.ts`, `initial-sync.ts`, `backfill-stream.ts`, `backfill-metadata.ts`, `logical-replication/` (`stream.ts`, `pgoutput-parser.ts`, `binary-reader.ts`), `replication-slots.ts`, `schema/`; `services/change-streamer/` |
| Replica/SQLite handling | `inspo/mono/packages/zero-cache/src/db/` — `pg-to-lite.ts`, `sqlite-corruption.ts`, `migration.ts`, `migration-lite.ts`, `statements.ts`, `tls/`; `workers/replicator.ts` |
| Query language / ZQL | `inspo/mono/packages/zql/src/` — `query/` (`query.ts`, `query-impl.ts`, `typed-view.ts`, `expression.ts`, `ttl.ts`), `planner/`, `builder/`, `mutate/` (`crud.ts`, `mutator.ts`, `mutator-registry.ts`, `custom.ts`) |
| Full IVM engine (client/server) | `inspo/mono/packages/zql/src/ivm/` — `operator.ts`, `source.ts`, `change.ts`, `filter.ts`, `join.ts`, `flipped-join.ts`, `group-by.ts`, `aggregate.ts`, `exists.ts`, `take.ts`, `skip.ts`, `union-fan-in.ts`, `fan-in.ts`, `fan-out.ts`, `view.ts`, `view-apply-change.ts`, `push-accumulated.ts`, `memory-source.ts`, `join-index.ts` |
| SQLite ZQL query provider / server IVM | `inspo/mono/packages/zqlite/src/` — `table-source.ts`, `query-builder.ts`, `query-delegate.ts`, `sqlite-cost-model.ts`, `sqlite-stat4-sample.ts`, `sqlite-stat-fanout.ts`, `explain-queries.ts`, `pending-delta.ts`, `resolve-scalar-subqueries.ts` |
| Zero protocol | `inspo/mono/packages/zero-protocol/src/` — `connect.ts`, `up.ts`, `down.ts`, `poke.ts` (multi-part/binary poke chunks), `pull.ts`, `push.ts`, `mutate-server.ts`, `queries-patch.ts`, `mutations-patch.ts`, `row-patch.ts`, `mutation.ts`, `custom-queries.ts`, `query-server.ts`, `update-auth.ts`, `protocol-version.ts`, `error*.ts` |
| Schema & types | `inspo/mono/packages/zero-schema/src/` — `schema-config.ts`, `table-schema.ts`, `compiled-permissions.ts`, `name-mapper.ts`, `builder/`; `packages/zero-types/src/` |
| Permissions/auth | `inspo/mono/packages/zero-permissions/src/permissions.ts`; `inspo/mono/packages/zero-cache/src/auth/` — `read-authorizer.ts`, `write-authorizer.ts`, `auth.ts`, `jwt.ts`, `load-permissions.ts`; `packages/zero-cache/src/scripts/deploy-permissions.ts` |
| Server API / custom mutators | `inspo/mono/packages/zero-server/src/` — `process-mutations.ts`, `push-processor.ts`, `custom.ts`, `zql-database.ts`; `packages/zero-pg/src/` |
| UI bindings | `inspo/mono/packages/zero-react/`, `zero-solid/`, `zero-react-native/` |
| Events/observability | `inspo/mono/packages/zero-events/`, `packages/otel/`, `packages/datadog/`, `apps/otel-proxy/`, `zero-cache/src/observability/` |
| Example app | `inspo/mono/apps/zbugs/` (bug tracker dogfood app) |
| Build/lint/CI/test tooling | `inspo/mono/package.json`, `turbo.json`, `vitest.config.ts`, package vitest configs, `oxlint*.ts`, `tools/verify-package-deps/`, `scripts/`, `.github/workflows/` |

## Comparison

| Dimension | Rocicorp Zero + Replicache (`inspo/mono`) | AxionDB today |
| --- | --- | --- |
| Client-local-first model | Replicache: persistent client KV store (IndexedDB/browser, SQLite mobile), mutations are JS functions run optimistically locally, persisted pending mutation log, push executes named mutators server-side exactly once, pull returns cookie-based diff, pending mutations re-run/rebase on new canonical state, subscriptions re-run on change; client groups share local cache across tabs. Zero layers typed queries/IVM and schema on top. | `axion-sync`: `Replica` persists pending declarative `CommitUnit` patches, local optimistic overlays, HLC `TxId` dedupe, authority idempotency, query-driven CVR subscriptions with `QueryRows`/`AccessLost`, serializable read proofs/retry, schema catalogue/lenses, maintained views, shared client groups, TTL/eviction, E2EE. We deliberately do **not** execute arbitrary client mutator code server-side (explicit design non-goal); conflict resolution uses declarative merge strategies/read proofs. |
| Query language & typing | ZQL: TypeScript fluent query builder with schema types, expressions, related queries, filters, joins, group-by/aggregates, exists, take/skip/union, ordering, custom queries, query TTL/materialization; SQL compilation via `zqlite`. | SQL subset parser/executor; sync `QueryShape` is table + equality filters + direct includes + optional aggregate; no typed TS query builder, no query DSL/compiler, no general related/group-by/take/skip/union queries in sync layer. |
| IVM engine | Full bidirectional operator graph (`zql/src/ivm`): push-based incremental changes/retractions, joins/flipped joins, group-by/aggregates, exists, filter, take/skip/union/fan-in/fan-out, join index, view apply, accumulated push, constrained pushdown/planner; server-side `view-syncer` materializes per-client-group/per-query pipelines against SQLite replica with snapshot row cache, batch pacing, deferred writes budget, operator storage. | Maintained views for sync shapes: membership updates atomically on commits, simple shapes incremental, include shapes recompute from row snapshot per commit, aggregates recomputed on relevant commits; no general push-based IVM operator graph/retractions/joins/group-by/take/skip/union/constraint pushdown. |
| Sync server architecture | Node `zero-cache`: Postgres upstream logical replication (`pgoutput`) -> change streamer/backfill -> local SQLite replica; CVR stored in Postgres schemas; multiple worker processes (`dispatcher`, `change-streamer`, `replicator`, `reaper`, `shadow-syncer`, N `view-syncer`/`syncer` workers); WebSocket connect/up/down; pipeline drivers; snapshot/batch pacing; SQLite corruption diagnostics; Litestream backup option; Postgres 15–19 TLS/test matrix. | `axion-sync` + `axion-sync-server`: own `RowStore` authority, no Postgres/SQLite dependency, HTTP/chunked/WebSocket/SSE transport, relay, TS client package, browser example; multi-authority table sharding with cross-shard 2PC; no logical replication/backfill/change-streamer worker tree/SQLite replica/CVR database; storage is our WAL/LSM/RowStore. |
| Permissions / auth | Zero permissions: row- and cell-level rules for select/insert/update(pre/post)/delete, JS expression rules using `authData` (JWT/auth token), compiled to AST conditions; read side transforms every query (including subqueries to prevent existence oracles); write side checks pre/post mutation on SQLite replica; default deny; custom mutators server-side; permissions deployment scripts; auth token/cookie/JWT handling. | PGWire SCRAM/TLS, RBAC (`ReadOnly`/`ReadWrite`/`Admin`), and sync/schema RLS equality-filter policies (`read_param`/`write_param` etc.) enforced on authority commits/queries; audit logs. No cell-level read/write policies, pre/post-mutation expression language, query-rewrite permission injection for arbitrary subqueries, JWT/cookie auth for sync, or custom server mutators. |
| Mutation / conflict model | Replicache/Zero: optimistic JS mutators, mutation IDs causal ordering, server authoritative mutator execution, push/mutate responses, mutation patches, query/row patches, poke based on desired/got queries; custom mutators and custom queries server endpoints; `zero-server` and `zero-pg` helpers. | Declarative `CommitUnit` patches + merge strategies (LWW/Counter/TextMerge/SetUnion), read-proof serializable conflicts, rejected retry storage, cross-shard 2PC; no arbitrary server-side custom mutator/query endpoints, no mainstream optimistic JS mutation rebase/API, though sync local pending overlays + query subscriptions work. |
| Protocol / transport | WebSocket with `up`/`down` typed protocol, `connect`/`pokeStart`/`pokePart`/binary `pokeChunk`/`pokeEnd`, cookies/query hashes, schema version negotiation, protocol versions, auth update messages, reconnection/backoff, query/mutation patches, error kinds/origins/reasons; SSE/pokes conceptually; binary chunks multi-MB. | Versioned binary sync protocol (v5 pinned fixtures), HTTP `/sync`, `/sync/chunked` (`AXPK` frames), `/ws` WebSocket, `/sync/sse` SSE, HTTP relay, TS client, C/WASM FFI/NAPI, reconnect persistence; fewer rich protocol features (no typed schema-version handshake, mutation result patches, custom query/mutator endpoints, auth-token update protocol). |
| Client storage/bindings | Replicache persistent stores (IndexedDB/IDB, SQLite adapters, memory) with storage versioning, shared client groups, workers, visibility/online handling, reconnect backoff; React/Solid/React Native bindings; zero-client worker support. | TS client package with localStorage/MemoryStorage persistence, shared groups via Rust sync core; Rust `Replica`; browser example and CLI examples; no IndexedDB/React/Solid/React Native bindings yet in repo, no worker-based storage adapter story. |
| Observability/ops | OpenTelemetry metrics/tracing/log sinks, Datadog/OTLP proxy, db health probes, metrics for sync/IVM/operator storage, config validation, permissions deploy CLI, TLS checks, test DB container setup, Litestream/replica modes; docs website separate. | `axion-metrics` JSON/Prometheus/snapshot/HTTP exporter; PGWire audit logs; sync server health/static; no OTel/Datadog/health probe/deployment tooling ecosystem, smaller docs. |
| Testing/verification | Large TypeScript vitest suites (zero-client, replicache, zero-events, react/solid/shared/go included; some zero-cache/zql/IVM suites omitted from published repo), browser/Playwright configs, stress tests, API snapshots, benchmark configs (`zero.bench.ts`), fuzz/quickcheck in zql/planner deps, Postgres 15–19 configs, oxlint/knip/api snapshots, turbo/monorepo CI. | Strong Rust deterministic DST across WAL/storage/Raft/sharding/sync, decoder fuzzers, wire pinning, crash matrix, query oracle, Kani proofs; no TS browser/Playwright/React binding suites for a Zero-style client, no huge JS monorepo tooling/API snapshots. |

## What Zero/replicache have that AxionDB does not

1. **General IVM query engine and ZQL query language**
   - Typed TypeScript query API, schema definitions, related/join/group-by/aggregate/exists/take/skip/union/order query shapes.
   - Push-based incremental operator graph with retractions/deltas, constraint pushdown, query planner, SQLite execution/cost model/stat4 sampling/explain.
   - Client-side materialized views with query TTL and read-your-writes; server-side per-query IVM pipelines.

2. **Permissions as compiled query/mutation rules**
   - Row- and cell-level select/insert/update(pre/post)/delete policies with auth claims.
   - Permission rewriting injected into arbitrary queries/subqueries to prevent oracle leaks; default deny; write pre/post authorization on a SQLite replica; permissions deployment and reload.

3. **Protocol and client UX**
   - Multi-part/binary chunked pokes for multi-MB payloads, schema version negotiation, query/mutation patches, custom queries/mutators, reconnect/backoff, client deletion/eviction, storage versioning, workers.
   - React, Solid, React Native binding packages; browser/Playwright and stress tests; API snapshots.

4. **Production server architecture**
   - Postgres logical replication/backfill → change streamer → SQLite replica → multi-worker syncers; CVR in Postgres; snapshot row cache, batch pacing, deferred writes budget; SQLite corruption diagnostics, TLS checks, Litestream backup path; OTel/Datadog observability.
   - Rich config/validation, deployment/ops scripts, sandbox/test setups across PG15–19.

5. **Optimistic custom mutators / server custom queries**
   - Replicache JS mutators re-run on server exactly once with causal ordering and optimistic client rebase; Zero custom mutators/queries and API-server integration (`zero-server`, `zero-pg`).

## What AxionDB has that Zero/replicache do not

- Rust deterministic HAL/DST (`SimEnv`/`SimNetwork`) with fault-injection, reproducible seeds, WAL/storage/RAF/sharding/sync simulation, Kani proofs, zero-dependency kernel.
- Built-in SQL engine/planner/joins/subqueries/CTEs/windows, PGWire/auth/TLS/RBAC/RLS equality policies/audit logs, columnar/Arrow bridge, codegen.
- Built-in Raft/multi-Raft sharding/cross-shard 2PC and sync multi-authority sharding; no dependency on Postgres or Node for authority.
- Field-level E2EE with blind indexes and Paillier homomorphic sum aggregates, schema catalogue/migration lenses/parked commits, serializable read proofs/retry storage, maintained sync aggregate views, TTL/eviction, deterministic versioned binary wire + HTTP/chunked/WS/SSE/relay/FFI/NAPI, TS client and browser example.
- Declarative `CommitUnit` security model avoids executing arbitrary client JS code on the authority (explicit design choice); Zero/Replicache rely on server mutator execution.

## Suggested roadmap if using Zero/Replicache as reference

### P0 — Query depth and IVM for sync
- Build a general push-based IVM operator graph for sync/SQL query shapes: filters, joins, group-by, aggregates, exists, take/skip, union, retractions/deltas, constraint pushdown.
- Add richer query shape language (group-by/aggregates/ordering/limit/related queries) with planning and cost/index selection; make maintained views incremental for joins/aggregates instead of commit-time full recompute.
- Add typed schema/query API (TypeScript or Rust DSL) and materialized view/query TTL on client.

### P1 — Permissions and identity
- Extend sync RLS from equality filters to expression-based row/cell read/write rules with authenticated claims; compile rules into query transforms and commit validation.
- Add pre/post-mutation validation hooks and query-rewrite injection for subqueries; default deny.
- Add token/JWT/cookie auth integration for HTTP/WS sync, token refresh/update protocol, and audit integration.

### P2 — Client UX and protocol
- Add IndexedDB/SQLite/worker storage adapters, storage versioning, shared client groups UX, reconnect/backoff, visibility/online handling.
- Add schema version negotiation, mutation result patches, query/mutation patches, binary multi-part poke streams (partially covered by chunked pokes), custom query/mutator endpoints (declarative where possible).
- Add React/Solid/React Native bindings or framework-agnostic client hooks and real app examples (e.g., bug tracker).

### P3 — Server/ops observability
- Add streaming change source/backfill/resumable cursor architecture (consuming our WAL/CDC) and optional SQLite/embedded replica materialization; snapshot row cache/batch pacing/deferred-write budgets.
- Add OpenTelemetry/Datadog-style metrics/tracing, DB health probes, TLS/PG version matrix tests, corruption diagnostics, deployment/permission CLI tooling.
- Expand browser/Playwright/stress/API-snapshot test suites.

### Keep (do not regress)
- Deterministic Rust kernel/DST, Raft/multi-shard 2PC, SQL/PGWire/security/RLS/audit, E2EE/Paillier/blind indexes, declarative sync patches/read proofs/retry, zero-dependency core, multi-transport edge ecosystem.

---

# Dolt vs AxionDB Gap Analysis & Backlog

> Source: read-only inspection of the Dolt checkout at `inspo/dolt` in this
> repository (`/home/eva/Documents/code/axiondb/inspo/dolt`).
> References below are relative to the repository root. No Dolt source was
> modified. Dolt is implemented in Go under `inspo/dolt/go`, with shared
> FlatBuffers/protobuf schemas under `inspo/dolt/go/serial` and
> `inspo/dolt/proto`.

## Summary

Dolt is "Git for Data": a MySQL-compatible SQL database with Git-style data
version control. Every commit is a content-addressed snapshot of schemas,
tables, indexes, and rows; branches/merges/diffs/blame/conflicts/remotes are
first-class SQL procedures/system tables and CLI commands. Its storage is built
on Prolly trees (content-addressed, structural-sharing B-tree-like structures)
over a compressed chunk store (NBS), supporting shared history, fast clones,
three-way schema+data merges, fulltext/vector indexes, branch-control
permissions, binlog replication, and cloud/DoltHub remotes.

AxionDB has strong deterministic storage/DST, Raft/multi-Raft sharding/2PC,
SQL, PGWire security, and local-first sync/E2EE, but lacks Dolt's first-class
data version control: commits/branches/tags/remotes, three-way data+schema
merge/conflict resolution, content-addressed structural sharing, SQL `AS OF`
time travel over commits/branches, blame/diff/history system tables, and
MySQL-compatible frontend/ecosystem.

## Source references (Dolt)

| Topic | Reference paths |
| --- | --- |
| Product overview, CLI/MySQL getting started, version-control SQL | `inspo/dolt/README.md` |
| CLI commands and entry point | `inspo/dolt/go/cmd/dolt/` — `dolt.go`, `doc.go`, subcommands; `dolt.plugin.zsh` |
| Go modules/dependencies/version | `inspo/dolt/go/go.mod`, `go/go.sum` |
| Core Dolt DB/versioning model | `inspo/dolt/go/libraries/doltcore/doltdb/` — `doltdb.go`, `commit.go`, `root_val.go`, `root_val_storage.go`, `table.go`, `workingset.go`, `commit_spec.go`, `commit_ancestry.go`, `commit_closure`-related, `gc_test.go`, `stash.go`, `tag.go`, `ref` under `doltcore/ref/` |
| Prolly tree / immutable structures | `inspo/dolt/go/store/prolly/` — `prolly` maps/`address_map.go`, `commit_closure.go`, `mutable_map_*`, `patch_based_merging_test.go`, `traditional_merging_test.go`; `go/store/prolly/tree/` (`node_builder.go`, `chunker.go`, `mutable_map.go`, `diff.go`, `merge.go`, JSON indexed docs, vector index support) |
| Content-addressed chunk store (NBS) | `inspo/dolt/go/store/nbs/` — `journal.go`, `journal_writer.go`, `manifest.go`, `file_manifest.go`, `archive.go`, `archive_build.go`, `gc_copier.go`, `generational_chunk_store.go`, cloud persisters (`aws_table_persister.go`, `dynamo_manifest.go`, etc.), `mmap_*_reader` |
| Hash/serialization/FlatBuffers schemas | `inspo/dolt/go/store/hash/hash.go` (20-byte truncated SHA-512), `go/store/val/`, `go/serial/` (`prolly.fbs`, `commit.fbs`, `rootvalue.fbs`, `branchcontrol.fbs`, `conflict` schemas, etc.), `proto/` |
| Dolt SQL layer / MySQL frontend | `inspo/dolt/go/libraries/doltcore/sqle/` — `database.go`, `alterschema.go`, `index/`, `fk/`, `dsess/`, `writer/`, `globalstate/sequences/`, `cluster/`, `binlogreplication/`; `go-mysql-server` dependency in `go/go.mod` |
| Version-control SQL system tables | `inspo/dolt/go/libraries/doltcore/sqle/dtables/` — `status_table.go`, `log_table.go`, `diff_table.go`, `commits_table.go`, `branches_table.go`, `tags_table.go`, `remotes_table.go`, `conflicts_tables*.go`, `schema_conflicts_table.go`, `constraint_violations*.go`, `blame_view.go`, `workspace_table.go`, `stashes_table.go`, `backups_table.go`, `branch_control_table.go`, `tests_table.go` |
| Version-control SQL functions | `inspo/dolt/go/libraries/doltcore/sqle/dfunctions/` — `active_branch.go`, `merge_base.go`, `has_ancestor.go`, `hashof*.go`, `version.go` |
| Version-control stored procedures | `inspo/dolt/go/libraries/doltcore/sqle/dprocedures/` — `dolt_commit.go`, `dolt_merge.go`, `dolt_branch.go`, `dolt_checkout.go`, `dolt_add.go`, `dolt_reset.go`, `dolt_cherry_pick.go`, `dolt_revert.go`, `dolt_rebase.go`, `dolt_stash.go`, `dolt_tag.go`, `dolt_remote.go`, `dolt_fetch.go`, `dolt_pull.go`, `dolt_push.go`, `dolt_clone.go`, `dolt_gc.go`, `dolt_verify_constraints.go`, `dolt_purge_dropped_databases.go` |
| Version-control table functions | `inspo/dolt/go/libraries/doltcore/sqle/dtablefunctions/` — `dolt_diff.go`, `dolt_diff_summary.go`, `dolt_diff_stat.go`, `dolt_schema_diff.go`, `dolt_log.go`, `dolt_reflog.go`, `dolt_patch.go`, `dolt_preview_merge_conflicts*.go`, `dolt_merge_bases.go`, `dolt_branch_status_table_function.go` |
| Three-way data/schema/conflict merge | `inspo/dolt/go/libraries/doltcore/merge/` — `merge.go`, `merge_rows.go`, `merge_prolly_rows.go`, `merge_schema.go`, `merge_prolly_indexes.go`, `merge_base.go`, `virtual_merge_base.go`, `violations_*.go`, `three_way_json_differ.go`, `fulltext_rebuild.go`, `fulltext_table.go`, `row_merge_policy_test.go`, `schema_merge_test.go` |
| Diff/branch/checkout/rebase/revert/cherry-pick/stash | `inspo/dolt/go/libraries/doltcore/diff/`, `branch_control/`, `cherry_pick/`, `rebase/`, `revert/`, `commitgraph/`, `ref/` |
| Branch control / access permissions | `inspo/dolt/go/libraries/doltcore/branch_control/` (`access.go`, `branch_control.go`, `expr_parser.go`), `sqle/dtables/branch_control_table.go`, `sqle/dtables/branch_control_edits.go` |
| Remotes/cloud/DoltHub integration | `inspo/dolt/go/libraries/doltcore/remotestorage/`, `remotesrv/`, `dbfactory/`, `credentialhelper/`, `creds/`; `go/store/blobstore/` |
| Binlog replication / cluster | `inspo/dolt/go/libraries/doltcore/sqle/binlogreplication/`, `sqle/cluster/` |
| SQL engine/testing suites | `inspo/dolt/go/libraries/doltcore/sqle/enginetest/`, `logictest/` (MySQL/Go-mysql-server compatibility tests), `go/libraries/doltcore/sqlserver/`, `go/libraries/doltcore/dtestutils/` |
| Performance benchmarks | `inspo/dolt/go/performance/` — `sysbench/`, `microsysbench/`, `kvbench/`, `replicationbench/`, `serverbench/`, `import_benchmarker/`, `dolt_log_bench/` |
| Integration tests/containers | `inspo/dolt/integration-tests/`, `docker/` |
| Health/audit/telemetry-like libs | `inspo/dolt/go/libraries/events/`, `go/performance`, `go/libraries/utils/` |
| Public proto definitions | `inspo/dolt/proto/` |

## Comparison

| Dimension | Dolt (`inspo/dolt`) | AxionDB today |
| --- | --- | --- |
| Core model | Version-controlled SQL database ("Git for Data"): content-addressed immutable Prolly maps and chunk store; commits point to root values containing schemas, tables, indexes; branches/tags/remotes refs; working set/staging. | Mutable WAL + LSM/RowStore SQL database with deterministic HAL; snapshot/PITR at RowStore level; sync layer has commit history per row (`history`), branch views/time travel (`row_as_of`, `branch_view`), schema catalogue/lenses, but no Git-like table/database commits, branches, tags, staging, merging, or clone/push/pull. |
| Storage/data structures | Prolly trees (content-addressed, structurally shared B-tree-like maps) with node dedupe/chunking; NBS chunk store with journals/manifests/archives, zstd/snappy compression dictionaries, GC, cloud persisters (S3/GCS/Azure/DynamoDB); 20-byte truncated SHA-512 hashes; separate value/JSON/vector tree structures. | WAL memtable + multi-level SSTables/LSM compaction, Bloom filters, tombstones, block checksums; no content-addressed chunk store/structural sharing across versions, no Prolly tree or chunk-level dedupe/GC/remote transfer; `axion-crypto` encrypted storage layer. |
| SQL/versioning language | MySQL-compatible SQL frontend via external `go-mysql-server`; `AS OF` historical queries over commits/branches/tags; rich `dolt_*` procedures, functions, table functions, system tables for commit/branch/checkout/diff/log/status/blame/conflicts/merge/reset/cherry-pick/revert/rebase/stash/patch/query_diff; schema changes versioned. | Custom SQL subset executor (no MySQL dialect/full SQL compatibility); no `AS OF`/history SQL syntax, no version-control system tables/functions/procedures; schema catalogue versions exist only in sync layer; no DDL branch/merge. |
| Branching/merging/conflicts | Git-style branches/checkout/merge/fast-forward/three-way merge with virtual merge base, schema merge, row merge policies, conflict tables/resource, FK/unique/constraint violation tracking, conflict resolution procedures, preview_merge_conflicts, rekey ancestor handling, keyless tables, fulltext rebuild. | No data/schema branching/merging/conflict resolution in SQL engine; sync merge strategies (LWW/Counter/TextMerge/SetUnion) + read-proof conflict rejection; sync branch views are read-only snapshots, not mergeable branches; schema migration lenses are read-time transforms only. |
| Remotes/distribution | `clone`/`fetch`/`pull`/`push`, remotes/credentials, DoltHub/DoltLab, S3/GCS/Azure/DynamoDB backends, remote storage server, backups; Prolly/chunk sharing makes clones/pulls efficient. | Raft/multi-Raft replication and cross-shard 2PC; sync multi-authority sharding/2PC, HTTP/WS/SSE sync server, relay, local-first client sync/E2EE; no Git-style data remotes/clone/fetch/push/pull, no cloud blob storage adapters. |
| Indexes/search | Secondary indexes, unique/FK/CHECK constraints, keyless tables, fulltext indexes, vector columns + `CREATE VECTOR INDEX` and `VEC_DISTANCE` with versioned/indexed queries, JSON indexed documents/diffs, spatial index references. | PK/secondary equality+range indexes, unique/not-null constraints, no FK/CHECK/keyless tables, no fulltext/vector indexes, JSON indexed structures, or spatial indexes (gaps also noted vs Turso). |
| Concurrency/transactions | SQL transactions with Dolt staged working set/commit semantics; multi-branch/multi-session transaction support tests; branch control write permissions; binlog primary/replica replication; cluster replication/auth/branch-control service. | Auto-commit SQL statements via serialized engine, group commit, RowStore MVCC/PITR, deterministic DST, Raft/multi-Raft/2PC; PGWire SCRAM/TLS/RBAC/RLS/audit; no SQL interactive transactions/savepoints, no SQL-level multi-database branch isolation, no binlog replication/cluster control plane. |
| Permissions/security | Branch-control expressions per user/database/branch/table (write access), MySQL auth/privileges via go-mysql-server, TLS/credential helpers/OAuth/DoltHub auth; support for agent/MCP use cases (README mentions Beads/Gas Town/agent memory; dolt-mcp dependency in go.mod). | PGWire SCRAM/TLS/RBAC/RLS/audit logs, sync RLS claim policies, E2EE/blind indexes/Paillier aggregates, deterministic encrypted storage; no branch-level write control expressions, no MySQL auth/privileges, no bundled MCP/agent-memory integration. |
| Testing/performance | MySQL engine test suites (`enginetest`, `logictest`), extensive Go unit/integration tests per package, merge/conflict/schema tests, benchmark suites (sysbench, TPC-C-ish imports, kvbench, replicationbench, serverbench, microsysbench), Docker/integration tests with MySQL clients. | Deterministic Rust DST/fuzz/Kani/pinned wire/query oracle/crash matrix, SQL/planner tests, PGWire/security/sync tests; smaller SQL conformance suite, no MySQL compatibility engine tests, smaller sysbench/TPC-C-style benchmark matrix. |
| Ecosystem/docs | Large README, MySQL client/server compatibility, Dolt CLI with full Git command surface, Docker images, DoltHub/DoltLab, Doltgres separate beta repo, JSON/CSV import/export, MCP/agent-memory positioning. | CLI (`sim`, `cluster-sim`, `bench`, `serve`, `compile`), PGWire server/client, examples (ledger/helpdesk/sync/warehouse), docs/architecture/testing, local-first web/TS/FFI/NAPI; smaller operator/ecosystem docs, no MySQL server compatibility or hosted remote service. |

## What Dolt has that AxionDB does not

Highest-impact gaps and borrowable ideas:

1. **Git-style data version control as a database primitive**
   - Table/database commits, branches, tags, working set/staging, checkout, status, log, diff, blame, history, reset, cherry-pick, revert, rebase, stash, patch, GC.
   - SQL `AS OF` historical reads over commits/branches/tags, plus `dolt_*` procedures/functions/system tables/table functions.
   - Remotes: clone/fetch/pull/push, DoltHub/DoltLab-style shared databases.

2. **Content-addressed persistent storage with structural sharing**
   - Prolly trees and immutable chunk store (NBS) with dedupe, compression dictionaries (zstd/snappy), manifests/journals, GC, cloud persisters; efficient version snapshots/branches/clones.
   - 20-byte truncated SHA-512 content hashes and FlatBuffers serialization.

3. **Three-way schema+data merge and conflict management**
   - Fast-forward and three-way merge with virtual merge base, row/schema/index merge, conflict tables and constraint violations (FK/unique/check), conflict resolution procedures, rekey/kancestor handling, keyless tables, fulltext/vector index maintenance during merge.
   - Branch-control write permissions and SQL system tables.

4. **Search/index and SQL surface breadth**
   - Fulltext indexes, vector columns/vector indexes/`VEC_DISTANCE`, JSON indexed docs/diff, spatial index references.
   - MySQL wire/server compatibility and broad SQL dialect via go-mysql-server; versioned DDL and schema changes.

5. **Distribution/ops/ecosystem**
   - Clone/push/pull remote protocols + cloud blob backends, binlog primary/replica replication, cluster replication/auth/branch-control, performance benchmark suites (sysbench/kvbench/replicationbench/serverbench), MySQL client integration tests, Docker/server tooling, MCP/agent-memory positioning.

## What AxionDB has that Dolt does not

- Rust deterministic HAL/DST (`SimEnv`/`SimNetwork`) with fault injection, seeded crash/partition DST, Kani proofs, zero-dependency kernel crates.
- Built-in Raft consensus, multi-Raft sharding, durable cross-shard 2PC; sync multi-authority sharding/2PC.
- PGWire SCRAM/TLS/RBAC/RLS/audit logs, structured metrics/Prometheus/HTTP exporter, field-level E2EE/blind indexes/Paillier aggregates.
- Query-driven local-first sync (`axion-sync`) with client replicas, desired/got CVR subscriptions, `AccessLost`, serializable read proofs/retry storage, schema catalogue/lenses/parked commits, maintained views/aggregates, shared groups, TTL/eviction.
- Columnar `.axcol`, optional Arrow/DataFusion bridge, `.axion` schema DSL/codegen, edge transports (HTTP/chunked/WS/SSE/relay/TS/C-WASM FFI/NAPI) and multiple real-world example apps.
- Declarative commit/merge model (no arbitrary client mutator code execution) and deterministic simulation focus; Dolt is Go/cgo-heavy with large external dependency surface (go-mysql-server, cloud SDKs, etc.).

## Suggested roadmap if using Dolt as reference

### P0 — Data versioning core
- Add first-class commits/branches/tags over `TableEngine`/schema/rows: immutable root snapshots (schema+indexes+row roots), commit graph parents, refs, working set/staging semantics.
- Add SQL `AS OF` / history reads and `axion_*` procedures/system tables: commit/branch/checkout/status/log/diff/blame/history/conflicts/merge/reset/cherry-pick/revert/stash.
- Define branch-level write permissions/roles integrated with PGWire RBAC/audit.

### P1 — Content-addressed storage & merge
- Introduce immutable content-addressed chunk/tree layer (Prolly-like or persistent immutable tree) with structural sharing/dedupe, compression, manifests, GC, and snapshot roots; leverage for fast branch/clone/time-travel.
- Implement three-way schema+data merge with conflict tables, FK/unique/check violation tracking, resolution APIs, index rebuilds, keyless-table semantics.
- Support committing staging changes atomically with schema/index updates.

### P2 — Search/query breadth
- Add fulltext index and vector column/index/`VEC_DISTANCE` support (aligns with Turso/TigerBeetle backlog gaps).
- Expand SQL dialect/DDL: FKs/CHECK/generated columns/keyless tables, `AS OF`, views/triggers, broader MySQL/Postgres compatibility if required.
- Add diff/patch/JSON diff/query_diff/blame table functions.

### P3 — Remotes, replication, performance
- Add remote storage abstraction (local/object store), clone/fetch/pull/push, branch remote refs.
- Add binlog/CDC replication and cluster replication/auth/control-plane docs; benchmark suites akin to sysbench/tpcc/kvbench/replicationbench/serverbench; MySQL/Postgres client integration tests.
- Optional MCP/agent-memory ergonomics and operator docs.

### Keep (do not regress)
- Deterministic Rust kernel/DST, Raft/multi-shard 2PC, SQL/PGWire/security/RLS/audit, E2EE/sync/declarative commits, columnar/Arrow/codegen, zero-dependency core.

---

# DuckDB vs AxionDB Gap Analysis & Backlog

> Source: `inspo/duckdb` was not present in the local `inspo/` checkout at the
> time of analysis (Plan mode prevented cloning). This analysis was performed
> read-only against upstream `github.com/duckdb/duckdb` (`main`) using:
> `README.md`, `src/README.md`, `AGENTS.md`, `extension/README.md`,
> `test/README.md`, and GitHub directory listings for the repo root, `src/`,
> `extension/`, `test/`, and `benchmark/`.
> Paths below are relative to the DuckDB repository root; if cloned later they
> map to `inspo/duckdb/<path>`. No remote or local repository files were
> modified.

## Summary

DuckDB is an in-process **analytical database** (OLAP) written in C++17,
centered on a vectorized columnar execution engine, rich SQL dialect (complex
nested types, correlated subqueries, windows, collations), direct querying of
CSV/Parquet/JSON/Excel and remote object storage, lakehouse formats (DuckLake,
Iceberg, Delta), extension loading, external-database attach (Postgres/MySQL/
SQLite), and the Quack HTTP instance-to-instance protocol. It is optimized for
fast local/embedded analytics with parallel vectorized pipelines and ACID
columnar storage.

AxionDB is a custom Rust transactional/general-purpose database with
deterministic DST, Raft/multi-Raft sharding/2PC, PGWire security/auth/RLS/audit,
and client-local-first sync/E2EE. DuckDB is far ahead in **analytical SQL and
execution depth**: columnar vectorized push-based execution, complex types,
nested/correlated queries, optimizer breadth, file/lakehouse I/O, extensions,
parallelism, and analytical benchmarks. AxionDB's optional `axion-columnar` /
`axion-arrow` bridge is only a partial analog.

## Source references (DuckDB upstream, main)

Local placeholder path after cloning: `inspo/duckdb/...`.

| Topic | Reference paths (upstream `duckdb/duckdb`, `main`) |
| --- | --- |
| Product overview, features, file formats, clients | `inspo/duckdb/README.md` |
| Core source component map | `inspo/duckdb/src/README.md` |
| Development/agent/testing/build rules | `inspo/duckdb/AGENTS.md` |
| Parser / grammar | `inspo/duckdb/src/parser/` (PEG grammar, `expression/`, `statement/`, `tableref/`, `peg/`; `src/README.md` notes libpg_query-based parsing too) |
| Planner / binder / subqueries | `inspo/duckdb/src/planner/` — `binder/`, `expression/`, `subquery/` |
| Optimizer (rule + cost-based) | `inspo/duckdb/src/optimizer/` — `rule/`, `join_order/`, `statistics/`, `pushdown/` |
| Vectorized execution engine | `inspo/duckdb/src/execution/` — `operator/` (scan/join/filter/aggregate/window etc.), `expression_executor/`, `physical_plan_generator.cpp` |
| Parallel execution | `inspo/duckdb/src/parallel/` — `executor.cpp`, `pipeline_executor.cpp`, `task_scheduler.cpp` |
| Storage, compression, WAL, checkpoints, buffer manager | `inspo/duckdb/src/storage/` — `buffer/`, `compression/`, `checkpoint/`, `table/`, WAL modules |
| Transaction manager / MVCC | `inspo/duckdb/src/transaction/` — `transaction_manager.cpp`, `undo_buffer.cpp`, `wal_write_state.cpp` |
| Catalog / schemas / functions / types | `inspo/duckdb/src/catalog/`, `src/include/duckdb/catalog/` |
| Function implementations | `inspo/duckdb/src/function/` — `scalar/`, `aggregate/`, `table/`, `window/`, `pragma/` |
| Common types / vectors / vector API | `inspo/duckdb/src/common/`, `src/include/duckdb/common/vector/` (`vector_iterator.hpp`, `vector_writer.hpp`) |
| Public API / C API / main context | `inspo/duckdb/src/include/duckdb/`, `src/main/` (`database.cpp`, `client_context.cpp`, `capi/`), `api_spec/` |
| In-tree extensions | `inspo/duckdb/extension/` — `core_functions/`, `parquet/`, `json/`, `icu/`, `tpch/`, `tpcds/`, `delta/`, `test/`, `loader/`, `demo_capi/`; `extension/README.md` (in-tree/out-of-tree, static/linkable, signed, vcpkg) |
| Out-of-tree extension config | `.github/config/out_of_tree_extensions.cmake`-style configs referenced by `extension/README.md` (iceberg/httpfs/postgres_scanner/sqlite_scanner etc.) |
| SQL / API tests | `inspo/duckdb/test/` — `sql/` (`*.test` sqllogictest files), `api/`, `appender/`, `arrow/`, `bwc/` (backward compatibility), `catalog/`, `configs/`, `encryption/`, `extension/`, `fuzzer/`, `ossfuzz/`, `issues/`, `ldbc/`, `memoryleak/`, `optimizer/`, `parquet/`, `persistence/`, `planner/`, `py/`, `sakila/`, `serialize/`, `smoke_tests.list`, `sqlite/`, `sqlserver/`, `storage/`; `test/README.md` (test runner, env vars, parallel CSV, ADBC) |
| Benchmarks | `inspo/duckdb/benchmark/` — `README.md`, `benchmark_runner.cpp`, `interpreted_benchmark.cpp`, `tpch/`, `tpcds/`, `clickbench/`, `imdb/`, `imdb_plan_cost/`, `join` suites, `jsonbench/`, `jsonbench-parquet/`, `parquet/`, `ingestion/`, `large/`, `micro/`, `pivot/`, `recursive_cte/`, `taxi/`, `types/`, `aoc24/`, `appian_benchmarks/`, `h2oai/`, `ldbc/`, `realnest/`, `trainbenchmark/` |
| CLI/shell/tools | `inspo/duckdb/tools/` (CLI/shell, sqllogictest, Swift etc.), `examples/` |
| Build/tooling/CI | `inspo/duckdb/CMakeLists.txt`, `Makefile`, `scripts/`, `.github/`, `.clang-tidy`, `.sanitizer-*-suppressions.txt`, `CONTRIBUTING.md`, `SECURITY.md`, `AI_POLICY.md` |

## Comparison

| Dimension | DuckDB (`duckdb/duckdb`) | AxionDB today |
| --- | --- | --- |
| Primary workload | In-process OLAP/analytical database: high-throughput scans, joins, aggregations, windows, complex SQL, columnar compression, parallel vectorized execution, spill-to-disk/out-of-core analytics. | Custom SQL/OLTP-ish engine with joins/subqueries/CTEs/windows/cost planner over row store/LSM; recipes: deterministic storage/consensus/sharding, PGWire security, local-first sync/E2EE, columnar/Arrow bridge; not a vectorized analytical engine. |
| Language/runtime | C++17, embedded library/process; vectorized push-based execution in columnar batches (~2048 rows), parallel pipelines/task scheduler; no separate server required, but has CLI and Quack HTTP instance-to-instance server/attach. | Rust, `std`-only kernel crates, row-at-a-time AST interpreter/executor, thread-per-connection PGWire/group committer, background maintenance; optional external `axion-arrow`/DataFusion bridge. |
| SQL dialect/types | Rich SQL: arbitrary/nested correlated subqueries, window functions, collations, complex types (ARRAY/STRUCT/MAP), friendly SQL extensions; broad scalar/aggregate/table/window/pragma functions; binder/parser/planner/optimizer pipeline with rule+cost-based optimizer, predicate pushdown, expression rewriting, join ordering, statistics. | SQL subset: CRUD, basic joins, correlated/uncorrelated subqueries, CTEs, windows, cost planner with persisted row stats/PK+secondary range scans; scalar types only Int/Float/Bool/Text/Blob; no complex types/arrays/structs/maps, collations, recursive SQL/views/triggers/generated columns, broad function library; optimizer much smaller (no join ordering/statistics framework). |
| Execution | Push-based vectorized physical operators, parallel pipelines/multi-threading, hash joins/aggregations, spilling/out-of-core via temp dir and memory limits, execution time limits, vector iterators/writers; compression-aware scans. | Row-at-a-time interpret/execute in `axion-schema`, single-threaded query execution under engine lock; LSM scans/joins materialized; no vectorized SQL execution, parallel query pipelines, spill-to-disk joins/aggregates, or memory limit operator. |
| Storage/transactions | Single-file columnar block storage with compression, buffer manager, WAL/checkpoints, ACID MVCC transactions (`transaction_manager`, undo buffer, commit/rollback), catalog/schemas; persistence/backward compatibility/encryption tests. | WAL + LSM/RowsStore + MVCC/PITR/snapshots, deterministic SimEnv/OsEnv HAL, encryption at rest, Raft replication/multi-Raft sharding/2PC; no columnar compressed SQL table storage engine, no SQL transactions/savepoints, no single-file embedded DB format with DuckDB breadth. |
| Data/file I/O | Reads/writes CSV, Parquet, JSON, Excel, directly from local path or S3/HTTP/Azure/GCS in `FROM 'file'`; open lakehouse formats DuckLake/Iceberg/Delta; attaches to Postgres/MySQL/SQLite; Quack HTTP server/connect between DuckDB instances. | No CSV/Parquet/JSON/Excel table functions or remote object-store scanners in SQL; optional `axion-arrow` feature can export tables to DataFusion SessionContext; no lakehouse formats, external DB attach, or instance-to-instance SQL protocol (has PGWire server/client and sync HTTP/WS/SSE). |
| Extensions | Core/in-tree/out-of-tree extension framework: statically linked or dynamically loadable signed extensions, runtime `INSTALL`/`LOAD`, CMake/vcpkg extension build config, extension template; extensions add formats, connectors, functions, types. | No extension loading framework, no dynamic extension ABI, no SQL extension install/load; compile-time feature crates (`axion-arrow` features, `axion-sync-ffi`, etc.). |
| Analytical/columnar features | Native columnar execution, vectorized filters/aggregations, compression, parallel scans, Parquet/Arrow integration, ADBC tests, Arrow API tests, benchmark suite (TPC-H/TPC-DS/ClickBench/IMDB/JSON/Parquet/ingestion/micro/etc.). | `axion-columnar` Arrow-layout buffers/NullBitmap/`ColumnBatch`/`.axcol` segments/filter/group-by, optional Arrow/DataFusion bridge; not integrated into SQL execution planner/vectorized SQL engine; limited benchmark suite. |
| Client/ecosystem | CLI, Python (pandas integration), R, Java, Rust, Go, Wasm, many more clients, C/C++ APIs, ADBC; docs/dev/testing guides; `ai_policy`, sanitizer/static-analysis tooling, huge test corpus and benchmark corpus. | PGWire server/client, TS sync client package, C/WASM FFI, NAPI feature, Rust crates, examples; no Python/R/Java/Go/Rust/JS SQL client bindings, no C/C++ SQL API, no Wasm SQL engine client, smaller docs/benchmark corpus. |
| Security/ops/replication | Mostly embedded analytics security model (secrets/extensions/TLS in remote scanners, encryption tests); no first-party distributed consensus/sharding/cluster replication, RBAC/RLS/audit suite like ours. | SCRAM/TLS/RBAC/RLS/audit, deterministic metrics/Prometheus/HTTP exporter, Raft/multi-Raft sharding/2PC, grid-like deterministic DST, E2EE sync/blind indexes/Paillier. |
| Testing | sqllogictest `.test` corpus, C++ unittests, test configs (optimizer disabled, warnings-as-errors, storage/reload, warnings), fuzzer/ossfuzz, parallel CSV, ADBC, backward compatibility, sanitizer/debug/debug+assert builds, extensive CI matrix. | DST/fuzz/Kani/pinned wire/query oracle/crash matrix, schema/PGWire/sync tests, examples; no DuckDB-scale SQL sqllogictest corpus, benchmark matrix, or sanitizer/build matrix. |

## What DuckDB has that AxionDB does not

1. **Vectorized columnar analytical execution**
   - Push-based vectorized operator pipelines (batches ~2048 rows), parallel pipelines/task scheduler, hash joins/aggregations/windows, spilling/out-of-core execution, memory/time limits.
   - Columnar compressed block storage, buffer manager, checkpoint/WAL integration for analytics.

2. **Rich SQL and type system**
   - Complex/nested types (`ARRAY`, `STRUCT`, `MAP`), arbitrary/nested correlated subqueries, broad windows/collations/aggregates/table functions/pragmas, friendly SQL extensions.
   - Full binder/planner/optimizer pipeline with rule + cost-based optimizations, join ordering, statistics, predicate pushdown, expression rewriting.

3. **External data and lakehouse I/O**
   - First-class CSV/Parquet/JSON/Excel SQL scanners from local/S3/HTTP/Azure/GCS; DuckLake/Iceberg/Delta lakehouse formats; attach Postgres/MySQL/SQLite; Quack instance-to-instance HTTP protocol.

4. **Extension ecosystem**
   - Static/linkable/dynamic signed extension loading at runtime, in-tree/out-of-tree extension build system, extension template, vcpkg support, core extensions (parquet/json/icu/tpch/tpcds/delta/etc.).

5. **Clients, docs, tests/benchmarks**
   - Many language clients (Python/R/Java/Rust/Go/Wasm/etc.), pandas integration, C/C++ APIs, ADBC; huge `.test` corpus, configs for optimizer/storage/format verification, fuzzers, benchmark suites (TPC-H/TPC-DS/ClickBench/IMDB/...).

## What AxionDB has that DuckDB does not

- Rust deterministic HAL/`SimEnv`/`SimNetwork` fault-injection DST, Kani proofs, zero-dependency kernel.
- Built-in Raft consensus, multi-Raft sharding, durable cross-shard 2PC (sync + storage), and deterministic crash/partition replication testing.
- PGWire SCRAM/TLS/RBAC/RLS/audit logs, structured metrics/Prometheus/HTTP exporter.
- Client-local-first sync (`axion-sync`) with query-driven CVR subscriptions, `AccessLost`, serializable read proofs/retry storage, schema catalogue/lenses, maintained views/aggregates, shared groups, TTL/eviction, field-level E2EE/blind indexes/Paillier aggregates.
- Multi-transport edge server (HTTP/chunked/WS/SSE/relay), TS client/browser example, C/WASM FFI + NAPI, multi-authority sync sharding.
- Richer transaction/storage durability primitives aimed at OLTP/local-first (LSM/RowStore/MVCC/PITR/encrypted env), whereas DuckDB is primarily embedded analytical.

## Suggested roadmap if using DuckDB as reference

### P0 — Vectorized analytical execution core
- Add columnar vectorized execution path in SQL engine: typed `Vector`/selection/validity batches (e.g., 1024–2048 rows), push-based operators (scan/filter/project/hash join/aggregate/sort/window), and parallel pipeline scheduler.
- Integrate `axion-columnar` `ColumnBatch` `.axcol` storage with SQL table scans/aggregations, compression and stats; expose `EXPLAIN ANALYZE`/metrics.
- Add memory limits, temp-dir spilling for hash joins/aggregations/sorts, and query cancellation/time limits.

### P1 — SQL/type/optimizer depth
- Complex types (ARRAY/STRUCT/MAP), broader windows/aggregates/scalar/table functions, collations, recursive SQL/views/triggers/generated columns, friendly SQL clauses.
- Optimizer framework with statistics, cost-based join ordering, predicate pushdown, expression rewriting, subquery decorrelation; extend planner for arbitrary nested/correlated queries.

### P2 — Data I/O and extension model
- Native CSV/Parquet/JSON/Excel table functions and remote/object-store VFS readers; optional lakehouse formats (Iceberg/Delta/DuckLake-style snapshots) building on our Arrow/DataFusion bridge initially.
- Extension trait/API and optional dynamically loadable extension crate boundary; feature-gated built-in extensions for formats/functions; external DB attach via PGWire/HTTP adapters.

### P3 — Clients, testing, benchmark ecosystem
- Add client bindings/APIs beyond PGWire/FFI (C/C++/Python/Go/Java/Rust SQL APIs as appropriate) and ADBC/Arrow integration.
- Add SQL logic test corpus (`.sqllogictest`), optimizer/storage/format config matrices, more fuzzers/sanitizers, and benchmark suites (TPC-H/TPC-DS/ClickBench/JSON/Parquet/ingestion/micro) to compare against DuckDB.
- Add `EXPLAIN ANALYZE`, profiling/IO metrics, and operator memory metrics like DuckDB observability.

### Keep (do not regress)
- Deterministic Rust kernel/DST, Raft/multi-shard 2PC, PGWire security/RLS/audit, local-first sync/E2EE, zero-dependency core, transactional durability and edge ecosystem.

---

# Qdrant vs AxionDB Gap Analysis & Backlog

> Source: read-only inspection of the Qdrant checkout at `inspo/qdrant` in this
> repository (`/home/eva/Documents/code/axiondb/inspo/qdrant`), version `1.21.0`
> (`inspo/qdrant/Cargo.toml`). References below are relative to the repository
> root. No Qdrant source was modified.

## Summary

Qdrant is a production Rust **vector similarity search engine and vector
database** built around points (vectors + JSON payload). It supports dense,
sparse, and multivector search; HNSW/plain/sparse indexes with SIMD and
optional GPU index construction; payload filtering with rich typed/JSON/geo/
fulltext field indexes; quantization; hybrid search/fusion; faceting,
recommendation, discovery, MMR/relevance feedback; sharding/replication and
resharding with Raft consensus; WAL, snapshots, io_uring async I/O; REST +
gRPC + OpenAPI + Web UI; RBAC/API keys/audit/metrics; and Qdrant Edge, an
embeddable single-shard variant with Rust/Python/FFI APIs.

AxionDB currently has no vector/search-specific engine: no vector types or
HNSW/sparse index, no similarity/distance queries, no payload JSON/geo/text
filter indexes, no quantization, no hybrid fusion/faceting/recommendation
APIs, no server-side embedding inference, no gRPC/OpenAPI/Web UI, and no
collection/shard snapshot-transfer/reshard controls (though it has strong
storage DST, Raft/sharding/2PC, SQL, PGWire security, and local-first E2EE
sync). Qdrant is both a feature-gap comparison and a possible design template
for an optional vector/search module.

## Source references (Qdrant)

| Topic | Reference paths |
| --- | --- |
| Product overview, features, clients, Edge | `inspo/qdrant/README.md` |
| Code map/maintenance rules | `inspo/qdrant/CLAUDE.md` |
| Workspace features/config | `inspo/qdrant/Cargo.toml`, `config/config.yaml`, `config/development.yaml`, `config/production.yaml` |
| Server entry / settings / consensus loop | `inspo/qdrant/src/main.rs`, `src/settings.rs`, `src/consensus.rs`, `src/startup.rs`, `src/snapshots.rs`, `src/segment_inspector.rs`, `src/wal_inspector.rs`, `src/wal_pop.rs`, `src/remote_indexing.rs` |
| REST API handlers | `inspo/qdrant/src/actix/api/` (collections, points, search/query, snapshots, shards, cluster, service, etc.) |
| gRPC API handlers | `inspo/qdrant/src/tonic/`; proto in `lib/api/src/grpc/proto/` |
| OpenAPI schema and generator | `inspo/qdrant/openapi/` (`*.ytt.yaml`, `schemas/`), `src/schema_generator.rs`, `tools/generate_openapi_models.sh` |
| Cluster-wide storage/TOC | `inspo/qdrant/lib/storage/src/` — `content_manager/toc/`, `content_manager/consensus/`, `content_manager/consensus_manager/`, `content_manager/snapshots/`, `dispatcher.rs`, `rbac/`, `audit.rs`, `audit_reader.rs`, `quota.rs` |
| Collection/sharding/replication | `inspo/qdrant/lib/collection/src/` — `hash_ring.rs`, `shards/shard_holder/`, `shards/replica_set/`, `shards/transfer/`, `wal_delta.rs`, `operations/`, `grouping/`, `lookup/`, `recommendations.rs`, `discovery.rs`; `lib/collection/README.md` |
| Shard/local segment lifecycle | `inspo/qdrant/lib/shard/src/` — `segment_holder/`, `optimizers/` (merge/indexing/vacuum/config mismatch), `proxy_segment/`, `query/`, `wal.rs` |
| Segment/index/vector engine | `inspo/qdrant/lib/segment/src/` — `types.rs`, `entry/`, `segment_constructor/`, `spaces/` (distance metrics + SIMD), `data_types/`, `id_tracker/`, `payload_storage/`, `json_path/`, `index/hnsw_index/` (graph layers, GPU, pipnn, remote/streaming), `index/plain_vector_index/`, `index/sparse_index/`, `index/query_optimization/` (filter planning), `index/field_index/` (numeric, map/prefix, fulltext, geo, bool, null, nested) |
| Quantization | `inspo/qdrant/lib/quantization/src/` — `encoded_vectors_u8.rs`, `encoded_vectors_binary.rs`, `encoded_vectors_pq.rs`, `encoded_vectors_tq.rs`, `turboquant/`, `kmeans.rs`, `benches/` |
| Sparse vectors / BM25 / posting lists | `inspo/qdrant/lib/sparse/`, `lib/bm25/`, `lib/posting_list/` |
| WAL / storage / blobstore / IO | `inspo/qdrant/lib/wal/`, `lib/storage/`, `lib/blobstore/`, `lib/trififo/`, `lib/uio-grpc-client/`, `lib/common/io_bridge*` |
| GPU / inference / remote indexing | `inspo/qdrant/lib/gpu/`, `lib/inference/`, `src/remote_indexing.rs`, `lib/segment/src/index/hnsw_index/remote/`, `lib/segment/src/index/hnsw_index/gpu/` |
| Edge/serverless embeddable shard | `inspo/qdrant/lib/edge/` — `src/`, `ffi/`, `python/`, `publish/`, `README.md` |
| Inference/custom APIs | `inspo/qdrant/lib/inference/`, `lib/api/` |
| Consensus/cluster tests | `inspo/qdrant/tests/consensus_tests/` — `test_resharding*.py`, `test_collection_shard_transfer.py`, `test_partial_snapshot.py`, `test_recovery_mode.py`, `test_read_consistency.py`, `auth_tests/` (JWT access/audit/telemetry), `docker-compose.yaml` |
| API/e2e/integration tests | `inspo/qdrant/tests/` — `integration-tests.sh`, `basic_*_test.sh`, `grpc_consistency_check.sh`, `openapi_consistency_check.sh`, `removes_test.sh`, `shard-snapshot-api-tests.sh`; `tests/e2e_tests/`, `tests/openapi/`, `tests/manual/` |
| Development/bench/CI tooling | `inspo/qdrant/docs/DEVELOPMENT.md`, `docs/CONTRIBUTING.md`, `.github/review-rules.md`, `.config/nextest.toml`, `tools/`, `.github/workflows/`, `docs/roadmap/` |

## Comparison

| Dimension | Qdrant (`inspo/qdrant`) | AxionDB today |
| --- | --- | --- |
| Primary model | Specialized vector database: collections of points with named dense/sparse/multivector embeddings + JSON payload; similarity search with filtering/fusion/recommendation/grouping; client-server REST/gRPC and embeddable Edge shard. | General-purpose SQL/row/LSM transactional DB with deterministic HAL, Raft/sharding/2PC, PGWire SQL/security, local-first sync/E2EE, columnar/Arrow bridge; no vector/point/collection model, no similarity search engine. |
| Vector search/indexing | HNSW approximate nearest-neighbor index with graph layers, incremental indexing, SIMD distance metrics (cosine/dot/euclid/manhattan etc.), plain/brute-force vector index, sparse vector index, multivector/late-interaction, GPU HNSW construction, remote index streaming, search params/EF/HNSW heuristics, rescoring. | No vector column type, no distance/similarity functions, no HNSW/ANN/sparse indexes or SIMD distance kernels, no vector search API; `axion-columnar`/Arrow are analytical column buffers only. |
| Sparse / text / hybrid | Sparse vectors, BM25 library, posting lists, full-text payload indexes/tokenizers/stemmers/stopwords/phrases, hybrid multi-vector queries with RRF/DBSF score fusion, score boosting, MMR, relevance feedback. | SQL `LIKE`/equality filters only, no fulltext index/BM25/sparse vectors/hybrid fusion or search scoring/re-ranking. |
| Payload filtering & indexes | Arbitrary JSON payloads with rich conditions (`must`/`should`/`must_not`), nested fields/arrays, keyword/prefix, numeric range, geo-location, fulltext, bool/null/nested field indexes; filter-aware query planning (`index/query_optimization`) and payload storage. | Typed SQL columns with PK/secondary equality+range indexes; no arbitrary JSON payload model, nested/array/geo/fulltext payload indexes, or search filter planner; no `JSON` type/functions. |
| Quantization / memory/disk | Multiple quantization encodings (`u8`/scalar, binary, product quantization, turboquant), k-means training, on-disk/RAM placement controls, rescoring, quantization benches/tests; blobstore/remote storage and async io_uring I/O. | No vector quantization, on-disk vector index, SIMD vector kernels, or vector-specific memory/disk tuning; storage is WAL/LSM/RowStore with encryption, `O_DIRECT`, io_uring and background compaction. |
| Distributed cluster | Raft consensus for cluster metadata/operations (`raft-rs`/gRPC p2p), collections sharded via consistent hash ring, per-shard replica sets, replication/read consistency, shard transfers, resharding/resharding abort/replay, partial/collection shard snapshots, recovery/downscale/peer proxy/listener nodes, quota/tenant isolation tests. | Raft (custom durable single-threaded) + multi-Raft table sharding + cross-shard 2PC, deterministic `SimEnv`/`SimNetwork` DST with partitions/crashes; no live collection resharding/shard transfer/snapshot-restore cluster APIs, no read-consistency/replica-proxy or Qdrant-style shard transfer protocol; PGWire group commit + sync multi-authority 2PC. |
| Transactions / updates | Point upsert/delete/update operations with WAL acknowledgement, payload updates, batch updates, update workers/optimizers with proxy segments; vector search is not general SQL/MVCC. | RowStore MVCC/PITR/WriteBatch atomicity, SQL auto-commit/group commit, Raft/sharding 2PC, sync serializable proofs; no SQL interactive transactions/savepoints, but stronger transactional storage/MVCC story than a vector-only engine. |
| APIs / clients / UI | REST/OpenAPI 3 + gRPC interfaces, official Go/Rust/JS/Python/.NET/Java clients + community clients, Web UI, OpenAPI consistency checks; Qdrant Edge embedded Rust/Python/FFI. | PGWire v3 simple/extended, HTTP sync server/chunked/WebSocket/SSE, HTTP relay, TS client package/browser example, C/WASM FFI + NAPI; no REST/gRPC/OpenAPI collection API, no Web UI, no Python/Go/JS/Java/.NET vector clients, no embeddable Edge-style shard package (Rust sync replica exists, not vector shard). |
| Security/observability | API keys/JWT RBAC (collection/action access), audit logging/reader, Prometheus metrics/telemetry, request metrics/whitelists, per-collection metrics, OpenTelemetry/tracing, quotas, TLS. | PGWire SCRAM/TLS/RBAC/RLS/audit, structured JSON/Prometheus/snapshot/HTTP metrics, sync RLS claims, E2EE/blind indexes/Paillier, encrypted storage; comparable security depth for SQL/sync, but no vector DB-specific API-key/JWT collection action model or per-collection vector metrics/telemetry. |
| Testing/reliability | Rust unit/integration tests, nextest, OpenAPI consistency, gRPC consistency, Python consensus cluster tests (resharding, transfers, snapshots, recovery, auth/JWT/audit), chaos-testing feature, basic/integration shell tests, benchmarks/quantization benches. | Strong deterministic Rust DST/fuzzing/Kani/pinned wire/query oracle/crash matrix, workspace tests, examples; no Qdrant-scale cluster chaos/resharding/API consistency test matrix or vector benchmarks. |
| Edge/serverless | `lib/edge` embeddable single-shard engine with Rust crate, Python package, C FFI, snapshot restore, server synchronization, serverless features. | `axion-sync` client replicas/TS/FFI/NAPI for general row sync; no embeddable vector shard or vector-specific offline/serverless API. |

## What Qdrant has that AxionDB does not

1. **Vector search engine**
   - Dense/sparse/multivector types and distance/similarity functions.
   - HNSW/plain/sparse/GPU/remote vector indexes, incremental indexing, SIMD kernels, rescoring, search parameters/heuristics.
   - Quantization encodings (u8/scalar, binary, product, turboquant) and vector memory/on-disk controls.
   - BM25/fulltext/sparse vectors, hybrid search with RRF/DBSF, MMR/relevance feedback.

2. **Payload search and filtering**
   - Arbitrary JSON payloads with nested/array/geo/numeric/fulltext/bool/null indexes and rich `must`/`should`/`must_not` filtering.
   - Filter-aware query planning, facet/group/lookup/recommendation/discovery queries.

3. **Cluster lifecycle and snapshots**
   - Collection shard hash ring, replica sets, read consistency, shard transfer, live resharding with abort/replay/crash convergence, partial/collection/shard snapshots, recovery/downscale/peer proxy/listener nodes, quotas/multitenancy.

4. **API/product surface**
   - REST/OpenAPI + gRPC APIs with consistency checks, official clients across languages, Web UI, server-side embedding inference, GPU indexing, remote index streaming, Qdrant Edge embeddable shard (Rust/Python/FFI), API-key/JWT RBAC/audit.

## What AxionDB has that Qdrant does not

- General-purpose SQL engine/planner/joins/subqueries/CTEs/windows and SQL PGWire server, RBAC/RLS/audit.
- Deterministic `Environment`/`SimEnv`/`SimNetwork` DST with fault injection, Kani proofs, zero-dependency kernel.
- Built-in Raft/multi-Raft table sharding/cross-shard 2PC; deterministic crash/partition testing.
- Local-first sync with query-driven CVR subscriptions, `AccessLost`, serializable read proofs/retry, schema catalogue/lenses, maintained views/aggregates, shared groups, TTL/eviction, E2EE/blind indexes/Paillier, multi-authority 2PC.
- Columnar `.axcol`, optional Arrow/DataFusion bridge, `.axion` schema codegen; multi-transport edge server/relay/TS/FFI/NAPI.
- MVCC/PITR/RowStore/LSM transactional storage with encrypted env/O_DIRECT/background compaction, not a vector-only store.

## Suggested roadmap if using Qdrant as reference

### P0 — Optional vector/search module
- Add vector type/column and distance metrics (cosine/dot/L2) with SIMD kernels and vector similarity SQL functions; optional dense/sparse/multivector representation.
- Build a segment-level HNSW index (incremental graph layers, EF/search params, rescoring) + plain brute-force index for exact search; add quantization (scalar/binary/PQ) and on-disk memory controls.
- Support sparse vectors + BM25/fulltext indexing and hybrid score fusion (RRF/DBSF) with payload filters.

### P1 — Payload search and query API
- Add JSON payload/column type with nested/array/geo/range/keyword/fulltext indexes and filter planner (`must`/`should`/`must_not`).
- Add faceting/grouping, recommendation/discovery, MMR/relevance feedback, and vector query API (REST/gRPC or PGWire extension + Rust/TS/Python clients).
- Add server-side embedding inference adapters behind an optional edge crate and remote/GPU index construction hooks.

### P2 — Cluster lifecycle/snapshots
- Import Qdrant-style shard transfer/resharding/replica-set/read-consistency/partial-snapshot patterns into our Raft/multi-Raft storage/sync stack; build on existing WAL/snapshot/DST.
- Add collection/shard snapshot APIs, recovery/downscale/proxy/listener nodes, quotas/multitenancy and per-collection metrics.
- Add embeddable vector shard/edge variant (Rust/Python/FFI) aligned with our sync client libraries.

### P3 — Ecosystem/testing/benchmarks
- Add REST/OpenAPI + gRPC API surface and consistency checks, Web UI/observability, official language clients; benchmark suites for ANN/quantization/hybrid search; cluster chaos tests (resharding/recovery/auth/JWT/audit) in Rust DST plus container tests.
- Maintain backward compatibility/migration rules from roadmap; add vector-specific fuzz/property tests.

### Keep (do not regress)
- Deterministic Rust kernel/DST, Raft/sharding/2PC, SQL/PGWire/security/RLS/audit, E2EE/sync/declarative commits, columnar/Arrow/codegen, zero-dependency core.

---

# ScyllaDB vs AxionDB Gap Analysis & Backlog

> Source: read-only inspection of the ScyllaDB checkout at `inspo/scylladb`
> in this repository (`/home/eva/Documents/code/axiondb/inspo/scylladb`).
> References below are relative to the repository root. No ScyllaDB source was
> modified. ScyllaDB is a large C++23/Seastar codebase; this is a first-pass
> architecture and feature comparison.

## Summary

ScyllaDB is a high-performance **distributed wide-column NoSQL database**,
API-compatible with Apache Cassandra (CQL) and Amazon DynamoDB (Alternator).
Its core architecture is shared-nothing, shard-per-core (Seastar), with a
log-structured merge (LSM) storage engine, commitlog, compaction strategies,
Raft and Paxos for cluster metadata/LWT, gossip/failure detection, hinted
handoff, repair, streaming, tablets token management, multi-DC/rack topology,
and rich operational/enterprise features: CDC, materialized views, secondary
indexes, fulltext/pattern/vector search, counters, TTL, service levels/QoS,
workload prioritization, audit/authorization/encryption/LDAP, backup/restore,
REST API/Swagger UI, nodetool, and large test suites.

AxionDB has overlapping primitives in Rust: WAL/LSM storage, MVCC/PITR,
Raft/multi-Raft sharding/2PC, deterministic DST/Kani, SQL/PGWire security/RLS/
audit, local-first sync/E2EE, columnar/Arrow/codegen. ScyllaDB is far ahead in
**wide-column data model, distributed cluster lifecycle/anti-entropy, LSM
compaction/operational breadth, CQL/DynamoDB compatibility, CDC, vector/
fulltext/pattern search, QoS/service levels, and sustained performance
engineering with Seastar**.

## Source references (ScyllaDB)

| Topic | Reference paths |
| --- | --- |
| Product overview, APIs, build/test entry | `inspo/scylladb/README.md`, `HACKING.md`, `AGENTS.md`, `.github/copilot-instructions.md`, `.github/instructions/` |
| Architecture docs | `inspo/scylladb/docs/architecture/` — `index.rst`, `ringarchitecture/`, `compaction/compaction-strategies.rst`, `anti-entropy/` (read repair, hinted handoff), `tablets.rst`, `raft.rst`, `sstable/index.rst`, `architecture-fault-tolerance.rst` |
| CQL docs/types/consistency | `inspo/scylladb/docs/cql/` — `types.rst`, `consistency.rst`, `ddl.rst`, `dml/`, `secondary-indexes.rst`, `mv.rst`, `time-to-live.rst`, `service-levels.rst`, `guardrails.rst`, `json.rst`, `wasm.rst`, `cql-extensions.md` |
| Feature docs | `inspo/scylladb/docs/features/` — `cdc/`, `vector-search.rst`, `fulltext-search.rst`, `pattern-search.rst`, `materialized-views.rst`, `secondary-indexes.rst`, `local-secondary-indexes.rst`, `lwt.rst`, `counters.rst`, `incremental-repair.rst`, `automatic-repair.rst`, `backup-and-restore.rst`, `workload-prioritization.rst`, `workload-attributes.rst` |
| Alternator (DynamoDB API) | `inspo/scylladb/docs/alternator/`, `inspo/scylladb/alternator/` (`executor*.cc`, `conditions.cc`, `expressions.g/.cc`, `streams.cc`, `ttl.cc`, `auth.cc`, `import.cc`, `export.cc`, `serialization.cc`) |
| Seastar/shard-per-core core | `inspo/scylladb/seastar/` (submodule), `conf/`, `utils/`, `service/`, `replica/`, `locator/` |
| CQL parser/query layer | `inspo/scylladb/cql3/` (`parser/`, `statements/`, `expr/`, `restrictions/`, `selection/`, `functions/`), `query/`, `types/`, `transport/`, `schema/` |
| Cluster topology/replication | `inspo/scylladb/locator/`, `dht/` (ring/tokens/tablets), `gms/` (gossip, failure detector), `replica/`, `service/` (`paxos/`, `raft/`, `direct_failure_detector/`, `strong_consistency/`, `qos/`, `pager/`), `node_ops/`, `streaming/`, `repair/` |
| Raft / Paxos / LWT | `inspo/scylladb/raft/`, `service/raft/`, `service/paxos/`, `idl/strong_consistency/`, `docs/features/lwt.rst`, `docs/architecture/raft.rst` |
| LSM/SSTables/compaction/commitlog | `inspo/scylladb/sstables/` (`mx/`, `kl/`, `trie/`), `compaction/`, `db/commitlog/`, `db/hints/`, `db/snapshot/`, `db/view/`, `db/marshal/`, `db/functions/`, `readers/`, `mutation/` |
| Secondary/vector/fulltext/pattern index | `inspo/scylladb/index/`, `inspo/scylladb/vector_search/`, `docs/features/vector-search.rst`, `fulltext-search.rst`, `pattern-search.rst` |
| CDC | `inspo/scylladb/cdc/`, `docs/features/cdc/` (`cdc-stream-changes.rst`, `cdc-preimages.rst`, `cdc-log-table.rst`, `cdc-consistency.rst`) |
| Materialized views/counters/TTL/JSON/UDF | `inspo/scylladb/db/view/`, `cql3/`, `lang/` (WASM/UDF), `docs/features/materialized-views.rst`, `counters.rst`, `docs/cql/time-to-live.rst`, `json.rst`, `wasm.rst` |
| REST API / Swagger / REST tests | `inspo/scylladb/api/` (`api.cc`, `api-doc/`, `swagger-ui/`), `docs/dev/rest_api.md` (or api docs), `test/rest_api/` |
| Auth/audit/security/encryption/enterprise | `inspo/scylladb/auth/` (roles/permissions), `audit/`, `ent/encryption/`, `ent/ldap/`, `keys/`, `conf/` |
| Testing | `inspo/scylladb/test/` — `boost/`, `unit/`, `cql/`, `cqlpy/`, `alternator/`, `cluster/`, `raft/`, `repair/`, `nodetool/`, `rest_api/`, `vector_search/`, `ldap/`, `perf/`, `dist_test/`, `pylib/`, `manual/`, `tools/`, `resource/`; `docs/dev/testing.md`, `test.py` |
| Build/packaging/ops tooling | `CMakeLists.txt`, `configure.py`, `tools/`, `dist/`, `docker/`/`dist/docker`, `scripts/`, `pgo/`, `reloc/`, `swagger-ui/` |

## Comparison

| Dimension | ScyllaDB (`inspo/scylladb`) | AxionDB today |
| --- | --- | --- |
| Data model / API | Wide-column NoSQL, Cassandra CQL-compatible (partition/clustering keys, collections, UDTs, static columns, counters, TTL, JSON, LWT) plus DynamoDB-compatible Alternator HTTP API; no joins | Relational SQL tables/rows with primary/secondary indexes, custom SQL subset (joins/subqueries/CTEs/windows); no CQL/DynamoDB API, no wide-column partition/clustering model, collections/UDTs/static columns/counters/TTL/JSON. |
| Runtime architecture | Shared-nothing, shard-per-core on Seastar (C++23), thread-per-core, zero-copy/async I/O, CPU/IO schedulers, jemalloc/allocator tuning, PGO, multi-core scale-out; separate cluster nodes. | Rust `std`-only kernel crates + threads/mutex PGWire/group commit; deterministic single-threaded simulation/HAL with `OsEnv` io_uring/O_DIRECT; no shard-per-core/Seastar-style runtime or thread-per-core per-connection throughput model, though HAL has async traits/io_uring. |
| Storage/LSM | LSM SSTables with multiple formats/versions, commitlog, compaction strategies (size-tiered, leveled, time-window, incremental, etc.), Bloom filters, compression, row cache/cache, hints/commitlog replay, scrub/repair, snapshots, incremental backup/restore. | WAL + `LsmStore` memtable + multi-level SSTables/Bloom filters/tombstones, simple threshold compaction, background maintenance, cold RowStore/PITR/snapshots, encrypted env, O_DIRECT/io_uring. Lacks Scylla's strategy breadth, commitlog/hinted-handoff/repair/scrub/streaming/shard-level cache/compaction tuning. |
| Distributed cluster | Peer-to-peer shared-nothing cluster: partitioners/token ring, tablets token/load management, multi-DC/rack snitches, configurable replication factors, consistency levels, read repair, hinted handoff, anti-entropy/incremental repair, streaming/bootstrap/decommission/removenode, Raft group0/topology/schema, Paxos LWT, failure detector/gossip, materialized view topology. | Built-in Raft (durable single-threaded) + multi-Raft table sharding + cross-shard 2PC, deterministic `SimEnv`/`SimNetwork` crash/partition DST. Lacks token ring/tablets/load-balancing, read repair/hinted handoff/repair/streaming, consistency-level/quorum read/write semantics, LWT/Paxos, multi-DC/rack awareness, cluster ops/bootstrap/decommission. |
| Query features | CQL query language (no joins), secondary indexes (local/global), materialized views, counters, TTL, LWT compare-and-set, JSON, UDF/UDA (Lua/WASM), vector search (ANN), fulltext search, pattern search, guardrails. | SQL subset with joins/subqueries/CTEs/windows/cost planner/equality+range indexes, sync query shapes/includes/aggregates/maintained views; no SQL MV/secondary index variants/counters/TTL/LWT/UDF/WASM/vector/fulltext/pattern search. |
| CDC / streaming | Native CDC log tables, preimages/postimages, CDC streams with consistency/ordering, Alternator Streams, backup/restore, repair streaming. | No CDC log/stream; sync query row updates/`AccessLost` are protocol-level, storage has WAL but no CDC consumer/log schema. |
| Auth/security/enterprise | RBAC roles/permissions (`auth/`), audit logging, TLS, encryption at rest (enterprise `ent/encryption`), LDAP, KMIP/KMS integrations, service levels/quota isolation, workload prioritization/attributes. | PGWire SCRAM/TLS/RBAC/RLS/audit logs, encrypted env with XChaCha20-Poly1305, E2EE sync/blind indexes/Paillier, deterministic metrics/Prometheus/HTTP; no CQL RBAC/LDAP/KMS integration/service-level QoS/workload prioritization/quotas. |
| Ops / APIs / observability | REST API + Swagger/OpenAPI, nodetool, cqlsh, metrics/Prometheus, tracing, tables/tablets ops, backup/restore, diagnostics/error injection, pgo, packaging/docker, extensive docs/training. | PGWire server/client, HTTP/chunked/WS/SSE sync server, relay, TS client, FFI/NAPI, metrics JSON/Prometheus/HTTP, CLI sim/bench/serve; no REST/OpenAPI admin API, nodetool-equivalent ops suite, cqlsh, cluster management UI, backup/restore CLI, or CQL/DynamoDB protocol. |
| Testing/performance | Large C++/Python test matrix: boost/unit/cql/cqlpy/alternator/cluster/raft/repair/nodetool/rest_api/vector_search/ldap/perf/dist_test, error injection, manual tests, PGO/perf infrastructure. | Deterministic Rust DST/fuzz/Kani/pinned wire/query oracle/crash matrix, workspace tests/examples; much smaller cluster/ops/API test matrix and no Scylla-style performance benchmark/PGO ecosystem. |

## What ScyllaDB has that AxionDB does not

1. **Wide-column data model and protocol compatibility**
   - Cassandra CQL protocol/types: partition/clustering keys, collections (list/set/map/tuple/UDT), static columns, counters, TTL, JSON, LWT/Paxos CAS.
   - Amazon DynamoDB-compatible Alternator API (conditions, expressions, streams, TTL, auth, import/export).
   - Local/global secondary indexes, materialized views, guardrails, service levels/quotas.

2. **Distributed cluster/anti-entropy depth**
   - Token ring/tablets, multi-DC/rack topology, consistency levels, timeouts/read-repair, hinted handoff, incremental/full repair, streaming/bootstrap/decommission/removenode, gossip/failure detector, Raft group0/topology/schema, Paxos LWT, cluster ops/metrics.

3. **LSM/storage/compaction/CDC**
   - Multiple SSTable formats/versions, commitlog, size-tiered/leveled/time-window/incremental compaction, Bloom filters, compression, cache tiers, scrub, snapshots, backup/restore, incremental repair, CDC log tables/preimages/streams.

4. **Search and analytics features**
   - Vector search/ANN, fulltext search, pattern search, UDF/UDA via Lua/WASM, JSON support.

5. **Runtime/performance/ops ecosystem**
   - Shared-nothing shard-per-core Seastar runtime, zero-copy, CPU/IO scheduling, PGO, benchmark/perf test suites, multiplatform packaging/docker, REST/OpenAPI/Swagger, cqlsh/nodetool, extensive docs/training.

## What AxionDB has that ScyllaDB does not

- Relational SQL engine with joins/subqueries/CTEs/windows/cost-based planner (CQL intentionally has no joins; Scylla is wide-column).
- Rust deterministic HAL/`SimEnv`/`SimNetwork` fault-injection DST, Kani proofs, zero-dependency kernel crates.
- Built-in Rust Raft/multi-Raft table sharding + cross-shard 2PC (Scylla uses Raft for metadata/group0 + Paxos for LWT; data replication uses ring/tablets/tunable consistency rather than per-row Raft).
- Client-local-first sync (`axion-sync`) with query-driven CVR subscriptions/`AccessLost`, serializable read proofs/retry, schema catalogue/lenses, maintained views/aggregates, shared groups, TTL/eviction, field-level E2EE/blind indexes/Paillier, multi-authority 2PC.
- Columnar `.axcol`, Arrow/DataFusion bridge, `.axion` codegen, multi-transport edge server (HTTP/chunked/WS/SSE/relay), TS client, C/WASM FFI/NAPI, encrypted env, deterministic simulation/verification focus.
- PGWire protocol with SCRAM/TLS/RBAC/RLS/audit + SQL local-first ergonomics; no CQL/DynamoDB ecosystem but stronger SQL query flexibility.

## Suggested roadmap if using ScyllaDB as reference

### P0 — Storage/compaction/cluster reliability gaps
- Add selectable LSM compaction strategies (size-tiered/leveled/time-window/incremental), compression/Bloom/cache tuning, scrub/check/repair tooling, and snapshot/backup restoration flows.
- Extend Raft/sharding toward dynamic membership/bootstrap/decommission/rebalance and cluster metadata/topology; add read-repair/hinted-handoff/anti-entropy equivalents and consistency-level semantics if multi-replica queries are added.
- Add durable CDC log/streams with pre/post images and ordering; expose change streams over WAL/LSM and sync protocol.

### P1 — Wide-column / compatibility surface
- Consider a wide-column schema layer (partition/clustering keys, collections/UDTs, counters, TTL, JSON, static columns) and optionally CQL/DynamoDB-compatible frontends behind separate edge crates rather than distorting SQL engine.
- Add materialized views/secondary index variants, LWT/CAS (or expose Raft/Paxos style compare-and-set), service levels/quotas/workload prioritization and API-key/RBAC extensions.
- Add vector/fulltext/pattern search modules (align with Qdrant/Turso/DuckDB backlog) with index types and query APIs.

### P2 — Ops/observability/performance
- Add REST/OpenAPI admin API, nodetool-equivalent CLI, cqlsh-like shell, swagger UI/docs, backup/restore/repair CLI, cluster metrics/tracing/dashboards.
- Explore a shard-per-core/thread-per-core runtime adapter (with Seastar-like zero-copy/io_uring scheduling) for high-throughput server mode while preserving deterministic `SimEnv`/`SimNetwork` kernel; add PGO/perf/benchmark suites and multi-node cluster/ops tests.

### Keep (do not regress)
- Deterministic Rust kernel/DST, Raft/multi-shard 2PC, SQL/PGWire/security/RLS/audit, E2EE/sync/declarative commits, columnar/Arrow/codegen, zero-dependency core.

---

# Kuzu vs AxionDB Gap Analysis & Backlog

> Source: read-only inspection of the Kuzu checkout at `inspo/kuzu` in this
> repository (`/home/eva/Documents/code/axiondb/inspo/kuzu`). References below
> are relative to the repository root. No Kuzu source was modified. Note:
> `inspo/kuzu/README.md` says KuzuDB is being archived/rebranded and prior
> releases remain usable; useful as a graph-database reference.

## Summary

Kuzu is an embedded **property graph database** with Cypher query language,
columnar disk-based storage, CSR adjacency/join indices, a vectorized and
factorized query processor, specialized graph join algorithms, multi-core
query parallelism, serializable ACID transactions, native full-text and vector
indexes, Wasm bindings, a C API, and a runtime extension ecosystem (graph
algorithms, FTS/vector, JSON, connectors like DuckDB/Postgres/SQLite/Neo4j,
lakehouse/file formats, LLM). It targets complex analytical graph workloads
(TCK/LDBC/LSQB-style tests) on very large graphs.

AxionDB is a Rust relational/SQL transactional/sync database with deterministic
DST, Raft/sharding/2PC, PGWire security, local-first sync/E2EE, and columnar/
Arrow bridge. Kuzu is a strong reference for **graph data model + Cypher,
factorized/vectorized query execution, CSR/graph algorithms, multi-core query
parallelism, serializable transactions, embedded/Wasm packaging, extensions,
and graph query benchmarks/tests**.

## Source references (Kuzu)

| Topic | Reference paths |
| --- | --- |
| Product overview/features/build/extension note | `inspo/kuzu/README.md`, `CONTRIBUTING.md`, `CMakeLists.txt`, `Makefile` |
| Parser / Cypher frontend | `inspo/kuzu/src/antlr4/`, `src/parser/` (`antlr_parser/`, `transform/`, `expression/`, `visitor/`), `src/include/parser/` |
| Binder / catalog / logical planning | `inspo/kuzu/src/binder/` (`bind/`, `bind_expression/`, `ddl/`, `expression/`, `query/`, `rewriter/`, `visitor/`), `src/catalog/` (`catalog_entry/`), `src/optimizer/`, `src/planner/` (`join_order/`, `operator/`, `plan/`) |
| Execution engine / operators | `inspo/kuzu/src/processor/` (`map/`, `operator/`, `result/`), `src/expression_evaluator/`, `src/function/` (`aggregate/`, `arithmetic/`, `array/`, `cast/`, `date/`, `gds/`, `list/`, `map/`, `path/`, `pattern/`, `string/`, `struct/`, `table/`, `timestamp/`, `union/`, `uuid/`, `utility/`) |
| Data chunks / vectors / Arrow / serializer | `inspo/kuzu/src/common/` (`data_chunk/`, `vector/`, `types/`, `arrow/`, `serializer/`, `file_system/`, `task_system/`), `src/include/common/` |
| Graph storage / CSR / local storage / buffer / WAL / compression | `inspo/kuzu/src/graph/`, `src/storage/` (`buffer_manager/`, `compression/`, `index/`, `local_storage/`, `predicate/`, `stats/`, `table/`, `wal/`), `src/transaction/` |
| Query results / main API / C API | `inspo/kuzu/src/main/` (`query_result/`), `src/c_api/`, `src/include/c_api/`, `examples/` |
| Extension framework | `inspo/kuzu/src/extension/`, `src/include/extension/`, `extension/CMakeLists.txt`, `extension/extension_config.cmake`, `scripts/setup-extension-repo.py`, `scripts/collect-extensions.py` |
| Extensions: graph/vector/FTS | `inspo/kuzu/extension/algo/` (graph algorithms/GDS), `extension/fts/`, `extension/vector/`, `extension/json/` |
| Extensions: connectors/formats/LLM | `inspo/kuzu/extension/duckdb/`, `postgres/`, `sqlite/`, `neo4j/`, `httpfs/`, `azure/`, `delta/`, `iceberg/`, `unity_catalog/`, `llm/` |
| Tests / benchmarks | `inspo/kuzu/test/` — `test_files/` (`tck/`, `ldbc/`, `lsqb/`, `shortest_path/`, `recursive_join/`, `path/`, `graph_test/`, `transaction/`, `extension/`, `copy/`, `parquet/`, `nested_types/`, `cypherlogic/`, `optimizer/`, `planner/`, `storage/`, `common/`, `function/`, `match/`, etc.), `api/`, `c_api/`, `gtest/`, `runner/`; `inspo/kuzu/benchmark/` (`benchmark_runner.py`, `serialize.cypher`), `dataset/`, `third_party/` |

## Comparison

| Dimension | Kuzu (`inspo/kuzu`) | AxionDB today |
| --- | --- | --- |
| Data model / query language | Property graph (nodes/relationships with labels/properties) + Cypher query language, path/pattern matching, recursive joins/paths, shortest path, graph algorithms (GDS). | Relational SQL tables/rows/indexes with SQL joins/subqueries/CTEs/windows/cost planner; no property graph model, no Cypher, no path/pattern matching/recursive graph algorithms. |
| Storage | Disk-based columnar storage, CSR adjacency list/join indices, buffer manager, compression, local storage, predicate/stats, WAL, serializable ACID transactions; optimized for analytical graph scans/joins. | WAL + LSM SSTables/row store, MVCC/PITR/snapshots, deterministic HAL, encrypted env/O_DIRECT/io_uring, background compaction; no columnar SQL table storage or CSR adjacency/index structures, no graph-native storage. |
| Execution | Vectorized + factorized query processor, novel/fast join algorithms, multi-core query parallelism, expression evaluators, graph-specific operators, plan optimizer/join order, result streaming. | Row-at-a-time SQL AST interpreter/executor, single-threaded query execution under engine lock, cost-based PK/index range/full scan, basic joins/subqueries/CTEs/windows; no factorized/vectorized general execution, multi-core query parallelism, or specialized worst-case-optimal/graph joins. |
| Transactions | Serializable ACID transactions (transaction/ + WAL). | RowStore MVCC/PITR/WriteBatch, SQL auto-commit/group commit, Raft/multi-shard 2PC, sync serializable read proofs; no SQL interactive serializable transaction API/savepoints. |
| Search/analytics extensions | Native FTS and vector indices; HNSW/vector/FTS extensions; graph algorithms (`algo`), LLM extension. | No graph/FTS/vector indexes native; maintained sync views/aggregates and SQL windows/joins; vector search gap shared with Qdrant/DuckDB/Turso backlog. |
| Connectors/extensions | Dynamic runtime extension loading (`INSTALL`/`LOAD`) with local extension server; extensions for DuckDB/SQLite/Postgres/Neo4j, httpfs/Azure, Delta/Iceberg/Unity Catalog, JSON, FTS, vector, algo, LLM. | No SQL/runtime extension framework; compile-time feature crates (`axion-arrow`, sync edge crates); no external database/file/lakehouse connectors or LLM extension. |
| Packaging/bindings | Embeddable in-process DB, C API, WASM bindings for browser, examples, Python/other clients outside repo? (C API + extension framework), single-file/single-library integration. | Rust crates/workspace, PGWire server, HTTP sync server/relay/WS/SSE, TS client, C/WASM FFI + NAPI; no SQL C API/WASM browser SQL engine, no embedded graph library. |
| Distributed/runtime | Embedded single-node database with multi-core parallelism; no distributed Raft/sharding in this repo view. | Built-in Raft/multi-Raft table sharding + cross-shard 2PC, deterministic `SimEnv`/`SimNetwork` DST with fault injection/Kani, sync multi-authority 2PC; less single-node query parallelism. |
| Security/ops | Embedded graph DB with C API/CLI? (extension server, transaction/WAL); no PGWire/RBAC/RLS/audit/sync suite like Axion in this repo. | PGWire SCRAM/TLS/RBAC/RLS/audit, structured metrics/Prometheus/HTTP, encrypted env, E2EE sync/blind indexes/Paillier, SQL planner/windows/joins, local-first query sync/maintained views, examples. |
| Testing/benchmarks | Extensive Cypher TCK tests, LDBC/LSQB graph benchmarks, shortest-path/recursive-join/transaction/copy/extension tests, gtest/C++/C API tests, dataset fixtures, benchmark runner. | Strong deterministic Rust DST/fuzz/Kani/pinned wire/query oracle/crash matrix, SQL/PGWire/sync tests/examples; no TCK/LDBC/LSQB/recursive-graph test suites or benchmark corpora. |

## What Kuzu has that AxionDB does not

1. **Graph data model + Cypher**
   - Property graph nodes/relationships, labels/properties, path/pattern matching, recursive/path joins, shortest path, graph algorithms (GDS).
   - Cypher parser/binder/planner/executor with TCK coverage.

2. **Graph-native execution/storage**
   - CSR adjacency/join indices, columnar disk storage, buffer manager/compression/predicate/stats/WAL, vectorized + factorized query processor, multi-core parallelism, specialized join algorithms (including worst-case optimal/style graph joins), serializable ACID transactions.

3. **Graph/search extensions and connectors**
   - Native FTS/vector indexes, graph algorithms, JSON, LLM extension; runtime extension loading with extension server; connectors for DuckDB/SQLite/Postgres/Neo4j, httpfs/Azure, Delta/Iceberg/Unity Catalog.

4. **Packaging/benchmarks**
   - Embeddable single library with C API and Wasm bindings; TCK/LDBC/LSQB/shortest-path/recursive-join test and benchmark infrastructure.

## What AxionDB has that Kuzu does not

- Rust deterministic HAL/`SimEnv`/`SimNetwork` fault-injection DST, Kani proofs, zero-dependency kernel.
- Built-in Raft consensus, multi-Raft sharding, durable cross-shard 2PC, sync multi-authority 2PC.
- PGWire SCRAM/TLS/RBAC/RLS/audit, deterministic metrics/Prometheus/HTTP exporter, encrypted storage.
- Client-local-first sync (`axion-sync`) with query-driven CVR subscriptions, `AccessLost`, serializable read proofs/retry, schema catalogue/lenses, maintained views/aggregates, shared groups, TTL/eviction, E2EE/blind indexes/Paillier, multi-authority 2PC.
- SQL engine with joins/subqueries/CTEs/windows/cost planner, columnar `.axcol`, optional Arrow/DataFusion bridge, `.axion` codegen, multi-transport edge server (HTTP/chunked/WS/SSE/relay), TS client/browser example, C/WASM FFI + NAPI, SQL examples/PGWire clients.
- Transactional storage durability (WAL/LSM/RowStore/MVCC/PITR) and deterministic simulation/replication focus; Kuzu is an embedded single-node graph DB.

## Suggested roadmap if using Kuzu as reference

### P0 — Optional graph model/query module
- Add optional property-graph schema layer (node/relationship tables/properties, labels) and Cypher-like query frontend (or graph traversal extensions to SQL) behind a separate crate/module; add path/pattern/recursive/shortest-path query support.
- Add CSR/graph adjacency indexes and graph-native join/path algorithms; expose graph algorithms/GDS-style functions.

### P1 — Execution/storage/transaction scale
- Add vectorized/factorized query execution and multi-core query parallelism; consider worst-case-optimal/graph join algorithms and predicate pushdown/statistics.
- Add columnar disk-backed table storage/compression/buffer manager integration (or combine with DuckDB backlog), plus serializable ACID transaction surface (savepoints/read-set validation) and streaming result operators.
- Add native FTS/vector indexes + extensions (overlaps with Qdrant/DuckDB/Turso backlog).

### P2 — Extension/connectors/packaging
- Add runtime extension framework/extension server analog and compile-time edge crates for connectors (DuckDB/Postgres/SQLite/Neo4j), file/remote formats (httpfs/Azure/Delta/Iceberg/Unity Catalog), JSON/LLM; preserve zero-dep core.
- Add C API/WASM SQL/query engine bindings and embedded single-library packaging; add TCK/LDBC/LSQB/shortest-path/recursive-join tests/benchmarks.
- Add graph/SQL examples (social/recommendation/knowledge-graph/fraud/route) alongside existing ledger/helpdesk/sync/warehouse examples.

### Keep (do not regress)
- Deterministic Rust kernel/DST, Raft/multi-shard 2PC, SQL/PGWire/security/RLS/audit, E2EE/sync/declarative commits, columnar/Arrow/codegen, zero-dependency core.

---

# Meilisearch vs AxionDB Gap Analysis & Backlog

> Source: read-only inspection of the Meilisearch checkout at `inspo/meilisearch`
> in this repository (`/home/eva/Documents/code/axiondb/inspo/meilisearch`),
> workspace version `1.60.1` (`inspo/meilisearch/Cargo.toml`). References below
> are relative to the repository root. No Meilisearch source was modified.

## Summary

Meilisearch is a Rust **search engine** for fast full-text, typo-tolerant,
semantic/vector, and hybrid search. It stores schemaless JSON documents in
indexes backed by LMDB (`heed`), builds inverted indexes/FSTs, word-position/
proximity indexes, facet/range/geo indexes, and vector/HNSW-ish embedder
stores, with relevance ranking, typo tolerance, synonyms, stop words,
search-as-you-type prefix search, filtering/sorting/faceting, search rules,
distinct/hydration/document relations, conversational/personalized search,
webhooks, observability, dumps/snapshots, an asynchronous batched task
scheduler with autobatching, API keys/tenant tokens/multitenancy/action
authorization, an experimental MCP server, and business-source-available
sharding/replication (Enterprise Edition modules are stubbed in the OSS tree).

AxionDB has no search-document/index engine: no full-text/inverted/FST index,
no tokenizer/stemmer/typo tolerance/relevance ranking, no JSON document store,
no facet/geo/vector/hybrid search, no async task/batch scheduler, and no
search API/auth/tenant-token/MCP surface. Meilisearch is the closest reference
for the **search-engine/adjacent-query-product** gap (complements Qdrant's
vector-engine and Turso/DuckDB/Kuzu search notes).

## Source references (Meilisearch)

| Topic | Reference paths |
| --- | --- |
| Product overview/features/SDKs/MCP/editions | `inspo/meilisearch/README.md` |
| Workspace crates/config/profiles | `inspo/meilisearch/Cargo.toml`, `crates/*/Cargo.toml`, `.cargo/` |
| Main server / routes registration / options / middleware | `inspo/meilisearch/crates/meilisearch/src/` — `main.rs`, `lib.rs`, `option.rs`, `routes/mod.rs`, `routes/*.rs`, `middleware.rs`, `search/mod.rs`, `search_queue.rs`, `search/ranking_rules.rs`, `documents_retrieval/` (`preprocessing.rs`, `hydration.rs`), `personalization/`, `proxy/` (community/enterprise edition) |
| REST API handlers | `inspo/meilisearch/crates/meilisearch/src/routes/` — `tasks.rs`, `batches.rs`, `dump.rs`, `export.rs`, `snapshot.rs`, `swap_indexes.rs`, `multi_search.rs`, `api_key.rs`, `dynamic_search_rules.rs`, `webhooks.rs`, `metrics.rs`, `logs.rs`, `mcp.rs`, `mcp_analytics.rs`, `multi_search_analytics.rs`, `export_analytics.rs`, `render.rs`, `render_analytics.rs` |
| Core search/index engine (milli) | `inspo/meilisearch/crates/milli/src/` — `index.rs`, `lib.rs`, `criterion.rs`, `proximity.rs`, `score_details.rs`, `fields_ids_map.rs`, `external_documents_ids.rs`, `filterable_attributes_rules.rs`, `localized_attributes_rules.rs`, `order_by_map.rs`, `word_position_enabled.rs`, `asc_desc.rs` |
| Search execution/ranking/query graph | `inspo/meilisearch/crates/milli/src/search/` — `new/` (`query_graph.rs`, `resolve_query_graph.rs`, `graph_based_ranking_rule.rs`, `ranking_rules.rs`, `sort.rs`, `vector_sort.rs`, `geo_sort.rs`, `distinct.rs`, `bucket_sort.rs`, `exact_attribute.rs`, `db_cache.rs`, `limits.rs`), `hybrid.rs`, `similar.rs`, `facet/` (`facet_distribution.rs`, `facet_distribution_iter.rs`, `facet_range_search.rs`, `facet_sort_ascending.rs`, `facet_sort_descending.rs`, `search.rs`), `fst_utils.rs`, `steps.rs` |
| Document ingestion/indexing/merging | `inspo/meilisearch/crates/milli/src/update/` — `new/` (`document.rs`, `document_change.rs`, `merger.rs`, `fst_merger_builder.rs`, `word_fst_builder.rs`, `words_prefix_docids.rs`, `facet_search_builder.rs`, `reindex.rs`, `steps.rs`, `channel.rs`, `parallel_iterator_ext.rs`, `thread_local.rs`, `vector_document.rs`), `index_documents/mod.rs`, `del_add.rs`, `clear_documents.rs`, `settings.rs`, `available_ids.rs`, `concurrent_available_ids.rs`, `facet/` (`bulk.rs`, `incremental.rs`), `indexer_config.rs`, `words_prefixes_fst.rs`, `upgrade/` (versioned index migrations) |
| Facets/filtering/filter parser | `inspo/meilisearch/crates/milli/src/facet/` (`facet_type.rs`, `facet_value.rs`, `value_encoding.rs`), `crates/milli/src/heed_codec/` (`facet/`, `roaring_bitmap*`), `crates/filter-parser/src/` (`condition.rs`, `constraint.rs`, `value.rs`, `error.rs`) |
| Vector/hybrid/embedders | `inspo/meilisearch/crates/milli/src/vector/` — `db.rs`, `store.rs`, `session.rs`, `embeddings.rs`, `distribution.rs`, `extractor.rs`, `parsed_vectors.rs`, `runtime.rs`, `settings.rs`, `json_template/` (`injectable_value.rs`), `embedder/` (`mod.rs`, `manual.rs`, `openai.rs`, `ollama.rs`, `hf.rs`, `composite.rs`, `rest.rs`) |
| Tokens/foreign keys/document relations/distinct | `inspo/meilisearch/crates/milli/src/` — `foreign_key.rs`, `distinct` in `search/new/distinct.rs`, `crates/milli/src/documents/`, `external_documents_ids.rs`, `crates/milli/src/fields_ids_map.rs` |
| Dynamic search rules / prompt / personalization | `inspo/meilisearch/crates/milli/src/dynamic_search_rules/` (`preview/`, `upgrade/`), `crates/milli/src/prompt/`, `crates/index-scheduler/src/dynamic_search_rules/` (`community_edition.rs`, `enterprise_edition.rs`), `crates/meilisearch/src/routes/dynamic_search_rules.rs`, `crates/meilisearch/src/personalization/` |
| Task/batch scheduler/autobatching/queue | `inspo/meilisearch/crates/index-scheduler/src/` — `lib.rs`, `processing.rs`, `features.rs`, `filter.rs`, `lru.rs`, `timeouts.rs`, `versioning.rs`, `queue/` (`tasks.rs`, `batches.rs`, `mod.rs`), `scheduler/` (`mod.rs`, `autobatcher.rs`, `create_batch.rs`, `process_batch.rs`, `process_index_operation.rs`, `process_dump_creation.rs`, `process_export.rs`, `process_snapshot_creation.rs`, `process_upgrade.rs`), `index_mapper/`, `upgrade/` (versioned scheduler migrations), `dump.rs` |
| Dumps/export/snapshots/telemetry | `inspo/meilisearch/crates/dump/src/` (`lib.rs`, `writer.rs`, `reader/mod.rs`), `crates/meili-snap/`, `crates/meilitool/src/`, `crates/meilisearch-types/`, `crates/file-store/`, `crates/permissive-json-pointer/` |
| Auth/API keys/tenant tokens/multitenancy | `inspo/meilisearch/crates/meilisearch-auth/src/` (`lib.rs`, `store.rs`, `dump.rs`), `crates/meilisearch/src/routes/api_key.rs`, `crates/meilisearch/tests/auth/`, README security/multitenancy notes |
| Sharding/replication (Enterprise) | `inspo/meilisearch/crates/milli/src/sharding/` (`mod.rs`, `enterprise_edition.rs`), `crates/index-scheduler/src/features.rs`, `crates/index-scheduler/src/scheduler/` (`community_edition.rs`, `enterprise_edition.rs`), `crates/meilisearch/src/proxy/` (`enterprise_edition.rs`, `community_edition.rs`), README editions table |
| Observability/metrics/analytics/MCP | `inspo/meilisearch/crates/meilisearch/src/metrics.rs`, `routes/metrics.rs`, `analytics/` (`segment_analytics.rs`, `mock_analytics.rs`), `routes/logs.rs`, `routes/nested_log.rs`, `routes/mcp.rs`, `routes/webhooks.rs`, `crates/tracing-trace/`, `crates/build-info/` |
| Testing/benchmarks/CI/tooling | `inspo/meilisearch/TESTING.md`, `BENCHMARKS.md`, `CONTRIBUTING.md`, `crates/meilisearch/tests/` (`auth/`, `batches/`, `documents/`, `dumps/`, `dynamic_search_rules/`, `features/`, `index/`, `logs/`, `network/`, `search/`, `similar/`, `snapshot/`, `stats/`, `swap_indexes/`, `tasks/`, `upgrade/`, `vector/`, `assets/`), `crates/milli/src/snapshot_tests.rs`, `crates/milli/src/test_index.rs`, `crates/fuzzers/`, `workloads/tests/`, `crates/xtask/src/bench/`, `crates/openapi-generator/`, `documentation/` |

## Comparison

| Dimension | Meilisearch (`inspo/meilisearch`) | AxionDB today |
| --- | --- | --- |
| Data model / query language | Schemaless JSON documents in indexes; primary key + inferred/settings field schema; document retrieval/hydration/relations; REST search/filter/sort/facet/vector/hybrid query API; async task/batch API. | Relational SQL tables/rows with typed schema, SQL joins/subqueries/CTEs/windows/cost planner, PK/secondary indexes; no JSON document store/arbitrary fields, no search query DSL/rest/sort/facet/vector API, no async task queue for writes. |
| Full-text/search | Inverted index + FST/prefix/word-position/proximity indexes, tokenization/normalization, typo tolerance, synonyms/stop words, ranking rules, search-as-you-type, phrase/exact/distinct/facet/geo/sort, query graph ranking, hybrid semantic+fulltext search. | `LIKE`/equality SQL filters only; no inverted/FST/tokenizer/stemmer/prefix/typo/proximity/relevance ranking/hybrid search. |
| Vector/semantic search | Vector store/db, embedder integrations (manual, OpenAI, Ollama, HuggingFace, REST, composite), JSON templates, hybrid ranking, vector sort/similar. | No vector column/index/embedder/kNN/hybrid search (same gap as Qdrant/Kuzu backlog). |
| Filtering/facets/geo | Rich filter expressions (`filter-parser`: comparisons, ranges, `IN`, geo, exists), facet distribution/range/sort, disjunctive facets, distinct, geo sort, sortable/filterable attribute rules, localized attributes rules. | SQL `WHERE`/`ORDER BY` with equality/range indexes, SELECT DISTINCT, no facet counts/ranges/geo/filterable-attribute settings/search filter DSL. |
| Indexing/update lifecycle | Async task queue with batching/autobatching, task batches, cancellation?/timeouts/failure states, incremental indexing/merging, prefix FST rebuilding, versioned index/scheduler upgrades, dump/import, snapshots, swap indexes, webhooks. | Synchronous SQL INSERT/UPDATE/DELETE via PGWire with group commit/MVCC; no async write task queue/batching/autobatching, no incremental inverted-index rebuild/versioned index migrations, no dump/swap-indexes API (backup/snapshots exist). |
| Storage | LMDB/heed embedded KV with typed codecs (roaring bitmaps, facets, FSTs), memory-mapped pages, snapshots/dumps; no distributed replication in OSS. | Rust WAL + LSM SSTables/RowStore/MVCC/PITR/snapshots/encrypted env/O_DIRECT/io_uring; stronger transaction/storage engine and built-in Raft/multi-Raft/sharding/2PC, but no search-oriented LMDB/FST/inverted storage. |
| Distributed/scaling | Community OSS single node; Enterprise Edition adds sharding/replication/resharding (feature-gated modules/proxy stubs in this tree). | Full built-in Raft/multi-Raft table sharding + cross-shard 2PC + deterministic DST, sync multi-authority 2PC; no search-index shard routing/resharding. |
| Security/auth | API keys/actions/indexes/expiry, master key, tenant tokens for multitenancy/filtered search, fine-grained action permissions, proxy auth. | PGWire SCRAM/TLS, RBAC roles/permissions, RLS policies, audit logs, sync RLS claims, E2EE/blind indexes/Paillier; no API-key/action or tenant-token filtered search auth. |
| APIs/clients/integrations | REST JSON API + OpenAPI generator, official SDKs across JS/React/Python/Ruby/PHP/Go/Rust/etc. (external repos), MCP server, webhooks, analytics/personalization/conversational search, search-rules/dynamic rules, AI/LLM integrations. | PGWire server/client, HTTP/chunked/WS/SSE sync server/relay, TS client/browser example, C/WASM FFI + NAPI, CLI/sim/bench/serve; no REST search API/OpenAPI, no SDK matrix, no MCP/webhooks/search analytics/personalization/search rules. |
| Testing/benchmarks | Large Rust unit/integration suites (auth/batches/documents/dumps/search/settings/snapshot/tasks/vector/etc.), snapshot tests (insta), declarative version-upgrade workloads, criterion benches, end-to-end workload benchmarks with span profiling/dashboard, fuzzers, OpenAPI generator, CI. | Strong deterministic Rust DST/fuzz/Kani/pinned wire/query oracle/crash matrix, workspace tests/examples; no declarative version-upgrade API tests or end-to-end search benchmark workloads/span dashboard. |

## What Meilisearch has that AxionDB does not

1. **Full-text search engine**
   - Inverted/FST/prefix/word-position/proximity indexes, tokenization/normalization, typo tolerance, synonyms/stop words, ranking rules/query graph, search-as-you-type, phrase/exact/distinct.
   - Facets/facet distributions/range facets/geo search/sort, filterable/sortable/localized attribute rules, filter DSL parser.

2. **Vector/semantic/hybrid search**
   - Embedder framework (manual/OpenAI/Ollama/HF/REST/composite), JSON templates, vector store/session, vector sort/similar, hybrid fulltext+semantic ranking.

3. **Document/index lifecycle and async tasks**
   - Schemaless JSON documents, field schema/primary key, document retrieval/hydration/relations, swap indexes, async task/batch queue with autobatching, failure/timeouts, versioned index/scheduler upgrades, dumps/snapshots.
   - Search rules/dynamic rules, personalization, conversational search, webhooks, MCP server, analytics.

4. **Search product/API ecosystem**
   - REST/OpenAPI API, official SDK ecosystem, API key action permissions + tenant tokens/multitenancy, metrics/logs/analytics, Enterprise sharding/replication/resharding.

## What AxionDB has that Meilisearch does not

- General relational SQL engine with joins/subqueries/CTEs/windows/cost-based planner, MVCC/PITR/transactions, PGWire v3 protocol and SCRAM/TLS/RBAC/RLS/audit.
- Rust deterministic HAL/`SimEnv`/`SimNetwork` fault-injection DST, Kani proofs, zero-dependency kernel.
- Built-in Raft/multi-Raft table sharding + durable cross-shard 2PC, sync multi-authority 2PC.
- Local-first sync (`axion-sync`) with query-driven CVR subscriptions/`AccessLost`, serializable read proofs/retry, schema catalogue/lenses, maintained views/aggregates, shared groups, TTL/eviction, E2EE/blind indexes/Paillier.
- Columnar `.axcol`, optional Arrow/DataFusion bridge, `.axion` codegen, encrypted storage, multi-transport edge server (HTTP/chunked/WS/SSE/relay), TS client, C/WASM FFI + NAPI, examples.

## Suggested roadmap if using Meilisearch as reference

### P0 — Optional full-text/search module
- Add an optional search crate with schemaless/indexed JSON document model (or JSON column/search view over SQL rows), primary key/field settings, incremental ingestion/merge, and typed search result hydration.
- Build tokenizer/normalization, inverted index + FST/prefix/word-position/proximity index, typo tolerance, synonyms/stop words, ranking rules/query graph, exact/phrase/prefix search; add filter DSL + sortable/filterable attribute settings.
- Add facet distribution/range facets, distinct, geo filter/sort, and SQL search functions/operators so search integrates with SQL rather than replacing it.

### P1 — Vector/hybrid + lifecycle APIs
- Add vector store/embedder adapters (manual/OpenAI/Ollama/HF/REST) matching Qdrant/Kuzu backlog, vector sort/similarity and hybrid fulltext+semantic ranking; JSON templates for field embeddings.
- Add async task/batch scheduler with autobatching/timeouts/failure states, dump/export/snapshot/swap-index APIs, versioned index migrations, document retrieval/hydration/relations, webhooks.
- Add search rules/dynamic rules, personalization, conversational/RAG/MCP integration behind optional edge crates; add REST/OpenAPI search API + SDK/client bindings aligned with our TS/FFI.

### P2 — Auth/multitenancy/distributed/search-ops
- Add API keys with action/index permissions, master key, tenant tokens/tenant-filtered search/multitenancy; integrate with existing RBAC/RLS/audit.
- Add search-index sharding/resharding/replication patterns on top of our Raft/multi-Raft/2PC + DST; per-index metrics/logs/analytics/dashboard.
- Add declarative version-upgrade API workflows, end-to-end search benchmark workloads with span profiling, fuzzers, and OpenAPI consistency checks; keep criterion-style microbenchmarks for index/merge/search.

### Keep (do not regress)
- Deterministic Rust kernel/DST, Raft/multi-shard 2PC, SQL/PGWire/security/RLS/audit, E2EE/sync/declarative commits, columnar/Arrow/codegen, zero-dependency core; keep search optional/edge rather than weakening the transactional core.

---

# LanceDB vs AxionDB Gap Analysis & Backlog

> Source: read-only inspection of the LanceDB checkout at `inspo/lancedb` in this
> repository (`/home/eva/Documents/code/axiondb/inspo/lancedb`), Rust crate
> version `0.43.0-beta.16` (workspace `inspo/lancedb/Cargo.toml`). References
> below are relative to the repository root. No LanceDB source was modified.
> Note: the storage/index engine itself lives in the external `lance` crates
> (pinned git dependency `v17.0.0-beta.3`), so this repo is best read as the
> LanceDB database/SDK layer over Lance.

## Summary

LanceDB is a Rust **multimodal lakehouse/search database** built on the open
columnar **Lance file format** for local disk or object storage (S3, etc.). It
stores images/video/audio/text/embeddings and metadata beside each other in
versioned Arrow tables; supports adding/dropping/altering columns without
rewriting data, computed columns and materialized views; vector (IVF-family +
HNSW/PQ/SQ/RabitQ), full-text BM25, and hybrid search with SQL filters and
rerankers; scalar indexes (BTree, bitmap, label-list, FM, zone map, n-gram,
bloom, R-tree, plugin); embedding functions/rerankers; DataFusion SQL, SQL/PGQ
property graphs over existing tables; staged writes/WAL merge/jobs/commit
window; object-store I/O and namespace/listing catalog integrations; streaming
training dataloader/permutation; Embedded (in-process) and Enterprise (HTTP +
Flight SQL/Job Registry) backends; Rust/Python/TypeScript/Java SDKs, CLI, REST
docs; authz/privileges, OAuth/secret storage, metrics/OpenTelemetry; extensive
tests/benchmarks.

AxionDB has a strong transactional WAL/LSM/RowStore engine, deterministic
DST/Raft/sharding/2PC, SQL/PGWire/RLS/audit, local-first E2EE sync, and a
columnar `.axcol`/optional Arrow bridge. LanceDB is the strongest reference for
**versioned columnar lakehouse storage on object storage, zero-copy schema/
column evolution, multimodal blob/vector/FTS indices, SQL-over-DataFusion
extension points, materialized views/computed columns, embedding/provider
pipelines, and training/dataloader integration**.

## Source references (LanceDB)

| Topic | Reference paths |
| --- | --- |
| Product overview/editions/SDKs/Lance relationship | `inspo/lancedb/README.md`, `inspo/lancedb/AGENTS.md`, `CONTRIBUTING.md`, `REVIEW.md` |
| Workspace/deps/features/profiles | `inspo/lancedb/Cargo.toml`, `rust/lancedb/Cargo.toml`, `.cargo/config.toml`, `deny.toml`, `dockerfiles/Dockerfile`, `docker-compose.yml` |
| Rust core API/lib docs | `inspo/lancedb/rust/lancedb/src/lib.rs`, `docs.rs`, `error.rs`, `arrow.rs`, `ipc.rs`, `polars_arrow_convertors.rs` |
| Connection/database/catalog/namespaces/views | `inspo/lancedb/rust/lancedb/src/connection.rs`, `connection/` (`create_secret.rs`, `create_table.rs`, `create_view.rs`), `database.rs`, `database/` (`listing.rs`, `listing_staging.rs`, `namespace.rs`, `read_freshness.rs`), `catalog.rs`, `listing.rs`, `view.rs`, `authz/` (`api.rs`, `mod.rs`, `object.rs`, `privilege.rs`, `subject.rs`) |
| Tables/writes/schema evolution/merge/delete/update | `inspo/lancedb/rust/lancedb/src/table.rs`, `table/` (`base.rs`, `native.rs`, `add_data.rs`, `add_columns.rs`, `delete.rs`, `update.rs`, `merge.rs`, `merge/lsm.rs`, `schema_evolution.rs`, `staged_write.rs`, `staged_write/native.rs`, `primary_key.rs`, `computed_columns.rs`, `functions.rs`, `function_provenance.rs`, `function_column_status.rs`, `checkpoint.rs`, `cherry_pick.rs`, `cleanup.rs`, `maintenance.rs`, `optimize.rs`, `prewarm.rs`, `refresh.rs`, `delta.rs`, `lsm_manifest_io_test_utils.rs`), `table/versions.rs`, `table/tags.rs`, `table/stats.rs` |
| Query/vector/FTS/hybrid/pagination/take | `inspo/lancedb/rust/lancedb/src/query.rs`, `query/` (`fast_search.rs`, `hybrid.rs`, `metadata.rs`, `metadata_reader.rs`, `pagination.rs`, `wal_fusion.rs`), `table/query.rs`, `table/query/` (`direct_take.rs`, `fast_search.rs`, `lsm.rs`, `subquery_filter.rs`, `tokenizer_models.rs`), `table/read_params.rs`, `table/freshness.rs` |
| DataFusion SQL/table provider/UDTF/blobs | `inspo/lancedb/rust/lancedb/src/table/datafusion.rs`, `table/datafusion/` (`cast.rs`, `insert.rs`, `scannable_exec.rs`, `udtf.rs`, `blob_*.rs`), `sql.rs`, `expr.rs`, `expr/sql.rs`, `data/` (`inspect.rs`, `list_cast.rs`, `sanitize.rs`, `scannable.rs`), `function.rs`, `function/retry.rs`, `table/dataloader/*` |
| Indexes | `inspo/lancedb/rust/lancedb/src/index.rs`, `index/vector.rs`, `index/scalar.rs`, `index/tokenizer_model.rs`, `index/waiter.rs`, `table/create_index.rs`, `table/index.rs`, `table/update.rs` |
| Embeddings/rerankers | `inspo/lancedb/rust/lancedb/src/embeddings.rs`, `embeddings/` (`openai.rs`, `bedrock.rs`, `sentence_transformers.rs`), `rerankers.rs`, `rerankers/` (`cohere.rs`, `linear_combination.rs`, `mrr.rs`, `rrf.rs`), `secrets.rs`, `storage_integration.rs` |
| Materialized views / property graphs / computed columns | `inspo/lancedb/rust/lancedb/src/materialized_view.rs`, `materialized_view/` (`grouped.rs`, `query.rs`, `refresh.rs`), `graph.rs`, `table/computed_columns.rs`, `table/functions.rs`, `table/function_provenance.rs`, `table/function_column_status.rs` |
| Data loading/training/blob | `inspo/lancedb/rust/lancedb/src/dataloader.rs`, `dataloader/permutation.rs`, `dataloader/permutation/` (`builder.rs`, `reader.rs`, `shuffle.rs`, `sort.rs`, `split.rs`, `util.rs`), `blob.rs`, `table/blob.rs`, `table/rte.rs`, `table/rte_stats.rs` |
| Object storage/I/O/jobs/observability | `inspo/lancedb/rust/lancedb/src/io.rs`, `io/object_store.rs`, `utils/background_cache.rs`, `job.rs`, `job/state.rs`, `job/profile.rs`, `table/write_progress.rs`, `metrics_otel.rs`, `server_info.rs` |
| Enterprise/remote client + SQL + jobs | `inspo/lancedb/rust/lancedb/src/remote.rs`, `remote/` (`client.rs`, `db.rs`, `catalog.rs`, `authz.rs`, `oauth.rs`, `retry.rs`, `job.rs`, `job/profile.rs`, `storage_integration.rs`, `token_cache.rs`, `util.rs`), `remote/sql.rs` + `remote/sql/` (`function.rs`, `materialized_view.rs`, `objects.rs`, `receipt.rs`, `secret.rs`, `stream.rs`, `view.rs`), `remote/table.rs` + `remote/table/` (`blobs.rs`, `cleanup.rs`, `insert.rs`, `ipc_stream.rs`, `optimize.rs`, `prewarm.rs`, `receipt.rs`) |
| CLI | `inspo/lancedb/rust/lancedb/cli/src/` (`main.rs`, `lib.rs`, `cli.rs`, `client.rs`, `sql_executor.rs`, `table_writer.rs`, `auth.rs`, `auth/tests.rs`, `profile.rs`, `server_config.rs`, `formatter.rs`, `dml_result.rs`, `mocks.rs`) and `rust/lancedb/cli/tests/` |
| Python bindings/SDK | `inspo/lancedb/python/python/lancedb/` (`db.py`, `connection` via `__init__`, `table.py`, `query.py`, `query_result.py`, `index.py`, `schema.py`, `expr.py`, `sql.py`, `merge.py`, `compaction.py`, `cleanup.py`, `streaming.py`, `permutation.py`, `materialized_view.py`, `graph.py`, `catalog.py`, `namespace.py`, `authz.py`, `secrets.py`, `storage_integration.py`, `job.py`, `prewarm.py`, `profiling.py`, `otel.py`, `worker.py`, `embeddings/`, `rerankers/`, `remote/`, `integrations/`) plus `python/src/` (PyO3) and `python/tests/` |
| TypeScript/Node bindings/SDK | `inspo/lancedb/nodejs/src/` (`connection.rs`, `table.rs`, `query.rs`, `index.rs`, `merge.rs`, `expr.rs`, `job.rs`, `blob.rs`, `catalog.rs`, `listing.rs`, `permutation*.rs`, `rerankers.rs`, `session.rs`, `embedding.rs`, `remote.rs`), `nodejs/lancedb/`, `nodejs/__test__/`, `nodejs/examples/` |
| Java bindings | `inspo/lancedb/java/lancedb-core/` (Maven wrapper/POM, resources, tests), `java/README.md` |
| Docs/OpenAPI/user guides | `inspo/lancedb/docs/` — `src/` (Python/JS/Java API docs, embeddings, user guides, extra_js), `mkdocs.yml`, `openapi.yml`, `web/`, `web-tests/`, `STYLE.md`, `README.md` |
| Tests/benchmarks/CI/fuzz/plugins | `inspo/lancedb/rust/lancedb/tests/` (blob, commit window, staged write, pagination, query parallelism, object store, rerankers, table bases, etc.), `rust/lancedb/src/**/*tests*`, `python/tests/`, `nodejs/__test__/`, `python/benchmarks/`, `ci/` scripts, `.github/workflows/`, `docs/web-tests/` |

## Comparison

| Dimension | LanceDB (`inspo/lancedb`) | AxionDB today |
| --- | --- | --- |
| Data model / storage | Columnar Arrow tables in the versioned Lance file format on local disk or object storage; multimodal blobs (images/video/audio/text) + embeddings + metadata in one table; zero-copy add/drop/alter columns, computed columns, materialized views, version/tag/time-travel/cherry-pick, tags for reproducible training snapshots. | Transactional row/row-store WAL + LSM SSTables/RowStore/MVCC/PITR/snapshots, typed SQL tables, `axion-columnar` `.axcol` and optional Arrow bridge; no columnar table file format on object storage, no zero-copy schema/column evolution, computed columns, materialized views, version tags/cherry-pick, or multimodal blob storage. |
| Vector search/indexes | IVF_FLAT, IVF_PQ, IVF_SQ, IVF_RQ/RabitQ, IVF-HNSW-PQ/SQ/Flat; distance metrics; k-means/training params, quantization; prefilter by scalar index; fast search; configurable query parallelism; vector sort. | No vector type/index/ANN/quantization/distance search (same gap as Qdrant/Meilisearch/Kuzu backlog). |
| Full-text/hybrid/rerank | BM25 FTS indexes over strings/list<string>/JSON logical fields, FTS posting block sizes/V3, tokenizer models; hybrid vector+FTS with RRF, MRR, linear combination, Cohere/open rerankers, score normalization, batched query vectors, original score restoration. | SQL equality/range filters + `LIKE` only; no BM25/FTS index, hybrid fusion, rerankers, tokenizer model config, JSON logical fields. |
| Scalar/blob indexes | BTree, bitmap, label-list (list `array_has_*`), FM substring, zone map, n-gram (substring/LIKE/regex), bloom filter, R-tree geo, plugin scalar indexes, auto index selection (IVF_PQ/BTree), index waiter/progress/cancellation. | PK/secondary equality+range indexes, text `LIKE` scans; no bitmap/label-list/FM/zone-map/n-gram/bloom/R-tree/plugin index types or index build job progress/cancellation API. |
| SQL/query surface | DataFusion SQL over tables (filters, joins, expressions, subqueries/filter pushdown), SQL/PGQ property graphs declared over existing tables queried via `GRAPH_TABLE`, materialized views (incl. grouped), computed columns/first-class functions, query snapshots/read freshness, pagination/take/offset, structured query builders. | Custom SQL subset with planner/joins/subqueries/CTEs/windows/aggregates and PGWire; no DataFusion/Arrow-native query engine, SQL/PGQ property graphs (`graph.rs`-style), computed columns, first-class function registration/lineage, or query snapshot freshness controls. |
| Writes/transactions/versioning | Staged writes (`begin_write`/`open_write`), commit window, WAL fusion, merge-insert/upsert, delete/update, LSM merge, jobs with state/profile, cleanup/optimize/compact/checkpoint/prewarm/tags/time-travel; no general multi-table serializable transactions in this layer (embedded lakehouse table commits + Enterprise jobs). | MVCC/PITR/WriteBatch atomicity, SQL auto-commit/group commit, built-in Raft/multi-Raft sharding/cross-shard 2PC, sync multi-authority 2PC; no staged-write/commit-window API, table tags/time-travel/cherry-pick, merge-insert SQL upsert, optimize/cleanup/prewarm maintenance API for columnar tables. |
| Embeddings/AI pipeline | Embedding function registry (OpenAI/Bedrock/sentence-transformers in Rust, rich provider list in Python), JSON templates, auto-embed at query/write, rerankers, secrets/storage integration, streaming dataloader + permutation (shuffle/split/sort) and PyTorch/DuckDB/Polars/LangChain/LlamaIndex integrations. | No embeddings/rerankers/library dataloader or ML framework integrations; sync protocol/CVR and E2EE primitives exist but no RAG/search embedding pipeline. |
| Object storage/distributed | Object store I/O (S3/etc.), listing/namespace catalog integrations, storage integrations/secrets, Enterprise remote HTTP/Flight SQL/Job Registry/OAuth/prewarm/prepared objects; authz subject/object/privilege API; no embedded Raft/consensus in open source repo (Enterprise is remote service). | Rust HAL with OsEnv/io_uring/O_DIRECT, local files, encrypted env, deterministic DST; built-in Raft/sharding/2PC; no S3/object-store backend, namespace/catalog/listing integrations, Flight SQL remote protocol or enterprise job registry protocol. |
| APIs/SDKs/CLI | Rust core crate + CLI (SQL executor, table writer, auth/profile/server config, Flight SQL TLS), Python (sync+async PyO3), TypeScript (napi-rs), Java, REST/OpenAPI docs, mkdocs SDK/user docs, examples. | PGWire server/client, CLI (`sim`/`bench`/`serve`), Rust workspace crates, TS sync client/browser example, C/WASM FFI + NAPI, SQL examples; no REST/OpenAPI API, Flight SQL, Java SDK, or SQL CLI shell/table writer/auth profile. |
| Security/observability | Authz privileges/objects/subjects, OAuth/token cache/secrets/storage integrations, metrics/OpenTelemetry tracing, job profiles, server info; Enterprise authz remote. | PGWire SCRAM/TLS/RBAC/RLS/audit, structured JSON/Prometheus/snapshot/HTTP metrics, sync RLS claims, E2EE/blind indexes/Paillier, encrypted env; no authz subject/object/privilege API for lakehouse tables, OAuth/token cache, secrets store or OTEL exporter. |
| Testing/benchmarks | Rust unit/integration tests (blob, commit window, staged writes, cancellation/timeouts, pagination, query parallelism, object store, rerankers, table bases, first-class function fixtures), Python/Node tests, benchmarks, CI release checks, mock OpenAI, storage-integration tests. | Strong deterministic Rust DST/fuzz/Kani/pinned wire/query oracle/crash matrix, workspace tests/examples; no large multimodal/object-store/embedding/reranker test matrix or Python/Java SDK tests; no shared canonical wire fixtures for remote API. |

## What LanceDB has that AxionDB does not

1. **Versioned columnar lakehouse format + object storage**
   - Lance columnar tables, zero-copy add/drop/alter columns, computed columns, materialized/grouped materialized views, tags/versions/time-travel/cherry-pick, commit window/staged writes, optimize/cleanup/checkpoint/prewarm.
   - Multimodal blob columns (images/video/audio/text) beside embeddings/metadata, streaming dataloader/permutation and PyTorch/Polars/DuckDB integrations.
   - Object-store I/O (S3/etc.), catalog/namespace/listing integrations, storage integration/secrets.

2. **Vector/FTS/hybrid search and indexing**
   - IVF_FLAT/IVF_PQ/IVF_SQ/IVF_RQ/IVF-HNSW variants with training parameters/quantization and fast search/prefiltering.
   - BM25 FTS over strings/lists/JSON fields, tokenizer models, hybrid vector+FTS fusion (RRF/MRR/linear combination/Cohere/open rerankers), batched query vectors/original score restoration.
   - Rich scalar indexes: BTree, bitmap, label-list, FM, zone map, n-gram, bloom, R-tree geo, plugin scalar index.

3. **SQL/DataFusion/API ecosystem**
   - DataFusion SQL engine, SQL/PGQ property graphs via `GRAPH_TABLE`, first-class function/computed-column provenance, materialized view refresh.
   - CLI with SQL executor/Flight SQL TLS/auth profiles; Python sync/async SDK, TypeScript SDK, Java SDK, REST/OpenAPI docs, mkdocs user/SDK docs; rich embedding/reranker provider ecosystem.
   - Enterprise remote backend via HTTP + Flight SQL + Job Registry/OAuth/prewarm/authz privileges; metrics/OpenTelemetry/job profiles.

## What AxionDB has that LanceDB does not

- General transactional SQL storage engine: WAL + LSM/RowStore/MVCC/PITR/snapshots/background compaction, SQL planner with joins/subqueries/CTEs/windows/aggregates and PGWire v3 extended protocol.
- Built-in Raft/multi-Raft table sharding + cross-shard 2PC, deterministic `SimEnv`/`SimNetwork` fault-injection DST, Kani proofs, zero-dependency kernel.
- PGWire SCRAM/TLS/RBAC/RLS/audit and sync RLS claims; encrypted storage with XChaCha20-Poly1305.
- Local-first sync (`axion-sync`) with query-driven CVR subscriptions/`AccessLost`, serializable read proofs/retry, schema catalogue/lenses, maintained views/aggregates, shared groups, TTL/eviction, E2EE/blind indexes/Paillier, multi-authority 2PC.
- Columnar `.axcol`, optional Arrow/DataFusion bridge, `.axion` schema codegen, multi-transport edge server (HTTP/chunked/WS/SSE/relay), TS client/browser, C/WASM FFI + NAPI, examples.

## Suggested roadmap if using LanceDB as reference

### P0 — Optional columnar/lakehouse table format + search module
- Add a columnar table-file layer (or adopt Arrow IPC/Parquet/Lance-style fragment layout) with manifests/snapshots, zero-copy add/drop/alter columns, table versions/tags/time-travel/cherry-pick, materialized/computed views, optimize/cleanup/checkpoint/prewarm maintenance.
- Add vector indexes (IVF_FLAT/PQ/SQ/HNSW variants with training/quantization) and scalar index types (bitmap/label-list/FM/zone-map/n-gram/bloom/R-tree) behind optional crates; add BM25 FTS, hybrid vector+FTS fusion, rerankers (RRF/MRR/linear/Cohere), query snapshots/read freshness.
- Add multimodal blob storage/streaming reads and embedding/reranker provider adapters + secrets/credential management; keep core zero-dep.

### P1 — SQL/DataFusion/lakehouse integration
- Integrate a vectorized Arrow/DataFusion execution path for columnar/lakehouse tables with filter pushdown, joins, SQL/PGQ property graphs over existing tables via `GRAPH_TABLE`, computed columns/first-class function registration/provenance, materialized view refresh.
- Add object-store backend (S3-compatible) + listing/namespace catalog integration and staged writes/WAL fusion/merge-insert/upsert/job state/progress/cancellation.
- Add streaming dataloader/permutation (shuffle/split/sort) and PyTorch/Polars/DuckDB/LangChain-style integrations; add CLI SQL executor/table writer/Flight SQL/auth profile + docs/OpenAPI.

### P2 — Distributed/enterprise/API ecosystem
- Add Enterprise-style remote HTTP/Flight SQL/Job Registry/OAuth/token cache/prewarm/authz subject-object-privilege API on top of our existing Raft/sharding/2PC/DST rather than a separate cluster; add per-job profiles/metrics/OpenTelemetry.
- Add Python sync/async, TypeScript, Java SDKs and REST/OpenAPI + mkdocs docs; add cross-language canonical wire fixtures and multimodal/object-store/embedding/reranker/staged-write/cancellation/query-parallelism benchmark/test suites.
- Add SQL/PGQ/table tag/cherry-pick/versioned snapshot features to our sync/query protocols where useful.

### Keep (do not regress)
- Deterministic Rust kernel/DST, Raft/multi-shard 2PC, SQL/PGWire/security/RLS/audit, E2EE/sync/declarative commits, columnar/Arrow/codegen, zero-dependency core; keep LanceDB-style columnar/search features optional and do not weaken transactional guarantees.

---

# XTDB vs AxionDB Gap Analysis & Backlog

> Source: read-only inspection of the XTDB checkout at `inspo/xtdb` in this
> repository (`/home/eva/Documents/code/axiondb/inspo/xtdb`). References below
> are relative to the repository root. No XTDB source was modified. XTDB is a
> Clojure/Kotlin/JVM codebase (Gradle multi-project, MPL-2.0), v2 architecture;
> `dev/doc/*.adoc` and `allium/*.allium` describe the architecture/specs.

## Summary

XTDB is an **immutable, bitemporal, log-centric SQL database** built on Apache
Arrow and object storage. It stores arbitrary nested documents/rows with
dynamic columns; every update is versioned in both **system time** (when the
fact was recorded) and **valid time** (when it is true in the business
domain), with SQL:2011-style temporal queries and the **XTQL** query language
besides SQL. Its "inside-out" architecture treats a durable log (e.g. Kafka or
local log) as the coordination point and an object store (local/S3/Azure/GCS)
as the durable state: a single elected leader per database indexes source-log
transactions into an in-memory live index and flushes L0 Arrow files; an
immutable LSM **trie** keyed by IID (16-byte entity key) then system-time
descending is compacted by all nodes deterministically (compaction/GC need no
coordination because output is byte-identical), with leader election/term
fencing in the replica log and no Raft/Paxos quorum. Queries merge the LSM
trie and live index to reconstruct bitemporal history. XTDB is strictly
serializable, uses asynchronous non-interactive transactions with tickets,
and exposes PGWire, ADBC, Flight SQL, JDBC and in-process Clojure APIs;
supports external CDC sources (Postgres logical replication, Kafka Connect),
multi-database attach/detach, authn/authz/OIDC, backup/restore, metrics, and
an extensive test suite including simulation/property tests, TPC-H and
datasets (EDGAR/GLEIF).

AxionDB overlaps in SQL/PGWire, MVCC/PITR, WAL/LSM, object storage absent,
columnar/Arrow bridge, Raft/sharding/2PC, deterministic DST, sync/E2EE, but has
no true bitemporal model (system+valid time), XTQL, log-centric object-store
architecture, immutable Arrow trie, dynamic schemaless documents, external CDC
sources, ADBC/Flight SQL/JDBC or SQL:2011 temporal SQL semantics.

## Source references (XTDB)

| Topic | Reference paths |
| --- | --- |
| Product overview/architecture diagram/license | `inspo/xtdb/README.adoc`, `docs/positioning.md`, `img/` |
| Architecture docs/tour/leader election/query lifecycle | `inspo/xtdb/dev/doc/` — `high-level-tour.adoc`, `query_and_access_patterns.adoc`, `evaluating-index-strategies.adoc`, `coroutines.adoc`, `memory.md`, `recency-cells.md`, `types.md`, `types.md`, `GLOSSARY.md` (in `dev/`), `dev/README.adoc`, `dev/CODING.adoc` |
| Behavioral specs (Allium) | `inspo/xtdb/allium/` (`live-index.allium`, `database-lifecycle.allium`, `log-processor-lifecycle.allium`, `memory-hash-trie.allium`), `dev/doc/*.allium` (`db.allium`, `tx.allium`, `trie-cat.allium`, `compaction.allium`, `gc.allium`, `block-gc.allium`, `pgsrc.allium`) |
| Core API/Kotlin types/JDBC/Arrow/time/types | `inspo/xtdb/api/src/main/kotlin/xtdb/` (`api/`, `arrow/`, `database/`, `jdbc/`, `time/`, `types/`, `util/`), `api/src/main/clojure/xtdb/` (`next/`, `serde/`, `mirrors/`), `api/src/main/proto/xtdb/proto/basis.proto` |
| SQL parser/planner/operators/expressions | `inspo/xtdb/core/src/main/antlr/xtdb/antlr/` (`Sql.g4`, `SqlLexer.g4`), `core/src/main/clojure/xtdb/sql.clj`, `sql/parse.clj`, `logical_plan.clj`, `rewrite.clj`, `expression.clj`, `expression/` (`constraints.clj`, `list.clj`, `macro.clj`, `map.clj`, `pg.clj`, `temporal.clj`, `uri.clj`, `walk.clj`), `operator.clj`, `operator/` (`apply.clj`, `distinct.clj`, `group_by.clj`, `join.clj`, `let.clj`, `list.clj`, `order_by.clj`, `patch.clj`, `project.clj`, `rename.clj`, `scan.clj`, `select.clj`, `set.clj`, `sort.clj`, `table.clj`, `top.clj`, `unnest.clj`, `window.clj`) |
| XTQL parser/AST/planner | `inspo/xtdb/core/src/main/clojure/xtdb/xtql.clj`, `xtql/ast.clj`, `xtql/plan.clj`, docs in `docs/src/content/docs/xtql/`, `docs/src/content/docs/reference/main/xtql/` |
| Document/type/Arrow encoding | `inspo/xtdb/core/src/main/clojure/xtdb/types.clj`, `core/src/main/kotlin/xtdb/types/`, `core/src/main/kotlin/xtdb/arrow/` (`ArrowFileLoader.kt`, `ArrowUnloader.kt`, `ConformingUnloader.kt`, `DenseUnionVector.kt`, `FixedSizeListVector.kt`, `KeywordVector.kt`, etc.), `core/src/main/proto/xtdb/cols/proto/cols.proto` |
| Storage/buffer pool/object store | `inspo/xtdb/core/src/main/clojure/xtdb/buffer_pool.clj`, `cache.clj`, `object_store.clj`, `core/src/main/kotlin/xtdb/storage/` (`BufferPool.kt`, `LocalStorage.kt`, `MemoryStorage.kt`, `RemoteBufferPool.kt`, `RequestTimeout.kt`), `api/src/main/kotlin/xtdb/api/storage/` |
| Trie/LSM/metadata/compaction/GC | `inspo/xtdb/core/src/main/kotlin/xtdb/trie/` (`HashTrie.kt`, `ArrowHashTrie.kt`, `MemoryHashTrie.kt`, `StreamingIidTrie.kt`, `PageTrieWriter.kt`, `LiveTrieWriter.kt`, `DataFileWriter.kt`, `MetadataFileWriter.kt`, `RecencyCells.kt`, `RecencyRange.kt`, `Bucketer.kt`, `EventOp.kt`, `TrieCatalog.kt`, `Trie.kt`), `core/src/main/clojure/xtdb/trie.clj`, `trie_catalog.clj`, `block_catalog.clj`, `block_tables.clj`, `metadata.clj`/`core/src/main/kotlin/xtdb/metadata/`, `compactor/` (`Compactor.kt`, `CompactionMerge.kt`, `OutWriter.kt`, `PageTree.kt`), `clojure/xtdb/compactor.clj`, `compactor/job_calculator.clj`, `garbage_collector/` (`BlockGarbageCollector.kt`, `TrieGarbageCollector.kt`), `core/src/main/proto/xtdb/trie.proto`, `meta/block/proto/block.proto` |
| Indexer/live index/leader/follower/log processors | `inspo/xtdb/core/src/main/kotlin/xtdb/indexer/` (`LogProcessor.kt`, `LeaderLogProcessor.kt`, `FollowerLogProcessor.kt`, `SourceLogProcessor.kt`, `SourceLogTxIndexer.kt`, `ExternalSourceProcessor.kt`, `LiveIndex.kt`, `LiveTable.kt`, `BlockCutter.kt`, `BlockFlusher.kt`, `CrashLogger.kt`, `OpIndexer.kt`, `RelationIndexer.kt`, `ReplicaLogAppender.kt`, `PendingBlock.kt`, `TxResolver.kt`, `ElectionDriver.kt`, `TemporalMetadataCalculator.kt`, `Snapshot.kt`, `DatabaseSnapshot.kt`, `TableSnapshot.kt`), `core/src/main/clojure/xtdb/indexer/` if present via refs, `core/src/main/clojure/xtdb/log.clj`, `log_tables.clj` |
| Bitemporal resolution/temporal SQL | `inspo/xtdb/core/src/main/kotlin/xtdb/bitemporal/` (`PolygonCalculator.kt`, `Polygon.kt`, `Ceiling.kt`), `core/src/main/clojure/xtdb/expression/temporal.clj`, `docs/src/content/docs/about/time-in-xtdb.md`, `docs/src/content/docs/about/txs-in-xtdb.md`, `docs/src/content/docs/reference/main/stdlib/temporal.mdx`, `docs/src/content/docs/reference/main/sql/queries.md`, `docs/src/content/docs/reference/main/xtql/queries.md` |
| Transactions/tx ops/store types/proto | `inspo/xtdb/core/src/main/kotlin/xtdb/tx/` (`TxOp.kt`, `TxWriter.kt`), `core/src/main/clojure/xtdb/query.clj`, `core/src/main/kotlin/xtdb/api/` (`Xtdb.kt`, `ICursor.kt`, `ResultCursor.kt`, `IngestNode.kt`, `Remote.kt`, `ServerConfig.kt`, `IndexerConfig.kt`, `CompactorConfig.kt`, `GarbageCollectorConfig.kt`, `FlightSql.kt`, `AdbcDriverFactory.kt`, `Authenticator.kt`, `PasswordHash.kt`), `core/src/main/proto/xtdb/log/proto/log.proto`, `replica-log.proto`, `database/proto/db.proto` |
| PGWire/ADBC/Flight SQL/JDBC/frontends | `inspo/xtdb/core/src/main/clojure/xtdb/pgwire.clj`, `pgwire/io.clj`, `core/src/main/kotlin/xtdb/pgwire/`, `core/src/main/kotlin/xtdb/pg/` (`codec/`), `core/src/main/clojure/xtdb/adbc.clj`, `core/src/main/kotlin/xtdb/api/FlightSql.kt`, `core/src/main/clojure/xtdb/flight_sql.clj`, `core/src/main/kotlin/xtdb/flight_sql/`, `core/src/main/clojure/xtdb/remote.clj`, `main/` |
| Authn/authz/OIDC/security | `inspo/xtdb/core/src/main/kotlin/xtdb/authz/`, `core/src/main/clojure/xtdb/authn.clj`, `docs/src/content/docs/ops/config/authentication.md`, `ops/config/authentication/oidc.md`, `ops/config/authorization.md`, `SECURITY.md` |
| Multi-database attach/detach/database catalog | `inspo/xtdb/core/src/main/kotlin/xtdb/database/` (`DatabaseCatalog.kt`, `Database.kt`, `DatabaseLogs.kt`, `DatabasePartition.kt`, `PartitionState.kt`, `PartitionStorage.kt`, `PartitionValue.kt`), `docs/src/content/docs/about/dbs-in-xtdb.md`, tests `src/test/clojure/xtdb/sql/multi_db_test.clj` |
| External sources/CDC/Kafka/Postgres | `inspo/xtdb/modules/kafka/` (`kafka.clj`, `api/log/KafkaCluster.kt`, `kafka/connectsrc/`), `modules/postgres-source/` (`PostgresSource.kt`, `PgIndexer.kt`, `PgOutputMessage.kt`, `DirectMirror.kt`, `PostgresDriver.kt`, `ResilientDriver.kt`, `ReconnectingStream.kt`), `docs/src/content/docs/ops/external-sources/`, `kafka-connect/`, `postgres/`, `dev/doc/pgsrc.allium` |
| Cloud storage/deployment/ops | `inspo/xtdb/modules/aws/`, `modules/azure/`, `modules/google-cloud/`, `aws/`, `azure/`, `google-cloud/`, `docker/`, `docker-compose.yml`, `docker-bake.hcl`, `docs/src/content/docs/ops/` (`config.md`, `config/storage.md`, `config/log.md`, `config/log/kafka.md`, `config/monitoring.md`, `maintenance.md`, `backup-and-restore/`, `troubleshooting.md`) |
| Monitoring/metrics/health/export | `inspo/xtdb/core/src/main/clojure/xtdb/metrics.clj`, `healthz.clj`, `tracer.clj`, `export.clj`, `monitoring/` (`dev-dashboards/`, `public-dashboards/`), `core/src/main/kotlin/xtdb/Metrics.kt`, `Tracer.kt` |
| Query engine/vectorized Arrow execution | `inspo/xtdb/core/src/main/kotlin/xtdb/expression/`, `expression/map/`, `operator/`, `operator/` subdirs (`apply/`, `distinct/`, `join/`, `scan/`, `set/`), `query/`, `segment/` (`BufferPoolSegment`), `vector/` (Clojure `reader.clj`, `writer.clj`), `core/src/main/kotlin/xtdb/arrow/agg/` |
| Drivers/language tests/examples | `inspo/xtdb/lang/` (`rust/`, `python/`, `js/`, `dotnet/`, `elixr/`), `docs/src/content/docs/drivers/` (`java.md`, `kotlin.md`, `clojure.md`, `python.md`, `nodejs.md`, `go.md`, `c.md`, `csharp.md`, `elixir.md`, `php.md`, `ruby.md`), `docs/src/content/docs/adbc/`, `quickstart/`, `tutorials/` |
| Testing/benchmarks/simulations/datasets | `inspo/xtdb/src/test/clojure/xtdb/` (wide suite: `as_of_test.clj`, `authn_test.clj`, `authz_test.clj`, `compactor_test.clj`, `compactor_recency_branching_test.clj`, `block_boundary_test.clj`, `block_tables_test.clj`, `buffer_pool_test.clj`, `database_test.clj`, `indexer_test.clj`, `indexer/` live index/table, `log_test.clj`, `metadata_test.clj`, `mixed_iid_encoding_test.clj`, `operator/`, `pgwire/`, `pgwire_test.clj`, `query_test.clj`, `sql/`, `temporal_test.clj`, `tpch_test.clj`, `trie_test.clj`, `trie_catalog_test.clj`, `vector/`, `xtql/`, `xtql_test.clj`, `datasets/edgar*`, `bench/auctionmark_test.clj`), `src/test/kotlin/xtdb/` (`NodeSimulationTest`, `DeterministicDispatcherTest`, `SimulationTestBase`, `FlightSql*`, `aws/`, `azure/`, `catalog/`, `jdbc/`), `core/src/test/kotlin/xtdb/` simulation tests, `modules/bench/` (benchmarks/cloud scripts/dashboards), `modules/datasets/` (EDGAR/GLEIF), `testFixtures/`, `build.gradle.kts` test tags (`property`, `integration`, `s3`, `azure`, `google-cloud`, `slt`, `jdbc`), `.circleci/`, `.github/workflows/` |

## Comparison

| Dimension | XTDB (`inspo/xtdb`) | AxionDB today |
| --- | --- | --- |
| Temporal/data model | Immutable bitemporal database: every row/entity has system time (recorded) and valid time (business validity), SQL:2011 temporal queries + `AS OF`/basis, full history audit without backups/snapshots, dynamic nested documents/columns, XTQL + SQL. | Relational typed tables/rows with SQL, MVCC/PITR/snapshots and optional columnar/Arrow bridge; no dual system+valid time model, no SQL:2011 temporal syntax or arbitrary historical/valid-time querying per entity, no XTQL or schemaless dynamic documents. |
| Storage/architecture | Log-centric "inside-out": source log + replica log (Kafka or local) and object store (local/S3/Azure/GCS) as golden stores; leader indexes into in-memory live index; Arrow L0 blocks; immutable LSM hash trie keyed by IID then system-time desc; deterministic parallel compaction (branching factor 4) and GC; nodes coordinate only via log/object store. | WAL + LSM SSTables/RowStore/MVCC/PITR/snapshots/background compaction/encrypted env/O_DIRECT/io_uring; no log-as-coordination-point architecture, object-store primary storage, immutable Arrow LSM trie, live-index + block-flush pipeline, or coordination-free deterministic compaction/GC. |
| Transactions/consistency | Strictly serializable; asynchronous non-interactive transactions submitted to log with tx ticket (tx-id/system-time); read-your-writes via await-token/snapshot-token; leader election/fencing through replica log (no Raft/Paxos quorum); crash/restart recovery; `ERASE` (true deletion) vs delete; DML expanded eagerly at submit. | MVCC/PITR/WriteBatch atomicity, synchronous SQL auto-commit/group commit, built-in Raft/multi-Raft sharding + cross-shard 2PC, sync read proofs/retry, 2PC durability; no async ticket-based tx log, log-mediated leader election/fencing, snapshot-token/await-token basis model, or `ERASE` distinct from delete. |
| SQL/query capabilities | Full SQL dialect via ANTLR + relational-algebra logical plan/rewriter, temporal SQL, joins/subqueries/grouping/windows/operators, vectorized Arrow expression/operator engine, XTQL query language (logic variables, pipelines, temporal operators, pull/subqueries), query over live index + LSM trie; read-only/secondary nodes. | Custom SQL subset with cost planner/joins/subqueries/CTEs/windows/aggregates, row-at-a-time execution under lock, single-node query execution; no Arrow-native vectorized operator engine, temporal SQL, XTQL, log-trie query integration, or read-only-secondary model. |
| Protocols/drivers | PGWire (preferred), ADBC (Arrow Database Connectivity), Flight SQL, JDBC, in-process Clojure; Python/Node/Go/Rust/C/C#/Elixir/PHP/Ruby drivers via PGWire/ADBC docs; HTTP?/curl tutorials; language test projects. | PGWire v3 simple/extended, HTTP/chunked/WS/SSE sync server/relay, TS client/browser, C/WASM FFI + NAPI; no ADBC, Flight SQL, JDBC, Go/Java/Python/etc. drivers or XTQL query APIs. |
| Schema/types/Arrow | Apache Arrow columnar representation; dynamic/schemaless docs with nested lists/structs/maps/sets, union/types; SQL types + keywords/extension vectors; Arrow IPC/file loading/unloading; `information_schema`; schema-on-write dynamic columns. | Typed relational columns (int/key/text/bytes/etc.) + `.axcol` columnar and optional Arrow bridge; no dynamic arbitrary nested document model, Arrow-native execution/storage, Arrow IPC load/unload, or SQL `information_schema` parity. |
| External sources/CDC | First-class external-source databases (Postgres logical replication, Kafka Connect), tx-id from leader, resume tokens, CDC metadata, rejection of direct submit on external-source DBs; Kafka module as log/CDC; dataset ingestion. | No external CDC sources or Postgres/Kafka logic-replication mirroring; sync protocol/CVR and WAL exist but no CDC consumer/log schema or external-source DB lifecycle. |
| Auth/security | Authn/authz, OIDC integration, password hashing, per-db authorization, TLS config, security policy; row-level/RLS not highlighted. | PGWire SCRAM/TLS/RBAC/RLS/audit logs, sync RLS claims, E2EE/blind indexes/Paillier, encrypted env; broader row/sync security than XTDB, but no OIDC provider integration or XTDB-style per-db auth config. |
| Ops/cloud/monitoring/backup | AWS/Azure/GCP object-store modules and deployment stacks, Docker/Kubernetes-ready, config YAML, monitoring dashboards/metrics/health/tracing, backup-and-restore docs, maintenance/GC, export; Kafka/log config; read-only nodes. | CLI `serve`/`sim`/`bench`, metrics JSON/Prometheus/HTTP, PGWire audit, snapshots/PITR, deterministic DST; no cloud object-store deployment stacks, backup-and-restore CLI, dashboards/tracing, maintenance/GC controls, or OIDC configuration. |
| Testing/specs/benchmarks | Large JUnit/Clojure/Kotlin suite: SQL logic tests, TPC-H, bitemporal/as-of/temporal tests, PGWire protocol/driver compatibility (pgjdbc, pg2, postgrex, EF Core, DBeaver, Grafana, Metabase), vector/operator/compactor/trie tests, simulation/property tests, AWS/Azure/GCP/Kafka/Postgres integration tests, auctionmark benchmarks, EDGAR/GLEIF datasets, Allium behavioral specs. | Strong deterministic Rust DST/fuzz/Kani/pinned wire/query oracle/crash matrix + workspace/examples tests; no TPC-H/logic/SQL:2011 temporal suite, DB-driver compatibility matrix, cloud integration tests, property-based simulation of compaction/GC, or executable behavioral specs. |

## What XTDB has that AxionDB does not

1. **True bitemporal semantics and temporal SQL/XTQL**
   - System time + valid time per entity/row, immutable history, `AS OF`/basis queries, corrections/backtesting, SQL:2011 temporal syntax and temporal stdlib, `ERASE` vs delete.
   - Arbitrary nested dynamic documents/columns with Arrow-based types and `information_schema`.

2. **Log-centric cloud-native architecture**
   - Source/replica logs + object store as golden stores; single leader per database with term fencing via log, followers, live index, Arrow L0 blocks, immutable LSM hash trie keyed by IID/system-time, deterministic parallel compaction/GC, crash recovery, read-only secondary nodes.
   - Strictly serializable transactions with tx tickets, snapshot/await tokens, eager DML expansion, async non-interactive model.

3. **Query engine/languages/protocols**
   - Vectorized Arrow expression/operator engine and relational-algebra planner/rewriter; XTQL alongside SQL; PGWire, ADBC, Flight SQL, JDBC and multi-language drivers; `COPY`/export/backup-restore.

4. **External sources/ops/specs**
   - Postgres logical-replication and Kafka Connect external-source databases with resume tokens; cloud modules/deploy stacks for AWS/Azure/GCP; OIDC auth; monitoring dashboards; TPC-H/driver-compat/simulation/property tests and Allium executable behavioral specs; EDGAR/GLEIF datasets and auctionmark benchmarks.

## What AxionDB has that XTDB does not

- Built-in Rust single-threaded durable Raft + multi-Raft table sharding + cross-shard 2PC, with deterministic `SimEnv`/`SimNetwork` fault-injection DST and Kani proofs; XTDB relies on external log/object store and a single leader per database, with compaction determinism rather than consensus protocol.
- Sync/local-first stack: query-driven CVR subscriptions/`AccessLost`, serializable read proofs/retry, schema catalogue/lenses, maintained views/aggregates, shared groups, TTL/eviction, E2EE/blind indexes/Paillier, multi-authority 2PC.
- PGWire SCRAM/TLS + RBAC/RLS + audit + encrypted storage env, `.axcol`/optional Arrow/DataFusion bridge, `.axion` codegen, multi-transport edge server (HTTP/chunked/WS/SSE/relay), TS client/browser, C/WASM FFI + NAPI, SQL examples.
- Zero-dependency Rust kernel crates and deterministic simulation/verification focus; XTDB is JVM/Clojure/Kotlin with external dependencies.

## Suggested roadmap if using XTDB as reference

### P0 — Bitemporal model + temporal queries
- Add system-time + valid-time versioning to rows/tables (append-only events/versions, valid-time ranges, current/as-of/history queries) with SQL:2011 temporal syntax (`FOR SYSTEM_TIME`/`FOR VALID_TIME`/`AS OF` equivalents) and a basis/snapshot token for repeatable reads.
- Add immutable history retention/`ERASE`/retention policies, dynamic nested document/JSON columns with Arrow-compatible typing, and `information_schema`/history metadata views; add temporal sync/query lens support.

### P1 — Log-centric columnar/object-store engine
- Add an optional object-store-backed, log-centric columnar engine path: append-only source/replica log abstractions, Arrow block files, immutable LSM/trie index for versions, live in-memory index, deterministic parallel compaction/GC, crash recovery and read-only secondary nodes.
- Add async ticket-based non-interactive transactions with snapshot/await tokens and eager DML expansion; preserve existing MVCC/PITR/Raft/2PC semantics and deterministic DST as the transactional core.
- Add a vectorized Arrow expression/operator execution layer (align with LanceDB/DuckDB backlog), XTQL-like query language or SQL temporal extensions, and ADBC/Flight SQL/JDBC protocol frontends.

### P2 — External sources/cloud/ops/ecosystem
- Add external-source databases with Postgres logical replication and Kafka/Kafka-Connect CDC, resume tokens, CDC metadata, external-source lifecycle; add cloud object-store modules/deploy configs for S3/Azure/GCS.
- Add OIDC/enterprise authn/authz configuration, backup/restore/export/maintenance/GC tooling, monitoring dashboards/tracing/read-only nodes; add multi-language driver compatibility tests, TPC-H/SQL-logic/temporal/property/simulation tests, EDGAR/GLEIF-style datasets and Allium-style executable behavioral specs.

### Keep (do not regress)
- Deterministic Rust kernel/DST, Raft/multi-shard 2PC, SQL/PGWire/security/RLS/audit, E2EE/sync/declarative commits, columnar/Arrow/codegen, zero-dependency core; keep bitemporal/columnar/object-store pieces optional so the transactional/sync guarantees remain intact.

---

# QuestDB vs AxionDB Gap Analysis & Backlog

> Source: read-only inspection of the QuestDB checkout at `inspo/questdb` in this
> repository (`/home/eva/Documents/code/axiondb/inspo/questdb`), commit
> `dfa0af4` (README benchmarks describe QuestDB 10.0 / 9.3.3). References below
> are relative to the repository root. No QuestDB source was modified. QuestDB
> is a Java 25 zero-GC codebase with C++/Rust hot paths (Apache-2.0).

## Summary

QuestDB is a **low-latency time-series database** built around
memory-mapped, time-partitioned columnar storage (Cairo), a parallel
write-ahead log (WAL) with out-of-order (O3) commit and deduplication,
SIMD- and JIT-accelerated vectorized query execution, and time-series SQL
extensions (`SAMPLE BY`, `LATEST ON`/`LATEST BY`, `ASOF JOIN`, `LT JOIN`,
`SPLICE JOIN`, `WINDOW JOIN`, `HORIZON JOIN`, time intervals). It ingests via
InfluxDB Line Protocol (ILP over TCP/HTTP) and the new **QWP** binary columnar
WebSocket protocol (writes and Arrow reads), and serves SQL over PGWire (with
multiple driver compatibility tests) and HTTP/JSON/CSV/Parquet, plus a web
console and REST endpoints. Storage is tiered: native columnar partitions and
Apache Parquet (converted via `ALTER TABLE`, or created directly), with
QuestDB Enterprise automatically tiering cold partitions to object storage.
It supports materialized views, live views (incrementally maintained window
views), row expiry (`EXPIRE ROWS`), n-dimensional arrays, symbol tables with
bitmap/posting/covering/FSST indexes, multiple commit modes (`nosync`
default, `sync`, `async`, `adaptive` with WAL durability + save-point
recovery + torn-file detection), crash/fuzz/durability testing, and
multi-language driver compatibility suites.

AxionDB is a general-purpose row/transactional SQL DB with MVCC/PITR,
Raft/sharding/2PC, PGWire security/RLS/audit, sync/E2EE, columnar `.axcol` and
optional Arrow bridge. QuestDB is focused on time-series ingestion/query
performance, time-partitioned columns, WAL/O3/dedup, time-series SQL, Parquet
tiering, live/materialized views, ILP/QWP ingestion protocols, JIT/SIMD
execution and zero-GC memory management.

## Source references (QuestDB)

| Topic | Reference paths |
| --- | --- |
| Product overview/features/ingress-egress/benchmarks/enterprise | `inspo/questdb/README.md`, `inspo/questdb/CLAUDE.md` (symlinked `AGENTS.md`), `CONTRIBUTING.md`, `SECURITY.md`, `pom.xml`, `core/pom.xml`, `core/README.md`, `benchmarks/` |
| Storage engine (Cairo), tables/partitions/columns/commit | `inspo/questdb/core/src/main/java/io/questdb/cairo/` (`TableWriter*`, `TableReader*`, `TableMetadata*`, `ColumnType*`, `PartitionBy*`, `BitmapIndex*`/`idx/`, `SymbolMap*`, `PageFrame*`, `frm/`, `file/`, `mig/`, `pool/`, `security/`, `sql/`, `view/`, `arr/`, `map/`, `vm/`, `wal/`, `idx/`, `mv/`, `lv/`) |
| WAL/O3/dedup/adaptive commit | `inspo/questdb/core/src/main/java/io/questdb/cairo/wal/`, `core/src/main/java/io/questdb/cairo/idx/`, `core/src/main/java/io/questdb/tasks/`, `docs/adaptive-commit-mode.md`, `docs/adaptive-commit-internals.md` |
| Symbol/bitmap/posting/covering indexes & FSST | `inspo/questdb/core/src/main/java/io/questdb/cairo/idx/` (`BitmapIndex*`, `PostingIndex*`, `Covering*`, `FSSTNative.java`, `POSTING_INDEX_CHAIN_DESIGN.md`, `SplitBlockBloomFilter.java`), native C under `core/src/main/c/` |
| SQL engine/parser/planner/optimiser/JIT | `inspo/questdb/core/src/main/java/io/questdb/griffin/` (`engine/`, `engine/functions/` (array, bin, bool, cast, catalogue, columns, conditional, date, decimal, eq, finance, geo, geohash, groupby, json, lock, long128, long256, lt, math, metadata, regex, str, table, uuid, window), `engine/groupby/` (`hyperloglog/`, `vect/`), `engine/join/`, `engine/lv/`, `engine/ops/`, `engine/orderby/`, `engine/table/` (`parquet/`), `engine/union/`, `engine/window/`, `model/`, `optimiser/`, `plan/`, `bind/`, `codegen/`), `core/src/main/java/io/questdb/jit/`, native JIT C in `core/src/main/c/share/jit/` |
| Ingress/egress protocols | `inspo/questdb/core/src/main/java/io/questdb/cutlass/` — `line/` (ILP), `qwp/` (QWP binary columnar WebSocket), `pgwire/`, `http/`, `json/`, `parquet/`, `text/`, `auth/`, `cutlass/Services.java` |
| Parquet/Rust native layers | `inspo/questdb/core/rust/qdbr/` (`src/ffi/`, `src/parquet*`, `tests/`, `benches/`), `core/rust/qdb-core/` (`col_type.rs`, `cairo.rs`, `dedup_key.rs`, `wal_lock.rs`), `core/rust/qdb-parquet-meta/` (`footer.rs`, `row_group.rs`, `writer.rs`, `qdb_meta.rs`, `reader.rs`), `core/rust/parquet2/`, `core/rust/parquet-format-safe/`, `core/rust/qdb-sqllogictest/`, `docs/parquet-metadata.md` |
| Native C/C++/SIMD/lib | `inspo/questdb/core/src/main/c/` (`share/fsst`, `share/jit`, `share/pdqsort`, `share/simdjson`, `share/vcl`, `share/jemalloc`, `share/asmlib`, `share/async-profiler`, `share/zlib`, `linux/`, `osx/`, `freebsd/`, `windows/`, `aarch64/`), `core/CMakeLists.txt` |
| Materialized views/live views/row expiry | `inspo/questdb/core/src/main/java/io/questdb/cairo/mv/`, `cairo/lv/` (live-view state/checkpoint/repair/refresh), `cairo/view/`, `griffin/engine/lv/`, `docs/row-expiry-limitations.md` |
| Types/arrays/JSON/geo/finance functions | `inspo/questdb/core/src/main/java/io/questdb/cairo/ColumnType.java`, `cairo/arr/`, `std/json/`, `griffin/engine/functions/array/`, `geo/`, `geohash/`, `finance/`, `json/`, `long128/`, `long256/`, `decimal/` |
| Security/auth/TLS/read-only user | `inspo/questdb/core/src/main/java/io/questdb/cairo/security/`, `cutlass/auth/`, `cutlass/pgwire/ReadOnlyUsersAwareSecurityContextFactory.java`, `cutlass/http/*Authenticator*`, `SECURITY.md` |
| Metrics/monitoring/logging | `inspo/questdb/core/src/main/java/io/questdb/metrics/`, `core/src/main/java/io/questdb/log/`, `cutlass/http/HttpMetrics*`/`pgwire/PGMetrics.java` (via `metrics/`), `ci/` dashboards if present |
| Configuration/docker/packaging | `inspo/questdb/core/conf/`, `core/Dockerfile`, `core/src/main/bin/`, `pkg/`, `win64svc/`, `artifacts/`, `ci/docker-release-pipeline.yml`, `ci/ami-market-pipeline.yml`, `pom.xml` |
| Tests/fuzzing/SQL logic/driver compat | `inspo/questdb/core/src/test/java/io/questdb/test/` (`cairo/` incl. `o3/`, `wal/`, `mv/`, `lv/`, `fuzz/`, `crash/`, `parquet/`, `covering/`, `idx/`, `security/`, `wm/`; `cutlass/` incl. `http/`, `line/`, `pgwire/`, `qwp/`, `json/`, `parquet/`, `websocket/`, `text/`; `griffin/`, `griffin/engine/`, `griffin/fuzz/`, `jit/`, `lifecycle/`, `metrics/`, `sql/`, `sqllogictest/`, `std/`), `core/src/test/java/...` (~3,400 test source files), `core/src/test/resources/`, `compat/src/test/` (`python/`, `golang/`, `csharp/`, `php/`, `R/`, `nodejs-*`, `rust-sqlx/`, `rust-tokio/`, `qwp/`), `ci/test-fuzz.yml`, `ci/test-fuzz-adaptive.yml`, `ci/test-hosted-pipeline.yml`, `ci/test-pipeline.yml` |
| Durability/crash testing tooling | `inspo/questdb/tools/durability/` (`README.md`, `crash-consistency-pkill.sh`, `power-cut-dmflakey.sh`, `vm/` QEMU/dm-log-writes harness, `vm/guest/`, `vm/test/`, `run-flush-sweep.sh`, `run-sf-replay.sh`) |
| Benchmarks/CI/contributor tooling | `inspo/questdb/benchmarks/` (`src/main/java/org/questdb`, `src/main/python/insert_bench.py`), `artifacts/tsbs/`, `artifacts/rust/`, `artifacts/kafka/`, `artifacts/dbeaver/`, `ci/incremental_compile.py`, `ci/diff_coverage.py`, `find_unterminated_logs.py`, `examples.manifest.yaml` |

## Comparison

| Dimension | QuestDB (`inspo/questdb`) | AxionDB today |
| --- | --- | --- |
| Primary model | Time-series SQL database: append-oriented events with designated timestamp, time-partitioned memory-mapped columnar tables, symbol/dense columns, arrays/geo/finance types, high-rate out-of-order ingestion, time-series SQL extensions, materialized/live views, Parquet tiering. | General-purpose relational transactional DB: typed row/table SQL with joins/subqueries/CTEs/windows/planner, MVCC/PITR/snapshots, optional columnar `.axcol`/Arrow bridge; no designated-timestamp time partitions, append-optimized columnar storage, or time-series SQL extensions. |
| Ingestion/protocols | Parallel WAL + ILP (TCP/HTTP) + QWP binary columnar WebSocket (writes + Arrow reads) + HTTP/CSV/JSON/Parquet; deduplication, exactly-once, out-of-order (O3) commit, schema changes while streaming; first-party/community clients and driver compat matrix. | PGWire v3 simple/extended writes, HTTP/chunked/WS/SSE sync server/relay, TS client/browser, C/WASM FFI + NAPI; no ILP/QWP/columnar binary ingest, no time-series dedup/O3 commit, no large driver-compat matrix. |
| Storage/commit durability | Memory-mapped time-partitioned columns, symbol maps, bitmap/posting/covering/FSST indexes, parallel WAL, `nosync`/`sync`/`async`/`adaptive` commit modes (adaptive = WAL durable + lazy table apply + two save points + torn-file checksums), O3 partition rewrite, Parquet partitions with custom metadata/row-group stats/pruning, Parquet create/convert, `EXPIRE ROWS`, `DROP PARTITION` (no row DELETE). | WAL + LSM SSTables/RowStore/MVCC/PITR/snapshots/background compaction/encrypted env/O_DIRECT/io_uring; has row DELETE/UPDATE, transactions, 2PC; no memory-mapped time-partitioned columnar tables, symbol indexes/FSST, O3 commit/dedup, selectable commit modes/save points, Parquet partition metadata/row-group pruning, row expiry. |
| Query execution | SIMD + JIT-compiled filters; vectorized group-by/aggregates/joins/order-by; parallel multi-core query execution; time-series operators (`SAMPLE BY`, `LATEST ON/BY`, `ASOF`, `LT`, `SPLICE`, `WINDOW`, `HORIZON` joins, intervals); finance/geo/time functions; `EXPLAIN`; SQL logic tests; JIT filters with x86-64/ARM64. | Row-at-a-time SQL interpreter/executor under lock, single-core execution, cost planner/equality+range indexes, joins/subqueries/CTEs/windows; no SIMD/JIT filters, parallel query execution, vectorized group-by/joins, or time-series operators (SAMPLE BY/LATEST/ASOF/WINDOW/HORIZON). |
| Views/aggregations | Materialized views aggregated by time slice, live views incrementally maintained in memory with checkpoints/repair/refresh, row expiry policies; high-cardinality symbol/aggregate functions (HyperLogLog). | Maintained sync materialized views/aggregate projections on `axion-sync`; no server-side time-slice materialized views, live/incremental window views with checkpoint/repair, or expiry policies. |
| Types/SQL dialect | Dense set: SYMBOL, VARCHAR/STRING, CHAR, UUID, IPv4, LONG128/256, GEOHASH, DECIMAL widths, n-dimensional arrays (typed dimensionality), JSON/JSONB helpers, finance/geo functions, `expr::TYPE` casts, time intervals, `${}`? (see docs), no joins? (it has joins/ASOF etc.). | Common scalar/key/text/bytes/types + SQL expressions; no n-dimensional arrays, geographic/finance types/functions, DECIMAL widths? (check), `::` cast ergonomics parity, or time-series functions. |
| Distributed/cloud | Single-node OSS with time-partitioned storage and Parquet tiering; QuestDB Enterprise adds automatic cold-partition object-storage tiering/other features (not in OSS); no built-in consensus/Raft/sharding in OSS view. | Built-in Rust Raft/multi-Raft table sharding + cross-shard 2PC, deterministic DST/Kani, sync multi-authority 2PC; no Parquet cold-tier object storage or time-series partitioning/sharding. |
| Security/observability | HTTP/PGWire authentication, TLS, read-only user security context, metrics endpoints/logging, credentials config; smaller SQL security surface than Axion (no RBAC/RLS/audit/E2EE). | PGWire SCRAM/TLS/RBAC/RLS/audit logs, sync RLS claims, E2EE/blind indexes/Paillier, encrypted storage, structured JSON/Prometheus/HTTP metrics; broader security/encryption than QuestDB OSS. |
| Ops/ecosystem/tooling | Docker/AMI/Windows service/binaries, web console, REST/HTTP API, TSBS/bench harnesses, pricing/perf benchmarks, multi-language driver compat tests, SQL logic tests, continuous fuzz/adaptive-crash soak, QEMU dm-log-writes durability battery, zero-GC Java + C++/Rust native toolchain. | CLI `sim`/`bench`/`serve`, examples, deterministic DST/Kani/fuzz/pinned wire/query oracle/crash matrix, multi-transport edge server/relay/TS/FFI/NAPI; no web console, ILP/QWP clients, TSBS-style ingest benchmarks, driver-compat matrix, or power-cut VM durability harness. |

## What QuestDB has that AxionDB does not

1. **Time-series storage engine and commit pipeline**
   - Memory-mapped time-partitioned columnar tables, designated timestamps, symbol maps, column types incl. n-dimensional arrays/decimal widths/UUID/IPv4/LONG128/LONG256/GEOHASH/JSON helpers.
   - Parallel WAL, out-of-order (O3) commit, deduplication/exactly-once, schema changes during ingest, bitmap/posting/covering/FSST indexes, `DROP PARTITION`, `EXPIRE ROWS`, selectable commit modes (`nosync`/`sync`/`async`/`adaptive`) with save points/checksum recovery.
   - Parquet partitions with custom `_pm` metadata/row-group stats/bloom pruning, create/convert Parquet; Enterprise cold-tier object storage.

2. **Time-series SQL/execution**
   - `SAMPLE BY`, `LATEST ON/BY`, `ASOF`, `LT`, `SPLICE`, `WINDOW`, `HORIZON` joins, time intervals, finance/geo functions.
   - SIMD/JIT filter compilation (x86-64/ARM64), vectorized/parallel group-by/aggregate/join/order-by execution.
   - Server-side materialized views by time slice, live views with in-memory incremental state/checkpoints/repair, row expiry.

3. **Ingress/egress protocols and ecosystem**
   - ILP over TCP/HTTP, QWP binary columnar WebSocket (writes + Arrow reads), HTTP JSON/CSV/Parquet, PGWire with broad driver compatibility tests, web console/REST.
   - Multi-language clients/compat suites, SQL logic tests, continuous fuzz/adaptive-crash soak, QEMU dm-log-writes power-cut durability battery, TSBS/ingestion benchmarks, Docker/AMI/Windows packaging.

## What AxionDB has that QuestDB does not

- Built-in Rust Raft/multi-Raft sharding + cross-shard 2PC, deterministic `SimEnv`/`SimNetwork` fault-injection DST and Kani proofs.
- Relational SQL with cost-based planner/joins/subqueries/CTEs/windows and row DELETE/UPDATE; general-purpose MVCC/PITR/transactions (QuestDB has no row DELETE and is append/time-series oriented).
- Local-first sync (`axion-sync`) with query-driven CVR subscriptions/`AccessLost`, serializable read proofs/retry, schema catalogue/lenses, maintained views/aggregates, shared groups, TTL/eviction, E2EE/blind indexes/Paillier, multi-authority 2PC.
- PGWire SCRAM/TLS/RBAC/RLS/audit, sync RLS claims, encrypted storage; structured metrics/Prometheus/HTTP; `.axcol`/Arrow/DataFusion bridge, `.axion` codegen, multi-transport edge server (HTTP/chunked/WS/SSE/relay), TS client/browser, C/WASM FFI + NAPI, examples.

## Suggested roadmap if using QuestDB as reference

### P0 — Time-series ingestion/storage/query module
- Add an optional time-series table mode: designated timestamp, time partitioning, memory-mapped/columnar append-friendly partitions, symbol/dense columns, dedup key/exactly-once, out-of-order commit, `DROP PARTITION`/row expiry; preserve transactional core for general tables.
- Add ILP ingestion (TCP/HTTP) + a columnar binary/QWP-like ingest/Arrow egress path; add time-series SQL operators (`SAMPLE BY`, `LATEST ON`, `ASOF`/`LT`/`WINDOW`/`HORIZON` joins, intervals) and finance/geo/array types/functions.
- Add SIMD/JIT filter compilation and parallel/vectorized group-by/join/order-by execution (align with DuckDB/LanceDB/DataFusion backlog).

### P1 — WAL/commit modes/Parquet/views
- Add WAL commit-mode options (`sync`/`async`/`adaptive`-style save points + checksummed recovery) and crash/fuzz/power-cut durability tests; add Parquet partition read/write with metadata/row-group pruning and cold-tier object-store conversion/tiering.
- Add time-slice materialized views + incrementally maintained live views with state/checkpoint/repair, plus expiry policies and `information_schema`/EXPLAIN parity.
- Add bitmap/posting/covering/FSST-style indexes for high-cardinality/time-series columns.

### P2 — Protocols/ecosystem/benchmarks
- Add QWP-style columnar WebSocket protocol and ILP compatibility to existing edge servers/clients; add PGWire/driver compatibility test matrix across languages (Python/Go/Rust/JS/.NET/PHP/R/Node) and SQL logic/fuzz/soak/durability harnesses.
- Add TSBS-style ingestion/query benchmarks, web console/REST admin surface, Docker/AMI/Windows packaging; add finance/telemetry example apps (order book/trades, telemetry replay) alongside existing ledger/helpdesk/sync examples.
- Consider tiered object storage for cold partitions in the optional columnar/lakehouse layer (overlaps with LanceDB/DuckDB/Xtdb backlog).

### Keep (do not regress)
- Deterministic Rust kernel/DST, Raft/multi-shard 2PC, SQL/PGWire/security/RLS/audit, E2EE/sync/declarative commits, columnar/Arrow/codegen, zero-dependency core; keep time-series/columnar/Parquet pieces optional and preserve row DELETE/transactions/MVCC guarantees.

---

# CockroachDB vs AxionDB Gap Analysis & Backlog

> Source: read-only inspection of the CockroachDB checkout at `inspo/cockroach`
> in this repository (`/home/eva/Documents/code/axiondb/inspo/cockroach`), commit
> `11147ab5`. References below are relative to the repository root. No
> CockroachDB source was modified. Note licensing: releases from v24.3 onward
> are under the CockroachDB Software License (CSL), not open source; this
> analysis is architectural/feature comparison only.

## Summary

CockroachDB is a **cloud-native distributed SQL database** written in Go with a
Bazel build, a custom Raft implementation, a Pebble/RocksDB-derived MVCC
storage engine, and a PostgreSQL-wire-compatible distributed SQL layer. It
maps relational data onto a single monolithic sorted key-value keyspace split
into ranges; each range is Raft-replicated across nodes with range leases,
closed timestamps, follower reads, range-level MVCC GC, splits/merges and
automatic rebalancing. It provides strongly consistent ACID distributed
transactions (serializable SSI default, snapshot isolation opt-in) using a
transaction coordinator with parallel commit, pipelining, write buffering,
span refreshes/read restarts, uncertainty intervals, intent resolution, lock
tables and timestamp caches; historical reads via `AS OF SYSTEM TIME`;
multi-region/survival-goal abstractions and zone configs; a full SQL engine
with parser/PL/pgSQL, rule-based Cascades optimizer, vectorized columnar
execution (`colexec`/`colflow`), distributed SQL, declarative schema changer,
online backfills, regional/partitioned tables, inverted/geospatial/JSONB and
**C-SPANN vector indexes**, row-level security, TTL, UDFs/triggers/routines,
and PostgreSQL wire protocol. It adds multi-tenant clusters (hosted tenants,
tenant capabilities/rate limits/cost accounting, SQL proxy), changefeeds/CDC,
range feeds, backup/restore (incremental/scheduled/encrypted/online restore),
physical/logical cluster replication/stream ingestion, jobs/scheduled jobs,
enterprise security (certs/SCRAM/GSSAPI/LDAP/OIDC/JWT, encryption at rest,
FIPS, audit logging), a DB console/REST admin APIs, and very large
roachtest/roachprod/DRT/logictest/metamorphic/TLA+ verification infrastructure.

AxionDB already covers some distributed primitives in Rust (Raft, multi-Raft
sharding, cross-shard 2PC, deterministic DST), SQL/PGWire, RLS, audit, MVCC/
PITR, columnar/Arrow and local-first sync/E2EE, but even so CockroachDB is a
much deeper reference for production distributed SQL correctness, range/lease/
closed-timestamp design, transaction-WW/conflict handling, optimizer/vectorized
distributed execution, declarative schema changes, CDC/backup/DR, multi-region/
multi-tenant operations and cloud-grade observability/tooling.

## Source references (CockroachDB)

| Topic | Reference paths |
| --- | --- |
| Product overview/design/license/build | `inspo/cockroach/README.md`, `docs/design.md`, `docs/README.md`, `CLAUDE.md`, `CONTRIBUTING.md`, `BUILD.bazel`, `WORKSPACE`, `DEPS.bzl`, `GNUmakefile`, `dev`, `pkg/cmd/dev/`, `pkg/cmd/cockroach/`, `pkg/cmd/cockroach-sql/`, `pkg/cmd/workload/` |
| Architecture/tech notes/RFCS/TLA+ | `inspo/cockroach/docs/tech-notes/` (`sql.md`, `sql-principles.md`, `life_of_a_query.md`, `encoding.md`, `mvcc-range-tombstones.md`, `rebalancing.md`, `raft-snapshots.md`, `range-merges.md`, `change-replicas.md`, `timestamp-types.md`, `txn_coord_sender/`, `replication_admission_control/`, `observability/`, `jobs.md`, `jsonb_forward_indexing.md`), `docs/RFCS/` (many historical design RFCs), `docs/tla-plus/` (`ParallelCommits/`, `StoreLiveness/`), `docs/codelabs/` |
| KV client/transaction coordinator/concurrency | `inspo/cockroach/pkg/kv/kvclient/kvcoord/` (`txn_coord_sender.go`, `txn_coord_sender_savepoints.go`, `txn_interceptor_committer.go`, `txn_interceptor_pipeliner.go`, `txn_interceptor_span_refresher.go`, `txn_interceptor_write_buffer.go`, `txn_interceptor_seq_num_allocator.go`, `txn_interceptor_heartbeater.go`, `dist_sender.go`, `range_iter.go`, `transport*.go`), `pkg/kv/` (`kv.go`, `batch.go`, `kvpb/`, `followerreads/`, `kvclient/kvstreamer/`, `kvclient/rangefeed/`, `kvclient/rangecache/`, `kvprober/`, `kvnemesis/`), `pkg/kv/kvserver/concurrency/`, `pkg/kv/kvserver/tscache/`, `pkg/kv/kvserver/readsummary/`, `pkg/kv/kvserver/uncertainty/` |
| KV server/ranges/leases/closedts/GC/replication | `inspo/cockroach/pkg/kv/kvserver/` (`replica*.go`, `raft.go`, `replica_raft.go`, `replica_evaluate.go`, `batcheval/`, `apply/`, `logstore/`, `raftlog/`, `raftentry/`, `leases/`, `closedts/`, `followerreads? via kv/followerreads`, `intentresolver/`, `txnwait/`, `txnrecovery/`, `gc/`, `split/`, `merge*`, `consistency_queue.go`, `mvcc_gc_queue.go`, `raft_log_queue.go`, `lease_queue.go`, `replica_consistency.go`, `allocator/`, `asim/` (allocator simulator), `kvflowcontrol/`, `kvadmission/`, `protectedts/`, `rangefeed/`, `rangelog/`, `replicastats/`, `spanlatch/`, `spanset/`, `storeliveness/`) |
| Storage engine/MVCC/Pebble/encryption/SST | `inspo/cockroach/pkg/storage/` (`pebble.go`, `pebble_mvcc_scanner.go`, `mvcc.go`, `mvcc_key.go`, `mvcc_value.go`, `mvcc_logical_ops.go`, `mvcc_incremental_iterator.go`, `intent_interleaving_iter.go`, `lock_table_iterator.go`, `read_as_of_iterator.go`, `engine.go`, `batch.go`, `sst_writer.go`, `external_sst_reader.go`, `encryption.go`, `pebble_merge.go`, `multi_compaction_scheduler.go`, `col_mvcc.go`, `shared_storage.go`, `metamorphic/`, `testdata/mvcc_histories`), `pkg/storage/enginepb/`, `pkg/storage/mvccencoding/`, `pkg/storage/mvcceval/` |
| Raft implementation | `inspo/cockroach/pkg/raft/` (`raft.go`, `design.md`, `README.md`, `log.go`, `log_unstable.go`, `rawnode.go`, `ready.go`, `storage.go`, `confchange/`, `quorum/`, `tracker/`, `raftpb/`, `raftstoreliveness/`, `rafttest/`, `testdata/`), `pkg/raft/CHANGELOG` |
| SQL parser/types/functions/eval | `inspo/cockroach/pkg/sql/parser/`, `pkg/sql/lex/`, `pkg/sql/lexbase/`, `pkg/sql/scanner/`, `pkg/sql/sem/` (`tree/`, `builtins/`, `cast/`, `eval/`, `normalize/`, `transform/`, `asof/`, `volatility/`, `plpgsqltree/`), `pkg/sql/types/`, `pkg/sql/plpgsql/`, `pkg/sql/parser/fuzz/`, `pkg/sql/pgwire/`, `pkg/sql/pgcrypto/` |
| SQL optimizer | `inspo/cockroach/pkg/sql/opt/` (`optgen/`, `ops/`, `memo/`, `norm/`, `xform/`, `optbuilder/`, `execbuilder/`, `cat/`, `constraint/`, `idxconstraint/`, `partialidx/`, `invertedexpr/`, `invertedidx/`, `lookupjoin/`, `indexrec/`, `distribution/`, `ordering/`, `partition/`, `props/`, `cycle/`, `testutils/`, `bench/`), `pkg/sql/opt/row_level_security.go`, `pkg/sql/opt/optbuilder/row_level_security.go` |
| SQL execution/vectorized/distributed | `inspo/cockroach/pkg/sql/colexec/` (`colbuilder/`, `colexecagg/`, `colexecjoin/`, `colexecdisk/`, `colexecwindow/`, `colexecproj*/`, `colexecsel/`, `colexecspan/`, `execgen/`), `pkg/sql/colflow/`, `pkg/sql/colfetcher/`, `pkg/sql/rowflow/`, `pkg/sql/rowexec/`, `pkg/sql/flowinfra/`, `pkg/sql/distsql/`, `pkg/sql/physicalplan/`, `pkg/sql/execinfra/`, `pkg/sql/execinfrapb/`, `pkg/sql/execstats/`, `pkg/sql/row/`, `pkg/sql/rowenc/`, `pkg/sql/rowcontainer/`, `pkg/sql/copy/` |
| Catalog/descriptors/schema changes/leases | `inspo/cockroach/pkg/sql/catalog/` (all desc types/leases/resolver/rewrite/redact/zone/multiregion/etc.), `pkg/sql/schemachanger/`, `pkg/sql/schemachange/`, `pkg/sql/backfill/`, `pkg/sql/tablewriter? (via row/table)`, `pkg/sql/doctor/`, `pkg/sql/scrub/`, `pkg/sql/span/`, `pkg/sql/spanutils/` |
| SQL features: partitions/regions/RLS/TTL/vec/FTS/geo/JSON | `inspo/cockroach/pkg/sql/partitioning/`, `pkg/sql/regions/`, `pkg/sql/regionliveness/`, `pkg/sql/zoneconfig/`, `pkg/sql/catalog/multiregion/`, `pkg/sql/ttl/` (`ttljob/`, `ttlschedule/`), `pkg/sql/vecindex/` (`cspann/` (`index.go`, `fixup_*.go`, `kmeans.go`, `rot.go`, `partition*.go`, `searcher.go`, `quantize/`), `vecencoding/`, `vecstore/`, `vecsettings/`, `manager.go`), `pkg/sql/inverted/`, `pkg/geo/` (`geoindex/`, `geogfn/`, `geomfn/`, `geoproj/`, `geos/`, `geotransform/`), `pkg/sql/pg_catalog.go`, `pkg/sql/crdb_internal.go`, `pkg/sql/vtable/`, `pkg/sql/auditlogging/` |
| Jobs/backup/restore/changefeeds/CDC | `inspo/cockroach/pkg/jobs/`, `pkg/scheduledjobs/`, `pkg/backup/` (`backup_job.go`, `backup_planning*.go`, `backup_processor*.go`, `restore_job.go`, `restore_online.go`, `restore_planning.go`, `backup_dest/`, `backupinfo/`, `backupencryption/`, `backupsink/`, `compaction_*.go`, `revlog_*.go`, `schedule_*.go`, `backup.md`, `restore.md`), `pkg/ccl/changefeedccl/` (`changefeed*.go`, `kvfeed/`, `schemafeed/`, `cdceval/`, `cdcevent/`, `checkpoint/`, `kafkaauth/`, `avro/`, `tableset/`, `changefeedbase/`), `pkg/changefeed/`, `pkg/ccl/changefeedccl/` tests |
| Cross-cluster replication/stream ingestion | `inspo/cockroach/pkg/crosscluster/` (`physical/`, `logical/` (`txnfeed/`, `txnapply/`, `txnwriter/`, `txnscheduler/`, `ldrdecoder/`), `streamclient/`, `producer/`, `replicationtestutils/`), `pkg/repstream/`, `pkg/ccl/streamingccl/` (if present via refs) |
| Multi-tenant/sqlproxy/tenant cost/rate limits | `inspo/cockroach/pkg/multitenant/` (`tenantcostclient/`, `tenantcostserver/`, `tenantcostmodel/`, `tenantcapabilities/`, `tenantcapabilitiesauthorizer/`, `tenantrate` in kvserver, `multitenantio/`, `multitenantcpu/`, `mtinfo*/`), `pkg/sqlproxy/` (`balancer/`, `tenant/`, `tenantdirsvr/`, `throttler/`, `interceptor/`, `acl/`), `pkg/sql/sqlinstance/`, `pkg/sql/sqlliveness/`, `pkg/server/tenantsettingswatcher/` |
| Security/auth/encryption/FIPS/audit | `inspo/cockroach/pkg/security/` (`certnames/`, `clientcert/`, `clientsecopts/`, `dyncert/`, `fips/`, `gssapiauth/`, `jwtauth/`, `ldapauth/`, `oidcauth/`, `password/`, `provisioning/`, `sessionrevival/`, `username/`), `pkg/server/authserver/`, `pkg/sql/auditlogging/`, `pkg/sql/pgcrypto/`, `pkg/sql/roleoption/`, `pkg/sql/privilege/`, `pkg/sql/syntheticprivilege/`, `pkg/cloud/cloudprivilege/`, `LICENSE`, `SECURITY.md`(if present) |
| Server/APIs/console/observability/debug | `inspo/cockroach/pkg/server/` (`server.go`, `application_api/`, `apiutil/`, `status/`, `debug/`, `diagnostics/`, `telemetry/`, `profiler/`, `authserver/`, `dbconsole/`, `tenant*.go`, `settingswatcher/`, `systemconfigwatcher/`, `storage_api/`, `tracedumper/`, `goroutinedumper/`), `pkg/ts/`, `pkg/ui/`, `pkg/keyvisualizer/`, `pkg/obs/`, `pkg/inspectz/`, `monitoring/` (`grafana-dashboards/`, `rules/`, `demo/`, `splunk-dashboard/`), `pkg/server/api*.go`, `cloud/kubernetes/` |
| Cloud/external storage/connections | `inspo/cockroach/pkg/cloud/` (`amazon/`, `azure/`, `gcp/`, `externalconn/`, `cloudpb/`, `httpsink/`, `nodelocal/`, `userfile/`, `inmemstorage/`, `faulty/`, `nullsink/`), `pkg/sql/externaldata? via refs`, `pkg/backup/backupdest/` |
| Config/keys/spanconfig/settings/clusterversion | `inspo/cockroach/pkg/config/`, `pkg/keys/`, `pkg/keysbase/`, `pkg/spanconfig/`, `pkg/settings/`, `pkg/clusterversion/`, `pkg/base/`, `pkg/rpc/`, `pkg/gossip/`, `pkg/roachpb/`, `pkg/kv/kvserver/storeliveness/`, `pkg/kv/kvserver/diskmap/` |
| Tests/verification/tooling | `inspo/cockroach/pkg/sql/logictest/` (`testdata/`, `tests/` local/dist/3node-tenant/multiregion-*/fakedist-* vectors), `pkg/sql/sqlitelogictest/`, `pkg/acceptance/`, `pkg/testutils/`, `pkg/kv/kvnemesis/`, `pkg/storage/metamorphic/`, `pkg/sql/randgen/`, `pkg/sql/parser/fuzz/`, `pkg/cmd/roachtest/`, `pkg/cmd/roachprod/`, `pkg/cmd/drt*/`, `pkg/cmd/microbench-ci/`, `pkg/cmd/returncheck/`, `pkg/cmd/tef/`, `pkg/cmd/smithtest/`, `pkg/cmd/uptodate/`, `pkg/cmd/zerosum/`, `pkg/cmd/workload/`, `build/`, `.github/workflows/`, `monitoring/`, `docs/tla-plus/` |

## Comparison

| Dimension | CockroachDB (`inspo/cockroach`) | AxionDB today |
| --- | --- | --- |
| Architecture/distribution | Distributed SQL over a single monolithic sorted KV keyspace split into Raft-replicated ranges; range leases/closed timestamps/follower reads/splits/merges/allocator/leaseholder rebalancing; custom Raft + store liveness + kv flow control; every node symmetric SQL gateway; multi-region/survival goals/zone configs. | Rust `std` kernel with WAL/LSM/RowStore/MVCC/PITR, deterministic HAL + `SimEnv`/`SimNetwork`, built-in Raft + multi-Raft table sharding + cross-shard 2PC; not a range-based monolithic KV keyspace with leases/closed timestamps/follower reads/live rebalancing/placement/multi-region survival goals. |
| Transactions/isolation | Distributed ACID with serializable SSI default + snapshot isolation opt-in; transaction coordinator with parallel commit, pipelining, write buffering, span refreshes/read restarts, uncertainty intervals, async intent resolution, lock table/concurrency manager, txn wait/recovery, timestamp cache, savepoints; strict serializability mostly; historical `AS OF SYSTEM TIME`. | MVCC/PITR/WriteBatch + SQL auto-commit/group commit, Raft/multi-Raft/cross-shard 2PC, sync serializable proofs/retry; lacks distributed transaction coordinator breadth (parallel commit/pipelining/read restarts/uncertainty intervals/intent resolution/savepoints/txn recovery) and `AS OF SYSTEM TIME`/follower reads. |
| Storage/MVCC | Pebble LSM with MVCC key/value encoding, intent interleaving, lock-table iterators, range tombstones/range keys, incremental MVCC iterators, read-as-of iterators, MVCC GC queues, protected timestamps, encryption-at-rest, external SST/shared storage, metamorphic storage tests. | WAL + LSM SSTables/RowStore MVCC/PITR/snapshots/background compaction/encrypted env/O_DIRECT/io_uring; overlaid columnar `.axcol`/Arrow; no Pebble-grade MVCC intent interleaving/range-key/read-as-of/indexed batch storage features, protected timestamps, compacting external SSTs/shared storage, or metamorphic MVCC test model. |
| SQL/optimizer/execution | ANTLR-style parser/lexer + PL/pgSQL; Cascades-style rule optimizer (`optgen` memo/norm/xform), constraints/partial/inverted index selection, lookup joins, distribution/ordering props, index recommendations; vectorized columnar `colexec`/`colflow` + distributed SQL/physical plans, backfills, online redistribution; declarative schema changer with MVCC-safe mid-state; triggers/routines/UDFs; stored procedures; SQL stats/insights/contention. | Custom SQL subset/parser/planner (cost stats/range scans/correlated subqueries/CTEs/windows) + row-at-a-time executor under lock; no rule-based Cascades optimizer, vectorized distributed executor, declarative schema changer, PL/pgSQL/triggers/UDFs, SQL stats/insights/contention model, or distributed physical plan/backfill machinery. |
| Types/indexes/search | Rich SQL types (arrays, enums, ranges, JSONB, DECIMAL, UUID, INET, geometry/geography/PostGIS, TSVECTOR/TSQUERY? where present), B-tree/inverted/GIN-like/geospatial indexes, C-SPANN distributed vector index with K-means/rotation/quantization/fixups, partial/covering indexes, hash-sharded/partitioned/regional tables. | Typed scalar/bytes types with PK/secondary equality+range indexes; no arrays/enums/ranges/JSONB/geo/vector/inverted/partial/covering/hash-sharded/regional tables or distributed vector index. |
| Security/compliance | Cert/TLS mutual auth, SCRAM/password, GSSAPI/Kerberos, LDAP, OIDC/JWT, session revival, role options/privileges, synthetic privileges, RLS policies, audit logging, pgcrypto, encryption at rest, FIPS, cloud credentials/privileges, CSL licensing. | PGWire SCRAM/TLS/RBAC/RLS/audit, sync RLS claims, E2EE/blind indexes/Paillier, encrypted env; no cert/LDAP/OIDC/JWT/GSSAPI auth stack, FIPS, encryption-at-rest key management, synthetic/catalog privileges, or cloud external connections/privilege model. |
| Ops/HA/DR/CDC | Changelogs/rangefeeds/changefeeds (Kafka/cloud sinks, Avro/JSON, CDC expressions, schema feed/checkpoints), backup/restore (incremental/scheduled/encrypted/online/tenant), physical/logical cluster replication/stream ingestion, jobs/scheduled jobs/job profiler, node/store liveness/decommission/drain, protected timestamps, key visualizer, DB console, REST admin APIs, tsdb metrics, diagnostics bundles, telemetry, Grafana rules/dashboards. | No CDC/changefeeds/rangefeeds, no scheduled backup/restore/online restore/encrypted backup manifests, no physical/logical cluster replication, no liveness/decommission/rebalancing ops, no admin console/API/tsdb/key visualizer; has deterministic sim/bench/serve CLI, metrics exporters, WAL/PITR/snapshots/compaction. |
| Multi-region/multi-tenant/cloud | Multi-region configurations/survival goals/regional tables/zone configs/lease preferences; hosted multi-tenant clusters with tenant capabilities/rate limits/cost accounting, SQL proxy/tenant routing, instance/sqlliveness; external storage/connections, Kubernetes/cloud deploy, enterprise license gating. | Built-in sharding/2PC but no multi-region placement/survival goals/zone configs or hosted multi-tenant cost/rate-limit/SQL proxy/session revival model; local-first sync/multi-authority E2EE and edge transport (HTTP/chunked/WS/SSE/relay), TS/FFI/NAPI clients. |
| Testing/verification/engineering | Massive Go test suite: logic tests across local/dist/3-node/multi-region/fakedist/vec-on/off, SQLite logic tests, kvnemesis, metamorphic storage, allocation simulator (`asim`), roachtest/roachprod/DRT stress & cloud clusters, parser fuzzers, returncheck/smithtest, TLA+ specs (ParallelCommits/StoreLiveness), benchmark tooling, Grafana monitoring; Bazel/Go build, generated optimizer/parser/proto code, rolling-upgrade compatibility. | Strong deterministic Rust DST/fuzz/Kani/pinned wire/query oracle/crash matrix + workspace tests/examples; no SQL logic-test matrix across distribution/topology/vectorization modes, kvnemesis/metamorphic MVCC/allocator sim/TLA+ specs/roachtest-scale cluster stress/rolling-upgrade compatibility suite, or generated optimizer/Cascades tooling. |

## What CockroachDB has that AxionDB does not

1. **Range-based distributed SQL engine**
   - Monolithic sorted KV keyspace split into Raft ranges with range leases, closed timestamps/follower reads, splits/merges, allocator/leaseholder rebalancing, store liveness/kv flow control, range snapshots, consistency queue/MVCC GC/protected timestamps.
   - Multi-region survival goals/regional tables/zone configs/lease preferences.

2. **Distributed transaction and MVCC depth**
   - Serializable SSI + snapshot isolation, parallel commit, pipelining/write buffering, span refreshes/read restarts, uncertainty intervals, intent resolution, lock table/concurrency manager/txn wait/recovery, savepoints, timestamp cache, `AS OF SYSTEM TIME`.
   - Pebble MVCC encoding/intent interleaving/lock-table iterators/range keys/read-as-of iterators/encryption-at-rest/external SST/shared storage, metamorphic MVCC tests.

3. **SQL compiler/executor/schema engine**
   - Cascades-style optimizer (`optgen` memo/norm/xform, constraints/partial/inverted index selection, lookup joins, distribution/ordering, index recommendations), vectorized columnar `colexec`/`colflow` execution and distributed SQL/physical plans, declarative schema changer/backfills, PL/pgSQL/triggers/routines/UDFs, rich types (arrays/enums/ranges/JSONB/geo/DECIMAL/etc.), inverted/geospatial/C-SPANN vector indexes, partitioned/hash-sharded/regional tables, RLS policies, TTL, SQL stats/insights/contention.

4. **CDC/DR/backup/multi-tenant/enterprise ops**
   - Changefeeds/rangefeeds (Kafka/cloud sinks, Avro/JSON, CDC expressions/schema feeds/checkpoints), backup/restore (incremental/scheduled/encrypted/online/tenant), physical/logical cluster replication/stream ingestion, jobs/scheduled jobs/profiler, decommission/drain/liveness, multi-tenant clusters/tenant cost/rate limits/SQL proxy.
   - Cert/TLS/SCRAM/GSSAPI/LDAP/OIDC/JWT auth, role/synthetic privileges, audit logging, encryption-at-rest/FIPS, cloud external connections/credentials; DB console/REST admin APIs/tsdb metrics/key visualizer/diagnostics/Grafana monitoring.
   - Very large logic-test/kvnemesis/metamorphic/roachtest/roachprod/DRT/TLA+ verification and rolling-upgrade/compatibility engineering.

## What AxionDB has that CockroachDB does not

- Rust `std`-only deterministic kernel/HAL + `SimEnv`/`SimNetwork` DST with fault injection, Kani proofs, zero-dependency core; CockroachDB is Go/Cgo/Bazel with much heavier build/dependency footprint (and CSL licensing since v24.3).
- Simpler built-in Raft/multi-Raft table sharding + cross-shard 2PC and sync multi-authority 2PC directly in workspace crates with deterministic simulation focus.
- Local-first sync (`axion-sync`) with query-driven CVR subscriptions/`AccessLost`, serializable read proofs/retry, schema catalogue/lenses, maintained views/aggregates, shared groups, TTL/eviction, field-level E2EE/blind indexes/Paillier, declarative `CommitUnit` patches, multi-transport edge server (HTTP/chunked/WS/SSE/relay), TS client/browser, C/WASM FFI + NAPI.
- Columnar `.axcol`/optional Arrow/DataFusion bridge, `.axion` codegen, small example apps; no enterprise/cloud license gating.

## Suggested roadmap if using CockroachDB as reference

### P0 — Distributed transaction/storage correctness
- Strengthen our Raft/multi-Raft/sharding stack with Cockroach-style range concepts where applicable: leases/closed timestamps/follower reads (`AS OF SYSTEM TIME`-like historical/follower queries), transaction coordinator features (parallel commit/pipelining/read restarts/uncertainty intervals/savepoints/intent resolution/txn recovery), and lock-table/concurrency-manager semantics under our DST.
- Add Pebble-grade MVCC features: MVCC key/intent interleaving, range tombstones/range keys, incremental/read-as-of iterators, MVCC GC/protected timestamps, encryption-at-rest key management, external SST/shared storage hooks, and metamorphic MVCC/storage tests + kvnemesis-style fault testing.
- Add TLA+/model-checked specs for our commit/lease/liveness protocols and expand deterministic DST/property tests to match Cockroach's verification rigor.

### P1 — Optimizer/execution/schema/search breadth
- Upgrade SQL planner/executor toward a rule-based Cascades optimizer (memo/norm/xform, constraints/partial/inverted index selection, lookup joins, distribution/ordering props/index recommendations) and vectorized columnar `colexec`-style + distributed physical-plan execution with backfills/parallel scans.
- Add declarative online schema changer, PL/pgSQL/triggers/routines/UDFs, rich types (arrays/enums/ranges/JSONB/geo/DECIMAL widths), inverted/geospatial/C-SPANN vector indexes, partitioned/hash-sharded/regional tables, table RLS policies, row TTL, SQL stats/insights/contention.
- Add CDC/rangefeed/changefeed infrastructure (sinks, Avro/JSON, schema feed/checkpoints/CDC expressions), incremental/scheduled/encrypted/online backup-restore, physical/logical cluster replication/stream ingestion, jobs/scheduled jobs/profiler.

### P2 — Multi-region/multi-tenant/cloud/security/ops
- Add multi-region placement/survival-goal/zone-config/lease-preference abstractions and hosted multi-tenant model (tenant capabilities/rate limits/cost accounting/SQL proxy/session revival) over our sharding/sync stack.
- Add cert/TLS/SCRAM/GSSAPI/LDAP/OIDC/JWT auth, role/synthetic privileges, audit logging/encryption-at-rest key management/FIPS considerations, cloud external connections/credentials.
- Add DB console/REST admin APIs/tsdb metrics/key visualizer/diagnostics bundles/telemetry/Grafana dashboards, decommission/drain/liveness tooling, roachtest/roachprod-style cluster stress & rolling-upgrade compatibility suites, generated optimizer/parser code tooling, workload generators.

### Keep (do not regress)
- Deterministic Rust kernel/DST, built-in Raft/multi-shard 2PC, SQL/PGWire/security/RLS/audit, E2EE/sync/declarative commits, columnar/Arrow/codegen, zero-dependency core; keep Cockroach-style heavy enterprise features optional/edge crates and preserve lightweight deterministic testability.

---

# turbopuffer (tpuf clone) vs AxionDB Gap Analysis & Backlog

> Source: read-only inspection of the repository at
> `inspo/turbopuffer-engine-opensource` in this repository
> (`/home/eva/Documents/code/axiondb/inspo/turbopuffer-engine-opensource`), commit
> `bbd8687`. References below are relative to the repository root. No files were
> modified. **Important provenance:** this checkout is not turbopuffer's
> production source. It is `tpuf`, a Go **educational clone** plus a sourced
> knowledge base (`TURBOP~1.MD`, `docs/`) describing the real Rust turbopuffer's
> architecture, papers (SPANN/SPFresh/RaBitQ) and design decisions. Comparisons
> below distinguish what the clone implements from what its docs attribute to
> production turbopuffer.

## Summary

turbopuffer is an **object-storage-first vector + full-text + hybrid search
engine** built on the bet that search workloads are warehouse-like writes with
search-like read latency, so object storage (S3/GCS) is the single source of
truth and all coordination happens via **CAS on a single JSON manifest**
(`If-Match`/ETag, HTTP 412 retry) — no Raft/Kafka/ZooKeeper. A namespace is an
object-store prefix holding a WAL, a manifest head, and immutable index epochs.
Writes are durable-before-return WAL objects + manifest CAS; indexing runs
asynchronously on separate indexer nodes, publishes a new index epoch via one
atomic manifest CAS, and data stays searchable before indexing by exhaustively
scanning the unindexed WAL tail. The vector index is a **centroid/SPFresh/SPANN
derived tree** (not HNSW/DiskANN, whose dependent graph hops are fatal over
object storage), with **RaBitQ** binary quantization prefilter + exact rerank;
full-text uses BM25 inverted indexes; metadata filters use bitmap attribute
indexes with filter/search planner; hybrid fusion uses RRF (or weighted score
fusion); a DRAM/NVMe/S3 cache tiers hide object-store latency; namespaces can
be branched copy-on-write; indexer work is coordinated through a CAS-guarded
`queue.json` broker; production additionally supports regex/trigram search,
aggregations, patch/delete-by-filter, strong-consistency/eventual toggle,
multi-region and CMEK. The `tpuf` clone implements the core plus nine extension
features (group commit, bitmap filters/planner, true RaBitQ, COW branches,
broker/indexer queue, hierarchical centroid tree, NVMe ring-buffer cache,
hybrid RRF, SPFresh LIRE Phase 1), with only one engine dependency (AWS S3 SDK).

AxionDB is a general-purpose Rust transactional database with WAL/LSM/RowStore
MVCC, Raft/multi-Raft/sharding/2PC, deterministic DST/Kani, SQL/PGWire/security/
RLS/audit, columnar/Arrow bridge, local-first sync/E2EE and edge transports. It
has no object-storage-first search engine, CAS-manifest coordination, WAL-tail-
searchable search index, centroid/SPFresh/RaBitQ vector index, BM25/hybrid/
bitmap-filter search, COW namespace branches, or DRAM/NVMe/S3 cache tiering.

## Source references (turbopuffer clone/docs)

| Topic | Reference paths |
| --- | --- |
| Product overview/clone status/architecture summary | `inspo/turbopuffer-engine-opensource/README.md`, `CLAUDE.md`, `TURBOP~1.MD`, `go.mod`, `.env.example`, `LICENSE` |
| Sourced knowledge base/design + implementation blueprint | `inspo/turbopuffer-engine-opensource/docs/README.md`, `docs/01-architecture.md` (object storage source of truth, namespaces, manifest CAS, 3-tier cache, write/index/query paths, consistency), `docs/02-spfresh-spann-index.md` (SPANN/SPFresh/LIRE, ANN v3 centroid tree), `docs/03-rabitq-quantization.md` (RaBitQ, binary prefilter/rerank), `docs/04-bm25-fulltext.md`, `docs/05-clone-mapping.md` (faithful vs simplified ledger), `docs/06-implementation-blueprint.md` (types, build order, 5 CAS correctness rules), `docs/07-project-layout-and-testing.md` |
| Papers/primary sources | `inspo/turbopuffer-engine-opensource/docs/papers/rabitq-sigmod24.pdf`, `docs/papers/spann-neurips21.pdf`, `docs/papers/spfresh-sosp23.pdf`, `docs/papers/SOURCES.md` |
| Extension designs/status | `inspo/turbopuffer-engine-opensource/docs/extensions/README.md`, `IMPLEMENTATION-HANDOFF.md`, `group-commit.md`, `broker-indexer-queue.md`, `nvme-ring-buffer-cache.md`, `bitmap-attribute-indexes.md`, `hybrid-fusion.md`, `hierarchical-centroid-tree.md`, `true-rabitq.md`, `branches-copy-on-write.md`; `docs/spfresh-lire/` (`00-background.md`, `01-lire-protocol.md`, `02-implementation-in-tpuf.md`, `README.md`) |
| Object storage/CAS/cache | `inspo/turbopuffer-engine-opensource/internal/storage/` (`storage.go`, `s3.go`, `memory.go`, `s3_test.go`, `memory_test.go`), `internal/cache/` (`cache.go`, `nvme.go`, `cache_test.go`, `nvme_test.go`) |
| Core engine (WAL/manifest/vector/BM25/indexer/query/bitmap/branch/commit/queue/LIRE) | `inspo/turbopuffer-engine-opensource/internal/engine/` (`types.go`, `manifest.go`, `wal.go`, `vector.go`, `bm25.go`, `indexer.go`, `query.go`, `namespace.go`, `bitmap.go`, `branch.go`, `commit.go`, `queue.go`, `lire.go`, `types_test.go`, `manifest_test.go`, `wal_test.go`, `vector_test.go`, `bm25_test.go`, `indexer_test.go`, `query_test.go`, `namespace_test.go`, `bitmap_test.go`, `branch_test.go`, `commit_test.go`, `queue_test.go`, `lire_test.go`, `lire_demo_test.go`, `hybrid_test.go`, `planner_test.go`, `rabitq_test.go`, `centroid_tree_test.go`) |
| CLIs/daemons/HTTP node | `inspo/turbopuffer-engine-opensource/cmd/tpuf/main.go` (`create`, `upsert`, `index`, `query` with vector/bm25/hybrid + filters, `info`, `branch`), `cmd/tpuf-bench/main.go` + `tui.go` (latency percentiles, multi-tenant/cold-hot/feature demos), `cmd/tpuf-node/main.go` (stateless HTTP query server), `cmd/tpuf-broker/main.go`, `cmd/tpuf-indexer/main.go`, `internal/bench/bench.go` |
| Deploy/load-balancing demo | `inspo/turbopuffer-engine-opensource/deploy/README.md`, `docker-compose.yml`, `deploy/Dockerfile*`, `nginx.conf`, `demo.sh`, `queue-demo.sh`, `remap-demo.sh` (consistent-hashing LB, indexer profile) |
| Benchmarks/tests/examples | `inspo/turbopuffer-engine-opensource/benchmarks/run.sh`, `benchmarks/RESULTS.txt`, `examples/sample.json`, all co-located `*_test.go` (165 unit tests with in-memory store), `internal/storage` real-MinIO `//go:build integration` CAS test, `-race` tests |

## Comparison

| Dimension | turbopuffer / `tpuf` clone (`inspo/turbopuffer-engine-opensource`) | AxionDB today |
| --- | --- | --- |
| Storage architecture | Object storage (S3/GCS/MinIO) is the single source of truth; namespace = prefix (`manifest.json`, `wal/`, `index/v{epoch}/`); immutable index epochs; DRAM/NVMe ring/S3 cache tiers; small ranged reads instead of whole-namespace preload. | Local/env WAL + LSM SSTables/RowStore/MVCC/PITR/snapshots/background compaction/encrypted env/O_DIRECT/io_uring; no object-storage-first engine, immutable epoch index objects, ranged-read query path, or DRAM/NVMe/S3 ring-buffer cache tiering. |
| Coordination/consensus | CAS on manifest JSON via conditional `If-Match`/ETag PUT returning 412; CAS-guarded `queue.json` for broker/indexer jobs; stateless nodes; no Raft/Paxos/Kafka/ZooKeeper; consistent-hashing LB demo for cache locality; any node can serve any namespace. | Built-in Rust Raft + multi-Raft table sharding + cross-shard 2PC, sync multi-authority 2PC, deterministic DST; stronger consensus/transactional coordination than CAS-on-object-store, but no S3 CAS manifest/queue coordination or stateless cache-locality routing model. |
| Write/commit path | Durable-before-return WAL object append + manifest CAS; group commit coalesces concurrent upserts into one WAL PUT; atomic batch upserts; patch/delete-by-filter (two-phase read-committed-like in production); optional strong-consistency manifest `If-None-Match` check or eventual-consistency mode; conflict retries via reload. | SQL auto-commit/group commit, MVCC/PITR/WriteBatch, 2PC, sync serializable read proofs/retry; no write-ahead-log-as-object-store-object, CAS manifest head, WAL-tail-visible durability protocol, or per-namespace eventual-consistency toggle. |
| Indexing lifecycle/query overlap | Async compute/query separation: indexers build new epoch off query path and publish via single manifest CAS; unindexed WAL tail is exhaustively scanned on every query for vectors, BM25, filters — fresh writes always searchable; reindex threshold by unindexed-WAL bytes; broker/indexer queue with at-least-once job reassignment. | Synchronous/background compaction and maintained sync views/aggregates; no async index-epoch publishing with WAL-tail scan/merge, no unindexed-tail searchable semantics, no CAS job queue/broker/indexer fleet model. |
| Vector search/index | Centroid/IVF + SPFresh/SPANN-derived index (hierarchical ~100× fan-out centroid tree in production; flat k-means + hierarchical tree in clone), dynamic pruning/boundary replication in production, **RaBitQ** binary quantization (random rotation + unbiased estimator, popcount prefilter + exact rerank), SPFresh LIRE incremental split/merge/reassign (Phase 1 Option A in clone), raw-vector rerank. | No vector type/vector index/quantization/ANN/RaBitQ/centroid tree/rerank or vector query planner (shared gap with Qdrant/Meilisearch/LanceDB/Cockroach backlog). |
| Full-text/hybrid/filtering | BM25 inverted index (tokenizer, k1/b length normalization, WAL-tail inline scoring), single `Query` endpoint mode by `RankBy`, hybrid vector+BM25 with RRF/weighted fusion, metadata equality/AND/OR filters, bitmap attribute indexes (roaring-style) with filter-first vs search-first planner; production regex/trigram search and aggregations. | SQL equality/range filters + `LIKE` only; no BM25 inverted index, hybrid fusion, bitmap attribute filter indexes/planner, regex/trigram search or vector-hybrid single query endpoint. |
| Namespaces/branches/multi-tenancy | Namespaces are isolated prefixes — cheap near-unlimited multi-tenancy; copy-on-write namespace branches (`branch_from`) fork a manifest to parent's immutable WAL/index objects in constant time, diverge on write; production supports branches as point-in-time snapshots (CMEK/multi-region deferred). | Raft/sharded tables and sync shared groups/CVR subscriptions provide isolation/multi-tenancy of a different kind; no object-prefix namespaces, instant COW namespace branches evaluated over shared immutable index/WAL objects, or per-tenant ladder with shared cache pressure model. |
| Execution/DB model | Search engine, not a transactional DB: no general isolation/read-write transactions; ACD + atomic conditional/batch writes; no SQL/joins/schema; API is namespace upsert/query/patch/delete; documents = id + vector + attributes/text. | Full relational SQL engine/planner/joins/subqueries/CTEs/windows, MVCC/PITR/transactions, PGWire protocol; general-purpose transactional DB, not a specialized search engine. |
| Runtime/ecosystem/tooling | Real turbopuffer is Rust for predictable latency/no GC; this clone is readable Go with only AWS S3 SDK in engine, bubbletea benchmark TUI; CLI + stateless HTTP node + broker/indexer daemons + Docker/MinIO/nginx LB demo; 165 race tests/in-memory store + MinIO integration CAS test; latency benchmark p50–p99.9 + multi-tenant/cold-hot/feature demos; sourced paper-backed design docs. | Rust `std`-only kernel crates + zero external deps, deterministic simulation/fuzzing/Kani, SQL/PGWire server/client, HTTP/chunked/WS/SSE sync server/relay, TS client/browser, C/WASM FFI + NAPI, examples; no object-store CAS backend/MinIO integration, search-index benchmark TUI, or paper-backed design knowledge base. |
| Scale/ops/security | Designed for extreme scale/cost: billions–trillions of vectors, 200M+ namespaces, 4T+ docs, 10M+ writes/s, 25k queries/s (production docs), 92% recall@10 p99 200ms over 100B vectors (ANN v3); object-storage latency hiding; production branches/CMEK/multi-region; security/deployment details mostly external docs. | Raft/sharding/2PC/DST, PGWire SCRAM/TLS/RBAC/RLS/audit, E2EE/blind indexes/Paillier, encrypted env, deterministic metrics/Prometheus/HTTP; not tuned for object-storage-scale search economics or massive namespace multi-tenancy. |

## What turbopuffer has that AxionDB does not

1. **Object-storage-first search storage engine**
   - S3/GCS/MinIO as the source of truth; namespaces as isolated prefixes; WAL objects + immutable index epochs under a CAS-coordinated `manifest.json`; stateless query nodes with DRAM/NVMe ring-buffer/S3 cache tiers and ranged reads; group commit into object PUTs; WAL-tail scan making unindexed writes immediately searchable.

2. **Search indexing and query engine**
   - Centroid/IVF + SPFresh/SPANN-derived vector index (SPFresh LIRE split/merge/reassign, dynamic pruning, boundary replication, hierarchical centroid tree), RaBitQ binary quantization (rotation, unbiased estimator, popcount prefilter + exact rerank).
   - BM25 inverted full-text index with tokenizer/stats, hybrid vector+BM25 fusion (RRF/weighted), metadata filters + bitmap attribute indexes with filter-first/search-first planner; production regex/trigram search, aggregations, patch/delete-by-filter.

3. **Coordination/lifecycle/product features**
   - CAS-only coordination (no Raft/Kafka), CAS `queue.json` broker/indexer model with async compute/query separation, at-least-once job reassignment; copy-on-write namespace branches/point-in-time snapshots; extreme-scale multi-tenant namespace economics (~200M namespaces, ~100x cheaper cold storage); strong-consistency vs eventual-consistency query toggle.
   - Sourced paper-backed architecture/design docs, MinIO integration CAS contract tests, latency percentile benchmarks/multi-tenant cache pressure demos, nginx consistent-hash LB demo.

## What AxionDB has that turbopuffer/tpuf does not

- Full relational SQL engine/planner/joins/subqueries/CTEs/windows, MVCC/PITR/transactions, PGWire v3 protocol and SCRAM/TLS/RBAC/RLS/audit, encrypted storage; turbopuffer is a search engine without general SQL/transactions.
- Strong consensus built in: Rust Raft + multi-Raft sharding + cross-shard 2PC + sync multi-authority 2PC with deterministic `SimEnv`/`SimNetwork` DST/Kani/zero-dep core (vs CAS-on-object-store only).
- Local-first sync (`axion-sync`) with CVR subscriptions/`AccessLost`, serializable read proofs/retry, schema catalogue/lenses, maintained views/aggregates, shared groups, TTL/eviction, E2EE/blind indexes/Paillier, declarative `CommitUnit` patches.
- Columnar `.axcol`/optional Arrow/DataFusion bridge, `.axion` codegen, multi-transport edge server (HTTP/chunked/WS/SSE/relay), TS client/browser, C/WASM FFI + NAPI, example apps.
- Deterministic Rust runtime and strong verification/testing focus; turbopuffer clone is Go/educational (production Rust implementation not in this repo).

## Suggested roadmap if using turbopuffer as reference

### P0 — Optional object-storage-first search engine module
- Add an optional S3/GCS-compatible object-store backend with namespace-prefix layout (`manifest` + WAL + immutable index epochs) and CAS `If-Match`/412 retry coordination; support stateless query nodes, durable-before-return WAL objects, group commit into object PUTs, and manifest `If-None-Match` consistency checks/eventual toggle.
- Implement the search engine core: vector/IVF + hierarchical centroid tree + RaBitQ rotation/unbiased quantization prefilter + exact rerank, BM25 inverted full-text index, hybrid RRF/weighted fusion, metadata/bitmap attribute indexes with filter-first/search-first planner, and exhaustive unindexed-WAL-tail scan/merge for immediate searchability.
- Add DRAM + NVMe ring-buffer cache tiers, small ranged reads, consistent-hashing namespace routing/cache locality, and async broker/indexer + CAS `queue.json` job scheduling with epoch-swap publishing.

### P1 — Production search features and incremental indexing
- Implement SPFresh LIRE full incremental split/merge/reassign (beyond Phase 1 rebuild) and boundary replication/dynamic pruning; add regex/trigram search, aggregations, patch/delete-by-filter semantics.
- Add copy-on-write namespace branches/point-in-time snapshots with branch GC; add namespace lifecycle/multi-tenant isolation and extreme-namespace scale tests with bounded cache pressure.
- Add paper-backed design docs/tests, MinIO/S3 integration CAS contract tests, latency percentile/percentile-TUI benchmark suite, multi-tenant/cold-hot/cache-pressure demos, and load-balancer deployment demo.

### P2 — Integration with AxionDB core
- Expose the search module over our existing edge transports (HTTP/WS/relay/TS/FFI) and SQL/search APIs (vector/BM25/hybrid/filter query surfaces), and connect namespaces/branches to sync/query lenses and security (RBAC/RLS/claims/encryption, optional CMEK/multi-region).
- Evaluate object-storage tiering for cold columnar/lakehouse partitions (overlaps with LanceDB/DuckDB/XTDB/QuestDB backlog) while retaining Raft/2PC/DST transactional core for general tables; benchmark and compare CAS-manifest search vs Raft-backed search trade-offs.

### Keep (do not regress)
- Deterministic Rust kernel/DST, Raft/multi-shard 2PC, SQL/PGWire/security/RLS/audit, E2EE/sync/declarative commits, columnar/Arrow/codegen, zero-dependency core; keep object-store/search engine optional and do not trade away transactional guarantees for search tables unless explicitly opted in.
