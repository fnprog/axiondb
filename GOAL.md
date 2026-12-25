# GOAL.md — Vision, Milestones & Non-Goals

## Vision

Build **AxionDB**: a modular, deterministically verified Rust database framework that starts from an unbreakable simulated storage & replication kernel and grows into a composable data engine—supporting transactional row storage, optional columnar/analytical pipelines, and compile-time customization without sacrificing correctness.

## Phased Roadmap

### Phase 0: Walking Skeleton (done)
- `axion-hal`: Deterministic `Environment`, `StorageFile`, `Scheduler`, and `Network` traits; in-memory `SimEnv` with torn writes, uncommitted write loss, I/O errors, and bit-flips; `OsEnv` for real disk; Castagnoli CRC32C and `DeterministicRng`.
- `axion-wal`: CRC32C-framed Write-Ahead Log with strict LSN ordering and torn-tail truncation recovery.
- `axion-storage`: Minimal `StorageEngine` trait, decoupled `ColumnarExport` trait, and `RowStore<E>` backed by `Wal<E>`.
- `axion-cli`: `axion sim` runner executing 100,000+ simulated operations and crashes with full oracle verification.

### Phase 1: Durable Single-Node Storage
- Checkpointing / snapshots and WAL rotation/truncation.
- Batch atomic writes and basic MVCC / transactional isolation.
- `OsEnv` durability benchmarks and `io_uring` (Linux) exploration behind `Environment`.

### Phase 2: Deterministic Replication
- Single-threaded consensus state machine (Viewstamped Replication or Raft) running on `SimNetwork` and `SimScheduler`.
- Multi-node DST covering network partitions, packet drops, reordering, asymmetric links, and rolling crashes.

### Phase 3: Modular Extensions
- Optional Arrow / DataFusion bridge implementing `ColumnarExport` (feature-gated, zero cost when disabled).
- Background row-to-columnar compaction and pluggable secondary/vector/geo index traits.

### Phase 4: Schema Compiler & Sharding
- Compile-time schema DSL / Rust codegen CLI targeting the vetted kernel.
- Deterministic sharding router and cross-shard transaction testing.

### Phase 5: Client-Local-First & Sync (Current)
- **Foundation (landed)**: deterministic authority and replica state machines over `axion-hal`, `RowStore`, and `axion-schema`; immutable row versions/history, column LWW, separate content/deletion registers, HLC `TxId`, authority `seq`, idempotent dedupe, pending local commits with `Local` durability, versioned wire framing, and resumable `Read`/`Rows`/`Settled` snapshot sync with crash-recovery and lossy-network DST.
- **Query-driven sync (landed)**: content-addressed `(ShapeId, BindingId)`, persisted desired/got query sets, per-client-group CVR cursor/membership rows, `SetDesired`/`Subscribe`/`QueryRows`/`AccessLost`, reset fallback, incremental delivery, local query evaluation over confirmed rows + pending writes, row eviction, includes/local aggregates, coverage/TTL eviction, shared client groups, branch views/time travel, and maintained materialized views with atomic aggregate projections.
- **Merge strategies (landed)**: counter columns are declared durably, written as additive deltas, summed by the authority with overflow rejection, and overlaid optimistically on replicas. Opt-in text-merge and set-union strategies are also durable per-column declarations with deterministic line-merge semantics; the schema catalogue will own strategy declarations next.
- Serializable transactions (landed): recorded row/predicate read proofs, `base_seq` staleness validation, atomic `SerializationConflict` rejection, dependent cascade into durable retry storage (`rejected_commits`/`retry_rejected`/`discard_rejected`), and crash persistence.
- Authorization (landed): RLS read/write policies expressed as query filters bound to authenticated claims, authority-only definitive verdicts with default deny, and atomic versioned policy shipping over sync messages.
- Schema evolution (landed): content-addressed schema versions, durable strategy declarations, read-time migration lenses, unknown-schema commit parking/replay; policy pinning to schema versions remains.
- **Client bindings and transports behind edge crates (landed)**: std-only HTTP authority adapter `axion-sync-server` (chunked, WebSocket, SSE), HTTP relay tier `axion-sync-relay`, TypeScript client package `packages/axion-sync-client`, browser example `examples/sync-notes`, C/WASM FFI + NAPI feature in `axion-sync-ffi`, table-sharded sync (`axion-sync-sharded`), field-level E2EE/blind indexes/Paillier aggregates (`axion-sync-e2ee`), and reconnect/resume UX.
- Sync DST expansion (landed): multi-replica offline/concurrent edits, partitions, duplicate/reordered messages, crash points around persistence/ack, byte-pinned wire fixtures, decoder fuzzing, differential oracle (local query evaluation vs authority result), and convergence/resync-equals-fresh invariants.

### Explicitly Deferred in Phase 5 (Skip Initially)
- **Replicache-style arbitrary client mutator replay on the authority**: no server-side re-execution of application mutation code, and no client rebase re-run of mutators. Persisted declarative `CommitUnit` patches are the rebase source of truth; keep app-defined mutators out of the database kernel.
- **Full server-side incremental view maintenance (IVM) and always-on maintained subscription views**: start with query-driven row shipping plus client-local query evaluation; add maintained views only for scale-sensitive shapes later.
- **Jazz's full feature surface**: E2EE, branch views/time travel, text-merge heuristics, large-value chunk protocol, multi-authority sharding, and native relay tiers.
- **Text-merge/set-union merge strategies**: landed as opt-in line-oriented strategies including base-aware three-way text merging.
- **Edge bindings/transports**: HTTP/WebSocket/SSE servers, HTTP relay, C/WASM FFI, Node-API feature, TypeScript client, and browser example have landed.
- **Client-side mutator APIs, query manager UX, TTL/cached-got distinctions, multi-client groups, and client-group GC**: sync foundation first, then SDK ergonomics.

### Phase 6: Adaptive / Compiled Database Mission (Next)

See [`docs/adaptive-plan.md`](docs/adaptive-plan.md) for the full architecture and phased
delivery plan. The goal is one database that compiles/adapts from SQLite-like embedded use to a
server, local-first sync, analytics/lakehouse, search/vector/AI, and synchronous HA/cluster
deployments:

- One `axion` facade/runtime with `Capability` registry and compile-time profiles
  (`embedded`, `server`, `analytics`, `search-ai`, `sync`, `cluster`) plus a unified config.
- One logical `HybridTable`/`TableProvider` spanning hot row LSM, warm columnar `.axcol`, and
  cold lakehouse/object storage, with a SQL planner that selects row/vectorized/DataFusion
  execution paths transparently.
- A schema/workload compiler extending `axion-codegen` into an `AxionManifest` compiler:
  codecs/layouts/indexes/projections/RLS/replication/retention policy + generated Rust/TS/WASM
  SDKs + validated online migrations/workload advisor.
- An availability spine from day one: replicated log + snapshots, quorum commit, Raft/lease-based
  automatic failover, fencing/epochs, follower reads/closed timestamps, multi-shard SQL and
  distributed transactions, DR/rolling upgrades.
- TOGET capabilities (search/vector, lakehouse, bitemporal, CDC/streams, time-series, graph,
  specialized indexes, enterprise ops, protocols/bindings) as compile-time `Capability` modules
  with shared planner/catalog/storage hooks and per-profile performance/verification budgets.

## Explicit Non-Goals (Before Phase 1/2 Kernel Hardening)
- No distributed transactions, Raft/VSR consensus, or sharding in Phase 0.
- No Apache Arrow, Parquet, DataFusion, vector indexes, or SQL parsers in the core kernel crates.
- No schema compiler or multi-language SDK generation until single-node durability and replication are battle-tested under DST.
