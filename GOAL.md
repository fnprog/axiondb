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
- **Query-driven sync (landed foundation)**: content-addressed `(ShapeId, BindingId)` including schema version; persisted desired/got query sets; per-client-group CVR cursor and membership rows; `SetDesired`/`Subscribe`/`QueryRows`/`AccessLost`; reset fallback on unknown/mismatched cursor; incremental row delivery and local query evaluation over confirmed rows plus pending writes; row eviction across query memberships; crash and lossy-network DST. Includes and local aggregates have landed; next: shape coverage and TTL/eviction policy landed; shared client groups landed; maintained materialized views remain deferred.
- **Merge strategies (landed)**: counter columns are declared durably, written as additive deltas, summed by the authority with overflow rejection, and overlaid optimistically on replicas. Opt-in text-merge and set-union strategies are also durable per-column declarations with deterministic line-merge semantics; the schema catalogue will own strategy declarations next.
- Serializable transactions (landed): recorded row/predicate read proofs, `base_seq` staleness validation, atomic `SerializationConflict` rejection, dependent cascade into durable retry storage (`rejected_commits`/`retry_rejected`/`discard_rejected`), and crash persistence.
- Authorization (landed): RLS read/write policies expressed as query filters bound to authenticated claims, authority-only definitive verdicts with default deny, and atomic versioned policy shipping over sync messages.
- Schema evolution (landed): content-addressed schema versions, durable strategy declarations, read-time migration lenses, unknown-schema commit parking/replay; policy pinning to schema versions remains.
- **Client bindings and transports behind edge crates (landed foundation)**: std-only HTTP authority adapter `axion-sync-server`, TypeScript client package `packages/axion-sync-client` (v5 wire codec, persisted local replica, query subscriptions, pending overlays, `AccessLost` eviction), and browser example `examples/sync-notes` with a Node integration smoke test. Next: WASM/NAPI/FFI adapters, chunked poke framing, streaming/WebSocket transport, shared multi-client groups, and reconnect ergonomics.
- Sync DST expansion: multi-replica offline/concurrent edits, partitions, duplicate/reordered messages, crash points around persistence/ack, byte-pinned wire fixtures, decoder fuzzing, differential oracle (local query evaluation vs authority result at `Settled`), and convergence/resync-equals-fresh invariants.

### Explicitly Deferred in Phase 5 (Skip Initially)
- **Replicache-style arbitrary client mutator replay on the authority**: no server-side re-execution of application mutation code, and no client rebase re-run of mutators. Persisted declarative `CommitUnit` patches are the rebase source of truth; keep app-defined mutators out of the database kernel.
- **Full server-side incremental view maintenance (IVM) and always-on maintained subscription views**: start with query-driven row shipping plus client-local query evaluation; add maintained views only for scale-sensitive shapes later.
- **Jazz's full feature surface**: E2EE, branch views/time travel, text-merge heuristics, large-value chunk protocol, multi-authority sharding, and native relay tiers.
- **Text-merge/set-union merge strategies**: landed as opt-in line-oriented strategies; richer text heuristics remain deferred.
- **Edge bindings/transports** (WASM/NAPI/FFI/WebSocket/streaming). The std-only HTTP authority adapter, TypeScript client package, and browser example have landed; native/WASM bindings, streaming transports, and shared multi-client groups remain deferred.
- **Client-side mutator APIs, query manager UX, TTL/cached-got distinctions, multi-client groups, and client-group GC**: sync foundation first, then SDK ergonomics.

## Explicit Non-Goals (Before Phase 1/2 Kernel Hardening)
- No distributed transactions, Raft/VSR consensus, or sharding in Phase 0.
- No Apache Arrow, Parquet, DataFusion, vector indexes, or SQL parsers in the core kernel crates.
- No schema compiler or multi-language SDK generation until single-node durability and replication are battle-tested under DST.
