# GOAL.md — Vision, Milestones & Non-Goals

## Vision

Build **AxionDB**: a modular, deterministically verified Rust database framework that starts from an unbreakable simulated storage & replication kernel and grows into a composable data engine—supporting transactional row storage, optional columnar/analytical pipelines, and compile-time customization without sacrificing correctness.

## Phased Roadmap

### Phase 0: Walking Skeleton (Current)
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

## Explicit Non-Goals (Before Phase 1/2 Kernel Hardening)
- No distributed transactions, Raft/VSR consensus, or sharding in Phase 0.
- No Apache Arrow, Parquet, DataFusion, vector indexes, or SQL parsers in the core kernel crates.
- No schema compiler or multi-language SDK generation until single-node durability and replication are battle-tested under DST.
