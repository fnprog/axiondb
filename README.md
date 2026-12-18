# AxionDB

A modular, deterministically tested Rust database engine built from the simulator outward.

## Core Principles

- **Deterministic Simulation Testing (DST) first**: All disk, network, clock, and scheduling interactions flow through `axion-hal`. Kernel logic can be fuzzed across hundreds of thousands of simulated crashes, torn writes, I/O errors, and bit-flips with 100% seed reproducibility.
- **Zero-dependency core kernel**: Pure Rust `std` across all Phase 0 workspace crates—no external async runtimes or hidden non-determinism inside the core state machine.
- **Minimal modular boundaries**: Core OLTP storage traits (`StorageEngine`) stay clean and decoupled from optional analytical/columnar extensions (`ColumnarExport`).

## Workspace Crates

| Crate | Purpose |
| --- | --- |
| `axion-hal` | Hardware Abstraction Layer (`Environment`, `StorageFile`, `Scheduler`, `Network`), `SimEnv` fault-injecting simulator, `OsEnv` filesystem implementation, Castagnoli CRC32C, and Xoshiro256++ `DeterministicRng`. |
| `axion-wal` | Write-Ahead Log with 20-byte CRC32C-framed records, torn-tail truncation recovery, and the DST crash-recovery harness. |
| `axion-storage` | Minimal `StorageEngine` trait, decoupled `ColumnarExport` trait, and WAL-backed `RowStore` with checkpoints, MVCC, and PITR. |
| `axion-consensus` | Single-threaded durable Raft state machine with `InstallSnapshot` log compaction and multi-node DST harness. |
| `axion-db` | Replicated KV engine (`ReplicatedKvNode`) wiring `RaftNode` and `RowStore` together. |
| `axion-schema` | Durable table catalog, typed rows, order-preserving key codec, atomic secondary indexes, and SQL engine. |
| `axion-pgwire` | PostgreSQL Wire Protocol v3 frontend (`PgServer`, `serve_stream`, `PgClient`). |
| `axion-columnar` | Arrow-layout column buffers (`NullBitmap`, `ColumnBatch`), `.axcol` segments with projection pushdown, and vectorized filter/group-by execution. |
| `axion-codegen` | Declarative `.axion` schema parser and strongly-typed Rust database code generator. |
| `axion-cli` | CLI runner (`axion sim`, `axion cluster-sim`, `axion bench`, `axion serve`, `axion compile`). |

## Quickstart

Run all unit tests and deterministic simulation tests (including the 100,000-op crash-recovery run):

```powershell
cargo test --workspace
```

Run the CLI simulator directly with a specific seed and operation count:

```powershell
cargo run -p axion-cli -- sim --cycles 100000 --seed 42
```

Reproduce a specific failure seed in the test suite:

```powershell
$env:AXION_SEED = "42"
cargo test -p axion-wal --test dst_crash_recovery
```
