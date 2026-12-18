# Research & Ecosystem Verification

This document records verification checks performed on prior art, naming collisions, and reference architectures before building AxionDB.

## 1. ForgeDB Verification

Verified via web search (`forgedb.dev`, `docs.rs`, GitHub): **ForgeDB** exists as an application-database generator and compile-time schema compiler written in Rust.

- **What it actually does**:
  - Uses a declarative `.forge` schema file as a single source of truth.
  - Compiles schemas at build time (`forgedb-codegen`) into schema-specific Rust database code backed by columnar storage (`forgedb-storage`).
  - Generates an `axum` REST API + OpenAPI 3.1 spec, typed client SDKs (TypeScript, Python, Rust, Go), native bindings (PyO3, NAPI-RS), and a WASM read-replica.
  - Includes an offline migration engine (`forgedb-migrations`) that generates standalone data-transformer binaries to rewrite on-disk data between schema versions.
- **Where AxionDB differs**:
  - ForgeDB is a single-node compile-time columnar code generator without TigerBeetle-style Deterministic Simulation Testing (DST), distributed consensus/sharding, or a decoupled OLTP row-store vs. optional columnar architecture.
  - AxionDB starts from the **verified simulation + WAL/consensus kernel outward** rather than starting from codegen templates.

## 2. Name & Namespace Collision Check ("AxionDB")

Before publishing crates or registering infrastructure, note existing projects with the same or similar names:

- **Apache / Legacy AxionDB (`org.axiondb`)**: An inactive/legacy open-source Java RDBMS using the JDBC subprotocol `jdbc:axiondb`.
- **AxioDB (`axiodb.in`)**: A separate modern embedded NoSQL database for Node.js/JavaScript.
- **Rust / Data ecosystem collisions**:
  - `axion`: A Rust API generation library built on Tokio/Hyper for SQL schemas.
  - `axion-data`: An existing Rust DataFrame/Series crate on crates.io.
  - `Axion`: A vector search engine project using HNSW and RocksDB.
- **Actionable takeaway**:
  - Verify `axiondb.com` registrar availability directly before committing brand assets.
  - Check crates.io availability for `axion-hal`, `axion-wal`, `axion-storage`, and `axion-cli` (consider `axiondb-*` prefixes if any `axion-*` crate names are taken).

## 3. Reference Codebases to Study

> **Clone convention**: Always shallow-clone reference repos into `inspo/<name>` (ignored by Git and excluded from the Cargo workspace):
> ```powershell
> git clone --depth 1 <url> inspo/<name>
> ```

### Cloned in `inspo/` (Core Pack)

| Repo | Path | Language | Surgical Subfolders to Inspect | Focus Area |
| --- | --- | --- | --- | --- |
| **TigerBeetle** | `inspo/tigerbeetle` | Zig | `src/vsr/`, `src/testing/`, `src/lsm/` | Deterministic VSR consensus, fault-injecting simulator, static allocation |
| **mini-lsm** | `inspo/mini-lsm` | Rust | `mini-lsm/`, `mini-lsm-mvcc/` | WAL framing, memtable/SSTable compaction, MVCC |
| **SlateDB** | `inspo/slatedb` | Rust | `slatedb/`, `slatedb-dst/`, `slatedb-common/` | Clean Rust storage/I/O traits and DST harness |
| **Apache DataFusion** | `inspo/datafusion` | Rust | `datafusion/physical-plan/`, `datafusion/catalog/`, `datafusion/datasource/` | `TableProvider` and Arrow vectorized execution integration |
| **ForgeDB** | `inspo/forgedb` | Rust | `crates/codegen/`, `crates/storage/`, `crates/wal/`, `crates/migrations/`, `crates/parser/` | Compile-time `.forge` schema codegen and offline migrations |
| **Turso (Limbo)** | `inspo/turso` | Rust | `core/io/`, `core/storage/`, `core/mvcc/`, `testing/simulator/`, `testing/concurrent-simulator/` | Pure-Rust SQLite engine, `io_uring`, MVCC, deterministic simulator |
| **Tokio Turmoil** | `inspo/turmoil` | Rust | `crates/` | Deterministic network partition, delay, and virtual clock simulation |

### Deferred (Clone Later When Needed)

Clone with `--depth 1` into `inspo/` only when reaching their respective phases:
- **Phase 2+ (DST / Consensus / Sharding)**: `FoundationDB` (`flow/`, `fdbserver/workloads/`), `Vitess` (`go/vt/vtgate/`).
- **Phase 3+ (Vector / Geo / Columnar / Live Reactivity)**: `Convex Backend` (`crates/sync/`, `crates/database/`), `LanceDB` (`rust/lance-index/`), `Qdrant` (`lib/segment/src/index/hnsw_index/`), `rstar` (`src/`), `DuckDB` (`src/execution/`, `src/storage/`), `ClickHouse` (`src/Storages/MergeTree/`, `src/Columns/`).
