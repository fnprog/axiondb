# AxionDB Status, Benchmarks & Comparison

This document captures an honest engineering assessment of where AxionDB stands at the end of Phase 3 compared to established production databases, along with measured baselines on Windows (`OsEnv`).

## 1. Where AxionDB Is Strong Today

- **Full-stack Deterministic Simulation Testing (DST)**: Seed-reproducible fault injection covers:
  - WAL torn writes, partial headers, I/O errors, and bit-flips (`axion-wal`, `100,000` ops in `445 ms` release).
  - MVCC transactions, snapshots, and checkpoint/WAL-rotation crashes (`axion-storage`).
  - Raft leader elections, asymmetric network partitions, packet drops/duplicates/delays, gray nodes, node crashes, and `InstallSnapshot` log compaction (`axion-consensus`, `axion-db`).
  - Secondary index consistency across crashes (`axion-schema`).
- **Zero-dependency core**: All 10 core crates compile with pure Rust `std` (no C/C++ toolchains, OpenSSL, or `tokio`).
- **Cohesive vertical slice**: Combines WAL + MVCC + PITR + Raft + SQL/indexes + PGWire v3 + `.axcol` columnar analytics + `.axion` codegen in one workspace.

## 2. Where Production Databases Are Ahead

| Dimension | Production DBs (Postgres, SQLite, TigerBeetle, DuckDB) | AxionDB (End of Phase 3) |
| --- | --- | --- |
| **Scale Beyond RAM** | Buffer pools / LSM SSTables page cold data to disk (terabytes on modest RAM). | `TableEngine` / `axion serve` now use `LsmStore`: WAL-backed memtable flushes to checksummed, Bloom-filtered SSTables on checkpoint, clearing the memtable. Supports multiple SSTables with tombstone shadowing, threshold-triggered streaming k-way compaction (default >4 tables), and automatic memtable flushing when an owned `TableEngine`/`axion serve` instance reaches its memtable-byte threshold (default 4 MiB; default thresholded flushes happen inline at commit). Background maintenance in `axion serve` schedules periodic checkpoint/compaction. `RowStore` (MVCC/PITR/Raft) now spills checkpointed values to a cold snapshot file with a key→offset index and serves reads/scans from disk, keeping only post-checkpoint version chains in RAM (key index metadata still memory-resident). |
| **SQL & Query Optimizer** | — (core SQL surface now broad; remaining work is query depth/scale). | Single-table `SELECT` with cost-based planner (persisted row stats; PK/secondary-index equality and range scans vs full scans), inner/left equi-`JOIN`s, aliases/qualified columns, correlated/uncorrelated `IN`/scalar/`EXISTS` subqueries and column-to-column `WHERE` comparisons, non-recursive `WITH` CTEs, multi-column `ORDER BY`, projection aliases, and `ROW_NUMBER`/`RANK`/`SUM`/`COUNT`/`MIN`/`MAX`/`AVG` window functions over partitions/frames (plus `WHERE` ANDs, `LIMIT`, `INSERT`/`UPDATE`/`DELETE`); PGWire Simple + Extended Query (`Parse`/`Bind`/`Describe`/`Execute`/`Sync`, text/binary scalar params, portal suspension). Optional `axion-arrow` `datafusion` feature exports tables to DataFusion `SessionContext` for external analytical SQL. |
| **Write Concurrency** | Group commit (batching many writers per `fsync`) and `io_uring` / `O_DIRECT`. | `PgServer` uses a single committer thread so concurrent clients share one WAL `sync_all()` per drained batch. `OsEnv` exposes Linux `io_uring` backends (including `IoUringDirect` with `O_DIRECT` and aligned bounce I/O) for read/write/fsync, with `SimEnv` enforcing buffer-ownership reuse detection and owned zero-copy write buffers. |
| **Security & Auth** | TLS, SCRAM-SHA-256, RBAC (`GRANT`/`REVOKE`), row-level security, audit logs, at-rest encryption. | `PgServerConfig` supports opt-in SCRAM-SHA-256, rustls TLS (`require_tls`), and per-user `ReadOnly`/`ReadWrite`/`Admin` RBAC; legacy `PgServer::bind` remains unauthenticated plaintext. `axion-crypto` provides XChaCha20-Poly1305 encrypted files/snapshots and a transparent `EncryptedEnv` wrapper for WAL/SST/storage files with deterministic nonces. `axion-metrics` / `PgServer::metrics()` exposes structured counters/gauges in deterministic JSON, Prometheus text, persisted JSON snapshots, and a tiny HTTP exporter. Equality row-level security policies are configured per user/table/column/value on `PgServerConfig` and enforced across simple/extended protocol queries, joins, subqueries, and DML (SQLSTATE `42501`). `PgServer::audit_log()` records deterministic JSON-lines audit entries (user, role, SQL, success, error detail) with HAL-backed persistence. |
| **Production Mileage** | Years of fuzzing and real-world edge-case hardening. | Verified against the full workspace DST, unit, integration, and audit suites. |

## 3. Measured Baselines (`OsEnv`, Windows, `--release`)

### `axion bench --ops 1000 --batch-size 10`
- **Buffered `put` + final `flush`**: `140,758 ops/s` (`7.10 ms`)
- **Synced `WriteBatch` (10 keys/batch)**: `2,453.8 batches/s` (`p50 = 307 us`, `p95 = 770 us`, `p99 = 880 us`)
- **Point `get`**: `4,280,822 ops/s` (`0.23 ms`)
- **Checkpoint (`2,000` rows)**: `13.39 ms`
- **Cold reopen**: `9.80 ms`

### `todo-app --bench`
- **Synced inserts (`1,020` rows)**: `3,552.5 ops/s` (`287.12 ms`)
- **Secondary index queries (`1,000` queries × `50` rows)**: `45,494.9 q/s` (`21.98 ms`)
- **Columnar `GROUP BY` (`1,000` rows)**: `0.40 ms`

### Interpretation
- **Reads & columnar analytics** are already competitive with embedded in-memory/hybrid engines due to zero IPC/deserialization overhead on `RowStore` and contiguous `.axcol` buffers.
- **Synced writes** (~`2.4k–3.5k` ops/s) match single-writer `fsync`-per-operation storage (~`300 us` p50 per `sync_all()`). Adding **group commit** and **`io_uring`** (Phase 4) is the primary lever for 10x+ synced write throughput, alongside **LSM/SSTable disk paging** for datasets larger than RAM.
