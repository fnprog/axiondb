# TODO.md

## Phase 0 — Walking Skeleton
- [x] Initialize repository docs (`README.md`, `AGENT.md`, `GOAL.md`, `TODO.md`, `docs/`)
- [x] Configure Cargo workspace (`axion-hal`, `axion-wal`, `axion-storage`, `axion-cli`)
- [x] Implement `axion-hal`: Castagnoli CRC32C, `DeterministicRng`, HAL traits, `SimEnv` fault injector, `OsEnv`
- [x] Implement `axion-wal`: 20-byte CRC32C WAL framing, torn-tail recovery, and `run_wal_crash_simulation`
- [x] Add DST integration suite (`100k` crash recovery, multi-seed matrix, continuous WAL, bit-flip detection, `OsEnv` roundtrip)
- [x] Implement `axion-storage`: `StorageEngine`, decoupled `ColumnarExport`, and `RowStore<E>` with DST verification
- [x] Implement `axion-cli`: `axion sim --seed <u64> --cycles <usize>`
- [x] Run `cargo test --workspace` and `cargo run -p axion-cli -- sim --cycles 100000 --seed 42`

## Phase 1 — Durable Single-Node Storage
- [x] Checkpoint / snapshot creation and safe WAL segment rotation
- [x] Atomic multi-key `WriteBatch` (single atomic WAL frame)
- [x] MVCC snapshot isolation (`SnapshotToken`, `Txn` First-Committer-Wins, `gc_versions`)
- [x] Corruption & orphan `.tmp` hardening tests + `OsEnv` benchmarks (`axion bench`)
- [x] Linux `io_uring` backend prototype behind `Environment` (`OsIoBackend::IoUring`, shared ring, async buffer-ownership enforcement in `SimEnv`)

## Phase 2 — Deterministic Replication
- [x] Implement `SimNetwork` partition, delay, duplicate, and asymmetric fault modes in `axion-hal`
- [x] Build single-threaded durable Raft state machine (`axion-consensus`) driven by `Environment` + `Wal`
- [x] Multi-node DST harness (`dst_raft.rs` + `axion cluster-sim`) verifying safety & committed durability under partitions and crashes

## Phase 2.5 — Replicated Storage & PITR
- [x] Point-in-Time Recovery (`read_only_at_lsn`, `open_at_lsn`) and snapshot byte transfer in `axion-storage`
- [x] Raft log compaction (`compact_log`) and `InstallSnapshot` RPC in `axion-consensus`
- [x] Replicated KV state machine (`axion-db`) verified with lagging-follower `InstallSnapshot` and 5-node chaos DST

## Phase 3 — Schema, Indexes, Wire Protocol & Modular Extensions
- [x] Durable schema catalog, typed rows, constraints (PK, UNIQUE, NOT NULL), and atomic secondary indexes (`axion-schema`)
- [x] SQL parser, index-aware planner, and executor (`CREATE TABLE`, `CREATE [UNIQUE] INDEX`, `INSERT`, `SELECT`, `UPDATE`, `DELETE`)
- [x] PostgreSQL Wire Protocol v3 server (`axion-pgwire` + `axion serve`)
- [x] Arrow-layout columnar buffers, `.axcol` segments, projection pushdown, and vectorized aggregations (`axion-columnar`)
- [x] Declarative `.axion` schema DSL and typed Rust database codegen (`axion-codegen` + `axion compile`)

## Phase 4 — Production Hardening & Scale
- [x] Feature-gated external Apache Arrow / DataFusion bridge crate (`axion-arrow`; off-by-default `arrow` and `datafusion` features, kernel remains `std`-only)
- [x] Horizontal sharding (`axion-sharding`: deterministic router, multi-Raft shard groups, fault-injection DST, durable cross-shard 2PC commit/abort)
- [x] SCRAM-SHA-256 authentication and rustls TLS in `axion-pgwire` (opt-in `PgServerConfig`; legacy default remains compatible)
- [x] RBAC roles in `axion-pgwire` (`ReadOnly`, `ReadWrite`, `Admin` with SQLSTATE `42501` enforcement)
- [x] XChaCha20-Poly1305 encryption at rest (`axion-crypto`: files/snapshots + transparent `EncryptedEnv` block encryption for WAL/SST/storage files, deterministic Environment nonces, tamper/wrong-key tests)
- [x] Structured metrics (`axion-metrics` deterministic labeled counters/gauges + sorted JSON; PGWire/group-committer instrumentation via `PgServer::metrics()`; Prometheus exposition, JSON snapshot persistence, and HTTP exporter)
- [x] Multi-level LSM SSTables with tombstone shadowing, ordered manifest, threshold-triggered streaming k-way compaction, and automatic memtable flushing via owned `TableEngine` (`axion serve` default)
- [x] Cold snapshot-backed `RowStore` MVCC/PITR reads (spilled snapshot file index, version overlay, active-snapshot hydration fallback)
- [x] Linux `O_DIRECT` backend (`OsIoBackend::IoUringDirect` with aligned bounce I/O and buffered fallback)
- [x] Background maintenance compactor/checkpoint scheduler in `axion serve` (`--maintenance-interval-ms`, owned `TableEngine::checkpoint_owned`)
- [x] Zero-copy owned async write buffers (`submit_write_owned_at` moves allocation into ring, completion returns the same buffer)
- [x] Basic SQL `INNER`/`LEFT` equi-`JOIN`s with table aliases, qualified/unqualified column resolution, `WHERE`/`ORDER BY`/`LIMIT`, and `ScanPlan::JoinScan`
- [x] PGWire Extended Query Protocol (`Parse`/`Bind`/`Describe`/`Execute`/`Close`/`Flush`/`Sync`, `$n` parameters text/binary, portal suspension, RBAC checks)
- [x] Uncorrelated SQL `IN`/scalar/`EXISTS` subqueries in `WHERE` (including joins inside subqueries)
- [x] Non-recursive SQL `WITH` CTEs (single, chained, and joined)
- [x] SQL window functions (`ROW_NUMBER`, `RANK`, `COUNT`, `SUM`, `MIN`, `MAX`, `AVG` with `PARTITION BY`/`ORDER BY` frames), projection aliases, and multi-column `ORDER BY`
- [x] Cost-based SQL planner with persisted per-table row stats, primary-key/secondary-index range scans, and cost comparison against full scans
- [x] VOPR-style liveness mode (permanent faults outside core quorum), byte-for-byte replicated storage image equality, and measured time-acceleration metrics
- [x] Deterministic decoder fuzzing (WAL, row/schema, snapshot, LSM manifest/SST, `.axcol`, Raft messages) and expanded production invariant asserts
