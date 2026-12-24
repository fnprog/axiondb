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

## 4. PGWire Load, Soak & Benchmark Harness (`axion-loadtest`, Linux)

`axion-loadtest` is a std-only edge crate over `axion-pgwire` (`PgClient`) and, in embedded mode,
`axion-schema`/`axion-storage`/`axion-hal::OsEnv` (`TableEngine<OsEnv>` + `PgServer`). It collects
bounded log-linear latency histograms (p50/p95/p99/p99.9), throughput, rows, SQLSTATE error
counters, per-client connection times, setup/prewarm time, and Linux `/proc/self/status`
`VmRSS`/`VmHWM`, plus deterministic JSON reports and row-count/sum invariants.

### Modes and workloads

- **Embedded** (default, no `--addr`): creates a fresh temporary `OsEnv`, opens an owned
  `TableEngine<OsEnv>`, starts `PgServer` on `127.0.0.1:0`, creates `--table` (default
  `loadtest_items(id INT PRIMARY KEY, val INT NOT NULL, tag TEXT NOT NULL)`), prewarms ids
  `1..=--rows-prewarm` (default `1000`), and removes the temp data dir at exit. Passing
  `--user` + `--password` configures server-side SCRAM-SHA-256 and connects clients with it;
  without `--password` the embedded server is unauthenticated.
- **Remote** (`--addr host:port`): connects every client and the setup/verification client to an
  existing PGWire server with optional `--user`, `--password` (SCRAM), or `--api-key` (remote
  only, mutually exclusive with `--password`). Setup runs `CREATE TABLE IF NOT EXISTS` and then
  **refuses a non-empty table** so `COUNT`/`SUM(id)`/`SUM(val)` checksums are unambiguous; use a
  fresh `--table` name (or fresh server) for each remote soak run.
- **Workloads** (`--workload`):
  - `mixed` (default): configurable `--read-pct` (default `70`); reads cycle point select,
    range select (`BETWEEN ... ORDER BY id LIMIT 128`), and table aggregate. Writes interleave
    insert, update of a client-owned row, and a multi-statement transaction
    (`BEGIN; INSERT; UPDATE; COMMIT;`) every 8th write.
  - `insert-only`: one new row per op in the client's key range.
  - `read-only`: point/range/aggregate reads with no writes (works with `--rows-prewarm 0`).
  - `aggregate`: full-table `SELECT COUNT(*), SUM(val)` per op.
  - `transaction-contention`: `REPEATABLE READ` read-modify-write transactions on shared hot
    rows `1..=min(rows-prewarm, 16)`; concurrent commit conflicts (`40001`) are rolled back and
    retried up to 256 times (counted in `retried_conflicts_by_sqlstate`), and every committed
    transaction increments the expected `SUM(val)` by exactly 1.
- **Determinism**: per-client RNG is SplitMix64 seeded from `--seed` and client id; writes use
  disjoint key ranges `base = (client_id + 1) * 1_000_000_000` and sequential offsets (prewarm
  ids stay below that base). `--ops-per-client` (default `100`) or `--duration-secs` selects
  measured work; `--warmup-ops` per client runs unmeasured setup ops (state still affects final
  invariants). `--fail-fast` stops clients after the first terminal operation failure (retried
  `40001` conflicts are not terminal).

### Run it

```sh
# embedded mixed smoke with a JSON report
cargo run -p axion-loadtest -- --clients 2 --ops-per-client 50 --workload mixed \
  --read-pct 50 --rows-prewarm 100 --seed 42 --report-json /tmp/loadtest.json

# embedded SCRAM + transaction contention
cargo run -p axion-loadtest -- --user loadtester --password knife \
  --clients 4 --ops-per-client 100 --workload transaction-contention --rows-prewarm 16

# remote soak against an existing PGWire server (fresh table required)
cargo run -p axion-loadtest -- --addr 127.0.0.1:5432 --user postgres --password secret \
  --clients 8 --duration-secs 60 --workload mixed --table soak_20261224 \
  --report-json /tmp/remote-soak.json
```

`scripts/soak.sh` builds once and repeats runs, writing per-run JSON reports and failing on a
non-zero exit, failed invariant, or (for non-contention workloads) any SQLSTATE error:

```sh
# repeated embedded soak, default release profile; pass loadtest args after --
scripts/soak.sh --runs 3 -- --clients 4 --ops-per-client 500 --workload mixed --fail-fast

# shorter dev-profile loop against a remote server
CARGO_TARGET_DIR=/dev/shm/axion-t-build scripts/soak.sh --runs 2 --profile debug -- \
  --addr 127.0.0.1:5432 --workload read-only --rows-prewarm 1000 --clients 2 --duration-secs 5

# environment alternatives: SOAK_RUNS/SOAK_LOOPS, SOAK_REPORT_DIR, SOAK_PROFILE
SOAK_LOOPS=10 SOAK_REPORT_DIR=/tmp/axion-soak scripts/soak.sh -- --clients 2 --ops-per-client 100
```

### Report semantics and limitations

- Latency is measured per logical operation with `Instant::now()` around the full SQL
  round-trip(s); histogram buckets are log-linear (32 sub-buckets per power of two), so
  percentiles are conservative bucket upper bounds clamped to observed max. Memory stays bounded
  regardless of soak length. Values are wall-clock latencies, not deterministic simulation
  timings, so do not assert exact numbers in tests.
- Report JSON keys are emitted in a fixed order; `ops` is sorted by op name, and SQLSTATE maps
  are `BTreeMap`s sorted lexicographically. Fields include `setup_ms`, summed per-client
  `connect_ms`, max client `warmup_ms`, `run_ms`, `verify_ms`, `ops_per_sec`,
  `rows_returned`/`rows_affected`, `errors_by_sqlstate`, `retried_conflicts_by_sqlstate`,
  `failed_ops_by_sqlstate`, `transport_errors`, `rss_kb`/`peak_rss_kb` (Linux `/proc/self/status`),
  per-op latency percentiles, and `invariants`/`ok`.
- Exit status is `0` only when `ok` is true: invariants match, no failed/warmup/transport errors,
  and `total_ops == successful_ops + failed_ops`. Transient retried `40001` conflicts in
  `transaction-contention` appear in `errors_by_sqlstate` and
  `retried_conflicts_by_sqlstate` but do not fail the run when all transactions succeed.
- Limitations: plaintext loopback/TCP only (no TLS client flag; use an unauthenticated or
  SCRAM/API-key remote endpoint), fixed schema, SQL via simple-query protocol (no prepared
  statement reuse), one process per embedded server with no graceful `PgServer` shutdown API
  (accept threads are unblocked via dummy connects), `SUM(id)`/`SUM(val)` rely on i64 aggregate
  range (very large key/rows combinations can overflow SQL `SUM`), and no Prometheus/CSV output
  or coordinated multi-host load generation.
