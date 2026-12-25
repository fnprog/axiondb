# AxionDB Status, Benchmarks & Comparison

This document captures an honest engineering assessment of where AxionDB stands today compared to established production databases, along with measured baselines on Windows (`OsEnv`) and a reproducible external comparison harness.

## 1. Where AxionDB Is Strong Today

- **Full-stack Deterministic Simulation Testing (DST)**: Seed-reproducible fault injection covers:
  - WAL torn writes, partial headers, I/O errors, and bit-flips (`axion-wal`, `100,000` ops in `445 ms` release).
  - MVCC transactions, snapshots, and checkpoint/WAL-rotation crashes (`axion-storage`).
  - Raft leader elections, asymmetric network partitions, packet drops/duplicates/delays, gray nodes, node crashes, and `InstallSnapshot` log compaction (`axion-consensus`, `axion-db`).
  - Secondary index consistency across crashes (`axion-schema`).
- **Zero-dependency core**: All 10 core crates compile with pure Rust `std` (no C/C++ toolchains, OpenSSL, or `tokio`).
- **Cohesive vertical slice**: Combines WAL + MVCC + PITR + Raft + SQL/indexes + PGWire v3 + `.axcol` columnar analytics + `.axion` codegen in one workspace.

## 2. Where Production Databases Are Ahead

| Dimension | Production DBs (Postgres, SQLite, TigerBeetle, DuckDB) | AxionDB (current status) |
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
- **In-process reads & columnar analytics** are already competitive with embedded in-memory/hybrid engines due to zero IPC/deserialization overhead on `RowStore` and contiguous `.axcol` buffers. External wire-protocol numbers (Section 4) include client/IPC overhead and are much lower.
- **Synced writes** (~`2.4k–3.5k` ops/s) match single-writer `fsync`-per-operation storage (~`300 us` p50 per `sync_all()`). Group commit (`PgServer`), Linux `io_uring` backends (`OsEnv`), and LSM/SSTable paging (`LsmStore`) are now implemented; the next levers are release-build and wire-protocol efficiency (including PGWire framing/coalescing), connection concurrency, and storage-engine tuning at larger dataset sizes.

## 4. Reproducible External Comparison (`scripts/bench_compare.py`)

`scripts/bench_compare.py` is a stdlib-only harness comparing AxionDB against SQLite (`sqlite3`) on identical schemas, indexes, and SQL text. It implements a minimal PostgreSQL wire v3 client for AxionDB (`StartupMessage`, simple `Query`, `RowDescription`/`DataRow`/`CommandComplete`/`ErrorResponse`; unauthenticated local or optional cleartext password, no SCRAM/TLS) and can launch `axion serve` on an ephemeral port with a temporary data directory, wait for readiness, and shut it down.

### Methodology
- Deterministic parameters from `--seed`, `--rows`, `--repeat`, and `--batch-size`; JSON records the parameters, per-workload SQL-plan SHA-256, and environment details.
- Same schema and secondary index for every workload: `(id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL, name TEXT NOT NULL)` plus an index on `grp`.
- Workloads: `bulk_insert` (multi-row `INSERT` of `--batch-size` rows), `individual_insert` (one-row `INSERT`), `point_select` (primary-key lookup), `indexed_range` (indexed `grp >= low AND grp <= low+span`), `aggregate_group_by` (`COUNT(*)`, `SUM(val)`, `AVG(val)` by `grp`), and `mixed_read_write` (alternating 50/50 point SELECT and one-row INSERT).
- Schema creation and read-workload preload are untimed; insert workloads time inserts into an empty indexed table. Both engines run in autocommit (one durable statement per transaction): SQLite defaults (`isolation_level=None`, default journal/synchronous), AxionDB `axion serve` defaults. No tuning is applied.
- `ops/s` counts timed statements; p50/p95/p99 are nearest-rank percentiles of per-statement client-observed latency in ms. For `bulk_insert`, the op is one multi-row statement (JSON also reports `rows_per_sec`).
- Optional PostgreSQL comparison uses `psycopg`/`psycopg2` when installed with `--postgres-url`, otherwise a single-session `psql \timing` fallback via `--pg-bin` (using `--postgres-url` or psql default/PG* env) or `psql` on PATH with `--postgres-url`; if neither is available it is cleanly skipped and recorded.

### Local small-run results (non-authoritative)
Run on a local Linux x86_64 host with Python 3.14.10 and SQLite 3.54.1 against a **dev (unoptimized) build** of `axion` from this branch:
```bash
python3 scripts/bench_compare.py \
  --axion-bin /tmp/opencode/axion-t-benchcompare/debug/axion \
  --rows 500 --repeat 200 --seed 42 \
  --json-out /tmp/opencode/bench-small.json \
  --markdown-out /tmp/opencode/bench-small.md
```
Parameters: `rows=500`, `repeat=200`, `seed=42`, `batch_size=100`; query plan SHA-256 `dec8638cacdd6c24422a325b0d5fad13be82de942040551f19f60824e54e971c`. Optional PostgreSQL was skipped (not requested; no local server).

| Workload | Engine | Ops/s | p50 (ms) | p95 (ms) | p99 (ms) | Ops | Unit |
| --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| bulk_insert | axion | 166.40 | 5.6151 | 7.6641 | 7.6641 | 5 | batch statement (100 rows max) |
| bulk_insert | sqlite | 5,935.41 | 0.1574 | 0.2266 | 0.2266 | 5 | batch statement (100 rows max) |
| individual_insert | axion | 1,973.53 | 0.4713 | 0.8368 | 1.0942 | 500 | single-row insert statement |
| individual_insert | sqlite | 24,615.62 | 0.0391 | 0.0457 | 0.0645 | 500 | single-row insert statement |
| point_select | axion | 1,032.15 | 0.8081 | 1.5710 | 2.0812 | 200 | query |
| point_select | sqlite | 67,200.78 | 0.0138 | 0.0232 | 0.0379 | 200 | query |
| indexed_range | axion | 623.21 | 1.5212 | 2.3414 | 2.6467 | 200 | query |
| indexed_range | sqlite | 28,700.51 | 0.0327 | 0.0440 | 0.0751 | 200 | query |
| aggregate_group_by | axion | 156.41 | 5.4360 | 9.0418 | 9.5378 | 200 | query |
| aggregate_group_by | sqlite | 4,824.43 | 0.1909 | 0.3096 | 0.3350 | 200 | query |
| mixed_read_write | axion | 727.10 | 1.1602 | 2.1840 | 5.4116 | 200 | mixed operation |
| mixed_read_write | sqlite | 30,977.71 | 0.0386 | 0.0534 | 0.0652 | 200 | mixed operation |

**Caveats (do not treat these as authoritative benchmarks):**
- Local, very small scale (`500` rows; only `5` bulk-insert statements, so its percentiles are coarse); AxionDB is a single node and was a debug/dev build, while SQLite is embedded via Python's C `sqlite3` extension (no IPC).
- AxionDB is reached over TCP PGWire, so client/serialization/round-trip overhead is included; SQLite's numbers are in-process. Durability/journal defaults differ by engine (both autocommit, untuned).
- Queries were executed successfully, but result sets were not cross-validated between engines.
- The Python client sets `TCP_NODELAY` and best-effort Linux `TCP_QUICKACK` while reading. Without `TCP_QUICKACK`, this host showed ~40 ms delayed-ACK stalls per AxionDB statement (also reproduced with `psql`) due to the server's current multi-write PGWire framing; those stalls are a transport/framing artifact, not pure engine compute time.
- This small run is for validating the harness and capturing a reproducible baseline; environment, hardware, build profile, concurrency/load, dataset size, and SQL complexity will change results substantially (a repeat during a busy shared-host build showed much higher latency variance).

### Running larger comparisons
Build an optimized CLI and run a larger deterministic workload (temporary data dir / ephemeral port are handled by the script):
```bash
cargo build --release -p axion-cli
python3 scripts/bench_compare.py \
  --axion-bin target/release/axion \
  --rows 100000 --repeat 500 --seed 42 --batch-size 100 \
  --json-out bench.json --markdown-out bench.md
```
Use `--axion-addr host:port` for an already-running server, `--skip-axion`/`--skip-sqlite` to isolate an engine, and `--postgres-url postgresql://user@host:port/db --pg-bin psql` for an optional PostgreSQL run (or rely on installed `psycopg`/`psycopg2`; `--pg-bin psql` alone uses psql default/PG* env). PostgreSQL is skipped whenever `--postgres-url` (and psql/PG* for the fallback) is not supplied; there is no separate `--skip-postgres` flag. `python3 scripts/bench_compare.py --self-check` runs the stdlib-only determinism/percentile/protocol helper checks. Report repeated runs and pin the machine/build details when comparing changes; do not commit generated benchmark artifacts unless intentionally recording a release baseline.


## 4.1 Release Performance Optimization Pass (2026-12-24)

A release-build profiling pass identified repeated catalog/schema/stat lookups, snapshot-history capture on idle LSM stores, BTreeMap merge/clone overhead on memtable scans, 3-syscall PGWire message framing, per-row String/Vec conversions, and the full joined-source path for simple single-table GROUP BY queries. The optimized build was measured on the same host (Linux x86_64, rows=1000, repeat=500, seed=42, batch_size=100) against the pre-optimization release build and SQLite:

| Workload | Axion before | Axion after | Speedup | SQLite | Axion/SQLite (after) |
| --- | ---: | ---: | ---: | ---: | ---: |
| bulk_insert (100 rows/stmt) | 752 stmt/s | 1,704 stmt/s | 2.27x | 11,242 | 6.6x slower |
| individual_insert | 9,063/s | 18,290/s | 2.02x | 57,862 | 3.2x slower |
| point_select | 7,118/s | 25,480/s | 3.58x | 164,200 | 6.4x slower |
| indexed_range | 1,797/s | 4,406/s | 2.45x | 37,253 | 8.5x slower |
| aggregate_group_by | 666/s | 1,835/s | 2.76x | 6,485 | 3.5x slower |
| mixed_read_write | 11,866/s | 16,699/s | 1.41x | 73,641 | 4.4x slower |

The comparison remains asymmetrical (AxionDB over TCP PGWire with a Python stdlib client vs embedded SQLite C API). The in-process relational SQL engine probe (release, 1000-row table) showed larger gains and is now comparable to or faster than embedded SQLite on several point/insert workloads:
- point select: 55.8 us -> 2.16 us p50
- indexed range: 103.2 us -> 13.7 us p50
- `COUNT(*)`: 373 us -> 0.8 us p50 (maintained row-count fast path)
- `GROUP BY` aggregate: 436 us -> 141 us p50
- single insert: 10.5 us -> 4.73 us p50
- batch 100-row insert: 5294 us -> 262 us p50

Optimizations landed: schema-aware catalog/lookup/stats helpers and single-table grouped/COUNT fast paths (`feat/perfsql`), memtable scan fast paths and idle snapshot-history skip (`feat/perfstorage`), buffered single-write PGWire responses / direct text-row encoding / reduced per-query allocations / TCP_NODELAY (`feat/perfwire`). Further work to beat SQLite end-to-end over PGWire is dominated by transport/client IPC, network round trips and protocol framing rather than SQL execution; in-process SQL gaps remain mainly in bulk inserts (CDC/history/index fan-out) and range result serialization.

## 4.2 Fair In-Process Relational SQL Comparison (`axion-sql-bench`)

`axion-sql-bench` is a std-only edge crate (binary + library) that compares
`axion_schema::TableEngine::execute_sql` directly against the system SQLite C API
(`/usr/lib/libsqlite3.so`) in the same process, with no network, client, or Python bridge in the
measurement path. SQLite is called through raw `#[link(name = "sqlite3")]` FFI declarations
(`sqlite3_open`/`exec`/`prepare_v2`/bind/step/column/finalize/close/errmsg); no `rusqlite` or other
crate dependency is added. The edge dependency decision is recorded in `AGENT.md`.

### Methodology
- Both engines use fresh temporary on-disk files/dirs under `std::env::temp_dir()` (honoring
  `TMPDIR`), created per workload and removed at exit; the same schema
  `(id INT PRIMARY KEY, grp INT NOT NULL, val INT NOT NULL, name TEXT NOT NULL)` plus an index on
  `grp`, the same deterministic dataset (`splitmix64(seed, id)`, 64 groups), and the same logical
  SQL workloads. Schema creation and read-workload preload are untimed.
- Workloads: `point_select`, `indexed_range` (`grp >= low AND grp <= high ORDER BY id`),
  `aggregate_group_by` (`grp, COUNT(*), SUM(val), MIN(val), MAX(val) ... ORDER BY grp`),
  `count_star`, `individual_insert`, `bulk_insert` (`--batch-size` rows per statement),
  `mixed_read_write` (alternating point SELECT and one-row INSERT), `pk_range`
  (`id >= lo AND id < hi ORDER BY id`), `update_point` (`UPDATE ... SET val = ? WHERE id = ?`),
  `delete_insert` (DELETE by PK then INSERT replacement as one timed op), `join_lookup`
  (parent/child equi-join by parent PK, ordered by child id), `transaction_insert`
  (`--batch-size` single-row INSERTs inside one explicit `BEGIN`/`COMMIT` per op), and
  three 15-column-table (3 scalar + 12 TEXT) workloads: `wide_range` (selects only
  `id, grp, val`), `wide_text_range` (selects `id, grp, t03, t07, t12`), and `wide_group_by`
  (15-column-table `GROUP BY grp` aggregate). Join uses deterministic `bench_parents` /
  `bench_children` tables (parents = `max(1, rows/4)`, children = `rows`, indexed by PK and
  `parent_id`); wide uses `bench_wide` with `idx_bench_wide_grp`. Setup and preload are untimed.
- Three measured variants: `axion` (`TableEngine::execute_sql`, parses/plans literal SQL on every
  call), `sqlite-prepared` (each statement template prepared once outside the timed loop and
  parameters bound per op; the sensible embedded baseline), and `sqlite-unprepared`
  (`sqlite3_exec` on the same literal SQL text each op, paying parse/plan cost every call).
  For `delete_insert` the prepared baseline resets/binds/steps a prepared DELETE then a prepared
  INSERT inside the timed op; AxionDB and SQLite unprepared run the same two SQL statements in
  order. For `transaction_insert` AxionDB executes separate `BEGIN`, INSERT, `COMMIT` calls while
  SQLite prepared executes one-row INSERTs through a prepared statement inside `BEGIN`/`COMMIT`.
- Both engines run autocommit (one durable statement per transaction) with defaults:
  SQLite 3.54.1 reports `journal_mode=delete`, `synchronous=2` (FULL), `page_size=4096`,
  `temp_store=0`; AxionDB uses `LsmConfig` default `SyncPolicy::OnFlush`, and every autocommit
  `execute_sql` write calls `LsmStore::flush()` (WAL `sync_all`), with the default 4 MiB
  auto-flush threshold. `transaction_insert` uses explicit `BEGIN`/`COMMIT` in both engines:
  AxionDB buffers writes in the transaction overlay and flushes once at COMMIT; SQLite commits
  the transaction once (rollback journal, `synchronous=FULL`). No tuning or PRAGMAs are applied.
- Per-op latency is sampled from `Instant::now()` in exact microsecond fractions (ns resolution)
  around the engine call/materialization; JSON includes the raw `samples_us` array plus
  nearest-rank p50/p95/p99, min/mean/max, ops/s, `rows_per_sec` (inserted rows per wall second,
  `0` for read/update workloads), and wall elapsed time. Markdown includes a `Rows/s` column.
- **Verification**: every engine result is checked against an independently recomputed expected
  row-count and FNV-1a checksum over canonical row values (all SELECT rows across all ops), and
  after each timed loop `SELECT COUNT(*), SUM(id), SUM(val), MIN(val), MAX(val)` is checked
  against the simulated final table state and across engines. For `update_point` and
  `delete_insert` the expected final state is recomputed by applying each deterministic update/
  replacement in order (so modified values are checked via count/sum/min/max), for `join_lookup`
  the aggregate is over `bench_children`, and for wide workloads over `bench_wide`. The run exits
  non-zero if any row count or checksum differs.

Run it:
```bash
cargo build --release -p axion-sql-bench
./target/release/axion-sql-bench --rows 1000 --repeat 500 --seed 42 --batch-size 100 \
  --engine both --sqlite-mode both --json-out bench.json --markdown-out bench.md
./target/release/axion-sql-bench --self-check

# reproducible expanded matrix (rows=1000/repeat=500 and rows=10000/repeat=100), reports outside repo:
BENCH_MATRIX_OUT=/tmp/opencode/bench-matrix scripts/bench_matrix.sh
# optional short embedded loadtest smoke: BENCH_MATRIX_LOADTEST=1 scripts/bench_matrix.sh
```

### Release results (Linux x86_64, i7-1255U, SQLite 3.54.1, release, `--rows 1000 --repeat 500 --seed 42 --batch-size 100`)
All 24 result rows verified (`Verification: OK`), with identical checksums across AxionDB and both
SQLite variants. `p50` latency in microseconds; ops/s is timed statements per second.

| Workload | Axion ops/s | Axion p50/p95/p99 (us) | SQLite prepared ops/s | Prepared p50/p95/p99 (us) | SQLite unprepared ops/s | Unprepared p50/p95/p99 (us) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| point_select | 385,856 | 2.194 / 2.842 / 3.731 | 342,247 | 2.498 / 4.270 / 7.458 | 230,587 | 3.873 / 6.121 / 7.042 |
| indexed_range | 30,563 | 25.094 / 32.672 / 37.849 | 33,822 | 25.006 / 29.706 / 34.752 | 30,119 | 27.951 / 33.739 / 43.066 |
| aggregate_group_by | 5,756 | 161.187 / 191.150 / 222.590 | 5,905 | 156.860 / 190.131 / 242.144 | 5,551 | 162.544 / 232.833 / 321.742 |
| count_star | 1,168,101 | 0.764 / 0.821 / 0.873 | 442,328 | 2.079 / 2.552 / 4.859 | 343,784 | 2.730 / 3.055 / 5.556 |
| individual_insert | 216,566 | 4.207 / 5.854 / 8.483 | 69,028 | 13.359 / 16.160 / 27.568 | 60,995 | 15.536 / 20.663 / 27.698 |
| bulk_insert (100 rows/stmt) | 2,419 | 272.669 / 376.335 / 461.717 | 8,006 | 129.153 / 168.236 / 197.496 | 6,506 | 145.835 / 203.389 / 249.318 |
| mixed_read_write | 246,483 | 4.093 / 5.583 / 7.422 | 115,049 | 5.746 / 16.098 / 24.545 | 98,320 | 13.659 / 17.736 / 21.285 |
| pk_range (50 rows) | 52,508 | 12.428 / 15.532 / 18.758 | 49,867 | 15.651 / 18.363 / 20.897 | 47,532 | 16.510 / 19.566 / 21.309 |

Smaller extra run at `--rows 10000 --repeat 100 --seed 42 --batch-size 100` (also `Verification: OK`)
shows the same shape: Axion p50 `point_select` 3.350 us vs SQLite prepared 3.452 us;
`indexed_range` 228.8 us vs 241.9 us; `aggregate_group_by` 1,548 us vs 1,599 us; `count_star`
0.788 us vs 2.611 us; `individual_insert` 4.189 us vs 13.088 us; `bulk_insert` 248.2 us vs
81.5 us; `mixed_read_write` 4.560 us vs 7.322 us; `pk_range` 12.290 us vs 16.885 us.

### Context from the optimization pass and remaining gaps
The `feat/perfsql`/`feat/perfstorage` in-process probe recorded p50 `point select` 2.16 us,
`indexed range` 13.7 us, `COUNT(*)` 0.8 us, `GROUP BY` 141 us, single insert 4.73 us, and 100-row
batch insert 262 us. This independent harness lands in the same band (2.19 us, 0.764 us, 161 us,
4.21 us, 273 us); the `indexed_range` difference is workload-shape dependent (4-group span over the
64-group seeded dataset vs the earlier probe's query) and the batch figure includes full on-disk
temp-dir autocommit syncs. It confirms the earlier pass closed most read/insert hot-path gaps.

Remaining gaps/levers:
- **Bulk inserts** are still ~3.3x slower than SQLite prepared on p50 (272.7 us vs 129.2 us at
  1k rows; 248.2 us vs 81.5 us at 10k rows). Per-row CDC/history logging, secondary-index fan-out,
  row encoding/copies, and literal multi-row SQL parsing dominate; a batched insert path that
  avoids per-row history/CDC overhead or amortizes parse/plan and index updates is the main lever.
- **Range and grouped aggregation** are now roughly at parity with prepared SQLite at 1k rows and
  slightly faster on p50 at 10k rows, but result serialization/row-vector/String allocation still
  sets the floor; prepared/protocol reuse and leaner row materialization would help further.
- **Point reads, COUNT(*), inserts, mixed R/W, and PK ranges** are faster than prepared SQLite in
  this in-process setup, partly because AxionDB's COUNT fast path and WAL-sync write path do less
  work per statement than SQLite's rollback-journal transaction; SQLite prepared vs unprepared
  shows the parse/plan cost that AxionDB still pays on every call.
- **Caveats**: on this host `/tmp` is tmpfs, so `fsync`/`sync_all` is much cheaper than on physical
  disk; both engines share that filesystem, so relative results are meaningful but absolute write
  latency is not a physical-disk durability number. AxionDB uses a LSM WAL with `SyncPolicy::OnFlush`
  plus per-autocommit `flush()` (one WAL `sync_all`), while SQLite defaults to a rollback journal
  with `synchronous=FULL` (also durable per transaction, different I/O pattern). Results are
  single-threaded, single-node, fixed-schema, wall-clock samples on one shared host and should be
  re-run on representative hardware/storage before treating them as production baselines. Generated
  JSON/Markdown reports contain exact `samples_us` arrays and are not committed.

### Integrated results after optimization round 2 (2026-12-24)

After merging `feat/perfengine2` (owned-batch LSM apply, direct index encoding, pre-encoded CDC/history helpers, INT GROUP BY fast path, slice-by-16 CRC32C, `scan_visit`/`get_with`) and `feat/perfserver2` (single-client direct PGWire execution, buffered frontend reads, reduced per-query permission/RLS/audit/QoS allocations), the same release workloads were re-run (`rows=1000`, `repeat=500`, `seed=42`, `batch_size=100`; host load noted in caveats):

| In-process workload | Axion p50 (us) | SQLite prepared p50 (us) | Result |
| --- | ---: | ---: | --- |
| point_select | 7.48 | 7.89 | Axion slightly faster |
| indexed_range | 29.94 | 31.78 | Axion faster |
| aggregate_group_by | 127.95 | 169.53 | Axion faster |
| count_star | 1.01 | 2.87 | Axion faster |
| individual_insert | 4.29 | 18.67 | Axion faster |
| bulk_insert (100 rows/stmt) | 208.64 | 150.67 | Axion ~1.38x slower |
| mixed_read_write | 3.57 | 9.03 | Axion faster |
| pk_range (50 rows) | 12.31 | 15.68 | Axion faster |

All 24 fair-benchmark results verified row counts/checksums (`Verification: OK`). The bulk-insert gap narrowed from ~2.1–3.3x to ~1.38x; per-row CDC/history/index encoding and literal multi-row parsing remain the main levers.

PGWire vs Python-embedded SQLite (same parameters, asymmetrical transport included):
- `individual_insert`: 21,077/s (p50 41.9us) vs SQLite 51,937/s (18.0us)
- `point_select`: 17,366/s (56.9us) vs 143,554/s (6.5us)
- `indexed_range`: 3,202/s (242us) vs 34,158/s (27.7us)
- `aggregate_group_by`: 2,931/s (337us) vs 6,275/s (157us)
- `mixed_read_write`: 43,503/s (22.6us) vs 73,522/s (17.7us)
- `bulk_insert`: 1,993/s (0.499ms) vs 10,809/s (0.089ms)

The remaining PGWire gap is dominated by TCP/loopback + Python client + protocol framing asymmetry (SQLite is embedded in-process), not SQL execution; under the same in-process harness AxionDB is faster on 7/8 workloads. Next performance levers: bulk insert CDC/history/index batching, projection pushdown to avoid decoding unselected TEXT columns, prepared-statement/plan caching for repeated SQL, Unix-socket/shared-memory local transport or a compiled Rust client, and result-row streaming for large result sets.

### Expanded workload matrix after perfscan3/perfbulk3 (2026-12-25)

After merging the projection-pushdown/selective-decode and bulk-insert fast-path work on `main`
(`ece998e`, including `feat/perfscan3` and `feat/perfbulk3`), `axion-sql-bench` was extended to
15 workloads (original 8 plus `update_point`, `delete_insert`, `join_lookup`,
`transaction_insert`, `wide_range`, `wide_text_range`, `wide_group_by`) and run via
`scripts/bench_matrix.sh` on the same host (Linux x86_64, i7-1255U, SQLite 3.54.1, release,
`--seed 42 --batch-size 100 --engine both --sqlite-mode both`). Both matrix runs reported
`Verification: OK` with **45/45 results** and identical result/verify checksums across AxionDB
and both SQLite variants. Reports were written to `/tmp/opencode/bench-matrix-benchx3/` and are
not committed.

#### `rows=1000`, `repeat=500`, `batch_size=100`

| Workload | Axion ops/s | Axion p50/p95/p99 (us) | SQLite prepared ops/s | Prepared p50/p95/p99 (us) | SQLite unprepared ops/s | Unprepared p50/p95/p99 (us) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| point_select | 164,741 | 5.29 / 5.83 / 6.67 | 168,801 | 5.51 / 6.95 / 10.15 | 227,800 | 4.00 / 5.31 / 7.37 |
| indexed_range | 35,930 | 20.15 / 24.70 / 28.11 | 32,031 | 26.00 / 32.69 / 38.68 | 29,835 | 28.30 / 35.04 / 40.90 |
| aggregate_group_by | 8,727 | 102.99 / 119.77 / 133.53 | 5,881 | 157.12 / 193.30 / 282.54 | 5,364 | 163.62 / 248.56 / 414.42 |
| count_star | 1,155,124 | 0.74 / 0.80 / 0.90 | 396,273 | 2.40 / 2.77 / 5.01 | 329,097 | 2.86 / 3.35 / 5.51 |
| individual_insert | 455,629 | 1.95 / 2.52 / 3.77 | 71,676 | 13.35 / 15.27 / 18.38 | 66,148 | 14.32 / 16.09 / 17.51 |
| bulk_insert (100 rows/stmt) | 7,291 | 81.96 / 110.19 / 147.50 | 6,343 | 146.65 / 259.90 / 319.93 | 5,028 | 182.54 / 272.39 / 343.63 |
| mixed_read_write | 377,512 | 2.35 / 2.75 / 5.64 | 100,228 | 9.33 / 18.89 / 24.58 | 98,193 | 13.83 / 16.81 / 27.04 |
| pk_range (50 rows) | 55,005 | 12.11 / 13.86 / 16.82 | 51,557 | 14.86 / 15.73 / 17.69 | 45,615 | 17.15 / 18.81 / 21.06 |
| update_point | 2,360 | 393.69 / 623.17 / 838.61 | 73,255 | 12.81 / 16.46 / 21.77 | 62,229 | 14.26 / 22.67 / 29.49 |
| delete_insert | 65,667 | 15.55 / 23.64 / 27.64 | 26,859 | 33.06 / 63.20 / 79.83 | 25,409 | 34.10 / 61.45 / 80.46 |
| join_lookup | 1,949 | 433.00 / 904.46 / 1176.42 | 84,967 | 10.34 / 16.99 / 26.71 | 51,130 | 17.42 / 38.87 / 75.71 |
| transaction_insert (100 rows/tx) | 131 | 7506.12 / 15284.60 / 17206.57 | 6,033 | 163.09 / 252.16 / 335.05 | 3,695 | 247.85 / 408.60 / 545.65 |
| wide_range (scalar projection) | 76,685 | 10.29 / 14.46 / 25.74 | 136,969 | 6.04 / 7.10 / 10.26 | 100,675 | 8.12 / 10.79 / 15.18 |
| wide_text_range (partial TEXT) | 53,283 | 13.29 / 22.11 / 35.30 | 80,221 | 9.41 / 15.28 / 17.52 | 77,861 | 10.19 / 12.66 / 15.70 |
| wide_group_by | 3,325 | 272.96 / 432.72 / 544.46 | 5,173 | 173.84 / 262.40 / 403.41 | 5,241 | 172.83 / 223.50 / 405.64 |

#### `rows=10000`, `repeat=100`, `batch_size=100`

| Workload | Axion ops/s | Axion p50/p95/p99 (us) | SQLite prepared ops/s | Prepared p50/p95/p99 (us) | SQLite unprepared ops/s | Unprepared p50/p95/p99 (us) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| point_select | 289,927 | 2.62 / 3.01 / 6.09 | 269,876 | 2.95 / 10.01 / 11.46 | 193,452 | 4.67 / 6.80 / 9.64 |
| indexed_range | 3,302 | 195.05 / 389.29 / 449.69 | 2,804 | 280.22 / 501.54 / 567.03 | 3,312 | 236.23 / 334.79 / 403.80 |
| aggregate_group_by | 618 | 1044.92 / 2928.15 / 3568.43 | 484 | 1997.45 / 2651.80 / 2748.11 | 448 | 2065.21 / 3287.40 / 3863.31 |
| count_star | 890,036 | 0.86 / 0.99 / 2.41 | 130,008 | 6.71 / 11.21 / 20.74 | 207,938 | 4.35 / 6.38 / 10.09 |
| individual_insert | 284,882 | 2.38 / 9.65 / 12.31 | 38,320 | 25.55 / 33.37 / 42.15 | 53,863 | 17.02 / 27.29 / 38.08 |
| bulk_insert (100 rows/stmt) | 8,283 | 94.37 / 161.08 / 186.64 | 8,603 | 97.47 / 239.37 / 276.94 | 7,693 | 99.28 / 242.01 / 360.58 |
| mixed_read_write | 226,494 | 3.35 / 6.87 / 16.33 | 61,925 | 15.52 / 35.97 / 43.90 | 64,980 | 16.30 / 28.86 / 52.88 |
| pk_range (50 rows) | 31,380 | 20.37 / 34.36 / 66.46 | 32,102 | 24.39 / 34.06 / 36.91 | 32,167 | 21.65 / 34.31 / 63.98 |
| update_point | 198 | 4865.09 / 6481.01 / 6959.63 | 37,892 | 25.82 / 38.74 / 47.04 | 25,468 | 39.02 / 48.66 / 52.68 |
| delete_insert | 78,173 | 11.75 / 16.11 / 22.69 | 18,607 | 46.10 / 88.05 / 118.80 | 14,169 | 52.17 / 128.29 / 225.76 |
| join_lookup | 174 | 5566.69 / 7400.45 / 8151.35 | 99,005 | 9.08 / 11.44 / 21.05 | 62,659 | 14.44 / 22.91 / 34.59 |
| transaction_insert (100 rows/tx) | 900 | 1026.03 / 1722.39 / 2088.32 | 9,016 | 101.27 / 166.85 / 202.95 | 4,167 | 194.39 / 422.33 / 518.24 |
| wide_range (scalar projection) | 48,194 | 19.32 / 25.77 / 39.89 | 98,978 | 6.88 / 14.84 / 50.56 | 71,039 | 9.53 / 21.74 / 36.52 |
| wide_text_range (partial TEXT) | 33,212 | 23.06 / 46.91 / 54.77 | 82,594 | 9.40 / 11.64 / 19.49 | 71,111 | 11.16 / 14.32 / 19.29 |
| wide_group_by | 159 | 6129.40 / 7791.36 / 8383.13 | 372 | 2265.77 / 4482.98 / 4809.95 | 504 | 1803.40 / 2934.01 / 3284.88 |

Inserted-row throughput (`rows_per_sec`, inserted rows / wall second) from the same runs:

| Workload | 1k Axion / SQLite prep | 10k Axion / SQLite prep |
| --- | ---: | ---: |
| individual_insert | 455,629 / 71,676 | 284,882 / 38,320 |
| bulk_insert | 729,125 / 634,316 | 828,331 / 860,270 |
| mixed_read_write | 188,756 / 50,114 | 113,247 / 30,962 |
| delete_insert | 65,667 / 26,859 | 78,173 / 18,607 |
| transaction_insert | 13,065 / 603,272 | 89,980 / 901,608 |

#### Observations and remaining levers
- **Existing 8 workloads**: at `rows=1000` AxionDB is faster than prepared SQLite on 7/8 p50
  workloads and essentially tied on `point_select` in this run (previous repeat showed Axion
  faster on `point_select`; host variance is material), while at `rows=10000` AxionDB is faster
  on 7/8 and tied on `bulk_insert` p50 (94.4 us vs 97.5 us; ops/s 8,283 vs 8,603). This confirms
  the earlier post-perf results on point/range/group/count/insert/bulk/mixed/pk workloads.
- **`delete_insert`** is faster than SQLite in this harness (15.6 us vs 33.1 us p50 at 1k;
  11.8 us vs 46.1 us at 10k) even though it runs two autocommit statements per op.
- **`update_point` / `join_lookup` expose clear unoptimized paths**: both scale linearly with
  table size. `update_point` p50 grows 394 us -> 4,865 us from 1k to 10k rows (SQLite stays
  ~13-26 us), and `join_lookup` grows 433 us -> 5,567 us (SQLite ~9-10 us), indicating UPDATE
  candidate selection and point/equi join execution are not yet using the PK/`parent_id` index
  and/or are scanning/decoding the whole table. These are the highest-value next optimizer
  targets.
- **`transaction_insert`**: combining 100 inserts in one explicit transaction is still much
  slower than prepared SQLite (13k vs 603k rows/s at 1k; 90k vs 902k rows/s at 10k), despite both
  engines syncing only once per COMMIT. The gap is per-statement parse/overlay/index work inside
  AxionDB's transaction path. Note the two parameter sets insert different total row counts
  (`repeat * batch_size`: 50,000 vs 10,000) and table size grows during the run, so the 1k/10k
  transaction numbers are not an iso-row-count comparison.
- **Wide table**: projection pushdown narrows the scalar/text gap (`wide_range` 19.3 us vs
  `wide_text_range` 23.1 us p50 at 10k; 10.3 vs 13.3 us at 1k), and both are within ~2-3x of
  SQLite. `wide_group_by` is ~5x slower than SQLite at 10k (6.13 ms vs 2.27 ms) and ~5x slower
  than the narrow `aggregate_group_by` (1.04 ms at 10k), indicating aggregate scans over wide
  tables still decode all 15 columns rather than projecting only `grp`/`val`; extending
  projection pushdown to aggregate/scan paths is the next lever.
- **Caveats**: shared-host single-threaded wall-clock samples on tmpfs (`/tmp`), not
  physical-disk durability; CPU scaling/frequency and background load caused visible run-to-run
  variance (e.g. 1k `point_select` p50 ranged ~2.2-7.2 us across repeats), so compare shapes and
  orders of magnitude rather than exact percentages. AxionDB uses one WAL sync per autocommit
  statement and one per explicit transaction COMMIT; SQLite uses rollback journal
  `synchronous=FULL` with one sync per autocommit/transaction. Generated JSON/Markdown reports
  remain uncommitted.

### Post-fix expanded matrix (2026-12-25, optimization round 3)

After merging `feat/perfupdate` (point-UPDATE fast path), `feat/perfwide` (streaming SST range merge, reusable projected decode, direct grouped accumulators), `feat/perfjoin` (source predicate pushdown + storage-index join lookup + optimizer cleanup), and `feat/perftxn` (fast single-row literal INSERT + transaction overlay/commit optimizations), the 15-workload matrix was rerun (`--seed 42 --batch-size 100 --engine both --sqlite-mode both`; all 45/45 results verified per run). Host was shared/noisy; p50 in microseconds:

| Workload | Axion 1k | SQLite prep 1k | Axion 10k | SQLite prep 10k |
| --- | ---: | ---: | ---: | ---: |
| point_select | 4.93 | 5.86 | 4.70 | 3.16 |
| indexed_range | 19.78 | 26.03 | 170.16 | 269.42 |
| aggregate_group_by | 70.05 | 165.25 | 603.90 | 1811.48 |
| count_star | 0.82 | 2.19 | 0.94 | 3.59 |
| individual_insert | 1.84 | 16.59 | 3.82 | 15.10 |
| bulk_insert (100 rows) | 98.33 | 153.76 | 109.50 | 98.51 |
| mixed_read_write | 2.19 | 13.73 | 2.68 | 12.54 |
| pk_range (50 rows) | 10.76 | 19.44 | 11.93 | 15.19 |
| update_point | 8.30 | 20.08 | 5.51 | 12.49 |
| delete_insert | 7.25 | 31.52 | 14.32 | 47.91 |
| join_lookup | 42.07 | 9.43 | 59.39 | 9.96 |
| transaction_insert (100 rows/tx) | 435.80 | 180.49 | 306.48 | 123.58 |
| wide_range (scalar) | 7.76 | 6.23 | 18.96 | 6.79 |
| wide_text_range (partial TEXT) | 9.88 | 9.43 | 25.74 | 15.66 |
| wide_group_by | 124.83 | 172.38 | 2925.63 | 1902.15 |

Key outcomes vs the pre-fix expanded matrix: `update_point` improved from 394us→8.3us (1k) and 4865us→5.5us (10k); `join_lookup` from 433us→42us (1k) and 5567us→59us (10k); `transaction_insert` from 7506us→436us (1k) and 1026us→306us (10k); `wide_group_by` from 273us→125us (1k) and 6129us→2926us (10k). Remaining gaps: indexed join/transaction batching are still 2–6x behind prepared SQLite, wide-table scans/aggregates still validate/decode skipped TEXT bytes and lack an SST block cache, and `bulk_insert` is parity at 10k. All checksums and final-state verification passed.

Additional benchmarks after the fixes:
- TPC-H-style (`scale=0.01`, seed 42): dataset 60,000 lineitems; setup 10.5s (host load); Q1 47.5ms, Q3 7.6ms, Q5 35.9ms, Q6 5.7ms, Q14 43.2ms, Q19 32.9ms; all row counts/checksums matched. Q3/Q19 improved substantially from the join fast path.
- Embedded PGWire loadtest (release, 4 clients×1000 mixed): 27,391 ops/s (0 errors, p50 74us point/insert, 127us aggregate), up from 5,000 ops/s before round 3; all invariants passed. Previous run also recorded read-only 18,299 ops/s, aggregate 9,742 ops/s, transaction-contention 563 ops/s with 1,593 retried `40001` conflicts, and 8×2000 mixed 2,818 ops/s.
- External PGWire vs Python-embedded SQLite (`scripts/bench_compare.py`, 10k rows): all workloads complete; transport/client IPC asymmetry still dominates this comparison.

## 5. PGWire Load, Soak & Benchmark Harness (`axion-loadtest`, Linux)

`axion-loadtest` is a std-only edge crate over `axion-pgwire` (`PgClient`) and, in embedded mode,
`axion-schema`/`axion-storage`/`axion-hal::OsEnv` (`TableEngine<OsEnv>` + `PgServer`). It collects
bounded log-linear latency histograms (p50/p95/p99/p99.9), throughput, rows, SQLSTATE error
counters, per-client connection times, setup/prewarm time, and Linux `/proc/self/status`
`VmRSS`/`VmHWM`, plus deterministic JSON reports and row-count/sum invariants.

### Modes and workloads

- **Embedded** (default, no `--addr`): creates a fresh temporary `OsEnv`, opens an owned
  `TableEngine<OsEnv>`, starts `PgServer` on `127.0.0.1:0` running `serve_with_shutdown`
  (a shutdown flag stops acceptance, drains handlers, and flushes state; no dummy connects),
  creates `--table` (default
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
  statement reuse), embedded mode uses one `PgServer` task with `serve_with_shutdown` and
  default 5 s drain grace, `SUM(id)`/`SUM(val)` rely on i64 aggregate range (very large
  key/rows combinations can overflow SQL `SUM`), and no Prometheus/CSV output or coordinated
  multi-host load generation.

## 6. CI & Soak QA Workflow

The production QA tools are wired into GitHub Actions with bounded runtimes so PRs and nightly
soaks catch regressions without turning into long hardware runs. Reports are uploaded as GitHub
Actions artifacts; generated reports are not committed.

### `.github/workflows/ci.yml` (`qa-tools` job)

```sh
cargo build -p axion-cli -p axion-loadtest
python3 scripts/bench_compare.py --self-check
python3 scripts/sql_diff_sqlite.py --self-check
python3 scripts/sql_diff_sqlite.py --rows 12 --seed 42 \
  --axion-bin target/debug/axion --json-out sql-diff-ci.json
./target/debug/axion-loadtest --clients 2 --ops-per-client 100 \
  --workload mixed --seed 42 --report-json loadtest-ci.json
```

Artifacts: `sql-diff-ci.json`, `loadtest-ci.json`. No latency thresholds are asserted.

### `.github/workflows/soak.yml` (`qa-soak` job, nightly + `workflow_dispatch`)

```sh
cargo build --release -p axion-cli -p axion-loadtest
python3 scripts/bench_compare.py --self-check
python3 scripts/sql_diff_sqlite.py --self-check
python3 scripts/sql_diff_sqlite.py --rows 64 --seed 42 \
  --axion-bin target/release/axion --json-out sql-diff-soak.json
scripts/soak.sh --runs 1 --profile release -- \
  --clients 8 --ops-per-client 2000 --workload mixed \
  --read-pct 70 --rows-prewarm 1000 --seed 42 --fail-fast
# PostgreSQL is skipped unless --postgres-url is supplied.
python3 scripts/bench_compare.py --axion-bin target/release/axion \
  --rows 200 --repeat 50 --seed 42 \
  --json-out bench-soak.json --markdown-out bench-soak.md
```

`scripts/soak.sh` writes `soak-reports/soak-run-1.json` (the script builds the release binary
again from cache and fails on non-zero loadtest exit, `ok != true`, `invariants_ok != true`, or
any SQLSTATE error for the non-contention workload). Artifacts: `sql-diff-soak.json`,
`soak-reports/*.json`, `bench-soak.json`, `bench-soak.md`. The existing `soak-sim` matrix still
runs multi-seed release `axion sim` (500k cycles), `axion cluster-sim` (5 nodes, 20k ticks), and
the seeded WAL crash-recovery DST test for seeds `1, 42, 1337, 424242`.

### Local validation observed (debug build, Linux x86_64)

- `python3 scripts/bench_compare.py --self-check` and
  `python3 scripts/sql_diff_sqlite.py --self-check`: both print `self-check: OK`.
- `sql_diff_sqlite.py --rows 12 --seed 42` and `--rows 64 --seed 42`: **93 cases passed, 0
  failed, 6 skipped; 146/146 checks passed** (`PASS`).
- `axion-loadtest --clients 2 --ops-per-client 100 --workload mixed --seed 42`: **200/200
  successful ops, 0 failed, 0 transport errors, invariants `all_ok=true` (rows=1033/1033,
  sum_id=48000500791/48000500791, sum_val=512213/512213), result `OK`**.
- `scripts/soak.sh --runs 1 --profile debug -- --clients 2 --ops-per-client 20 --workload mixed
  --fail-fast` (via a temp `CARGO_TARGET_DIR`): **40/40 ops, invariants `all_ok=true`
  (rows=1005/1005), result `OK`**.
- `scripts/bench_compare.py --axion-bin <debug axion> --rows 100 --repeat 20 --seed 42`:
  completed all six workloads on both AxionDB and SQLite and recorded skipped `postgres`; this
  was a small harness validation run, not a benchmark result.

### Limitations

- The CI and nightly QA jobs are bounded smoke/regression checks (simulation and short embedded
  loadtest/soak runs), not a long-duration production soak, multi-host load test, or
  representative hardware benchmark.
- Loadtest and benchmark timings are wall-clock and host-dependent; workflows assert exit codes,
  invariant checks, and absence of unexpected SQLSTATE errors, never latency/throughput numbers.
  On this Linux host, per-statement latency was around 42–49 ms in the debug embedded loadtest
  due to the existing PGWire multi-write framing/delayed-ACK behavior, so CI should not encode
  timing expectations.
- `sql_diff_sqlite.py` covers a non-exhaustive portable SQL subset and explicitly skips six
  known dialect differences (`ILIKE`, raw boolean output, typed date/timestamp literals,
  `INTERSECT ALL`/`EXCEPT ALL`, `COLLATE NOCASE`, and scalar subqueries in `SELECT` projection).
- `bench_compare.py` runs AxionDB as a single node over TCP PGWire versus in-process Python
  SQLite, does not cross-validate query results between engines, and skips PostgreSQL unless
  `--postgres-url` is supplied (there is no `--skip-postgres` flag). Generated local reports
  should not be committed as baselines.