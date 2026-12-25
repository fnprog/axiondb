# Inspiration-Feature Benchmarks (TigerBeetle, Kuzu, LanceDB, Dolt, Zero, DuckDB Columnar)

This document records reproducible local benchmarks of AxionDB features inspired by external
systems, run sequentially on the same Linux host:

1. **TigerBeetle-style financial ledger / double-entry transfers**:
   TigerBeetle native ledger vs AxionDB SQL transactions over PGWire.
2. **Kuzu-style property graph traversal**:
   Kuzu embedded graph traversal vs AxionDB SQL parent/child indexed join.
3. **LanceDB-style vector search**:
   LanceDB embedded vector indexes vs Axion `axion-search` exact/IVF/HNSW indexes.
4. **Dolt-style data versioning**:
   Dolt branches/tags/commits and SQL time travel (`AS OF`) vs Axion `axion-lakehouse`
   branches/tags/snapshots and in-process columnar time-travel queries.
5. **Zero/Mono/Replicache-style local-first sync**:
   A real `@rocicorp/zero` 1.13.0 stack (Postgres logical replication + `zero-cache` + Node
   API/client) vs Axion `axion-sync` `SyncAuthority`/`Replica` wire roundtrips.
6. **DuckDB-style columnar/analytics and Parquet**:
   DuckDB embedded Python and PyArrow Parquet vs Axion `axion-columnar` vectorized operators
   and feature-gated `axion-arrow` Parquet export/import on a deterministic 100k/1M-row dataset.

All generated JSON/Markdown reports stayed outside the repository; the tables below are the
observed run summaries. These are small local engineering baselines, not hardware-independent
or marketing benchmarks.

## Environment and Build

- Host: Linux `7.3.7-2-cachyos` x86_64 (`Linux-7.3.7-2-cachyos-x86_64-with-glibc2.44`), 12 CPUs,
  ~15 GiB RAM (`nproc`/`free` observed). `/tmp` and `/dev/shm` are tmpfs on this host.
- Python: `/tmp/opencode/insp-venv/bin/python` 3.14.10 with `kuzu 0.11.3`,
  `lancedb 0.42.1`, `pyarrow 27.0.0`, `numpy 2.5.5`.
- TigerBeetle binary: `/tmp/opencode/insp-bench/tigerbeetle` (`0.18.2`).
- AxionDB was built release with release debuginfo disabled:

```bash
cd /tmp/opencode/axion-benchspecial1
CARGO_INCREMENTAL=0 CARGO_PROFILE_RELEASE_DEBUG=0 \
CARGO_TARGET_DIR=/tmp/opencode/axion-t-benchspecial1 \
cargo build --release -p axion-cli -p axion-search -p axion-sql-bench --bins
```

The Rust vector benchmark binary is `crates/axion-search/src/bin/vector_bench.rs`
(`vector_bench`). It uses only the `axion-search` crate and `std` (no new dependencies).

Validation run for this branch:

```bash
CARGO_INCREMENTAL=0 CARGO_PROFILE_RELEASE_DEBUG=0 \
CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 \
CARGO_TARGET_DIR=/tmp/opencode/axion-t-benchspecial1 cargo test --workspace
CARGO_INCREMENTAL=0 CARGO_PROFILE_RELEASE_DEBUG=0 \
CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 \
CARGO_TARGET_DIR=/tmp/opencode/axion-t-benchspecial1 \
cargo run -p axion-cli -- sim --cycles 100000 --seed 42
```

`cargo test --workspace` passed (including the new `vector_bench` unit test); the sim run printed
`AxionDB WAL DST PASSED` (`seed: 42`, `ops: 100000`, `crashes: 13102`,
`elapsed_ms: 1075`). Each script also has a `--self-check`:

```bash
/tmp/opencode/insp-venv/bin/python scripts/bench_inspirations_ledger.py --self-check
/tmp/opencode/insp-venv/bin/python scripts/bench_inspirations_graph.py --self-check
/tmp/opencode/insp-venv/bin/python scripts/bench_inspirations_vector.py --self-check
/tmp/opencode/axion-t-benchspecial1/release/vector_bench --self-check
```

## 1. TigerBeetle Ledger vs AxionDB SQL Ledger

### Commands

```bash
/tmp/opencode/insp-venv/bin/python scripts/bench_inspirations_ledger.py \
  --axion-bin /tmp/opencode/axion-t-benchspecial1/release/axion \
  --tigerbeetle-bin /tmp/opencode/insp-bench/tigerbeetle \
  --counts 1000,10000 --seed 42 --tb-batch 5 \
  --json-out /tmp/opencode/insp-ledger.json \
  --markdown-out /tmp/opencode/insp-ledger.md
```

### Methodology

- **TigerBeetle**: for each count, a fresh single-node replica is formatted and started with
  `tigerbeetle format --cluster=0 --replica=0 --replica-count=1 --development <file>` and
  `tigerbeetle start --addresses=127.0.0.1:<port> --development <file>`. The data file lives on
  `/dev/shm` (format creates a ~1.1 GiB file; it is deleted after the run). The script drives
  `tigerbeetle repl --cluster=0 --addresses=127.0.0.1:<port>` through a Python PTY with ANSI
  cursor-DSR responses. Accounts 1 and 2 are created, then `create_transfers` moves 1 unit from
  account 1 to account 2 for IDs `1..N` using comma-separated batch commands of up to 5
  transfers. The REPL line editor accepts at most ~512 input bytes: tested batches of 5
  (~380-byte command) and 6 (~453 bytes) worked, while 7 (~526 bytes) failed with a parse error.
  The script defaults to 5 and refuses `--tb-batch > 6`.
- **AxionDB**: for each count, a fresh `axion serve` process is launched on an ephemeral
  PGWire TCP port with a temporary data directory (server defaults, LSM/WAL durability), reached
  by the stdlib PGWire v3 simple-query client from `scripts/bench_compare.py`. Schema:
  `accounts(id INT PRIMARY KEY, balance INT NOT NULL)` and
  `transfers(id INT PRIMARY KEY, debit INT NOT NULL, credit INT NOT NULL, amount INT NOT NULL)`.
  Account 1 starts at `1,000,000`; account 2 at `0`. Each timed transfer is one explicit
  transaction of 5 sequential client round trips:
  `BEGIN; UPDATE accounts SET balance = <new debit balance> WHERE id = 1;
  UPDATE accounts SET balance = <new credit balance> WHERE id = 2;
  INSERT INTO transfers (id, debit, credit, amount) VALUES (<id>, 1, 2, 1); COMMIT`.
  Axion now supports `UPDATE ... SET balance = balance - 1` expressions, but this benchmark
  keeps client-supplied deterministic new balances so the workload matches the other engines
  exactly.
- **Timing**: sequential single client/process, no concurrency. TigerBeetle latency is
  write-to-JSON-response per `create_transfers` command (up to 5 transfers), including the
  REPL/PTY/JSON-printing overhead; prompt/handshake drain between commands is excluded from
  per-command latency but included in `Wall transfers/s`. `Command-latency transfers/s` divides
  `count` by the sum of measured command latencies (batch_size 5 for TigerBeetle). AxionDB
  latency is per 5-statement transfer transaction and its wall throughput equals the sum of
  transaction latencies plus negligible loop overhead. Percentiles are nearest-rank.
- **Verification (untimed)**: TigerBeetle `lookup_accounts` confirms account 1
  `debits_posted=N, credits_posted=0` and account 2 `credits_posted=N, debits_posted=0`;
  `lookup_transfers` checks first/last transfer fields (`debit_account_id=1`,
  `credit_account_id=2`, `amount=1`). Axion final balances must be
  `account 1 = 1,000,000-N`, `account 2 = N`; transfers must have
  `COUNT=N, SUM(amount)=N, MIN(id)=1, MAX(id)=N, SUM(debit)=N, SUM(credit)=2N`.
  All checks passed for both counts.

### Observed results (Linux x86_64, release, 2026-12-25)

| Count | Engine | Unit | Wall transfers/s | Command-latency transfers/s | p50 (ms) | p95 (ms) | p99 (ms) | Verify |
| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| 1,000 | axion | transfer transaction (BEGIN, 2 UPDATEs, INSERT, COMMIT) | 6,888.19 | 6,888.19 | 0.1397 | 0.2373 | 0.3082 | OK |
| 1,000 | tigerbeetle | transfer (REPL batch of up to 5, per-command timing) | 295.52 | 2,262.10 | 2.1792 | 2.7745 | 3.1715 | OK |
| 10,000 | axion | transfer transaction (BEGIN, 2 UPDATEs, INSERT, COMMIT) | 9,477.06 | 9,477.06 | 0.0909 | 0.1574 | 0.1982 | OK |
| 10,000 | tigerbeetle | transfer (REPL batch of up to 5, per-command timing) | 295.05 | 2,242.97 | 2.1681 | 2.9899 | 3.2949 | OK |

Additional verified data: Axion used 1,000/10,000 timed transactions (5,000/50,000 SQL
statements) and finished 1,000/10,000 transfers in `145.18 ms`/`1,055.18 ms` wall time.
TigerBeetle used 200/2,000 REPL commands; wall time including REPL prompt/handshake was
`3,383.83 ms`/`33,892.60 ms`, while summed command latencies gave 2,262/2,243 transfers/s
(about 452/449 commands/s). All 1,000/10,000 transfer statuses were
`tigerbeetle.CreateTransferStatus.created`.

### Caveats and limitations

- This compares a native financial ledger binary/protocol against relational SQL
  transactions over PGWire, with different clients, storage engines, and durability paths.
  TigerBeetle used `--development` on a tmpfs data file; Axion used its default server path in
  a temporary directory that is also tmpfs-backed on this host. Neither result is a
  physical-disk durability measurement.
- The TigerBeetle REPL is interactive: the script emulates terminal cursor replies and JSON
  output parsing. Per-command latency includes REPL overhead, and batch size is constrained by
  the REPL line-editor input buffer (~512 bytes). Wall throughput includes prompt/handshake
  drain between commands (~15 ms/command here), so command-latency transfers/s and wall
  transfers/s are both reported; neither isolates server-only processing. Batches larger than
  6 were not run through the REPL.
- Axion's five sequential simple-query round trips per transaction and literal UPDATE values
  are part of the measured workload. No prepared statements, multi-statement simple-query
  batching, concurrency, or crash/recovery tests were included.

## 2. Kuzu Property-Graph Traversal vs AxionDB SQL Join

### Commands

```bash
/tmp/opencode/insp-venv/bin/python scripts/bench_inspirations_graph.py \
  --axion-bin /tmp/opencode/axion-t-benchspecial1/release/axion \
  --rows-list 1000,10000 --repeat 100 --seed 42 \
  --json-out /tmp/opencode/insp-graph.json \
  --markdown-out /tmp/opencode/insp-graph.md
```

### Methodology

- **Dataset**: mirrors `axion-sql-bench`'s `join_lookup` using the same `splitmix64` formulas
  (`parent_row`, `child_row`) and shape: parents `max(1, rows//4)` with `(id, grp, name)`,
  children `rows` with `(id, parent_id, val, tag)`, `parent_id = ((child_id-1) % parents) + 1`.
  Parent-id queries use the same deterministic `splitmix64` sequence seeded for `join_lookup`
  (`repeat=100`, `seed=42`). A filtered variant adds `child.val >= 500000`.
- **Kuzu**: embedded Python `import kuzu` over a temporary database path. Tables are
  `Parent(id INT64, grp INT64, name STRING, PRIMARY KEY(id))`,
  `Child(id INT64, val INT64, tag STRING, PRIMARY KEY(id))`, and relationship
  `HAS_PARENT(FROM Child TO Parent)`. Timed 1-hop query:
  `MATCH (p:Parent {id: <pid>})<-[:HAS_PARENT]-(c:Child) [WHERE c.val >= 500000]
  RETURN p.id, p.grp, p.name, c.id, c.val, c.tag ORDER BY c.id`.
- **AxionDB**: fresh `axion serve` process per size over loopback TCP PGWire using the stdlib
  simple-query client; tables `bench_parents(id INT PRIMARY KEY, grp INT NOT NULL, name TEXT
  NOT NULL)`, `bench_children(id INT PRIMARY KEY, parent_id INT NOT NULL, val INT NOT NULL,
  tag TEXT NOT NULL)` with `CREATE INDEX idx_bench_children_parent ON bench_children(parent_id)`.
  Equivalent SQL: `SELECT p.id, p.grp, p.name, c.id, c.val, c.tag FROM bench_parents p INNER
  JOIN bench_children c ON c.parent_id = p.id WHERE p.id = <pid> [AND c.val >= 500000]
  ORDER BY c.id`.
- Schema creation and preload are untimed (preload uses batched `UNWIND CREATE` in Kuzu and
  batched SQL `INSERT`s in Axion). Timed latency is client-observed query round-trip including
  row fetch; percentiles are nearest-rank. Results are sequential, no concurrency.
- **Verification**: every timed query result is compared in full against independently computed
  ordered expected rows; counts and result SHA-256 checksums match for all operations, and
  preloaded child counts (`rows`) / relationship or parent counts were checked. All rows
  matched (`400` rows per 100 unfiltered queries and `190`/`196` filtered rows at 1k/10k rows;
  verification OK).

### Observed results (Linux x86_64, release, 2026-12-25)

| Rows | Workload | Engine | Ops/s | p50 (ms) | p95 (ms) | p99 (ms) | Avg rows | Verify |
| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| 1,000 | join_lookup | axion | 11,082.99 | 0.0851 | 0.1145 | 0.1231 | 4.00 | OK |
| 1,000 | join_lookup | kuzu | 829.71 | 1.1376 | 1.3848 | 1.5400 | 4.00 | OK |
| 1,000 | filtered_join | axion | 23,373.71 | 0.0359 | 0.0453 | 0.2417 | 1.90 | OK |
| 1,000 | filtered_join | kuzu | 796.54 | 1.2220 | 1.4525 | 1.6553 | 1.90 | OK |
| 10,000 | join_lookup | axion | 20,311.81 | 0.0472 | 0.0592 | 0.0783 | 4.00 | OK |
| 10,000 | join_lookup | kuzu | 554.76 | 1.7796 | 2.2184 | 2.4403 | 4.00 | OK |
| 10,000 | filtered_join | axion | 18,466.57 | 0.0377 | 0.1923 | 0.2678 | 1.96 | OK |
| 10,000 | filtered_join | kuzu | 577.75 | 1.6549 | 2.2585 | 2.6469 | 1.96 | OK |

Preload timings (context only, untimed and not directly comparable): Kuzu `63.81 ms` at 1k and
`1,619.76 ms` at 10k; AxionDB `3.81 ms` at 1k and `35.23 ms` at 10k.

### Reference: embedded AxionDB `axion-sql-bench join_lookup`

For in-process context, the existing `axion-sql-bench` binary was run sequentially with the
same seed/rows/repeat:

```bash
/tmp/opencode/axion-t-benchspecial1/release/axion-sql-bench \
  --rows 1000 --repeat 100 --seed 42 --engine axion --sqlite-mode unprepared \
  --json-out /tmp/opencode/sqlbench-join-1k.json
/tmp/opencode/axion-t-benchspecial1/release/axion-sql-bench \
  --rows 10000 --repeat 100 --seed 42 --engine axion --sqlite-mode unprepared \
  --json-out /tmp/opencode/sqlbench-join-10k.json
```

Observed `join_lookup`: `124,954.39 ops/s`, p50 `5.717 us`, p95 `6.453 us` at 1,000 rows; and
`62,755.61 ops/s`, p50 `13.471 us`, p95 `23.341 us` at 10,000 rows (100 ops each, 400 rows
returned, verification OK). This is embedded `TableEngine::execute_sql` with no wire protocol,
whereas the scripted graph comparison reaches AxionDB over TCP PGWire and runs Kuzu embedded in
Python.

### Caveats and limitations

- Kuzu is embedded in-process Python while AxionDB is a separate server reached over loopback
  TCP with a pure-Python stdlib PGWire client; client/IPC overhead is included for AxionDB only.
- The workloads are structurally comparable 1-hop lookups (indexed relationship adjacency vs
  SQL indexed join) but not equivalent query engines: Kuzu's Python binding, factorized graph
  execution, and Axion's SQL planner/serialization differ substantially. No 2-hop traversal,
  variable-length path, or graph algorithm benchmark was run.
- Preload timings use different APIs (`UNWIND CREATE` for Kuzu vs batched SQL inserts for Axion)
  and are context only. Results are local wall-clock numbers on a shared host and non-authoritative.

## 3. LanceDB Vector Search vs Axion `axion-search`

### Commands

```bash
/tmp/opencode/insp-venv/bin/python scripts/bench_inspirations_vector.py \
  --vector-bench-bin /tmp/opencode/axion-t-benchspecial1/release/vector_bench \
  --n-list 1000,10000 --dims 32 --clusters 8 --queries 100 --k 10 \
  --json-out /tmp/opencode/insp-vector.json \
  --markdown-out /tmp/opencode/insp-vector.md
```

### Methodology

- **Dataset and queries** (deterministic, shared): 8 clusters, dimension 32, L2 metric,
  float32; dataset seed `0x51a7000012345678`, query seed `0x9e3779b97f4a7c15`, LCG
  `state = state * 6364136223846793005 + 1442695040888963407`, component
  `(bits >> 40)/2^24 - 0.5`, cluster center `8.0` when `d % clusters == cluster` else `0.0`;
  queries use the same generator with an extra `* 2.0` noise scale. Python and Rust compute
  identical FNV-1a-64 checksums over the float32 dataset and queries; the script cross-checks
  them and rejects mismatch (`7c50437c9b524ba4` / `fef6f2c2a32ab574` at N=1000 in the smoke
  run; full N=1000/10000 run passed).
- **LanceDB** (embedded Python `lancedb` 0.42.1, temporary on-disk directory, 100 timed queries
  sequential per config, `k=10`, recall against an independent numpy L2 brute-force top-k):
  - `flat`: no vector index.
  - `ivf_flat`: `IvfFlat(distance_type='l2', num_partitions=ceil(sqrt(N)))`, query `nprobes=8`.
  - `ivf_pq_refine4`: `IvfPq(distance_type='l2', num_partitions=ceil(sqrt(N)),
    num_sub_vectors=4)`, query `nprobes=8`, `refine_factor=4`.
  - `hnsw_sq`: `HnswSq(distance_type='l2', m=16, ef_construction=100)`, query `ef=64`.
  Table ingest is timed once per N. LanceDB's API is available in 0.42.1; on these small
  datasets its k-means sample-rate behavior logs that it trains fewer IVF partitions than
  requested (e.g. 3 of 32 at N=1000, 39 of 100 at N=10000). Query timing includes the Python
  builder/Arrow conversion path (`to_arrow()`).
- **Axion `axion-search`** (release Rust binary `vector_bench`, in-process, no Python/IPC):
  - `exact_flat`: `VectorIndex` with `IvfConfig { clusters: None, .. }`.
  - `ivf_auto_nprobe8`: `VectorIndex` with `clusters: Some(0)` (auto `ceil(sqrt(N))`),
    `nprobe=8`, default rerank.
  - `hnsw_m16_ef100_efs64`: `HnswIndex` with `m=16`, `ef_construction=100`, `ef_search=64`,
    `quantization=None`.
  Build time is measured around index construction; query time is per `search` call; recall is
  measured against the exact flat `VectorIndex` top-k set. All timed queries returned `k=10` IDs
  and were verified (`verified=true`).
- All queries run sequentially, no concurrency; no persistence/reopen or filtered vector
  queries were benchmarked. Results are local wall-clock measurements.

### Observed results (Linux x86_64, release, 2026-12-25)

| N | Engine | Config | Build (ms) | Ops/s | p50 (ms) | p95 (ms) | Recall@k | Verify |
| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| 1,000 | lancedb | flat | 0.000 | 601.02 | 1.2066 | 3.3663 | 1.0000 | OK |
| 1,000 | lancedb | ivf_flat | 7.653 | 761.53 | 1.2792 | 1.6808 | 1.0000 | OK |
| 1,000 | lancedb | ivf_pq_refine4 | 11.995 | 498.96 | 1.9287 | 2.5660 | 0.9590 | OK |
| 1,000 | lancedb | hnsw_sq | 16.556 | 788.71 | 1.2574 | 1.4558 | 0.8000 | OK |
| 1,000 | axion-search | exact_flat | 0.308 | 11,750.99 | 0.0763 | 0.1182 | 1.0000 | OK |
| 1,000 | axion-search | ivf_auto_nprobe8 | 10.604 | 51,847.99 | 0.0189 | 0.0214 | 0.8620 | OK |
| 1,000 | axion-search | hnsw_m16_ef100_efs64 | 233.279 | 10,331.20 | 0.0963 | 0.1016 | 1.0000 | OK |
| 10,000 | lancedb | flat | 0.000 | 469.67 | 1.9514 | 2.6478 | 1.0000 | OK |
| 10,000 | lancedb | ivf_flat | 46.460 | 663.41 | 1.4526 | 2.0688 | 0.9200 | OK |
| 10,000 | lancedb | ivf_pq_refine4 | 145.215 | 441.83 | 2.2142 | 2.6093 | 0.8300 | OK |
| 10,000 | lancedb | hnsw_sq | 144.861 | 681.05 | 1.3631 | 1.6719 | 0.7400 | OK |
| 10,000 | axion-search | exact_flat | 1.833 | 1,485.99 | 0.6565 | 0.7425 | 1.0000 | OK |
| 10,000 | axion-search | ivf_auto_nprobe8 | 295.769 | 5,375.20 | 0.2433 | 0.3253 | 0.5730 | OK |
| 10,000 | axion-search | hnsw_m16_ef100_efs64 | 3,976.313 | 5,396.46 | 0.1822 | 0.2095 | 0.9960 | OK |

LanceDB table ingest (once per N, not per index config): `8.50 ms` at 1,000 rows and
`20.07 ms` at 10,000 rows. Axion IVF recall falls at 10,000 rows because `nprobe=8` probes only
8 of ~100 clusters on this clustered dataset; HNSW stays at 0.996 recall with a `3.98 s` build
at 10k/size. All configs are unoptimized defaults selected for a simple reproducible comparison,
not tuned for best latency/recall.

### Caveats and limitations

- LanceDB runs in-process Python with pyarrow/Arrow conversion and Python binding overhead in
  each timed query; Axion runs in-process release Rust. This asymmetry is reflected in the
  latency numbers and is not a pure engine comparison.
- Recall is measured against each engine's/baseline's L2 top-k ID set with deterministic data;
  approximate index recall depends heavily on configuration, quantization, training sample
  behavior (LanceDB warns it trained fewer partitions on small N), and `refine_factor`/`ef`.
  No parameter sweep, filtered vector query, persistence/reopen, or concurrent query benchmark
  was run.
- Both engines use temporary local directories on tmpfs-backed `/tmp`; no storage-format
  durability or cloud/lakehouse scan performance is measured. Results are sequential local
  wall-clock observations and non-authoritative.

## 4. Dolt Versioning vs Axion Lakehouse Versioning

### Commands

```bash
CARGO_INCREMENTAL=0 CARGO_PROFILE_RELEASE_DEBUG=0 \
CARGO_TARGET_DIR=/tmp/opencode/axion-t-benchspecial2 \
cargo build --release -p axion-lakehouse -p axion-sync-server --bins

/tmp/opencode/axion-t-benchspecial2/release/lakehouse_version_bench --self-check
/tmp/opencode/insp-venv/bin/python scripts/bench_inspirations_versioning.py --self-check
/tmp/opencode/insp-venv/bin/python scripts/bench_inspirations_versioning.py \
  --dolt-bin /tmp/opencode/insp-bench/dolt-linux-amd64/bin/dolt \
  --lakehouse-bin /tmp/opencode/axion-t-benchspecial2/release/lakehouse_version_bench \
  --counts 1000,10000 \
  --json-out /tmp/opencode/insp-versioning.json \
  --markdown-out /tmp/opencode/insp-versioning.md
```

### Methodology

- **Shared deterministic dataset**: `events(id INT PRIMARY KEY, grp INT, val INT, name TEXT)`;
  rows `id=1..N` use `splitmix64(seed ^ id)` with `seed=0x243f6a8885a308d3`, `grp=x%10`,
  `val=(x>>20)%1000000`, `name=evt-<id>-<low16hex>`. Python and both Rust binaries compute the
  same FNV-1a-64 row checksums; initial/final hashes and counts/sums were cross-checked equal
  across Dolt, Axion lakehouse, and Python.
- **Dolt (2.9.1)**: `dolt init` in a temporary repository, then `dolt sql-server` on loopback and
  a pymysql connection (Dolt 2.9.1 removed `--user`/`--password`; root with empty password was
  used). Timed operations are SQL through the MySQL protocol:
  `initial_load_commit`: `START TRANSACTION`, multi-row `INSERT`s (batches of 1,000),
  `CALL DOLT_ADD('events')`, `CALL DOLT_COMMIT('-m','initial-load')`, `COMMIT`;
  `branch_create`/`tag_create`: 50 unique `CALL DOLT_BRANCH`/`DOLT_TAG` calls;
  `batch_update_commit`: 50 transactions, each one multi-row
  `INSERT ... ON DUPLICATE KEY UPDATE` (5 existing rows updated + 5 new rows inserted) followed by
  `CALL DOLT_COMMIT('-am', ...)` and `COMMIT`; `time_travel_query_initial`: 100 queries
  `SELECT COUNT(*), SUM(val) FROM events AS OF '<initial hash>'`;
  `head_query`: 100 `SELECT COUNT(*), SUM(val) FROM events`;
  `branch_read`: after `CALL DOLT_CHECKOUT('b0')`, 50 aggregate queries on that branch;
  `branch_checkout`: 20 `b0`/`main` checkout cycles (reported separately).
- **Axion lakehouse**: release Rust binary `lakehouse_version_bench` (`crates/axion-lakehouse/
  src/bin/lakehouse_version_bench.rs`) over `LocalObjectStore` in a temporary directory.
  `create_table` is untimed; `initial_load_commit` times `append_rows` of all N rows on `main`;
  `branch_create`/`tag_create`: 50 branch and 50 tag creations at the initial snapshot;
  `batch_update_commit`: 50 `upsert_rows` calls of 10 rows each (5 existing replaced + 5 new);
  `time_travel_query_initial`: 100 `aggregate(Count, Sum(val))` calls at the initial snapshot id;
  `head_query`: 100 aggregates at `main`; `branch_read`: 50 aggregates at branch `b0`.
- **Verification (untimed)**: Both engines' initial snapshot, branch `b0`, and final head were
  fully verified against Python expected rows/checksums/counts/sums; lakehouse also verified tag
  `t0` and snapshot isolation. Dolt's log had 52 rows after the initial commit plus 50 update
  commits; every batch `DOLT_COMMIT` returned a commit hash. All checks passed at both sizes.
- **Timing**: sequential, single client/writer, nearest-rank percentiles. Each engine uses its
  own temporary directory under `/tmp` (tmpfs on this host). No concurrency, crash recovery, or
  compaction was run.

### Observed results (Linux x86_64, release, 2026-12-25)

| N | Engine | Operation | Ops/s | p50 (ms) | p95 (ms) | p99 (ms) | Verify |
| ---: | --- | --- | ---: | ---: | ---: | ---: | --- |
| 1,000 | dolt | initial_load_commit | 121.06 | 8.2606 | 8.2606 | 8.2606 | OK |
| 1,000 | dolt | branch_create | 1,435.58 | 0.6395 | 0.8499 | 2.5150 | OK |
| 1,000 | dolt | tag_create | 2,597.41 | 0.3541 | 0.5972 | 1.0509 | OK |
| 1,000 | dolt | batch_update_commit | 661.50 | 1.4326 | 1.8293 | 2.5387 | OK |
| 1,000 | dolt | time_travel_query_initial | 2,651.73 | 0.3912 | 0.5721 | 1.1574 | OK |
| 1,000 | dolt | head_query | 2,742.03 | 0.3752 | 0.4706 | 0.4983 | OK |
| 1,000 | dolt | branch_read | 4,434.08 | 0.1719 | 0.4472 | 0.5451 | OK |
| 1,000 | dolt | branch_checkout | 3,090.10 | 0.2997 | 0.4477 | 0.5055 | OK |
| 1,000 | lakehouse | initial_load_commit | 1,463.75 | 0.6832 | 0.6832 | 0.6832 | OK |
| 1,000 | lakehouse | branch_create | 39,947.68 | 0.0240 | 0.0305 | 0.0314 | OK |
| 1,000 | lakehouse | tag_create | 40,457.98 | 0.0240 | 0.0285 | 0.0325 | OK |
| 1,000 | lakehouse | batch_update_commit | 7,583.91 | 0.1323 | 0.1453 | 0.1489 | OK |
| 1,000 | lakehouse | time_travel_query_initial | 3,982.15 | 0.2442 | 0.2846 | 0.3056 | OK |
| 1,000 | lakehouse | head_query | 1,878.70 | 0.5112 | 0.6026 | 0.9721 | OK |
| 1,000 | lakehouse | branch_read | 4,175.94 | 0.2316 | 0.2692 | 0.3610 | OK |
| 10,000 | dolt | initial_load_commit | 14.23 | 70.2718 | 70.2718 | 70.2718 | OK |
| 10,000 | dolt | branch_create | 1,527.28 | 0.6231 | 0.8896 | 2.0118 | OK |
| 10,000 | dolt | tag_create | 2,752.94 | 0.3526 | 0.4797 | 0.4959 | OK |
| 10,000 | dolt | batch_update_commit | 578.16 | 1.6837 | 2.1691 | 2.9551 | OK |
| 10,000 | dolt | time_travel_query_initial | 1,070.62 | 0.8524 | 1.5483 | 2.2728 | OK |
| 10,000 | dolt | head_query | 1,005.30 | 0.8485 | 1.5676 | 2.0325 | OK |
| 10,000 | dolt | branch_read | 1,154.06 | 0.7952 | 1.3312 | 2.2943 | OK |
| 10,000 | dolt | branch_checkout | 3,049.54 | 0.3281 | 0.4568 | 0.4826 | OK |
| 10,000 | lakehouse | initial_load_commit | 234.76 | 4.2597 | 4.2597 | 4.2597 | OK |
| 10,000 | lakehouse | branch_create | 83,490.43 | 0.0117 | 0.0131 | 0.0195 | OK |
| 10,000 | lakehouse | tag_create | 83,045.86 | 0.0112 | 0.0157 | 0.0246 | OK |
| 10,000 | lakehouse | batch_update_commit | 15,944.86 | 0.0604 | 0.0816 | 0.0883 | OK |
| 10,000 | lakehouse | time_travel_query_initial | 318.27 | 3.1680 | 3.3033 | 4.1105 | OK |
| 10,000 | lakehouse | head_query | 299.24 | 3.2671 | 3.5305 | 4.4686 | OK |
| 10,000 | lakehouse | branch_read | 332.89 | 2.9831 | 3.1519 | 3.2926 | OK |

Both engines verified the same data: initial `1,000`/`10,000` rows, sum
`478,661,181`/`4,961,030,388`, hash `8adbac98aa8e4070`/`bb1aadc838ce2f01`; after 50 batches
`1,250`/`10,250` rows, sum `488,306,768`/`4,968,623,870`, hash
`fe4bfd72444ce544`/`93dd021c33feb7d0`. Lakehouse has no mutable checkout operation; its
`branch_read` resolves the branch ref directly, whereas Dolt's `branch_read` queries after
`DOLT_CHECKOUT`, with `branch_checkout` reported separately.

### Caveats and limitations

- This is a cross-stack comparison: Dolt is a MySQL-protocol network SQL server with transactions
  and working-set staging; Axion lakehouse is an in-process Rust object-store columnar API with
  immutable segments/manifests and branch-ref CAS. SQL parsing, network round trips, and Dolt
  commit plumbing are included for Dolt; SQL parsing/network and a SQL/columnar query planner are
  absent for lakehouse.
- Dolt's SQL aggregates benefit from its SQL layer/indexing; lakehouse `aggregate` scans and
  merges all manifest segments (no compaction was run), so its head/branch aggregate slows from
  1k to 10k rows while Dolt's stays sub-millisecond. Conversely, per-commit metadata/object-store
  writes make lakehouse branch/tag creation and small upsert commits faster here.
- Lakehouse's `branch_read` fetches/aggregates a resolved snapshot; Dolt's branch read requires
  a prior checkout (which changes server working-set state). Both use tmpfs-backed `/tmp`
  temporary storage; neither result measures physical-disk durability, concurrent writers, or
  multi-process access. Axion lakehouse `append_rows` validates duplicate keys by scanning the
  current head, which is also part of its initial-load/commit cost.

## 5. Mono/Replicache/Zero Local-First Sync vs Axion Sync

### What these systems are and what was measured

Mono/Replicache/Zero are Rocicorp's local-first client/server sync stack, not single embedded
databases: an app defines a schema, server query/mutator endpoints, and a client; Replicache is
the older client sync library requiring custom push/pull HTTP endpoints, while Zero v1
(`@rocicorp/zero`) is query-driven, with `zero-cache` replicating Postgres into SQLite, an API
server resolving named queries and mutations, and a client applying optimistic mutations and
query subscriptions over WebSocket. A real **Zero 1.13.0** stack was benchmarked; **Replicache
and Mono standalone were not benchmarked** (that would require building a separate custom
push/pull app server, and Zero is the current successor). No Zero numbers are fabricated.

### Commands

```bash
/tmp/opencode/insp-venv/bin/python scripts/bench_inspirations_zero_sync.py --self-check
/tmp/opencode/insp-venv/bin/python scripts/bench_inspirations_zero_sync.py \
  --counts 1000,10000 \
  --workspace-dir /tmp/opencode/zero-bench --npm-cache /tmp/opencode/npm-cache \
  --json-out /tmp/opencode/insp-zero.json --markdown-out /tmp/opencode/insp-zero.md

/tmp/opencode/axion-t-benchspecial2/release/sync_bench --self-check
/tmp/opencode/insp-venv/bin/python scripts/bench_inspirations_sync.py --self-check
/tmp/opencode/insp-venv/bin/python scripts/bench_inspirations_sync.py \
  --sync-bench-bin /tmp/opencode/axion-t-benchspecial2/release/sync_bench \
  --counts 1000,10000 \
  --json-out /tmp/opencode/insp-sync.json --markdown-out /tmp/opencode/insp-sync.md
```

The Zero orchestration script reuses/installs dependencies in `/tmp/opencode/zero-bench`
(`npm install @rocicorp/zero@1.13.0 pg zod`, cache `/tmp/opencode/npm-cache`; Node v26.14.0 was
used) and copies the minimal app from `scripts/zero_sync_app/` (`shared.mjs`, `server.mjs`,
`bench_client.mjs`). It starts a temporary `postgres:17-alpine` Docker container with
`wal_level=logical`, a Node API server using `@rocicorp/zero/server` `handleQueryRequest`/
`handleMutateRequest` and `zeroNodePg`, and `zero-cache` with `--admin-password` (required in
production/default mode), `--replica-file`, `--query-url`, and `--mutate-url`; then runs the Node
client benchmark sequentially for each N and removes the container/processes. Setup notes found
during probing: the mutate/query CPU and Node 26 client (`kvStore:'mem'`) worked locally; the
query endpoint must match the request pathname because zero-cache appends query parameters
(`/api/query?schema=...&appID=...`).

### Methodology

- **Shared deterministic dataset**: same `events(id,grp,val,name)` splitmix64 rows as section 4,
  seeded into Postgres before each N; verify Postgres and client-view final counts/sums match the
  simulated state. Zero query: named `eventsByGrp(grp=0)` ordered by `id` (93 rows at N=1,000,
  960 rows at N=10,000); mutator: `setVal(id,val)` issuing one `UPDATE events SET val WHERE id`.
- **Zero**: browserless Node client (`kvStore:'mem'`, default WebSocket) connects to local
  `zero-cache` -> local API server -> Postgres 17.12 (logical WAL). After seeding, a warmup client
  waits for replication to catch up (untimed context: seed `25.818`/`135.040 ms`, warmup
  `163.562`/`338.853 ms`). On a fresh connected client, `initial_query_hydration` is one
  `materialize(query)` until `complete` with all expected rows. Then 50 sequential
  `zero.mutate(mutators.setVal(...))` calls measure `local_optimistic_ack` (`mr.client`),
  `mutation_server_ack` (`mr.server`, including client->zero-cache WebSocket, HTTP mutate
  endpoint, Postgres UPDATE, response path), and `mutation_view_update` (local view callback).
  Then 50 sequential direct Postgres `UPDATE`s measure `pg_update_only` and
  `upstream_to_view_delta` (Postgres commit -> logical replication -> zero-cache IVM -> client
  view callback).
- **Axion sync**: release Rust binary `sync_bench` (`crates/axion-sync-server/src/bin/
  sync_bench.rs`) drives `axion-sync` `SyncAuthority`/`Replica` in-process on `OsEnv` temporary
  storage, encoding/decoding every message through the binary wire codec (`encode_message`/
  `decode_message`). Workloads: 3 fresh-replica initial snapshot pulls (`Read`->`Rows`/`Settled`
  ->apply); 50 single-row `commit_local` + push + authority `Commit` -> `Fate`/`Rows` -> replica
  apply roundtrips; 30 10-patch batch commit push/fate roundtrips; 3 fresh-replica query
  subscription initial syncs for `grp==0`; 50 authority commits plus replica query-delta syncs
  (one new `grp==0` row per delta); 30 incremental snapshot pulls of 10 rows after ten commits;
  20 local query evaluations over cached query rows. All messages counted in request/reply bytes.
- **Verification**: Zero checked client view rows/values and Postgres count/sum against the
  simulated final state (`view_mismatch=0`). Axion sync checked snapshot count/sum, snapshot
  `through/settled` seqs, pending-commit clearing and local row values after each fate, query
  membership counts (`93`/`960` initial, `+50` after deltas), delta row counts returned (`1`),
  incremental-pull row counts, and final cached rows.

### Observed Zero results (Linux x86_64, Node v26.14.0, @rocicorp/zero 1.13.0, 2026-12-25)

| N | Operation | Ops/s | p50 (ms) | p95 (ms) | p99 (ms) | Verify |
| ---: | --- | ---: | ---: | ---: | ---: | --- |
| 1,000 | initial_query_hydration (1 sample, 93 rows) | 10.83 | 92.3456 | 92.3456 | 92.3456 | OK |
| 1,000 | local_optimistic_ack | 2,456.92 | 0.3473 | 0.6223 | 2.1346 | OK |
| 1,000 | mutation_server_ack | 74.81 | 12.6235 | 15.4739 | 36.2180 | OK |
| 1,000 | mutation_view_update | 74.79 | 12.6274 | 15.4785 | 36.2219 | OK |
| 1,000 | pg_update_only | 755.50 | 1.2861 | 1.6113 | 1.7379 | OK |
| 1,000 | upstream_to_view_delta | 109.19 | 9.0587 | 10.4685 | 11.1742 | OK |
| 10,000 | initial_query_hydration (1 sample, 960 rows) | 8.22 | 121.6200 | 121.6200 | 121.6200 | OK |
| 10,000 | local_optimistic_ack | 1,692.32 | 0.4715 | 0.9731 | 3.9682 | OK |
| 10,000 | mutation_server_ack | 72.28 | 13.3007 | 15.9433 | 29.8154 | OK |
| 10,000 | mutation_view_update | 72.26 | 13.3045 | 15.9475 | 29.8197 | OK |
| 10,000 | pg_update_only | 739.47 | 1.3174 | 1.6442 | 2.0968 | OK |
| 10,000 | upstream_to_view_delta | 106.86 | 9.3377 | 11.3072 | 13.0274 | OK |

### Observed Axion sync results (Linux x86_64, release, 2026-12-25)

| N | Operation | Ops/s | p50 (ms) | p95 (ms) | p99 (ms) | Avg req B | Avg reply B | Verify |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 1,000 | snapshot_pull | 496.39 | 2.0127 | 2.0676 | 2.0676 | 8 | 138,928 | OK |
| 1,000 | commit_push_fate | 83,060.62 | 0.0109 | 0.0216 | 0.0235 | 150 | 190 | OK |
| 1,000 | batch10_push_fate | 14,092.10 | 0.0688 | 0.0840 | 0.0844 | 1,067 | 1,422 | OK |
| 1,000 | query_subscribe_initial | 1,112.07 | 0.8944 | 0.9281 | 0.9281 | 147 | 12,981 | OK |
| 1,000 | authority_commit | 86,568.99 | 0.0107 | 0.0159 | 0.0236 | 149 | 189 | OK |
| 1,000 | query_delta_sync | 1,271.66 | 0.7590 | 1.0175 | 1.1553 | 155 | 205 | OK |
| 1,000 | incremental_pull10 | 1,453.27 | 0.6777 | 0.7611 | 0.9142 | 16 | 1,385 | OK |
| 1,000 | local_query_eval | 17,498.00 | 0.0561 | 0.0610 | 0.0678 | n/a | n/a | OK |
| 10,000 | snapshot_pull | 41.17 | 24.3621 | 24.7709 | 24.7709 | 8 | 1,398,929 | OK |
| 10,000 | commit_push_fate | 68,570.74 | 0.0131 | 0.0286 | 0.0371 | 150 | 190 | OK |
| 10,000 | batch10_push_fate | 11,859.24 | 0.0806 | 0.0976 | 0.1248 | 1,077 | 1,432 | OK |
| 10,000 | query_subscribe_initial | 96.45 | 10.3440 | 10.5149 | 10.5149 | 147 | 134,361 | OK |
| 10,000 | authority_commit | 44,279.45 | 0.0205 | 0.0339 | 0.0472 | 150 | 190 | OK |
| 10,000 | query_delta_sync | 115.01 | 8.5627 | 9.1675 | 11.9943 | 155 | 206 | OK |
| 10,000 | incremental_pull10 | 188.05 | 5.2886 | 5.5627 | 5.7565 | 16 | 1,395 | OK |
| 10,000 | local_query_eval | 1,399.24 | 0.7120 | 0.7306 | 0.7532 | n/a | n/a | OK |

### Comparison context and caveats

- **Different stacks and overheads**: Zero's mutation path traverses
  JS client -> WebSocket -> `zero-cache` -> HTTP API -> Postgres (and back), with local SQLite
  replica/IVM; Axion `sync_bench` is an in-process single-threaded Rust state machine with wire
  codec encoding/decoding and `OsEnv` local storage, with no TCP/HTTP/WebSocket or separate server
  process. Zero's `local_optimistic_ack` (p50 `0.35`/`0.47 ms`) and `mutation_server_ack`
  (p50 `12.6`/`13.3 ms`) include JS/Node and network stack costs; Axion's single-row
  `commit_push_fate` (p50 `0.011`/`0.013 ms`, ~150 B request/190 B reply) includes local durable
  pending-commit write, authority commit, wire codecs, and replica apply.
- **Query delta**: Axion `query_delta_sync` (p50 `0.76`/`8.56 ms` at 1k/10k) currently
  re-evaluates the subscription on the authority by scanning rows/history, so it scales with N;
  its separate `authority_commit` is p50 `0.011`/`0.020 ms`. Zero `upstream_to_view_delta`
  (p50 `9.06`/`9.34 ms`, with `pg_update_only` p50 `1.29`/`1.32 ms`) includes logical
  replication and `zero-cache` IVM push to the client view; it stays roughly constant with N in
  this small test. These are related local-first update-delivery measurements, not identical
  architectures or guarantees.
- **Initial sync**: Axion `snapshot_pull` transfers all N rows in p50 `2.01`/`24.36 ms`
  (reply ~139 KB/1.40 MB); Zero `initial_query_hydration` syncs only the `grp=0` query set
  (93/960 rows) in p50 `92.35`/`121.62 ms`, with query transform and SQLite hydration, and is a
  single sample per N. Zero's Postgres container startup, zero-cache startup, seeding, and
  warmup were excluded from per-operation latencies; Axion's authority setup commit was also
  untimed.
- **No Replicache/Mono standalone comparison, no concurrency/multi-client/reconnect/offline
  tests, no byte accounting for Zero, and no browser IndexedDB client** (Zero used its supported
  `kvStore:'mem'` Node mode). Both use loopback and temporary local storage on this host;
  observed latencies are local engineering baselines, not production claims.

## 6. DuckDB Columnar/Analytical & Parquet vs Axion Columnar

### Commands

```bash
CARGO_INCREMENTAL=0 CARGO_PROFILE_RELEASE_DEBUG=0 \
CARGO_TARGET_DIR=/tmp/opencode/axion-t-columnar \
cargo build --release -p axion-columnar --bin columnar_bench

CARGO_INCREMENTAL=0 CARGO_PROFILE_RELEASE_DEBUG=0 \
CARGO_TARGET_DIR=/tmp/opencode/axion-t-columnar \
cargo build --release -p axion-arrow --features parquet --bin parquet_bench

/tmp/opencode/axion-t-columnar/release/columnar_bench --self-check
/tmp/opencode/axion-t-columnar/release/parquet_bench --self-check

/tmp/opencode/insp-venv/bin/python scripts/bench_inspirations_columnar.py --self-check
/tmp/opencode/insp-venv/bin/python scripts/bench_inspirations_columnar.py \
  --columnar-bench-bin /tmp/opencode/axion-t-columnar/release/columnar_bench \
  --parquet-bench-bin /tmp/opencode/axion-t-columnar/release/parquet_bench \
  --rows-list 100000,1000000 --repeat 10 --k 100 \
  --json-out /tmp/opencode/insp-columnar.json \
  --markdown-out /tmp/opencode/insp-columnar.md
```

The observed run below used release Rust binaries built with the same
`CARGO_TARGET_DIR` and Python 3.13.3 from
`/home/eva/.local/share/uv/tools/harlequin/bin/python` with DuckDB 1.5.5,
PyArrow 21.0.0, and NumPy 2.2.6 (the requested `/tmp/opencode/insp-venv` path
was absent in this environment; its imports were available in this Python).
The harness accepts `--columnar-bench-bin`/`--parquet-bench-bin` paths and
leaves generated JSON/Markdown reports outside the repository.

### Methodology

- **Shared deterministic dataset** (`columnar-v1`, no RNG state): `N` rows with
  `id=i` (`0..N-1`), `grp=i%64`, `val=(((i*37)%1000)-500)/8` (exact dyadic
  multiples of `1/8`, so float sums/min/max are order-independent within this
  range), `qty=((i*17)%29)-14`, `category="Cat-%02d"%(i%16)`, and
  `payload="payload-%08d-%04x"%(i,(i*2654435761)&0xffff)`. The Python generator,
  Rust `columnar_bench`/`parquet_bench`, and DuckDB table were cross-checked by
  dataset CRC32 (`9c3f3ee5` at 100k, `053622b7` at 1M) and by full result
  checksums; all timed operation checksums matched across engines.
- **Axion columnar** (`axion-columnar` release bin `columnar_bench`, std-only
  in-process Rust): builds an in-memory `ColumnBatch` with Arrow-layout columns
  (`id/grp/qty` `Int64`, `val` `Float64`, `category/payload` `Utf8` offsets+bytes,
  packed validity bitmap; no nulls in this dataset). Timed operations:
  `filter_batch_expr` with `grp < 32 AND val >= 0 AND category <> 'Cat-03'`;
  `hash_group_by_aggregate` by `grp` (`COUNT, SUM(val), SUM(qty), MIN(val),
  MAX(val)`); `sort_indices` by `val DESC, id ASC`; `top_k(100)` with the same
  keys; `hash_join_indices` inner-joining left `id` to a deterministic right
  table (`rid=i*4`, `tag="tag-%02d"%(i%16)`, `N/4` rows); `project_batch` with
  `val*qty+id`, `lower(category)`, `qty+1`, `COALESCE(qty,0)`. `.axcol` storage
  times `write_segment` (atomic temp+rename+fsync with CRC32C, via `OsEnv` in a
  temporary directory), full `read_segment`, and projected
  `read_segment_projected(["id","val"])`; roundtrip equality was checked.
- **Axion Parquet** (`axion-arrow` release bin `parquet_bench`, compiled with the
  off-by-default `parquet` feature: existing `arrow`/`parquet`/`bytes`/`snap`
  feature dependencies, no new crates): `export_column_batch_parquet` with SNAPPY
  compression, 65,536-row row groups, statistics enabled, and `axion.format_version`
  metadata; separate timing for in-memory export bytes and export+file write;
  `parquet_to_column_batch` import, whole-batch equality and dataset CRC32
  verification. `parquet_file_summary` reported row groups/stats.
- **DuckDB** (embedded Python in-process, `duckdb.connect()`, `SET threads=1`,
  autocommit): in-memory `t` table created from the PyArrow table and `dim` built
  in SQL. Timed SQL: filter aggregate (`COUNT/SUM` after `WHERE`); `GROUP BY grp
  ORDER BY grp` aggregate; full `ORDER BY val DESC, id ASC` fetched with Arrow
  (`fetch_arrow_table`/`to_arrow_table`, so Arrow materialization is included);
  `ORDER BY ... LIMIT 100`; hash join `t JOIN dim` aggregate; projection
  expression query with scalar verification aggregation (no 1M-row Python
  transfer); Parquet `COPY ... (FORMAT PARQUET, COMPRESSION SNAPPY,
  ROW_GROUP_SIZE 65536)`, and read verification via `read_parquet` aggregates.
- **PyArrow** (21.0.0 in-process): Parquet `pq.write_table(..., compression=
  "snappy", row_group_size=65536)` and `pq.read_table` on the same Arrow table,
  verified by table equality.
- **Timing/checksums**: sequential single process, `repeat=10` operations per
  point, nearest-rank p50/p95/p99 from per-operation wall-clock ms; checksums
  are FNV-1a-64 over canonical integer/float/text encodings or dataset CRC32
  (zlib/IEEE CRC32 over column-major buffers), verified against independently
  computed Python expectations and cross-checked between Axion and DuckDB. The
  operation order is fixed and all verification is untimed.

### Observed core results (Linux x86_64, release, 2026-12-25)

| N | Engine | Operation | Ops/s | p50 (ms) | p95 (ms) | p99 (ms) | Checksum | Verify |
| ---: | --- | --- | ---: | ---: | ---: | ---: | --- | --- |
| 100,000 | axion-columnar | filter | 634.63 | 1.5558 | 1.6577 | 1.6577 | `c7170881d03d30b0` | OK |
| 100,000 | axion-columnar | group_by | 268.06 | 3.5200 | 5.3465 | 5.3465 | `01b8691efd3bfe15` | OK |
| 100,000 | axion-columnar | sort_full | 31.05 | 30.7388 | 41.6168 | 41.6168 | `2281ab0aa23b6a7a` | OK |
| 100,000 | axion-columnar | top_k | 494.39 | 1.9885 | 2.3110 | 2.3110 | `34cfd7bf7f3491e2` | OK |
| 100,000 | axion-columnar | hash_join | 508.36 | 1.8234 | 2.4291 | 2.4291 | `9441e7d606bc75b5` | OK |
| 100,000 | axion-columnar | projection | 122.98 | 7.7505 | 10.2650 | 10.2650 | `c404af6d1a211a9e` | OK |
| 100,000 | duckdb | filter | 350.34 | 2.3434 | 4.2849 | 4.2849 | `c7170881d03d30b0` | OK |
| 100,000 | duckdb | group_by | 267.32 | 3.5597 | 5.0851 | 5.0851 | `01b8691efd3bfe15` | OK |
| 100,000 | duckdb | sort_full | 77.96 | 12.2790 | 16.2708 | 16.2708 | `2281ab0aa23b6a7a` | OK |
| 100,000 | duckdb | top_k | 346.29 | 3.2190 | 3.9610 | 3.9610 | `34cfd7bf7f3491e2` | OK |
| 100,000 | duckdb | hash_join | 237.98 | 3.2617 | 6.3603 | 6.3603 | `9441e7d606bc75b5` | OK |
| 100,000 | duckdb | projection | 99.54 | 10.2461 | 11.6481 | 11.6481 | `c404af6d1a211a9e` | OK |
| 1,000,000 | axion-columnar | filter | 64.58 | 14.4228 | 18.7439 | 18.7439 | `683954e71097fe15` | OK |
| 1,000,000 | axion-columnar | group_by | 33.39 | 25.4841 | 53.4882 | 53.4882 | `841d2e28f92e701e` | OK |
| 1,000,000 | axion-columnar | sort_full | 2.89 | 332.7753 | 400.9234 | 400.9234 | `19894f1918644284` | OK |
| 1,000,000 | axion-columnar | top_k | 69.67 | 14.1179 | 15.9577 | 15.9577 | `34cfd7bf7f3491e2` | OK |
| 1,000,000 | axion-columnar | hash_join | 78.93 | 12.5078 | 13.8054 | 13.8054 | `b40de37365ce7b7d` | OK |
| 1,000,000 | axion-columnar | projection | 25.71 | 37.8742 | 44.1516 | 44.1516 | `920d5974d0cf8ec0` | OK |
| 1,000,000 | duckdb | filter | 91.10 | 10.3712 | 14.8401 | 14.8401 | `683954e71097fe15` | OK |
| 1,000,000 | duckdb | group_by | 105.56 | 9.4733 | 9.8630 | 9.8630 | `841d2e28f92e701e` | OK |
| 1,000,000 | duckdb | sort_full | 13.10 | 74.3884 | 86.1111 | 86.1111 | `19894f1918644284` | OK |
| 1,000,000 | duckdb | top_k | 109.11 | 9.2408 | 9.6408 | 9.6408 | `34cfd7bf7f3491e2` | OK |
| 1,000,000 | duckdb | hash_join | 30.20 | 34.5407 | 46.2384 | 46.2384 | `b40de37365ce7b7d` | OK |
| 1,000,000 | duckdb | projection | 9.74 | 100.2292 | 120.3964 | 120.3964 | `920d5974d0cf8ec0` | OK |

Axion `.axcol` storage (same dataset; temporary `OsEnv` directory on tmpfs-backed `/tmp`):

| N | Operation | Size (bytes) | Ops/s | p50 (ms) | p95 (ms) | p99 (ms) | Checksum | Verify |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | --- | --- |
| 100,000 | axcol_write | 6,775,216 | 152.37 | 6.4368 | 7.7452 | 7.7452 | `7f867a89b489bad8` | OK |
| 100,000 | axcol_read | 6,775,216 | 197.25 | 4.8701 | 6.5433 | 6.5433 | `7f867a89b489bad8` | OK |
| 100,000 | axcol_read_projected | 6,775,216 | 295.96 | 3.3960 | 3.6720 | 3.6720 | `7f867a89b489bad8` | OK |
| 1,000,000 | axcol_write | 67,750,216 | 16.58 | 59.2914 | 64.0376 | 64.0376 | `3eca4e2bdd1bcc10` | OK |
| 1,000,000 | axcol_read | 67,750,216 | 20.18 | 43.4210 | 62.9929 | 62.9929 | `3eca4e2bdd1bcc10` | OK |
| 1,000,000 | axcol_read_projected | 67,750,216 | 28.23 | 34.2113 | 41.5835 | 41.5835 | `3eca4e2bdd1bcc10` | OK |

Parquet export/import (SNAPPY, row group 65,536, statistics on; sizes are per-engine file sizes):

| N | Engine | Operation | Size (bytes) | Ops/s | p50 (ms) | p95 (ms) | p99 (ms) | Verify |
| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| 100,000 | duckdb | parquet_export_snappy | 1,450,233 | 32.04 | 32.1644 | 34.2954 | 34.2954 | OK |
| 100,000 | duckdb | parquet_import_snappy | 1,450,233 | 71.59 | 13.3941 | 16.9431 | 16.9431 | OK |
| 100,000 | pyarrow | parquet_export_snappy | 1,796,890 | 34.51 | 27.5426 | 37.3139 | 37.3139 | OK |
| 100,000 | pyarrow | parquet_import_snappy | 1,796,890 | 41.20 | 17.0780 | 56.9664 | 56.9664 | OK |
| 100,000 | axion-arrow | parquet_export_snappy | 1,792,718 | 35.39 | 24.2025 | 46.1112 | 46.1112 | OK |
| 100,000 | axion-arrow | parquet_export_file_snappy | 1,792,718 | 42.61 | 22.2649 | 32.7022 | 32.7022 | OK |
| 100,000 | axion-arrow | parquet_import_snappy | 1,792,718 | 18.09 | 48.8738 | 70.6212 | 70.6212 | OK |
| 1,000,000 | duckdb | parquet_export_snappy | 14,458,878 | 6.17 | 150.3870 | 207.4729 | 207.4729 | OK |
| 1,000,000 | duckdb | parquet_import_snappy | 14,458,878 | 15.03 | 66.4925 | 70.0013 | 70.0013 | OK |
| 1,000,000 | pyarrow | parquet_export_snappy | 17,699,134 | 6.16 | 162.7429 | 164.3169 | 164.3169 | OK |
| 1,000,000 | pyarrow | parquet_import_snappy | 17,699,134 | 12.28 | 53.6298 | 180.1394 | 180.1394 | OK |
| 1,000,000 | axion-arrow | parquet_export_snappy | 17,685,164 | 4.86 | 201.2052 | 241.3744 | 241.3744 | OK |
| 1,000,000 | axion-arrow | parquet_export_file_snappy | 17,685,164 | 5.52 | 173.3397 | 214.6273 | 214.6273 | OK |
| 1,000,000 | axion-arrow | parquet_import_snappy | 17,685,164 | 2.64 | 371.2682 | 432.5698 | 432.5698 | OK |

Axion Parquet row groups at N=100,000: 2 (`[65536, 34464]`); at N=1,000,000:
16 (`15 × 65536 + 16960`), all with column statistics. DuckDB was faster on
full sort at both sizes and on group-by/top-K/filter at 1M; Axion was faster
on filter/projection/hash join and top-K at 100k (and join at both sizes).
DuckDB Parquet files were ~19% smaller at 100k/1M (its writer uses its own
dictionary/encoding choices), while Axion Parquet import was slower than
DuckDB/PyArrow import (pure-Rust decode path); these are measurements of the
current implementations, not a prediction of tuned behavior.

### Comparison context and caveats

- **Stack and feature flags**: Axion `columnar_bench` is a std-only release Rust
  binary calling columnar operators in-process on a RAM `ColumnBatch`; its
  `.axcol` paths use `OsEnv` file I/O (fsync+rename) under a temporary directory.
  `parquet_bench` is also a release Rust in-process binary but requires the
  off-by-default `axion-arrow` `parquet` feature (Arrow/Parquet crates and
  SNAPPY); it is not part of default workspace builds/tests. DuckDB/PyArrow are
  embedded in CPython and reach the dataset through Arrow/Python; DuckDB SQL
  planning/execution and result conversion are included in its wall-clock
  latencies, while Axion measures direct operator calls without SQL parsing or
  Python conversion.
- **Async/asymmetry in operations**: Axion filter/sort/top-K return row-index
  selections or batches, while DuckDB returns SQL aggregates, materialized
  Arrow arrays, or rows; DuckDB projection uses a scalar verification aggregate
  over projected expressions instead of transferring 1M rows to Python, while
  Axion materializes all four projected columns. Parquet Axion export measures
  in-memory output bytes (and a separate export+file-write row); DuckDB/PyArrow
  writes return only after writing a temporary file. Axion `.axcol` is an
  internal CRC32C-framed format, not Parquet; no lakehouse append/branching was
  included here (existing lakehouse benchmarks cover object-store manifests).
- **Data types and verification**: Axion uses Arrow-layout `Int64`/`Float64`/
  `Utf8` columns with validity bitmaps; DuckDB uses `BIGINT`/`DOUBLE`/`VARCHAR`;
  PyArrow uses `int64`/`float64`/`string`. The dataset has no nulls and uses
  exact dyadic float values (`1/8` grid), so aggregate checksums are exact and
  engine-independent; this is intentionally easier than arbitrary float
  workloads. Dataset CRC32 and every operation checksum matched across Axion,
  DuckDB, and independently computed Python expectations; row-group/statistics
  metadata and Parquet tables were verified on read.
- **Durability and storage**: All temporary files live under `/tmp` (tmpfs on
  this host), so `.axcol` fsync/rename and Parquet file write costs are tmpfs
  costs, not physical disk or crash-consistent storage measurements. DuckDB's
  benchmark table is in-memory; Axion `.axcol` and Parquet files are temporary
  and deleted by the harness; no recovery, compaction, concurrent writers,
  remote object store, encryption, or crash fault injection was tested. No
  compression sweep (uncompressed/zstd/etc.), no TPC-H SF dataset/queries
  (Q1/Q3/Q5/Q6/Q14/Q19), and no multi-threaded/parallel benchmark was run here;
  those would be separate, more SQL/planner-dependent comparisons.
- **Host variance**: Shared-host sequential runs with 10 repeats; p95/p99 are
  nearest-rank and coarse at 10 samples. Results are local engineering baselines
  and should be re-run pinned to hardware/builds before drawing broader claims.

## Summary

On this host and these small sequential runs, AxionDB's SQL ledger transactions and indexed
joins were faster than the TigerBeetle REPL-driven client and embedded-Python Kuzu traversal
in the harness, and in-process Axion vector search had lower query latency than Python
LanceDB. In the versioning and local-first sync benchmarks, Axion lakehouse branch/tag
creation and small upsert commits were faster than Dolt SQL calls while Dolt's indexed SQL
aggregates were faster at 10k rows; Axion sync's in-process commit push/fate roundtrip was far
faster than Zero's full WebSocket/HTTP/Postgres path, while both stacks were verified under
their different architectures. These comparisons are deliberately cross-stack and asymmetric
(protocol/REPL/Python/network overhead, tmpfs storage, tuned/config differences, single
client/thread); use them to track relative behavior and reproduce methodology, not as universal
claims.

## Validation run

```bash
CARGO_INCREMENTAL=0 CARGO_PROFILE_RELEASE_DEBUG=0 \
CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 \
CARGO_TARGET_DIR=/tmp/opencode/axion-t-benchspecial2 cargo test --workspace

CARGO_INCREMENTAL=0 CARGO_PROFILE_RELEASE_DEBUG=0 \
CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 \
CARGO_TARGET_DIR=/tmp/opencode/axion-t-benchspecial2 \
cargo run -p axion-cli -- sim --cycles 100000 --seed 42
```

`cargo test --workspace` passed (including `axion-lakehouse`, `axion-sync`,
`axion-sync-server`, and new benchmark binaries compiling). The sim printed
`AxionDB WAL DST PASSED` (`seed: 42`, `ops: 100000`, `crashes: 13102`,
`elapsed_ms: 1113`). Self-checks passed:

```bash
/tmp/opencode/axion-t-benchspecial2/release/lakehouse_version_bench --self-check
/tmp/opencode/axion-t-benchspecial2/release/sync_bench --self-check
/tmp/opencode/insp-venv/bin/python scripts/bench_inspirations_versioning.py --self-check
/tmp/opencode/insp-venv/bin/python scripts/bench_inspirations_sync.py --self-check
/tmp/opencode/insp-venv/bin/python scripts/bench_inspirations_zero_sync.py --self-check
```


## Appendix A — Meilisearch/Qdrant-inspired search and vector benchmarks (2026-12-25)

Two additional sequential deterministic harnesses benchmark search/vector features borrowed
from Meilisearch and Qdrant on the same host and release build. JSON/Markdown outputs stayed
outside the repository (`/tmp/opencode/insp-search.*`, `/tmp/opencode/insp-qdrant.*`).

### Environment, binaries, and build

- Host: Linux `7.3.7-2-cachyos` x86_64, 12 CPUs, ~15 GiB RAM; `/tmp` is tmpfs on this host.
- Python: system `python3` `3.14.10` with `numpy 2.5.5` (the earlier `/tmp/opencode/insp-venv`
  path was not present in this session; scripts use stdlib HTTP only plus numpy for Qdrant
  brute-force recall/reference).
- Meilisearch `1.60.2` (`meilisearch-linux-amd64`) at `/tmp/opencode/insp-bench/meilisearch`.
- Qdrant `1.21.0` (`qdrant-x86_64-unknown-linux-musl`) at `/tmp/opencode/insp-bench/qdrant`.
- Axion build (no new dependencies; `search_features_bench` and `vector_bench` use only
  `axion-search`/`axion-schema`/`std`):

```bash
cd /tmp/opencode/axion-searchinsp
CARGO_INCREMENTAL=0 CARGO_PROFILE_RELEASE_DEBUG=0 \
CARGO_TARGET_DIR=/tmp/opencode/axion-t-searchinsp \
cargo build --release -p axion-search \
  --bin search_features_bench --bin vector_bench --bin search_bench
```

### Commands

```bash
python3 scripts/bench_inspirations_search.py --self-check
python3 scripts/bench_inspirations_search.py \
  --n-list 1000,10000 --queries 100 --k 10 \
  --meili-bin /tmp/opencode/insp-bench/meilisearch \
  --search-bench-bin /tmp/opencode/axion-t-searchinsp/release/search_features_bench \
  --json-out /tmp/opencode/insp-search.json \
  --markdown-out /tmp/opencode/insp-search.md

python3 scripts/bench_inspirations_qdrant.py --self-check
python3 scripts/bench_inspirations_qdrant.py \
  --n-list 1000,10000 --dims-list 32,64 --queries 100 --k 10 \
  --qdrant-bin /tmp/opencode/insp-bench/qdrant \
  --vector-bench-bin /tmp/opencode/axion-t-searchinsp/release/vector_bench \
  --json-out /tmp/opencode/insp-qdrant.json \
  --markdown-out /tmp/opencode/insp-qdrant.md
```

Each script starts its native server on an ephemeral localhost port with a temporary data dir,
no auth/master key, verifies health, and terminates it in a `finally` block; all runs are
sequential and single-client. Self-checks validate deterministic generation/checksum/percentile
helpers and pass.

### Dataset, methodology, and verification

- **Shared deterministic dataset**: `N=1000/10000` documents; vector dimension 32 (Qdrant also
  runs dimension 64), clusters 8, 100 queries, `k=10`, L2 metric. Vectors and queries use the
  exact same LCG seed/formulas as `vector_bench`; Rust and Python FNV-1a-64 dataset/query
  checksums were cross-checked and matched (`7c50437c9b524ba4` / `fef6f2c2a32ab574` at N=1000,
  100 queries). Text templates (`alpha beta ... docNNNN codeNNN`, quick-brown-fox/vector/phoenix/
  rare-keyword terms), metadata (`lang=en/fr/de/es`, `category=i%10`, `price=i%1000`), and geo
  points (four city bases with deterministic ±0.05° jitter) are mirrored in Rust and Python.
- **Axion `search_features_bench`** (new committed Rust binary, in-process):
  `ingest_ms` times `SearchIndex::upsert` for all docs; `search_index_rebuild_ms` times explicit
  `SearchIndex::rebuild` (BM25, exact vectors, bitmap filters); query workloads cover BM25,
  narrow/broad metadata filters, term facets, regex (`phoenix[0-9]+`), geo radius/bbox, hybrid
  RRF/weighted fusion, and vector exact/IVF (`auto ceil(sqrt(N))`, `nprobe=8`)/HNSW (`m=16`,
  `ef_construction=100`, `ef_search=64`, quantization none). Every returned ID/count, filter,
  facet distribution, regex match, geo distance/bbox, fusion ordering, and vector recall@10 is
  verified.
- **Meilisearch**: index settings `searchableAttributes=["text"]`,
  `filterableAttributes=["lang","category","price","_geo"]`, `sortableAttributes=["price"]`,
  `faceting.maxValuesPerFacet=100`; documents added in batches of 1,000 with task completion
  awaited. Timed REST workloads: text search, filter `lang = en AND price < 500`, term facets
  `category`/`lang`, sort `price:asc`, `_geoRadius(37.7749, -122.4194, 20000)`,
  `_geoBoundingBox([37.85, -122.35], [37.70, -122.50])`. Verification checked document count,
  hit counts/content, filter fields, exact facet distributions, sorted prices, and geo
  coordinates (haversine/bbox). Meilisearch has no native full-text regex or vector search in
  this setup (not paired); Axion has no separate sort API in `axion-search`.
- **Qdrant**: collection `Euclid`, `hnsw_config` `m=16`, `ef_construct=100`,
  `full_scan_threshold=10`, `optimizers_config.indexing_threshold=1` (to force HNSW indexing
  and HNSW search at these small N rather than default full scan), payload indexes on
  `lang` (keyword) and `price` (integer), query `hnsw_ef=64`. Points upserted in batches of
  1,000 (`wait=true`), then optimizer wait measured until status green and
  `indexed_vectors_count >= N`. Unfiltered and filtered (`lang=en AND price<500`) HNSW queries
  measured; exact Qdrant filter count checked (`125`/`1250` matching expected); recall@k
  computed against independent numpy brute-force top-k sets (unfiltered and masked filtered).
  A Python/numpy per-query brute-force row is included as a reference only.
- **Percentiles/timing**: nearest-rank p50/p95/p99 over 100 sequential queries. Axion latency is
  in-process call time; Meilisearch/Qdrant latency is client-observed HTTP request/read time
  (excluding JSON decode), including the server process/loopback stack. Server startup, Meili
  index/settings setup, and Qdrant payload-index creation were untimed. Axion `ingest_ms` is
  separate from explicit build; Meili indexing includes server-side index construction; Qdrant
  reports upsert time and async HNSW build-wait separately.

### Observed results — search features (Meilisearch vs Axion, 2026-12-25)

#### Ingest / Build

| N | Engine | Ingest (ms) | Docs/s | Index build (ms) | Verify |
| ---: | --- | ---: | ---: | ---: | --- |
| 1,000 | axion-search | 0.660 | 1,516,012.89 | 16.461 | OK |
| 1,000 | meilisearch | 37.878 | 26,400.24 | n/a | OK |
| 10,000 | axion-search | 7.130 | 1,402,440.75 | 188.251 | OK |
| 10,000 | meilisearch | 453.401 | 22,055.54 | n/a | OK |

#### Queries

| N | Engine | Workload | Ops/s | p50 (ms) | p95 (ms) | p99 (ms) | Recall@k | Avg results | Verify |
| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 1,000 | axion-search | bm25_fulltext | 9,932.70 | 0.0616 | 0.3212 | 0.3412 | n/a | 10.00 | OK |
| 1,000 | axion-search | metadata_filter_narrow | 11,942.08 | 0.0818 | 0.0901 | 0.0951 | n/a | 10.00 | OK |
| 1,000 | axion-search | metadata_filter_broad | 1,847.16 | 0.5168 | 0.7067 | 0.8972 | n/a | 10.00 | OK |
| 1,000 | axion-search | facets_terms | 16,355.20 | 0.0577 | 0.0611 | 0.1754 | n/a | 14.00 | OK |
| 1,000 | axion-search | regex | 362.99 | 2.7039 | 3.0207 | 3.7669 | n/a | 10.00 | OK |
| 1,000 | axion-search | geo_radius | 6,712.13 | 0.1437 | 0.1808 | 0.1945 | n/a | 10.00 | OK |
| 1,000 | axion-search | geo_bbox | 7,321.98 | 0.1325 | 0.1581 | 0.1819 | n/a | 10.00 | OK |
| 1,000 | axion-search | hybrid_rrf | 5,450.90 | 0.1361 | 0.4392 | 0.5019 | n/a | 10.00 | OK |
| 1,000 | axion-search | hybrid_weighted | 5,503.51 | 0.1380 | 0.4310 | 0.4473 | n/a | 10.00 | OK |
| 1,000 | axion-search | vector_exact | 15,334.74 | 0.0613 | 0.0849 | 0.1015 | 1.0000 | 10.00 | OK |
| 1,000 | axion-search | vector_ivf | 44,795.10 | 0.0201 | 0.0231 | 0.1116 | 0.8620 | 10.00 | OK |
| 1,000 | axion-search | vector_hnsw | 9,784.94 | 0.0978 | 0.1195 | 0.1286 | 1.0000 | 10.00 | OK |
| 1,000 | meilisearch | text_search | 913.53 | 1.0111 | 1.6137 | 1.9883 | n/a | 10.00 | OK |
| 1,000 | meilisearch | metadata_filter | 1,190.13 | 0.6854 | 1.4711 | 2.2376 | n/a | 10.00 | OK |
| 1,000 | meilisearch | facets_terms | 909.83 | 0.9468 | 1.6711 | 1.7426 | n/a | 14.00 | OK |
| 1,000 | meilisearch | sort | 1,616.02 | 0.5748 | 0.7475 | 0.7896 | n/a | 10.00 | OK |
| 1,000 | meilisearch | geo_radius | 1,631.98 | 0.5774 | 0.7899 | 0.8250 | n/a | 10.00 | OK |
| 1,000 | meilisearch | geo_bbox | 1,662.58 | 0.5761 | 0.7638 | 0.8645 | n/a | 10.00 | OK |
| 10,000 | axion-search | bm25_fulltext | 600.38 | 1.0558 | 5.3536 | 5.8829 | n/a | 10.00 | OK |
| 10,000 | axion-search | metadata_filter_narrow | 779.07 | 1.2456 | 1.5012 | 1.8058 | n/a | 10.00 | OK |
| 10,000 | axion-search | metadata_filter_broad | 139.83 | 7.0319 | 7.8816 | 8.9483 | n/a | 10.00 | OK |
| 10,000 | axion-search | facets_terms | 1,166.38 | 0.7559 | 1.4557 | 1.6020 | n/a | 14.00 | OK |
| 10,000 | axion-search | regex | 34.00 | 28.8948 | 32.9152 | 33.6180 | n/a | 10.00 | OK |
| 10,000 | axion-search | geo_radius | 511.72 | 1.8713 | 2.6281 | 2.8424 | n/a | 10.00 | OK |
| 10,000 | axion-search | geo_bbox | 503.48 | 1.9033 | 2.5248 | 3.0022 | n/a | 10.00 | OK |
| 10,000 | axion-search | hybrid_rrf | 414.94 | 1.8242 | 6.1837 | 6.4349 | n/a | 10.00 | OK |
| 10,000 | axion-search | hybrid_weighted | 405.63 | 1.8158 | 6.2855 | 6.6748 | n/a | 10.00 | OK |
| 10,000 | axion-search | vector_exact | 1,457.35 | 0.6776 | 0.7321 | 0.7862 | 1.0000 | 10.00 | OK |
| 10,000 | axion-search | vector_ivf | 5,478.41 | 0.2348 | 0.3175 | 0.3449 | 0.5730 | 10.00 | OK |
| 10,000 | axion-search | vector_hnsw | 5,559.45 | 0.1785 | 0.1899 | 0.2016 | 0.9960 | 10.00 | OK |
| 10,000 | meilisearch | text_search | 868.31 | 1.0050 | 1.9954 | 2.4952 | n/a | 10.00 | OK |
| 10,000 | meilisearch | metadata_filter | 1,059.59 | 0.9265 | 1.2031 | 1.3074 | n/a | 10.00 | OK |
| 10,000 | meilisearch | facets_terms | 1,709.89 | 0.5003 | 0.9544 | 1.1432 | n/a | 14.00 | OK |
| 10,000 | meilisearch | sort | 1,287.39 | 0.7202 | 1.1268 | 1.2462 | n/a | 10.00 | OK |
| 10,000 | meilisearch | geo_radius | 715.26 | 1.4010 | 1.7449 | 1.8224 | n/a | 10.00 | OK |
| 10,000 | meilisearch | geo_bbox | 1,067.44 | 0.8872 | 1.2895 | 1.3623 | n/a | 10.00 | OK |

### Observed results — vector search (Qdrant HNSW vs Axion `vector_bench`, 2026-12-25)

#### Ingest / Index Build

| N | Dims | Engine | Upsert (ms) | Docs/s | HNSW build wait (ms) | Filter count | Verify |
| ---: | ---: | --- | ---: | ---: | ---: | ---: | --- |
| 1,000 | 32 | qdrant | 21.036 | 47,537.24 | 75.810 | 125 | OK |
| 1,000 | 64 | qdrant | 30.047 | 33,281.65 | 142.762 | 125 | OK |
| 10,000 | 32 | qdrant | 160.503 | 62,304.06 | 425.315 | 1250 | OK |
| 10,000 | 64 | qdrant | 202.140 | 49,470.72 | 454.378 | 1250 | OK |

#### Queries

| N | Dims | Engine | Workload | Build (ms) | Ops/s | p50 (ms) | p95 (ms) | p99 (ms) | Recall@k | Avg results | Verify |
| ---: | ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 1,000 | 32 | axion-search | exact_flat | 0.133 | 15,492.25 | 0.0627 | 0.0733 | 0.0827 | 1.0000 | 10.00 | OK |
| 1,000 | 32 | axion-search | ivf_auto_nprobe8 | 9.884 | 51,080.79 | 0.0191 | 0.0219 | 0.0261 | 0.8620 | 10.00 | OK |
| 1,000 | 32 | axion-search | hnsw_m16_ef100_efs64 | 250.727 | 8,642.65 | 0.1126 | 0.1465 | 0.1990 | 1.0000 | 10.00 | OK |
| 1,000 | 32 | qdrant | vector_hnsw_ef64 | 75.810 | 2,338.90 | 0.3585 | 0.7148 | 0.9481 | 1.0000 | 10.00 | OK |
| 1,000 | 32 | qdrant | vector_filtered_hnsw_ef64 | 75.810 | 2,447.30 | 0.3936 | 0.5510 | 0.5978 | 1.0000 | 10.00 | OK |
| 1,000 | 32 | numpy-reference | bruteforce_exact | n/a | 14,643.01 | 0.0667 | 0.0802 | 0.0838 | 1.0000 | 10.00 | OK |
| 1,000 | 64 | axion-search | exact_flat | 0.268 | 7,492.02 | 0.1302 | 0.1498 | 0.1563 | 1.0000 | 10.00 | OK |
| 1,000 | 64 | axion-search | ivf_auto_nprobe8 | 18.017 | 40,809.01 | 0.0241 | 0.0261 | 0.0306 | 0.8840 | 10.00 | OK |
| 1,000 | 64 | axion-search | hnsw_m16_ef100_efs64 | 339.892 | 8,121.08 | 0.1224 | 0.1300 | 0.1328 | 1.0000 | 10.00 | OK |
| 1,000 | 64 | qdrant | vector_hnsw_ef64 | 142.762 | 1,995.78 | 0.4946 | 0.6911 | 0.7884 | 1.0000 | 10.00 | OK |
| 1,000 | 64 | qdrant | vector_filtered_hnsw_ef64 | 142.762 | 2,294.59 | 0.4024 | 0.5675 | 1.2443 | 1.0000 | 10.00 | OK |
| 1,000 | 64 | numpy-reference | bruteforce_exact | n/a | 12,463.09 | 0.0773 | 0.0880 | 0.1001 | 1.0000 | 10.00 | OK |
| 10,000 | 32 | axion-search | exact_flat | 2.566 | 1,227.68 | 0.7760 | 1.1629 | 1.2767 | 1.0000 | 10.00 | OK |
| 10,000 | 32 | axion-search | ivf_auto_nprobe8 | 305.793 | 5,528.64 | 0.2360 | 0.3265 | 0.3504 | 0.5730 | 10.00 | OK |
| 10,000 | 32 | axion-search | hnsw_m16_ef100_efs64 | 4,059.786 | 5,259.34 | 0.1831 | 0.2268 | 0.2555 | 0.9960 | 10.00 | OK |
| 10,000 | 32 | qdrant | vector_hnsw_ef64 | 425.315 | 2,498.95 | 0.3583 | 0.6632 | 0.8593 | 1.0000 | 10.00 | OK |
| 10,000 | 32 | qdrant | vector_filtered_hnsw_ef64 | 425.315 | 2,400.42 | 0.4309 | 0.5434 | 0.5791 | 0.9940 | 10.00 | OK |
| 10,000 | 32 | numpy-reference | bruteforce_exact | n/a | 1,624.00 | 0.5797 | 0.7155 | 0.9211 | 1.0000 | 10.00 | OK |
| 10,000 | 64 | axion-search | exact_flat | 2.180 | 1,071.98 | 0.9228 | 1.0175 | 1.1163 | 1.0000 | 10.00 | OK |
| 10,000 | 64 | axion-search | ivf_auto_nprobe8 | 1,040.460 | 14,029.45 | 0.0755 | 0.1165 | 0.1269 | 0.7200 | 10.00 | OK |
| 10,000 | 64 | axion-search | hnsw_m16_ef100_efs64 | 4,906.776 | 3,376.60 | 0.2902 | 0.3418 | 0.3610 | 0.9570 | 10.00 | OK |
| 10,000 | 64 | qdrant | vector_hnsw_ef64 | 454.378 | 1,937.15 | 0.5143 | 0.8221 | 1.1446 | 0.9970 | 10.00 | OK |
| 10,000 | 64 | qdrant | vector_filtered_hnsw_ef64 | 454.378 | 2,527.62 | 0.3508 | 0.5535 | 0.6037 | 0.9860 | 10.00 | OK |
| 10,000 | 64 | numpy-reference | bruteforce_exact | n/a | 1,368.06 | 0.7053 | 0.8887 | 0.9964 | 1.0000 | 10.00 | OK |

### Cross-stack caveats and limitations

- **Different stacks**: Axion `search_features_bench`/`vector_bench` are in-process release Rust
  calls; Meilisearch and Qdrant are native HTTP/JSON servers driven sequentially from Python
  stdlib `http.client`. Meili/Qdrant p50/p95/p99 include HTTP/loopback/JSON request overhead and
  server architecture; Axion timings have no client/server split. Qdrant/numpy reference timing
  is Python/numpy only and is not a fair engine comparison.
- **Algorithms/configs differ**: Axion IVF/HNSW are deterministic in-crate implementations;
  Qdrant uses its own HNSW with optimized/configurable segment behavior. Small-N thresholds were
  explicitly lowered (`indexing_threshold=1`, `full_scan_threshold=10`) to force Qdrant HNSW;
  Axion HNSW/IVF configs match `vector_bench`. Recall/latency can vary with ef/nprobe/config,
  dataset seed, and N; results are local engineering baselines, not universal claims.
- **Feature coverage asymmetry**: Meilisearch owns sort (Axion `axion-search` has no sort API in
  this benchmark), Axion owns regex and vector search (not paired here), and Meilisearch's
  indexed search is tuned/compressed while Axion rebuilds in-memory indexes. At 1k rows Axion's
  in-process p50 was lower than Meilisearch's HTTP-inclusive p50 for text/filter/facet/geo; at
  10k rows Meilisearch's p50 was lower on those four (roughly flat with N), while Axion's
  hybrid/regex/vector rows are unpaired with Meilisearch. Qdrant recall stayed in
  `0.986`–`1.000` (lowest was filtered 64-dim at 10k), while Axion HNSW recall was
  `0.957`–`1.000` and Axion IVF dropped to `0.573`/`0.720` at 10k (nprobe=8).
- **Storage/durability**: Both servers and Axion used temporary `/tmp` storage (tmpfs on this
  host); no fsync/physical-disk durability, concurrency, persistence/reopen, or crash tests were
  benchmarked. Index sizes/stats and setup latencies were recorded in JSON outputs but are not
  all expanded in these tables.
- **No Docker pulled**: Binaries were downloaded directly to `/tmp/opencode/insp-bench`;
  `/tmp/opencode/insp-venv` was absent, so system Python 3.14.10 with numpy was used. No root
  disk usage beyond normal repo edits.

### Validation run (this branch, 2026-12-25)

```bash
cd /tmp/opencode/axion-searchinsp
CARGO_INCREMENTAL=0 CARGO_PROFILE_RELEASE_DEBUG=0 \
CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 \
CARGO_TARGET_DIR=/tmp/opencode/axion-t-searchinsp cargo test -p axion-search
CARGO_INCREMENTAL=0 CARGO_PROFILE_RELEASE_DEBUG=0 \
CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 \
CARGO_TARGET_DIR=/tmp/opencode/axion-t-searchinsp cargo test --workspace
CARGO_INCREMENTAL=0 CARGO_PROFILE_RELEASE_DEBUG=0 \
CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 \
CARGO_TARGET_DIR=/tmp/opencode/axion-t-searchinsp \
cargo run -p axion-cli -- sim --cycles 100000 --seed 42
```

`cargo test -p axion-search` passed (including new `search_features_bench` 2 tests and
`vector_bench` 1 test), `cargo test --workspace` passed, and the sim printed
`AxionDB WAL DST PASSED` (`seed: 42`, `ops: 100000`, `epochs: 400`, `crashes: 13102`,
`elapsed_ms: 1128`). Self-checks passed:

```bash
python3 scripts/bench_inspirations_search.py --self-check
python3 scripts/bench_inspirations_qdrant.py --self-check
/tmp/opencode/axion-t-searchinsp/release/search_features_bench --self-check
/tmp/opencode/axion-t-searchinsp/release/vector_bench --self-check
```
