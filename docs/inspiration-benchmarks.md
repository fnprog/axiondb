# Inspiration-Feature Benchmarks (TigerBeetle, Kuzu, LanceDB, Dolt, Zero)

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
  Axion's SQL `UPDATE ... SET` currently accepts literal values (no `balance = balance - 1`
  expression), so the client supplies the deterministic new balances.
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
