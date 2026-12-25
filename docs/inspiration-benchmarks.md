# Inspiration-Feature Benchmarks (TigerBeetle, Kuzu, LanceDB)

This document records reproducible local benchmarks of AxionDB features inspired by three
external systems, run sequentially on the same Linux host:

1. **TigerBeetle-style financial ledger / double-entry transfers**:
   TigerBeetle native ledger vs AxionDB SQL transactions over PGWire.
2. **Kuzu-style property graph traversal**:
   Kuzu embedded graph traversal vs AxionDB SQL parent/child indexed join.
3. **LanceDB-style vector search**:
   LanceDB embedded vector indexes vs Axion `axion-search` exact/IVF/HNSW indexes.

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

## Summary

On this host and these small sequential runs, AxionDB's SQL ledger transactions and indexed
joins were faster than the TigerBeetle REPL-driven client and embedded-Python Kuzu traversal
in the harness, and in-process Axion vector search had lower query latency than Python
LanceDB. These comparisons are deliberately cross-stack and asymmetric (protocol/REPL/Python
overhead, tmpfs storage, tuned/config differences, single client/thread); use them to track
relative behavior and reproduce methodology, not as universal claims.
