---
title: Architecture & DST
description: How AxionDB layers crates and why deterministic simulation testing shapes the kernel.
---

## The shape of the system

AxionDB is a Cargo workspace of small crates. The **kernel** is deterministic and
standard-library-only; optional capabilities are edge crates behind feature gates.

```text
                    CLI / axion facade / server frontends
   ┌────────────────────────────────────────────────────────────────────┐
   │  axion-cli   axion   axion-pgwire   axion-sql-http   axion-sync-server │
   └──────────────────────────────┬─────────────────────────────────────┘
             optional capabilities│ (compiled per profile, fail-closed)
   ┌───────────┬───────────┬─────┴─────┬───────────┬───────────┬─────────┐
   │ sync      │ search    │ hybrid    │ graph     │ lakehouse │ HA /    │
   │ (E2EE,    │ (BM25/    │ (columnar │ (CSR,     │ (objects, │ cluster │
   │ sharded)  │ vector)   │ routing)  │ SQL/PGQ)  │ Parquet)  │ / DR    │
   └───────────┴───────────┴─────┬─────┴───────────┴───────────┴─────────┘
                                 │
   ┌─────────────────────────────┴─────────────────────────────────────┐
   │ schema · json · manifest · compiler/codegen · storage · wal · hal │
   │        (deterministic kernel; no external deps by default)        │
   └────────────────────────────────────────────────────────────────────┘
```

Representative crates:

| Layer | Crates |
| --- | --- |
| Hardware abstraction & simulation | `axion-hal` (`Environment`, `StorageFile`, scheduler, network, `SimEnv`, `OsEnv`, CRC32C, deterministic RNG) |
| Durable storage | `axion-wal`, `axion-storage` (LSM/TableEngine, MVCC, checkpoints, PITR), `axion-json`, `axion-doc` |
| Schema & SQL | `axion-schema` (catalog, rows, codec, indexes, SQL planner/executor, bitemporal, CDC) |
| Contracts & compiler | `axion-manifest`, `axion-codegen`, `axion-compiler` |
| Embedding & serving | `axion` facade, `axion-cli`, `axion-pgwire`, `axion-sql-http`, `axion-metrics`, `axion-crypto` |
| Local-first sync | `axion-sync`, `axion-sync-server`, `axion-sync-e2ee`, `axion-sync-sharded`, `axion-sync-ffi`, `axion-sync-relay` |
| Analytics/search/graph | `axion-columnar`, `axion-hybrid`, `axion-lakehouse`, `axion-arrow`, `axion-search`, `axion-graph`, `axion-parallel`, `axion-tpch-bench` |
| Availability & ops | `axion-ha`, `axion-consensus`, `axion-db`, `axion-sharding`, `axion-backup`, `axion-dr-agent`, `axion-cdc-connectors` |
| QA edge crates | `axion-loadtest`, `axion-durability-bench`, `axion-sql-bench` |

The default `axion` build is dependency-free `std`; Arrow/Parquet/DataFusion, TLS/crypto and
network edge crates are optional and their dependencies never enter `StorageEngine` or kernel
trait boundaries. `AGENT.md` records these architecture decisions.

## Determinism invariants

Kernel crates (`axion-hal` excluding the OS backend, `axion-wal`, `axion-storage`,
`axion-sync`, and related state machines) must not use:

- wall-clock time (`SystemTime`/`Instant`/sleep) — use `Environment::now()` and `Scheduler`;
- OS entropy — use `Environment::random_u64()` / `DeterministicRng`;
- non-deterministic iteration — use `BTreeMap`/`BTreeSet` for state/output ordering;
- direct OS I/O — go through `Environment`/`StorageFile` (OS backend lives in `fs_env.rs`);
- async runtimes or multi-threaded executors.

Every bug found in simulation or production should become a deterministic regression test
with an explicit seed (DST harnesses support `AXION_SEED`).

## What deterministic simulation testing means here

`SimEnv` implements the same traits as real disk/OS but can inject faults; `SimNetwork`
simulates partitions, drops, delays, duplication and reordering. Because everything is driven
through virtual time/scheduling and seeded RNG, a failing interleaving is reproducible.

The evidence battery includes:

- **WAL/storage crash recovery:** torn-tail truncation, corrupted tails, torn writes, I/O
  errors, uncommitted-write loss, bit-flip detection, reopen/checkpoint and PITR behavior.
  The CLI `axion sim --cycles 100000 --seed 42` runs a long schedule and prints deterministic
  counts (`elapsed_ms` is the only varying field).
- **Replication/sharding:** single-node and multi-node Raft DST, `cluster-sim`, island/partition
  and crash schedules, sync authority/replica lossy-network tests, multi-authority sharding and
  2PC recovery.
- **Decoder fuzzing:** seeded fuzz over WAL frames, schema/row codecs, snapshots, LSM
  manifests/SSTs, `.axcol` segments, Raft messages, sync wire fixtures and PGWire/COPY/LDAP/
  JWKS parsers — rejecting malformed bytes without panics.
- **Differential oracles:** a Python SQLite comparison harness (`scripts/sql_diff_sqlite.py`),
  sync local-evaluation vs authority output, optimized-vs-disabled SQL execution, row vs
  columnar hybrid checksums.
- **Proofs & policy:** Kani proofs for kernel invariants (CRC32C streaming/empty, key encoding
  order/self-delimiting length, HLC monotonicity), `cargo-deny` supply-chain policy, decoder
  fuzz suites and optional leak checks.
- **Load/soak/durability:** `axion-loadtest` (embedded/remote, workloads, SQLSTATE/checksum
  invariants), `axion-durability-bench` sync-policy/encryption/backup matrix, bounded soak
  scripts and nightly multi-seed simulations.

These are bounded checks, not a proof of production correctness or a substitute for an external
audit. See [`docs/testing-dst.md`](https://github.com/fnprog/axiondb/blob/main/docs/testing-dst.md),
[`docs/architecture.md`](https://github.com/fnprog/axiondb/blob/main/docs/architecture.md), and
[`docs/benchmarks-and-status.md`](https://github.com/fnprog/axiondb/blob/main/docs/benchmarks-and-status.md).

## Capability profiles

Capabilities compile under Cargo features and are requested by name in profiles:

`embedded` (base), `sql-http`, `server`, `analytics`, `search`, `sync`, `ha`, `graph`, `hybrid`,
`doc`, `lakehouse`, `cluster`, plus `full` expansion on the parser. Dependencies expand (for
example `server` pulls `embedded` + `sql-http`; `cluster` pulls `server` + `ha`). If a profile
requests a capability that was not compiled into the binary, validation fails closed before
bind or open. Status metadata marks some capabilities as experimental.

```sh
cargo run -p axion-cli -- serve --profile server,search,graph --addr 127.0.0.1:5432
```

## Verification commands

```sh
cargo check --workspace --all-targets
cargo nextest run --workspace        # CI's test runner
cargo test --workspace --doc
cargo run -p axion-cli -- sim --cycles 100000 --seed 42
cargo deny check
python3 scripts/sql_diff_sqlite.py --self-check
python3 scripts/bench_compare.py --self-check
python3 scripts/long_soak.py --self-check
```

Long-form docs live in
[`docs/`](https://github.com/fnprog/axiondb/tree/main/docs); the forward architecture plan is
[`docs/adaptive-plan.md`](https://github.com/fnprog/axiondb/blob/main/docs/adaptive-plan.md).
