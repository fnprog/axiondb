# Turso Take-List (ranked)

Source: `inspo/turso` (reference only, gitignored, not a build dependency).
Goal fit: broad "do it all" SQL + modular/extensible core + specialized performance.
Take patterns/algorithms, not vendor code; keep kernel std-only and profiles strip-able.

Delete gate: `inspo/turso` can be removed after every P0/P1 item is landed or explicitly
rejected and the P2 items are either landed or moved to `TODO.md` as non-Turso work.

## P0 — Correctness at SQL breadth

- [ ] **1. Differential oracle fuzzer (SQLancer/SQLRight-style)**
  - Refs: `inspo/turso/testing/sqlancer/`, `testing/sqlright/`, `testing/query-result-oracle/`,
    `testing/shared-sqltests/`, `testing/differential-oracle/`, `fuzz/`.
  - Take: seeded random schema/query/DML generator, differential oracle architecture,
    metamorphic checks, coverage/minimization/crash collection, patch/provider style.
  - Target: extend `scripts/sql_diff_sqlite.py` (or Rust test harness) with seeded query
    fuzzing + shrinking; wire into CI nightly. Keep deterministic seeds/output.
  - Done: failures reduce to minimal SQL + values; covers SELECT/DML/transactions/DDL subset;
    runs in CI and finds/fixes real divergences.

- [ ] **2. SQL/PG conformance gap sweep**
  - Refs: `inspo/turso/COMPAT.md`, `inspo/turso/postgres/COMPAT.md`,
    `testing/conformance/`, `testing/sqltests/`, `testing/sqltest-pg/`, `testing/sqltest-sqlite/`.
  - Take: feature matrices, expected behavior/error corpus, edge-case coverage.
  - Target: expand `scripts/sql_diff_sqlite.py` and Axion SQL/PGWire tests; record every
    unsupported feature as an explicit fail-closed gap (no silent fallback).
  - Done: documented dialect matrix + expanded conformance tests passing or skipped with reason.

## P1 — Adaptive / modular / specialized-performance differentiators

- [ ] **3. Incremental materialized-view maintenance (IVM)**
  - Refs: `inspo/turso/core/incremental/`, `inspo/turso/IVM_COMPAT.md`,
    `inspo/turso/docs/ivm-vdbe-rewrite-writeup.md`.
  - Take: compiled maintenance operator DAG (`Scan/Alias/Filter/Project/Pad/Join/Aggregate/SetOp`),
    delta + z-set weights, join product rule, inverse aggregate updates, set-membership
    transitions, hidden state, stable output identity, transaction-local change log with
    savepoint/rollback rewind. Never build a second SQL evaluator.
  - Target: `axion-schema` SQL materialized views (currently manual `REFRESH` only), reusing
    DML change hooks/CDC/history and existing maintained-view/sync concepts.
  - Done: DML updates views atomically in the same txn/commit with WAL crash recovery,
    RLS/constraint behavior preserved, equivalence oracle vs fresh full `SELECT`, differential
    fuzz against SQLite, manual `REFRESH` remains as fallback.

- [ ] **4. Bounded-memory execution: external sorter + compact row sets/bloom/hash**
  - Refs: `inspo/turso/core/vdbe/sorter.rs`, `rowset.rs`, `bloom_filter.rs`, `hash_table.rs`.
  - Take: disk-spill merge sorter, compact rowset/filter representation, bloom probe skipping,
    hash aggregate/join memory accounting and spill patterns.
  - Target: `axion-schema` `ORDER BY`/`GROUP BY`/`DISTINCT`/hash joins and `axion-columnar`
    sort/top-K; spill files through `Environment`/HAL, bounded by config.
  - Done: memory cap triggers spill with identical rows/order/NULL semantics, torn/crashed
    spill files clean up, benchmark shows bounded RSS and no regression on in-memory paths.

- [ ] **5. Extension surface: virtual tables + custom index methods**
  - Refs: `inspo/turso/core/ext/`, `core/native_ext/`, `core/vtab*.rs`,
    `core/index_method/` (`backing_*.rs`, `fts/`, `toy_vector_sparse_ivf.rs`).
  - Take: vtab/custom-index trait boundaries, registration/lifecycle, connect/filter/best-index
    style API, backing-store hooks; FTS/vector as example implementations.
  - Target: opt-in feature-gated API in `axion-schema`/new crate; compile-time profiles remain
    default, no untrusted dynamic loading in first cut; enforce RLS/permissions/constraints
    fail-closed.
  - Done: sample virtual table + custom index method queryable via SQL DDL, security tests pass,
    unused profile can strip the crate.

## P2 — Diagnostics, concurrency, durability/fault testing

- [ ] **6. Cooperative yield + mid-operation failure injection**
  - Refs: `inspo/turso/core/mvcc/yield_hooks.rs`, `yield_points.rs`.
  - Take: safe-point `YieldInjector`/`FailureInjector` hooks, deterministic selection keys.
  - Target: `axion-schema` query/DML state machines, `axion-pgwire` QoS/cancel paths,
    `axion-storage` maintenance; make long scans yield/cancel promptly and test injected
    failures mid-operation.
  - Done: cancellation latency bounded on long scans, injected faults leave durable state
    consistent, deterministic tests.

- [ ] **7. Structured EXPLAIN QUERY PLAN / plan diagnostics**
  - Refs: `inspo/turso/core/translate/eqp.rs`, `analyze.rs`, `core/stats.rs`,
    `inspo/turso/docs/eqp-json.md`.
  - Take: machine-readable plan tree (scan/seek/join/order/limit + estimates) and ANALYZE/stats
    refinements where Axion lacks them.
  - Target: `EXPLAIN`/advisor output in `axion-schema`/`axion-compiler`; JSON schema must match
    actual executor choices and feed the workload advisor.
  - Done: stable tested JSON output, estimates align with chosen plan, advisor consumes it.

- [ ] **8. I/O completion batching + OS fault-injection tests**
  - Refs: `inspo/turso/core/io/{completions,io_uring,unix,vfs}.rs`,
    `inspo/turso/testing/unreliable-libc/`.
  - Take: completion-driven batching patterns, short-read/EINTR/ENOSPC/EIO handling, libc
    failure injection to reproduce error paths without real disk faults.
  - Target: `axion-hal` `OsEnv`/`OsIoBackend`, `axion-storage` durability guarantees; add a
    deterministic fault matrix alongside SimEnv tests.
  - Done: OsEnv fault matrix (short I/O, EINTR, ENOSPC, EIO) handled and tested; benchmark
    confirms batching gain on `io_uring` backend.

## Explicitly skipped from Turso (do not mine)

- VDBE bytecode core / SQLite-compatible VM — Axion has its own AST/planner/row+columnar executor.
- Loadable SQLite extension ABI and SQLite file-format / API compatibility — not a product goal.
- Sync/E2EE/serverless protocol code — Axion already has deeper own implementation.
- Security RBAC/RLS implementation — Axion already has SCRAM/TLS/RBAC/RLS/audit.
- SQLite `sqlite_test_ext`/TCL harness itself — use its test ideas via items 1-2, not the harness.
