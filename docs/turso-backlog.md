# Turso Take-List (ranked)

Source: `inspo/turso` (reference only, gitignored, not a build dependency).
Goal fit: broad "do it all" SQL + modular/extensible core + specialized performance.
Take patterns/algorithms, not vendor code; keep kernel std-only and profiles strip-able.

Delete gate: `inspo/turso` was removed after all P0/P1/P2 items below landed with tests
(`docs/turso-backlog.md` retains the implementation notes and evidence pointers).

## P0 — Correctness at SQL breadth

- [x] **1. Differential oracle fuzzer (SQLancer/SQLRight-style)**
  - Refs: `inspo/turso/testing/sqlancer/`, `testing/sqlright/`, `testing/query-result-oracle/`,
    `testing/shared-sqltests/`, `testing/differential-oracle/`, `fuzz/`.
  - Take: seeded random schema/query/DML generator, differential oracle architecture,
    metamorphic checks, coverage/minimization/crash collection, patch/provider style.
  - Target: extend `scripts/sql_diff_sqlite.py` (or Rust test harness) with seeded query
    fuzzing + shrinking; wire into CI nightly. Keep deterministic seeds/output.
  - Done: failures reduce to minimal SQL + values; covers SELECT/DML/transactions/DDL subset;
    runs in CI and finds/fixes real divergences.

- [x] **2. SQL/PG conformance gap sweep**
  - Refs: `inspo/turso/COMPAT.md`, `inspo/turso/postgres/COMPAT.md`,
    `testing/conformance/`, `testing/sqltests/`, `testing/sqltest-pg/`, `testing/sqltest-sqlite/`.
  - Take: feature matrices, expected behavior/error corpus, edge-case coverage.
  - Target: expand `scripts/sql_diff_sqlite.py` and Axion SQL/PGWire tests; record every
    unsupported feature as an explicit fail-closed gap (no silent fallback).
  - Done: documented dialect matrix + expanded conformance tests passing or skipped with reason.

## P1 — Adaptive / modular / specialized-performance differentiators

- [x] **3. Incremental materialized-view maintenance (IVM)**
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

- [x] **4. Bounded-memory execution: external sorter + compact row sets/bloom/hash**
  - Refs: `inspo/turso/core/vdbe/sorter.rs`, `rowset.rs`, `bloom_filter.rs`, `hash_table.rs`.
  - Take: disk-spill merge sorter, compact rowset/filter representation, bloom probe skipping,
    hash aggregate/join memory accounting and spill patterns.
  - Target: `axion-schema` `ORDER BY`/`GROUP BY`/`DISTINCT`/hash joins and `axion-columnar`
    sort/top-K; spill files through `Environment`/HAL, bounded by config.
  - Done: memory cap triggers spill with identical rows/order/NULL semantics, torn/crashed
    spill files clean up, benchmark shows bounded RSS and no regression on in-memory paths.

- [x] **5. Extension surface: virtual tables + custom index methods**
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

- [x] **6. Cooperative yield + mid-operation failure injection**
  - Refs: `inspo/turso/core/mvcc/yield_hooks.rs`, `yield_points.rs`.
  - Take: safe-point `YieldInjector`/`FailureInjector` hooks, deterministic selection keys.
  - Target: `axion-schema` query/DML state machines, `axion-pgwire` QoS/cancel paths,
    `axion-storage` maintenance; make long scans yield/cancel promptly and test injected
    failures mid-operation.
  - Done: cancellation latency bounded on long scans, injected faults leave durable state
    consistent, deterministic tests.

- [x] **7. Structured EXPLAIN QUERY PLAN / plan diagnostics**
  - Refs: `inspo/turso/core/translate/eqp.rs`, `analyze.rs`, `core/stats.rs`,
    `inspo/turso/docs/eqp-json.md`.
  - Take: machine-readable plan tree (scan/seek/join/order/limit + estimates) and ANALYZE/stats
    refinements where Axion lacks them.
  - Target: `EXPLAIN`/advisor output in `axion-schema`/`axion-compiler`; JSON schema must match
    actual executor choices and feed the workload advisor.
  - Done: stable tested JSON output, estimates align with chosen plan, advisor consumes it.

- [x] **8. I/O completion batching + OS fault-injection tests**
  - Refs: `inspo/turso/core/io/{completions,io_uring,unix,vfs}.rs`,
    `inspo/turso/testing/unreliable-libc/`.
  - Take: completion-driven batching patterns, short-read/EINTR/ENOSPC/EIO handling, libc
    failure injection to reproduce error paths without real disk faults.
  - Target: `axion-hal` `OsEnv`/`OsIoBackend`, `axion-storage` durability guarantees; add a
    deterministic fault matrix alongside SimEnv tests.
  - Done: OsEnv fault matrix (short I/O, EINTR, ENOSPC, EIO) handled and tested; benchmark
    confirms batching gain on `io_uring` backend.

## Implementation notes / evidence

- Items 1-2: `scripts/sql_diff_sqlite.py` gained deterministic query/stateful fuzzing
  (`--fuzz`, `--fuzz-seeds`), mismatch classification, SQL/case shrinking (`--minimize`),
  offline self-check coverage, expanded SQLite/Postgres conformance cases, fixed + generated
  auto-maintained materialized-view cases against SQLite plain `VIEW`s, and CI/soak fuzz steps
  (`sql-fuzz-ci.json` / `sql-fuzz-soak.json`); matrix and honest gap status live in
  `docs/sql-conformance.md`.
- Item 3: `axion-schema` maintains SQL materialized views automatically after DML (same
  statement transaction/commit, savepoints/rollback, stored creation-time RLS filters,
  WAL/reopen, `REFRESH` fallback), writes only changed row ordinals, and uses a compiled
  delta/z-set pipeline (`CompiledDeltaPlan` filter/project operators plus `ZSet` in
  `crates/axion-schema/src/ivm.rs`) for simple views with full-query fallback for
  grouped/joined shapes. Evidence: `tests/turso_backlog.rs`
  `ivm_auto_maintains_views_transactionally_and_under_rls` (equivalence oracle + incremental
  update counter), `tests/sql_materialized_views.rs`, live SQLite differential fuzz.
- Item 4: `crates/axion-schema/src/exec_mem.rs` adds compact `RowSet`, `BloomFilter`,
  streaming bounded-memory `ExternalSorter`, and HAL-`Environment` run sorting;
  `TableEngine::set_sort_memory_limit` spills SQL ORDER BY through the main path, set
  operations, GROUP BY, joins and DISTINCT projections (plus `axion-columnar`
  `sort_batch_with_memory_limit`/`top_k_batch_with_memory_limit`), preserving
  ordering/NULL/collation semantics and cleaning spill state. Evidence: `exec_mem` unit
  tests, `bounded_sort_spills_and_preserves_order_nulls_and_collation`,
  `tests/sort_spill.rs`, and `tests/sort_rss_bench.rs` (63.36 MB logical streamed input,
  120 spilled runs, ~1.87 MB peak VmHWM delta in debug run). DISTINCT dedup spills through
  the streaming sorter when over budget; GROUP BY uses spilled sorted group runs; hash-join
  build/probe spills both sides and merges by key when the build estimate exceeds the limit
  (`spill_distinct_ops`/`spill_group_ops`/`spill_join_ops` counters in `turso_backlog.rs`).
- Item 5: `crates/axion-schema/src/ext.rs` adds a `Send + Sync` in-process extension registry
  with `VirtualTable`, `MemoryVirtualTable`, `IndexMethod`/`EqualityIndexMethod`, SQL
  `CREATE VIRTUAL TABLE ... USING` / `DROP VIRTUAL TABLE`, and SQL-created custom index
  methods (`CREATE INDEX ... USING equality (col)`, `DROP INDEX`) selected by the planner and
  rebuilt after DML/transactions; all extension code is behind the optional `extensions`
  Cargo feature (default on; `cargo check -p axion-schema --no-default-features` strips it and
  SQL fails closed). Evidence: `extension_virtual_tables_and_custom_index_methods`.
- Item 6: `crates/axion-schema/src/yield_hooks.rs` adds scoped `YieldInjector`/`FailureInjector`
  hooks with deterministic `YieldPoint`s, wired into statement boundaries, SQL scan loops,
  multi-row inserts and IVM view maintenance; injected mid-IVM/mid-insert faults roll back
  and reopen durably consistent. Evidence:
  `yield_and_failure_hooks_cancel_long_scans_deterministically` and
  `injected_faults_keep_durable_state_consistent_after_reopen`.
- Item 7: `EXPLAIN (FORMAT JSON)` / `EXPLAIN JSON` returns stable EQP JSON v1 from
  `crates/axion-schema/src/eqp.rs` with `estimated_rows` and `plan_tree` source estimates
  matching the executor plan; `axion-compiler` `WorkloadStats`/`WorkloadTracker::record_eqp_json`
  consumes it. Evidence: `structured_eqp_json_matches_executor_plan_and_parses`,
  `tests/eqp_advisor.rs`.
- Item 8: `axion-hal` adds deterministic `OsFault`/`FaultInjector`, `OsEnv::with_faults`,
  EINTR/short-I/O retries and fail-clean ENOSPC/EIO paths, plus
  `AsyncStorageFile::poll_completions` batching. Evidence: `tests/os_fault_matrix.rs` and
  `tests/io_batch_bench.rs` (256 completions drained in one batch; batch 148 us vs
  single-completion 175 us average on this host).

## Explicitly skipped from Turso (do not mine)

- VDBE bytecode core / SQLite-compatible VM — Axion has its own AST/planner/row+columnar executor.
- Loadable SQLite extension ABI and SQLite file-format / API compatibility — not a product goal.
- Sync/E2EE/serverless protocol code — Axion already has deeper own implementation.
- Security RBAC/RLS implementation — Axion already has SCRAM/TLS/RBAC/RLS/audit.
- SQLite `sqlite_test_ext`/TCL harness itself — use its test ideas via items 1-2, not the harness.
