# Randomized / Property Bug Hunt (feat/bughunt1 + feat/sqlgap)

Deterministic fuzzing and property tests across SQL, search/vector, columnar,
and lakehouse. All generators take an explicit seed; no wall-clock or
unseeded randomness is used. Build/test commands used:

```sh
CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_TARGET_DIR=/dev/shm/axion-t-bughunt1 \
  cargo test --workspace
CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_TARGET_DIR=/dev/shm/axion-t-bughunt1 \
  cargo run -p axion-cli -- sim --cycles 100000 --seed 42
```

## Bugs found and fixed

### 1. `BETWEEN` / `NOT BETWEEN` with a NULL bound violated three-valued logic

`x BETWEEN a AND b` is defined as `x >= a AND x <= b` under SQL 3VL. With
`a = NULL` and `b = 5`, rows with `x > 5` make the upper comparison `FALSE`, so
`NULL AND FALSE = FALSE` and `x NOT BETWEEN NULL AND 5` is `TRUE`. Axion
returned `NULL` whenever any bound was `NULL`.

Fix: evaluate both comparisons with `TriBool` and combine with 3VL `AND`/`NOT`
in all three evaluator paths (`BoundScalarArg`, `BoundPredKind`, and the
general scoped predicate evaluator), and align optimizer handling:
- predicate simplification no longer collapses a NULL-bound `BETWEEN` to
  constant UNKNOWN;
- `is_never_true` only treats non-negated NULL-bound `BETWEEN` (or both-NULL
  negated) as never true;
- index narrowing skips NULL bounds.

Regression tests:
- `crates/axion-schema/tests/sql_in_between.rs::between_with_null_bounds_follows_three_valued_logic`
- `scripts/sql_diff_sqlite.py` fixed case `between_null_bound_not_between`
- `crates/axion-schema/tests/sql_property_fuzz.rs` optimizer regression queries
- `crates/axion-schema/tests/support/mod.rs` conformance oracle updated to the
  same 3VL semantics (`sql_conformance::fixed_query_matrix_matches_oracle`)

### 2. `UPDATE` / `DELETE` rejected column-to-column comparison predicates

Valid single-table SQL such as `UPDATE t SET tag = 'x' WHERE a > b` failed with
`predicate must use the general SELECT path`, even though `SELECT ... WHERE
a > b` worked. `bind_predicates` had no representation for
`Predicate::CmpColumn`.

Fix: added `BoundPredKind::CmpColumn` binding/evaluation (NULL yields UNKNOWN,
comparison uses `cmp_value`), wired it into `bind_predicates` and excluded it
from index narrowing.

Regression tests:
- `crates/axion-schema/tests/sql_update_fastpath.rs::update_and_delete_accept_column_comparison_predicates`
- `scripts/sql_diff_sqlite.py` fixed case `update_delete_column_comparison_predicates`
- randomized `sql_property_fuzz` DML oracle test exercises `a > b` updates/deletes

### 3. Filtered hybrid search returned different results via `SearchFirst`

For hybrid vector+text queries with a broad (non-selective) filter, the planner
chose `SearchFirst`: it fused unfiltered component rankings, then discarded
non-matching hits. `FilterFirst` instead fuses restricted component rankings.
Because RRF ranks and weighted min-max normalization depend on the candidate
set, the two strategies returned different top-k ids/scores; planner choice was
affecting query results.

Fix: filtered hybrid queries always use `FilterFirst` in
`QueryPlan::for_query` (`explain_query` and execution agree).

Regression tests:
- `crates/axion-search/tests/filter_and_text.rs::hybrid_with_broad_filter_fuses_filtered_candidates`
- `crates/axion-search/tests/property_fuzz.rs` randomized hybrid oracle checks

## Test matrix and seeds

### SQL differential vs SQLite (`scripts/sql_diff_sqlite.py`)

Added `--fuzz[N]` (default 200): deterministic generators for expressions,
3VL predicates, LIKE/IN/BETWEEN, joins/left joins, aggregates/HAVING/GROUP BY,
DISTINCT/ORDER/LIMIT/OFFSET, CTEs/subqueries/set operations, plus stateful DML
with upserts, transactions, savepoints/rollback, and row checks after every
step. `--self-check` validates generator determinism.

Matrix run (all PASS, 5 documented dialect skips per run; fixed-matrix count updated after sqlgap integration):
- seeds `1, 2, 3, 7, 42, 99, 2026, 12345`, `--fuzz 200`:
  2,520 executed cases / 6,057 checks, 0 failures.
- seed `42`, `--fuzz 300`: 425 executed cases / 1,039 checks, 0 failures.
- fixed matrix (no `--fuzz`): 104 passed, 0 failed (5 skipped).

### Internal SQL properties

`crates/axion-schema/tests/sql_property_fuzz.rs`:
- 350 randomized SELECT queries checked for exact equality with optimizer
  enabled vs disabled, with `ANALYZE TABLE` invalidation/refresh in the loop
  (seeded `0xC0FFEE`).
- 80 randomized queries with RLS `RowFilter`s checked optimized vs unoptimized
  (values `A`, `B`, `x`, `missing`).
- 180 randomized DML steps (INSERT/UPDATE/DELETE/ANALYZE) against a BTreeMap
  oracle with row-order/value checks, checksum checks, and SimEnv crash/reopen
  persistence checks (seeded `0xD311`).

### Search / vector / regex properties

`crates/axion-search/tests/property_fuzz.rs` (4 tests):
- 4 seeds x 32 random documents; 480 random filter trees compared between
  `BitmapFilterIndex`, `Filter::matches`, and brute-force id sets; randomized
  exact vector queries for Cosine/Dot/L2 with/without filters compared to a
  brute-force oracle; text and RRF/Weighted hybrid queries compared to a
  filtered component/fusion oracle; facet terms/range counts compared to
  brute force; snapshot roundtrip result equality.
- IVF full-probe equals flat for 3 seeds x 3 metrics; partial-probe sanity;
  HNSW None/Sq8/Binary ordering/uniqueness + state encode/decode roundtrip.
- 4 seeds x 80 generated regex ASTs x 12 strings x 2 case modes (~7,680
  matches) compared against an independent reference matcher/automaton.

### Columnar / lakehouse properties

`crates/axion-lakehouse/tests/property_fuzz.rs`:
- 5 seeds x 90 randomized steps over a table with append (duplicate-key
  rejection), upsert, delete, branches, tags, schema evolution via
  `add_column` with defaults, and time-travel snapshots.
- Every step verifies exact rows/schema against an oracle for the mutated
  branch; every step also runs a random 3VL columnar filter, projection, and
  aggregate (Count/Sum/Min/Max/Avg) over a random branch and compares to a row
  oracle. Periodic historical tag/snapshot checks and final cloned-store reopen
  checks. No mismatches found.
- Existing `axion-columnar/tests/vectorized_ops.rs` randomized oracle suite
  covers filter/projection/group/sort/join over all seven column types.

## Follow-up feature gaps implemented (feat/sqlgap)

- **`UPDATE ... SET col = <expression>`** now parses full scalar expressions
  (column references, arithmetic, scalar functions, `CASE`, `CAST`, scalar
  subqueries) and evaluates all assignments against the pre-update row.
  Expression results are coerced/validated through the existing atomic
  update planner, so CHECK/FK/generated columns, triggers, RLS on recomputed
  generated columns, history/AS OF, CDC events, secondary indexes and
  transaction rollback remain preserved. Coverage:
  `crates/axion-schema/tests/sql_expression_gaps.rs`,
  `scripts/sql_diff_sqlite.py` (`update_set_expressions` and expression update
  fuzz steps), and `sql_property_fuzz.rs` randomized DML oracle.
- **Aggregate expressions** are supported in SELECT/HAVING/ORDER BY with
  GROUP BY, joins, aliases, LIMIT/OFFSET, and aggregate arguments over
  scalar/CASE expressions (`SUM(x) + 1`, `COUNT(*) * 2`,
  `COALESCE(SUM(x), 0)`, `CAST(SUM(x) AS TEXT)`, `SUM(CASE WHEN ...)`).
  Nested aggregate calls and aggregates outside aggregate contexts are
  rejected. Coverage: deterministic tests above, SQLite differential fixed
  cases/`--fuzz`, optimizer-mode equivalence fuzz, and dataset-oracle
  conformance test.
- **Scalar subqueries in SELECT projection and UPDATE SET** (uncorrelated and
  correlated via inner WHERE, including scalar functions/CASE/COALESCE around
  them) return NULL for zero rows and error on multi-column or multi-row
  results. Coverage: deterministic projection/update tests (including
  affected-row constraints), SQLite differential fixed/fuzz cases, optimizer
  equivalence fuzz, and conformance oracle.
- **Self-referential foreign keys** are supported for own PRIMARY KEY/UNIQUE
  targets, `ALTER TABLE ADD FOREIGN KEY`, batch/self-cycle inserts, recursive
  `ON DELETE CASCADE`/`ON UPDATE CASCADE`, `SET NULL`, `RESTRICT`/`NO ACTION`,
  cycle guards, `TRUNCATE`, `DROP TABLE`, and reopen persistence. The
  existing catalog FK encoding already stores the referenced table name, so
  legacy schema decoding is unchanged. Coverage:
  `crates/axion-schema/tests/sql_self_fk.rs` and SQLite differential
  `self_referential_foreign_key_actions`.

SQLite differential verification after feat/sqlgap:
- `python3 scripts/sql_diff_sqlite.py --self-check`: `self-check: OK`.
- Fixed matrix (`--rows 64 --seed 42` and default `--rows 32 --seed 42`):
  104 passed, 0 failed, 5 skipped; 180 checks passed.
- `--fuzz 200` seeds 42 and 2026: 324 passed, 0 failed, 5 skipped per run
  (819 and 796 checks passed respectively), including randomized aggregate
  expressions, scalar-subquery projections, and expression UPDATE steps.
- `cargo test --workspace`: passed (exit 0).
- `cargo run -p axion-cli -- sim --cycles 100000 --seed 42`: WAL DST PASSED.

## Known limitations / not changed

- Axion static typing rejects mixed-type `CASE` branches that SQLite accepts
  dynamically; generators keep branches type-consistent.
- Unsupported/divergent SQL syntax observed during fuzzing (documented, not
  fixed): `COUNT(DISTINCT col)`, `ON CONFLICT DO UPDATE SET` expressions and
  `excluded.col`, `COLLATE NOCASE` / case-insensitive collation (comparison,
  ordering, uniqueness, and index semantics all remain binary/case-sensitive),
  division-by-zero error vs SQLite NULL, and multi-condition `JOIN ON`
  conditions that are not cross-side column equalities (e.g.
  `ON e.a = d.a AND e.b = e.b` fails with `column e.b does not exist`).
- `SELECT ... (SELECT ...)` scalar subqueries correlate through the inner
  query's WHERE; referencing an outer column directly in the inner projection
  list is not supported. Subqueries inside aggregate arguments are rejected.
- No `VACUUM` SQL/storage API exists in this tree; persistence/oracle checks
  cover analyze, delete, reopens, and lakehouse mutation history instead.
- Randomized SQL differential does not cover Axion-only triggers/UDFs/
  generated columns/valid-time/bitemporal DDL; those remain covered by their
  existing deterministic suites. RLS is covered by optimizer property fuzz and
  expression-gap determinism tests.
- Lakehouse has no compaction API; branches/tags/time travel/delete/schema
  evolution are exercised. Randomized Parquet/DataFusion interop was not added
  beyond existing `axion-arrow` connector/bridge tests (features are
  off-by-default).

## Final verification

- `cargo test --workspace`: passed (exit 0), including all new property tests.
- `cargo run -p axion-cli -- sim --cycles 100000 --seed 42`: `AxionDB WAL DST
  PASSED` (100000 ops, 13102 crashes, 3270 torn writes, 1013 corrupted tails).
