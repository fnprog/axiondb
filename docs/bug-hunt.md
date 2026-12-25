# Randomized / Property Bug Hunt (feat/bughunt1 + feat/sqlgap + feat/sqlgap2)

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

Matrix run (all PASS, 5 documented dialect skips per run at the time; reduced to 4 after sqlgap2; fixed-matrix count updated after integration):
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

## Follow-up feature gaps implemented (feat/sqlgap2)

- **`COUNT(DISTINCT expr[, ...])`** is supported as a NULL-skipping aggregate
  (`COUNT(DISTINCT *)` rejected, single-arg `SUM(DISTINCT ...)` rejected,
  nested aggregates/subqueries and window `OVER` DISTINCT rejected) across
  global/grouped/simple aggregate paths, joins, CTEs, HAVING, ORDER BY,
  expression aggregates, aliases, and LIMIT/OFFSET; multi-argument distinct
  counts distinct non-NULL tuples (Axion extension; SQLite only supports one
  argument). `COUNT(DISTINCT expr COLLATE NOCASE)` deduplicates
  case-insensitively. The `COUNT(*)` fast path is unchanged. Coverage:
  `crates/axion-schema/tests/sql_distinct_collate.rs`,
  `sql_property_fuzz.rs` optimizer on/off property, and
  `scripts/sql_diff_sqlite.py` fixed/`--fuzz` cases.
- **`INSERT ... ON CONFLICT ... DO UPDATE SET <expression>`** now parses full
  scalar expressions with unqualified target-row references, table-qualified
  target references, and `excluded.<col>` references, including arithmetic,
  scalar functions/UDFs, `CAST`, `CASE`, and `COALESCE`. All assignment
  expressions observe the pre-update target row and the proposed inserted row
  (matching SQLite/PostgreSQL), results are coerced/validated, and updates run
  through the existing atomic update planner so CHECK/FK/generated columns,
  RLS, triggers, history/AS OF, CDC (one Update event), secondary indexes,
  transaction rollback/savepoints, and reopen persistence remain preserved.
  Target columns literally named `excluded` still resolve unqualified to the
  target row while `excluded.<col>` selects the proposed row. Existing
  single-column PK/UNIQUE conflict target behavior is unchanged; aggregates
  and scalar subqueries in SET are rejected. Coverage:
  `crates/axion-schema/tests/sql_upsert.rs`,
  `scripts/sql_diff_sqlite.py` fixed/`--fuzz` cases, and
  `sql_property_fuzz.rs`.
- **Expression `COLLATE NOCASE` / `COLLATE BINARY`** is supported for ASCII
  case-insensitive text comparison (`=`, `<>`, `<`, `<=`, `>`, `>=`, `CASE`
  operand), `IN`/`BETWEEN`, `ORDER BY`, `GROUP BY`, `DISTINCT`,
  `COUNT(DISTINCT)`, aggregate/HAVING expressions, CTE/join/subquery paths,
  UPDATE/DELETE predicates, and optimizer on/off equivalence, including
  `ORDER BY`/`GROUP BY` defaults and `COLLATE BINARY` overrides. Comparison
  collation precedence follows SQLite (left explicit collation wins, then right
  explicit; IN/BETWEEN use the left expression's collation); collation is
  ASCII-only (`to_ascii_lowercase`) matching SQLite NOCASE. Column-level and
  index DDL `COLLATE` specs and unknown collations fail closed with a parse
  error rather than silently using binary semantics; unique/PK/index storage
  remains binary unless an application normalizes values (`LOWER()`). Schema
  encoding/version is unchanged (v8) and reopen works. Coverage:
  `crates/axion-schema/tests/sql_distinct_collate.rs`,
  `sql_property_fuzz.rs`, and `scripts/sql_diff_sqlite.py` fixed/`--fuzz`
  cases.

SQLite differential verification after feat/sqlgap2:
- `python3 scripts/sql_diff_sqlite.py --self-check`: `self-check: OK`.
- Fixed matrix (`--rows 12/32/64 --seed 42`): 117 passed, 0 failed, 4 skipped;
  217 checks passed (COLLATE NOCASE is no longer skipped).
- `--fuzz 200` seeds 42 and 2026: 337 passed, 0 failed, 4 skipped per run
  (852 and 806 checks passed respectively), including randomized
  COUNT(DISTINCT)/COLLATE queries, expression upserts with `excluded.*`, and
  collated stateful DML predicates.
- `cargo test --workspace`: passed (exit 0).
- `cargo run -p axion-cli -- sim --cycles 100000 --seed 42`: WAL DST PASSED.

## Known limitations / not changed

- Axion static typing rejects mixed-type `CASE` branches that SQLite accepts
  dynamically; generators keep branches type-consistent.
- Unsupported/divergent SQL syntax observed during fuzzing (documented, not
  fixed): division-by-zero error vs SQLite NULL, and multi-condition `JOIN ON`
  conditions that are not cross-side column equalities (e.g.
  `ON e.a = d.a AND e.b = e.b` fails with `column e.b does not exist`).
- `ON CONFLICT` still targets a single PK/UNIQUE column (no composite conflict
  target) and rejects aggregate/scalar-subquery SET expressions;
  multi-argument `COUNT(DISTINCT a, b)` is an Axion extension with
  NULL-if-any-argument skipping (SQLite cannot parse it). (Column/index DDL
  collation and Unicode `UNICODE_NOCASE` were later added in
  `feat/w6-sqlcollate`, below.)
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

## Follow-up feature gaps implemented (feat/w6-sqlcollate)

- **Column and index DDL collation** is supported for `COLLATE BINARY`
  (aliases `BIN`/`BYTEWISE`), `COLLATE NOCASE` (SQLite-compatible ASCII-only
  folding), and deterministic std-only `COLLATE UNICODE_NOCASE`
  (`to_lowercase().to_uppercase()` canonical fold; no NFC/NFD normalization or
  locale tailoring). Locale-specific names (`en_US`, `de_DE`, ...) and unknown
  collations fail closed with a parse error; no ICU/libc/locale dependency or
  external crate was added. Column DDL accepts `COLLATE` in any column-constraint
  position; `CREATE INDEX ... ON t(col COLLATE ...)` persists an explicit
  index collation (plain single-column indexes only; expression/JSONB/zone-map
  indexes reject explicit `COLLATE`). `ALTER TABLE ADD COLUMN` parses collation
  and rename/drop preserve it; `ALTER TABLE ... CHANGE` is not part of this SQL
  subset.
- **Schema/catalog/index metadata**: `ColumnDef.collation: TextCollation`
  (default `Binary`) and `IndexDef.collation: Option<TextCollation>` (explicit
  override; auto unique/UNIQUE indexes inherit column collations) are encoded in
  schema version **12** with v1-v11 decode compatibility (missing fields decode
  as `Binary`/`None`) and legacy catalog fingerprint validation through v11.
  Manifest/compiler SQL-DDL compilation and `apply_manifest` preserve column and
  index collations; schema matching includes index collation.
- **Storage and enforcement**: row PK keys, unique/non-unique index keys, and
  history PK keys encode text values with the effective column/index collation
  (folded order-preserving `KEY_TEXT` bytes; binary encoding unchanged for
  existing rows). PK/UNIQUE/CHECK/FK/ON CONFLICT and lookups use collated keys,
  preventing case-insensitive duplicates and finding rows across
  checkpoint/reopen/WAL/fault-injected crash recovery; FK matching uses the
  parent referenced column's collation. Query semantics use column defaults and
  SQLite precedence (explicit left > explicit right > implicit left column >
  implicit right column > `BINARY`) in predicates, `IN`/`BETWEEN`/subqueries,
  `CASE`, joins, ORDER BY/GROUP BY/DISTINCT/`COUNT(DISTINCT)`, window
  partitions/order/min/max, aggregate MIN/MAX and HAVING, UPDATE/DELETE, and
  checks/generated/triggers. Views/CTEs derive output collations from their
  projected source columns/explicit `COLLATE`, stats/zone-map min/max and
  pruning use collated comparisons, and CDC/history/backup preserve collation
  metadata. `index_for_column` no longer selects skip-only/expression/JSONB
  indexes for raw point lookups.
- **Honest limits**: ASCII `NOCASE` intentionally does not equate non-ASCII case
  (`é` != `É`, matching SQLite); `UNICODE_NOCASE` is Axion's deterministic
  Unicode simple fold (no full Unicode CaseFolding.txt special/Turkic/locale
  tailoring, no normalization). Set-operation (`UNION`/`INTERSECT`/`EXCEPT`)
  dedup and ordering remain binary. A non-collated/supported query on a
  differently-collated index falls back to a full scan (correct results);
  equality lookups use an index only when its collation covers the query
  collation. Hybrid SQL routing falls back to authoritative row SQL when any
  column is non-binary collated (warm/cold materialization still stores rows
  and schema CRC); direct analytical `HybridTable` queries reject non-binary
  collations fail-closed. Persisted stats selectivity estimates remain
  approximate/binary for cost only; result correctness uses collated zone-map
  bounds.
- **Coverage**: `crates/axion-schema/tests/sql_column_collation.rs` (DDL
  persistence, PK/UNIQUE/index storage, lookups, ordering/grouping/distinct,
  min/max/window, expression precedence, CHECK/FK/joins, ALTER, views/triggers,
  stats/zone maps, history/AS OF, fail-closed locale errors, and fault-injected
  crash recovery DST), schema/codec/catalog unit tests (v11 decode and legacy
  catalog), compiler SQL-DDL manifest/apply test, backup/restore test, hybrid
  fallback/materialization test, and SQLite differential fixed case
  `collation_column_and_index_ddl` (PK/UNIQUE/index storage, lookups,
  ORDER/GROUP/DISTINCT/MIN/MAX, CHECK, joins, UPDATE/DELETE, ALTER ADD COLUMN).
- **Verification (feat/w6-sqlcollate)**: `cargo test -p axion-schema` (all
  targets; includes new `sql_column_collation` crash-DST/DDL/query/views/FK/
  stats/history tests), `cargo test -p axion-hybrid --features lakehouse,parquet`,
  compiler/backup/codegen/columnar/lakehouse package tests, `python3
  scripts/sql_diff_sqlite.py --self-check`, fixed matrix rows=12/64 seed=42
  (`118 passed, 0 failed, 4 skipped; 253/253 checks`), and `--fuzz 200` seeds
  42/2026 (`338 passed, 0 failed, 4 skipped; 888/842 checks`). Limits:
  locale-specific collations fail closed, `NOCASE` stays ASCII-only matching
  SQLite, `UNICODE_NOCASE` is a deterministic std-only simple fold without
  normalization/locale tailoring, set-operation dedup remains binary,
  view/CTE/materialized-view collation propagation covers derived projection
  expressions, and direct hybrid analytical queries reject non-binary column
  collations fail-closed.
