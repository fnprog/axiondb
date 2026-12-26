# SQL / PostgreSQL Conformance Gap Sweep

Status date: 2026-12-26. This document is a deliberately honest snapshot of the
SQL surface exercised by the differential harness (`scripts/sql_diff_sqlite.py`)
and the Rust SQL test suite (`crates/axion-schema/tests/sql_*.rs`). It is a gap
sweep, not a claim of full SQLite or PostgreSQL conformance.

## status legend

| Status | Meaning |
| --- | --- |
| **Supported (diff)** | Asserted against SQLite by `scripts/sql_diff_sqlite.py` with documented normalization (fixed matrix and/or `--fuzz`). |
| **Supported (Rust)** | Covered by Axion Rust tests only, usually because SQLite lacks the feature or the behavior is engine-specific (types, DDL features, errors, durability). |
| **Fail-closed** | Unsupported syntax/feature is rejected with a parse/type/unsupported error; it does not silently fall back. Applies only to paths observed in source/tests below. |
| **Skipped (reason)** | Deliberately skipped in SQLite comparison with an explicit reason in the script; see `--json-out` `skipped[]`. |
| **Not verified** | Not covered by the differential matrix or targeted conformance tests here; treat as untested, not supported. |

## differential matrix status (`scripts/sql_diff_sqlite.py`)

### Fixed matrix categories (all run against SQLite)

- **NULL / three-valued logic** (`null_3vl`): `IS [NOT] NULL`, `= NULL`/`<> NULL`,
  `NOT`, `AND`/`OR` precedence and parentheses, `NOT IN` with NULL, NULL-bound
  `BETWEEN`, double negation, `NOT` over `OR`, `NOT IN` subquery with NULL.
- **LIKE** (`like`): ASCII case-sensitive LIKE (SQLite forced with
  `PRAGMA case_sensitive_like=ON`), `%`/`_` wildcards, NULL exclusion, `NOT LIKE`,
  `LOWER(name) LIKE`, single-character `_`.
- **IN / BETWEEN** (`in_between`): list/subquery IN, NOT IN with NULL, inclusive
  BETWEEN, NULL bounds, `NOT BETWEEN`, reversed bounds.
- **Joins** (`joins`): INNER/LEFT equi-joins, LEFT JOIN aggregates, anti-join
  (`LEFT JOIN ... WHERE d.id IS NULL`), multi-key join paths in Rust tests.
- **GROUP BY / HAVING / aggregates** (`group_by`): all-core aggregates,
  `COUNT(DISTINCT ...)`, aggregate expressions, multi-key and NULL keys, empty
  global input and empty grouped input, all-NULL aggregate input, HAVING
  expressions and global HAVING.
- **DISTINCT / ORDER BY / LIMIT / OFFSET** (`distinct_order_limit`): DISTINCT
  single/multi-column, ordinal/alias/expression ordering, ASC/DESC, default NULL
  ordering (`NULLS FIRST` for ASC and `NULLS LAST` for DESC on both engines),
  LIMIT/OFFSET including offset past end and limit zero.
- **Set operations** (`set_ops`): UNION, UNION ALL, INTERSECT, EXCEPT, NULL
  deduplication, multi-set multiplicities, CTE-wrapped set ops, ORDER BY/LIMIT
  pagination.
- **Expressions** (`expressions`): arithmetic and NULL propagation, CASE
  searched/simple, CAST, scalar string functions, ROUND, update SET expressions.
- **Subqueries / CTEs** (`subqueries_cte`): scalar subqueries in WHERE and
  projection (correlated/uncorrelated/empty), EXISTS/NOT EXISTS, single/chained/
  joined CTEs.
- **Views / materialized views** (`views`, `materialized_views`): view
  create/query/rebuild after DML; Axion materialized views via manual `REFRESH`
  compared to plain SQLite VIEWs (documented dialect mapping).
- **Transactions / savepoints** (`transactions`): BEGIN/COMMIT/ROLLBACK,
  savepoint rollback, nested savepoint + `RELEASE`, transactional DDL rollback.
- **Constraints / upsert** (`constraints_upsert`): PK/UNIQUE/CHECK/NOT NULL/FK
  enforcement, composite UNIQUE NULL skipping, CHECK NULL behavior, upsert by
  PK/unique/expression/`excluded`, targetless multi-row DO NOTHING, FK
  ON DELETE/UPDATE CASCADE and SET NULL, self-referential FK actions, generated
  STORED columns and direct-write rejection.
- **Dates / timestamps** (`dates`): stored DATE/TIMESTAMP selection, range,
  BETWEEN, ordering, MIN/MAX; comparisons use ISO string literals.
- **Window functions** (`windows`): ROW_NUMBER, RANK, running/partitioned
  SUM/COUNT/AVG/MIN/MAX.
- **Booleans** (`booleans`): predicates, projection normalization (`t`/`f` ->
  `1`/`0`), grouping.
- **Collation** (`collation`): ASCII BINARY/NOCASE expression ordering and
  comparison; column/index DDL `COLLATE NOCASE`/`BINARY` including PK/unique/
  index enforcement, joins, CHECK, ALTER ADD COLUMN.

### Generated fuzz coverage (`--fuzz N`, `--fuzz-seeds`)

- Seeded query generator: nested int/text/bool expressions, comparisons,
  `AND`/`OR`/`NOT`, `IN`, `BETWEEN`, `LIKE`, `IS NULL`, joins/left joins,
  GROUP BY/HAVING/aggregates/`COUNT(DISTINCT)`, DISTINCT, ORDER BY/LIMIT/OFFSET,
  scalar/IN subqueries, CTEs, set operations.
- Seeded stateful DML/transaction generator: unique per-seed tables, INSERT/
  UPDATE/DELETE/upsert (DO NOTHING/DO UPDATE with `excluded`), BEGIN/COMMIT/
  ROLLBACK, savepoints/rollback-to, with result comparison after every step.
- Every mismatch is classified: `equivalent`, `column_count_mismatch`,
  `column_name_mismatch`, `row_count_mismatch`, `row_order_mismatch`,
  `row_value_mismatch`, `engine_error_mismatch`, `both_error`.
- `--minimize` greedily shrinks failing SQL (predicates/projections/joins/set
  ops/clauses/DML rows/SET lists) or multi-step cases (steps/rows/statements)
  while preserving a differential failure; minimized reproducers are attached
  to failure records and printed in text/JSON output.
- Deterministic self-checks cover normalization, equivalence classification,
  generator determinism for multiple seeds, and shrinker determinism (offline,
  no server).

## feature matrix

### DDL and schema

| Feature | Status | Evidence / notes |
| --- | --- | --- |
| CREATE/DROP TABLE, PK, NOT NULL, UNIQUE, composite UNIQUE, CHECK, DEFAULT | Supported (diff + Rust) | `sql_diff_sqlite.py`, `sql_checks.rs`, `sql_composite_constraints.rs`, `sql_defaults.rs` |
| Foreign keys, ON DELETE/UPDATE NO ACTION/RESTRICT/CASCADE/SET NULL, self-FKs, composite FKs | Supported (diff + Rust) | `sql_foreign_keys*.rs`, `sql_composite_constraints.rs`, `sql_self_fk.rs`, fixed matrix |
| ALTER TABLE ADD/DROP/RENAME COLUMN, ADD CHECK/FK, ADD COLUMN defaults/generated | Supported (Rust; subset diff) | `sql_alter_constraints.rs`, `sql_alter_truncate.rs`, `sql_drop_column.rs`, `sql_rename_column.rs`, collation case |
| CREATE/DROP INDEX, unique/composite/expression indexes (`LOWER`/`UPPER`), zonemap | Supported (Rust; basic diff) | `sql_drop_index.rs`, `sql_expression_gaps.rs`, `sql_rich_types.rs`; only `zonemap` index method accepted |
| Generated STORED columns (insert/update/select/ALTER/recompute) | Supported (diff + Rust) | `sql_generated_columns.rs`, fixed matrix generated case |
| Views, CREATE OR REPLACE/DROP view, cyclic view rejection | Supported (Rust + diff) | `sql_views.rs`, fixed matrix view case |
| Materialized views with explicit REFRESH only | Supported (diff + Rust) | `sql_materialized_views.rs`, fixed matrix uses SQLite VIEW mapping |
| Triggers (AFTER only), trigger bodies, bounded recursion | Supported (Rust) | `sql_triggers.rs`; BEFORE triggers fail closed |
| UDFs, stored procedures, partitioning, valid-time/bitemporal | Supported (Rust) | `sql_udf.rs`, `sql_rich_types.rs`, `sql_partitioning.rs`, `sql_valid_time.rs`, `sql_temporal.rs` |
| DDL inside transactions (rollback/commit) | Supported (diff + Rust) | `sql_transactions.rs`, fixed matrix DDL rollback case |
| `SELECT` without `FROM` | Fail-closed | Observed SQLSTATE 42601 from Axion parser; SQLite/Postgres allow it; skipped as `select_without_from` |
| `RIGHT`/`FULL`/`CROSS`/`NATURAL` joins, `WITH RECURSIVE` | Fail-closed (not diff-tested) | Parser supports JOIN/INNER/LEFT with ON equality only; no recursive CTE keyword handling in `sql.rs`; treat as unsupported until implemented/tested |
| `REFRESH MATERIALIZED VIEW CONCURRENTLY` | Fail-closed | `sql.rs`: explicit unsupported error |
| `CREATE OR REPLACE MATERIALIZED VIEW` / `CHANGEFEED` | Fail-closed | `sql.rs`: explicit unsupported error |
| Unknown partition strategy / unknown index method / bad index expression | Fail-closed | `sql.rs` parse errors; index expression functions limited to `lower`/`upper` |
| Locale-specific collations beyond `BINARY`/`NOCASE`/`UNICODE_NOCASE` | Fail-closed | `types.rs` explicit unsupported error; `sql_column_collation.rs` |
| Unique multikey array indexes | Fail-closed | `catalog.rs` explicit unsupported error |

### Types and expressions

| Feature | Status | Evidence / notes |
| --- | --- | --- |
| INT, BOOL, TEXT, FLOAT, DATE, TIMESTAMP literals/coercion/comparison | Supported (diff + Rust) | `sql_expressions.rs`, `sql_temporal.rs`, fixed matrix |
| UUID, TIMESTAMPTZ, arrays, INET/CIDR, JSONB, casts/operators/indexes | Supported (Rust only) | SQLite lacks these; `sql_rich_types.rs`, `sql_jsonb.rs` |
| Arithmetic, CASE, CAST, scalar functions (`LOWER`, `UPPER`, `LENGTH`, `SUBSTR`, `TRIM`/`LTRIM`/`RTRIM`, `COALESCE`, `CONCAT`, `ROUND`, `ABS`) | Supported (diff + Rust) | `sql_expressions.rs`, `sql_scalar_functions.rs`, `sql_string_functions.rs`, fuzz |
| LIKE/ILIKE wildcards and escapes | Supported (Rust); LIKE ASCII diff | `sql_like.rs`; SQLite diff covers LIKE; ILIKE skipped (SQLite lacks it) |
| `TRIM` invalid syntax, wrong arity/type, non-text LIKE, division by zero invalid arithmetic | Fail-closed | `sql_string_functions.rs`, `sql_like.rs`, `sql_expressions.rs` |
| `COUNT(DISTINCT *)`, scalar subqueries inside scalar expressions or aggregate arguments | Fail-closed | `sql.rs` parse errors; subqueries allowed in projection/WHERE/UPDATE SET per tests |
| `SELECT *` with GROUP BY/aggregates | Fail-closed | `sql.rs` parse error |

### Queries

| Feature | Status | Evidence / notes |
| --- | --- | --- |
| SELECT predicates, 3VL, IN/BETWEEN/LIKE, boolean logic | Supported (diff + Rust) | fixed matrix + fuzz, `sql_boolean.rs`, `sql_in_between.rs` |
| INNER/LEFT equi-joins incl multi-key/NULL/RLS/index strategies | Supported (diff + Rust) | `sql_join_strategies.rs`, `sql_hash_join.rs`, fixed matrix |
| GROUP BY/HAVING/aggregate functions, aliases/ordinals/expressions, COUNT(DISTINCT) | Supported (diff + Rust) | `sql_group_by*.rs`, `sql_having_aliases.rs`, `sql_aggregation_exec.rs`, fixed matrix + fuzz |
| Empty global/grouped aggregate semantics | Supported (diff + Rust) | `sql_aggregation_exec.rs`, fixed matrix empty/all-NULL cases |
| DISTINCT, ORDER BY expressions/aliases/ordinals, LIMIT/OFFSET, `LIMIT ALL` | Supported (Rust + diff subset) | `sql_distinct_offset.rs`, `sql_order_*.rs`, `sql_explain_limit_all.rs`; LIMIT ALL/standalone OFFSET skipped in SQLite diff |
| Default NULL ordering | Supported (diff) | Fixed matrix `order_nulls_asc`/`order_nulls_desc` matches SQLite defaults; explicit `NULLS FIRST/LAST` syntax not asserted |
| Set operations UNION/INTERSECT/EXCEPT (+ ALL), CTE/subquery forms | Supported (Rust + diff distinct forms) | `sql_set_ops.rs`; INTERSECT ALL/EXCEPT ALL skipped in SQLite diff |
| Compound SELECT precedence (INTERSECT tighter than UNION) | Supported (Rust); dialect diff skipped | SQLite evaluates left-to-right (observed); Axion matches standard precedence per `sql_set_ops.rs` |
| Window functions (ROW_NUMBER, RANK, SUM/COUNT/AVG/MIN/MAX over partition/order) | Supported (diff + Rust) | fixed matrix; `DISTINCT` inside window aggregates and window functions on partitioned parents fail closed |
| Scalar subqueries in SELECT/WHERE/UPDATE SET, correlated/uncorrelated | Supported (diff + Rust) | `sql_expression_gaps.rs`, fixed matrix, fuzz |
| Recursive CTEs, LATERAL/derived tables beyond tested forms, `NULLS FIRST/LAST` DDL/query syntax | Not verified | Not asserted by fixed matrix/fuzz; recursive CTEs rejected by parser today |

### DML, constraints, transactions

| Feature | Status | Evidence / notes |
| --- | --- | --- |
| Multi-row INSERT, INSERT SELECT, UPDATE/DELETE with expressions and column comparisons | Supported (diff + Rust) | `sql_insert_select.rs`, `sql_update_fastpath.rs`, `sql_expression_gaps.rs`, fuzz |
| Upsert ON CONFLICT DO NOTHING/DO UPDATE, targetless DO NOTHING, targeted/expression/excluded references | Supported (diff + Rust) | `sql_upsert.rs`, fixed matrix, fuzz; Axion also tests targetless DO UPDATE |
| CHECK constraints (including NULL pass), NOT NULL, PK/UNIQUE, defaults | Supported (diff + Rust) | `sql_checks.rs`, `sql_defaults.rs`, `sql_composite_constraints.rs`, fixed matrix |
| Generated columns reject direct INSERT/UPDATE writes | Supported (diff + Rust) | `sql_generated_columns.rs`, fixed matrix |
| Transactions BEGIN/COMMIT/ROLLBACK, savepoints, ROLLBACK TO, RELEASE, nested/repeated names | Supported (diff + Rust) | `sql_transactions.rs`, fixed matrix; statement-error abort differences vs SQLite not asserted |
| Row/key lock isolation and multi-session transaction behavior | Supported (Rust) | `sql_key_locks.rs`, `session_transactions_isolation.rs`; outside SQLite diff |
| Crash/durability/CDC/history/RLS interactions with DML | Supported (Rust) | `sql_oracle_dst.rs`, `sql_property_fuzz.rs`, `sql_fast_insert_transactions.rs` |

### Explicit SQLite differential skip list

These are recorded in `scripts/sql_diff_sqlite.py` (and `--json-out` `skipped[]`)
with reasons; they are dialect/feature gaps, not silent fallbacks:

1. `ILIKE` — SQLite lacks it; portable `LOWER(name) LIKE` is tested instead.
2. Raw boolean literal output — Axion emits PG `t`/`f`, SQLite `1`/`0`; boolean
   values are compared through the documented normalization.
3. Typed `DATE '...'`/`TIMESTAMP '...'` literals — SQLite rejects the syntax;
   ISO string comparisons on typed columns are tested instead.
4. `INTERSECT ALL` / `EXCEPT ALL` — SQLite lacks multiset set variants.
5. `LIMIT ALL` — SQLite lacks the syntax.
6. Standalone `OFFSET` without `LIMIT` — SQLite grammar requires `LIMIT`.
7. `COLLATE UNICODE_NOCASE` — SQLite lacks the collation.
8. JSONB cast/operators — SQLite lacks them.
9. Compound SELECT precedence — SQLite evaluates left-to-right; Axion uses
   standard precedence.
10. `SELECT` without `FROM` — Axion parser currently requires `FROM`.

## Known test harness limits

- The differential oracle compares normalized result rows/columns and
  expected-error steps; it does **not** compare SQLSTATE text or error messages
  (except both engines must fail for `expect_error` steps). Rust tests assert
  targeted SQLSTATEs.
- Data is ASCII-only; non-ASCII Unicode collation/LIKE/ILIKE semantics are not
  asserted against SQLite (Axion-only tests cover some Unicode/LIKE behavior).
- Queries without ORDER BY are compared after canonical sorting; ordered cases
  compare row order exactly.
- Scalar subqueries, CTEs, windows, and joins are generated from a fixed
  schema/template subset; this is not a general SQL grammar fuzzer.
- PGWire wire behavior, RLS/RBAC, HA/replication, durability fault injection,
  and query-plan equivalence are covered by separate Rust/CI suites, not this
  SQLite differential script.
- `--fuzz`/`--minimize` run deterministically for a given seed/argv, but nightly
  CI wiring is a separate workflow change; `--self-check` is offline and fast.

## Source of truth quick index

- Differential matrix + fuzzer/shrinker: `scripts/sql_diff_sqlite.py`
  (`--self-check`, fixed matrix, `--fuzz`, `--fuzz-seeds`, `--minimize`).
- Broad SQL conformance oracle: `crates/axion-schema/tests/sql_conformance.rs`,
  `sql_logic_suite.rs`, `sql_property_fuzz.rs`.
- Feature-specific suites: `sql_*.rs` files listed in the tables above.
