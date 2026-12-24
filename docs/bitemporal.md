# System-Time History, Valid Time & Time Travel (`axion-schema`)

XTDB-style bitemporal support: durable, deterministic **system-time** history
and `AS OF` time-travel reads, plus application/valid-time interval columns and
queries that can be combined with system time.

## Semantics

- Every committed DML batch (`INSERT`, `UPDATE`, `DELETE`, including cascades,
  trigger-driven statements, and `TRUNCATE` row deletions) receives the next
  monotonic sequence from the durable `__cat:hseq` counter.
- A sequence is allocated only when the batch commits; failed constraint,
  unique, foreign-key, `CHECK`, or RLS validation does not advance it.
- Each affected row appends an immutable record at key
  `['h', table_id BE, seq BE, encoded_pk]` whose value is an operation tag
  (`Insert`/`Update`/`Delete`) plus the full encoded row image (the old row for
  deletes). Records are written in the same WAL batch as the current row and
  secondary-index mutations, so history and current state cannot diverge.
- A basis token is the monotonic sequence number. Sequence `0` is the empty
  history before the first recorded write. Querying a sequence beyond the
  latest returns the latest recorded state.
- History replays row images ordered by `(seq, encoded_pk)`; `Update`/`Insert`
  set the row and `Delete` removes it. `scan_table_as_of` returns rows sorted by
  primary key.

## APIs

- `TableEngine::current_history_seq() -> Result<u64, SchemaError>`
- `TableEngine::row_history(table, pk) -> Result<Vec<HistoryRecord>, SchemaError>`
  where `HistoryRecord { seq, op: HistoryOp, row }`, oldest first.
- `TableEngine::scan_table_as_of(table, seq) -> Result<Vec<Vec<Value>>, SchemaError>`

`HistoryOp` and `HistoryRecord` are re-exported from `axion_schema`.

## SQL Syntax

```sql
SELECT * FROM table AS OF <seq>;
SELECT ... FROM t AS OF 1 JOIN other AS OF 2 ON t.id = other.id;
SELECT COUNT(*), SUM(amount) FROM orders AS OF 4 WHERE ...;
SELECT ... FROM t AS OF 1 WHERE id IN (SELECT ... FROM other AS OF 1 ...);
```

`<seq>` must be a non-negative integer literal; keywords are case-insensitive.
`AS OF` is accepted on base-table sources: the main `FROM` table and join
operands, including inside subqueries/CTEs/`WITH` bodies. It composes with
`WHERE`, joins, aggregates/`HAVING`, `ORDER BY`, `LIMIT`/`OFFSET`, and row-level
security filters. Historical reads load the reconstructed rows and then apply
the normal query pipeline; they do not use secondary indexes directly.

## Valid Time

Declare a pair of same-type (`DATE` or `TIMESTAMP`) period columns on a table;
the FROM column must be `NOT NULL` and neither column may be generated:

```sql
CREATE TABLE rates (
    id INT PRIMARY KEY,
    sku TEXT NOT NULL,
    price INT NOT NULL,
    vf TIMESTAMP NOT NULL,
    vt TIMESTAMP,
    WITH VALID TIME (vf, vt)
);
```

`VALID TIME (vf, vt)` and `WITH VALID_TIME (vf, vt)` are accepted as aliases.
Intervals are half-open `[vf, vt)`, with `vt IS NULL` meaning open-ended.
Validation rejects a null FROM column and requires `vf < vt` when TO is set;
violations use `SchemaError::CheckViolation { constraint: "valid_time_interval" }`
and do not allocate history/CDC sequences.

Query clauses:

```sql
SELECT * FROM rates FOR VALID_TIME CURRENT;
SELECT * FROM rates FOR VALID_TIME ALL;
SELECT * FROM rates FOR VALID_TIME AS OF TIMESTAMP '2024-03-01 00:00:00';
SELECT * FROM rates AS OF VALID TIME DATE '2024-03-01';
SELECT * FROM rates AS OF 3 FOR VALID_TIME AS OF TIMESTAMP '2024-03-01 00:00:00';
SELECT * FROM rates FOR VALID_TIME AS OF TIMESTAMP '2024-03-01 00:00:00' AS OF 3;
```

- Plain `SELECT` on a valid-time table defaults to `CURRENT` (rows with
  `vt IS NULL`). `CURRENT` is deterministic open-ended filtering, not wall-clock
  `now`; use `AS OF <value>` for a specific point.
- `AS OF <value>` filters with `vf <= value AND (vt IS NULL OR value < vt)`.
- Overlapping rows are allowed and adjacent intervals do not overlap at the
  shared boundary; output follows primary-key order unless `ORDER BY` is used.
- Valid-time clauses apply per base table in joins, aggregates, subqueries,
  CTEs and views; an outer clause on a view/CTE name is rejected like `AS OF`.
- System-time and valid-time clauses compose in either order, giving a
  bitemporal view (`AS OF <seq>` plus `FOR VALID_TIME AS OF <value>`).
- History, triggers, CDC, generated columns/constraints and `RENAME COLUMN`
  continue to operate on the period columns; dropping a period column is
  rejected. Tables without valid time behave exactly as before.
- Schema encoding is v8 with v1-v7 decode compatibility and legacy fingerprint
  compatibility; v1-v7 catalogs decode with no valid-time metadata.

## Limits (follow-ups)

- No cross-row non-overlap constraint, period splitting/merging, or
  `FOR PORTION OF` DML syntax; overlapping rows are returned deterministically
  and DML always targets stored rows.
- No clock-derived `CURRENT`; use `FOR VALID_TIME AS OF <timestamp>`.
- `AS OF` / `FOR VALID_TIME` are rejected on views and CTE names (`ParseError`);
  apply them to the base tables inside the view/CTE instead.
- History is append-only with unbounded retention; no automatic pruning or
  retention policy exists yet. `DROP TABLE` does not remove historical keys
  (they are unreachable once the schema is dropped; table ids are not reused).
- History captures all DML performed after the feature existed; rows written
  before upgrading to this code version have no history records.
- System-time `AS OF` is SQL-level only (no parameter placeholder token yet);
  the Rust API accepts any `u64`.
