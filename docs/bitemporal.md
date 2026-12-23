# System-Time History & Time Travel (`axion-schema`)

This is the first practical slice of XTDB-style bitemporal support: durable,
deterministic **system-time** history and `AS OF` time-travel reads. Valid-time
columns/periods are not implemented yet.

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

## Limits (follow-ups)

- Full valid-time/application-time columns (`valid_from`/`valid_to` or periods)
  are not implemented.
- `AS OF` is rejected on views and CTE names (`ParseError`); apply it to the
  base tables inside the view/CTE instead.
- History is append-only with unbounded retention; no automatic pruning or
  retention policy exists yet. `DROP TABLE` does not remove historical keys
  (they are unreachable once the schema is dropped; table ids are not reused).
- History captures all DML performed after the feature existed; rows written
  before upgrading to this code version have no history records.
- `AS OF` is SQL-level only (no parameter placeholder token yet); the Rust API
  accepts any `u64`.
