# System-Time History, Valid Time & Time Travel (`axion-schema`)

Table-opt-in temporal support: durable, deterministic **system-time** history,
`AS OF` time-travel reads (by sequence or commit timestamp), `ERASE`,
retention with a retained baseline per row, and application/valid-time
intervals that compose with system time for bitemporal reads.

## Enabling System Time

System-time history is a per-table capability and is **off by default**.
Ordinary tables write no history records, allocate no history sequence, and
do not maintain the point-history index:

```sql
CREATE TABLE plain (id INT PRIMARY KEY, v INT);

CREATE TABLE items (id INT PRIMARY KEY, v INT, WITH SYSTEM_TIME);
CREATE TABLE events (
    id INT PRIMARY KEY,
    payload TEXT,
    WITH SYSTEM_TIME RETENTION 1000
);
```

`SYSTEM_TIME` and `SYSTEM_TIME RETENTION n` are accepted with or without the
leading `WITH` and in any order with `VALID TIME`. `RETENTION` must be `>= 1`.
`TableEngine::set_table_system_time` can enable or change retention on an
existing table. Legacy catalog schemas (v1-v12) decode with system time
enabled because those versions recorded history for every table.

## System-Time Semantics

- Only committed writes to system-time tables allocate the next monotonic
  sequence from the durable `__cat:hseq` counter. Failed validation,
  constraints, unique/FK/`CHECK`/RLS rejection, or rollback do not advance it.
- Each affected row appends an immutable log record at
  `h | table_id | seq | encoded_pk` with operation (`Insert`/`Update`/`Delete`)
  and the full encoded row image, plus an empty-value point index entry at
  `v | table_id | encoded_pk | seq`. Log and point index are written in the
  same WAL batch as the current row and secondary-index mutations.
- Each sequence also records a commit timestamp (microseconds since Unix
  epoch); timestamps are monotonic per commit (and use the owned environment
  clock when available).
- A basis token is the monotonic sequence number. Sequence `0` is the empty
  history before the first recorded write. Querying a sequence beyond the
  latest returns the latest recorded state.
- History replays row images ordered by `(seq, encoded_pk)`; `Update`/`Insert`
  set the row and `Delete` removes it. `scan_table_as_of` returns rows sorted
  by primary key.

## APIs

- `TableEngine::current_history_seq() -> Result<u64, SchemaError>`
- `TableEngine::history_commit_time(seq) -> Result<Option<i64>, SchemaError>`
- `TableEngine::history_seq_at_time(micros) -> Result<u64, SchemaError>`
- `TableEngine::row_history(table, pk) -> Result<Vec<HistoryRecord>, SchemaError>`
  where `HistoryRecord { seq, op: HistoryOp, row }`, oldest first; uses the
  per-primary-key point index (with legacy log-scan fallback).
- `TableEngine::get_by_pk_as_of(table, pk, seq) -> Result<Option<Vec<Value>>, SchemaError>`
- `TableEngine::scan_table_as_of(table, seq) -> Result<Vec<Vec<Value>>, SchemaError>`
- `TableEngine::set_table_system_time(table, retention)`
- `TableEngine::history_pruned_through(table) -> Result<u64, SchemaError>`

`HistoryOp`, `HistoryRecord`, and `SystemTimeDef` are exported from
`axion_schema`.

## SQL Syntax

```sql
SELECT * FROM table AS OF <seq>;
SELECT * FROM table AS OF TIMESTAMP '2024-03-01 00:00:00';
SELECT * FROM table FOR SYSTEM_TIME AS OF <seq>;
SELECT * FROM table FOR SYSTEM_TIME AS OF TIMESTAMP '2024-03-01 00:00:00';
SELECT * FROM table FOR SYSTEM_TIME ALL;
SELECT * FROM table FOR ALL SYSTEM_TIME;
SELECT * FROM table FOR SYSTEM_TIME BETWEEN 1 AND 3;
SELECT * FROM table FOR SYSTEM_TIME BETWEEN TIMESTAMP '2024-01-01 00:00:00' AND TIMESTAMP '2024-03-01 00:00:00';
SELECT ... FROM t AS OF 1 JOIN other AS OF 2 ON t.id = other.id;
SELECT COUNT(*), SUM(amount) FROM orders AS OF 4 WHERE ...;
SELECT ... FROM t AS OF 1 WHERE id IN (SELECT ... FROM other AS OF 1 ...);
```

`<seq>` must be a non-negative integer literal; timestamps resolve to the
greatest committed sequence at or before that timestamp. Keywords are
case-insensitive. `ALL` returns every retained committed Insert/Update row
version in `(seq, primary key)` order (deleted rows are represented by the
absence of a later version; delete records themselves do not produce rows).
`BETWEEN` returns Insert/Update versions committed in the inclusive sequence
or timestamp range, and rejects `FROM > TO` or starts before a prune
watermark. System-time clauses are accepted on base-table sources: the main
`FROM` table and join operands, including inside subqueries/CTEs/`WITH`
bodies. They compose with `WHERE`, joins, aggregates/`HAVING`, `ORDER BY`,
`LIMIT`/`OFFSET`, and row-level security filters. Historical reads reconstruct
rows and then apply the normal query pipeline; simple primary-key equality/`IN`
filters on an `AS OF` base table push down to the point-history index
(`get_by_pk_as_of`), while other scans replay history and do not use secondary
indexes directly. Querying `AS OF` on a non-temporal table is rejected.

## Retention and ERASE

`WITH SYSTEM_TIME RETENTION n` keeps records for the most recent `n` history
sequences. On each write (and transaction commit) history older than the
resulting cutoff is pruned while retaining the latest record per primary key
at or before the cutoff as a replay baseline (including delete tombstones).
The durable prune watermark is exposed by `history_pruned_through`; queries
before the watermark fail explicitly, while state at or after the watermark
reconstructs correctly from the baseline. Point-index entries for pruned
records are removed too. `history_after` rejects a starting sequence older
than the retained watermark so incremental materializers resynchronize
rather than silently diverge.

```sql
ERASE FROM table [WHERE ...];
```

`ERASE` removes matching current rows plus all live system-time history
records, point-history index entries, and CDC log events for those primary
keys. It does not advance the history sequence and does not fire triggers.
Erase retention is scoped to the live engine: existing backups, HA replicas,
DR copies, and external CDC sinks may still retain the data until their own
retention/purge runs.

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
    WITH VALID TIME (vf, vt),
    WITH SYSTEM_TIME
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
SELECT * FROM rates FOR VALID_TIME AS OF TIMESTAMP '2024-03-01 00:00:00' FOR SYSTEM_TIME AS OF 3;
```

- Plain `SELECT` on a valid-time table defaults to `CURRENT` (rows with
  `vt IS NULL`). `CURRENT` is deterministic open-ended filtering, not wall-clock
  `now`; use `AS OF <value>` for a specific point.
- `AS OF <value>` filters with `vf <= value AND (vt IS NULL OR value < vt)`; `<value>` also accepts `CURRENT_TIMESTAMP` / `NOW` from the deterministic engine clock.
- Overlapping rows are allowed and adjacent intervals do not overlap at the
  shared boundary; output follows primary-key order unless `ORDER BY` is used.
- Valid-time clauses apply per base table in joins, aggregates, subqueries,
  CTEs and views; an outer clause on a view/CTE name is rejected like `AS OF`.
- System-time and valid-time clauses compose in either order, giving a
  bitemporal view (`AS OF <seq>` plus `FOR VALID_TIME AS OF <value>`).
- History, triggers, CDC, generated columns/constraints and `RENAME COLUMN`
  continue to operate on the period columns; dropping a period column is
  rejected. Tables without valid time behave exactly as before.
- Schema encoding is v13 with v1-v12 decode compatibility and legacy
  fingerprint compatibility; pre-v13 catalogs decode with system-time history
  enabled and no valid-time metadata unless declared.

## Valid-Time DML (`FOR PORTION OF VALID_TIME`)

Valid-time tables use `(primary key, valid-from)` as the stored row identity,
so one logical entity (same primary key) may have multiple disjoint or
overlapping valid-time versions. Constraints are validated per version;
plain `WHERE id = ...` sees every version and `FOR VALID_TIME ...` selects the
requested time view.

```sql
UPDATE rates FOR PORTION OF VALID_TIME
   FROM TIMESTAMP '2024-03-01 00:00:00'
   TO   TIMESTAMP '2024-06-01 00:00:00'
   SET price = 20
 WHERE id = 1;

DELETE FROM rates FOR PORTION OF VALID_TIME
   FROM TIMESTAMP '2024-03-01 00:00:00'
   TO   TIMESTAMP '2024-06-01 00:00:00'
 WHERE id = 1;
```

- Every matching stored row overlapping `[FROM, TO)` is split into at most
  three versions: an unchanged prefix `[vf, max(vf, FROM))`, the updated or
  deleted overlap `[max(vf, FROM), min(vt, TO))` (with `NULL vt` treated as
  infinity), and an unchanged suffix `[min(vt, TO), vt)`. A `DELETE` removes
  the overlap version; an `UPDATE` replaces it with the assigned values while
  preserving the split period boundaries. Adjacent fragments with identical
  non-period data are coalesced back into one version.
- Period-column assignments (`vf`/`vt`) are rejected in
  `UPDATE ... FOR PORTION OF VALID_TIME`; period endpoints are managed by the
  operation. `FROM < TO` is required, literals use the period column type, and
  non-overlapping rows are unaffected.
- The statement is one atomic batch with constraint validation, index
  maintenance, system-time history (same sequence for all fragments),
  CDC events, RLS filters (`UPDATE` checks every fragment), row counts, and
  AFTER triggers (one UPDATE trigger per affected logical row with the updated
  middle version, or one DELETE trigger per affected row for portion deletes).
- Foreign keys are checked atomically for new fragments, and parent period
  replacement/deletion triggers referencing-table `RESTRICT`, `CASCADE`,
  `SET NULL` (on delete) and single-target `ON UPDATE CASCADE`/`SET NULL`
  actions in the same WAL batch, including recursive cascades. A split that
  keeps the referenced parent key present does not fire child actions.

## Limits (follow-ups)

- No managed hidden `_valid_from`/`_valid_to` columns or automatic
  `_system_from`/`_system_to` projection columns; system history is queryable
  via `AS OF`, `ALL`, and `BETWEEN` version streams instead.
- Plain `CURRENT` is deterministic open-ended filtering; explicit
  `FOR VALID_TIME AS OF CURRENT_TIMESTAMP` / `NOW` uses the deterministic
  engine clock (`sql_now_micros`).
- System-time SQL supports `AS OF`, `FOR SYSTEM_TIME AS OF`, `ALL`,
  `BETWEEN`, and `FOR ALL SYSTEM_TIME`; parameter placeholders and
  `FOR SYSTEM_TIME ONLY` forms are not implemented.
- `FOR SYSTEM_TIME BETWEEN`/`ALL` return stored Insert/Update images (no
  hidden period columns and no delete-tombstone rows).
- `AS OF` / `FOR VALID_TIME` are rejected on views and CTE names (`ParseError`);
  apply them to the base tables inside the view/CTE instead.
- Retention is sequence-window based; old point-in-time reads before the
  watermark return an error rather than approximate state. `FOR SYSTEM_TIME
  ALL` returns only retained versions.
- `ERASE` covers the live engine only (not backups/replicas/external sinks).
- History captures DML performed after a table enables system time (or after
  upgrading legacy tables); pre-existing rows have no earlier history records.
- Row-engine time-travel pushdown covers primary-key equality/`IN` point
  lookups and single-table analytical SQL routed to matching hybrid cold
  lakehouse snapshots (`AS OF <seq>` / `FOR SYSTEM_TIME AS OF <seq>` when a
  snapshot for that sequence and schema exists; otherwise row history). Joins,
  CTEs, timestamp bounds, and non-matching historical snapshots replay row
  history; lakehouse/sync tiers otherwise expose their own snapshot APIs.
- Valid-time tables with a non-primary-key `UNIQUE` column cannot split one
  stored version into multiple fragments that keep the same unique value;
  use a unique index over the logical entity key or model distinct entities
  explicitly.
