# Interactive SQL Transactions and Isolation Levels

AxionDB tracks one in-memory transaction context per session. The legacy
single-connection `TableEngine` API (`begin_transaction`, `commit_transaction`,
`rollback_transaction`, `savepoint`, `rollback_to_savepoint`,
`release_savepoint`, `in_transaction`, `transaction_aborted`,
`transaction_status`) operates on the default session `0`. PGWire assigns a
unique session id to every connection and routes simple, extended, and search
SQL through that session's context.

## Syntax

- `BEGIN [TRANSACTION | WORK] [ISOLATION LEVEL <level>]`
- `START TRANSACTION [ISOLATION LEVEL <level>]`
- `SET TRANSACTION ISOLATION LEVEL <level>` (before any query/write in the transaction)
- `SHOW TRANSACTION ISOLATION LEVEL`
- `SHOW TRANSACTION STATUS`
- `COMMIT [TRANSACTION | WORK]`
- `ROLLBACK [TRANSACTION | WORK]`
- `SAVEPOINT <name>`
- `ROLLBACK [TRANSACTION | WORK] TO [SAVEPOINT] <name>`
- `RELEASE [SAVEPOINT] <name>`

`<level>` is `READ COMMITTED` (default), `REPEATABLE READ`, or `SERIALIZABLE`.
`READ UNCOMMITTED` is accepted as an alias for `READ COMMITTED`.

## Semantics

- Writes, catalog/schema changes, secondary indexes, views, triggers, UDFs,
  search-index metadata, CDC events, history records, and stats are buffered in
  the session overlay. Read-your-own-writes works inside the transaction and no
  other session sees uncommitted state.
- `COMMIT` applies the whole overlay as one atomic WAL batch frame. Commit
  ordering is the serialized execution order of the engine/group committer.
  `ROLLBACK` discards the overlay. Uncommitted overlays are never flushed to
  the WAL and disappear on crash/reopen.
- Errors abort only the failing session (`25P02` until `ROLLBACK` or
  `ROLLBACK TO SAVEPOINT`). Other sessions and their savepoints are unaffected.
  Duplicate savepoint names resolve to the most recent one. `COMMIT` on an
  aborted transaction rolls back.
- **READ COMMITTED**: every statement reads the latest committed base state plus
  that session's overlay. Concurrent writers commit in serialized order with
  last-committer-wins behavior (no serialization error).
- **REPEATABLE READ**: the transaction reads a committed snapshot fixed when
  the transaction began (or when `SET TRANSACTION ISOLATION LEVEL` ran before
  work) plus its own overlay. At commit, first-committer-wins conflict detection
  checks whether any key written by the transaction was committed by another
  transaction after the snapshot; conflicts fail with SQLSTATE `40001` and
  abort the transaction.
- **SERIALIZABLE**: same snapshot read consistency and write-write conflict
  detection as `REPEATABLE READ`. Read-only/predicate conflict tracking is not
  implemented yet, so it currently provides repeatable-read snapshot isolation
  with first-committer-wins rather than full predicate SSI.
- Transaction-local history and CDC sequences are provisional inside an
  overlay and are rebased onto commit-ordered global sequence numbers at commit.
  Concurrent transactions therefore do not lose or collide CDC events/history
  records, and `AS OF`/CDC cursors observe commit order. Table row-count stats
  are recomputed from the committed base plus the transaction's row overlay at
  commit so concurrent non-overlapping writes on the same table do not lose
  count updates.
- `SAVEPOINT`/`ROLLBACK TO SAVEPOINT` restore the session overlay, index,
  catalog, history/CDC, and trigger state from that point; `RELEASE SAVEPOINT`
  drops that savepoint and all later ones.
- Backup rejects a backup while any session has an active transaction, matching
  the existing single-session guard; committed state remains backupable online.
- `TableEngine::run_in_session(session, ...)` and
  `execute_sql_for_session(session, sql, filters)` expose deterministic
  multi-session contexts for tests and embedders; `transaction_status_for(session)`
  returns `I`/`T`/`E` for that session.
