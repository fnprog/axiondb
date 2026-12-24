# Storage Durability & Query Depth: Streaming MVCC Iterators and Range Deletes

## Streaming MVCC range iterators (`RowStore`)

`RowStore` now exposes lazy, deterministic range/prefix iterators that merge the
checkpointed cold snapshot baseline with post-checkpoint MVCC version chains:

- `iter_range(start, end)` / `iter_range_at(read_ts, start, end)`
- `iter_at(&SnapshotToken, start, end)`
- `iter_prefix(prefix)` / `iter_prefix_at(read_ts, prefix)`

`RowRangeIter` implements `Iterator<Item = IoResult<(Vec<u8>, Vec<u8>)>>` in
ascending key order and also offers `next_page(max_rows)` for explicit paged
consumption. Only the next cold value is read from disk when a key is yielded;
memory stays bounded to the iterator cursors and the current row (the cold
snapshot key->offset index remains in memory as before). Empty/reversed ranges
yield no rows, prefixes use half-open upper bounds, and empty prefixes cover all
keys.

Snapshot semantics match `get_at_ts` / `scan_at_ts`: versions with `ts <= read_ts`
are visible, tombstones suppress older values and cold-baseline rows, and the
cold baseline is visible only when `read_ts >= cold_lsn`. Existing eager
`scan` / `scan_at` / `get_at` APIs are unchanged.

## Atomic range deletes / range tombstones

`WriteBatch::delete_range(start, end)` adds `BatchOp::DeleteRange { start, end }`
(deleting half-open `[start, end)` in one atomic WAL frame). Within a batch,
operation order is preserved: a range delete shadows prior puts/deletes, and a
later put can resurrect a key deleted by an earlier range delete. Empty or
reversed ranges are no-ops.

RowStore/checkpoints and LSM behavior:

- `RowStore` materializes tombstones at the frame LSN for every currently live key
  in the range, including keys served from the cold checkpoint baseline. Old
  snapshots before the delete LSN still see the previous values; GC keeps
  tombstones and old versions while snapshots pin them. Checkpointed live maps
  omit deleted keys, while WAL replay (open, `read_only_at_lsn`, `open_at_lsn`)
  re-applies range deletes against the cold baseline, so PITR before/after the
  delete LSN and restart recovery are exact.
- `LsmStore` materializes per-key tombstones into the memtable at apply/replay
  time (against active SSTs plus memtable). They shadow older SST values, are
  flushed as tombstones, and are dropped by full compaction from the oldest
  active table. Transaction staging expands range deletes over the
  transaction-visible keys into staged deletes at statement time.
- Encoded snapshots/checkpoints keep the existing version-1 live key/value format:
  range-deleted keys are simply absent from the materialized live snapshot and
  the range delete itself is durable in the WAL until checkpointed.

## WAL compatibility

No WAL file-header or frame-format change is required (`WAL_FILE_VERSION = 1`).
Storage payloads add record tag `0x04` (`OP_DELETE_RANGE`: `start_len u32`,
`end_len u32`, `start`, `end`) inside `OP_BATCH` frames or as a standalone
mutation payload. Existing `OP_PUT`/`OP_DELETE`/`OP_BATCH` records with only old
tags remain readable by new code; old binaries will reject the new tag as an
unknown mutation op (as expected for a new record tag). The LSM manifest, SST
format, RowStore manifest, and snapshot version remain unchanged.

## Limitations / notes

- Range deletes materialize per-key tombstones in memory/LSM memtable when
  applied, so a delete over a very large cold baseline or SST range may hold
  affected keys temporarily during that operation; compaction still drops them
  normally.
- LSM transaction range deletes are expanded at statement-staging time; they do
  not add predicate/read-write conflict tracking for concurrent inserts into the
  deleted range (consistent with the existing SERIALIZABLE limitation).
- Iteration is forward-only (no reverse seek/cursor); `RowRangeIter` holds an
  immutable borrow of the `RowStore`, so mutations require dropping the iterator.
