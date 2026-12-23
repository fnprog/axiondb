# Lakehouse Tier (`axion-lakehouse`)

`axion-lakehouse` is a std-only local object-store columnar lakehouse layer. It keeps table state
in immutable versioned manifests and append-only columnar segments, so branches, tags, and time
travel are cheap pointer/lineage operations over immutable objects.

## Object store contract

`ObjectStore` exposes `put`, `put_if_absent`, versioned `cas(key, expected, data)`, `get`,
`get_range`, `head`, `list(prefix)`, and `delete`. `MemoryObjectStore` is an in-memory sorted map;
`LocalObjectStore` stores objects in a directory through `axion-hal::OsEnv`; `EnvObjectStore`
wraps any `Environment`, including `SimEnv` for crash-ish deterministic tests (committed writes
are `sync_all`ed and survive `SimEnv::crash`).

Object payloads are wrapped with an 8-byte monotonic version header. Local/Env writes stage via a
`.tmp/` object, `sync_all`, then `rename_file` into place.

## Layout

```
tables/<table>/next_id              CAS-allocated id/epoch counter
tables/<table>/manifests/<id>.mf    immutable versioned manifest (+ parent lineage)
tables/<table>/data/<id>.seg        immutable CRC32C columnar append segment
tables/<table>/indexes/<id>.idx     immutable index-epoch key bounds metadata
tables/<table>/refs/heads/<branch>  mutable branch head (CAS updated)
tables/<table>/refs/tags/<tag>      immutable tag -> snapshot id
```

Manifest includes schema (`ColumnSpec`), primary key name, ordered segment refs (kind Insert /
Upsert / Delete, epoch, row count, min/max key), and index refs. Commit flow: load head manifest,
validate rows, allocate epoch id, write immutable data + index + manifest objects, then CAS the
branch ref to the new manifest id. CAS conflicts reload the head and retry (up to 64 attempts).

## Query and evolution

`scan_rows` merges segments in order: insert/upsert replaces by encoded primary key, delete removes
it; output is primary-key sorted. `scan_batch` builds a `ColumnBatch` and applies
`axion_columnar::FilterExpr` plus optional projection; `aggregate` runs `axion_columnar::AggFunc`
over the filtered batch. `add_column` extends manifest schema; older segments fill missing columns
with the column default or `NULL`.

## Limitations / design-only hooks

- No external Parquet/Arrow/DataFusion dependency is allowed in the kernel. A future `ParquetHook`
  can encode a manifest schema + segment batch to Parquet and register partition metadata in the
  index epoch; the current format is deterministic and self-describing instead.
- No compaction yet; each mutation appends a segment. Deleting all rows leaves tombstones in the
  segment log. Future compaction can rewrite old epochs into a new immutable epoch.
- No cross-process lock; single-writer CAS on branch refs is enforced against the store's current
  object version. Multi-writer deployment needs a store backend with atomic CAS.
