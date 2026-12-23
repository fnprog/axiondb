# axion-lakehouse

Std-only local object-store columnar lakehouse tier for AxionDB. No external dependencies:
it uses `axion-hal` for all environment I/O, `axion-columnar` for columnar batches/execution,
and `axion-schema` for typed values and order-preserving primary-key encoding.

## Supported APIs

- `ObjectStore` with `put`, `get`, `get_range`, `head`, `list`, `delete`, `put_if_absent`, and
  versioned conditional `cas`. Backends: `MemoryObjectStore`, `LocalObjectStore` (directory via
  `OsEnv`), and `EnvObjectStore<E>` (for `SimEnv` crash/fault simulation or `OsEnv`).
- `Lakehouse::create_table`, `append_rows`, `upsert_rows`, `delete_keys`, `add_column`.
- Branch/tag/time travel: `create_branch`, `create_tag`, `scan_rows`/`scan_batch`/`aggregate`
  over `TableRef::{Branch,Tag,Snapshot}`, `list_branches`, `list_tags`, `history`, `manifest_at`.
- Columnar query helpers: `scan_batch` applies `axion_columnar::FilterExpr` with projection;
  `aggregate` accepts `axion_columnar::AggFunc` slices and filter expressions.
- Storage layout: immutable `manifests/<id>.mf`, `data/<id>.seg`, `indexes/<id>.idx`; refs under
  `refs/heads/` and `refs/tags/`; CAS-allocated `next_id`. Commits retry manifest/branch CAS
  conflicts up to 64 times; orphaned immutable objects from lost races are harmless.

## Semantics and limitations

- Rows are merged in manifest segment order with last-write-wins for upserts; delete tombstones
  remove keys; `append_rows` rejects duplicate primary keys; scans return rows sorted by encoded
  primary key for deterministic ordering.
- Schema evolution supports additive columns with optional default; existing segments fill
  missing columns from the manifest column default (or `NULL`). Drop/rename/type change unsupported.
- Single-writer per table/branch practical CAS; `LocalObjectStore`/`EnvObjectStore` rely on
  `Environment` operations and are not multi-process locking stores.
- No Parquet/Arrow dependency: segments use a deterministic CRC32C-framed columnar byte format;
  Parquet export/metadata hooks are design-only (see `docs/lakehouse.md`).
