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
- Segments use a deterministic CRC32C-framed columnar byte format. Parquet export/import and
  DataFusion SQL queries are provided by the sibling `axion-arrow` crate behind its off-by-default
  `parquet` and `datafusion` features, so this crate stays std-only by default.
- Remote object-store hook: `HttpObjectStore<T: HttpTransport>` maps the `ObjectStore` contract to
  HTTP verbs with conditional headers and a `RequestSigner` hook. The std-only `AwsSigV4Signer`
  implements SigV4 (SHA-256/HMAC-SHA256, canonical query/headers, service/region/session token,
  `x-amz-date`, `x-amz-content-sha256`). A deterministic `MockHttpTransport` runs in tests and
  backs the S3 multipart protocol; automatic/explicit multipart uploads (create/upload/complete/
  abort) handle large puts with deterministic part sizing, and idempotent operations retry
  transient 429/5xx/network failures with deterministic backoff honoring numeric `Retry-After`.
  Redirects re-sign every hop, reject HTTPS-to-HTTP downgrades, and reject cross-authority hops
  unless explicitly enabled. The optional `http-transport` feature adds HTTP/1.1
  `TcpHttpTransport` (`std::net`, chunked responses, bounded redirects, timeouts); `http-tls`
  adds optional rustls HTTPS with CA PEM/file or system-root loaders, SNI/hostname verification,
  optional client cert/key, and rejects certificate/hostname failures. Both features are off by
  default and live only in this edge crate.
