# AxionDB Architecture

## 1. Determinism & Scheduling Model

Standard Rust `async` backed by `tokio` or raw `io_uring` is non-deterministic by default: task poll ordering, timer wheel jitter, OS thread preemption, and I/O completion order vary across runs. Without controlling task scheduling, a bug triggered under load cannot be reliably replayed from a seed.

AxionDB adopts a **single-threaded, tick/event-driven state-machine kernel** (inspired by TigerBeetle and FoundationDB's Flow simulation):

- All core engine state transitions run deterministically without OS threads, wall-clock queries, or ambient entropy.
- Time, randomness, disk I/O, network messages, and delayed callbacks flow through `axion_hal::Environment` and `axion_hal::Scheduler`.
- In simulation (`SimEnv`), a single seed drives both `DeterministicRng` and `SimScheduler` (`BTreeMap<(VirtualTimestamp, u64), u64>`), guaranteeing bit-for-bit reproducible execution.
- In production, `OsEnv` supports a synchronous filesystem backend and a Linux `io_uring` backend (`OsIoBackend::IoUring`) behind the same HAL traits. `AsyncStorageFile` submissions identify buffers by `BufferId`; buffer ownership transfers to the backend until the matching completion is reaped via `poll_completion`. `SimEnv` deterministically simulates completions and rejects any `BufferId` reuse while an earlier operation is still in flight (`IoError::BufferInUse`), so DST catches buffer-ownership violations before production.

## 2. HAL Boundary (`axion-hal`)

`axion-hal` defines the strict boundary between pure deterministic logic and the outside world:

- `VirtualTimestamp(pub u64)`: Monotonic simulated or elapsed time in nanoseconds/ticks.
- `StorageFile`: Positional I/O (`read_at`, `write_at`, `sync_all`, `len`, `set_len`). Positional reads/writes avoid implicit shared cursor state.
- `AsyncStorageFile`: Asynchronous positional read/write/sync submissions returning `IoToken`s and reaping `IoCompletion`s. Buffers are named by `BufferId` and cannot be reused until their completion is reaped. `OsEnv` uses raw Linux `io_uring` syscalls for its prototype backend (read, write, fsync, ftruncate), with a shared ring across open files; `SimEnv` simulates the same contract deterministically. `submit_write_owned_at` moves an owned `Vec<u8>` into the asynchronous backend without copying and returns the same allocation in `IoCompletion::Write { data, .. }`, allowing caller buffer reuse; `submit_write_at(&[u8])` remains the copying convenience path. `OsIoBackend::IoUringDirect` additionally opens files with `O_DIRECT` (falling back to buffered I/O on filesystems that reject it) and performs aligned 4 KiB read-modify-write bounce-buffer I/O for arbitrary offsets/lengths; async buffer-ownership semantics remain enforced through a deterministic completion queue. `len` still uses file metadata.
- `Scheduler`: Schedules virtual timer events (`schedule_after`, `next_due`, `advance_to`) deterministically.
- `Network`: Message-passing abstraction (`send`, `recv`) with deterministic queue/fault injection hooks in `SimEnv`.
- `Environment`: Unifies file creation/opening, virtual clock, deterministic PRNG, scheduler, and network.

## 3. Write-Ahead Log Format (`axion-wal`)

A WAL file begins with an 8-byte little-endian header (`magic: 0x4158_5746` `"AXWF"`, `version: u32 = 1`). Every record after it is encoded with a fixed 20-byte little-endian header followed by `payload`:

```text
+---------------+---------------+---------------+---------------+-------------------+
| magic (4B)    | lsn (8B)      | len (4B)      | crc32c (4B)   | payload (len B)   |
| 0x4158574C    | u64 LE        | u32 LE        | u32 LE        | [u8; len]         |
+---------------+---------------+---------------+---------------+-------------------+
```

- `magic`: `0x4158_574C` (`"AXWL"`). Unsupported file header versions are rejected on open.
- `lsn`: Strictly contiguous 1-based log sequence number (`1, 2, 3, ...`).
- `len`: Byte length of `payload`.
- `crc32c`: Castagnoli CRC32C (`0x82F63B78`) computed over `[magic || lsn || len || payload]`.

### Recovery Semantics

On `Wal::open`:
1. Scan sequentially from offset `0`, expecting `lsn = 1, 2, ...`.
2. Stop scanning immediately if any of the following occurs:
   - Fewer than 20 bytes remain (partial header / torn write).
   - `magic != 0x4158574C`.
   - `lsn != expected_lsn`.
   - `offset + 20 + len > file_len` (truncated payload).
   - Computed CRC32C does not match `crc32c`.
3. Truncate the file back to `valid_offset` via `set_len(valid_offset)` and `sync_all()`, returning all valid records and `RecoveryStats`.

## 4. Storage Boundary (`axion-storage`)

`StorageEngine` is intentionally minimal and row/key-value oriented for OLTP workloads:

- `get(&self, key: &[u8]) -> IoResult<Option<Vec<u8>>>`
- `put(&mut self, key: &[u8], value: &[u8]) -> IoResult<()>`
- `delete(&mut self, key: &[u8]) -> IoResult<()>`
- `apply_batch(&mut self, batch: &WriteBatch) -> IoResult<()>`
- `scan(&self, start: &[u8], end: &[u8]) -> IoResult<Vec<(Vec<u8>, Vec<u8>)>>`
- `flush(&mut self) -> IoResult<()>`

Columnar / analytical integrations live behind the separate, optional `ColumnarExport` trait and the feature-gated `axion-arrow` edge crate so transactional engines never pay for or depend on analytical abstractions. `axion-arrow` is off by default and external crates only compile when a feature is enabled: `--features arrow` converts `ColumnBatch` / `ColumnarExport` data into Apache Arrow `RecordBatch`es, and `--features datafusion` snapshots an Axion table or `ColumnarExport` source into a DataFusion `MemTable`/`SessionContext` for external SQL execution.

`LsmStore<E: Environment>` is the default disk-spilling engine used by `TableEngine` / `axion serve`:

- **Memtable + WAL**: writes append to the CRC32C-framed WAL and update an in-memory `BTreeMap` memtable (tombstones included).
- **SSTables**: `checkpoint()` streams the merged live state into a sorted on-disk table with ~4 KiB data blocks, per-block CRC32C checksums, a Bloom filter, a serialized block index, and a versioned footer. The manifest (`AXLM` magic + version) records the active SSTable, WAL generation, checkpoint LSN, and next SST id, updated atomically via `.tmp` + `sync_all()` + rename.
- **Multi-level compaction & recovery**: each checkpoint flushes the memtable into a new SSTable (including tombstones so newer tables shadow older values/tables), rotates the WAL segment, and clears the memtable. The manifest (`AXLM` version 2) tracks the ordered active SSTable list (`oldest -> newest`); reads check memtable then SSTables newest-to-oldest, and scans merge oldest-to-newest plus memtable. When the active SSTable count exceeds the compaction threshold (default 4), a streaming k-way merge compacts all tables into one live-only table (dropping tombstones; if everything is tombstoned the active table list becomes empty). `LsmStore` tracks estimated memtable bytes; `TableEngine::open_owned` / `open_owned_with_threshold` owns the `Environment` and automatically flushes via checkpoint when the memtable reaches the threshold (default 4 MiB; `axion serve` uses this mode), without an explicit application checkpoint. `TableEngine::checkpoint_owned()` runs maintenance checkpoint/compaction using the owned environment, and `axion serve` spawns a background maintenance thread (configurable via `--maintenance-interval-ms`, default 1000 ms) that periodically checkpoints and triggers threshold compaction without waiting for client writes. `open()` verifies manifest/SST metadata, replays the active WAL, and removes unreferenced SST/temp files.

`RowStore<E: Environment>` remains the single-node transactional engine for MVCC, PITR, and replicated KV, with cold snapshot-backed storage:

- **Cold snapshot backing**: On `open()`, checkpoint spill, and snapshot install, checkpointed base values are served from an open snapshot file through an in-memory key→offset index (`ColdSnapshot`) rather than a full in-memory `BTreeMap` of values. In-memory version chains hold only post-checkpoint writes (puts/updates/tombstones); point reads and scans overlay versions on the cold baseline, and memory MVCC snapshots remain correct across checkpoints (if active snapshots prevent spilling, the old cold baseline is hydrated at its LSN before rotation). Reads still require in-memory keys/index metadata; PITR materializes its returned map by API design.

- **WAL mutation frames**: `0x01` (`Put`), `0x02` (`Delete`), and `0x03` (`Batch` — all-or-nothing multi-key mutations in one CRC32C-framed WAL record).
- **Checkpoints & WAL rotation**:
  - Snapshot (`{prefix}.snap.{lsn:016x}`) stores live key-value pairs with a 24-byte header (`magic: 0x4158534E`, `version`, `checkpoint_lsn`, `entry_count`) and trailing CRC32C.
  - Manifest (`{prefix}.manifest`, 28 bytes) records `(checkpoint_lsn, wal_generation)` with CRC32C.
  - `checkpoint()` syncs the active WAL, writes & syncs `.snap.tmp` -> atomic rename to `.snap`, writes & syncs `.manifest.tmp` -> atomic rename to `.manifest`, opens `{prefix}.wal.{new_gen}`, drops the old WAL handle, and removes old WAL/snapshot files. On `open()`, stale `{prefix}.*.tmp` files are cleaned up before loading the verified manifest/snapshot and replaying the active WAL segment from `checkpoint_lsn + 1`.
- **MVCC Snapshot Isolation**:
  - Each key stores an ascending version chain `(ts, Option<Vec<u8>>)` keyed by WAL `lsn`.
  - `SnapshotToken` (`begin_snapshot` / `release_snapshot`) pins `read_ts` in `active_snapshots`.
  - `Txn` (`begin_txn` / `commit_txn` / `abort_txn`) provides snapshot reads, read-your-own-writes, and optimistic **First-Committer-Wins** conflict detection (`TxnError::WriteConflict`).
  - `gc_versions()` reclaims superseded versions and tombstones strictly older than the oldest active snapshot watermark.

## 5. Deterministic Consensus (`axion-consensus`)

`axion-consensus` implements a single-threaded, tick-driven Raft state machine built directly over `axion-hal` and `axion-wal`:

- **Pure state-machine stepping**: `RaftNode::tick(env)` advances elections and leader heartbeats, while `RaftNode::step(env, from, msg)` processes `RequestVote`, `RequestVoteResp`, `AppendEntries`, and `AppendEntriesResp` and returns outbound `(NodeId, RaftMessage)` frames.
- **Durable persistence**:
  - Hard state (`{prefix}.raft_meta`, 24 bytes: `magic 0x4158524D`, `term`, `voted_for`, `crc32c`) is written atomically via `.tmp` + `sync_all()` + `rename_file()`.
  - Replicated log entries are stored in `Wal<E>` (`{prefix}.raft_wal`), with `lsn == index` and payload `[term: u64 LE][command bytes]`. Log conflicts truncate cleanly via `Wal::truncate_after(keep_lsn)`.
- **Commit rule**: Leaders advance `commit_index` only for entries from `self.current_term` replicated to a strict majority quorum (Raft §5.4.2).
- **Corrupted-log repair from peers**: `RaftNode::open` opens its WAL with corruption preservation (`Wal::open_from_preserve_corruption`). A CRC/magic/LSN failure marks the node `needs_log_repair` while leaving the invalid tail in place. Repairing nodes refuse elections, votes, proposals, and log compaction until a leader validates their surviving prefix and resends any missing suffix via `AppendEntries` (or replaces them with `InstallSnapshot`); only after that is the corrupted tail discarded (`discard_deferred_tail`) and normal participation resumes.
- **VOPR-style verification**: `run_cluster_liveness_simulation` permanently faults nodes outside the minimal core quorum and verifies forward commit progress; `ClusterSimReport` / `LivenessSimReport` report simulated ticks, elapsed wall time, and time-acceleration ratio. `ReplicatedKvNode::storage_image_bytes` provides deterministic byte-for-byte state-machine storage images, checked equal across caught-up replicas after chaos runs. Deterministic decoder fuzz tests cover WAL, row/schema codecs, snapshot, LSM manifest/SST, `.axcol`, and Raft messages.

## 6. Schema Catalog, Secondary Indexes & PGWire (`axion-schema`, `axion-pgwire`)

- **Key layout (`axion-schema`)**:
  - Catalog entries: `__cat:next_id`, `__cat:meta` (catalog format version, schema version, and schema fingerprint), and `__cat:tbl:<name>`.
  - Primary rows: `['r', table_id BE, 0x00, encoded_pk]` using self-delimiting order-preserving key encoding (`Int`, `Float`, `Bool`, `Text`, `Blob`, `Null`).
  - Unique secondary indexes: `['u', table_id BE, index_id BE, 0x00, encoded_col] -> encoded_pk`.
  - Non-unique secondary indexes: `['i', table_id BE, index_id BE, 0x00, encoded_col, encoded_pk] -> []`.
  - Every `INSERT`, `UPDATE`, `DELETE`, and `CREATE INDEX` backfill applies row + index mutations atomically in a single `RowStore::apply_batch`.
- **SQL Planner**: Cost-based access-path selection for single-table queries. Persists per-table row-count statistics in the catalog and compares estimated costs for `PrimaryKeyLookup`/`IndexScan` equality lookups, `PrimaryKeyRangeScan`/`IndexRangeScan` inequality ranges (order-preserving encoded key bounds with residual filtering), and `FullTableScan`, before applying residual filters, `ORDER BY`, `LIMIT`, and projection. Supports `INNER [JOIN]` and `LEFT [OUTER] JOIN` with `ON` multi-column equality conditions, table aliases (`AS` or bare), qualified (`alias.col` / `table.col`) and unambiguous unqualified column resolution across joined tables, and emits `ScanPlan::JoinScan`. Supports `IN`/`NOT IN`, scalar comparison, and `EXISTS`/`NOT EXISTS` subqueries in `WHERE` (including subqueries containing joins), both uncorrelated and correlated through qualified outer-column references and column-to-column comparisons, evaluated row-wise on the general SELECT path. Supports non-recursive `WITH name AS (SELECT ...)` CTEs (including chained CTEs referencing earlier ones, and CTE bodies/outer queries with joins/subqueries) materialized into local tables. Supports projection aliases (`AS`), multi-column `ORDER BY`, and window functions `ROW_NUMBER()`, `RANK()`, `COUNT(*)`/`COUNT(col)`, `SUM`/`MIN`/`MAX`/`AVG` `OVER (PARTITION BY ... ORDER BY ...)` with partition-wide aggregates or peer-inclusive running frames. 
- **PGWire v3 (`axion-pgwire`)**: Implements startup (`SSLRequest` -> `'N'`/`'S'`, `StartupMessage` v3.0, `AuthenticationOk`/SCRAM, `ParameterStatus`, `BackendKeyData`, `ReadyForQuery`), simple query `'Q'` (`RowDescription`, `DataRow`, `CommandComplete`, `ErrorResponse` with SQLSTATE codes), and extended query protocol (`Parse`/`Bind`/`Describe` statement+portal/`Execute`/`Close`/`Flush`/`Sync`) with `$n` placeholder substitution, text/binary parameter decoding for common scalar OIDs, portal cursors/`PortalSuspended`, error recovery until `Sync`, and RBAC checks on executed statements. `'X'` terminates, exposed via `axion serve`. `PgServer` routes queries through a single committer thread that drains pending client queries and flushes all writes with one WAL `sync_all()` (group commit).
- **Security (`PgServerConfig`)**: Opt-in SCRAM-SHA-256 authentication (RFC 5802/7677 SASL exchange with PBKDF2-HMAC-SHA256, constant-time proof verification, per-session random nonces/salts) and rustls TLS with PEM cert/key loading (`load_tls_config`), `require_tls`, and `PgClient::connect_tls`. Per-user roles (`PgRole::ReadOnly`, `ReadWrite`, `Admin`) are enforced on every SQL statement before execution: read-only users can only `SELECT`, read/write users can run DML but not DDL, and only admins can run `CREATE`/DDL (SQLSTATE `42501` on denial). Per-user row-level security policies (`PgServerConfig::with_row_policy(user, table, column, value)`) inject equality filters into selects/updates/deletes (including joins/subqueries/CTEs), reject inserts/updates whose new row violates the policy, and apply to both simple and extended query protocol executions. `PgServer` maintains a deterministic structured audit log (`PgServer::audit_log()`) recording sequence, user, role, SQL, outcome, and error detail for simple and extended executions (including RBAC/RLS denials), exportable as JSON Lines (`to_jsonl`) and atomically persistable via HAL (`persist_jsonl`). `PgServer::bind` / `serve_stream` keep the legacy unauthenticated plaintext behavior for compatibility; use `PgServer::bind_with_config` for SCRAM/TLS/RBAC. External security crates are confined to `axion-pgwire` by an explicit AGENT.md decision.
- **Structured metrics (`axion-metrics`)**: `Metrics` is a `std`-only thread-safe registry of labeled counters and gauges (`inc`, `set`, `get`, `snapshot`) with deterministic sorted JSON output (`to_json`, with escaping). `PgServer` owns a registry exposed via `PgServer::metrics()` and the group committer records `pgwire_queries_total`, `pgwire_query_errors_total`, `group_commit_batches_total`, `group_commit_batches_failed_total`, and `group_commit_jobs_total`. Supports Prometheus text exposition (`to_prometheus`), HAL-backed atomic JSON snapshot persistence (`persist_json`/`load_json`), and a dependency-free HTTP exporter (`spawn_metrics_http_server` serving `GET /metrics` as JSON and `GET /metrics/prometheus`).
- **Encryption at rest (`axion-crypto`)**: XChaCha20-Poly1305 authenticated envelopes (`AXCE` magic + version + 24-byte nonce + ciphertext+tag) for files and `RowStore` snapshot exports, plus `EncryptedEnv<E>`: a transparent `Environment`/`StorageFile` wrapper that block-encrypts every WAL, manifest, snapshot, and SSTable file behind 4 KiB XChaCha20-Poly1305 blocks. File headers (`AXEF` magic/version, per-file nonce, logical length, header tag) authenticate metadata; block nonces and AAD bind file nonce, magic/version, and block index. Nonces come deterministically from `Environment::random_u64()`. `Environment::list_files`/rename/remove and all storage engines work unchanged through the wrapper; tampering or wrong keys are rejected.

## 6.5 Horizontal Sharding (`axion-sharding`)

- **Deterministic router (`ShardRouter`)**: maps keys to shard groups using Castagnoli `CRC32C(key) % shard_count` and partitions `WriteBatch`es into deterministic per-shard batches. Point reads and scans route to the owning shard leader and fan-in scans merge sorted results.
- **Multi-Raft shard groups (`ShardedCluster`)**: each shard runs an independent `ReplicatedKvNode` Raft group with its own peer set and durable log/state machine; groups share a deterministic `SimNetwork`/tick driver, support per-replica crash/restart and link isolation, and verify convergence plus byte-for-byte storage image equality within each shard.
- **Cross-shard 2PC**: `KvCommand::TxnPrepare` stages writes under durable internal pending keys, `TxnCommit` atomically applies the staged batch plus completion marker in one RowStore frame, and `TxnAbort` discards prepared state. Each applied Raft entry writes exactly one state-machine WAL frame so `last_applied` stays aligned with `RowStore::latest_lsn` across recovery. `ShardedCluster::execute_transaction` coordinates prepare/commit across shard leaders and aborts prepared shards on prepare timeout.

## 7. Columnar Analytics & Schema Codegen (`axion-columnar`, `axion-codegen`)

- **Columnar Engine (`axion-columnar`)**:
  - `TableColumnarExport` pivots rows from `TableEngine` into Arrow-compatible contiguous buffers (`NullBitmap` LSB validity mask, `Int64`/`Float64`/`Bool` slices, and `Utf8`/`Binary` offset+data buffers).
  - Immutable `.axcol` segments store a 20-byte header (`magic: 0x4158434C`), per-column directory offsets (enabling `read_segment_projected` column pruning), contiguous column payloads, and a trailing CRC32C checksum.
  - `exec` provides vectorized predicate filtering (`filter_batch`) and aggregations (`Count`, `Sum`, `Min`, `Max`, `Avg`, `group_by_aggregate`).
- **Schema Codegen (`axion-codegen`)**:
  - `parse_schema` parses declarative `.axion` models (`@pk`, `@unique`, `@index`, nullable `?` types) and validates constraints.
  - `generate_rust` (and `axion compile <schema.axion>`) emits typed Rust structs (`to_values`, `from_values`) and a `GeneratedDb<E>` wrapper over `TableEngine<E>` with typed `insert_*`, `get_*`, `list_*`, `delete_*`, and `find_*_by_*` methods.

## 8. Client-Local-First & Sync (`axion-sync`)

`axion-sync` starts the local-first layer with deterministic authority and replica state machines over `axion-hal` and `RowStore`:

- **Identity and ordering**: `NodeId` is a 16-byte wire-stable id; `TxId = (TxTime HLC, NodeId)` with packed 46-bit physical milliseconds + 18-bit logical counter; the authority orders accepted commits by its own monotonically increasing `seq`.
- **Commit model**: `CommitUnit { tx_id, schema_version, patches }` carries one or more `RowPatch` authored cells plus an optional separate deletion-register bit. Clients persist the pending `CommitUnit` and HLC high-water in one local `WriteBatch` + sync before returning `Local` durability. Local reads overlay pending patches on confirmed authority row images in `TxId` order.
- **Authority merge**: `SyncAuthority` dedupes by `TxId` (identical payload returns the original accepted fate; conflicting payload is rejected as `ConflictingCommitUnit`). Accepted commits atomically update separate content and deletion layers, a derived current-row image, immutable history records, dedupe state, and `seq`. Baseline conflict resolution is per-column last-writer-wins in authority-acceptance order; a stale cell edit does not restore a deleted row.
- **Read/sync protocol (wire v5)**: versioned framed `SyncMessage`s (`Commit`, `Fate`, `Read`, `Rows`, `Settled`, `SetDesired`, `Subscribe`, `QueryRows`, `AccessLost`, `GetPolicies`, `Policies`) use a magic + version + tag canonical encoding. `Read { since }` returns self-contained row images with `Rows.through` and a `Settled` marker; commit acknowledgements send touched row images with `through: None` so they never advance the replica's read cursor past unrelated concurrent changes. Replicas ignore older row images/settlements and tolerate duplicate/reordered messages.
- **Query-driven sync**: `QueryShape` is table + schema version + equality filters (literal or named params), content-addressed to `ShapeId`; `Binding` is content-addressed to `BindingId`. Replicas persist desired query specs (`SetDesired`) and per-query cursors/memberships; `Subscribe` opens/resumes a query, `QueryRows` ships only matching rows (or a reset of the whole result), and `AccessLost` reports rows that left membership/deleted/revoked so unreferenced cached copies are evicted. Server-side per-client-group CVR rows store desired specs, cursors, and membership keys; mismatched `since` falls back to reset. Replicas evaluate query filters locally over confirmed rows plus pending offline writes.
- **Merge strategies**: the authority stores a durable per-column strategy registry: `Lww` default, `Counter`, `TextMerge`, and `SetUnion`. Counter writes carry additive deltas (`RowPatch::add_counter`), replicas overlay them optimistically, and the authority resolves them against the current content value in the commit's acceptance order, rejecting direct sets on counter columns, deltas on undeclared columns, non-integer bases, and overflow atomically. `TextMerge` performs an ordered, idempotent line merge preserving existing lines and appending unseen incoming lines; `SetUnion` canonicalizes newline-separated lines as a sorted deduplicated union. Both reject non-text values atomically. Schema-catalogue ownership of declarations remains a follow-up.
- **Query includes and aggregates**: `QueryShape` supports direct `includes` (`QueryInclude { table, local_column, remote_column }`) so authority subscriptions ship related rows matched on local value equality, and replicas evaluate local joins via `query_joined_rows`. Shapes may also declare an `AggregateSpec` (`Count`/`Sum`/`Min`/`Max`/`Avg`) evaluated locally over matching rows via `query_aggregate` (`Sum` preserves int vs float, `Min`/`Max` use typed comparison, `Avg` returns float). Shape IDs and wire encoding cover includes/aggregates.
- **Query coverage and eviction policy**: `QueryCoverage` reports desired/got/missing/orphaned query keys on both replica (`query_coverage`) and authority per group. `Replica::apply_eviction_policy(EvictionPolicy)` deterministically evicts got queries whose cursor trails confirmed `through` by more than `max_cursor_lag` and/or keeps at most `max_queries` (lowest cursors first), unsubscribing them and releasing unreferenced cached rows; it returns an `EvictionReport` with evicted query keys and membership count.
- **Shared client groups**: a `Replica` persists a `client_group` id (defaulting to its node id) via `client_group()`/`set_client_group`; outbound `SetDesired`/`Subscribe` and inbound `QueryRows`/`AccessLost` use that group id so multiple replicas can share authority CVR state, cursors, and memberships. Group membership survives crash/reopen.
- **Sync RLS policies**: `RlsPolicy` expresses per-table read/write equality filters whose operands may be literal values or named authenticated claims resolved against `Binding`. Policies are stored atomically on the authority under a monotonic version (`set_rls_policies`), verdicts are authority-only (`authorize_read`, `authorize_write`, `query_rows_authorized`, `commit_authorized`) with default deny and `PolicyDenied` rejection without seq consumption, and the complete policy set ships atomically via `SyncMessage::GetPolicies`/`Policies` over versioned wire encoding; replicas persist policies and ignore stale versions.
- **Schema catalogue and migration lenses**: `SchemaDef` is content-addressed (`version()` = FNV-1a over canonical schema bytes) and stored durably with per-column merge-strategy declarations, which `SyncAuthority::register_schema` loads into the strategy registry. Once any schema is registered, commits with unknown schema versions are durably parked and rejected with `UnknownSchema`; `parked_commits` exposes them and `admit_schema` registers the matching schema then replays parked commits. `MigrationLens` (renames/defaults) can be registered between known versions and applied at read time via `migrate_row`, `row_migrated`, and `rows_since_migrated` (including chained lens paths).
- **Serializable commits and retry storage**: `CommitUnit::read_proofs` carries optional `ReadProof::Row`/`ReadProof::Predicate` observations. Proof-carrying commits validate row version equalities, predicate result-set stability across history transitions since `through_seq`, and `RowPatch::base_seq` staleness against the current authority seq, rejecting conflicts atomically with `SerializationConflict` without consuming `seq`; legacy proof-less commits retain LWW behavior. Replicas persist rejected commits (and cascade later same-node proof-carrying pending commits) in durable rejected retry storage with `rejected_commits`/`retry_rejected`/`discard_rejected`.
- **C/WASM FFI bindings**: `axion-sync-ffi` is a std-only `cdylib`/`rlib` edge crate compiling for native and `wasm32-unknown-unknown`, exposing a C ABI over the wire codec and an in-memory deterministic authority handle (`axion_sync_wire_version`, `axion_sync_encode_get_policies`, `axion_sync_encode_read`, `axion_sync_decode_message_kind`, `axion_sync_authority_new/free/seq/handle_message` with batch framing and size-query return convention). With `--features napi` it exports a Node-API `napi_register_module_v1` wrapper (`wireVersion`, `encodeGetPolicies`, `encodeRead`, `decodeMessageKind`) that loads directly as a `.node` addon.
- **SSE transport**: `axion-sync-server` exposes `GET /sync/sse` (`text/event-stream`) with subscriber fan-out; every `/sync` or `/sync/chunked` reply batch is broadcast as `event: sync` with a hex-encoded batch payload for streaming clients.
- **WebSocket transport**: `axion-sync-server` exposes `GET /ws` with a std-only RFC6455 handshake (`Sec-WebSocket-Accept` via SHA-1/base64), masked client frame parsing (binary/text payloads carrying the same length-prefixed encoded `SyncMessage` batches as `POST /sync`), binary reply frames, ping/pong, close handling, and a 16 MiB payload cap.
- **Chunked poke framing**: `encode_chunked_pokes` splits any encoded sync message into deterministic `AXPK` chunk frames carrying message id, index/count, and total length; `ChunkAssembler` reassembles out-of-order/duplicate chunks, rejects conflicting metadata, exposes pending ids/count, and supports reconnect resets via `clear()`. `axion-sync-server` exposes `POST /sync/chunked` (length-prefixed batch of chunk frames, later 200 with reply frame batch or 202 while incomplete) using server-side assembler state.
- **Example web app & TypeScript client**: `crates/axion-sync-server` is a std-only edge HTTP adapter exposing `POST /sync` (length-prefixed batches of encoded `SyncMessage`s), `/health`, and static files over a persistent `SyncAuthority<OsEnv>`. `packages/axion-sync-client` implements the same v5 wire codec and replicas in TypeScript with localStorage/MemoryStorage persistence, desired query subscriptions, pending overlays, counter deltas, and `AccessLost` eviction. Reconnect/resume UX replays persisted pending commits and desired subscriptions on every sync; the browser example also resumes on `online`, visibility changes, and periodic sync ticks. `examples/sync-notes` uses the package with per-tab node identities, offline simulation, an active/archived query filter, counter likes, and a sync activity log; `packages/axion-sync-client/test/smoke.mjs` verifies Node↔Rust authority integration.
- **Recovery/DST**: authority WAL recovery preserves accepted history, `seq`, dedupe, strategy declarations, and CVR state; replica recovery preserves node identity, pending commits, HLC high-water, confirmed rows, cursors, desired/got sets, and query memberships. The `dst_sync` suite runs offline concurrent edits, column/counter conflicts, delete/restore, rejections, stale replay, query reset/delta/access-lost, crash recovery, and multi-seed lossy network convergence (`SimNetwork` drops/duplicates/reordering).

Deferred Phase 5 work (maintained IVM views, native/WASM/FFI/WebSocket bindings, shared multi-client groups, and Replicache-style mutator replay) is tracked in `GOAL.md` / `TODO.md`.
