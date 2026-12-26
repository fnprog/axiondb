# TODO.md

## Phase 0 — Walking Skeleton
- [x] Initialize repository docs (`README.md`, `AGENT.md`, `GOAL.md`, `TODO.md`, `docs/`)
- [x] Configure Cargo workspace (`axion-hal`, `axion-wal`, `axion-storage`, `axion-cli`)
- [x] Implement `axion-hal`: Castagnoli CRC32C, `DeterministicRng`, HAL traits, `SimEnv` fault injector, `OsEnv`
- [x] Implement `axion-wal`: 20-byte CRC32C WAL framing, torn-tail recovery, and `run_wal_crash_simulation`
- [x] Add DST integration suite (`100k` crash recovery, multi-seed matrix, continuous WAL, bit-flip detection, `OsEnv` roundtrip)
- [x] Implement `axion-storage`: `StorageEngine`, decoupled `ColumnarExport`, and `RowStore<E>` with DST verification
- [x] Implement `axion-cli`: `axion sim --seed <u64> --cycles <usize>`
- [x] Run `cargo test --workspace` and `cargo run -p axion-cli -- sim --cycles 100000 --seed 42`

## Phase 1 — Durable Single-Node Storage
- [x] Checkpoint / snapshot creation and safe WAL segment rotation
- [x] Atomic multi-key `WriteBatch` (single atomic WAL frame)
- [x] MVCC snapshot isolation (`SnapshotToken`, `Txn` First-Committer-Wins, `gc_versions`)
- [x] Corruption & orphan `.tmp` hardening tests + `OsEnv` benchmarks (`axion bench`)
- [x] Linux `io_uring` backend prototype behind `Environment` (`OsIoBackend::IoUring`, shared ring, async buffer-ownership enforcement in `SimEnv`)

## Phase 2 — Deterministic Replication
- [x] Implement `SimNetwork` partition, delay, duplicate, and asymmetric fault modes in `axion-hal`
- [x] Build single-threaded durable Raft state machine (`axion-consensus`) driven by `Environment` + `Wal`
- [x] Multi-node DST harness (`dst_raft.rs` + `axion cluster-sim`) verifying safety & committed durability under partitions and crashes

## Phase 2.5 — Replicated Storage & PITR
- [x] Point-in-Time Recovery (`read_only_at_lsn`, `open_at_lsn`) and snapshot byte transfer in `axion-storage`
- [x] Raft log compaction (`compact_log`) and `InstallSnapshot` RPC in `axion-consensus`
- [x] Replicated KV state machine (`axion-db`) verified with lagging-follower `InstallSnapshot` and 5-node chaos DST

## Phase 3 — Schema, Indexes, Wire Protocol & Modular Extensions
- [x] Durable schema catalog, typed rows, constraints (PK, UNIQUE, NOT NULL), and atomic secondary indexes (`axion-schema`)
- [x] SQL parser, index-aware planner, and executor (`CREATE TABLE`, `CREATE [UNIQUE] INDEX`, `INSERT`, `SELECT`, `UPDATE`, `DELETE`)
- [x] PostgreSQL Wire Protocol v3 server (`axion-pgwire` + `axion serve`)
- [x] Arrow-layout columnar buffers, `.axcol` segments, projection pushdown, and vectorized aggregations (`axion-columnar`)
- [x] Declarative `.axion` schema DSL and typed Rust database codegen (`axion-codegen` + `axion compile`)

## Phase 4 — Production Hardening & Scale
- [x] Feature-gated external Apache Arrow / DataFusion bridge crate (`axion-arrow`; off-by-default `arrow` and `datafusion` features, kernel remains `std`-only)
- [x] Horizontal sharding (`axion-sharding`: deterministic router, multi-Raft shard groups, fault-injection DST, durable cross-shard 2PC commit/abort)
- [x] Sharded SQL router (`axion-sharding::SqlShardCluster`: PK INSERT/SELECT/UPDATE/DELETE routing, broadcast DDL, scatter/gather SELECT/ORDER/LIMIT/OFFSET/DISTINCT and mergeable GROUP BY/global aggregates with single-engine parity, shard-local txns, durable prepare/commit/abort 2PC intents with marker-idempotent crash recovery/SimEnv fault tests, prepared-txn conflict lock; wave 6 adds generic `Environment`/disk dirs, physical online SQL row resharding for Split/Move/Merge via shadow snapshot copy + dual writes + cutover/cleanup with crash-resumable state and single-engine parity, quorum-replicated coordinator journal with replica failover/idempotent recovery/quorum-loss fail-closed tests, `axion` feature `cluster` + `ShardedSqlServer` + `axion serve --profile cluster` `cluster_*` SQL HTTP frontend with auth/read-only/limits/SIGTERM drain; wave 7 adds std-TCP Raft metadata/coordinator control plane (`axion-sharding::control` over `axion-consensus::RaftNode`/`OsEnv`: membership metadata, routing table, 2PC intents/decisions/high-water, persisted log/snapshot, quorum writes, barrier reads, election/failover, redirect client, quorum-loss fail-closed, `axion cluster status --json`), PGWire sharded frontend reusing `axion-pgwire::PgBackendServer` (SCRAM/TLS/RBAC/simple+extended/params, buffered explicit txns/2PC, SQLSTATE mapping, read-only/RLS fail-closed, `cluster_pg_addr`), and bounded synchronous shard replication (`TcpShardReplicator`/`ShardReplicaServer`, WAL frame replication + snapshot catch-up + majority ACK, `cluster_shard_replicas` + `axion cluster replica`, manual promotion); limits in `docs/facade.md`/`docs/adaptive-plan.md` — SQL subset, staging tables columns-only, single reshard in flight, fixed control-plane voters/no control TLS, PGWire no savepoints/DDL-in-txn/MVCC/replica reads, shard replication manual promotion/next-mutation catch-up/fail-closed local mutation not rolled back)
- [x] Property graph wave 6 (`axion-graph` deterministic bounded SQL/PGQ engine: OPTIONAL MATCH/WITH/UNION [ALL]/OFFSET/comments/quoted identifiers/scalar expressions/functions/aggregates with implicit grouping/variable-length cycle-safe simple paths capped at 16, `CREATE`/`DELETE`/`SET` node+edge mutations with validation, `BEGIN`/`COMMIT`/`ROLLBACK`/savepoints atomic to graph state, prepared/normalized plans + planner hints; facade auto-persisted `graph.snap`; PGWire + SQL HTTP graph routing with `/graph/query`, `GraphSqlService`/`GraphSidecar`, auth/RBAC/read-only/RLS fail-closed checks, CLI `graph query|exec|plan` and `serve --profile server,graph`; still not full Cypher/PGQ and no graph WAL/HA replication — see `docs/graph.md`)
- [x] SCRAM-SHA-256 authentication and rustls TLS in `axion-pgwire` (opt-in `PgServerConfig`; legacy default remains compatible)
- [x] RBAC roles in `axion-pgwire` (`ReadOnly`, `ReadWrite`, `Admin` with SQLSTATE `42501` enforcement)
- [x] XChaCha20-Poly1305 encryption at rest (`axion-crypto`: files/snapshots + transparent `EncryptedEnv` block encryption for WAL/SST/storage files, deterministic Environment nonces, tamper/wrong-key tests)
- [x] Structured metrics (`axion-metrics` deterministic labeled counters/gauges + sorted JSON; PGWire/group-committer instrumentation via `PgServer::metrics()`; Prometheus exposition, JSON snapshot persistence, and HTTP exporter)
- [x] Multi-level LSM SSTables with tombstone shadowing, ordered manifest, threshold-triggered streaming k-way compaction, and automatic memtable flushing via owned `TableEngine` (`axion serve` default)
- [x] Cold snapshot-backed `RowStore` MVCC/PITR reads (spilled snapshot file index, version overlay, active-snapshot hydration fallback)
- [x] Linux `O_DIRECT` backend (`OsIoBackend::IoUringDirect` with aligned bounce I/O and buffered fallback)
- [x] Background maintenance compactor/checkpoint scheduler in `axion serve` (`--maintenance-interval-ms`, owned `TableEngine::checkpoint_owned`)
- [x] Zero-copy owned async write buffers (`submit_write_owned_at` moves allocation into ring, completion returns the same buffer)
- [x] Basic SQL `INNER`/`LEFT` equi-`JOIN`s with table aliases, qualified/unqualified column resolution, `WHERE`/`ORDER BY`/`LIMIT`, and `ScanPlan::JoinScan`
- [x] PGWire Extended Query Protocol (`Parse`/`Bind`/`Describe`/`Execute`/`Close`/`Flush`/`Sync`, `$n` parameters text/binary, portal suspension, RBAC checks)
- [x] Uncorrelated SQL `IN`/scalar/`EXISTS` subqueries in `WHERE` (including joins inside subqueries)
- [x] Non-recursive SQL `WITH` CTEs (single, chained, and joined)
- [x] Correlated SQL subqueries and column-to-column `WHERE` comparisons
- [x] Row-level security policies (`PgServerConfig::with_row_policy`, enforced on SELECT/UPDATE/DELETE joins/subqueries and INSERT/UPDATE validation)
- [x] Structured PGWire audit logs (`AuditLog` JSON Lines, success/error detail, simple+extended execution, HAL persistence)
- [x] SQL window functions (`ROW_NUMBER`, `RANK`, `COUNT`, `SUM`, `MIN`, `MAX`, `AVG` with `PARTITION BY`/`ORDER BY` frames), projection aliases, and multi-column `ORDER BY`
- [x] Cost-based SQL planner with persisted per-table row stats, primary-key/secondary-index range scans, and cost comparison against full scans
- [x] VOPR-style liveness mode (permanent faults outside core quorum), byte-for-byte replicated storage image equality, and measured time-acceleration metrics
- [x] Kani proofs for CRC32C streaming/empty, integer key encoding order/self-delimiting length, and HLC `TxTime::next_after` monotonicity
- [x] Deterministic decoder fuzzing (WAL, row/schema, snapshot, LSM manifest/SST, `.axcol`, Raft messages) and expanded production invariant asserts

## Phase 5 — Client-Local-First & Sync
- [x] `axion-sync` foundation (`SyncAuthority`, `Replica`, versioned `SyncMessage` codec):
  - [x] Immutable row-image history, per-column LWW, separate content/deletion layers, `RowKey`/`RowPatch`/`CommitUnit`/`Fate`/`DurabilityTier`
  - [x] Replica local commits persisted before `Local` ack; pending overlay reads; HLC `TxId` with persisted high-water; node identity mismatch fails closed
  - [x] Authority `seq` ordering, atomic `WriteBatch` + sync, `TxId` dedupe (idempotent replay / conflicting-payload rejection), malformed rejection
  - [x] `Read`/`Rows`/`Settled` resumable snapshot-row sync with stale-row/settlement monotonicity and no cursor advance from commit replies
  - [x] Crash/restart recovery and DST tests: offline concurrent edits, delete-vs-stale-edit, multi-seed lossy networks, wire fixture-style codec fuzz
- [x] Query-driven sync foundation:
  - [x] Content-addressed `ShapeId`/`BindingId`/`QueryKey` with equality filters, params, schema version, and canonical hashing
  - [x] Persisted desired/got query sets, per-client-group CVR cursors/memberships on authority, per-query cursors/memberships/cache eviction on replica
  - [x] `SetDesired`/`Subscribe`/`QueryRows`/`AccessLost` protocol, incremental delta delivery, reset fallback on unknown/stale cursor, stale response ignoring
  - [x] Local query evaluation over confirmed rows plus pending offline writes; crash recovery and multi-seed lossy-network DST
- [x] Query sync includes and aggregates (direct includes shipping + local joined evaluation, local Count/Sum/Min/Max/Avg aggregates)
- [x] Query sync multi-client groups (shared durable `client_group` id across replicas)
- [x] Query sync shape coverage (`query_coverage`) and TTL/eviction policy (`apply_eviction_policy`, `EvictionPolicy`/`EvictionReport`)
- [x] Counter merge strategy: durable per-column strategy registry, additive client deltas, authority summing/overflow rejection, optimistic local overlay, crash persistence, and tests
- [x] Opt-in text-merge and set-union merge strategies (durable per-column strategies with deterministic line merges)
- [x] Move strategy declarations into schema catalogue
- [x] Serializable transactions: row/predicate read proofs, base conflict validation, dependent rejection cascade, rejected retry storage
- [x] RLS policies as query shapes bound to authenticated claims; authority-only verdicts; default deny; policy-atomic shipping
- [x] Schema catalogue: content-addressed versions, read-time migration lenses, unknown-schema commit parking
- [x] Edge/example slice:
  - [x] `axion-sync-server`: std-only HTTP sync authority adapter (`POST /sync` framed message batches, `/health`, static serving, persisted authority via `OsEnv`)
  - [x] `packages/axion-sync-client`: TypeScript local-first client package (v5 wire codec, localStorage/MemoryStorage persistence, pending overlays, query subscriptions, `AccessLost` eviction, counter deltas, event/change subscriptions, Node smoke test)
  - [x] `examples/sync-notes`: browser web app using the TS client with per-tab node identity, offline simulation, live query filter, archive eviction, counter likes, and sync activity log
- [x] Chunked poke framing (`encode_chunked_pokes`/`ChunkAssembler`, server `/sync/chunked` streaming endpoint)
- [x] Shared multi-client groups (sync `client_group`, see above)
- [x] WebSocket streaming transport (`GET /ws` std-only RFC6455 handshake and framed sync batches)
- [x] C/WASM-compatible FFI binding crate (`axion-sync-ffi`, builds native + `wasm32-unknown-unknown`)
- [x] SSE streaming transport (`GET /sync/sse`) and reconnect/resume UX (persisted replay + online/visibility/periodic browser sync)
- [x] Node-API (NAPI) binding wrapper (`--features napi` in `axion-sync-ffi`)
- [x] Sync DST expansion: differential local-vs-authority query oracle, resync-equals-fresh, byte-pinned wire corpus, mutation/crash matrix around ack points

- [x] Client-group GC (`active_groups`/`gc_group`/`gc_inactive_groups`) and replica cache diagnostics/pruning (`cache_stats`/`prune_unreferenced_query_cache`)
- [x] Sync historical branch views / time travel (`row_as_of`, `branch_view`) and large-value chunked poke roundtrip

- [x] More real-world example apps (`expense-ledger`, `helpdesk-pgwire`, `field-service-sync`, `warehouse-inventory`) covering SQL analytics, PGWire security/RBAC/RLS/audit, offline E2EE sync, and sharded 2PC failover

### Deferred Initially (Skip for Early Phase 5)
- [ ] (deferred) Arbitrary client mutator replay on authority / mutator-code rebase — use declarative `CommitUnit` patches instead
- [x] Maintained materialized views with atomic commit-time increment maintenance (`create_maintained_view`/`drop_maintained_view`/`maintained_views`/`maintained_view_keys`/`maintained_view_rows`; `Subscribe` uses maintained membership)
- [x] Server-side maintained join/include membership and aggregate projections updated atomically with commits (`maintained_view_aggregate`)
- [x] Base-aware three-way text-merge heuristic for `TextMerge` patches carrying `base_seq`
- [x] Field-level E2EE (`axion-sync-e2ee`: client-side XChaCha20-Poly1305 cell envelopes, metadata queries, tamper/wrong-key/AAD checks)
- [x] Multi-authority table sharding (`axion-sync-sharded`: deterministic table routing, cross-shard commit/include rejection, fan-in reads, metadata/policy/strategy fan-out, crash persistence)
- [x] Cross-shard sync transactions via durable two-phase prepare/commit with idempotent crash resumption
- [x] Native HTTP relay tier (`axion-sync-relay`: forwards sync/chunked/health with CORS and upstream error mapping)
- [x] Server-blind E2EE equality querying via deterministic keyed blind-index cells
- [x] Client-side encrypted range/order/aggregate E2EE evaluation (`evaluate_local_query`) after metadata-filtered shipping
- [x] Server-side homomorphic encrypted Sum aggregates via Paillier (`PaillierKeypair` / `homomorphic_sum_encrypted`)
- [ ] (deferred) Order-preserving encrypted querying (intentionally not added: leaks ordering; range/order stays client-side) and arbitrary client mutator replay (explicit design non-goal)

## Phase 6 — Optional Search & Reference-Driven Extensions
See `TOGET.md` for reference comparisons and prioritized roadmaps (Qdrant, Meilisearch, LanceDB, QuestDB, XTDB, CockroachDB, turbopuffer, etc.).
- [x] Optional deterministic search module (`axion-search`): tokenizer + BM25 inverted index, exact and centroid/IVF vector search with binary residual prefilter + rerank, metadata filters, hybrid RRF/weighted fusion, checksummed HAL snapshots
- [x] SQL `LIKE`/`ILIKE`/`NOT LIKE`/`NOT ILIKE` predicates with `%`/`_` wildcards and backslash escapes across scans, joins, CTEs, subqueries, UPDATE, and DELETE
- [x] SQL `GROUP BY` and aggregate SELECT items (`COUNT`, `SUM`, `MIN`, `MAX`, `AVG`) with aliases, ordering, `LIMIT`, joins/CTEs/subqueries, and empty-input semantics
- [x] SQL `HAVING` filters over aggregate comparisons/`IS [NOT] NULL`, grouped columns, and LIKE/ILIKE predicates
- [x] SQL `SELECT DISTINCT` and `LIMIT`/`OFFSET` pagination across scan, join, grouped, window, CTE, and subquery paths
- [x] SQL set operations (`UNION`/`UNION ALL`, `INTERSECT`/`INTERSECT ALL`, `EXCEPT`/`EXCEPT ALL`) with precedence, compatibility checks, ordering/pagination, CTE/subquery support, and multiset ALL semantics
- [x] Persisted SQL views (`CREATE [OR REPLACE] VIEW`, `IF NOT EXISTS`, `DROP VIEW [IF EXISTS]`, nested views, joins/CTEs/set-operation bodies, cycle protection, WAL reopen persistence)
- [x] SQL `INSERT ... SELECT`/`WITH` sources, `ALTER TABLE ... ADD [COLUMN]` nullable schema evolution, and `TRUNCATE [TABLE]`
- [x] SQL alias-based `ORDER BY` for projection/window/grouped outputs and deterministic hash-index join execution
- [x] `DROP TABLE [IF EXISTS]` with row/index/stats/catalog cleanup, schema version bump, and recreate support
- [x] SQL `CHECK` constraints (column/table-level, schema v2 encoding with v1 decode, insert/update enforcement, SQLSTATE 23514)
- [x] SQL single-column foreign keys (inline/table-level `REFERENCES`, PK/UNIQUE parent validation, child write validation, parent delete/update/truncate/drop restrictions, schema v3 with v1/v2 decode, SQLSTATE 23503)
- [x] SQL `IN (literal list)` / `NOT IN` and `BETWEEN` / `NOT BETWEEN` predicates with SQL NULL semantics across scans/joins/CTEs/UPDATE/DELETE
- [x] `DROP INDEX [IF EXISTS] name [ON table]` removing index entries and catalog definitions
- [x] SQL scalar projection functions (`LOWER`, `UPPER`, `LENGTH`, `ABS`, `ROUND`, `COALESCE`) with nested calls, aliases, nulls, grouped columns, and validation
- [x] Scalar functions in `WHERE` predicates (scans/joins/CTEs/UPDATE/DELETE) with type/arity validation
- [x] `ALTER TABLE ... ADD [CONSTRAINT] CHECK (...) / FOREIGN KEY (...) REFERENCES ...` with existing-row validation and persistence
- [x] `ALTER TABLE ... RENAME [COLUMN] old TO new` updating schema, checks, and referencing foreign-key metadata
- [x] SQL boolean predicate trees (`AND`/`OR`/`NOT`, parentheses, precedence, three-valued NULL logic) across scans/joins/CTEs/DML
- [x] SQL foreign-key `ON DELETE CASCADE` (recursive) and `ON DELETE SET NULL` actions with nullable-column validation
- [x] SQL `IS [NOT] TRUE`/`FALSE` predicates and `SHOW VIEWS` / `SHOW INDEXES [FROM table]` introspection
- [x] `ALTER TABLE ... DROP [COLUMN]` with row rewrite, dependent-index removal, PK/index adjustment, and constraint-reference rejection
- [x] SQL `INSERT ... ON CONFLICT DO NOTHING` / `ON CONFLICT (pk|unique) DO UPDATE SET` upserts with RLS/constraint validation
- [x] SQL `EXPLAIN <query>` plan output and `LIMIT ALL` pagination modifier
- [x] Column `DEFAULT` values (CREATE TABLE, INSERT omitted columns, INSERT SELECT, ALTER ADD COLUMN DEFAULT/NOT NULL DEFAULT, schema v4 with v1-v3 decode)
- [x] SQL positional `ORDER BY 1..n` ordinals across projection/window/grouped/DISTINCT/join paths
- [x] SQL `GROUP BY` projection aliases and positional ordinals
- [x] SQL string scalar functions (`CONCAT`, `SUBSTR`, `TRIM`, `LTRIM`, `RTRIM`) in projections and predicates
- [x] SQL scalar expressions in `ORDER BY`/`GROUP BY`, `HAVING` projection/aggregate aliases, and non-executing `EXPLAIN` plans for `INSERT`/`UPDATE`/`DELETE`
- [x] SQL `DATE`/`TIMESTAMP` temporal column types with deterministic parsing/formatting, ordering, codecs, PGWire OIDs, columnar/Arrow mapping, sync/search/E2EE wire support, defaults/constraints, and reopen persistence
- [x] Composite `UNIQUE (cols...)` constraints and multi-column `FOREIGN KEY (...) REFERENCES parent(...)` enforcement (RESTRICT/CASCADE/SET NULL, NULL-skip semantics, DDL/drop/truncate, persistence)
- [x] SQL foreign-key `ON UPDATE` actions (`RESTRICT`/`NO ACTION`/`CASCADE`/`SET NULL`) with recursive planned updates, generated-column and composite-FK integration
- [x] Catalog-persisted SQL AFTER row triggers (`CREATE [OR REPLACE] TRIGGER [IF NOT EXISTS]`, `DROP TRIGGER`, `SHOW TRIGGERS`, `:NEW`/`:OLD` substitution, RLS propagation, deterministic order, recursion guard) and direct-engine DML firing
- [x] Catalog-persisted SQL scalar UDFs (`CREATE/DROP FUNCTION`, `SHOW FUNCTIONS`, `$n`/named parameters, recursion guard, type/arity validation) and stored generated columns (`GENERATED ALWAYS AS (...) STORED`) with SQL write rejection and ALTER support
- [x] Unified schema encoding v12 (v1-v11 decode + legacy fingerprint compatibility across composite/FK/generated/default/check/valid-time/collation layouts)
- [x] SQL `UPDATE ... SET col = <expression>` with column references/arithmetic/`CASE`/`CAST`/scalar functions/scalar subqueries, preserving CHECK/FK/generated columns/triggers/RLS/history/CDC/indexes and transactions
- [x] SQL aggregate expressions (`SUM(x)+1`, `COUNT(*)*2`, `COALESCE(SUM(x),0)`, CAST/CASE/scalar functions and CASE inside aggregate arguments) across SELECT/HAVING/ORDER BY, GROUP BY, joins, aliases, and LIMIT/OFFSET
- [x] SQL scalar subqueries in SELECT projection and `UPDATE ... SET` (uncorrelated/correlated, zero-row NULL and multi-row/multi-column error semantics, CTE/RLS contexts)
- [x] Self-referential foreign keys (own PK/UNIQUE validation, batch/self-cycle inserts, `ON DELETE`/`ON UPDATE` actions with cycle guards, `ALTER TABLE ADD FOREIGN KEY`, `TRUNCATE`/`DROP TABLE`, persistence)
- [x] SQL `COUNT(DISTINCT expr[, ...])` (NULL-skipping, grouped/global/simple, joins/CTEs/HAVING/ORDER BY/expression aggregates and optimizer equivalence)
- [x] SQL `INSERT ... ON CONFLICT DO UPDATE SET <expression>` with `excluded.<col>`, unqualified target-row and table-qualified references, arithmetic/scalar/CAST/CASE/COALESCE expressions (expressions see the pre-update target row and inserted row; preserves constraints/RLS/triggers/history/CDC/indexes/transactions)
- [x] SQL expression `COLLATE NOCASE` / `COLLATE BINARY` for ASCII case-insensitive comparisons, `IN`/`BETWEEN`, `ORDER BY`, `GROUP BY`, `DISTINCT`, and `COUNT(DISTINCT)`; column/index DDL collation and non-ASCII locale collation remain unsupported and fail closed
- [x] Column/index DDL `COLLATE BINARY`/`NOCASE`/`UNICODE_NOCASE` (`CREATE TABLE`, `CREATE [UNIQUE] INDEX`, `ALTER TABLE ADD COLUMN`) persisted in schema v12 (v1-v11 decode compatibility), enforced in PK/UNIQUE/FK equality, index storage/lookups, ORDER BY/GROUP BY/DISTINCT/joins/windows/MIN/MAX, `IN`/`BETWEEN`, DML predicates, CHECK/generated/triggers/views/stats/CDChistory/backup/hybrid row fallback, with deterministic std-only Unicode `UNICODE_NOCASE` and fail-closed locale collations; supersedes the expression-only DDL limitation (see `docs/bug-hunt.md`)
- [x] SQL conformance/differential oracle suite and fault-injected SimEnv SQL recovery DST tests
- [x] Cascades-style optimizer framework (`optimizer.rs`: memo/groups/rules/cost) with 3VL constant folding, predicate normalization/pushdown, join reordering, projection-pruning report, `EmptyResult`, `EXPLAIN VERBOSE`, and optimized-vs-disabled execution helper
- [x] Persisted column statistics (`ANALYZE`, `SHOW STATS`, nulls/NDV/min/max/histograms/MCV/width) with WAL persistence, DDL/DML invalidation, and stats-aware planner selectivity/index costs
- [x] Join strategy selection (`IndexJoinScan`/`NestedLoopJoinScan`/`JoinScan`) and single-pass deterministic hash aggregation execution
- [x] Vectorized columnar execution (`axion-columnar`: 64-bit selection bitmaps, 3VL filters, scalar expression/projection engine, multi-key sort/top-K, typed hash aggregation/equi-join, `vcol_bench`)
- [x] Deterministic parallel execution edge crate (`axion-parallel`: bounded scoped-thread work splitting, ordered row/columnar ops, hash/index join probes, top-K, Environment row table, `axion-parallel-bench`)
- [x] Deterministic TPC-H-style SQL benchmark harness (`axion-tpch-bench`: scalable schema/data generation, checksums, adapted analytical queries, CLI + tests)
- [x] SQL/CLI/HTTP search integration (`CREATE/DROP SEARCH INDEX`, `SHOW SEARCH INDEXES`, `SEARCH [QUERY]` TEXT/VECTOR/FILTER/HYBRID/LIMIT, `SEARCH REFRESH`; PGWire adapter + RBAC/RLS; `axion search` CLI; sync-server `/search/*` HTTP endpoints; persisted stats + refresh tests)
- [x] Advanced `axion-search` indexes: deterministic HNSW graph index with quantization/incremental updates/persistence, bitset filter index + filter/search planner, phrase/prefix/trigram BM25 boosts, snapshot v2/v1 compatibility, search benchmark
- [x] Durable system-time bitemporal history + SQL `SELECT ... FROM table AS OF <seq>` (row history records/sequence in WAL batch, joins/aggregates/CTEs/RLS, `row_history`/`scan_table_as_of`, `docs/bitemporal.md`) and valid-time columns/queries (`WITH VALID TIME (vf, vt)`, `FOR VALID_TIME CURRENT|ALL|AS OF`, bitemporal composition, schema v8 decode compatibility); follow-up implemented: opt-in per-table `WITH SYSTEM_TIME [RETENTION n]`, schema v13, per-key point-history index (`row_history`, `get_by_pk_as_of`), commit timestamps + `AS OF TIMESTAMP` / `FOR SYSTEM_TIME AS OF`, retention with per-key baseline/watermark, `ERASE FROM ...` clearing live history/CDC, non-temporal tables pay zero history cost, `FOR SYSTEM_TIME ALL/BETWEEN`, atomic `UPDATE/DELETE ... FOR PORTION OF VALID_TIME` split/coalesce DML with FK checks/actions, hidden `_system_from/_system_to/_valid_from/_valid_to` projection columns (SELECT/filter/DML predicates), `FOR VALID_TIME ONLY`, `FOR SYSTEM_TIME ONLY FROM...TO` clamping, parameterized temporal tokens (`execute_sql_with_params`, including `BLOB`), split-safe temporal unique indexes, and hybrid cold `AS OF` sequence/timestamp snapshot routing/fallback with single-table + JOIN/CTE snapshot routing, plus cold `BETWEEN`/`ONLY FROM...TO` version-stream routing from recorded snapshot history with row-fallback coverage
- [x] Durable CDC/changefeed log (`cdc.rs`: ordered insert/update/delete events with old/new rows/values, cursors/resume, retention/prune, JSONL/memory sinks, `changes_since`/`deliver_changes`, named changefeeds, `CREATE/DROP CHANGEFEED`, `SHOW CHANGEFEEDS`, `SHOW CHANGES`) plus `axion-cdc-connectors` external NDJSON/HTTP-polling sources, rotating JSONL/retrying webhook sinks, and checkpointed dispatch (`docs/cdc-connectors.md`)
- [x] Local object-store lakehouse crate (`axion-lakehouse`: memory/OsEnv/SimEnv stores with CAS/range reads, immutable columnar segments, versioned manifests, branches/tags/snapshots/time travel, additive schema evolution, filter/projection/aggregate scans) plus Parquet export/import, DataFusion `TableProvider`, and HTTP object-store/signing hooks behind off-by-default features (`docs/lakehouse.md`)
- [x] Backup/restore tooling (`axion-backup`: full/incremental content-addressed backups, manifests/schemas/checksums, encrypted envelopes, PITR target LSN, verify/prune/retention/schedule, `axion backup|restore` CLI, `docs/backup.md`)
- [x] Storage durability/repair (`axion-storage`: size-tiered/leveled/incremental compaction, LSM manifest v3 with v2 decode, sync policies, manifest backup, verify/repair/scrub + WAL inspection, `axion verify` CLI)
- [x] Interactive SQL transactions + savepoints (`BEGIN`/`COMMIT`/`ROLLBACK`, `SAVEPOINT`/`ROLLBACK TO`/`RELEASE`, atomic WAL commit, read-your-writes overlay, PGWire tx status/disconnect rollback, SimEnv crash DST)
- [x] Enterprise ops/security first slice (`axion-pgwire` API keys/tenant tokens + scoped RLS claims, quota registry with limits/audit/metrics, admin HTTP `/health|/metrics|/config|/audit|/keys|/quotas`, `SHOW API_KEYS`/`SHOW QUOTAS`, `axion serve --admin-addr/--admin-token`, `docs/operations.md`)
- [x] Std-only SQL HTTP API crate (`axion-sql-http`: JSON `POST /query` with `$n` params/limits/auth/read-only/SQLSTATE errors, `/health|/tables|/schema`, CLI/tests) + expanded deterministic SQL logic/oracle suite
- [x] Per-session concurrent SQL transactions, savepoints, snapshot/commit-conflict isolation levels (`READ COMMITTED`/`REPEATABLE READ`/`SERIALIZABLE`), PGWire session isolation, commit-time CDC/history/stats rebasing (`docs/transactions.md`)
- [x] Enterprise security/operations extension: JWT/OIDC HS256/RS256/ES256 auth with static keys/JWKS or OIDC discovery/JWKS fetch (std HTTP(S), ETag/expiry/NextUpdate cache, key rotation, fail-closed) and claim/role/RLS mapping, pluggable password/LDAP simple-bind/StartTLS/LDAPS/search auth with directory group/tenant attributes, KMS key-provider/envelope/rotation and FIPS fail-closed policy, QoS classes/concurrency/rows/bytes/timeouts/cancellation with admin/metrics/audit (`docs/enterprise.md`)
- [x] Shard token routing and resharding (`Split`/`Move`/`Merge` with snapshot/dual-write/cutover/crash resume), follower reads with consistency/staleness bounds, and backup DR replication/standby promotion (`axion-sharding`, `axion-backup`)
- [x] Protocol/ecosystem extension: Arrow IPC HTTP `/query-arrow`/`/adbc`, `/schema-arrow`, `/metadata`, minimal `axion-sql-client`, PGWire conformance and SQL ecosystem matrices (`docs/protocols.md`)
- [x] SQL materialized views (`CREATE`/`REFRESH`/`DROP`/`SHOW`, durable rows/definitions, transactional rollback, dependencies/RLS) and SQL expression depth (`CASE`, `CAST`/`::`, checked arithmetic)
- [x] Advanced search surface: deterministic regex queries, geo radius/bbox filters, term/range facets, opt-in CDC-backed incremental `auto_refresh`, binding v2 compatibility
- [x] PGWire compatibility: `COPY TO/FROM` text/CSV framing with RBAC/RLS/quotas/transactions, extended-protocol binary result formats with mixed per-column formats, `PgClient` copy helpers
- [x] Lakehouse/connectors completion: std-only AWS SigV4 signing, chunked/timeout/redirect HTTP transport, Axion `TableEngine` Parquet import + CLI
- [x] CDC wire protocols: PostgreSQL logical replication/`pgoutput` subset with LSN resume, Kafka wire-protocol source/sink subset with offset/idempotence hooks and mock-broker tests
- [x] Storage depth: lazy MVCC range/prefix iterators, atomic `WriteBatch::delete_range`/WAL tag `0x04` with snapshot/PITR/LSM/compaction compatibility (`docs/storageiter.md`)
- [x] Backup repository key rotation: preflight/postflight-verified resumable `rewrap_repository` across providers/raw keys, mixed plaintext/encrypted repos, DR compatibility, `axion backup rewrap` CLI
- [x] Compiled-schema/workload advisor Wave 6: durable deterministic advisor job model (`AdvisorState`, chunked steps, validation-before-activation, cancel/rollback/cleanup, crash/restart resumption, audit/metrics, atomic `advisor.state` persistence), bounded facade query-history/workload stats collection feeding `suggest`, tiering/compaction recommendations, additive manifest B-tree/zone-map index application + hybrid projection rollback cleanup, explicit manifest envelope migration pipeline (`decode_with_migration`/`migrate`, v1 current canonical/no-op, unknown versions fail closed), and CLI `axion advisor plan|apply|status|step|cancel` + `manifest migrate` with strict JSON stats; limits in `docs/compiler.md` (no background thread, progress is deterministic row-unit staging with atomic `create_index` at activation, migration chain empty until next format bump)
- [x] Remaining roadmap follow-ups are documented as explicit limitations in `docs/*.md` (OIDC no HTTPS proxy endpoint/proxy auth/revocation checks, LDAP SASL PLAIN over TLS only with no SASL EXTERNAL/recursive referrals, AES-256-GCM/HTTP KMS/operator-attested FIPS policy but no FIPS certification/HSM client, Kafka at-least-once with limited transaction subset/no lz4-zstd/no SASLprep/poll-only heartbeat, Flight SQL/JDBC/gRPC adapters, traffic-proxy support for lakehouse HTTP transport/incremental materialized-view maintenance)

## Phase 7 — Production Readiness Wave
- [x] Strict production `axion serve` config (TLS, SCRAM users/`user_file` lines, JWT/OIDC, encrypted `data_key_file`/`data_key_env`, admin auth, `require_auth`) with fail-closed validation before bind
- [x] Durable operational state and hardening in `axion-pgwire`/`axion-metrics`: API-key file, audit JSONL append+fsync, quota/metrics snapshots, `max_connections` with `53300` rejection, socket read/write/idle timeouts, bounded `serve_with_shutdown` drain, admin HTTP timeouts/request cap/concurrency cap
- [x] `axion serve` wiring for `api_keys_file`, `audit_file`, `quota_file`, `metrics_file`, `max_connections`, timeouts, `shutdown_grace_ms`, and std-only Unix SIGINT/SIGTERM graceful shutdown with state flush (CLI flags + strict JSON + validation)
- [x] Profile-driven HA (`server,ha`/`cluster` require complete HA config and start HA, fail closed otherwise; legacy `server` + explicit `--ha-*` preserved; `cluster` with `cluster_*` sharded options starts the dedicated sharded SQL HTTP frontend instead), compiled `analytics` profile in `axion-cli`, facade `analytics_query`/`analytics_table_batch` read-only Arrow IPC serving APIs behind feature `analytics`, and sharded SQL serve integration (disk shards, mirrored coordinator dirs, auth/read-only/limits, graceful drain, CLI fail-closed validation; no PGWire sharded routing/hybrid planner/separate analytics listener)
- [x] Embedded `axion-loadtest` runs through `serve_with_shutdown` (no dummy-connect workaround); docs updated
- [x] Single-node deployment artifacts and reconciled runbook: `Dockerfile`, `.dockerignore`, systemd units/backup timer/healthcheck, Compose, Kubernetes manifest/README, `deploy/axion.example.json`, `docs/deployment.md` (including line-format `users.txt`, single 64-hex serve data key vs backup key ring, state-file semantics, graceful drain, honest limitations)
- [x] Reproducible external benchmark comparison harness (`scripts/bench_compare.py --self-check`) and Kani proofs/CI/soak workflows
- [x] Encrypted offline data-dir support for `backup create`/`restore`/`verify` (`--data-key-file`/`--data-key-env`), exclusive advisory data-dir lock guarding `serve` + offline operations, fail-closed restore target safety (`--force`), systemd backup script key wiring
- [x] Admin HTTP `POST /keys` scoped API-key minting (persisted, secret shown once, validation/audit), `GET /metrics/prometheus`, bounded JSON request body parsing
- [x] Zero-downtime online backup via admin `POST /backups` / `GET /backups`, engine-mutex consistency, encrypted data-dir + encrypted-backup support, CLI config wiring and restore verification
- [x] Offline encrypted data-dir key rotation (`axion rekey`) with source/target locks, verify-before-success, state-marker failure recovery, and deployment swap/rollback docs
- [x] Periodic dirty operational state flush (`state_flush_interval_ms`, `pgwire_ops_state_flush_errors_total`, dirty-only writes)
- [x] Admin HTTPS (`with_admin_tls`/`admin_tls_cert`/`admin_tls_key`, HTTPS healthcheck), scoped admin bearer tokens (`AdminScopes` `read`/`ops`/`keys`/`backup`/`full`, inline/file/env sources, CLI/Helm wiring, 401/403, audit labels and `pgwire_admin_requests_total`), and Unix SIGHUP atomic hot reload of TLS/admin TLS/users/JWT-OIDC/LDAP/admin tokens with immutable-field rejection
- [x] Background online backup jobs with durable history (`online_backup_async`/`online_backup_max_jobs`/`online_backup_jobs_file`, `POST /backups` 202, `/backups/jobs*`, progress/cooperative cancel, metrics/audit) and staged snapshots (engine lock held only for prepare/staging, blob copy/commit outside lock, legacy lock-held fallback)
- [x] Hardened OIDC transport (bounded redirects, downgrade rejection, credential stripping, plain-HTTP proxies/CONNECT, CA/system roots, mTLS client identity, ETag/304/NextUpdate caching, background refresh) and LDAP search (StartTLS/LDAPS, compound filters, RFC 2696 paging, opt-in anonymous referrals)
- [x] `axion serve` OIDC wiring (`oidc_system_roots`, `oidc_http_proxy`, `oidc_https_proxy`, `oidc_background_refresh_secs`) and LDAP wiring (`ldap_*` strict schema/CLI, CA/system-roots/mTLS, group/tenant maps, SIGHUP reload, Helm values)
- [x] Hardened CDC connectors: PostgreSQL TLS/SCRAM/MD5/cleartext auth + bounded atomic pgoutput transactions; Kafka TLS + SASL PLAIN/SCRAM-SHA-256, gzip/snappy compression, single-topic consumer groups, and idempotent/transactional producer subset (at-least-once; limits in `docs/cdc-connectors.md`); HTTP retries
- [x] Release SBOM generation and optional detached GPG/OpenSSL signing (`scripts/generate_sbom.py`, `scripts/package_release.sh --sbom --sign-gpg/--sign-openssl`, CI packaging smoke)
- [x] Lakehouse remote hardening: SigV4, redirect re-signing, retry/backoff with Retry-After, S3 multipart uploads, optional `http-transport`/`http-tls` features
- [x] Production Helm chart + release packaging script and dependencies/CI docs, plus `axion-dr-agent` network backup replication primary/standby/promote with TLS/mTLS, token file/env, epoch fencing and lease-gated auto-promotion
- [x] `axion serve` online backup async/max-jobs config/docs + Helm values; `deploy/axion.example.json`/Compose admin TLS, state flush, online backup defaults
- [x] Deterministic SQLite differential harness (`scripts/sql_diff_sqlite.py`: 118 passed/4 skipped/253 checks at rows=12/64 seed=42; `--fuzz 200` seeds 42/2026: 338 passed/4 skipped/888 and 842 checks) wired into CI/nightly QA alongside benchmark self-checks and loadtest soak
- [ ] Periodic background scrub/verify scheduler (scheduled online verify/repair with bounded impact/throttling; manual `axion verify --repair` remains)
- [x] Integrated production wave on `feat/integrate17`: synchronous HA (`axion-ha`, `axion serve --ha-*`, static voters, operator-promoted epoch fencing, read-only standbys; limits: no auto-election/lease, unbounded HA log, non-TLS shared-token RPC, encrypted data dirs rejected, offline backup/restore bootstrap); AES-256-GCM v2 formats, HTTP KMS provider, operator-attested FIPS policy and `online_backup_fips_mode` (no FIPS certification/HSM client; serve `fips_mode` fails closed on raw keys); scaling bounds (`audit_max_entries` default 10 000 ring addressing the long-soak audit leak, `max_pending_queries` default 1024 with SQLSTATE `53300` backpressure, 64-job batches, service-class priority); security hardening (per-username auth lockout, LDAP SASL PLAIN over TLS, secret-file permission checks, constant-time hashed comparisons, admin/SQL-HTTP security headers, path-prefix validation, Debug redaction; no external audit/certification); physical-disk/power-cut validation and DST fixes (parent-directory fsync remains an open durability gap); deploy artifacts runtime-validated (`--prebuilt` Docker smoke, Helm lint/template/kubeconform, rendered-config startup, systemd/Compose checks; live cluster/PID1/source Docker build host-only); SQL differential gaps/fixes (`sqlgap`); bounded long-soak script and CI job (180 s run only, not 24 h); libpq/psql empty-`n` SCRAM startup-user fallback with regression test. Remaining honest limits: OIDC no HTTPS proxy/proxy auth/revocation, LDAP no SASL EXTERNAL/recursive referrals, online backups reject active tx and persist bounded job history only with `online_backup_jobs_file` (no durable/resumable job queue/scheduler), admin scopes route-level not per-resource ACLs, SIGHUP immutable-field rejection, DR agent asynchronous backup-based replication not quorum fencing, Kafka CDC at-least-once transaction-v0 subset/no lz4-zstd/SASLprep/poll-only heartbeat, packaging signatures optional with operator keys, Docker full build/Helm live install host/cluster-only; see `docs/*.md`
