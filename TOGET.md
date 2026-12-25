# TOGET — Curated AxionDB Roadmap

Condensed from read-only reference-repo analyses under `inspo/` (Turso, TigerBeetle,
Rocicorp Mono, Dolt, DuckDB, Qdrant, ScyllaDB, Kuzu, Meilisearch, LanceDB, XTDB,
QuestDB, CockroachDB, turbopuffer). Only the highest-leverage ideas are kept here.

## Already strong (do not regress)

- Deterministic Rust `std` kernel/HAL, `SimEnv`/`SimNetwork` DST, decoder fuzzing, Kani proofs.
- WAL/LSM/RowStore MVCC/PITR, checkpoints, `O_DIRECT`/io_uring, encrypted env.
- Raft + multi-Raft sharding + durable cross-shard 2PC; sync multi-authority 2PC.
- SQL/PGWire (simple + extended), SCRAM/TLS/RBAC/RLS/audit, metrics exporters.
- Local-first sync: CVR queries/`AccessLost`, serializable read proofs, schema lenses,
  maintained views/aggregates, E2EE/blind indexes/Paillier, edge server/relay/TS/FFI/NAPI.
- Columnar `.axcol`/Arrow bridge/codegen; `axion-search` (BM25, IVF/RaBitQ-lite vectors,
  filters, hybrid fusion, snapshots); SQL `LIKE`/`ILIKE`.

## Best next bets (ordered by leverage)

### 1. SQL engine depth and correctness
- Add missing relational SQL surface: `GROUP BY`/`HAVING`/aggregates, `DISTINCT`, set operations,
  views/triggers, `ALTER`/FK/`CHECK`/generated columns, richer types/collations, UDFs.
- Build SQL logic tests + differential oracles against SQLite/Postgres/DuckDB.
- Refs: `inspo/turso` (`core/`, `testing/`, `COMPAT.md`), `inspo/duckdb`, `inspo/cockroach/pkg/sql`.

### 2. Planner + execution performance
- Rule/Cascades-style optimizer (memo/norm/xform, constraints, index selection, join order),
  predicate/projection pushdown, better statistics, hash joins/aggregations, parallelism.
- Vectorized execution over Arrow/columnar batches; TPC-H-style benchmarks.
- Refs: `inspo/cockroach/pkg/sql/opt`, `inspo/duckdb`, `inspo/kuzu/src/processor`, `inspo/questdb`.

### 3. Search, vector, and full-text SQL integration
- Wire `axion-search` into SQL/PGWire/HTTP/CLI: search index DDL/functions, JSON documents,
  facets/geo/regex/trigram, embedder/reranker hooks, BM25/vector/hybrid query surface.
- Incremental index maintenance; larger vector benchmarks/recall tests.
- Refs: `inspo/meilisearch`, `inspo/qdrant`, `inspo/lancedb`, `inspo/turbopuffer-engine-opensource`,
  `inspo/cockroach/pkg/sql/vecindex`.

### 4. Bitemporal history and time travel
- System time + valid time per row/table, `AS OF`/basis queries, history retention/`ERASE`,
  temporal SQL semantics and time-travel query support across sync/query paths.
- Refs: `inspo/xtdb` (`docs/`, `allium/`, `core/src/main/kotlin/xtdb/bitemporal`).

### 5. Object-store columnar/lakehouse tier
- Optional S3/GCS-compatible object-store backend and columnar table format: manifests,
  immutable index epochs, Parquet partitions/metadata/row-group pruning, COW branches/tags,
  cold-tiering, CAS-manifest coordination, range reads, DRAM/NVMe/S3 cache tiers.
- Refs: `inspo/lancedb`, `inspo/questdb` (Parquet/`_pm`), `inspo/turbopuffer-engine-opensource`,
  `inspo/xtdb`.

### 6. Specialized indexes and analytics
- Vector: HNSW/IVF variants, quantization, prefilter/rerank, remote/GPU hooks.
- Full-text/json/geo/inverted/bitmap/zone-map/covering indexes; online index build/cancel.
- Time-series SQL (`SAMPLE BY`, `LATEST ON`, `ASOF`/`WINDOW`/`HORIZON` joins), arrays,
  materialized/live views, row expiry, append-friendly partitioning/dedup/O3 commit.
- Graph: SQL/PGQ property graphs, CSR adjacency, graph algorithms (`axion-graph` property
  graph/CSR/algorithms/snapshot landed and wired into facade `graph` feature/sidecar,
  `GraphQuery`, manifest `GraphDescriptor`, and compiler `@graph`; SQL/PGQ parser/planner next);
  DuckDB/Iceberg/Delta connectors.
- Refs: `inspo/qdrant`, `inspo/questdb`, `inspo/kuzu`, `inspo/duckdb`, `inspo/scylladb`.

### 7. CDC, external sources, and streaming
- Durable changefeed/CDC log with resume tokens, schema feed, pre/post images, sink adapters.
- External-source databases: Postgres logical replication, Kafka/Kafka Connect.
- Refs: `inspo/cockroach/pkg/ccl/changefeedccl`, `inspo/cockroach/pkg/crosscluster`,
  `inspo/xtdb/modules/{kafka,postgres-source}`, `inspo/scylladb/cdc`.

### 8. Backup, DR, and cluster lifecycle
- Incremental/scheduled/encrypted/online backup-restore; physical/logical cluster replication.
- Read-only followers/follower reads/`AS OF SYSTEM TIME`, shard transfer/resharding/resplitting,
  rebalancing, lease/closed-timestamp design, consistency checks, multi-region survival goals.
- Refs: `inspo/cockroach/pkg/backup`, `pkg/kv/kvserver`, `pkg/crosscluster`,
  `inspo/qdrant/lib/collection/src/shards`, `inspo/dolt`.

### 9. Storage polish and durability
- Selectable compaction strategies (leveled/time-window/incremental), repair/scrub tooling,
  adaptive commit/save points/checksums, power-cut/QEMU durability battery.
- Refs: `inspo/scylladb/compaction`, `inspo/questdb/tools/durability`, `inspo/tigerbeetle`.

### 10. Enterprise security, multi-tenancy, and ops
- OIDC/JWT/LDAP/GSSAPI/cert auth, KMS/CMEK/FIPS, quotas/service levels/workload prioritization,
  tenant tokens/API keys/tenant isolation, multi-tenant cost/rate limits/SQL proxy.
- DB console/REST/OpenAPI/Web UI/nodetool-style ops CLI, diagnostics bundles, Grafana/Prometheus/
  OpenTelemetry, cloud deploy stacks and packaging.
- Refs: `inspo/cockroach/pkg/security`, `pkg/multitenant`, `pkg/server`, `inspo/meilisearch`
  (`crates/meilisearch/src/routes`, auth), `inspo/scylladb` (auth, api, dist).

### 11. Transactions and consistency depth
- Distributed txn coordinator features: parallel commit, pipelining/write buffering, read
  restarts/uncertainty intervals, savepoints, intent resolution/txn recovery, range tombstones,
  protected timestamps, incremental MVCC iterators.
- Refs: `inspo/cockroach/pkg/kv/kvclient/kvcoord`, `pkg/storage`, `pkg/kv/kvserver/concurrency`.

### 12. Protocols, bindings, and verification ecosystem
- ADBC/Flight SQL/JDBC/gRPC/OpenAPI, ILP/QWP, driver-compat matrix, Python/Go/Java/.NET/JS
  bindings, C API/WASM, SQL logic/SQLancer/differential fuzzing, TPC-H/LDBC/LSQB/TSBS
  benchmarks, kvnemesis/metamorphic/allocator simulation, TLA+/Allium-style specs, rolling-upgrade
  and cluster stress tests.
- Refs: `inspo/turso/testing`, `inspo/cockroach/pkg/sql/logictest`, `pkg/cmd/roachtest`,
  `inspo/questdb/compat`, `inspo/xtdb/allium`, `docs/tla-plus`.

## Compact reference map

| Reference | Best thing to borrow |
| --- | --- |
| `inspo/turso` | SQLite/Postgres compatibility, VDBE multi-frontend core, extension system, differential SQL/SQLancer testing |
| `inspo/tigerbeetle` | Single-file grid storage, VSR dialogue, static allocation/performance discipline, financial primitives |
| `inspo/mono` | Optimistic client mutators/rebase, ZQL/IVM, Postgres logical replication sync workers |
| `inspo/dolt` | Git-for-data branches/commits/merge/conflicts, Prolly tree, `dolt_*` SQL procedures, remotes |
| `inspo/duckdb` | Vectorized columnar execution, rich SQL/types, optimizer, Iceberg/Delta/lakehouse extension model |
| `inspo/qdrant` | HNSW/quantization, payload/geo/fulltext filtering, hybrid fusion, Raft shard transfer/resharding |
| `inspo/scylladb` | Compaction strategies, anti-entropy/repair, CDC, CQL/DynamoDB compatibility, QoS/service levels |
| `inspo/kuzu` | Property graph/Cypher, CSR/graph algorithms, factorized/vectorized execution, extensions |
| `inspo/meilisearch` | BM25/tokenizer/typo/ranking/facets/geo, async autobatch index scheduler, tenant tokens |
| `inspo/lancedb` | Versioned columnar Lance format, zero-copy schema evolution, multimodal blobs, embeddings/rerankers |
| `inspo/xtdb` | Bitemporal system+valid time, immutable log/object-store architecture, Arrow trie, async tickets |
| `inspo/questdb` | Time-series SQL/partitioned mmap columns, WAL/O3/dedup/commit modes, Parquet tiers, ILP/QWP |
| `inspo/cockroach` | Range/lease/closed-timestamp distributed SQL, Cascades optimizer, CDC/DR/multi-region, huge verification suite |
| `inspo/turbopuffer-engine-opensource` | Object-storage-first search: CAS manifest/WAL epochs, SPFresh/RaBitQ, WAL-tail search, COW branches |
