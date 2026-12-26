# Changelog

All notable changes to AxionDB are recorded here. The project follows
[Semantic Versioning](https://semver.org/) once it reaches 1.0; pre-1.0 releases are
alpha/developer-preview snapshots and may change APIs, on-disk formats, and behavior
without notice.

## [0.1.0-alpha.1] — 2026-12-25

First public alpha / developer-preview snapshot.

### Highlights

- **Deterministic kernel and verification** — `axion-hal` simulator (`SimEnv` with torn
  writes, I/O errors, bit-flips, async buffer-ownership checks, `SimNetwork`), CRC32C
  WAL, LSM/TableEngine storage, deterministic simulation tests, decoder fuzzing, Kani
  proofs, SQL differential harness, and soak/benchmark tooling.
- **SQL engine** — catalog/typed rows, secondary indexes, MVCC transactions/savepoints
  and isolation levels, joins/CTEs/subqueries/set operations, gaps and windows,
  aggregates/`GROUP BY`/`HAVING`, `DISTINCT`, upserts, views, triggers, UDFs, generated
  columns, foreign keys/checks, JSONB, rich types (date/timestamp/timestamptz, UUID, INET,
  arrays), collations, bitemporal history/valid-time queries, materialized views, and a
  Cascades-style optimizer with persisted statistics.
- **Server and protocols** — PostgreSQL Wire Protocol v3 (simple + extended, COPY,
  SCRAM/TLS, JWT/OIDC, LDAP, API keys/tenant tokens, RBAC/RLS, quotas/QoS, audit,
  admin HTTP/HTTPS), JSON/Arrow-IPC SQL HTTP, analytics HTTP listener, and sharded
  cluster SQL HTTP.
- **Local-first sync** — deterministic authority/replica state machines, query-driven
  sync, maintained views/aggregates, serializable transactions, RLS policies, schema
  evolution lenses, field-level E2EE, multi-authority sharding, HTTP/WS/SSE server,
  relay, C/WASM/NAPI bindings, and the TypeScript `@axiondb/sync-client` package.
- **Search, graph, analytics, lakehouse** — deterministic BM25/vector/hybrid search with
  SQL/HTTP/CLI integration; property graph with CSR algorithms, snapshots, bounded
  SQL/PGQ and mutations; `HybridTable` hot-row + `.axcol` columnar + cold lakehouse
  tiering with normal SQL routing; Parquet export/import and optional DataFusion provider.
- **Availability and operations** — synchronous HA replication with epoch fencing,
  optional TLS/mTLS, log compaction/snapshot bootstrap, opt-in majority auto-election and
  quorum-approved dynamic membership, encrypted HA files; backup/PITR/restore/rekey,
  encrypted at-rest storage (XChaCha20-Poly1305 / AES-256-GCM), KMS hooks, remote backup
  DR agent, CDC connectors, deployment artifacts (Docker, Compose, systemd, Kubernetes,
  Helm), release packaging with SBOM/signing hooks.
- **Compiler** — `.axion`/SQL DDL to deterministic `AxionManifest`, typed Rust codegen,
  capability validation, query history/workload advisor jobs, manifest migration.
- **Project** — Apache-2.0 license, security/contribution/conduct policies, Astro
  landing website and Astro Starlight documentation site, and automated release/pages
  workflows.

### Status and known limitations

This is **alpha / developer-preview software**: not independently security-audited,
not FIPS-certified, and not yet intended as the only copy of production data. See
[`docs/deployment.md`](docs/deployment.md#explicit-known-production-limitations),
[`docs/operations.md`](docs/operations.md#known-limitations), and the documentation site
for the full, honest list of remaining limitations and roadmap items.
