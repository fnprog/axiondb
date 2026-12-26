---
title: Status & limitations
description: Honest snapshot of what works in AxionDB 0.1.0-alpha.1 and what is still open.
---

**Version:** `0.1.0-alpha.1` · **Status:** alpha / developer preview · **License:** Apache-2.0.

AxionDB is feature-rich for an early project, but it is **not yet production-ready** as a
system you would trust as the only copy of important data. This page is the short, honest
snapshot. The repository holds the exhaustive engineering record:

- [`docs/deployment.md` — Explicit known production limitations](https://github.com/fnprog/axiondb/blob/main/docs/deployment.md#explicit-known-production-limitations)
- [`docs/operations.md` — Known limitations](https://github.com/fnprog/axiondb/blob/main/docs/operations.md#known-limitations)
- [`docs/ha.md` — HA limitations](https://github.com/fnprog/axiondb/blob/main/docs/ha.md)
- [`docs/security-audit.md` — internal audit and residual risk](https://github.com/fnprog/axiondb/blob/main/docs/security-audit.md)
- [`docs/benchmarks-and-status.md`](https://github.com/fnprog/axiondb/blob/main/docs/benchmarks-and-status.md)
- [`docs/adaptive-plan.md`](https://github.com/fnprog/axiondb/blob/main/docs/adaptive-plan.md) and [`TOGET.md`](https://github.com/fnprog/axiondb/blob/main/TOGET.md) for the roadmap.

## Solid enough to try today

- **Deterministic kernel & storage:** `axion-hal`, `axion-wal`, `axion-storage`, LSM/TableEngine,
  MVCC, checkpointing, PITR, WAL/LSM format checks and crash/recovery simulation.
- **SQL engine:** broad DDL/DML, joins, CTEs, subqueries, set operations, windows, aggregates,
  constraints (PK/unique/check/FK actions), views, triggers, UDFs, generated columns, rich
  types (date/timestamp/timestamptz, UUID, INET, arrays, JSONB), collations (`BINARY`/`NOCASE`/
  `UNICODE_NOCASE`), bitemporal history, materialized views, Cascades-style optimizer with
  persisted statistics, search/vector and bounded graph SQL.
- **Server shape:** PGWire v3 simple/extended/COPY, TLS/mTLS, SCRAM, JWT/OIDC, LDAP, API
  keys/tenant tokens, RBAC/RLS, quotas/QoS, audit log, metrics, admin HTTP(S), strict config
  validation, graceful shutdown/SIGHUP, SQL HTTP + Arrow IPC, sync SQL mirror, sharded
  cluster frontends/control plane/replicas with optional TLS, and encrypted at-rest storage.
- **Operations artifacts:** release tar packaging + checksums + SBOM, Dockerfile, Compose,
  systemd units/timers, Kubernetes manifest, Helm chart, backup/verify/restore/rekey tooling,
  online backups, backup DR agent.
- **Optional ecosystems:** local-first sync (HTTP/WS/SSE, TS client package, E2EE, sharding,
  relay, FFI/WASM/NAPI), deterministic search/vector/hybrid, property graph + bounded SQL/PGQ,
  HybridTable row/columnar/cold routing, lakehouse, Parquet/DataFusion feature gates, compiler/
  manifest/advisor.
- **Verification:** deterministic simulation tests, decoder fuzzing, SQLite differential
  harness (`118` cases / `253` checks passed, `4` skipped at rows 12/64 seed 42 at time of
  writing), sync local-vs-authority oracles, Kani proofs, cargo-deny policy, load/soak/durability
  harnesses and CI workflows.

## Not yet proven / open limitations

**Assurance & positioning**

- This is alpha software; APIs, formats, CLI/config surfaces and behavior may change without
  compatibility guarantees before 1.0.
- **No independent security audit or penetration test.** [`docs/security-audit.md`](https://github.com/fnprog/axiondb/blob/main/docs/security-audit.md)
  is an internal engineering audit, not a certification.
- **No FIPS 140 certification/validation** and no HSM client library. `fips_mode` is a
  fail-closed policy relying on an operator-attested external KMS with AES-256-GCM.
- Release archives are unsigned by default (optional operator-key GPG/OpenSSL signing hooks).

**Verification / soak gaps**

- CI/soak runs are bounded smoke/regression checks without latency thresholds. A 24-hour soak
  was **not** run in CI; the local 180 s release soak hit a since-addressed audit-log RSS slope
  and the bounded-audit-ring fix was not re-run for 24 h.
- Live multi-host HA/network partition runs (real `netem`/multi-host), live Kubernetes/Compose/
  real systemd-PID1 validation, and full source-build Docker runs remain host/cluster-only or
  not executed in hosted CI (artifacts were validated via prebuilt Docker smoke, Helm
  lint/template/kubeconform and rendered-config startup).
- `OsEnv` fsyncs affected parent directories after rename/unlink and for newly created
  files/directories on Unix (non-Unix relies on the OS filesystem semantics).

**Server, protocols & security**

- **SQL HTTP, analytics, and sharded SQL HTTP are plaintext by default** and are TLS-only when
  `tls_cert`/`tls_key` are configured (the standalone crate/facade APIs also expose TLS config
  builders); active handlers are drained on shutdown for up to 5 s. Without TLS, bind loopback
  or put them behind a TLS proxy. Analytics and sharded cluster HTTP still have no bound SQL
  parameters; cluster control-plane/replica TCP transports require tokens and are TLS-only
  when `tls_cert`/`tls_key` plus `cluster_tls_ca`/system roots are configured (no plaintext fallback).
- Sync without token/TLS on loopback is plaintext/unauthenticated by design; non-loopback
  requires token or TLS unless `--allow-insecure`.
- HA payloads are plaintext on the wire unless TLS/mTLS is enabled; snapshots transfer
  in-memory (512 MiB cap); follower reads are asynchronous and not linearizable; 2-node
  auto-election is rejected (use explicit promotion with external fencing).
- OIDC supports HTTP(S) proxies with optional basic proxy auth but lacks revocation checks and HTTP/2; LDAP supports simple bind +
  SASL PLAIN over TLS only and bounded recursive anonymous referrals with loop detection (no
  SASL EXTERNAL); failed-login lockout is
  in-memory per process; revoking/expiring a key causes subsequent queries on existing
  API-key sessions to fail with 42501 (connection itself stays open); admin token
  scopes are route-level, not per-resource ACLs; there is no admin UI.
- No Flight SQL/JDBC/gRPC adapters; language bindings beyond the in-repo TypeScript client and
  C/WASM/NAPI FFI surface are not built; `@axiondb/sync-client` is not yet published to npm.
- Backup jobs have no durable/resumable queue or built-in scheduler; online backups reject
  active transactions; quota/metric snapshot durability can lose roughly one flush interval on
  a hard crash; QoS/session state is in memory.

**Feature subsets**

- Hybrid SQL routing is a conservative single-table subset; general DataFusion/planner
  pushdown, broader hybrid SQL shapes and lakehouse serving beyond that subset remain roadmap.
- Graph SQL is a bounded PGQ/Cypher-like subset (no full Cypher/PGQ, graph↔SQL-table join
  bridge, or per-session graph transactions); graph WAL/backup/HA replication now exists, but
  the broader graph SQL surface remains incomplete.
- Search is deterministic/in-process (no bundled embedding/reranker service); direct CLI/HTTP
  search snapshots are independent of SQL table indexes.
- SQL: no locale-specific collations; `ON CONFLICT` targets one PK/UNIQUE column and rejects
  aggregate/subquery `SET`; some JSONB operators are single-table shapes only.
- CDC: Kafka remains at-least-once with a limited transaction subset, gzip/snappy only (no
  lz4/zstd), no SASLprep/NFC normalization and poll-driven heartbeats; PostgreSQL logical
  replication is a subset.
- sharded cluster mode has a dedicated SQL HTTP/PGWire frontend, an optional std-TCP Raft
  metadata/2PC control plane and bounded synchronous shard replication, with optional
  TLS-only control/replica transports (tokens remain required), but still has fixed
  startup voters, manual shard promotion, no replica reads/background catch-up, no
  dynamic voter reconfiguration, and sharded PGWire mixed DDL+DML/MVCC limits
  (sharded savepoints over buffered DML, text/CSV COPY, and DDL-only CREATE/DROP
  transactions are supported).

## Roadmap

The live architecture plan is [`docs/adaptive-plan.md`](https://github.com/fnprog/axiondb/blob/main/docs/adaptive-plan.md)
(and the condensed reference roadmap in [`TOGET.md`](https://github.com/fnprog/axiondb/blob/main/TOGET.md)).
Next waves focus on closing runtime consumption of manifests/projections, broader SQL/planner
integration, stronger multi-host/HA operational validation, external security review,
additional protocol/client surface, and the remaining capability-depth items.

Want to help? See [Security, community & license](../../reference/security/) and
[`CONTRIBUTING.md`](https://github.com/fnprog/axiondb/blob/main/CONTRIBUTING.md).
