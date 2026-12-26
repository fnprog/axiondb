---
title: Local-first sync
description: Deterministic query-driven sync, offline local writes, E2EE, HTTP/WS/SSE transports and the TypeScript client.
---

AxionDB sync is a deterministic client-local-first layer built on the same storage primitives.
Replicas make local commits immediately (with durable pending state), sync over a versioned
wire protocol, and converge with an authority using merge laws instead of last-write-wins luck.

## Model

- **`SyncAuthority` / `Replica` state machines** are explicit, event-driven, single-threaded
  and deterministic over `Environment` (no wall clock, OS entropy or async runtime in the
  kernel crate).
- **Immutable row images/history** with column LWW, separate deletion register, additive
  **counter deltas**, opt-in **three-way text merge** (with base-aware `base_seq`) and
  **set-union** merge strategies declared durably per column.
- **HLC `TxId`**, monotonic authority `seq`, idempotent replay/dedupe and stale-commit handling.
- **Query-driven sync:** content-addressed shapes/bindings, persisted desired/got query sets,
  per-client-group CVR cursors/membership rows, incremental delivery, reset fallback,
  `AccessLost` eviction, local query evaluation over confirmed rows plus pending writes,
  includes and local/global aggregates, shared client groups, coverage/TTL/eviction policy,
  maintained materialized views and atomic aggregate projections.
- **Serializable transactions:** recorded row/predicate read proofs, base-sequence validation,
  atomic conflict rejection and durable retry storage/cascade.
- **Authorization:** RLS policies expressed as query filters bound to authenticated claims;
  authority-only verdicts; default deny; atomically shipped policy versions.
- **Schema evolution:** content-addressed schema catalogue, read-time migration lenses,
  unknown-schema commit parking/replay.
- **Historical branches/time travel** and chunked large-value pokes.
- **Field-level E2EE** (`axion-sync-e2ee`): client-side XChaCha20-Poly1305 cell envelopes,
  keyed blind-index equality cells, metadata-filtered shipping, client-side range/order/aggregate
  evaluation, and optional Paillier server-side encrypted sum aggregates.

## Running the authority and browser demo

The simplest local-first app in the repo is the notes demo:

```sh
cargo run -p axion-sync-server
# open http://127.0.0.1:8787/examples/sync-notes/
```

The sync HTTP server is also available inside the unified `axion serve`:

```sh
cargo run -p axion-cli -- serve \
  --profile server,sync \
  --addr 127.0.0.1:5432 --data-dir ./axion_data \
  --sync-addr 127.0.0.1:8787 --sync-data-dir ./axion_data/sync
```

Endpoints on the sync listener:

- `POST /sync` — length-prefixed `SyncMessage` batches
- `POST /sync/chunked` — chunked poke streaming
- `GET /ws` — WebSocket transport
- `GET /sync/sse` — server-sent event streaming
- `GET /health`, search endpoints (`/search/*`), static file serving (contained under root)

When integrated with `axion serve`, sync authority rows/seq and complete durable mirror state
(history, dedupe, query metadata, policies, schemas, search snapshots) are mirrored into SQL
tables covered by online backup and HA primary replication, with automatic mirror-failure
recovery. Sync accepts optional bearer auth, failed-auth rate limiting, rustls TLS/mTLS and TLS
SIGHUP reload, and can encrypt its at-rest store/search snapshots (`data_key_*`); non-loopback
sync listens require a token or TLS unless `--allow-insecure`. On loopback with no auth/TLS
configured, the sync server remains plaintext/unauthenticated by design.

`axion-sync-relay` is a separate std-only HTTP relay tier that forwards sync batches upstream.
`axion-sync-sharded` routes tables across multiple authorities with fan-in reads, metadata
fan-out and cross-shard durable 2PC transactions.

## TypeScript client

`packages/axion-sync-client` contains `@axiondb/sync-client`, a TypeScript client covering:

- v5 wire codec, localStorage/MemoryStorage persistence, pending local overlays;
- query subscriptions, change events, `AccessLost` eviction, counter deltas;
- reconnect/resume behavior used by `examples/sync-notes`.

It is currently a repository package rather than a published npm release; build it locally:

```sh
npx tsc -p packages/axion-sync-client/tsconfig.json
# then run the Node smoke test against a running sync server:
node packages/axion-sync-client/test/smoke.mjs
```

Native/browser bindings: `axion-sync-ffi` exposes a std-only C ABI / WASM-compatible surface
with an optional `napi` Node-API addon feature.

## Examples

- [`examples/sync-notes`](https://github.com/fnprog/axiondb/tree/main/examples/sync-notes) —
  browser notes with offline simulation, per-tab identity, query filters, likes counters and
  `AccessLost` eviction.
- [`examples/field-service-sync`](https://github.com/fnprog/axiondb/tree/main/examples/field-service-sync) —
  offline technician job sync with counter + three-way text merge, RLS claims, maintained
  aggregate views and encrypted customer notes.

## Limits and deliberate non-goals

- **Not implemented by design:** arbitrary client mutator replay/rebase on the authority
  (declarative persisted `CommitUnit` patches are the rebase source of truth);
  order-preserving encrypted querying (it leaks ordering — range/order/aggregates stay
  client-side or use metadata-filtered shipping + Paillier sums).
- Sync is not a distributed consensus protocol; per-client-group ordering and idempotent
  dedupe come from the authority. Multi-authority sharding uses durable cross-shard 2PC, but
  requires operators to run the authorities/relay/shards.
- E2EE metadata and query shapes still reveal access patterns to the authority; blind-index
  equality leaks equality patterns. Choose shapes carefully.
- Group GC/inactive eviction, large-value chunking and schema lens behavior carry documented
  edge limits; see [`docs/facade.md`](https://github.com/fnprog/axiondb/blob/main/docs/facade.md)
  and repository tests/docs for exact semantics.
