# Axion Facade and Manifest (Phase 0/1)

Status: embedded facade + manifest core implemented (2026-12-25); optional
capability crates are feature-gated adapters and `cluster`/hybrid execution are
still planned. See [adaptive-plan.md](adaptive-plan.md) for the full roadmap.

## Embedded API (`crates/axion`)

The default `axion` build is `std`-only over workspace kernel crates
(`axion-hal`, `axion-schema`, `axion-storage`, `axion-manifest`). It does not
pull in network, server, Arrow/DataFusion, or external crates.

```rust
use axion::{Axion, Value};

let mut db = Axion::open("./app")?;              // disk directory (default embedded profile)
db.execute_sql("CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL, qty INT NOT NULL)")?;
db.execute_sql("INSERT INTO items VALUES (1, 'widget', 5)")?;

// Transactions, savepoints, checkpoint, and reopen.
db.begin_transaction()?;
db.execute_sql("INSERT INTO items VALUES (2, 'gadget', 3)")?;
db.savepoint("sp1")?;
db.execute_sql("DELETE FROM items WHERE id = 2")?;
db.rollback_to_savepoint("sp1")?;
db.commit_transaction()?;

let rows: Vec<Vec<Value>> = db.query("SELECT id, name FROM items ORDER BY id")?;
db.checkpoint()?;
db.reopen()?;                                    // closes and reopens the on-disk engine

let mem = Axion::open_memory(42)?;               // deterministic SimEnv-backed database
let schema = mem.schema("items").ok();           // catalog inspection
let manifest = db.manifest()?;                   // versioned v1 AxionManifest from live catalog
```

Key APIs:

- `Axion::open(path)`, `open_with_profile(path, "server,sync")`
- `Axion::open_memory(seed)`, `open_memory_with_profile(seed, profile)`
- `execute_sql(&mut self, sql) -> Result<Vec<QueryResult>, AxionError>`
- `query(&mut self, sql) -> Result<Vec<Vec<Value>>, AxionError>` (last row result; errors on non-row SQL)
- `begin_transaction`, `begin_transaction_with_isolation`, `commit_transaction`,
  `rollback_transaction`, `savepoint`, `rollback_to_savepoint`,
  `release_savepoint`, `in_transaction`
- `checkpoint`, `reopen`, `list_tables`, `schema`
- `profile()`, `capabilities()`, `manifest()`
- Errors are unified in `AxionError` (I/O, SQL/schema, manifest, profile and
  capability errors). `AxionManifest` errors are re-exported via
  `axion::manifest`.

Limits of this phase: online backup/restore is not wrapped yet (use
`axion-backup` directly); `reopen` only applies to on-disk handles; SQL HTTP /
PGWire serving is not exposed through an `Axion::serve` method yet — the CLI
and adapter crates remain the entry points.

## Capability profiles and Cargo features

The capability registry (`capability_registry()`) lists id, version,
description, dependencies, Cargo feature gate, maturity status
(`Stable`/`Experimental`/`Planned`), and whether it is compiled in the current
build.

| Profile/capability | Dependencies | Cargo feature | Status | Notes |
| --- | --- | --- | --- | --- |
| `embedded` | — | always compiled | Stable | Row SQL engine, transactions, WAL/LSM |
| `sql-http` | `embedded` | `sql-http` → `axion-sql-http` | Stable | JSON-over-HTTP SQL frontend |
| `server` | `embedded`, `sql-http` | `server` → `axion-pgwire`, `axion-sql-http` | Stable | Local server profile |
| `analytics` | `embedded` | `analytics` → `axion-columnar`, `axion-arrow`, `axion-lakehouse` | Experimental | Planning hooks/crates compiled; hybrid planner is Phase 2 |
| `search` | `embedded` | `search` → `axion-search` | Stable | Search index crate compiled |
| `sync` | `embedded` | `sync` → `axion-sync` | Stable | Sync state machines compiled |
| `ha` | `embedded` | `ha` → `axion-ha` | Stable | Synchronous HA adapter compiled |
| `cluster` | `server`, `ha` | `server` + `ha` | Planned | Composition gate only; no sharded SQL router yet |
| `full` | all capabilities | all of the above | — | Profile alias expanding to every capability |

Parsing accepts comma- or whitespace-separated tokens (case-insensitive),
resolves dependencies, and defaults to `embedded`. Validation fails closed with
`AxionError::UnsupportedCapability { capability, feature_gate }` when a
requested capability was not compiled. `Capabilities::validate_manifest`
additionally rejects manifests requesting unknown, uncompiled, or
profile-disabled capabilities.

Config resolution helper (`resolve_profile` / `resolve_capabilities`) applies
precedence **CLI > config > environment > default `embedded`**, treating empty
strings as unset:

```rust
let profile = axion::resolve_profile(cli_flag, config_profile, env_profile)?;
```

The CLI `axion serve --profile ...` wiring (Phase 1) should call this helper;
current server CLI still uses its existing config flags.

## AxionManifest v1 (`crates/axion-manifest`)

Deterministic binary format:

```text
"AXMF" | format_version u16 (=1) | payload_len u32 | payload | crc32c u32 (covers header+payload)
```

The payload contains a schema revision, canonical sorted capability list,
canonical table map, and extension metadata. Each table entry stores the
existing `axion_schema::TableSchema` encoded with its compatible schema codec
(validated on decode for duplicate columns/indexes, bad primary key index, and
missing referenced columns) plus:

- `layout`: `Row` (default), `Columnar`, `Hybrid`, `Lakehouse` (external)
- `indexes`: name, kind (`Btree`/`FullText`/`Vector`/`ZoneMap`), columns,
  uniqueness, sorted parameters
- `projections`: name, columns, layout, materialized flag, optional filter
- `policies`: name, kind (`Rls`/`Conflict`/`Consistency`), expression
- `replication`: optional mode (`Sync`/`Async`), factor ≥ 1, read consistency
  (`Strong`/`Snapshot`/`FollowerRead`/`Local`)
- `tiering`: optional hot/warm/cold tier assignment with duplicate tiers rejected
- `retention`: optional positive `max_rows`/`max_age_secs` and `erase_on_delete`
- `extensions`: sorted key/value map for forward-compatible metadata

API: `AxionManifest::new/default`, `validate`, `encode`, `decode`,
`fingerprint` (CRC32C of canonical bytes), `missing_capabilities`. Encoding
sorts descriptor collections by name and rejects duplicate names/validation
errors, so insertion order never changes bytes or fingerprint. Decoding rejects
bad magic, unsupported format versions (fail closed rather than guessing),
checksum mismatches, truncation, trailing bytes, non-canonical/duplicate keys,
invalid UTF-8/tags/booleans, and invalid embedded schemas. Unknown extension keys
are preserved round-trip. Structural format changes require a format version
bump with an explicit migration chain; v1 manifests remain readable by future
versions.

## Contract prototypes (`axion::contracts`)

Documented, not yet wired into `TableEngine`:

- `TableProvider`: schema, layout, primary-key lookup, ordered row scan with
  optional snapshot/projection/limit (columnar batch/search/time-travel methods
  arrive with the hybrid table).
- `StorageTier`: tier kind, synchronization flag, materialization by snapshot
  LSN, compaction.
- `ReplicationLog`: append entry → LSN, read entries after LSN with bound,
  commit LSN.

## Verification

- `cargo test -p axion-manifest` — roundtrip, tamper/checksum, version,
  canonical-order determinism, duplicate/malformed decode rejection.
- `cargo test -p axion` — embedded CRUD/tx/savepoints/checkpoint/reopen/memory,
  profile parsing/dependency closure/compiled validation, manifest validation,
  config precedence, contract stubs.
- Feature-matrix compile checks: default (embedded), and each optional feature
  (`search`, `sync`, `ha`, `analytics`, `sql-http`, `server`). The profile test
  asserts compiled flags track the actual Cargo feature set.
