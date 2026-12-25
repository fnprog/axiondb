# Axion Schema/Workload Compiler (Phase 3)

Status: implemented (2026-12-25) in `crates/axion-compiler` (std-only;
depends only on workspace path crates `axion-codegen`, `axion-manifest`,
`axion-schema`, `axion-hal`). It compiles `.axion` schemas (and a SQL DDL
subset) into a deterministic `AxionManifest`, generated typed Rust, and a
compile report; it also includes the manifest applier, deterministic workload
advisor prototype, the optional `axion` facade `compiler` feature, and
`axion-cli` compile/validate/apply commands. See
[adaptive-plan.md](adaptive-plan.md) for remaining Phase 3 work.

## Library API (`axion-compiler`)

```rust
use axion_compiler::{
    compile_schema, compile_manifest, compile_sql_ddl, apply_manifest,
    CompiledSchema, CompileError,
};

let report: CompiledSchema = compile_schema(include_str!("app.axion"))?;
let manifest = &report.manifest;          // canonical AxionManifest v1
let rust = &report.generated_rust;        // typed Rust via axion_codegen::generate_rust
let bytes = report.encode()?;             // deterministic manifest bytes
let fingerprint = report.fingerprint()?;  // CRC32C
report.validate_capabilities(["embedded", "search"])?;
```

`CompiledSchema { manifest, generated_rust, tables, capabilities, warnings }`:
- `tables`: sorted table names (model names converted to snake_case, matching
  generated Rust / `TableEngine` table names).
- `capabilities`: manifest capability set (defaults to `{"embedded"}` when no
  `@capability` is declared).
- `warnings`: non-fatal diagnostics (currently non-`row` table layouts).
- `missing_capabilities(compiled)` and `validate_capabilities(compiled)` fail
  closed on requested capabilities absent from the supplied compiled set. The
  facade's `axion::Capabilities::validate_manifest` can also be called directly
  on `report.manifest`.

Also exported:
- `compile_manifest(source) -> Result<AxionManifest, CompileError>`
- `compile_sql_ddl(sql) -> Result<CompiledSchema, CompileError>`
- `apply_manifest(&mut TableEngine<E>, &AxionManifest) -> Result<(), CompileError>`
- `suggest(&AxionManifest, &WorkloadStats) -> Vec<Recommendation>`
- `apply_recommendations(&AxionManifest, &[Recommendation]) -> Result<AxionManifest, CompileError>`

Errors are `CompileError::{Parse, Manifest, Validation, Schema, Unsupported}`
with clear messages for malformed, duplicate, conflicting, or invalid schemas.

## `.axion` DSL extensions

Existing `.axion` syntax (`model Name { field: type? @pk @unique @index }`)
is unchanged and still produces byte-identical generated Rust for existing
schemas. The parser (`axion-codegen`) now accepts line-oriented annotations
without changing legacy syntax:

```axion
@schema_version(7)
@capability(embedded)
@capability(search)
@extension("generator", "axion-compiler")

model Widget {
    @layout(hybrid)
    @index(name = "widget_title_fts", kind = fulltext, columns = [title], tokenizer = unicode)
    @projection(name = "widget_analytics", columns = [id, title, price],
                layout = columnar, materialized = true, filter = "id > 0")
    @policy(name = "tenant_rls", kind = rls, expression = "tenant_id = current_tenant()")
    @replication(mode = sync, factor = 3, read_consistency = follower_read)
    @tiering(hot = hot, warm = warm, cold = cold)
    @retention(max_rows = 1000, max_age_secs = 86400, erase_on_delete = true)
    @extension("owner", "analytics")

    id: int @pk
    tenant_id: int @default(0)
    title: text
    summary: text @fulltext
    price: float @default(1.5) @index
    active: bool @default(true)
    code: text @unique
    data: blob @default(x'0102')
    birth: date @default('2026-01-02')
    seen: timestamp? @default('2026-01-02 03:04:05.000006')
    owner_id: int @index(kind = btree, name = "idx_widget_owner")
    embedding: float @vector(dim = 3, metric = cosine)
    body: text @zonemap
}
```

### Top-level directives
- `@schema_version(u32)` (once)
- `@capability(name ...)` (repeatable; duplicate names rejected)
- `@graph(name = "...", snapshot = "graph.snap", nodes = [...], edges = [...])`
  (repeatable; unique names; emits a typed `GraphDescriptor` in reserved
  `graph.<name>.*` manifest extension keys and requests capability `graph`;
  `snapshot` defaults to `graph.snap`; `node_labels`/`edge_labels` are aliases
  for `nodes`/`edges`)
- `@extension("key", "value")` or `@extension(key = ..., value = ...)`

### Model directives
- `@layout(row | columnar | hybrid | lakehouse)` (default `row`)
- `@index(name = ..., kind = btree|fulltext|vector|zonemap, columns = [a, b],
  unique = true|false, ...params)` — btree indexes are also added to the
  `TableSchema`; other kinds are manifest descriptors. Unknown named options
  become sorted `IndexDescriptor.parameters`.
- `@projection(name = ..., columns = [...], layout = columnar, materialized = true,
  filter = "expr")`
- `@policy(name = ..., kind = rls|conflict|consistency, expression = "...")`
- `@replication(mode = sync|async, factor = N, read_consistency = strong|snapshot|follower_read|local)`
  (`factor` defaults to 1, `read_consistency` defaults to `strong`)
- `@tiering(hot = hot, warm = warm, cold = cold)` (`hot` required)
- `@retention(max_rows = N, max_age_secs = N, erase_on_delete = true|false)`
- `@extension("key", "value")`

### Field attributes
- Existing: `@pk`, `@unique`, `@index`
- `@default(literal)`: int, finite float, bool, quoted text, blob (`x'hex'` or
  quoted bytes), date (`'YYYY-MM-DD'`), timestamp
  (`'YYYY-MM-DD HH:MM:SS[.ffffff]'`). `@default(null)` is rejected; omit
  `@default` for SQL NULL.
- `@index(kind = ..., name = ..., columns = [...], unique = ..., ...params)`;
  field columns default to the field itself.
- `@fulltext` → `FullText` descriptor named `idx_<table>_<field>_fts`
- `@vector(dim)` or `@vector(dim = N, ...)` → `Vector` descriptor named
  `idx_<table>_<field>_vec` (if `dim` is present it must be a positive integer)
- `@zonemap` → `ZoneMap` descriptor named `idx_<table>_<field>_zm`

## Schema conversion

| `.axion` | `TableSchema` / `AxionManifest` |
| --- | --- |
| `int/float/bool/text/blob/date/timestamp` | `ColumnType::{Int,Float,Bool,Text,Blob,Date,Timestamp}` |
| `type?` nullable | `ColumnDef.nullable = true` (`@pk` forced non-null) |
| `@pk` | `primary_key = true`, `unique = true`, `pk_idx`; non-PK unique constraint semantics |
| `@unique` | `ColumnDef.unique = true` + `__uniq_<table>_<field>` btree descriptor/index |
| `@index` | `idx_<table>_<field>` non-unique btree schema index + manifest descriptor |
| `@index(...)` / model `@index` | descriptor; btree kinds also add `IndexDef` to `TableSchema` |
| `@default` | typed `ColumnDef.default = Some(Value::...)` |
| layout/policies/projections/replication/tiering/retention/extensions | matching `TableEntry` descriptors |

TableSchema ids are assigned deterministically by sorted table name; index ids
are assigned after sorting indexes by name. Descriptor lists are sorted by
name. Manifest encoding/validation therefore yields identical bytes and
fingerprints for equal schemas regardless of model/annotation insertion order
(column order and field order remain significant).

Model names are converted to snake_case table names (`User` → `user`, matching
generated Rust); two models mapping to the same table name are rejected.

## SQL DDL subset

`compile_sql_ddl` executes SQL DDL in a fresh deterministic `SimEnv`
`TableEngine` and captures the resulting catalog schemas. This reuses the
engine SQL parser, so supported DDL matches the engine subset: `CREATE TABLE`
with primary key, `NOT NULL`/`NULL`, `DEFAULT`, `UNIQUE`, `CHECK`,
`FOREIGN KEY`, `GENERATED ... STORED`, column `COLLATE`, plus
`CREATE [UNIQUE] INDEX` on a single column including index `COLLATE`. All tables default to `TableLayout::Row`; `generated_rust` is
empty for SQL input. Non-DDL statements do not contribute tables; sources
that create no tables or are malformed are rejected.

## Applying manifests

`apply_manifest(&mut engine, &manifest)` validates the manifest, preflights
compatibility, creates missing tables (columns, checks, foreign keys, valid
time), and creates non-auto single-column indexes (preserving explicit
collations). Existing tables must be structurally compatible including column
and index collations (ids ignored); applying twice is idempotent.
Composite indexes and manifest-only descriptors (fulltext/vector/zonemap
metadata, projections, policies, replication/tiering/retention) are not
materialized into `TableEngine`; composite physical indexes return
`CompileError::Unsupported`.

## Workload advisor, query history, and durable jobs

`WorkloadStats` holds deterministic counters: `table_scans`, `writes`,
`deletes`, `cold_reads` (per-table `BTreeMap`s), plus `column_reads` and
`filters` (per-table, per-column `BTreeMap`s). `merge` adds counters
saturating; `record_sql`/`analyze_sql` extract table scans, writes/deletes,
projection/filter columns, and filter predicates from SQL heuristically.

`QueryHistory` is a bounded deterministic FIFO ring (`capacity` in
`1..=1_000_000`, default 256) of `QueryRecord { seq, sql }` (SQL truncated to
4096 chars). `WorkloadTracker { stats, history }` records SQL into both.
`suggest` returns sorted deterministic `Recommendation { table, change, reason }`
values:

- `SetLayout`: `reads >= 1000` and `writes * 4 <= reads` on a row table →
  `Hybrid`, or `Columnar` when `writes == 0 && reads >= 10_000` (lakehouse and
  existing columnar layouts are left alone).
- `SetTiering`: `cold_reads >= 1000` requests hot/warm/cold tiering metadata
  when not already set to that descriptor.
- `AddIndex`: filter count `>= 100` on a column with no covering index/PK.
  B-tree/zone-map single-column recommendations also add a physical
  `TableSchema` index so `apply_manifest` materializes them; composite/fulltext/
  vector descriptors remain metadata-only.
- `AddProjection`: read-heavy table (`>= 1000` scans) with at least two columns
  having `>= 100` reads each (up to four, schema column order) and no matching
  columnar projection.
- `Compact`: `deletes >= 1000` on a table (runtime-only; does not mutate the
  manifest).

`apply_recommendations` clones and mutates the manifest then validates it;
callers can encode/decode for round-trip checks. This is a conservative
heuristic, not a cost-model optimizer.

### Durable job model (`axion_compiler::AdvisorState`)

`AdvisorState` (pure, std-only, canonical checksummed `AXAD` v1 envelope,
`AdvisorState::encode/decode`) stores the active manifest, workload stats,
bounded query history, jobs, logical tick, and bounded audit ring. Job states:
`Pending -> Building -> (chunked progress) -> Validating -> Activating -> Active`,
with `Cancelled` (pre-activation cleanup), `RolledBack` (active change rolled
back), and `Failed` (validation/activation failure with cleanup). Each job
records `total_units`, `completed_units`, `chunk_units`, `steps`, timestamps
(logical ticks), error/fingerprint, rollback manifest, and bounded per-job
audit. Jobs validate recommendations against the active manifest and reject
duplicate in-flight/active identical changes.

The facade (`axion` feature `compiler`) persists state atomically to
`<data_dir>/advisor.state` via `OsEnv` (memory handles keep it in-memory) and
drives jobs only through explicit deterministic steps, with no background
thread:
`advisor_plan`, `advisor_apply`, `advisor_create_job`, `advisor_step`,
`advisor_run`, `advisor_status`, `advisor_job`, `advisor_cancel`,
`advisor_audit`, `advisor_stats`, `advisor_history`, `advisor_record_sql`,
`advisor_record_stats`, and `advisor_manifest`. Successful facade `execute_sql`
calls automatically feed the bounded history/stats (best-effort sidecar write;
never fails committed SQL). Validation runs preflight without mutation before
activation; activation re-runs idempotently after crash/restart (persisted
state resumes from `Building`/`Validating`/`Activating`). Cancel before
activation cleans up job state; cancel of an active/activating manifest change
drops newly created physical indexes, clears a newly materialized hybrid
projection sidecar when rollback no longer requests one, and restores the
previous active manifest; active compaction is not reversible. A job cannot
roll back if a newer active manifest change has superseded it.

## Facade integration (`axion` feature `compiler`)

The default `axion` embedded build remains dependency-free over the kernel path
crates; enabling Cargo feature `compiler` adds optional path dependency
`axion-compiler` and re-exports it as `axion::compiler`. Facade APIs:

```rust
use axion::{Axion, manifest::AxionManifest};

let report = axion::compiler::compile_schema(include_str!("app.axion"))?;
let bytes = report.manifest.encode()?;
let manifest = AxionManifest::decode(&bytes)?;   // manifest file round-trip

// open_with_manifest validates the manifest and active `embedded` profile
// before opening/applying; mismatched or unprecompiled capabilities fail closed.
let mut db = Axion::open_with_manifest("./app", &manifest)?;
db.validate_manifest(&manifest)?;                // structural + profile check
db.apply_manifest(&manifest)?;                   // idempotent for compatible catalogs
db.execute_sql("INSERT INTO widget ...")?;       // compiled schema is live
// For another profile: open_with_profile(path, "search")?.apply_manifest(&m)?;
```

- `Axion::open_with_manifest(path, &AxionManifest)` — creates the disk
  database (default `embedded` profile), creates missing tables/valid indexes,
  and fails closed before opening on structural/capability errors.
- `Axion::open_memory_with_manifest(seed, &AxionManifest)` — deterministic
  in-memory equivalent.
- `Axion::apply_manifest(&mut self, &AxionManifest)` — validates structure and
  the handle's active profile/capabilities, then delegates to
  `axion_compiler::apply_manifest` for either the disk or memory engine.
- `Axion::validate_manifest(&self, &AxionManifest)` — structural validation
  plus `Capabilities::validate_manifest` against the handle's profile
  (`UnsupportedCapability`/`CapabilityNotEnabled`/`UnknownCapability`).
- `apply_manifest` errors map to existing `AxionError::Manifest` or
  feature-gated `AxionError::Compiler`; no dependency cycle is introduced
  (`axion-compiler` does not depend on `axion`).
- Successful `apply_manifest` stores the active manifest in the durable advisor
  state used by `advisor_manifest`/`advisor_plan` across reopens. Manifest
  application now preflights (`preflight_manifest_application`) and applies
  additive single-column B-tree/zone-map indexes (schema indexes plus manifest
  descriptors) to existing compatible tables via `create_index`/
  `create_zone_map_index`; dropping/altering an existing index or table column
  mismatch fails closed. Hybrid layout/projection hints still materialize
  `.axcol` projections only when the `hybrid` capability/profile is active.

## CLI

```sh
# Existing typed Rust generation is unchanged (`--out` or stdout):
axion compile app.axion --out app_gen.rs

# Also/instead emit and validate the binary AxionManifest v1:
axion compile app.axion --out app_gen.rs --manifest-out app.mf --profile embedded
axion compile app.axion --manifest-stdout > app.mf
axion manifest validate app.mf [--profile embedded]
axion manifest migrate app.mf --out app.v1.mf [--json]
axion schema apply --data-dir ./app --manifest app.mf [--profile embedded]
axion advisor plan --data-dir ./app [--stats stats.json] [--json]
axion advisor apply --data-dir ./app [--stats stats.json] [--table t] [--kind index]
                    [--chunk 256] [--steps N | --run] [--json]
axion advisor status --data-dir ./app [--job 1] [--json]
axion advisor step --data-dir ./app --job 1 [--steps N] [--json]
axion advisor cancel --data-dir ./app --job 1 [--json]
```

- `axion compile` keeps emitting generated Rust to stdout (or `--out`).
  `--manifest-out <path>` writes canonical manifest bytes; `--manifest-stdout`
  writes only the binary manifest to stdout (status messages move to stderr).
  `--profile <list>` parses/validates a compiled profile and checks manifest
  capabilities against it; without `--profile` capabilities are checked
  against the capabilities compiled into the CLI binary. Unknown/uncompiled/
  profile-disabled capabilities fail closed before writing manifest output.
- `axion manifest validate <path> [--profile <list>]` strictly decodes and
  validates a manifest (same capability checks), exiting non-zero on malformed
  bytes or capability mismatch.
- `axion schema apply --data-dir <dir> --manifest <path> [--profile <list>]`
  opens the facade with the profile (default `embedded`), applies the manifest
  (creating missing tables/indexes, rejecting incompatible existing tables and
  composite physical indexes), checkpoints, and exits non-zero on any failure.
  Applying the same manifest again is idempotent; existing data is preserved.
  Additive manifest B-tree/zone-map indexes are created on compatible existing
  tables; removed/altered engine indexes fail closed.
- `axion manifest migrate <path> [--out <file>] [--json]` runs the explicit
  manifest envelope migration pipeline (`AxionManifest::decode_with_migration`/
  `migrate`; v1 is current so it is canonical/no-op), writes canonical bytes
  when `--out` is set, and fails closed on unknown/future/zero versions.
- `axion advisor plan|apply|status|step|cancel` drives the durable facade
  advisor state; `--stats <file.json>` accepts strict JSON with only
  `table_scans`, `writes`, `deletes`, `cold_reads`, `column_reads`, `filters`
  (`{table: u64}` / `{table: {column: u64}}`; unknown keys/wrong types fail
  closed) and merges counters into the persisted state. `apply` creates jobs
  for current recommendations (optionally filtered by `--table`/`--kind`),
  `--chunk` sets progress units, `--steps N`/`--run` execute steps after
  creation; `--json` emits deterministic JSON.

## Manifest migration framework

`axion-manifest` keeps the v1 wire layout unchanged (`"AXMF" | version u16=1 |
payload_len | payload | crc32c`). `AxionManifest::SUPPORTED` versions are
listed in `SUPPORTED_MANIFEST_FORMAT_VERSIONS = &[1]`; decoding runs through
`decode_with_migration`, which inspects the envelope version, fails closed
(`UnsupportedVersion`) for version 0, unknown, or newer versions, verifies the
checksum, and applies the ordered `MIGRATIONS` chain for older supported
versions before canonical payload decode/validation. The chain is intentionally
empty at v1; future breaking payload changes append a `from -> to` migration
step and bump `MANIFEST_FORMAT_VERSION`, while old v1 manifests remain
readable/migratable. Materialized projections with `TableLayout::Row` are
rejected by manifest validation.

## Limits / not yet wired

- Generated Rust covers table CRUD/typed lookups; policies/replication/
  retention metadata remain manifest metadata (not enforced by the SQL
  planner/executor). Hybrid layout/projection hints materialize warm `.axcol`
  projections only when the `hybrid` profile/capability is active; layout and
  projection metadata alone are not read by the non-hybrid SQL planner.
- SQL DDL annotations/policies/layouts beyond engine DDL are not expressible
  in SQL yet.
- Manifest migration has no historical format to transform yet (v1 is the
  oldest/current format); the pipeline/registry is ready for the next format
  bump and fails closed on unknown versions.
- Advisor rules are heuristic, not cost-model driven. Physical `TableEngine`
  `create_index` builds an index atomically during activation; job progress
  models deterministic row-unit backfill planning/validation in `chunk_units`
  chunks and is crash-resumable/idempotent at activation, but it is not a
  truly incremental concurrent index writer. There is no background thread;
  callers drive `advisor_step`/`advisor_run`.
- Query stats/history auto-collection is in-memory plus best-effort atomic
  sidecar persistence after SQL (non-compiler default builds do not collect);
  failed sidecar writes do not fail committed SQL. Active manifest metadata may
  lag SQL DDL until `apply_manifest` is called again.
- `apply_manifest` does not reconstruct composite physical indexes,
  full-text/vector indexes, or policies/replication/retention in the row engine.
- Active compaction jobs cannot be rolled back; layout/projection rollback on
  hybrid clears newly materialized projections but does not undo derived cold
  lakehouse artifacts (none are created by manifest apply).

## Verification

`cargo test -p axion-compiler` covers all field types/defaults/nullability,
PK/unique/index mapping, all descriptors, deterministic canonical output and
fingerprints, manifest encode/decode/validate round-trip, generated Rust
fixture compatibility, malformed/duplicate/invalid schema rejection, SQL DDL,
capability fail-closed checks, engine application (including idempotent
re-apply, additive manifest indexes, dropped-index/conflict/composite
rejection), advisor suggestions (layout/tiering/index/projection/compaction),
bounded query history/SQL analysis, and durable advisor-state round-trip/
tamper/version rejection. `cargo test -p axion-manifest` adds migration
pipeline/no-op canonical v1, fail-closed future/zero versions, and materialized
row-projection validation. `cargo test -p axion --features compiler` (and
`--all-features` including hybrid) covers manifest open/apply/reopen, SQL DDL
round-trip, capability/profile mismatch fail-closed, malformed/incompatible
manifests, facade SQL stats/history collection, bounded ring, job
lifecycle/restart/activation-crash resumption, pre-activation cancel,
active-index rollback, validation-failure cleanup, and hybrid layout
projection rollback. `cargo test -p axion-cli --test compiler_cli` covers
compile→manifest file/stdout→validate→schema apply→reopen, profile mismatch,
malformed manifests, incompatible re-apply, manifest migrate, advisor
plan/apply/status/step/cancel JSON lifecycle and strict stats rejection, and
help text; existing compile/codegen tests remain unchanged.


## Hybrid layout/projection hints

`@layout(hybrid|columnar|lakehouse)` and materialized `@projection(...)` descriptors are
preserved in the manifest and validated by the compiler. When the `axion` facade is built
with feature `hybrid` and the active profile includes capability `hybrid`,
`Axion::apply_manifest` materializes a warm `.axcol` projection for affected tables
(and `open_with_manifest` selects profile `hybrid` automatically when the manifest
requests capability `hybrid`). Materialization is explicit on `apply_manifest`; later writes
leave the projection stale until `refresh_hybrid`/auto-refresh policy repairs it.
