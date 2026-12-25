# Axion Schema/Workload Compiler (Phase 3)

Status: prototype implemented (2026-12-25) in `crates/axion-compiler`
(std-only; depends only on workspace path crates `axion-codegen`,
`axion-manifest`, `axion-schema`, `axion-hal`). It compiles `.axion` schemas
(and a SQL DDL subset) into a deterministic `AxionManifest`, generated typed
Rust, and a compile report; it also includes a minimal manifest applier and
deterministic workload advisor prototype. See [adaptive-plan.md](adaptive-plan.md)
for remaining Phase 3 work.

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
`FOREIGN KEY`, `GENERATED ... STORED`, plus `CREATE [UNIQUE] INDEX` on a
single column. All tables default to `TableLayout::Row`; `generated_rust` is
empty for SQL input. Non-DDL statements do not contribute tables; sources
that create no tables or are malformed are rejected.

## Applying manifests

`apply_manifest(&mut engine, &manifest)` validates the manifest, preflights
compatibility, creates missing tables (columns, checks, foreign keys, valid
time), and creates non-auto single-column indexes. Existing tables must be
structurally compatible (ids ignored); applying twice is idempotent.
Composite indexes and manifest-only descriptors (fulltext/vector/zonemap
metadata, projections, policies, replication/tiering/retention) are not
materialized into `TableEngine`; composite physical indexes return
`CompileError::Unsupported`.

## Workload advisor prototype

`WorkloadStats` holds caller-supplied deterministic counters:
`table_scans`, `writes`, `column_reads`, `filters` (all `BTreeMap`s keyed by
table, then column). `suggest` returns sorted, deterministic `Recommendation
{ table, change, reason }` values:

- `SetLayout`: `reads >= 1000` and `writes * 4 <= reads` on a row table →
  `Hybrid`, or `Columnar` when `writes == 0 && reads >= 10_000` (lakehouse and
  existing columnar layouts are left alone).
- `AddIndex`: filter count `>= 100` on a column with no covering index/PK.
- `AddProjection`: read-heavy table (`>= 1000` scans) with at least two columns
  having `>= 100` reads each (up to four, schema column order) and no matching
  columnar projection.

`apply_recommendations` clones and mutates the manifest then validates it;
callers can encode/decode for round-trip checks. This is a conservative
heuristic prototype, not a cost-model optimizer; online build/backfill/cancel
and stats-collection plumbing remain future work.

## CLI note

`axion-cli`'s existing `axion compile <schema.axion>` remains the typed Rust
generator (`--out`). Manifest compilation is available as the library API above
so a concurrent CLI branch can add `--manifest-out`/`--profile` flags without
conflict; no CLI files were modified here.

## Limits / not yet wired

- Generated Rust covers table CRUD/typed lookups; annotation-driven
  layouts/projections/policies/replication/tiering/retention are manifest
  metadata only and are not yet consumed by the SQL planner/executor.
- SQL DDL annotations/policies/layouts beyond engine DDL are not expressible
  in SQL yet.
- No manifest migration tooling beyond v1 format versioning (future format
  changes bump the version and fail closed).
- Advisor rules are heuristic, offline, and do not build/drop indexes online.
- `apply_manifest` does not reconstruct physical composite indexes or
  manifest-only descriptors in the row engine.

## Verification

`cargo test -p axion-compiler` covers all field types/defaults/nullability,
PK/unique/index mapping, all descriptors, deterministic canonical output and
fingerprints, manifest encode/decode/validate round-trip, generated Rust
fixture compatibility, malformed/duplicate/invalid schema rejection, SQL DDL,
capability fail-closed checks, engine application (including idempotent
re-apply and conflict/composite rejection), and advisor suggestions/apply.
`cargo test -p axion-codegen` retains existing generated-code snapshots and
adds extended-syntax/default emission coverage.
