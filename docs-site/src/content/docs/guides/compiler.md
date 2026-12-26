---
title: Compiler, manifest & advisor
description: Compile .axion schemas or SQL DDL into a canonical AxionManifest, generate typed Rust, apply manifests and run durable workload advisor jobs.
---

`axion-compiler` turns declarative schema descriptions into a deterministic, versioned
`AxionManifest` v1 and generated Rust. It is a std-only crate that depends only on workspace
path crates (`axion-codegen`, `axion-manifest`, `axion-schema`, `axion-hal`).

## The pieces

- **`.axion` schema DSL** (extended from `axion-codegen`): models/fields keep legacy syntax,
  plus line-oriented annotations for layout, indexes, projections, RLS policies, replication,
  tiering, retention, defaults and graph descriptors.
- **SQL DDL compilation:** a supported DDL subset compiles into the same manifest/capability
  checks.
- **Canonical `AxionManifest` v1:** deterministic encoding with CRC32C checksum/fingerprint,
  strict validation, forward-compatible extension maps, versioned migration support.
- **Typed Rust codegen:** generated types/APIs via `axion-codegen`.
- **Capability validation:** requested manifest capabilities must be compiled; missing ones
  fail closed.
- **Manifest application:** apply a manifest to a live `TableEngine`/facade data directory.
- **Workload advisor:** bounded query history/workload statistics drive deterministic
  recommendations (layout/tiering/index/projection/compaction), with durable advisor state
  (`<data-dir>/advisor.state` on disk) and job lifecycle commands.

## Example schema

```text
@capability(embedded)
@capability(search)

model Widget {
    @layout(hybrid)
    @projection(name = "widget_analytics", columns = [id, title, price],
                layout = columnar, materialized = true)
    @retention(max_rows = 1000, erase_on_delete = true)

    id: int @pk
    title: text
    price: float @default(1.5) @index
    active: bool @default(true)
    embedding: float @vector(dim = 3, metric = cosine)
}
```

The exact DSL/annotation grammar, generated-code rules, manifest schema and warning/error
semantics are documented in [`docs/compiler.md`](https://github.com/fnprog/axiondb/blob/main/docs/compiler.md).

## CLI

```sh
# compile schema -> generated Rust and/or manifest
axion compile schema.axion --out generated.rs --manifest-out schema.mf \
  --profile server,search

# validate / migrate manifests
axion manifest validate schema.mf --profile server,search
axion manifest migrate schema.mf --out schema.v1.mf --json

# apply manifest to an existing data directory
axion schema apply --data-dir ./axion_data --manifest schema.mf --profile server

# workload advisor
axion advisor plan --data-dir ./axion_data --json
axion advisor apply --data-dir ./axion_data --kind index
axion advisor status --data-dir ./axion_data --json
axion advisor cancel --data-dir ./axion_data --job 1 --json
```

The facade exposes an optional `compiler` Cargo feature with manifest-driven
`open_with_manifest` / `apply_manifest` / `validate_manifest`; the default embedded build
stays dependency-free.

## What is real vs. roadmap

Implemented and tested:

- deterministic compilation, manifest encode/decode/checksum/fingerprint and fail-closed
  validation;
- typed Rust generation from `.axion`;
- capability/profile validation and manifest application;
- bounded query history/workload stats, advisor suggestions, durable advisor state and job
  commands (`plan`/`apply`/`status`/`step`/`cancel`), and `manifest migrate`;
- graph descriptor/capability emission via `@graph(...)`.

Still in progress (the runtime consumes only parts of the manifest today):

- planner/executor consumption of all manifest layouts, projections, index descriptors and
  policies;
- SQL DDL annotation extensions beyond the supported subset;
- complete stats collection/backfill and online advisor build for every recommendation kind;
- manifest migration semantics beyond the current v1 tooling.

`AxionManifest` is described as the compile-time contract, not yet a promise that every
descriptor changes runtime behavior. See
[`docs/compiler.md`](https://github.com/fnprog/axiondb/blob/main/docs/compiler.md),
[`docs/facade.md`](https://github.com/fnprog/axiondb/blob/main/docs/facade.md), and
[`docs/adaptive-plan.md`](https://github.com/fnprog/axiondb/blob/main/docs/adaptive-plan.md)
for the exact status.
