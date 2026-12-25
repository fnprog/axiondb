# Embedded Document Store (`axion-doc`)

`axion-doc` is a small MongoDB-style embedded document layer over the same
WAL/MVCC `LsmStore` the SQL engine uses. It has no dependency on `axion-schema`
and shares its canonical JSONB codec (`axion-json`) with future SQL JSONB support.

```rust
use axion_doc::DocStore;
use axion_hal::{FaultConfig, SimEnv};
use axion_json::parse;

let mut env = SimEnv::new(1, FaultConfig::lossless());
let mut db = DocStore::open(&mut env, "app")?;
db.create_index("users", "profile.city")?;

let id = db.insert("users", parse(r#"{"name":"ana","profile":{"city":"Paris"}}"#)?)?;
let found = db.find("users", &[("profile.city", "Paris".into())])?;
```

## Semantics

- Collections are created implicitly on insert; document must be a JSON object.
- `_id` is a non-empty string. Omit it on insert to get a deterministic
  24-hex-character auto ID; the counter is persisted atomically with the document.
- Documents are stored as canonical JSONB: sorted object keys, normalized `-0.0`,
  and order-preserving encoding (`null < false < true < int < float < string < array < object`).
  `Int` and `Float` remain distinct types.
- `create_index(collection, path)` indexes a dotted field path (`profile.city`,
  `items.0.id`) and backfills existing docs. Missing fields are not indexed.
  Index entries use the JSONB value bytes as the ordered key prefix.
- `find` matches every `(path, value)` equality filter and returns docs ordered by
  `_id`. It uses the first matching indexed path, then re-checks all filters.
- `replace` updates index entries atomically; `delete` removes them. `create_index`,
  `drop_index`, and insert/replace/delete are single atomic `WriteBatch` frames.
- `open` defaults to `SyncPolicy::Always` (fsync per commit); use `open_with_config`
  for `OnFlush`/`EveryN`.
- Transactions, isolation levels, `flush`, `checkpoint`, and WAL replay on reopen are
  inherited directly from `LsmStore`. Same determinism and crash-safety model as the
  rest of AxionDB (testable under `SimEnv`).

## Current limits

- Equality filters only (no range/operator/array-multikey indexes yet); arrays are
  indexed as a whole value.
- No update operators (`$set` etc.) — `replace` swaps the whole document.
- No aggregation, sort, projection, or pagination yet.
- Language bindings (Go/Python/Node) are not wired yet; this crate is the Rust core.

# SQL JSONB (`axion-schema`)

The same `axion-json` codec backs a strict `JSONB` SQL column type (oid 3802).
`JSON` is accepted as a type alias. Text literals coerce to JSONB on insert/cast,
invalid JSON is rejected, and JSONB round-trips through the row codec and WAL.

Supported operators and functions:

- `doc -> 'key'` / `doc -> 1` — JSONB field or array element (`Value::Jsonb` or SQL NULL)
- `doc ->> 'key'` — field as SQL TEXT (JSON null becomes SQL NULL, strings unquoted)
- `doc #> 'a.b.0'` — dotted/array path lookup returning JSONB
- `doc #>> 'a.b.0'` — dotted/array path lookup as SQL TEXT
- `doc @> '{"a":1}'` — JSONB containment (objects recursive, arrays element-wise)
- `doc ? 'key'` — top-level object key or array string element existence (BOOL)

Example:

```sql
CREATE TABLE docs (id INT PRIMARY KEY, doc JSONB NOT NULL);
INSERT INTO docs VALUES (1, '{"a": 1, "tags": ["x", "y"]}');
SELECT doc -> 'a', doc ->> 'a', doc #> 'tags.1', doc #>> 'tags.1' FROM docs;
SELECT id FROM docs WHERE doc @> '{"a": 1}' AND doc ? 'tags';
```

JSONB path indexes: `CREATE INDEX idx ON docs (doc, 'nested.name')` backfills
and maintains one index entry per document at that path, and is used by the planner
for matching `doc -> 'path' = ...` / `doc #> 'path' = ...` equality (with JSON literal
coercion), `doc ->>` / `doc #>>` equality when the text is unambiguous, and
`doc @> '{...}'` containment carrying that path. `DROP INDEX` removes entries,
and missing paths are not indexed (like NULL keys in unique indexes).

Current limits: JSONB operators are not joined across tables by the planner beyond
the single-table index shapes above; JSONB columns are projected as UTF-8 text in
columnar/Arrow exports rather than a native JSON type.

# SQL Rich Scalar Types

- `UUID`: 16-byte value (PG oid 2950), canonical hyphenated lowercase text,
  accepts upper/lower hex and 32-hex forms on cast/insert, rejects invalid input,
  order-preserving 16-byte key encoding. `UUID '...'` literal and `'...'::uuid` cast.
- `TIMESTAMPTZ` / `TIMESTAMP WITH TIME ZONE`: UTC microsecond instant (PG oid 1184),
  parses `Z` and numeric `±HH[:MM]` offsets and normalizes to UTC, formats with
  `+00`. Casts to/from `TIMESTAMP` treat plain timestamps as UTC. `TIMESTAMP WITH
  OUT OF TIME ZONE` explicit spelling accepted. `TIMESTAMPTZ '...'` literal.

Round-trips through row codec, key/order encoding, WAL, PGWire text+binary and COPY,
SQL HTTP JSON, CDC JSON, sync/graph/search snapshots, E2EE, columnar/lakehouse/Arrow
(exported as text/timestamp as noted).

Deterministic scalar functions: `gen_random_uuid()` (RFC 4122 v4 bits from the HAL
`DeterministicRng`, seeded per engine statement so identical runs reproduce the same
UUID sequence) and `now()` (engine-open HAL virtual clock snapshot divided to
microseconds; use `env.advance_time` before opening/closing time is captured at open).
Both return `UUID` / `TIMESTAMPTZ` and work in SELECT expressions and `INSERT ... SELECT`.

Arrays: `T[]` column type (`ColumnType::Array`, PG oid 1009), `ARRAY[...]` literals
and scalar expressions (`ARRAY[col, 'x']`), `{a,b}` text literal coercion/cast,
`@>` array containment (all right elements present in left, recursive arrays),
order-preserving key encoding, row/WAL round-trip, PGWire text/COPY, SQL HTTP JSON,
and downstream snapshot/sync/CDC/columnar/Arrow text adapters. `CREATE INDEX idx ON t
(array_col)` is a multikey index: one key per distinct non-null element, maintained on
insert/update/delete, and used by the planner for `col @> ARRAY['x']` (first element
lookup as a superset, residual predicate re-checked). Unique multikey array indexes are
rejected.

Expression indexes: `CREATE INDEX idx ON t (lower(col))` / `upper(col)` on TEXT
columns, backfilled and maintained atomically, and used by the planner for
`lower(col) = '...'` / `upper(col) = '...'` equality. Schema format v10 adds
`IndexDef.expr_func` with v1–v9 decode compatibility.

`INET` / `CIDR` types: IPv4/IPv6 address with optional `/prefix` (PG oid 869, canonical
compressed text, family+address+prefix order-preserving key/row codec, strict casts,
literals, PGWire text+binary/COPY, SQL HTTP, downstream snapshot/sync/CDC/columnar text
adapters). `inet` and `cidr` type names map to the same structured value.

Zone-map skip indexes: `CREATE INDEX idx ON t USING ZONEMAP (col)` (non-unique
single-column). No key entries are written; the planner uses persisted `ANALYZE TABLE`
min/max stats to return `ScanPlan::ZoneMapSkip` when equality/range/IN bounds are
disjoint from `[min, max]`. Stats are invalidated by writes as before, so re-run
`ANALYZE TABLE` after large append batches.

# Declarative Partitioning (Phase 3 slice)

- `CREATE TABLE parent (...) PARTITION BY RANGE|LIST|HASH (col)` marks a partitioned
  parent (single key column).
- `CREATE TABLE child PARTITION OF parent FOR VALUES ...` creates a child table with
  the parent's column definitions and stores its bound:
  - `FOR VALUES FROM (low) TO (high)` (`MINVALUE`/`MAXVALUE` accepted, lower inclusive
    upper exclusive),
  - `FOR VALUES IN (v1, v2, ...)`,
  - `FOR VALUES WITH (MODULUS n, REMAINDER r)`.
- `INSERT INTO parent ...` routes each row to the matching child by partition key
  (range/list/hash FNV of the key encoding), erroring if no partition matches.
- `SELECT ... FROM parent` unions child scans with conservative partition pruning from
  top-level equality/range predicates on the key column; global ORDER BY/LIMIT/OFFSET
  work across the union. Aggregates, GROUP BY, DISTINCT, joins, and temporal clauses on
  a parent are rejected.
- Child tables are normal tables; querying them directly works.

Current limits: UPDATE/DELETE on parents, multi-column keys, ATTACH/DETACH PARTITION
DDL, and aggregate pushdown across partitions are not implemented yet. Partition
metadata is stored under `__cat:part:` / `__cat:partc:` keys (no schema-format bump).
