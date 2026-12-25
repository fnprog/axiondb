# `axion-graph` — Property Graph Capability

Status: std-only capability crate in `crates/axion-graph` (workspace member), wired into the
`axion` facade behind optional feature `graph` and into `axion-manifest`/`axion-compiler`
descriptors. It is the TOGET/Kuzu-inspired property-graph slot: deterministic typed
nodes/edges, CSR adjacency indices, graph algorithms, and versioned checksummed snapshots over
the HAL `Environment`. It has path dependencies only on `axion-hal` and `axion-schema` (no
external dependencies, no wall clock, no OS entropy, no direct OS I/O, no nondeterministic
iteration). A bounded, read-only SQL/PGQ subset (`MATCH ... RETURN ...` and
`CALL GRAPH.<algorithm>(...)`) is implemented in `axion-graph::pgq`; see [SQL/PGQ
subset](#sqlpgq-subset) for the exact grammar and limits. Mutations and full Cypher/SQL
DDL/DML stay on the typed `Graph` API.

## Model and API

`Graph` stores `Node` and `Edge` records in `BTreeMap`s keyed by `GraphId` (`Int(i64)` or
non-empty `Str(String)`). Integer ids sort before string ids. Node labels and edge type
labels are non-empty strings; properties are `BTreeMap<String, axion_schema::Value>` with
all `Value` variants supported (`Null`, `Int`, `Float`, `Bool`, `Text`, `Blob`, `Date`,
`Timestamp`). Property keys must be non-empty and float values must be finite; `-0.0` is
canonicalized to `+0.0` at insertion so snapshots and equality are deterministic.

```rust
use std::collections::BTreeMap;
use axion_graph::{Direction, Graph, GraphId, NodeFilter, TraversalOptions};
use axion_schema::Value;

let mut g = Graph::new();
g.add_node(1i64, "Person", BTreeMap::from([("age".into(), Value::Int(30))]))?;
g.add_node(2i64, "Person", BTreeMap::new())?;
g.add_node("acme", "Company", BTreeMap::new())?;
g.add_edge("e1", "KNOWS", 1i64, 2i64, BTreeMap::new())?;
g.add_edge("e2", "WORKS_AT", 1i64, "acme", BTreeMap::new())?;

let start = GraphId::Int(1);
let out = g.neighbors(&start, Direction::Out, Some("KNOWS"), None, None)?;
let traversal = g.bfs(&start, &TraversalOptions::new(3).with_edge_label("KNOWS"))?;
g.save(&mut env, "graphs/main.snap")?;
let reopened = Graph::load(&mut env, "graphs/main.snap")?;
```

Mutation APIs return `GraphResult<T>` (`GraphError`):

- `add_node`, `add_edge`, `set_node_label`, `set_node_properties`, `set_edge_label`,
  `set_edge_properties`.
- `delete_edge`; `delete_node` fails with `ReferentialIntegrity { node, incident_edges }`
  while incident edges exist; `delete_node_cascade` removes the node and all incident edges
  (returned in ascending edge id order). Deletes are physical tombstones: adjacency caches
  are invalidated and rebuilt without stale entries, and ids may be reused after deletion.
- Validation: duplicate ids, dangling endpoints, empty labels/string ids, empty property
  keys, and non-finite floats are rejected deterministically.

All query methods take `&mut self` because CSR/label caches are built lazily after mutations
and discarded on the next mutation (`version` increments; `indices_ready`/`stats` expose
state). `rebuild_indices` forces the rebuild.

## Deterministic ordering and adjacency

CSR caches hold dense node slots in ascending `GraphId` order, with global and per-edge-label
outgoing and incoming CSRs. Adjacency order is `(neighbor node id, edge id)`; label indexes
(`node_ids_by_label`, `edge_ids_by_label`) are sorted by id. Self-loops and parallel edges
are allowed; `neighbors`/traversals deduplicate parallel edges to the same neighbor by
default, while `outgoing_edge_ids`/`incoming_edge_ids` retain every edge in CSR order.
`Direction::Both` merges outgoing then incoming edges and sorts/deduplicates by
`(neighbor, edge id)`.

`NodeFilter` supports optional label plus property predicates (`Eq`, `Ne`, `Exists`) over
node properties. Missing properties are treated as `Null` for `Eq`/`Ne`; `Exists` means the
key is present. Value equality is strictly typed (`Int(1) != Float(1.0)`).

## Queries and algorithms

- `neighbors(node, direction, edge_label, node_filter, limit)` — distinct 1-hop nodes sorted
  by id; `limit(0)` returns empty.
- `bfs` / `dfs` — max depth, direction, edge label, node filter, and limit. BFS order is
  level-order with deterministic adjacency; DFS is standard pre-order using deterministic
  adjacency. The start node is always included; the node filter applies to discovered nodes.
- `shortest_path` — unweighted BFS shortest path (cost = hops); equal-length choices resolve
  deterministically through adjacency order. Node filter applies to all nodes except start.
- `shortest_path_weighted` — deterministic Dijkstra with non-negative integer/float edge
  weights (missing/null uses `WeightSpec::default`; negative/non-numeric/non-finite values
  return `InvalidWeight`). Heap order is `(cost, node id)`; equal-cost ties keep the first
  path discovered.
- `weak_components` — undirected connected components; `strong_components` — Kosaraju SCCs
  over directed edges. Components and the component list are sorted by node id. Optional
  node filter restricts the subgraph.
- `page_rank` — deterministic power iteration with `PageRankConfig { damping,
  max_iterations, tolerance }`; dangling nodes distribute uniformly; returns `(id, score)`
  sorted by descending score then ascending id. Parallel edges count separately; optional
  edge-label and node filters select the subgraph.
- `triangle_count` — undirected simple-graph triangles (self-loops/parallel edges ignored)
  using degree/id orientation and sorted intersection; optional node filter.

## Persistence and tamper rejection

`Graph::encode_snapshot` emits a canonical byte format independent of insertion order:

```
offset  size  field
0       4     magic 0x41584752 ("AXGR" as a u32, little-endian)
4       1     version = 1
5       3     reserved = 0
8       8     payload length (u64 LE)
16      4     CRC32C(payload) (Castagnoli, u32 LE)
20      ..    payload (nodes sorted by id, then edges sorted by id; props sorted by key)
```

`decode_snapshot` fails closed on bad magic, unsupported version (future versions are
rejected), non-zero reserved bytes, truncated/oversized declared lengths, trailing bytes,
CRC32C mismatch, invalid UTF-8, unknown tags, duplicate ids/keys, dangling edges, and invalid
labels/values. Encoding is deterministic and round-trips exactly.

`Graph::save(env, path)` writes `{path}.tmp`, truncates/writes/`sync_all`s through the HAL,
then atomically renames over `path`; failures remove the temp file and leave an existing
snapshot untouched. `Graph::load(env, path)` reads through the HAL and validates the full
snapshot. Both `SimEnv` (crash/torn-write/fault-injection disk) and `OsEnv` (reopened on-disk
directory) are covered by tests.

## SQL/PGQ subset

`axion_graph::pgq` (re-exported as `axion_graph::execute_graph_sql` and
`axion_graph::plan_graph_sql`) implements a deterministic, std-only, read-only subset. It
never mutates the graph. All parse/validation/runtime failures are `GraphError::Sql(String)`.

### Grammar (case-insensitive keywords, ASCII identifiers)

```ebnf
statement       = match_query | call_query ;          (* optional single trailing `;` *)
match_query     = "MATCH" pattern [ "WHERE" bool_expr ]
                  "RETURN" return_item { "," return_item }
                  [ "ORDER" "BY" order_item { "," order_item } ]
                  [ "LIMIT" uint ] ;
pattern         = node_pattern { edge_pattern node_pattern } ;
node_pattern    = "(" [ ident ] [ ":" ident ] [ prop_map ] ")" ;
edge_pattern    = "-[" [ ident ] [ ":" ident ] [ prop_map ] "]" "->"   (* outgoing *)
                | "<-[" [ ident ] [ ":" ident ] [ prop_map ] "]-"    (* incoming *)
                | "-[" [ ident ] [ ":" ident ] [ prop_map ] "]-" ;   (* undirected *)
prop_map        = "{" [ ident ":" literal { "," ident ":" literal } ] "}" ;
return_item     = value_expr [ "AS" ident ] ;
order_item      = ( value_expr | ident ) [ "ASC" | "DESC" ] ;
value_expr      = ident | ident "." ident | "id" "(" ident ")" ;
bool_expr       = bool_or ;
bool_or         = bool_and { "OR" bool_and } ;
bool_and        = bool_not { "AND" bool_not } ;
bool_not        = "NOT" bool_not | "(" bool_expr ")" | predicate ;
predicate       = operand ( ("=" | "!=" | "<>" | "<" | "<=" | ">" | ">=") operand
                          | "IS" [ "NOT" ] "NULL" ) ;
operand         = value_expr | literal ;
literal         = ["-"] number | string | "TRUE" | "FALSE" | "NULL" ;
call_query      = "CALL" "GRAPH" "." ident "(" [ literal { "," literal } ] ")" ;
```

- Strings use SQL single quotes with `''` as the only escape; backslash has no special
  meaning. Comments, parameters, quoted identifiers, `OPTIONAL MATCH`, `UNION`, `OFFSET`,
  expressions in `RETURN`/`ORDER BY` beyond the forms above, aggregation, and multiple
  statements are unsupported and fail closed. Reserved keywords (`MATCH`, `WHERE`, `AND`,
  `OR`, `NOT`, `RETURN`, `ORDER`, `BY`, `ASC`, `DESC`, `LIMIT`, `AS`, `IS`, `NULL`, `TRUE`,
  `FALSE`, `CALL`) cannot be variable/label/alias identifiers; property names after `.` or
  before `:` in `{...}` may be any identifier including those spellings.
- Pattern property maps accept only literals and match by strict typed equality
  (`value_eq`); a missing property compares equal to `NULL` (`{k: NULL}` matches missing or
  null keys). Duplicate property keys, multiple labels per element, and reusing one variable
  name for both a node and an edge are rejected. Repeating a node/edge variable in the same
  path enforces same-element equality (enables cycles and self-loops).
- Patterns are linear paths. Matching iterates starting nodes in ascending `GraphId` order
  and edges in ascending edge-id order, so row order without `ORDER BY` is deterministic.
  Parallel edges produce separate rows; an undirected self-loop is emitted once.
- `WHERE` uses SQL three-valued logic: comparisons with `NULL` (including missing
  properties) are `UNKNOWN` and filtered out; `IS NULL` / `IS NOT NULL` are explicit.
  `=` / `<>` / `!=` use strict typed equality (no int/float coercion); `< <= > >=` compare
  numeric `Int`/`Float` cross-type and same-variant values only, other type mismatches are
  false. `AND`/`OR`/`NOT` follow standard SQL `TRUE`/`FALSE`/`UNKNOWN` tables.
- `RETURN var` (bare node/edge variable) and `id(var)` project the element id as
  `Value::Int` or `Value::Text`; `var.prop` projects the property or `Value::Null`.
  Duplicate output column names are rejected (use `AS`). Output columns are named by alias
  or canonical expression text (`var`, `var.prop`, `id(var)`).
- `ORDER BY` accepts aliases, bound variables, `var.prop`, or `id(var)` (including
  non-projected properties); default is `ASC`. Ordering uses `axion_schema::cmp_value` with
  `NULL`s last for both `ASC` and `DESC`; sorting is stable with match order as tie-break.
  `LIMIT` is a non-negative integer literal (`LIMIT 0` returns zero rows).

### `CALL GRAPH.<function>(...)` signatures

Arguments are literal values only (no variables/expressions). Node ids are `Int` or
non-empty `Text`; edge labels are `Text` or `NULL`; limits are non-negative `Int` or `NULL`.

- `CALL GRAPH.NEIGHBORS(node [, direction] [, edge_label] [, limit])` — `direction` is
  `'OUT'` (default), `'IN'`, `'BOTH'`/`'UNDIRECTED'`, or `NULL`; distinct neighbors sorted
  by id. Columns: `node`.
- `CALL GRAPH.SHORTEST_PATH(from, to [, edge_label])` — unweighted BFS shortest path.
  Columns: `nodes` (array of ids), `edges` (array of edge ids), `cost` (float); no path is
  one row of three `NULL`s.
- `CALL GRAPH.PAGERANK([edge_label])` — default `PageRankConfig`; columns `node`, `score`
  in descending score/id order.
- `CALL GRAPH.TRIANGLES()` — no arguments; one row with column `triangles` (`Int`).

Weighted paths, components, and node filters are only available through the typed
`GraphQuery`/`Graph` APIs.

### Rust, facade, planner, and CLI APIs

- `axion_graph::execute_graph_sql(&mut Graph, sql) -> GraphResult<GraphSqlResult>`;
  `GraphSqlResult { columns: Vec<String>, rows: Vec<Vec<Value>> }` with `column_names()`,
  `into_query_result()`/`to_query_result()` (infers `ColumnType` from the first non-null
  value per column; all-null/empty defaults to `Text`; uses `ScanPlan::FullTableScan`).
- `axion_graph::plan_graph_sql(sql) -> GraphSqlPlan` never executes and never errors:
  supported `MATCH`/`CALL GRAPH` statements route to `Graph` via `GraphCapability::plan`
  (MATCH maps to new `GraphOperation::Match` / algorithm `pgq-pattern-match`; CALL maps to
  `Neighbors`/`ShortestPath`/`PageRank`/`TriangleCount`), while non-graph SQL and malformed
  or unsupported graph-prefixed SQL return `GraphSqlRoute::RowFallback` with a `Row`
  backend, no hint, and diagnostic messages. The row backend remains responsible for
  relational SQL and will reject unsupported property-graph syntax if it reaches it.
- Facade (`feature = "graph"`): `Axion::execute_graph_sql(&mut self, sql)` returns
  `GraphSqlResult`, `Axion::plan_graph_sql(&self, sql)` returns `GraphSqlPlan`; both enforce
  profile `graph` (`CapabilityNotEnabled("graph")`) and closed-handle checks. Queries are
  read-only and do not save the sidecar; use `graph_mut()` for mutations then call
  `save_graph()` to persist `graph.snap`.
- CLI: `axion graph query --data-dir <dir> --sql <sql> [--profile <list>]` opens the data
  dir (default profile `graph`, loading `graph.snap`), executes one read-only statement, and
  prints a tab-separated header plus rows (`NULL` as `NULL`, text quoted). `axion graph plan
  --sql <sql>` prints the planner route/backend/algorithm/reason/columns/diagnostics.
  PGWire/HTTP SQL routing for graph statements is not wired yet.

## Facade, manifest, and compiler integration

- **Facade (`axion` feature `graph`)**: `graph = ["dep:axion-graph"]` is an optional path
  dependency; the default `axion` build remains dependency-free. Capability
  `CapabilityId::Graph` (`"graph"`, status Experimental, feature gate `graph`, depends on
  `embedded`) is validated by `Profile`/`Capabilities`; requesting `graph` without the Cargo
  feature fails closed with `UnsupportedCapability`, and accessing graph APIs on an
  `embedded` profile fails with `CapabilityNotEnabled("graph")`.
- **Deterministic sidecar**: disk handles load/save the graph snapshot at
  `<data-dir>/graph.snap` (`axion::GRAPH_SNAPSHOT_FILE`) through `axion-graph`'s canonical
  CRC32C format and atomic HAL save. `open_with_profile(..., "graph")` loads the sidecar if
  present (corrupt snapshots fail open closed); `save_graph()` writes it atomically;
  `reopen()` reloads it (or resets to empty when `graph` is not enabled). `checkpoint()`
  persists only the SQL engine — call `save_graph()` for graph durability, and note unsaved
  mutations are discarded on `reopen`. Memory handles start empty and `save_graph()` returns
  `MemoryBackendNotPersistent`.
- **Facade APIs** (behind `feature = "graph"`, re-exported `axion::graph` = `axion_graph`):
  `Axion::graph() -> Result<&Graph, AxionError>`, `graph_mut()`, `save_graph()`,
  `graph_snapshot_path()`, `execute_graph_query(&GraphQuery) -> Result<GraphQueryResult,
  AxionError>`, `execute_graph_sql(&mut self, &str) -> Result<GraphSqlResult, AxionError>`,
  `plan_graph_sql(&self, &str) -> Result<GraphSqlPlan, AxionError>`, and
  `axion::{GraphQuery, GraphQueryResult, GraphSqlPlan, GraphSqlResult, GraphSqlRoute}`.
  `GraphQuery` supports exactly: `Neighbors { node, direction, edge_label, node_filter, limit }`,
  `ShortestPath { from, to, edge_label, node_filter, weighted: Option<WeightSpec> }`,
  `PageRank { config, edge_label, node_filter }`, and `Triangles { node_filter }`. Results are
  `Nodes(Vec<GraphId>)`, `Path(Option<ShortestPath>)`, `PageRank(Vec<(GraphId, f64)>)`, and
  `TriangleCount(u64)`. The typed API remains available alongside the bounded SQL/PGQ subset
  (`MATCH ... RETURN ...` / `CALL GRAPH.<fn>(...)`) described above; graph SQL is read-only.
- **Manifest**: `axion_manifest::GraphDescriptor { name, snapshot_path, node_labels,
  edge_labels }` is stored in reserved `graph.<name>.*` extension keys (so v1 wire bytes and
  format version are unchanged); `AxionManifest::set_graph_descriptor` / `graph_descriptors`
  round-trip canonically, and descriptors require the `graph` capability.
- **Compiler**: `.axion` top-level `@graph(name = "social", snapshot = "graph.snap", nodes =
  [Person], edges = [KNOWS])` emits the descriptor (default snapshot `graph.snap`, sorted
  labels) and requests capability `graph`; duplicate graph names or invalid options fail
  closed. `axion`/`axion-cli` enable the `graph` feature and the CLI lists it as a compiled
  capability.
- **Capability / planner slot**: `axion_graph::capability` provides `GraphCapability`
  (`CAPABILITY_NAME = "graph"`, `CAPABILITY_VERSION = 1`, `PLANNER_SLOT = "Graph"`) plus
  `GraphOperation` descriptors (including `Match` for SQL/PGQ patterns),
  `GraphPlanRequest`/`GraphPlanHint`, and `PlannerRoute` (`Graph`/`RowFallback`).
  `GraphCapability::plan` routes native operations to the `Graph` backend with their
  algorithm name; `plan_graph_sql` uses it to produce `GraphSqlPlan` for accepted
  `MATCH`/`CALL GRAPH` statements and explicit `RowFallback` diagnostics otherwise.
- **CLI**: `axion graph query --data-dir <dir> --sql <sql> [--profile <list>]` and `axion
  graph plan --sql <sql>` (the CLI compiles the `graph` facade feature).

How SQL/PGQ/planner plugs in next: (1) wire graph statements into PGWire/HTTP SQL routing
and transaction visibility (currently embedded facade/CLI read-only only); (2) extend the
bounded grammar (aggregation, projections/expressions, edge property filters in typed
traversal options, weighted `CALL`); (3) persist graph sidecar updates alongside
commit/schema events (or fold graph into WAL transactions) and refresh projections; (4)
keep mutations on the typed API until the planner can own transaction/visibility semantics
rather than faking SQL coverage.

## Verification and benchmark

Tests in `crates/axion-graph/tests/` (plus facade `crates/axion/tests/graph.rs`,
`crates/axion/tests/profiles.rs`, compiler/manifest graph tests):


- `graph.rs`: validation/updates, label/property filters/limits, neighbor/CSR ordering,
  BFS/DFS semantics, unweighted/weighted shortest paths, weak/strong components, PageRank,
  triangle counting, capability hook, and seeded fuzz comparisons (seeds 1, 7, 42, 99, 2026)
  against independent naive BFS/DFS/shortest-path/Dijkstra/component/triangle/PageRank
  oracles plus snapshot round-trips.
- `persistence.rs`: canonical encoding/insertion-order independence, all `Value` variants,
  header/CRC/truncation/trailing/version tamper rejection, `SimEnv` atomic save/crash/fault
  injection (rename failure preserves old snapshot, temp cleanup), and `OsEnv` reopen,
  corruption, repair, and missing-path fail-closed checks.
- `pgq.rs` (crates/axion-graph/tests): MATCH directions/labels/property filters/multihop/
  cycles/self-loops/parallel edges, WHERE operators and NULL three-valued logic, ORDER
  BY/LIMIT deterministic ordering, all `Value` variants, `CALL GRAPH` algorithms, parser/
  unsupported-form fail-closed errors, injection-like string literals, `GraphSqlResult`
  conversion, and planner Graph/RowFallback routing diagnostics. Facade `crates/axion/tests/
  graph.rs` covers SQL queries/planning, read-only rejection, capability gating, and
  reopened-sidecar queries; `crates/axion-cli/tests/graph_cli.rs` covers `axion graph
  query`/`plan`, CLI errors, and profile gating.

`examples/graph_bench.rs` is an edge measurement example (wall-clock timers only for
reporting). Sample release run (`cargo run --release -p axion-graph --example graph_bench
-- --nodes 10000 --edges 50000 --seed 42`):

```
build_nodes_ms=7.2  build_edges_ms=57.3  index_build_ms=56.0
neighbors_ms=0.017 (4)  bfs_ms=0.52 (519 visited)  dfs_ms=0.33 (512 visited)
shortest_path_ms=1.89 (5 hops)  shortest_path_weighted_ms=2.95 (cost 10)
weak_components_ms=150.2 (1)  strong_components_ms=129.7 (1)
pagerank_ms=51.2  triangle_count_ms=82.2 (124 triangles)
snapshot_encode_decode_ms=75.8 (4,086,926 bytes)
mutation_reindex_ms=51.3
```

These are single-threaded results on the development machine and are indicative only.

## Limits (honest)

- In-memory, single-threaded, explicit mutation; no MVCC/transactions, concurrency, or
  isolation semantics.
- Any mutation followed by a query rebuilds all CSR/label caches lazily in O(V + E); there is
  no incremental CSR maintenance. Bulk loading should add all nodes/edges first, then query.
- No secondary property indexes/zone maps beyond the optional node filters, snapshot
  format, and bounded SQL/PGQ parser; graph SQL matching scans nodes/edges deterministically
  (O(pattern hops x edges)) rather than using CSRs, and supports only the read-only subset
  documented above (no mutations, aggregation, DDL/DML, weighted paths, or PGWire/HTTP
  routing). There is no full Cypher/PGQ implementation.
- Facade graph state is not transactional with SQL tables/transactions; it is an explicit
  in-memory `Graph` with a separate `graph.snap` sidecar written on `save_graph()` and reloaded
  on open/reopen (no automatic save on mutation/checkpoint, no sidecar for `open_memory`), and
  mapping SQL `Value` rows to graph records is manual via `graph_mut()`.
- Snapshots are whole-graph in-memory encode/decode; large graphs must fit in memory.
- PageRank uses `f64` single-threaded accumulation (deterministic for a fixed build/platform
  but not a cross-platform bit-exact guarantee against different optimizer/FMA behavior).
- Shortest-path and traversal node filters apply to nodes other than the start node; edge
  property filters are not part of traversal options (use edge labels or inspect edges).
- No encryption/crypto layer in this crate; wrap `Environment` with `EncryptedEnv` or store
  snapshots in encrypted storage if needed.
