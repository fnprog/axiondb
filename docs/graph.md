# `axion-graph` — Property Graph Capability

Status: std-only capability crate in `crates/axion-graph` (workspace member), wired into the
`axion` facade behind optional feature `graph` and into `axion-manifest`/`axion-compiler`
descriptors. It is the TOGET/Kuzu-inspired property-graph slot: deterministic typed
nodes/edges, CSR adjacency indices, graph algorithms, and versioned checksummed snapshots over
the HAL `Environment`. It has path dependencies only on `axion-hal` and `axion-schema` (no
external dependencies, no wall clock, no OS entropy, no direct OS I/O, no nondeterministic
iteration). SQL/PGQ/Cypher parsing is still not implemented; see the facade and next-step
sections below for the exact supported surface.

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
  AxionError>`, and `axion::{GraphQuery, GraphQueryResult}`.
  `GraphQuery` supports exactly: `Neighbors { node, direction, edge_label, node_filter, limit }`,
  `ShortestPath { from, to, edge_label, node_filter, weighted: Option<WeightSpec> }`,
  `PageRank { config, edge_label, node_filter }`, and `Triangles { node_filter }`. Results are
  `Nodes(Vec<GraphId>)`, `Path(Option<ShortestPath>)`, `PageRank(Vec<(GraphId, f64)>)`, and
  `TriangleCount(u64)`. This is a typed embedding API, not SQL/Cypher/PGQ.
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
  `GraphOperation` descriptors, `GraphPlanRequest`/`GraphPlanHint`, and `PlannerRoute`
  (`Graph`/`RowFallback`). `GraphCapability::plan` routes native operations to the `Graph`
  backend with their algorithm name; SQL/PGQ front-ends can call it after parsing graph
  patterns and fall back to row SQL for non-graph shapes.

How SQL/PGQ/planner plugs in next: (1) parse property-graph DDL/pattern matching in
`axion-schema` (or a parser module) into `GraphQuery`/`GraphOperation` calls using
`NodeFilter` for label/property predicates; (2) register the `Graph` slot in the adaptive
planner and route eligible plan fragments via `GraphPlanHint` (row fallback otherwise);
(3) persist graph sidecar updates alongside commit/schema events (or fold graph into WAL
transactions) and refresh projections; (4) add SQL-visible graph tables/functions only when
the planner can own transaction/visibility semantics rather than faking SQL coverage.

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
- No secondary property indexes/zone maps beyond the optional node filters and snapshot
  format; no SQL/Cypher/PGQ parser or planner integration yet (the facade exposes only the
  typed `GraphQuery` surface above).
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
