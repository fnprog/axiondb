---
title: Graph & SQL/PGQ
description: Deterministic property graph storage, CSR algorithms, snapshots and the bounded SQL/PGQ subset in AxionDB.
---

`axion-graph` is an optional std-only deterministic property-graph capability integrated into
the `axion` facade behind the `graph` feature/profile. It is not a general Cypher engine; it
implements a concrete subset and fails closed on unsupported forms.

## Model and typed API

Nodes and edges use `GraphId::Int(i64)` or non-empty `GraphId::Str(String)` ids (integer ids sort
before string ids). Nodes have labels and typed property maps (`axion_schema::Value`); edges
have labels, endpoints and properties. Validation rejects duplicate ids, dangling endpoints,
empty labels/string ids, empty property keys and non-finite floats. Properties canonicalize
`-0.0` to `+0.0`.

```rust
use std::collections::BTreeMap;
use axion_graph::{Direction, Graph, NodeFilter, TraversalOptions};
use axion_schema::Value;

let mut g = Graph::new();
g.add_node(1i64, "Person", BTreeMap::from([("age".into(), Value::Int(30))]))?;
g.add_node(2i64, "Person", BTreeMap::new())?;
g.add_node("acme", "Company", BTreeMap::new())?;
g.add_edge("e1", "KNOWS", 1i64, 2i64, BTreeMap::new())?;
g.add_edge("e2", "WORKS_AT", 1i64, "acme", BTreeMap::new())?;

let out = g.neighbors(&axion_graph::GraphId::Int(1), Direction::Out, Some("KNOWS"), None, None)?;
let traversal = g.bfs(&axion_graph::GraphId::Int(1), &TraversalOptions::new(3))?;
```

Algorithms include:

- lazy CSR adjacency (global and per-label, incoming/outgoing) with deterministic ordering;
- BFS/DFS, unweighted/weighted shortest paths (deterministic tie-breaking);
- weak/strong connected components, PageRank and triangle counting;
- neighbor/label/property filters with typed equality.

Mutations (`add_node`, `add_edge`, `set_*`, `delete_edge`, `delete_node`,
`delete_node_cascade`) validate referential integrity and invalidate/rebuild caches lazily.
In-memory explicit transactions, savepoints and rollback are supported (snapshot bytes do not
include uncommitted transaction state).

## Persistence

Versioned CRC32C-checked snapshots are saved/loaded atomically through `Environment`. In the
facade, disk handles use the `<data-dir>/graph.snap` sidecar:

- `Axion::graph()` / `graph_mut()` expose the typed `Graph` API;
- `save_graph()` writes the sidecar atomically; typed mutations require an explicit save;
- graph SQL commits auto-save the sidecar (a failed save restores in-memory state);
- `open_with_profile(..., "graph")` / `reopen()` reload the sidecar; corrupt snapshots fail
  closed.

Memory handles return `MemoryBackendNotPersistent` from `save_graph()`. Full graph WAL/HA
replication remains an open roadmap item; the sidecar is covered by normal filesystem/backup
workflows as documented.

## Bounded SQL/PGQ over PGWire, SQL HTTP and CLI

When the `graph` capability is enabled, graph SQL is routed through the server's graph hooks
with RBAC, read-only and RLS fail-closed checks. Supported syntax includes:

- `MATCH`, `OPTIONAL MATCH`, `WHERE`, `WITH`, `RETURN`, `UNION [ALL]`, ordering/limits;
- scalar expressions/functions and `COUNT`/`SUM`/`MIN`/`MAX`/`AVG` grouping;
- variable-length simple paths;
- `CALL GRAPH.<function>(...)` graph algorithms (see the typed API);
- mutations: `CREATE`/`DELETE`/`SET` for nodes/edges;
- explicit transactions: `BEGIN`/`COMMIT`/`ROLLBACK`/savepoints;
- prepared/normalized plans via `prepare_graph_sql`/`plan_prepared_graph_sql`.

```sql
MATCH (p:Person)-[r:KNOWS]->(q:Person)
WHERE p.age >= 18
RETURN p, q, r
LIMIT 10;
```

The exact grammar and semantics are documented in
[`docs/graph.md`](https://github.com/fnprog/axiondb/blob/main/docs/graph.md). The CLI exposes
`axion graph query|exec|plan`.

**Not supported (fails closed):** full Cypher/openCypher/SQL/PGQ, pattern-level
`MATCH ... SET/DELETE/DETACH`, `MERGE`, most `CREATE` pattern forms, `UNLOAD`/`LOAD`,
`GROUP BY`/`HAVING`/`DISTINCT`, `CASE`/`IN`/`LIKE`/`BETWEEN`, subqueries, parameters in all
positions, `ORDER BY` on `WITH`, multiple labels per element, chained property access, nested
aggregates, `EXISTS`/shortest-path pattern functions, graph + SQL-table shared transactions,
and graph traversal SQL through components/node filters. Non-graph SQL falls through to the row
backend.

## Manifest and compiler integration

`AxionManifest` carries typed `GraphDescriptor` metadata in reserved `graph.<name>.*`
extensions, and `axion-compiler` understands the `@graph(...)` annotation to emit graph
descriptors/capabilities. See [Compiler, manifest & advisor](../compiler/) and
[`docs/graph.md`](https://github.com/fnprog/axiondb/blob/main/docs/graph.md) for details.
