# `axion-graph` — Property Graph Capability

Status: std-only capability crate in `crates/axion-graph` (workspace member), wired into the
`axion` facade behind optional feature `graph` and into `axion-manifest`/`axion-compiler`
descriptors. It is the TOGET/Kuzu-inspired property-graph slot: deterministic typed
nodes/edges, CSR adjacency indices, graph algorithms, and versioned checksummed snapshots over
the HAL `Environment`. It has path dependencies only on `axion-hal`, `axion-json`, and
`axion-schema` (no external dependencies, no wall clock, no OS entropy, no direct OS I/O, no
nondeterministic iteration). A bounded SQL/PGQ/Cypher-like subset (`MATCH`/`OPTIONAL MATCH`/`WITH`/`RETURN`/
`UNION [ALL]`, `DISTINCT`, explicit/implicit `GROUP BY`/`HAVING`, `CASE`, `IN`, `LIKE`,
`BETWEEN`, `IS [NOT] TRUE/FALSE/NULL`, list/map literals and indexing, correlated
`EXISTS { pattern WHERE ... }`, scalar expressions/functions, variable-length simple paths,
pattern-level `SET`/`DELETE`/`DETACH DELETE`, explicit `CREATE`/`DELETE`/`SET NODE|EDGE`
and `MERGE NODE|EDGE`, node/edge label DDL with optional property schemas, named `$param`
bindings, `BEGIN`/`COMMIT`/`ROLLBACK`/savepoints, and prepared/normalized plans) is
implemented in `axion-graph::pgq`; see [SQL/PGQ subset](#sqlpgq-subset) for the exact
grammar and limits. It is still not full Cypher or SQL/PGQ (no SQL-table joins, full
pattern MERGE, UNWIND, or general subqueries).
PGWire and SQL HTTP route graph SQL through hooks gated by the `graph` capability, RBAC,
read-only, and RLS fail-closed checks; this is still not full Cypher/SQL/PGQ.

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
- Explicit transactions: `begin_transaction()`, `commit_transaction()`,
  `rollback_transaction()`, `savepoint(name)`, `rollback_to_savepoint(name)`,
  `release_savepoint(name)`, `in_transaction()`, `transaction_aborted()`. Transactions are
  in-memory base snapshots (not included in snapshot bytes); a failed statement inside a
  transaction restores that statement and marks the transaction aborted until `ROLLBACK` or
  `ROLLBACK TO SAVEPOINT`.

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
4       1     version = 2 (current; v1 decode accepted with empty label catalog)
5       3     reserved = 0
8       8     payload length (u64 LE)
16      4     CRC32C(payload) (Castagnoli, u32 LE)
20      ..    payload (nodes sorted by id, then edges sorted by id; props sorted by key;
              v2 appends sorted node/edge label schema catalogs)
```

`decode_snapshot` fails closed on bad magic, unsupported version (future versions are
rejected), non-zero reserved bytes, truncated/oversized declared lengths, trailing bytes,
CRC32C mismatch, invalid UTF-8, unknown tags, duplicate ids/keys, dangling edges, invalid
labels/values, duplicate/invalid catalog entries, and catalog/element schema mismatches.
Version-1 snapshots without a catalog decode with an empty catalog and re-encode as v2.
Encoding is deterministic and round-trips exactly.

`Graph::save(env, path)` writes `{path}.tmp`, truncates/writes/`sync_all`s through the HAL,
then atomically renames over `path`; failures remove the temp file and leave an existing
snapshot untouched. `Graph::load(env, path)` reads through the HAL and validates the full
snapshot. Both `SimEnv` (crash/torn-write/fault-injection disk) and `OsEnv` (reopened on-disk
directory) are covered by tests.

## SQL/PGQ subset

`axion_graph::pgq` (re-exported as `axion_graph::{execute_graph_sql,
execute_graph_sql_script, prepare_graph_sql, plan_graph_sql, plan_prepared_graph_sql,
is_graph_sql, is_transaction_control, graph_sql_is_write}`) implements a deterministic,
std-only, bounded SQL/PGQ subset. It supports read queries, graph mutations, and explicit
graph transactions, but it is **not** full Cypher or SQL/PGQ. Unsupported syntax fails
closed with `GraphError::Sql(String)`. Deterministic rules:

- Keywords are case-insensitive; unquoted identifiers are ASCII `[A-Za-z_][A-Za-z0-9_]*`;
  reserved keywords cannot be unquoted variables/labels/aliases. Double-quoted identifiers
  (`"name"`, `""` escapes and any UTF-8) may use reserved spellings. Strings use SQL single
  quotes with `''` as the only escape (`\` has no special meaning).
- `--` line comments and non-nested `/* ... */` block comments are skipped anywhere outside
  strings/quoted identifiers; unterminated comments/strings/quotes fail closed.
- A script is one or more semicolon-separated statements (optional trailing `;`; empty
  statements fail closed). Outside an active transaction the whole script is atomic: any
  failing statement restores the pre-script graph, including earlier statements. Inside an
  active transaction, statements run in order and a failing statement restores that statement
  and aborts the transaction (PG-style) until `ROLLBACK` or `ROLLBACK TO SAVEPOINT`.

### Grammar

```ebnf
script          = statement { ";" [ statement ] } ;
statement       = query | call | create | delete | set | ddl | merge | tx_control ;
query           = branch { "UNION" [ "ALL" ] branch }
                  [ order_by ] { "LIMIT" uint | "OFFSET" uint } ;
branch          = { clause } [ "RETURN" [ "DISTINCT" ] select_items
                              [ group_by ] [ "HAVING" expr ] ] ;
clause          = [ "OPTIONAL" ] "MATCH" pattern [ "WHERE" expr ]
                | "WITH" [ "DISTINCT" ] select_items
                  { group_by | "HAVING" expr | "WHERE" expr | order_by
                    | "LIMIT" uint | "OFFSET" uint }
                | "SET" set_assignment { "," set_assignment }
                | [ "DETACH" ] "DELETE" ident { "," ident } ;
group_by        = "GROUP" "BY" expr { "," expr } ;
order_by        = "ORDER" "BY" order_item { "," order_item } ;
order_item      = expr [ "ASC" | "DESC" ] ;
select_items    = select_item { "," select_item } ;
select_item     = expr [ "AS" ident ] ;
set_assignment  = ident "." prop_name "=" expr
                | ident "=" "{" [ prop_expr { "," prop_expr } ] "}"
                | ident ":" label ;
pattern         = node_pattern { edge_pattern node_pattern } ;
node_pattern    = "(" [ ident ] [ ":" ident ] [ pattern_props ] ")" ;
edge_pattern    = "-[" edge_body "]->" | "<-" edge_body "]-" | "-[" edge_body "]-" ;
edge_body       = [ ident ] [ ":" ident ] [ pattern_props ] [ "*" varlen ] ;
varlen          = [ uint ] [ ".." [ uint ] ] ;   (* see rules below *)
pattern_props   = "{" [ prop_literal { "," prop_literal } ] "}" ;
prop_literal    = prop_name ":" literal ;
expr_props      = "{" [ prop_expr { "," prop_expr } ] "}" ;
prop_expr       = prop_name ":" expr ;
call            = "CALL" "GRAPH" "." ident "(" [ literal { "," literal } ] ")" ;
create          = "CREATE" ( "NODE" id ":" label [ expr_props ]
                          | "EDGE" id ":" label "FROM" id "TO" id [ expr_props ] ) ;
delete          = "DELETE" ( "NODE" id [ "CASCADE" | "DETACH" ] | "EDGE" id ) ;
set             = "SET" ( "NODE" | "EDGE" ) id
                  { ":" label | expr_props } ;            (* at least one label/props *) ;
ddl             = "CREATE" ( "NODE" | "EDGE" ) ( "LABEL" | "TYPE" | "TABLE" ) ident
                            [ "(" [ field_def { "," field_def } ] ")" ]
                | "DROP" ( "NODE" | "EDGE" ) [ "LABEL" | "TYPE" | "TABLE" ] ident ;
field_def       = prop_name type_name [ "NOT" "NULL" ] ;
type_name       = "ANY" | "INT" | "FLOAT" | "BOOL" | "TEXT" | "BLOB" | "DATE"
                | "TIMESTAMP" | "TIMESTAMPTZ" | "UUID" | "JSONB" | "ARRAY" | "INET" ;
merge           = "MERGE" ( "NODE" id ":" label [ expr_props ]
                          | "EDGE" id ":" label "FROM" id "TO" id [ expr_props ] ) ;
tx_control      = "BEGIN" [ "GRAPH" ] [ "TRANSACTION" ]
                | "COMMIT" [ "GRAPH" ] [ "TRANSACTION" ]
                | "ROLLBACK" [ "GRAPH" ] [ "TRANSACTION" ]
                | "ROLLBACK" [ "GRAPH" ] "TO" [ "SAVEPOINT" ] ident
                | "SAVEPOINT" [ "GRAPH" ] ident
                | "RELEASE" [ "GRAPH" ] [ "SAVEPOINT" ] ident ;
```

`id` is an integer or non-empty text literal (for nested negative literals, `-` applies to
numeric literals); `label` is an identifier (not reserved unless quoted). A branch without
`RETURN` is accepted only when it ends in a `SET` or `DELETE` clause; it returns columns
`operation`, `id` with one row per applied mutation/delete event (deterministic order).

Deterministic parser limits fail closed: SQL text <= 1 MiB, <= 65,536 tokens, <= 1,024
statements/script, expression nesting <= 64, pattern hops <= 32. Intermediate/result rows
are capped at 100,000 (`MAX_RESULT_ROWS`); variable-length expansion has cap 16 hops, simple
node paths only, and a 1,000,000 expansion-step budget. `message`-style bullets below use the
same fail-closed error model (`GraphError::Sql`); unsupported forms never silently change
meaning.

Expressions:

- Precedence (low to high): `OR`, `AND`, `NOT`, comparison (`=`, `!=`, `<>`, `<`, `<=`,
  `>`, `>=`, `IS [NOT] NULL|TRUE|FALSE`, `[NOT] IN`, `[NOT] LIKE ... [ESCAPE ...]`,
  `[NOT] BETWEEN ... AND ...`), `||` concat, `+`/`-`, `*`/`/`/`%`, unary `-`/`+`, postfix
  `expr[index]`, primary. Chained comparisons without parentheses fail closed. `NOT` binds
  below comparison (so `NOT a = b` is `NOT (a = b)`).
- Primaries: literals, `$name` parameters, `var`, `var.prop` (one property level; deeper
  access uses `[...]` indexing on lists/maps/strings), parenthesized expressions, list
  literals `[e, ...]`, map literals `{k: e, ...}` (JSONB object, duplicate keys rejected),
  `CASE [operand] WHEN cond THEN result ... [ELSE result] END`, correlated
  `EXISTS { [MATCH] pattern [WHERE expr] }`, and function calls `name(args...)`.
- Literals: integer/float (finite; exponents allowed), `'text'`, `TRUE`, `FALSE`, `NULL`,
  and typed literals `DATE '...'`, `TIMESTAMP '...'`, `TIMESTAMPTZ '...'`, `UUID '...'`,
  `JSONB '...'`, `BLOB 'hex'`, `INET '...'`, `ARRAY '...'` (covering every
  `axion_schema::Value` variant). Strings escape `'` only by doubling; backslash is literal.
- Parameters: `$name` binds from an explicit map through
  `execute_graph_sql_with_params`/`execute_graph_sql_script_with_params`, prepared
  `execute_with_params*`, `GraphSqlService::execute(_prepared)_with_params`, and CLI
  `--param name=value` (INT/FLOAT/BOOL/NULL/single-quoted TEXT). Unbound parameters fail at
  execution; extra bindings are ignored; `PreparedGraphSql::parameters()` lists sorted names.
- Scalar functions (case-insensitive, arity checked): `id(x)` (node/edge id; also passes
  through Int/Text/NULL), `label(v)`/`type(v)` (node/edge variable label as Text/NULL),
  `coalesce(a, ...)`, `lower(t)`, `upper(t)`, `trim(t)`/`ltrim(t)`/`rtrim(t)`,
  `replace(t, from, to)`, `substr(t, start [, len])`/`substring(...)` (0-based char offsets,
  negative start from end), `starts_with(t, p)`, `ends_with(t, p)`, `contains(t, p)`,
  `length(t|blob|array)`/`size(...)`, `keys(jsonb_object)` (sorted key array), `abs(n)`,
  `round(n)`, `floor(n)`, `ceil(n)`. NULL propagates through scalar functions where
  applicable; wrong types fail closed.
- Aggregates (allowed only in `RETURN`/`WITH`/`HAVING` and `ORDER BY`, never in `WHERE`,
  `MATCH` properties, `SET`/mutation values, or `EXISTS`; no nesting): `count(*)`,
  `count(expr)`, `sum(expr)`, `min(expr)`, `max(expr)`, `avg(expr)`, with optional
  `DISTINCT` inside any aggregate (`count(DISTINCT expr)` etc; `DISTINCT *` rejected).
  `SUM`/`AVG` require numeric values; integer sums overflow-checked; `AVG` returns Float;
  empty/all-null `SUM`/`MIN`/`MAX`/`AVG` return NULL; `COUNT` returns 0.
- Grouping is implicit Cypher-style when no `GROUP BY` is present: if any `RETURN`/`WITH`
  item contains an aggregate, rows are grouped strictly by every non-aggregate item (their
  values must be strictly equal); with no grouping key and no input rows one empty group is
  produced (so `count(*)` is 0). Explicit `GROUP BY expr, ...` groups strictly by the given
  expressions (typed strict equality; empty input yields zero groups, no implicit empty
  group), lets projections contain aggregate expressions and group-key expressions, and
  fails if a grouped projection varies within a group. `HAVING expr` is evaluated per group
  in the input clause scope (aggregate expressions allowed; aliases are not visible there),
  keeping only boolean `TRUE`. `RETURN DISTINCT`/`WITH DISTINCT` dedupe projected rows by
  strict typed value equality preserving first-seen order.
- `CASE`: searched `CASE WHEN bool THEN v ...` requires boolean/NULL conditions (NULL is
  false); simple `CASE operand WHEN value THEN v` uses strict typed equality and a NULL
  operand matches no `WHEN`; missing `ELSE` yields NULL; non-boolean searched condition
  fails closed.
- `IN`: `x [NOT] IN (e1, ...)` or `x [NOT] IN list_expr` (array or JSONB array); NULL
  three-valued logic; empty list is false for `IN` and true for `NOT IN`. `LIKE` is
  character-wise case-sensitive `%`/`_` matching with optional single-character `ESCAPE`;
  no default escape character; NULL propagates; non-text fails closed. `BETWEEN` is
  `x >= low AND x <= high` with `NOT` negation and NULL propagation. `IS [NOT] TRUE|FALSE`
  requires boolean/NULL and fails closed on other types; `IS [NOT] NULL` accepts any value.
- Lists support 0-based integer indexing (negative from end, out-of-range -> NULL); Text
  supports character indexing returning one-character Text; JSONB objects/arrays support
  Text/integer indexing (missing -> NULL). Map literals encode JSON-compatible values
  (NULL/BOOL/INT/FLOAT/TEXT/ARRAY/JSONB); non-JSON variants (BLOB/DATE/...) fail closed in
  map literals but work in `SET var = { ... }` replacement maps and all other expressions.
- `EXISTS { [MATCH] pattern [WHERE expr] }` is a correlated pattern predicate evaluated per
  row against outer bindings; new pattern variables are local, nested `EXISTS` is allowed,
  aggregates/nested mutation/syntax errors fail closed. It is not a general subquery with
  its own `RETURN`.
- `NULL` propagates through arithmetic/concat/comparisons (`NULL` result), `WHERE` keeps
  only `TRUE` (three-valued `AND`/`OR`/`NOT`); comparisons use strict typed equality and
  cross-type numeric ordering (`Int`/`Float` only); arithmetic/type errors, division/modulo
  by zero, non-finite float results, and overflows fail closed.
- Property access on a missing optional variable yields `NULL`; property access on a known
  scalar variable fails validation.

### Patterns, OPTIONAL MATCH, WITH, UNION, ordering

- Patterns are linear paths with outgoing `->`, incoming `<-`, or undirected `-` edges.
  Labels/property maps are optional; pattern property maps accept literals only and match by
  strict typed equality (`{k: NULL}` matches missing or null keys). Multiple labels or
  duplicate property keys fail closed. Reusing a variable for both node and edge fails.
- Linear matching iterates nodes in ascending `GraphId` order and edges in ascending edge-id
  order. Repeated variables enforce same-element equality (cycles/self-loops work); parallel
  edges emit separate rows; an undirected self-loop is emitted once. `MATCH` joins with
  bindings already present from earlier clauses. Match expansions fail closed at the
  100,000-row cap.
- `OPTIONAL MATCH pattern [WHERE ...]` keeps the input row with new pattern variables bound
  to `NULL` when no match (after the optional `WHERE`) exists. A later `MATCH` on a `NULL`
  variable produces no matches; later `WHERE`/projection property access on it is NULL.
- `WITH [DISTINCT] items [GROUP BY ...] [HAVING ...] [WHERE ...] [ORDER BY ...] [LIMIT n]
  [OFFSET n]` projects/aggregates rows into a new scope (clauses may appear in any order;
  execution order is group/projection, HAVING, WHERE, DISTINCT, ORDER BY, OFFSET, LIMIT).
  Bare node/edge variables preserve their graph binding (so a following `MATCH` can
  continue from them); every non-bare-variable `WITH` item requires `AS alias`; duplicate
  output names fail. `WITH` `ORDER BY` uses projected aliases, 1-based ordinals, or
  expressions over the projected scope; an aggregate expression must match a projected
  `WITH` item (alias it).
- `RETURN var` and `id(var)` project element ids as `Int`/`Text`; `var.prop` projects the
  property or `NULL`; expressions/functions/aggregates project their values. Columns are
  named by alias or canonical expression text (`var`, `var.prop`, `id(var)`,
  `count(...)` lowercase function names); duplicate column names fail closed unless aliased.
- `UNION [ALL]` branches are evaluated independently and must have equal column counts and
  statically compatible known column types (equal, or Int/Float numeric pair; unknown
  property/scalar types are allowed); output column names come from the first branch.
  `UNION` deduplicates by strict row value equality (preserving first-seen order);
  `UNION ALL` concatenates; mixed chains associate left-to-right. `UNION` with mutating
  branches (`SET`/`DELETE`) is rejected.
- `ORDER BY` uses `cmp_value` with `NULL`s last for both `ASC` and `DESC`; sorting is stable
  with match/union order as tie-break. For a single branch it accepts aliases, output
  columns, bound variables/properties/expressions, aggregate expressions (when the
  projection is aggregated), and 1-based output column ordinals. For `UNION` it accepts
  only output column names or 1-based ordinals. `LIMIT`/`OFFSET` are non-negative integer
  literals (either order, each at most once, `LIMIT 0`/offset past end returns zero rows);
  `OFFSET` is applied before `LIMIT`.
- Variable-length edges `-[:LABEL*min..max]->` (also `*`, `*n`, `*n..`, `*..m`; defaults
  `min=1`, `max=16`, absolute cap 16, `min>=1`, `max>=min`, otherwise fail closed) expand
  into simple paths (never revisiting a node within that segment, so cycles are bounded and
  safe). Matching is deterministic depth-first edge-id order; each path endpoint is emitted
  separately (parallel edges create distinct paths) and the edge variable is rejected (only
  endpoint nodes bind). Edge/node property filters apply to every traversed node/edge;
  maximum `min..max` exceeded errors are parse-time. Unlimited `*` is still bounded by the
  simple-path rule and cap 16. This is not general Cypher variable-length semantics (no
  relationship lists or variable-length path values).

### `CALL GRAPH.<function>(...)` signatures

Arguments are literal values only. Node ids are `Int` or non-empty `Text`; edge labels are
`Text` or `NULL`; limits are non-negative `Int` or `NULL`.

- `CALL GRAPH.NEIGHBORS(node [, direction] [, edge_label] [, limit])` — direction
  `'OUT'` (default), `'IN'`, `'BOTH'`/`'UNDIRECTED'`, or `NULL`; distinct neighbors sorted by
  id. Columns: `node`.
- `CALL GRAPH.SHORTEST_PATH(from, to [, edge_label])` — unweighted BFS shortest path.
  Columns: `nodes` (array of ids), `edges` (array of edge ids), `cost` (float); no path is
  one row of three `NULL`s.
- `CALL GRAPH.PAGERANK([edge_label])` — default `PageRankConfig`; columns `node`, `score` in
  descending score/id order.
- `CALL GRAPH.TRIANGLES()` — no arguments; one row with column `triangles` (`Int`).

### Mutations and MERGE

- Pattern-level query clauses (inside `MATCH ...` branches): `SET var.prop = expr`, `SET
  var = {prop: expr, ...}` (replace full property map; all `Value` variants supported),
  `SET var:Label` (node or edge relabel), and `[DETACH] DELETE var, ...`. Expressions are
  evaluated per matched row before that row's assignments apply; assignments run in order
  (later duplicate property/assignment wins). `SET`/`DELETE` on a variable bound to scalar
  NULL (from `OPTIONAL MATCH`) is a deterministic no-op; non-element scalars fail.
  `DELETE` deletes any explicitly listed edges first (deduped, ascending id), then nodes
  (deduped, ascending id); a non-`DETACH` node with remaining incident edges fails
  referentially (edges listed in the same clause count as removed first); `DETACH DELETE`
  cascades incident edges (summary reports node plus removed edge events). Label/property
  constraints and duplicate/missing ids propagate typed `GraphError`s. Mutating branches
  cannot use `UNION`; `SET`/`DELETE` continue row flow to later `WITH`/`RETURN` clauses
  (properties/labels reflect mutations in later reads; deleted variables still return their
  id but property access yields NULL). Branches without `RETURN` end in `SET`/`DELETE` and
  return `operation`,`id` rows for applied events (`SET_NODE`, `SET_EDGE`, `DELETE_NODE`,
  `DELETE_EDGE`).
- Explicit statements: `CREATE NODE <id> :<label> [{ props }]`, `CREATE EDGE <id> :<label>
  FROM <from> TO <to> [{ props }]`, `DELETE NODE <id> [CASCADE|DETACH]`, `DELETE EDGE
  <id>`, `SET NODE|EDGE <id> { props }`, `SET NODE|EDGE <id> :<label>` (combine label/props)
  as in earlier waves. Property expressions are constant (parameters allowed; no variables/
  aggregates); execution re-validates ids/properties/declared label schemas via typed
  `Graph` APIs. Every explicit mutation statement returns columns `operation`, `id` with
  `CREATE_NODE`, `CREATE_EDGE`, `DELETE_NODE`, `DELETE_EDGE`, `SET_NODE`, or `SET_EDGE`.
- `MERGE NODE <id> :<label> [{ props }]` / `MERGE EDGE <id> :<label> FROM <from> TO <to>
  [{ props }]` upsert by explicit id: if absent, creates the element (endpoints must exist
  for edges); if present, succeeds as a no-op only when label, endpoints (edges), and every
  requested property match strictly (`props_match`); otherwise fails closed with a conflict
  error without mutating. Mutable/dynamic properties are not changed on match; there is no
  arbitrary-pattern MERGE or `ON CREATE`/`ON MATCH` clause. Returns columns `operation`,
  `id`, `created` (`created` false for an existing match). Script `mutated` reflects actual
  creation.
- Graph DDL (`CREATE NODE|EDGE LABEL|TYPE|TABLE <label> [(prop TYPE [NOT NULL], ...)]`,
  `DROP NODE|EDGE [LABEL|TYPE|TABLE] <label>`): labels remain dynamic by default; a
  declaration without parentheses records an open label; with parentheses it installs a
  fixed property schema enforced on all existing and future elements of that label (unknown
  properties rejected, declared types matched strictly by `Value` variant, `NOT NULL` fields
  required and non-null; types ANY/INT/FLOAT/BOOL/TEXT/BLOB/DATE/TIMESTAMP/TIMESTAMPTZ/UUID/
  JSONB/ARRAY/INET). Duplicate declarations and dropping a label still used by any element
  fail closed; dropping unused declarations removes the catalog entry. DDL returns
  `operation`,`label` (`CREATE_NODE_LABEL`, `CREATE_EDGE_LABEL`, `DROP_NODE_LABEL`,
  `DROP_EDGE_LABEL`), participates in graph transactions/savepoints, and persists in
  snapshot v2.
- Graph mutations are not SQL-table mutations and do not enter SQL WAL/transactions. The
  facade/shared graph service persists the `graph.snap` sidecar atomically after committed
  mutations (autocommit statement/script success or explicit `COMMIT`); transaction
  statements do not save until commit, and rollback/closed memory handles leave no sidecar.

### Transactions

- `BEGIN [GRAPH] [TRANSACTION]` starts an explicit graph transaction (fails if one is
  already active); `COMMIT [GRAPH] [TRANSACTION]` commits (fails without active txn or when
  aborted); `ROLLBACK [GRAPH] [TRANSACTION]` restores the base snapshot (fails without
  active txn).
- `SAVEPOINT [GRAPH] name` requires an active transaction and rejects duplicate names;
  `ROLLBACK [GRAPH] TO [SAVEPOINT] name` restores that snapshot and discards later
  savepoints; `RELEASE [GRAPH] [SAVEPOINT] name` discards the named and later savepoints.
  Savepoints snapshots include the label catalog.
- Transaction control statements return column `status` with `BEGIN`, `COMMIT`, `ROLLBACK`,
  `SAVEPOINT`, `ROLLBACK_TO_SAVEPOINT`, or `RELEASE_SAVEPOINT`.
- On successful `COMMIT`, `GraphSqlScriptResult.mutated` is true only when committed graph
  data/catalog differs from the transaction base; rollback reports false. Outside an active
  transaction a failing statement anywhere in a script restores the entire pre-script graph
  (including a mid-script `COMMIT`); inside an active transaction a failing statement
  restores that statement and marks the transaction aborted until `ROLLBACK`/`ROLLBACK TO
  SAVEPOINT`; a script that enters inside a transaction and fails after committing/rolling
  back restores the entry transaction state in aborted form so uncommitted changes never
  leak. Transaction state is not encoded in snapshots (a decoded graph is never in a
  transaction). The server/routes use `BEGIN GRAPH`/`COMMIT GRAPH`/`ROLLBACK GRAPH` (or
  plain `BEGIN`/`COMMIT`/`ROLLBACK` once a graph transaction is active) so SQL-engine
  transaction syntax is not hijacked.

### Prepared/normalized plans and planner hook

- `prepare_graph_sql(sql) -> PreparedGraphSql` parses, validates, resolves all clauses,
  and computes deterministic normalized SQL (single-space token rendering, comments removed,
  canonical quoting) plus sorted referenced `$parameter` names. `PreparedGraphSql::{normalized_sql,
  parameters, statement_count, is_mutating, is_read_only, plan, execute, execute_script,
  execute_with_params, execute_script_with_params}` execute without re-parsing.
- `plan_graph_sql(sql)` / `plan_prepared_graph_sql(&prepared)` return `GraphSqlPlan` with
  existing route/backend/algorithm/columns/hint fields plus `mutating`, `statement_count`,
  `normalized_sql`, and per-statement `GraphSqlPlanStatement { kind, mutating, columns,
  hint }`. Supported graph SQL routes to `Graph` via `GraphCapability::plan`; multi-statement
  scripts use the `Script` operation (`pgq-script`), transaction control maps to
  `GraphOperation::Transaction` (`graph-transaction-control`), mutations map to
  Add/Update/Delete Node/Edge hints (`btreemap-store-csr-invalidation`), queries map to
  `Match` (`pgq-pattern-match`), mutating query branches (pattern `SET`/`DELETE`) map to
  `MutatingMatch` (`pgq-pattern-mutation`), DDL maps to `Ddl` (`graph-label-catalog`), and
  MERGE maps to `Merge` (`pgq-merge-upsert`). Non-graph SQL and malformed/unsupported graph
  SQL return `RowFallback` with diagnostics and no hint.
- `is_graph_sql(sql)` is the conservative frontend detector (graph statement anywhere in
  a script — MATCH/OPTIONAL/RETURN/CALL, CREATE/DELETE/SET/DROP/MERGE NODE|EDGE, or
  transaction control carrying `GRAPH`; `WITH ... RETURN` without `SELECT` is recognized
  while row SQL `WITH ... SELECT` CTEs stay on the row path); `is_transaction_control(sql)`
  is used only while a graph transaction is active; `graph_sql_is_write(sql)` is true when the
  script parses and contains a mutation (or fails to parse, fail-closed for read-only).

### Unsupported / fail-closed forms

The parser rejects (with `GraphError::Sql` or planner `RowFallback` diagnostics) full
Cypher/SQL/PGQ features left outside the subset: SQL-table joins/subqueries/`UNWIND`/
`FOREACH`/`LOAD CSV`/`UNION` with mutating branches, general `EXISTS { MATCH ... RETURN }`
subqueries (only correlated pattern predicates are accepted), arbitrary-pattern `MERGE`
and `ON CREATE`/`ON MATCH`, pattern-level `CREATE`, `SET +=`/`REMOVE`, multiple labels per
element, chained property access, list comprehensions/map projections, `CALL` procedures
beyond the four graph functions below, weighted `CALL` paths, graph DDL `ALTER`/indexes/
unique/FK constraints beyond edge endpoint existence and label property schemas, SQL-table
transactions combined with graph transactions, and parameters/aliases that are unbound or
out of scope. Non-graph SQL is left to the row backend.

## Facade, manifest, and compiler integration

- **Facade (`axion` feature `graph`)**: `graph = ["dep:axion-graph"]` is an optional path
  dependency; the default `axion` build remains dependency-free. Capability
  `CapabilityId::Graph` (`"graph"`, status Experimental, feature gate `graph`, depends on
  `embedded`) is validated by `Profile`/`Capabilities`; requesting `graph` without the Cargo
  feature fails closed with `UnsupportedCapability`, and accessing graph APIs on an
  `embedded` profile fails with `CapabilityNotEnabled("graph")`.
- **Deterministic sidecar**: disk handles load/save the graph snapshot at
  `<data-dir>/graph.snap` (`axion::GRAPH_SNAPSHOT_FILE`) and deterministic WAL
  `<data-dir>/graph.wal` (`axion::GRAPH_WAL_FILE`) through `axion-graph`'s canonical
  CRC32C formats and atomic HAL writes. Snapshot v2 embeds stable `(seq, epoch)` metadata
  and backward-decodes legacy v1 (seq 0/unspecified epoch). Graph SQL commits append
  framed WAL records (Begin + canonical node/edge/label mutation ops + Commit, or
  Begin/Rollback markers) and replay on `open_with_profile`/`reopen`; `checkpoint()`
  compacts committed WAL into a snapshot when no direct typed edits are staged. Typed
  `graph_mut()` mutations are journaled in memory and written by `save_graph()` (which
  flushes pending WAL then checkpoints/compacts; unsaved typed edits are discarded on
  `reopen`). Memory handles start empty and `save_graph()` returns
  `MemoryBackendNotPersistent` (graph SQL mutations update memory without a sidecar).
- **Facade APIs** (behind `feature = "graph"`, re-exported `axion::graph` = `axion_graph`):
  `Axion::graph() -> Result<&Graph, AxionError>`, `graph_mut()`, `save_graph()`,
  `graph_snapshot_path()`, `execute_graph_query(&GraphQuery) -> Result<GraphQueryResult,
  AxionError>`, `execute_graph_sql(&mut self, &str) -> Result<GraphSqlResult, AxionError>`,
  `execute_graph_sql_script`, `prepare_graph_sql`, `plan_prepared_graph_sql`,
  `execute_prepared_graph_sql(_script)`, parameterized variants
  `execute_graph_sql_with_params`, `execute_graph_sql_script_with_params`,
  `execute_prepared_graph_sql(_script)_with_params`, `plan_graph_sql(&self, &str) ->
  Result<GraphSqlPlan, AxionError>`, and `axion::{GraphQuery, GraphQueryResult,
  GraphSqlPlan, GraphSqlPlanStatement, GraphSqlResult, GraphSqlRoute, PreparedGraphSql,
  GraphSqlService, GraphSidecar, OsGraphSidecar}`. `GraphSqlService` exposes
  `execute_with_params`/`execute_prepared_with_params` for embedding callers.
  `GraphQuery` supports exactly: `Neighbors { node, direction, edge_label, node_filter, limit }`,
  `ShortestPath { from, to, edge_label, node_filter, weighted: Option<WeightSpec> }`,
  `PageRank { config, edge_label, node_filter }`, and `Triangles { node_filter }`. Results are
  `Nodes(Vec<GraphId>)`, `Path(Option<ShortestPath>)`, `PageRank(Vec<(GraphId, f64)>)`, and
  `TriangleCount(u64)`. The typed API remains available alongside the bounded SQL/PGQ
  engine (queries, mutations, transactions, prepared plans) described above; mutations
  require the profile `graph` capability and disk sidecars are auto-saved on commit.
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
  `GraphOperation` descriptors (including `Match` for SQL/PGQ queries, `Transaction` and
  `Script`, and mutation operations), `GraphPlanRequest`/`GraphPlanHint`, and `PlannerRoute`
  (`Graph`/`RowFallback`). `GraphCapability::plan` routes native operations to the `Graph`
  backend with their algorithm name; `plan_graph_sql`/`plan_prepared_graph_sql` use it to
  produce `GraphSqlPlan` (with per-statement hints for scripts) for accepted graph SQL and
  explicit `RowFallback` diagnostics otherwise.
- **CLI**: `axion graph query|exec --data-dir <dir> --sql <sql> [--profile <list>]
  [--param name=value ...]` executes a graph SQL script (queries/mutations/DDL/transactions,
  printing every statement result block) and auto-persists committed mutations for disk
  handles; `--param` binds `$name` (INT/FLOAT/BOOL/NULL/single-quoted TEXT); `axion graph
  plan --sql <sql>` prints planner route/backend/algorithm/columns/diagnostics.
- **Facade mutation/transaction APIs**: `Axion::execute_graph_sql` accepts scripts and
  returns the last result; `execute_graph_sql_script` returns all statement results;
  `prepare_graph_sql`/`plan_prepared_graph_sql`/`execute_prepared_graph_sql`/
  `execute_prepared_graph_sql_script` support prepared/normalized plans; disk handles
  append committed mutations to `graph.wal` (restoring in-memory state and WAL if append or
  replication fails), memory handles update in memory only. `GraphSqlService` (with
  pluggable `GraphSidecar`/`OsGraphSidecar` and optional `GraphReplicationHook`) is the
  shared graph backend installed into server frontends and can be used directly.
- **PGWire and SQL HTTP routing** (`server`/`sql-http` features + profile `graph`):
  `AxionServer::from_axion` moves the loaded graph into `GraphSqlService` and installs it
  as a hook on PGWire and SQL HTTP; `ServeConfig::with_graph_service` supports custom
  shared services, and a `graph` profile without a configured service fails closed before
  bind. Graph SQL is dispatched by prefix/script detection before the row engine:
  PGWire handles simple and prepared/extended query paths (including active graph
  transaction controls), and SQL HTTP exposes both graph dispatch on `POST /query` and a
  dedicated `POST /graph/query` endpoint. Requests without a graph hook fail closed (SQL
  HTTP `/graph/query` returns `403`/`42501`, graph SQL sent to `/query` falls through to the
  row engine and is rejected as invalid SQL). Server-side policy:
  - Read-only (`SqlHttpConfig::read_only`, `PgServerConfig::read_only`, or dynamic HA
    read-only) denies mutating graph statements with `42501`.
  - PGWire RBAC: `ReadOnly` sessions may execute read-only graph SQL/transactions but not
    graph mutations (`42501`); `ReadWrite`/`Admin` may mutate. Table/index-scoped API keys
    are denied graph SQL (`42501`); PostgreSQL auth (SCRAM/JWT/OIDC/LDAP/API keys), quotas,
    audit, and QoS still apply around the hook.
  - RLS/tenant/claim policies fail closed for graph SQL: if configured policies resolve to
    any non-empty row filter for the session (or tenant policy requires a claim), graph SQL
    is denied with `42501` rather than silently bypassing table RLS semantics. Graph data is
    not mapped to SQL tables; implement graph-level filtering in the application.
  - CLI `axion serve --profile server,graph` builds the same `GraphSqlService` with a
    sidecar store (encrypted via `EncryptedEnv` when `data_key_*` is set) and installs it
    on PGWire and optional SQL HTTP. Note: the standalone `axion graph query|exec` command
    currently opens plaintext `graph.snap` only (no `data_key_*` option), so an encrypted
    serve sidecar must be accessed through a key-aware embedding; plaintext serve/CLI
    sidecars are interchangeable.
  Limits: one shared graph backend per server (no per-session isolation; use one active
  graph transaction at a time), graph transactions are separate from SQL-table
  transactions (no cross-engine atomic commit), graph WAL is not replicated by sync/CDC,
  and HTTP graph Arrow export/`/query-arrow` remains SQL-table only (`/graph/query`
  returns JSON rows). Graph changes are WAL-durable and replicated by `axion-ha` as
  opaque auxiliary frames (see WAL/HA section below and `docs/ha.md`).

## WAL, checkpoints, and HA replication

`Graph::checkpoint_persistent(env, "graph.snap", "graph.wal")` writes snapshot v2
atomically (temp + sync + rename) then resets `graph.wal` to a 32-byte header whose
`base_seq`/`epoch`/`checkpoint_crc` match the snapshot. `Graph::append_wal` appends
canonical records `[magic AXGW header][AXGR frames]`; each frame carries version, kind,
`seq`, `epoch`, payload length and CRC32C, and sequence numbers are contiguous.
`Graph::load_persistent` replays committed WAL transactions over the snapshot; a trailing
torn frame or trailing open transaction (Begin/mutations without Commit/Rollback) is
recoverably truncated to the last complete commit marker, while bad magic, header CRC,
frame CRC, unknown version/kind, sequence gap, epoch mismatch, missing-snapshot non-zero
WAL base, or snapshot/WAL checksum mismatch fail closed (`CorruptWal`/`CorruptSnapshot`).
`GraphWalBatch` encodes/decodes bounded committed batches (max 4096 frames / 16 MiB);
`Graph::apply_wal_batch` validates epoch/continuity, applies committed transactions
idempotently (`Ok(false)` for already-applied batches), and returns `WalGap` when a
resnapshot is required. `export_wal_frames(env, "graph.wal", after_seq, max_frames,
max_bytes)` exports a bounded committed prefix; a single transaction larger than the
bound fails closed with `WalGap`. `Graph::install_persistent_snapshot` installs a
validated v2 snapshot and resets the WAL base for bootstrap. The `Graph::save`/`load`
snapshot API remains available and is snapshot-only (no WAL); v2 snapshots decode with
`decode_snapshot_meta`. The graph kernel still performs all file I/O through
`Environment` (no OS I/O, wall clock, entropy, or external dependencies).

### HA graph replication

`GraphSqlService` optionally installs a `GraphReplicationHook`
(`set_replication_hook`): after a graph SQL commit appends a WAL batch locally it calls
`hook.replicate(&batch)` before releasing the graph lock; write prechecks call
`check_write_allowed()` (used to reject standby writes). On replication failure the
in-memory graph and local graph WAL are rolled back/failed closed. `axion serve --profile
server,ha,graph` wires this into `axion-ha`: each batch is encoded as an opaque aux
payload (`AXHX` wrapper around `GraphWalBatch`) stored in the HA log as an ordered entry
with the current engine LSN (not advancing engine LSN), streamed and quorum-acknowledged
like SQL WAL entries. Standby `HaStandby` applies aux batches through
`GraphSqlService::apply_replication_batch`, which is idempotent by graph sequence and
checkpoints its local encrypted/plaintext graph files; aux frames carry no engine WAL
and do not change SQL LSN/transaction atomicity. On snapshot bootstrap the primary sends
an auxiliary snapshot stream (`MSG_AUX_START/CHUNK/END`: canonical v2 graph snapshot bytes
with length/CRC checks) before the engine snapshot; standby `receive_snapshot` installs it
via `GraphSqlService::install_replication_snapshot` and the primary forces snapshot
bootstrap whenever graph aux history exists at a compacted base. Graph and SQL
transactions remain separate (no distributed atomic commit across graph and tables).

Limits: graph aux replication is only wired for `axion serve --ha-*` (not `axion-dr-agent`
backup DR or sync); graph mutation batches must fit the bounded 16 MiB / 4096-frame batch
(oversized graph transactions fail closed), replication is synchronous with quorum for
graph SQL commits but graph reads on standbys can lag; manual/auto failover survives
replicated graph state and resnapshot handles lagging/empty standbys, but no multi-writer
graph consensus or online graph rekey beyond offline `axion rekey` is provided.

## Verification and benchmark

Tests in `crates/axion-graph/tests/` (plus facade `crates/axion/tests/graph.rs`,
`crates/axion/tests/graph_server.rs`, `crates/axion/tests/profiles.rs`, compiler/manifest
graph tests):


- `graph.rs`: validation/updates, label/property filters/limits, neighbor/CSR ordering,
  BFS/DFS semantics, unweighted/weighted shortest paths, weak/strong components, PageRank,
  triangle counting, capability hook, and seeded fuzz comparisons (seeds 1, 7, 42, 99, 2026)
  against independent naive BFS/DFS/shortest-path/Dijkstra/component/triangle/PageRank
  oracles plus snapshot round-trips.
- `persistence.rs`: canonical encoding/insertion-order independence, all `Value` variants,
  header/CRC/truncation/trailing/version tamper rejection, `SimEnv` atomic save/crash/fault
  injection (rename failure preserves old snapshot, temp cleanup), and `OsEnv` reopen,
  corruption, repair, and missing-path fail-closed checks.
- `wal_persistence.rs` (crates/axion-graph/tests): SimEnv crash between WAL append and
  checkpoint, replay, checkpoint compaction, torn-tail/uncommitted-tail truncation and
  contiguous append after recovery, header/frame/snapshot/WAL tamper fail-closed, legacy
  v1 decode/upgrade, bounded export/import/idempotent apply/WalGap, and replicated snapshot
  install determinism/metadata.
- `graph_wal.rs` (crates/axion/tests): facade SQL WAL replay/rollback markers/failed-script
  atomicity, checkpoint compaction, corrupt WAL fail-closed, torn-tail reopen, typed
  `graph_mut` staged-until-`save_graph` semantics.
- `graph_ha.rs` (crates/axion-cli/tests): real multi-process HA primary/standby/late
  standby graph replication, rollback, read-only rejection, compacted-base aux snapshot
  bootstrap, and force-promote failover preserving graph state.
- `pgq.rs` (crates/axion-graph/tests): MATCH directions/labels/property filters/multihop/
  cycles/self-loops/parallel edges, WHERE operators and NULL three-valued logic, ORDER
  BY/LIMIT/OFFSET deterministic ordering, all `Value` variants, `CALL GRAPH` algorithms,
  parser/unsupported-form fail-closed errors, injection-like string literals, `GraphSqlResult`
  conversion, and planner Graph/RowFallback routing diagnostics.
- `pgq_wave6.rs` (crates/axion-graph/tests): comments/quoted identifiers/multi-statement
  scripts and atomicity, scalar expressions/functions/typed literals/typed errors, implicit
  grouping/empty aggregates, OPTIONAL MATCH/WITH node+scalar projections/UNION [ALL],
  variable-length simple paths/cap/cycle safety, mutation validation/all Value variants/
  DELETE cascade/SET, transaction abort/savepoints/script rollback, prepared normalized plans,
  and planner statement metadata.
- `pgq_wave7.rs` (crates/axion-graph/tests): DISTINCT/aggregate DISTINCT/GROUP BY/HAVING
  (implicit/explicit/pruned/errors), CASE/IN/LIKE/ESCAPE/BETWEEN/IS TRUE|FALSE/NULL and
  precedence/chained-comparison rejection, list/map literals/indexing/string functions/
  JSONB map limits, correlated/nested EXISTS, WITH ORDER BY/DISTINCT/GROUP BY/LIMIT/OFFSET,
  UNION column/static-type checks, pattern SET/replace/label/DELETE/DETACH/atomicity,
  DDL constraints on node/edge create/set/relabel/drop-in-use, MERGE create/match/conflict,
  transaction/script atomicity edge cases (mid-script commit errors, statement restore,
  savepoint catalog rollback), parameter bindings/prepared plans/limits/caps, deterministic
  seeded property queries against independent oracles, all typed label fields, and v2
  catalog snapshot roundtrip/tamper; `persistence.rs` covers legacy v1 decode/re-encode.
- `crates/axion/tests/graph.rs`: facade SQL queries/mutations/transactions/prepared plans,
  WAL/sidecar persistence/reopen, capability gating, corrupt/tampered sidecar/WAL
  fail-closed, memory-handle behavior, wave7 DDL/MERGE/advanced queries/params/reopen,
  and `GraphSqlService` read-only/save-failure rollback.
- `crates/axion/tests/graph_server.rs` (feature `graph`+`server`): real TCP PGWire graph
  queries/mutations/transactions, SQL HTTP `/query` + `/graph/query`, sidecar persistence
  after stop/reopen, auth token/read-only `42501`, PGWire RBAC/read_only/RLS fail-closed,
  and graph-disabled fail-closed behavior.
- `crates/axion-cli/tests/graph_cli.rs`/`serve_cli.rs`: `axion graph query|exec|plan`,
  mutations/transactions/DDL/MERGE/params/persistence, and `axion serve --profile
  server,graph` routing and sidecar persistence.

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

- In-memory, single-threaded graph store with explicit base-snapshot transactions/savepoints
  and one active transaction at a time; no MVCC, concurrent writers, or per-session graph
  transactions (graph transactions are shared server-wide); WAL recovery recovers committed
  transactions and discards trailing uncommitted/torn tails.
- Any mutation followed by a query rebuilds all CSR/label caches lazily in O(V + E); there is
  no incremental CSR maintenance. Bulk loading should add all nodes/edges first, then query.
- No secondary property indexes/zone maps beyond the optional node filters, snapshot
  format, and bounded SQL/PGQ engine; graph SQL matching scans nodes/edges deterministically
  (O(pattern hops x edges); variable-length simple paths are bounded by cap 16 and simple
  node paths) rather than using CSRs. There is no full Cypher/PGQ, no joins between graph
  SQL and SQL tables (no graph↔TableEngine join bridge), and no full Cypher/general
  subqueries/pattern-level CREATE/UNWIND etc. Aggregations/UNION/ORDER BY/GROUP BY/distinct
  materialize in memory under the 100k row cap. Graph DDL is limited to node/edge label
  declarations with optional strict property schemas in snapshot v2 (no `ALTER`, defaults,
  uniqueness/FK constraints beyond edge endpoints and declared types/NOT NULL).
- Graph SQL scripts outside a transaction are atomic and durable through `graph.wal` +
  `graph.snap`; explicit transactions append Begin/Commit/Rollback markers only on commit/
  rollback (uncommitted in-memory changes are discarded on crash/reopen); typed `graph_mut`
  edits stage until `save_graph`. Graph state is not transactionally atomic with SQL tables/
  SQL transactions; graph mutations are included in `axion backup`/restore via
  `BackupFileKind::Sidecar` `graph.snap`/`graph.wal` and replicated by `axion serve --ha-*`
  via aux frames, but not by sync/CDC or `/query-arrow` (JSON only). Server graph state is
  one shared backend across sessions; closing a connection does not auto-rollback an active
  graph transaction (send `ROLLBACK`/`ROLLBACK GRAPH`).
- SQL HTTP `/graph/query` and graph hook dispatch are gated by the `graph` profile/hook;
  without the hook graph SQL is rejected by the row engine. RLS/tenant policies are not
  applied row-wise to graph nodes/edges; graph SQL fails closed for sessions with
  applicable SQL row/tenant policies. Typed `GraphQuery`/algorithms still lack edge-property
  filters and weighted `CALL` paths remains unavailable in SQL.
- Snapshots are whole-graph in-memory encode/decode; large graphs must fit in memory.
- PageRank uses `f64` single-threaded accumulation (deterministic for a fixed build/platform
  but not a cross-platform bit-exact guarantee against different optimizer/FMA behavior).
- Shortest-path and traversal node filters apply to nodes other than the start node; edge
  property filters are not part of traversal options (use edge labels or inspect edges).
- No encryption/crypto layer in this crate; wrap `Environment` with `EncryptedEnv` (as
  `axion serve` and `axion rekey` do for encrypted graph sidecars/WAL) or store snapshots in
  encrypted storage if needed. WAL is unbounded until `checkpoint_persistent`/`save_graph`
  compaction.
