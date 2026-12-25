use std::collections::BTreeMap;

use axion_graph::{
    execute_graph_sql, plan_graph_sql, Graph, GraphError, GraphOperation, GraphSqlRoute,
};
use axion_schema::{parse_inet, ColumnType, QueryResult, Value};

fn props(pairs: Vec<(&str, Value)>) -> BTreeMap<String, Value> {
    pairs
        .into_iter()
        .map(|(key, value)| (key.to_string(), value))
        .collect()
}

fn sample_graph() -> Graph {
    let mut graph = Graph::new();
    graph
        .add_node(
            1i64,
            "Person",
            props(vec![
                ("name", Value::Text("Alice".into())),
                ("age", Value::Int(30)),
                ("active", Value::Bool(true)),
                ("score", Value::Float(1.5)),
            ]),
        )
        .unwrap();
    graph
        .add_node(
            2i64,
            "Person",
            props(vec![
                ("name", Value::Text("Bob".into())),
                ("age", Value::Int(25)),
                ("active", Value::Bool(false)),
                ("score", Value::Float(2.0)),
            ]),
        )
        .unwrap();
    graph
        .add_node(
            3i64,
            "Person",
            props(vec![
                ("name", Value::Text("Cara".into())),
                ("age", Value::Int(30)),
                ("active", Value::Bool(true)),
                ("score", Value::Float(3.25)),
            ]),
        )
        .unwrap();
    graph
        .add_node(
            4i64,
            "Company",
            props(vec![("name", Value::Text("Acme".into()))]),
        )
        .unwrap();
    graph
        .add_node(
            "ada",
            "Person",
            props(vec![
                ("name", Value::Text("Ada".into())),
                ("age", Value::Int(40)),
                ("active", Value::Bool(true)),
            ]),
        )
        .unwrap();
    graph
        .add_node(
            5i64,
            "Person",
            props(vec![
                ("name", Value::Text("NoAge".into())),
                ("age", Value::Null),
            ]),
        )
        .unwrap();
    graph
        .add_edge(
            10i64,
            "KNOWS",
            1i64,
            2i64,
            props(vec![("since", Value::Int(2020)), ("w", Value::Float(4.0))]),
        )
        .unwrap();
    graph
        .add_edge(
            11i64,
            "KNOWS",
            2i64,
            3i64,
            props(vec![("since", Value::Int(2021)), ("w", Value::Float(2.0))]),
        )
        .unwrap();
    graph
        .add_edge(
            12i64,
            "KNOWS",
            3i64,
            1i64,
            props(vec![("since", Value::Int(2019)), ("w", Value::Float(1.0))]),
        )
        .unwrap();
    graph
        .add_edge(
            13i64,
            "KNOWS",
            1i64,
            3i64,
            props(vec![("since", Value::Int(2018)), ("w", Value::Float(5.0))]),
        )
        .unwrap();
    graph
        .add_edge(
            14i64,
            "SELF",
            2i64,
            2i64,
            props(vec![("ok", Value::Bool(true))]),
        )
        .unwrap();
    graph
        .add_edge(15i64, "WORKS_AT", 1i64, 4i64, BTreeMap::new())
        .unwrap();
    graph
        .add_edge(16i64, "KNOWS", "ada", 1i64, BTreeMap::new())
        .unwrap();
    graph
        .add_edge(
            17i64,
            "KNOWS",
            1i64,
            2i64,
            props(vec![("since", Value::Int(2022)), ("w", Value::Float(4.0))]),
        )
        .unwrap();
    graph
}

fn query(graph: &mut Graph, sql: &str) -> axion_graph::GraphSqlResult {
    execute_graph_sql(graph, sql).unwrap_or_else(|err| panic!("query failed: {sql}\n{err}"))
}

#[test]
fn match_directions_labels_properties_multihop_and_cycles() {
    let mut graph = sample_graph();

    let out = query(
        &mut graph,
        "MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE a.age = 30 RETURN a, b ORDER BY a, b",
    );
    assert_eq!(out.columns, vec!["a", "b"]);
    assert_eq!(
        out.rows,
        vec![
            vec![Value::Int(1), Value::Int(2)],
            vec![Value::Int(1), Value::Int(2)],
            vec![Value::Int(1), Value::Int(3)],
            vec![Value::Int(3), Value::Int(1)],
        ]
    );

    // Node/edge property filters and `id()`.
    let filtered = query(
        &mut graph,
        "MATCH (a:Person {age: 30})-[e:KNOWS {since: 2020}]->(b:Person) RETURN a.name AS an, b.name AS bn, e, id(a), id(e)",
    );
    assert_eq!(filtered.columns, vec!["an", "bn", "e", "id(a)", "id(e)"]);
    assert_eq!(
        filtered.rows,
        vec![vec![
            Value::Text("Alice".into()),
            Value::Text("Bob".into()),
            Value::Int(10),
            Value::Int(1),
            Value::Int(10),
        ]]
    );

    // Incoming and undirected directions.
    let incoming = query(
        &mut graph,
        "MATCH (a:Person {name: 'Alice'})<-[:KNOWS]-(b) RETURN b ORDER BY b",
    );
    assert_eq!(
        incoming.rows,
        vec![vec![Value::Int(3)], vec![Value::Text("ada".into())],]
    );
    let both = query(
        &mut graph,
        "MATCH (a {name: 'Alice'})-[:KNOWS]-(b) RETURN b ORDER BY b",
    );
    assert_eq!(
        both.rows,
        vec![
            vec![Value::Int(2)],
            vec![Value::Int(2)],
            vec![Value::Int(3)],
            vec![Value::Int(3)],
            vec![Value::Text("ada".into())],
        ]
    );

    // Self-loop matching (distinct variables both bind the same node).
    let self_loop = query(&mut graph, "MATCH (a)-[:SELF]->(b) RETURN a, b");
    assert_eq!(self_loop.rows, vec![vec![Value::Int(2), Value::Int(2)]]);
    // Undirected self-loop must not be emitted twice.
    let self_loop_both = query(&mut graph, "MATCH (a)-[:SELF]-(b) RETURN a, b");
    assert_eq!(
        self_loop_both.rows,
        vec![vec![Value::Int(2), Value::Int(2)]]
    );

    // Repeated variable enforces same-node equality -> directed 2-hop cycles.
    let cycles = query(
        &mut graph,
        "MATCH (a:Person)-[:KNOWS]->(b:Person)-[:KNOWS]->(a:Person) RETURN a, b ORDER BY a, b",
    );
    assert_eq!(
        cycles.rows,
        vec![
            vec![Value::Int(1), Value::Int(3)],
            vec![Value::Int(3), Value::Int(1)],
        ]
    );

    // Multi-hop chain, anonymous node, and parallel edges retain deterministic order.
    let chain = query(
        &mut graph,
        "MATCH (a:Person {name: 'Alice'})-[:KNOWS]->()-[:KNOWS]->(c:Person) RETURN a, c ORDER BY a, c",
    );
    assert_eq!(
        chain.rows,
        vec![
            vec![Value::Int(1), Value::Int(1)],
            vec![Value::Int(1), Value::Int(3)],
            vec![Value::Int(1), Value::Int(3)],
        ]
    );
    let parallel = query(
        &mut graph,
        "MATCH (a)-[e:KNOWS]->(b:Person {name: 'Bob'}) RETURN e ORDER BY e",
    );
    assert_eq!(
        parallel.rows,
        vec![vec![Value::Int(10)], vec![Value::Int(17)]]
    );

    // Single-node pattern and ordering by node id.
    let persons = query(&mut graph, "MATCH (p:Person) RETURN p ORDER BY p LIMIT 3");
    assert_eq!(
        persons.rows,
        vec![
            vec![Value::Int(1)],
            vec![Value::Int(2)],
            vec![Value::Int(3)],
        ]
    );

    // Partial label/property return and missing properties -> NULL.
    let missing = query(
        &mut graph,
        "MATCH (p:Person {name: 'Alice'}) RETURN p.missing, p.age",
    );
    assert_eq!(missing.rows, vec![vec![Value::Null, Value::Int(30)]]);
}

#[test]
fn where_three_valued_logic_and_operators() {
    let ordered = |sql: &str| -> Vec<Value> {
        let mut graph = sample_graph();
        query(&mut graph, sql)
            .rows
            .into_iter()
            .map(|row| row[0].clone())
            .collect()
    };

    assert_eq!(
        ordered("MATCH (p:Person) WHERE p.age >= 30 RETURN p ORDER BY p"),
        vec![Value::Int(1), Value::Int(3), Value::Text("ada".into()),]
    );
    assert_eq!(
        ordered("MATCH (p:Person) WHERE p.age < 30 RETURN p ORDER BY p"),
        vec![Value::Int(2)]
    );
    assert_eq!(
        ordered("MATCH (p:Person) WHERE p.age = 30 AND p.active = TRUE RETURN p ORDER BY p"),
        vec![Value::Int(1), Value::Int(3)]
    );
    assert_eq!(
        ordered("MATCH (p:Person) WHERE p.name = 'Bob' OR p.age = 30 RETURN p ORDER BY p"),
        vec![Value::Int(1), Value::Int(2), Value::Int(3)]
    );
    assert_eq!(
        ordered("MATCH (p:Person) WHERE NOT p.active = FALSE RETURN p ORDER BY p"),
        vec![Value::Int(1), Value::Int(3), Value::Text("ada".into())]
    );
    assert_eq!(
        ordered("MATCH (p:Person) WHERE NOT (p.age < 30 OR p.active = FALSE) RETURN p ORDER BY p"),
        vec![Value::Int(1), Value::Int(3), Value::Text("ada".into())]
    );
    assert_eq!(
        ordered("MATCH (p:Person) WHERE p.age <> 30 RETURN p ORDER BY p"),
        vec![Value::Int(2), Value::Text("ada".into())]
    );
    assert_eq!(
        ordered("MATCH (p:Person) WHERE p.age != 30 RETURN p ORDER BY p"),
        vec![Value::Int(2), Value::Text("ada".into())]
    );
    // Numeric cross-type ordering works, strict equality does not coerce.
    assert_eq!(
        ordered("MATCH (p:Person) WHERE p.age > 29.5 RETURN p ORDER BY p"),
        vec![Value::Int(1), Value::Int(3), Value::Text("ada".into()),]
    );
    assert!(ordered("MATCH (p:Person) WHERE p.age = 30.0 RETURN p").is_empty());
    assert!(ordered("MATCH (p:Person) WHERE p.name = 30 RETURN p").is_empty());

    // NULL/missing comparisons are unknown (filtered); IS [NOT] NULL is explicit.
    assert!(ordered("MATCH (p:Person) WHERE p.age = NULL RETURN p").is_empty());
    assert!(ordered("MATCH (p:Person) WHERE NOT (p.age = NULL) RETURN p").is_empty());
    assert_eq!(
        ordered("MATCH (p:Person) WHERE p.age IS NULL RETURN p ORDER BY p"),
        vec![Value::Int(5)]
    );
    assert_eq!(
        ordered("MATCH (p:Person) WHERE p.missing IS NULL RETURN p ORDER BY p LIMIT 2"),
        vec![Value::Int(1), Value::Int(2)]
    );
    assert_eq!(
        ordered("MATCH (p:Person) WHERE p.age IS NOT NULL RETURN p ORDER BY p"),
        vec![
            Value::Int(1),
            Value::Int(2),
            Value::Int(3),
            Value::Text("ada".into()),
        ]
    );
    // Three-valued AND/OR with NULL.
    assert!(ordered("MATCH (p:Person) WHERE p.age = NULL OR p.age = 99 RETURN p").is_empty());
    assert_eq!(
        ordered("MATCH (p:Person) WHERE p.age = NULL OR p.name = 'Bob' RETURN p"),
        vec![Value::Int(2)]
    );
    assert!(ordered("MATCH (p:Person) WHERE p.age = NULL AND p.name = 'Bob' RETURN p").is_empty());
    // Literal left operand is allowed.
    assert_eq!(
        ordered("MATCH (p:Person) WHERE 30 = p.age AND 'Alice' = p.name RETURN p"),
        vec![Value::Int(1)]
    );
}

#[test]
fn ordering_nulls_limit_and_aliases() {
    let mut graph = sample_graph();

    // ORDER BY alias and expression, DESC reverses non-null values but keeps NULLs last.
    let by_age = query(
        &mut graph,
        "MATCH (p:Person) RETURN p, p.age AS age ORDER BY age DESC, p ASC",
    );
    assert_eq!(
        by_age.rows,
        vec![
            vec![Value::Text("ada".into()), Value::Int(40)],
            vec![Value::Int(1), Value::Int(30)],
            vec![Value::Int(3), Value::Int(30)],
            vec![Value::Int(2), Value::Int(25)],
            vec![Value::Int(5), Value::Null],
        ]
    );

    // ORDER BY non-projected property is allowed, as is bare-var equality output.
    let by_score = query(
        &mut graph,
        "MATCH (p:Person) WHERE p.age IS NOT NULL RETURN p ORDER BY p.score DESC, p ASC",
    );
    assert_eq!(
        by_score.rows,
        vec![
            vec![Value::Int(3)],
            vec![Value::Int(2)],
            vec![Value::Int(1)],
            vec![Value::Text("ada".into())],
        ]
    );

    // LIMIT 0 and LIMIT n; deterministic match order without ORDER BY.
    let none = query(&mut graph, "MATCH (p:Person) RETURN p LIMIT 0");
    assert!(none.rows.is_empty());
    let limited = query(&mut graph, "MATCH (p:Person) RETURN p ORDER BY p LIMIT 2");
    assert_eq!(limited.rows, vec![vec![Value::Int(1)], vec![Value::Int(2)]]);
    let unssorted = query(&mut graph, "MATCH (p:Person) RETURN p LIMIT 2");
    assert_eq!(
        unssorted.rows,
        vec![vec![Value::Int(1)], vec![Value::Int(2)]]
    );

    // ASC/DESC explicit.
    let asc = query(
        &mut graph,
        "MATCH (p:Person) WHERE p.age IS NOT NULL RETURN p ORDER BY p.age ASC, p DESC",
    );
    assert_eq!(
        asc.rows,
        vec![
            vec![Value::Int(2)],
            vec![Value::Int(3)],
            vec![Value::Int(1)],
            vec![Value::Text("ada".into())],
        ]
    );

    // OFFSET/LIMIT combinations.
    let offset = query(
        &mut graph,
        "MATCH (p:Person) RETURN p ORDER BY p OFFSET 1 LIMIT 2",
    );
    assert_eq!(
        offset.rows,
        vec![vec![Value::Int(2)], vec![Value::Int(3)]]
    );
    let offset_only = query(
        &mut graph,
        "MATCH (p:Person) RETURN p ORDER BY p LIMIT 1 OFFSET 1",
    );
    assert_eq!(offset_only.rows, vec![vec![Value::Int(2)]]);
    let offset_past = query(
        &mut graph,
        "MATCH (p:Person) RETURN p ORDER BY p OFFSET 99",
    );
    assert!(offset_past.rows.is_empty());
    // Multiple statements in one script return the last result.
    let script = query(
        &mut graph,
        "MATCH (p:Person {name: 'Alice'}) RETURN p; MATCH (p:Person {name: 'Bob'}) RETURN p",
    );
    assert_eq!(script.rows, vec![vec![Value::Int(2)]]);
}

#[test]
fn all_value_variants_null_and_deterministic_order_by_type() {
    let mut graph = Graph::new();
    let rich = props(vec![
        ("null", Value::Null),
        ("int", Value::Int(-5)),
        ("float", Value::Float(1.25)),
        ("bool", Value::Bool(true)),
        ("text", Value::Text("héllo".into())),
        ("blob", Value::Blob(vec![0, 1, 2, 255])),
        ("date", Value::Date(-100)),
        ("ts", Value::Timestamp(1_700_000_000_000_000)),
        ("tstz", Value::TimestampTz(-42)),
        ("uuid", Value::Uuid([7u8; 16])),
        (
            "jsonb",
            Value::Jsonb(axion_json::parse("{\"b\":2,\"a\":1}").unwrap()),
        ),
        (
            "array",
            Value::Array(vec![Value::Int(1), Value::Text("two".into()), Value::Null]),
        ),
        ("inet", Value::Inet(parse_inet("127.0.0.1/32").unwrap())),
    ]);
    graph.add_node(1i64, "Rich", rich.clone()).unwrap();
    graph
        .add_node(
            2i64,
            "Rich",
            props(vec![
                ("text", Value::Text("alpha".into())),
                ("int", Value::Int(9)),
            ]),
        )
        .unwrap();
    graph
        .add_edge(
            10i64,
            "E",
            1i64,
            2i64,
            props(vec![("blob", Value::Blob(vec![9]))]),
        )
        .unwrap();

    let result = query(
        &mut graph,
        "MATCH (r:Rich {int: -5}) RETURN r.null, r.int, r.float, r.bool, r.text, r.blob, r.date, r.ts, r.tstz, r.uuid, r.jsonb, r.array, r.inet",
    );
    assert_eq!(result.columns.len(), 13);
    assert_eq!(
        result.rows,
        vec![vec![
            Value::Null,
            Value::Int(-5),
            Value::Float(1.25),
            Value::Bool(true),
            Value::Text("héllo".into()),
            Value::Blob(vec![0, 1, 2, 255]),
            Value::Date(-100),
            Value::Timestamp(1_700_000_000_000_000),
            Value::TimestampTz(-42),
            Value::Uuid([7u8; 16]),
            Value::Jsonb(axion_json::parse("{\"a\":1,\"b\":2}").unwrap()),
            Value::Array(vec![Value::Int(1), Value::Text("two".into()), Value::Null]),
            Value::Inet(parse_inet("127.0.0.1/32").unwrap()),
        ]]
    );

    // Explicit null property matches `{null: null}` and missing keys compare as NULL too.
    let null_filter = query(&mut graph, "MATCH (r:Rich {null: NULL}) RETURN r");
    assert_eq!(
        null_filter.rows,
        vec![vec![Value::Int(1)], vec![Value::Int(2)]]
    );
    let explicit_null_filter = query(&mut graph, "MATCH (r:Rich {null: NULL, int: -5}) RETURN r");
    assert_eq!(explicit_null_filter.rows, vec![vec![Value::Int(1)]]);
    let missing_filter = query(&mut graph, "MATCH (r:Rich {nope: NULL}) RETURN r");
    assert_eq!(
        missing_filter.rows,
        vec![vec![Value::Int(1)], vec![Value::Int(2)],]
    );
    let explicit_null = query(
        &mut graph,
        "MATCH (r:Rich) WHERE r.null IS NULL AND r.missing IS NULL AND r.int IS NOT NULL RETURN r",
    );
    assert_eq!(
        explicit_null.rows,
        vec![vec![Value::Int(1)], vec![Value::Int(2)]]
    );

    // Edge property values and ordering by rich types. Pattern property maps only accept
    // literals (not expressions) and fail closed.
    assert!(execute_graph_sql(
        &mut graph,
        "MATCH (a)-[e {blob: e.blob}]->(b) RETURN e.blob"
    )
    .is_err());
    let edge_out = query(&mut graph, "MATCH (a)-[e]->(b) RETURN e.blob");
    assert_eq!(edge_out.rows, vec![vec![Value::Blob(vec![9])]]);

    let mut dates = Graph::new();
    dates
        .add_node(1i64, "D", props(vec![("v", Value::Date(5))]))
        .unwrap();
    dates
        .add_node(2i64, "D", props(vec![("v", Value::Date(-1))]))
        .unwrap();
    dates
        .add_node(3i64, "D", props(vec![("v", Value::Null)]))
        .unwrap();
    let ordered = query(&mut dates, "MATCH (d:D) RETURN d ORDER BY d.v ASC, d ASC");
    assert_eq!(
        ordered.rows,
        vec![
            vec![Value::Int(2)],
            vec![Value::Int(1)],
            vec![Value::Int(3)],
        ]
    );
    let ordered_desc = query(&mut dates, "MATCH (d:D) RETURN d ORDER BY d.v DESC, d ASC");
    assert_eq!(
        ordered_desc.rows,
        vec![
            vec![Value::Int(1)],
            vec![Value::Int(2)],
            vec![Value::Int(3)],
        ]
    );
}

#[test]
fn call_graph_algorithms() {
    let mut graph = sample_graph();

    let neighbors = query(&mut graph, "CALL GRAPH.NEIGHBORS(1, 'OUT', 'KNOWS', 2)");
    assert_eq!(neighbors.columns, vec!["node"]);
    assert_eq!(
        neighbors.rows,
        vec![vec![Value::Int(2)], vec![Value::Int(3)]]
    );
    let incoming = query(&mut graph, "CALL GRAPH.NEIGHBORS(3, 'IN', 'KNOWS')");
    assert_eq!(
        incoming.rows,
        vec![vec![Value::Int(1)], vec![Value::Int(2)]]
    );
    let both = query(&mut graph, "CALL GRAPH.NEIGHBORS(3, 'BOTH', NULL, 0)");
    assert!(both.rows.is_empty());
    let default_dir = query(&mut graph, "CALL GRAPH.NEIGHBORS(3)");
    assert_eq!(
        default_dir.rows,
        vec![vec![Value::Int(1)]],
        "default direction is OUT and edge label is unrestricted"
    );

    let path = query(&mut graph, "CALL GRAPH.SHORTEST_PATH(1, 3, 'KNOWS')");
    assert_eq!(path.columns, vec!["nodes", "edges", "cost"]);
    assert_eq!(
        path.rows,
        vec![vec![
            Value::Array(vec![Value::Int(1), Value::Int(3)]),
            Value::Array(vec![Value::Int(13)]),
            Value::Float(1.0),
        ]]
    );
    let no_path = query(&mut graph, "CALL GRAPH.SHORTEST_PATH(4, 1)");
    assert_eq!(
        no_path.rows,
        vec![vec![Value::Null, Value::Null, Value::Null]]
    );

    let ranked = query(&mut graph, "CALL GRAPH.PAGERANK('KNOWS')");
    assert_eq!(ranked.columns, vec!["node", "score"]);
    assert_eq!(ranked.rows.len(), 6);
    assert!(matches!(ranked.rows[0][0], Value::Int(_) | Value::Text(_)));
    match ranked.rows[0][1] {
        Value::Float(score) => assert!(score > 0.0),
        _ => panic!("expected float pagerank score"),
    }

    let triangles = query(&mut graph, "CALL GRAPH.TRIANGLES()");
    assert_eq!(triangles.columns, vec!["triangles"]);
    assert_eq!(triangles.rows, vec![vec![Value::Int(1)]]);
}

#[test]
fn parser_and_unsupported_forms_fail_closed() {
    let mut graph = sample_graph();
    let cases = [
        "",
        "   ",
        "SELECT 1",
        "CREATE NODE 1",
        "MATCH (a) RETURN",
        "MATCH (a) WHERE RETURN a",
        "MATCH (a)-[:KNOWS](b) RETURN a",
        "MATCH (a)<-[:KNOWS]->(b) RETURN a",
        "MATCH (a)-[e:KNOWS->(b) RETURN a",
        "MATCH (a {age: 1, age: 2}) RETURN a",
        "MATCH (a:Person:Other) RETURN a",
        "MATCH (a) WHERE a.name = 'unterminated RETURN a",
        "MATCH (a) WHERE a.age = 1. RETURN a",
        "MATCH (a) RETURN a LIMIT -1",
        "MATCH (a) RETURN a LIMIT 1.5",
        "MATCH (a) WHERE b.age = 1 RETURN a",
        "MATCH (a) RETURN b",
        "MATCH (a) RETURN a, a",
        "MATCH (a) RETURN a AS x, a AS x",
        "MATCH (a)-[a:KNOWS]->(b) RETURN a",
        "MATCH (a) RETURN a trailing",
        "MATCH (a) WHERE a.age > RETURN a",
        "MATCH (return) RETURN return",
        "MATCH (a) RETURN a @",
        "MATCH (a) RETURN a ORDER BY unknown",
        "CALL GRAPH.NOPE()",
        "CALL GRAPH.TRIANGLES(1)",
        "CALL GRAPH.NEIGHBORS()",
        "CALL GRAPH.NEIGHBORS(1, 'SIDEWAYS')",
        "CALL GRAPH.NEIGHBORS(1, 'OUT', '')",
        "CALL GRAPH.NEIGHBORS(1, 'OUT', 'KNOWS', -1)",
        "CALL GRAPH.NEIGHBORS('', 'OUT')",
        "CALL GRAPH.NEIGHBORS(TRUE)",
        "CALL GRAPH.SHORTEST_PATH(1)",
        "CALL GRAPH.PAGERANK('K', 'extra')",
        "CALL NEIGHBORS(1)",
    ];
    for sql in cases {
        let err = match execute_graph_sql(&mut graph, sql) {
            Ok(result) => panic!("expected error for {sql:?}, got {result:?}"),
            Err(err) => err,
        };
        assert!(
            matches!(err, GraphError::Sql(_)),
            "expected Sql error for {sql:?}, got {err:?}"
        );
        assert!(!err.to_string().is_empty());
    }
}

#[test]
fn injection_like_strings_are_parsed_as_data_not_sql() {
    let mut graph = Graph::new();
    let injected = "x'; DROP TABLE p; --";
    graph
        .add_node(
            1i64,
            "Person",
            props(vec![("name", Value::Text(injected.into()))]),
        )
        .unwrap();
    graph
        .add_node(
            2i64,
            "Person",
            props(vec![("name", Value::Text("bob".into()))]),
        )
        .unwrap();
    graph
        .add_edge(10i64, "KNOWS", 1i64, 2i64, BTreeMap::new())
        .unwrap();

    let result = execute_graph_sql(
        &mut graph,
        "MATCH (a:Person) WHERE a.name = 'x''; DROP TABLE p; --' RETURN a",
    )
    .unwrap();
    assert_eq!(result.rows, vec![vec![Value::Int(1)]]);

    let result = execute_graph_sql(
        &mut graph,
        "MATCH (a:Person)-[e {note: 'it''s -- fine'}]->(b) RETURN a",
    )
    .unwrap();
    // No edge has the note property: strict filter excludes it, no syntax error.
    assert!(result.rows.is_empty());

    // A string with a semicolon/multiple-statement payload inside quotes stays data.
    let result = execute_graph_sql(
        &mut graph,
        "MATCH (a:Person) WHERE a.name = 'bob' RETURN a; -- trailing comment is ignored",
    )
    .unwrap();
    assert_eq!(result.rows, vec![vec![Value::Int(2)]]);

    // SQL comments are skipped outside string literals.
    let result = execute_graph_sql(&mut graph, "MATCH (a) RETURN a -- comment")
        .unwrap();
    assert_eq!(result.rows.len(), 2);
    // Still graph unchanged and useful.
    assert_eq!(sample_graph().node_count(), 6);
    assert_eq!(graph.node_count(), 2);
}

#[test]
fn graph_sql_result_converts_to_query_result() {
    let mut graph = sample_graph();
    let result = query(
        &mut graph,
        "MATCH (p:Person {name: 'Alice'}) RETURN id(p) AS id, p.name AS name, p.score AS score, p.missing AS missing",
    );
    let converted = result.into_query_result();
    match converted {
        QueryResult::Rows {
            columns,
            rows,
            plan,
        } => {
            assert_eq!(
                columns,
                vec![
                    ("id".to_string(), ColumnType::Int),
                    ("name".to_string(), ColumnType::Text),
                    ("score".to_string(), ColumnType::Float),
                    ("missing".to_string(), ColumnType::Text),
                ]
            );
            assert_eq!(
                rows,
                vec![vec![
                    Value::Int(1),
                    Value::Text("Alice".into()),
                    Value::Float(1.5),
                    Value::Null,
                ]]
            );
            assert_eq!(plan, axion_schema::ScanPlan::FullTableScan);
        }
        other => panic!("expected rows, got {other:?}"),
    }
}

#[test]
fn planner_routes_graph_and_non_graph_statements_with_diagnostics() {
    let match_plan = plan_graph_sql(
        "MATCH (a:Person)-[:KNOWS]->(b) WHERE a.age = 30 RETURN a, b ORDER BY b LIMIT 5",
    );
    assert_eq!(match_plan.route, GraphSqlRoute::Graph);
    assert_eq!(match_plan.capability, "graph");
    assert_eq!(match_plan.backend, "Graph");
    assert_eq!(match_plan.algorithm, "pgq-pattern-match");
    assert_eq!(match_plan.columns, vec!["a", "b"]);
    assert!(match_plan.diagnostics.is_empty());
    let hint = match_plan.hint.expect("graph hint");
    assert_eq!(hint.algorithm, "pgq-pattern-match");
    assert_eq!(hint.capability, "graph");
    assert_eq!(hint.backend, "Graph");
    assert_eq!(GraphOperation::Match.name(), "match");

    let call_plan = plan_graph_sql("CALL GRAPH.NEIGHBORS(1, 'OUT', 'KNOWS')");
    assert_eq!(call_plan.route, GraphSqlRoute::Graph);
    assert_eq!(call_plan.algorithm, "csr-adjacency");
    assert_eq!(call_plan.columns, vec!["node"]);
    assert_eq!(
        plan_graph_sql("CALL GRAPH.SHORTEST_PATH(1, 3)").algorithm,
        "bfs-shortest-path"
    );
    assert_eq!(
        plan_graph_sql("CALL GRAPH.PAGERANK()").algorithm,
        "pagerank"
    );
    assert_eq!(
        plan_graph_sql("CALL GRAPH.TRIANGLES()").algorithm,
        "degree-oriented-triangle-count"
    );

    for sql in [
        "SELECT * FROM people WHERE id = 1",
        "INSERT INTO people VALUES (1)",
        "CREATE TABLE people (id INT)",
        "UPDATE people SET age = 1",
        "",
        "matchmaker",
    ] {
        let plan = plan_graph_sql(sql);
        assert_eq!(plan.route, GraphSqlRoute::RowFallback, "{sql:?}");
        assert_eq!(plan.backend, "Row");
        assert_eq!(plan.capability, "graph");
        assert!(plan.hint.is_none());
        assert!(!plan.diagnostics.is_empty());
    }

    let delete_plan = plan_graph_sql("MATCH (a) DELETE a");
    assert_eq!(delete_plan.route, GraphSqlRoute::Graph);
    assert!(delete_plan.mutating);
    assert_eq!(delete_plan.columns, vec!["operation", "id"]);
    assert_eq!(
        delete_plan.hint.expect("mutation hint").algorithm,
        "pgq-pattern-mutation"
    );

    for sql in [
        "MATCH (a) RETURN",
        "MATCH (a:Person:Other) RETURN a",
        "CALL GRAPH.NOPE()",
    ] {
        let plan = plan_graph_sql(sql);
        assert_eq!(plan.route, GraphSqlRoute::RowFallback, "{sql:?}");
        assert!(plan.hint.is_none());
        assert!(
            plan.diagnostics
                .iter()
                .any(|d| d.contains("graph sql error")),
            "expected parse diagnostic for {sql:?}: {:?}",
            plan.diagnostics
        );
    }
}
