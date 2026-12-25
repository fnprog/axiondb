use std::collections::BTreeMap;

use axion_graph::{
    execute_graph_sql, execute_graph_sql_script, graph_sql_is_write, is_graph_sql,
    plan_graph_sql, plan_prepared_graph_sql, prepare_graph_sql, Graph, GraphError, GraphSqlRoute,
    GraphSqlScriptResult,
};
use axion_schema::Value;

fn props(pairs: Vec<(&str, Value)>) -> BTreeMap<String, Value> {
    pairs
        .into_iter()
        .map(|(key, value)| (key.to_string(), value))
        .collect()
}

fn sample() -> Graph {
    let mut g = Graph::new();
    g.add_node(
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
    g.add_node(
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
    g.add_node(
        3i64,
        "Person",
        props(vec![
            ("name", Value::Text("Cara".into())),
            ("age", Value::Int(30)),
            ("active", Value::Bool(true)),
            ("score", Value::Float(2.5)),
        ]),
    )
    .unwrap();
    g.add_node(
        4i64,
        "Person",
        props(vec![
            ("name", Value::Text("Dana".into())),
            ("age", Value::Null),
            ("active", Value::Bool(true)),
        ]),
    )
    .unwrap();
    g.add_node(5i64, "Company", props(vec![("name", Value::Text("Acme".into()))]))
        .unwrap();
    g.add_edge(
        10i64,
        "KNOWS",
        1i64,
        2i64,
        props(vec![("since", Value::Int(2020))]),
    )
    .unwrap();
    g.add_edge(
        11i64,
        "KNOWS",
        2i64,
        3i64,
        props(vec![("since", Value::Int(2021))]),
    )
    .unwrap();
    g.add_edge(12i64, "WORKS_AT", 1i64, 5i64, BTreeMap::new()).unwrap();
    g
}

fn q(g: &mut Graph, sql: &str) -> axion_graph::GraphSqlResult {
    execute_graph_sql(g, sql).unwrap_or_else(|err| panic!("query failed: {sql}\n{err}"))
}

#[test]
fn comments_quoted_identifiers_and_multi_statement_scripts() {
    let mut g = sample();
    let res = q(
        &mut g,
        "-- leading comment\nMATCH (\"p\":\"Person\") /* block */ WHERE \"p\".\"name\" = 'Alice' RETURN \"p\".\"name\" AS \"n\"",
    );
    assert_eq!(res.columns, vec!["n"]);
    assert_eq!(res.rows, vec![vec![Value::Text("Alice".into())]]);

    let script = execute_graph_sql_script(
        &mut g,
        "MATCH (p:Person {name: 'Alice'}) RETURN p; MATCH (p:Person {name: 'Bob'}) RETURN p AS b;",
    )
    .unwrap();
    assert_eq!(script.results.len(), 2);
    assert_eq!(script.results[0].rows, vec![vec![Value::Int(1)]]);
    assert_eq!(script.results[1].columns, vec!["b"]);
    assert_eq!(script.results[1].rows, vec![vec![Value::Int(2)]]);
    assert!(!script.mutated);
    assert!(!script.in_transaction);

    for bad in [
        "MATCH (a) RETURN a /* unterminated",
        ";;",
        "MATCH (a) RETURN a;;MATCH (b) RETURN b",
        "MATCH (a) RETURN a; SELECT 1",
    ] {
        assert!(
            matches!(execute_graph_sql(&mut g, bad), Err(GraphError::Sql(_))),
            "expected error for {bad:?}"
        );
    }
}

#[test]
fn scalar_expressions_functions_and_null_logic() {
    let mut g = sample();

    let lit = q(
        &mut g,
        "RETURN 1 + 2 * 3 AS x, (1 + 2) * 3 AS y, -5 % 3 AS m, 5 / 2 AS d, 5.0 / 2 AS df, 'a' || 'b' AS s, coalesce(NULL, NULL, 'z') AS c, lower('AbC') AS l, upper('AbC') AS u, length('héllo') AS n",
    );
    assert_eq!(
        lit.rows,
        vec![vec![
            Value::Int(7),
            Value::Int(9),
            Value::Int(-2),
            Value::Int(2),
            Value::Float(2.5),
            Value::Text("ab".into()),
            Value::Text("z".into()),
            Value::Text("abc".into()),
            Value::Text("ABC".into()),
            Value::Int(5),
        ]]
    );

    let computed = q(
        &mut g,
        "MATCH (p:Person) WHERE p.age IS NOT NULL RETURN p.name AS name, p.age + 1 AS age1, abs(-p.age) AS abs_age, round(p.score) AS rounded, label(p) AS lbl ORDER BY p",
    );
    assert_eq!(computed.columns, vec!["name", "age1", "abs_age", "rounded", "lbl"]);
    assert_eq!(
        computed.rows,
        vec![
            vec![
                Value::Text("Alice".into()),
                Value::Int(31),
                Value::Int(30),
                Value::Float(2.0),
                Value::Text("Person".into()),
            ],
            vec![
                Value::Text("Bob".into()),
                Value::Int(26),
                Value::Int(25),
                Value::Float(2.0),
                Value::Text("Person".into()),
            ],
            vec![
                Value::Text("Cara".into()),
                Value::Int(31),
                Value::Int(30),
                Value::Float(3.0),
                Value::Text("Person".into()),
            ],
        ]
    );

    let nulls = q(
        &mut g,
        "RETURN NULL + 1 AS a, 1 = NULL AS b, NOT NULL AS c, TRUE OR NULL AS d, FALSE AND NULL AS e, NULL IS NULL AS f, coalesce(NULL, NULL) AS h",
    );
    assert_eq!(
        nulls.rows,
        vec![vec![
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Bool(true),
            Value::Bool(false),
            Value::Bool(true),
            Value::Null,
        ]]
    );

    let edge = q(
        &mut g,
        "MATCH (a)-[e:KNOWS]->(b) RETURN type(e) AS t, e.since AS since, id(e) AS id ORDER BY e",
    );
    assert_eq!(edge.columns, vec!["t", "since", "id"]);
    assert_eq!(
        edge.rows,
        vec![
            vec![Value::Text("KNOWS".into()), Value::Int(2020), Value::Int(10)],
            vec![Value::Text("KNOWS".into()), Value::Int(2021), Value::Int(11)],
        ]
    );

    for bad in [
        "RETURN 1 / 0 AS x",
        "RETURN 1 % 0 AS x",
        "RETURN 'a' - 1 AS x",
        "RETURN 'x' || 1 AS x",
        "RETURN 1e308 * 1e308 AS x",
        "RETURN nope(1) AS x",
        "RETURN missing AS x",
        "RETURN lower('a', 'b') AS x",
        "RETURN lower(DISTINCT 'a') AS x",
        "RETURN count(DISTINCT *) AS x",
    ] {
        let err = execute_graph_sql(&mut g, bad).unwrap_err();
        assert!(matches!(err, GraphError::Sql(_)), "{bad:?} -> {err:?}");
    }
}

#[test]
fn aggregations_grouping_and_empty_groups() {
    let mut g = sample();

    let grouped = q(
        &mut g,
        "MATCH (p:Person) RETURN p.age AS age, count(p) AS n, count(*) AS rows_n, sum(p.age) AS total, min(p.age) AS lo, max(p.age) AS hi, avg(p.age) AS mean ORDER BY age",
    );
    assert_eq!(
        grouped.rows,
        vec![
            vec![
                Value::Int(25),
                Value::Int(1),
                Value::Int(1),
                Value::Int(25),
                Value::Int(25),
                Value::Int(25),
                Value::Float(25.0),
            ],
            vec![
                Value::Int(30),
                Value::Int(2),
                Value::Int(2),
                Value::Int(60),
                Value::Int(30),
                Value::Int(30),
                Value::Float(30.0),
            ],
            vec![
                Value::Null,
                Value::Int(1),
                Value::Int(1),
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
            ],
        ]
    );

    let counts = q(
        &mut g,
        "MATCH (p:Person) RETURN count(*) AS total, count(p.age) AS aged, count(p.missing) AS missing",
    );
    assert_eq!(counts.rows, vec![vec![Value::Int(4), Value::Int(3), Value::Int(0)]]);

    let empty = q(
        &mut g,
        "MATCH (p:Person {age: 999}) RETURN count(*) AS c, sum(p.age) AS s, min(p.age) AS lo",
    );
    assert_eq!(empty.rows, vec![vec![Value::Int(0), Value::Null, Value::Null]]);

    let std = q(
        &mut g,
        "MATCH (p:Person) RETURN count(p) AS c",
    );
    assert_eq!(std.rows, vec![vec![Value::Int(4)]]);

    for bad in [
        "MATCH (p:Person) WHERE count(p) > 1 RETURN p",
        "MATCH (p:Person) RETURN count(sum(p.age)) AS x",
        "MATCH (p:Person) RETURN p.age + count(*) AS x",
        "MATCH (p:Person) RETURN count(p.age, 1) AS x",
        "MATCH (p:Person) RETURN sum(*) AS x",
    ] {
        let err = execute_graph_sql(&mut g, bad).unwrap_err();
        assert!(matches!(err, GraphError::Sql(_)), "{bad:?} -> {err:?}");
    }
}

#[test]
fn optional_match_with_projections_and_union() {
    let mut g = Graph::new();
    g.add_node(1i64, "Person", props(vec![("name", Value::Text("A".into()))]))
        .unwrap();
    g.add_node(2i64, "Person", props(vec![("name", Value::Text("B".into()))]))
        .unwrap();
    g.add_node(3i64, "Company", props(vec![("name", Value::Text("C".into()))]))
        .unwrap();
    g.add_edge(10i64, "KNOWS", 1i64, 2i64, BTreeMap::new()).unwrap();
    g.add_edge(11i64, "WORKS_AT", 1i64, 3i64, BTreeMap::new()).unwrap();

    let with_node = q(
        &mut g,
        "MATCH (p:Person) WITH p, count(p) AS cnt MATCH (p)-[:WORKS_AT]->(c:Company) RETURN c.name AS co, cnt",
    );
    assert_eq!(
        with_node.rows,
        vec![vec![Value::Text("C".into()), Value::Int(1)]]
    );

    let optional = q(
        &mut g,
        "MATCH (p:Person) OPTIONAL MATCH (p)-[:KNOWS]->(f) RETURN p.name AS p, f.name AS f ORDER BY p, f",
    );
    assert_eq!(
        optional.rows,
        vec![
            vec![Value::Text("A".into()), Value::Text("B".into())],
            vec![Value::Text("B".into()), Value::Null],
        ]
    );

    let with_agg = q(
        &mut g,
        "MATCH (p:Person)-[:KNOWS]->(f) WITH p, count(f) AS cnt WHERE cnt = 1 RETURN p.name AS name, cnt ORDER BY p",
    );
    assert_eq!(
        with_agg.rows,
        vec![vec![Value::Text("A".into()), Value::Int(1)]]
    );

    let with_scalar = q(
        &mut g,
        "MATCH (p:Person) WITH p.name AS name WHERE name <> 'B' RETURN name ORDER BY name",
    );
    assert_eq!(with_scalar.rows, vec![vec![Value::Text("A".into())]]);

    let with_then_match = q(
        &mut g,
        "MATCH (p:Person {name: 'A'}) WITH p.name AS target MATCH (q:Company) WHERE q.name <> target RETURN q.name AS c",
    );
    assert_eq!(with_then_match.rows, vec![vec![Value::Text("C".into())]]);

    let union = q(
        &mut g,
        "MATCH (p:Person) RETURN p.name AS name UNION MATCH (c:Company) RETURN c.name AS name ORDER BY name",
    );
    assert_eq!(
        union.rows,
        vec![
            vec![Value::Text("A".into())],
            vec![Value::Text("B".into())],
            vec![Value::Text("C".into())],
        ]
    );

    // Duplicate rows are deduplicated by UNION and preserved by UNION ALL.
    let union_distinct = q(
        &mut g,
        "MATCH (p:Person) RETURN p.name AS name UNION MATCH (p:Person) RETURN p.name AS name ORDER BY name",
    );
    assert_eq!(union_distinct.rows.len(), 2);
    let union_all = q(
        &mut g,
        "MATCH (p:Person) RETURN p.name AS name UNION ALL MATCH (p:Person) RETURN p.name AS name ORDER BY name",
    );
    assert_eq!(union_all.rows.len(), 4);

    let union_tail = q(
        &mut g,
        "MATCH (p:Person) RETURN p.name AS name UNION ALL MATCH (c:Company) RETURN c.name AS name ORDER BY name DESC LIMIT 2 OFFSET 1",
    );
    assert_eq!(
        union_tail.rows,
        vec![
            vec![Value::Text("B".into())],
            vec![Value::Text("A".into())],
        ]
    );

    for bad in [
        "MATCH (p:Person) WITH p.name RETURN p.name",
        "MATCH (p:Person) RETURN p.name AS name UNION MATCH (c:Company) RETURN c.name AS name, c",
        "MATCH (p:Person) RETURN p.name AS name UNION MATCH (c:Company) RETURN c.name AS name ORDER BY p",
        "MATCH (p:Person) RETURN p.name AS name, p.name AS name",
        "MATCH (p:Person) WITH p AS p, p AS p RETURN p",
    ] {
        let err = execute_graph_sql(&mut g, bad).unwrap_err();
        assert!(matches!(err, GraphError::Sql(_)), "{bad:?} -> {err:?}");
    }
}

#[test]
fn variable_length_simple_paths_are_cycle_safe() {
    let mut g = Graph::new();
    for id in 1..=4i64 {
        g.add_node(id, "N", props(vec![("id", Value::Int(id))]))
            .unwrap();
    }
    g.add_edge(10i64, "E", 1i64, 2i64, BTreeMap::new()).unwrap();
    g.add_edge(11i64, "E", 2i64, 3i64, BTreeMap::new()).unwrap();
    g.add_edge(12i64, "E", 3i64, 1i64, BTreeMap::new()).unwrap();
    g.add_edge(13i64, "E", 1i64, 4i64, BTreeMap::new()).unwrap();
    g.add_edge(14i64, "E", 1i64, 2i64, BTreeMap::new()).unwrap(); // parallel edge

    let two = q(
        &mut g,
        "MATCH (a:N {id: 1})-[:E*2]->(b) RETURN b.id AS b ORDER BY b",
    );
    assert_eq!(
        two.rows,
        vec![vec![Value::Int(3)], vec![Value::Int(3)]]
    );

    let range = q(
        &mut g,
        "MATCH (a:N {id: 1})-[:E*1..3]->(b) RETURN b.id AS b ORDER BY b",
    );
    let ids: Vec<Value> = range.rows.into_iter().map(|row| row[0].clone()).collect();
    assert_eq!(
        ids,
        vec![
            Value::Int(2),
            Value::Int(2),
            Value::Int(3),
            Value::Int(3),
            Value::Int(4),
        ]
    );

    let bounded = q(
        &mut g,
        "MATCH (a:N {id: 1})-[:E*]->(b) RETURN count(*) AS paths",
    );
    // Simple paths only: cycles back to 1 are never revisited; cap is 16 but nodes stop at 4.
    let count = match bounded.rows[0][0] {
        Value::Int(v) => v,
        _ => panic!("expected int"),
    };
    assert!(count >= 5, "count={count}");

    let undirected = q(
        &mut g,
        "MATCH (a:N {id: 3})-[:E*1..2]-(b) RETURN count(*) AS paths",
    );
    assert!(matches!(undirected.rows[0][0], Value::Int(_)));

    for bad in [
        "MATCH (a)-[e:E*1..2]->(b) RETURN a",
        "MATCH (a)-[:E*0..2]->(b) RETURN a",
        "MATCH (a)-[:E*3..1]->(b) RETURN a",
        "MATCH (a)-[:E*1..99]->(b) RETURN a",
        "MATCH (a)-[:E*..]->(b) RETURN a",
    ] {
        let err = execute_graph_sql(&mut g, bad).unwrap_err();
        assert!(matches!(err, GraphError::Sql(_)), "{bad:?} -> {err:?}");
    }
}

#[test]
fn mutations_validation_transactions_savepoints_and_script_atomicity() {
    let mut g = Graph::new();

    let script = execute_graph_sql_script(
        &mut g,
        "CREATE NODE 1 :Person {name: 'Alice', age: 30}; CREATE NODE 2 :Person {name: 'Bob'}; CREATE EDGE 10 :KNOWS FROM 1 TO 2 {since: 2020};",
    )
    .unwrap();
    assert_eq!(script.results.len(), 3);
    assert_eq!(script.results[0].columns, vec!["operation", "id"]);
    assert_eq!(
        script.results[0].rows,
        vec![vec![Value::Text("CREATE_NODE".into()), Value::Int(1)]]
    );
    assert!(script.mutated);
    assert_eq!(g.node_count(), 2);
    assert_eq!(g.edge_count(), 1);

    // SET replaces labels/properties; direct mutations validate deterministic ids.
    let set = q(
        &mut g,
        "SET NODE 1 :Person {name: 'Alice2', age: 31}; SET EDGE 10 :LIKES {weight: -2.5}",
    );
    assert_eq!(set.rows[0][0], Value::Text("SET_EDGE".into()));
    assert_eq!(
        g.node(&axion_graph::GraphId::Int(1)).unwrap().properties["name"],
        Value::Text("Alice2".into())
    );
    assert_eq!(g.edge(&axion_graph::GraphId::Int(10)).unwrap().label, "LIKES");

    // Typed literals cover all non-null Value variants.
    let create = execute_graph_sql_script(
        &mut g,
        "CREATE NODE 'rich' :Rich {b: TRUE, blob: BLOB '00ff', d: DATE '2024-01-02', ts: TIMESTAMP '2024-01-02 03:04:05', tz: TIMESTAMPTZ '2024-01-02 03:04:05+00:00', u: UUID '00000000-0000-0000-0000-000000000007', j: JSONB '{\"a\":1}', arr: ARRAY '{1,two}', net: INET '127.0.0.1/32', f: 1.25}",
    )
    .unwrap();
    assert!(create.mutated);
    let rich = g.node(&axion_graph::GraphId::Str("rich".into())).unwrap();
    assert!(matches!(rich.properties["blob"], Value::Blob(_)));
    assert!(matches!(rich.properties["d"], Value::Date(_)));
    assert!(matches!(rich.properties["ts"], Value::Timestamp(_)));
    assert!(matches!(rich.properties["tz"], Value::TimestampTz(_)));
    assert!(matches!(rich.properties["u"], Value::Uuid(_)));
    assert!(matches!(rich.properties["j"], Value::Jsonb(_)));
    assert!(matches!(rich.properties["arr"], Value::Array(_)));
    assert!(matches!(rich.properties["net"], Value::Inet(_)));

    // Transaction rollback leaves graph unchanged; commit persists mutations in memory.
    let rolled = execute_graph_sql_script(
        &mut g,
        "BEGIN; CREATE NODE 3 :Person; ROLLBACK;",
    )
    .unwrap();
    assert!(!rolled.mutated);
    assert!(!g.in_transaction());
    assert!(!g.contains_node(&axion_graph::GraphId::Int(3)));

    // Error inside a transaction aborts it and rolls back only the failing statement;
    // subsequent mutations fail closed until ROLLBACK.
    assert!(execute_graph_sql(&mut g, "BEGIN").is_ok());
    assert!(execute_graph_sql(&mut g, "CREATE NODE 3 :Person").is_ok());
    assert!(execute_graph_sql(&mut g, "CREATE NODE 3 :Person").is_err());
    assert!(g.transaction_aborted());
    assert!(execute_graph_sql(&mut g, "CREATE NODE 4 :Person").is_err());
    assert!(execute_graph_sql(&mut g, "COMMIT").is_err());
    assert!(execute_graph_sql(&mut g, "ROLLBACK").is_ok());
    assert!(!g.in_transaction());
    assert!(!g.contains_node(&axion_graph::GraphId::Int(3)));

    // Savepoints rollback/release inside an active transaction.
    execute_graph_sql(&mut g, "BEGIN").unwrap();
    execute_graph_sql(&mut g, "SAVEPOINT sp1").unwrap();
    execute_graph_sql(&mut g, "CREATE NODE 5 :A").unwrap();
    execute_graph_sql(&mut g, "SAVEPOINT sp2").unwrap();
    execute_graph_sql(&mut g, "CREATE NODE 6 :A").unwrap();
    execute_graph_sql(&mut g, "ROLLBACK TO SAVEPOINT sp2").unwrap();
    assert!(g.contains_node(&axion_graph::GraphId::Int(5)));
    assert!(!g.contains_node(&axion_graph::GraphId::Int(6)));
    execute_graph_sql(&mut g, "ROLLBACK TO sp1").unwrap();
    assert!(!g.contains_node(&axion_graph::GraphId::Int(5)));
    execute_graph_sql(&mut g, "SAVEPOINT sp3").unwrap();
    execute_graph_sql(&mut g, "RELEASE SAVEPOINT sp3").unwrap();
    execute_graph_sql(&mut g, "COMMIT").unwrap();
    assert!(!g.in_transaction());
    assert!(execute_graph_sql(&mut g, "RELEASE SAVEPOINT sp3").is_err());
    // A failed statement inside a transaction aborts it until ROLLBACK.
    execute_graph_sql(&mut g, "BEGIN").unwrap();
    assert!(execute_graph_sql(&mut g, "RELEASE SAVEPOINT nope").is_err());
    assert!(g.transaction_aborted());
    assert!(execute_graph_sql(&mut g, "COMMIT").is_err());
    execute_graph_sql(&mut g, "ROLLBACK").unwrap();

    // Failed multi-statement script outside a transaction is atomic.
    let snapshot = g.encode_snapshot();
    assert!(execute_graph_sql(
        &mut g,
        "CREATE NODE 7 :A; CREATE NODE 7 :A;"
    )
    .is_err());
    assert_eq!(g.encode_snapshot(), snapshot);

    // DELETE / validation errors.
    assert!(execute_graph_sql(&mut g, "DELETE NODE 1").is_err()); // has incident edge
    execute_graph_sql(&mut g, "DELETE NODE 1 CASCADE").unwrap();
    assert!(!g.contains_node(&axion_graph::GraphId::Int(1)));
    assert!(!g.contains_edge(&axion_graph::GraphId::Int(10)));
    assert!(execute_graph_sql(&mut g, "DELETE NODE 1 CASCADE").is_err());
    assert!(execute_graph_sql(&mut g, "CREATE EDGE 99 :E FROM 999 TO 2").is_err());
    assert!(execute_graph_sql(&mut g, "CREATE NODE '' :A").is_err());
    assert!(execute_graph_sql(&mut g, "CREATE NODE 1.5 :A").is_err());
    assert!(execute_graph_sql(&mut g, "CREATE NODE 8 :A {x: NULL, y: 1}").is_ok());
    assert!(execute_graph_sql(&mut g, "SET NODE 8 {x: 1, x: 2}").is_err());
    assert!(execute_graph_sql(&mut g, "SET NODE 8").is_err());
    assert!(execute_graph_sql(&mut g, "DELETE EDGE 999").is_err());
    assert!(execute_graph_sql(&mut g, "COMMIT").is_err());
    assert!(execute_graph_sql(&mut g, "ROLLBACK").is_err());
    assert!(execute_graph_sql(&mut g, "SAVEPOINT x").is_err());
    // Transaction state does not alter snapshot bytes or decode state.
    let bytes = g.encode_snapshot();
    let decoded = Graph::decode_snapshot(&bytes).unwrap();
    assert!(!decoded.in_transaction());
    assert_eq!(decoded.node_count(), g.node_count());
}

#[test]
fn prepared_normalized_and_planner_integration() {
    let mut g = sample();
    let prepared = prepare_graph_sql(
        "  -- c\n MATCH (p:Person) RETURN p.name AS name ORDER BY p  ",
    )
    .unwrap();
    assert_eq!(
        prepared.normalized_sql(),
        "MATCH ( p : Person ) RETURN p . name AS name ORDER BY p"
    );
    assert!(!prepared.is_mutating());
    assert_eq!(prepared.statement_count(), 1);
    let first = prepared.execute(&mut g).unwrap();
    let second = prepared.execute(&mut g).unwrap();
    assert_eq!(first, second);

    let plan = plan_prepared_graph_sql(&prepared);
    assert_eq!(plan.route, GraphSqlRoute::Graph);
    assert_eq!(plan.statement_count, 1);
    assert_eq!(plan.statements.len(), 1);
    assert_eq!(plan.hint.unwrap().algorithm, "pgq-pattern-match");
    assert_eq!(plan.normalized_sql, prepared.normalized_sql());
    assert!(!plan.mutating);

    let mutation = prepare_graph_sql(
        "BEGIN; CREATE NODE 9 :A {v: 1}; COMMIT",
    )
    .unwrap();
    assert!(mutation.is_mutating());
    assert_eq!(mutation.statement_count(), 3);
    let mplan = mutation.plan();
    assert_eq!(mplan.route, GraphSqlRoute::Graph);
    assert!(mplan.mutating);
    assert_eq!(mplan.statement_count, 3);
    assert_eq!(mplan.algorithm, "pgq-script");
    assert_eq!(mplan.statements[0].kind, "begin");
    assert_eq!(mplan.statements[1].kind, "create_node");
    assert!(mplan.statements[1].mutating);
    mutation.execute_script(&mut g).unwrap();
    assert!(g.contains_node(&axion_graph::GraphId::Int(9)));

    assert!(is_graph_sql("  -- c\n CREATE NODE 1 :A"));
    assert!(is_graph_sql("BEGIN GRAPH"));
    assert!(is_graph_sql("MATCH (a) RETURN a; CREATE NODE 2 :B"));
    assert!(!is_graph_sql("SELECT 1"));
    assert!(!is_graph_sql("BEGIN; CREATE TABLE t (id INT); COMMIT"));
    assert!(!is_graph_sql("CREATE TABLE t (id INT)"));
    assert!(graph_sql_is_write("CREATE NODE 1 :A"));
    assert!(!graph_sql_is_write("BEGIN GRAPH"));
    assert!(graph_sql_is_write("MATCH (a) RETURN a; DELETE NODE 1"));
    assert!(!graph_sql_is_write("MATCH (a) RETURN a"));
    assert!(graph_sql_is_write("not parseable"));

    let mutation_plan = plan_graph_sql("CREATE NODE 1 :A");
    assert_eq!(mutation_plan.route, GraphSqlRoute::Graph);
    assert!(mutation_plan.mutating);
    let tx_plan = plan_graph_sql("BEGIN GRAPH");
    assert_eq!(tx_plan.route, GraphSqlRoute::Graph);
    assert_eq!(tx_plan.algorithm, "graph-transaction-control");
    assert_eq!(
        plan_graph_sql("CREATE TABLE t (id INT)").route,
        GraphSqlRoute::RowFallback
    );
    let bad = plan_graph_sql("MATCH (a) RETURN missing");
    assert_eq!(bad.route, GraphSqlRoute::RowFallback);
    assert!(bad.diagnostics.iter().any(|d| d.contains("unknown variable")));

    for bad_sql in [
        "PREPARE x AS MATCH (a) RETURN a",
        "MATCH (a) WITH p, count(a) RETURN p",
        "MATCH (a) RETURN a UNION MATCH (a) RETURN a, a",
        "MATCH (a) RETURN 1 AS x UNION MATCH (a) RETURN 's' AS x",
        "MATCH (a) RETURN count(sum(a)) AS x",
        "MATCH (a) RETURN a GROUP BY nope",
        "MATCH (a) RETURN a HAVING count(a) > 1 ORDER BY nope",
    ] {
        assert!(
            prepare_graph_sql(bad_sql).is_err(),
            "expected unsupported error for {bad_sql:?}"
        );
    }
}

#[test]
fn call_queries_and_script_metadata_stay_deterministic() {
    let mut g = sample();
    let script: GraphSqlScriptResult = execute_graph_sql_script(
        &mut g,
        "CALL GRAPH.TRIANGLES(); MATCH (p:Person {name: 'Alice'}) RETURN p",
    )
    .unwrap();
    assert_eq!(script.results[0].rows, vec![vec![Value::Int(0)]]);
    assert_eq!(script.results[1].rows, vec![vec![Value::Int(1)]]);
    assert!(!script.mutated);
    assert!(!script.in_transaction);
    let tx = execute_graph_sql_script(&mut g, "BEGIN").unwrap();
    assert!(!tx.mutated);
    assert!(tx.in_transaction);
}
