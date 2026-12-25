use std::collections::{BTreeMap, BTreeSet};

use axion_graph::{
    execute_graph_sql, execute_graph_sql_script, execute_graph_sql_with_params, graph_sql_is_write,
    is_graph_sql, plan_graph_sql, prepare_graph_sql, Graph, GraphError, GraphId,
    LabelField, LabelFieldType, LabelSchema, GraphOperation, MAX_EXPR_DEPTH, MAX_PATTERN_HOPS,
    MAX_RESULT_ROWS, MAX_SQL_BYTES, MAX_STATEMENTS,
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
            ("grp", Value::Text("x".into())),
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
            ("grp", Value::Text("x".into())),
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
            ("grp", Value::Text("y".into())),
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
    g.add_edge(10i64, "KNOWS", 1i64, 2i64, props(vec![("since", Value::Int(2020))]))
        .unwrap();
    g.add_edge(11i64, "KNOWS", 2i64, 3i64, props(vec![("since", Value::Int(2021))]))
        .unwrap();
    g.add_edge(12i64, "WORKS_AT", 1i64, 5i64, BTreeMap::new()).unwrap();
    g.add_edge(13i64, "KNOWS", 3i64, 1i64, props(vec![("since", Value::Int(2019))]))
        .unwrap();
    g
}

fn q(g: &mut Graph, sql: &str) -> axion_graph::GraphSqlResult {
    execute_graph_sql(g, sql).unwrap_or_else(|err| panic!("query failed: {sql}\n{err}"))
}

fn q_err(g: &mut Graph, sql: &str) -> GraphError {
    match execute_graph_sql(g, sql) {
        Ok(result) => panic!("expected error for {sql:?}, got {result:?}"),
        Err(err) => err,
    }
}

#[test]
fn distinct_group_by_having_and_aggregate_variants() {
    let mut g = sample();

    let distinct = q(
        &mut g,
        "MATCH (p:Person) RETURN DISTINCT p.age AS age ORDER BY age",
    );
    assert_eq!(
        distinct.rows,
        vec![
            vec![Value::Int(25)],
            vec![Value::Int(30)],
            vec![Value::Null]
        ]
    );

    let agg_distinct = q(
        &mut g,
        "MATCH (p:Person) RETURN count(DISTINCT p.age) AS ages, sum(DISTINCT p.age) AS s, min(DISTINCT p.age) AS lo, max(DISTINCT p.age) AS hi, avg(DISTINCT p.age) AS mean",
    );
    assert_eq!(
        agg_distinct.rows,
        vec![vec![
            Value::Int(2),
            Value::Int(55),
            Value::Int(25),
            Value::Int(30),
            Value::Float(27.5)
        ]]
    );

    let grouped = q(
        &mut g,
        "MATCH (p:Person) RETURN p.grp AS grp, count(*) AS n, sum(p.age) AS total GROUP BY p.grp HAVING count(*) >= 2 ORDER BY grp",
    );
    assert_eq!(
        grouped.rows,
        vec![vec![Value::Text("x".into()), Value::Int(2), Value::Int(55)]]
    );

    let expr_group = q(
        &mut g,
        "MATCH (p:Person) RETURN p.age >= 30 AS senior, count(*) AS n GROUP BY p.age >= 30 ORDER BY n DESC, senior",
    );
    assert_eq!(
        expr_group.rows,
        vec![
            vec![Value::Bool(true), Value::Int(2)],
            vec![Value::Bool(false), Value::Int(1)],
            vec![Value::Null, Value::Int(1)],
        ]
    );

    // Implicit grouping by all non-aggregate projection expressions uses strict typed keys.
    let implicit = q(
        &mut g,
        "MATCH (p:Person) RETURN p.age AS age, count(*) AS n, avg(p.age) AS a ORDER BY age",
    );
    assert_eq!(
        implicit.rows,
        vec![
            vec![Value::Int(25), Value::Int(1), Value::Float(25.0)],
            vec![Value::Int(30), Value::Int(2), Value::Float(30.0)],
            vec![Value::Null, Value::Int(1), Value::Null],
        ]
    );

    let with_group = q(
        &mut g,
        "MATCH (p:Person) WITH p.grp AS grp, count(*) AS n GROUP BY p.grp HAVING count(*) > 1 ORDER BY n DESC, grp RETURN grp, n",
    );
    assert_eq!(
        with_group.rows,
        vec![vec![Value::Text("x".into()), Value::Int(2)]]
    );

    // Explicit GROUP BY over empty input yields zero groups; implicit aggregate keeps one.
    let empty_grouped = q(
        &mut g,
        "MATCH (p:Person {age: 999}) RETURN p.age AS age, count(*) AS n GROUP BY p.age",
    );
    assert!(empty_grouped.rows.is_empty());
    let empty_implicit = q(
        &mut g,
        "MATCH (p:Person {age: 999}) RETURN count(*) AS n, sum(p.age) AS s",
    );
    assert_eq!(empty_implicit.rows, vec![vec![Value::Int(0), Value::Null]]);
    let having_filters_empty = q(
        &mut g,
        "MATCH (p:Person {age: 999}) RETURN count(*) AS n HAVING count(*) > 0",
    );
    assert!(having_filters_empty.rows.is_empty());

    for bad in [
        "MATCH (p:Person) RETURN p.name, count(*) GROUP BY p.grp",
        "MATCH (p:Person) RETURN p.age, count(*) GROUP BY p.age, sum(p.age)",
        "MATCH (p:Person) RETURN p.grp, count(*) GROUP BY p.grp HAVING p.grp",
        "MATCH (p:Person) RETURN count(DISTINCT p.age, p.name) AS x",
        "MATCH (p:Person) RETURN p.grp AS g, count(*) GROUP BY p.grp HAVING count(*) + 1",
    ] {
        let err = q_err(&mut g, bad);
        assert!(matches!(err, GraphError::Sql(_)), "{bad:?} -> {err:?}");
    }
}

#[test]
fn case_in_like_between_and_boolean_predicates() {
    let mut g = sample();

    let cases = q(
        &mut g,
        "RETURN CASE WHEN 1 > 2 THEN 'a' WHEN 2 > 1 THEN 'b' ELSE 'c' END AS searched, CASE 2 WHEN 1 THEN 'one' WHEN 2 THEN 'two' ELSE 'other' END AS simple, CASE NULL WHEN NULL THEN 'bad' ELSE 'null-else' END AS null_case, CASE WHEN FALSE THEN 1 END AS no_else",
    );
    assert_eq!(
        cases.rows,
        vec![vec![
            Value::Text("b".into()),
            Value::Text("two".into()),
            Value::Text("null-else".into()),
            Value::Null
        ]]
    );

    let in_lists = q(
        &mut g,
        "RETURN 2 IN (1, 2, 3) AS a, 4 IN (1, 2, NULL) AS b, NULL IN (1, 2) AS c, 9 NOT IN (1, 2) AS d, 1 IN () AS e, NULL IN () AS f, 2 IN [1, 2, 3] AS g, 4 IN [1, NULL] AS h",
    );
    assert_eq!(
        in_lists.rows,
        vec![vec![
            Value::Bool(true),
            Value::Null,
            Value::Null,
            Value::Bool(true),
            Value::Bool(false),
            Value::Bool(false),
            Value::Bool(true),
            Value::Null
        ]]
    );

    let likes = q(
        &mut g,
        "RETURN 'alice' LIKE 'a%' AS a, 'alice' LIKE 'a_ice' AS b, 'alice' NOT LIKE 'b%' AS c, 'a%b' LIKE 'a\\%b' ESCAPE '\\' AS d, 'a%b' LIKE 'a\\%b' AS e, 'héllo' LIKE 'h_llo' AS f, NULL LIKE '%' AS g, 'a' LIKE 'a' ESCAPE '!' AS h",
    );
    assert_eq!(
        likes.rows,
        vec![vec![
            Value::Bool(true),
            Value::Bool(true),
            Value::Bool(true),
            Value::Bool(true),
            Value::Bool(false),
            Value::Bool(true),
            Value::Null,
            Value::Bool(true),
        ]]
    );

    let betweens = q(
        &mut g,
        "RETURN 5 BETWEEN 1 AND 10 AS a, 11 BETWEEN 1 AND 10 AS b, 5 NOT BETWEEN 6 AND 10 AS c, NULL BETWEEN 1 AND 10 AS d, 2.5 BETWEEN 2 AND 3 AS e",
    );
    assert_eq!(
        betweens.rows,
        vec![vec![
            Value::Bool(true),
            Value::Bool(false),
            Value::Bool(true),
            Value::Null,
            Value::Bool(true),
        ]]
    );

    let is_preds = q(
        &mut g,
        "RETURN TRUE IS TRUE AS a, FALSE IS FALSE AS b, NULL IS TRUE AS c, NULL IS NOT TRUE AS d, FALSE IS NOT TRUE AS e, NULL IS NOT FALSE AS f",
    );
    assert_eq!(
        is_preds.rows,
        vec![vec![
            Value::Bool(true),
            Value::Bool(true),
            Value::Bool(false),
            Value::Bool(true),
            Value::Bool(true),
            Value::Bool(true),
        ]]
    );

    let precedence = q(
        &mut g,
        "RETURN 1 + 2 * 3 = 7 AS a, NOT 1 = 2 AS b, TRUE OR FALSE AND FALSE AS c, 'a' || 'b' = 'ab' AS d, (1 < 2) = TRUE AS e",
    );
    assert_eq!(
        precedence.rows,
        vec![vec![
            Value::Bool(true),
            Value::Bool(true),
            Value::Bool(true),
            Value::Bool(true),
            Value::Bool(true),
        ]]
    );

    for bad in [
        "RETURN 'x' CASE WHEN TRUE THEN 1 END",
        "RETURN 1 < 2 < 3",
        "RETURN 1 = 2 = 3",
        "RETURN 1 BETWEEN 0",
        "RETURN 'a' TOKEN 'b'",
    ] {
        assert!(prepare_graph_sql(bad).is_err(), "expected parse error for {bad:?}");
    }
    let err = q_err(&mut g, "RETURN CASE WHEN 1 THEN 2 END");
    assert!(matches!(err, GraphError::Sql(_)));
    let err = q_err(&mut g, "RETURN 1 IN 2");
    assert!(matches!(err, GraphError::Sql(_)));
    let err = q_err(&mut g, "RETURN 1 LIKE '2'");
    assert!(matches!(err, GraphError::Sql(_)));
    let err = q_err(&mut g, "RETURN 'a' LIKE 'b' ESCAPE 'xy'");
    assert!(matches!(err, GraphError::Sql(_)));
    let err = q_err(&mut g, "RETURN 'a' LIKE 'a!' ESCAPE '!'");
    assert!(matches!(err, GraphError::Sql(_)));
    let err = q_err(&mut g, "RETURN 'x' IS TRUE");
    assert!(matches!(err, GraphError::Sql(_)));
}

#[test]
fn list_map_indexing_and_string_functions() {
    let mut g = sample();
    let values = q(
        &mut g,
        "RETURN [1, 'a', NULL][0] AS a, [1, 'a', NULL][-1] AS b, [1][5] AS c, {a: 1, b: 'x'}['b'] AS d, {a: [1, 2]}['a'][1] AS e, keys({b: 2, a: 1}) AS k",
    );
    assert_eq!(
        values.rows,
        vec![vec![
            Value::Int(1),
            Value::Null,
            Value::Null,
            Value::Text("x".into()),
            Value::Int(2),
            Value::Array(vec![Value::Text("a".into()), Value::Text("b".into())]),
        ]]
    );

    let strings = q(
        &mut g,
        "RETURN trim('  hi  ') AS a, ltrim('  hi') AS b, rtrim('hi  ') AS c, replace('banana', 'na', 'NA') AS d, substr('abcdef', 1, 3) AS e, substring('abcdef', -2) AS f, starts_with('abc', 'ab') AS g, ends_with('abc', 'bc') AS h, contains('abc', 'b') AS i, length('héllo') AS j, size([1,2]) AS k",
    );
    assert_eq!(
        strings.rows,
        vec![vec![
            Value::Text("hi".into()),
            Value::Text("hi".into()),
            Value::Text("hi".into()),
            Value::Text("baNANA".into()),
            Value::Text("bcd".into()),
            Value::Text("ef".into()),
            Value::Bool(true),
            Value::Bool(true),
            Value::Bool(true),
            Value::Int(5),
            Value::Int(2),
        ]]
    );

    // Typed values work in lists / IN / grouping; maps support JSONB-shaped values.
    let typed = q(
        &mut g,
        "RETURN 1 IN [1.0, 1] AS a, 1.0 IN [1] AS b, DATE '2024-01-01' IN [DATE '2024-01-01'] AS c, {n: NULL, b: TRUE, i: 1, f: 1.5, s: 'x', a: [1, 'y']} AS m",
    );
    assert_eq!(typed.rows[0][0], Value::Bool(true));
    assert_eq!(typed.rows[0][1], Value::Bool(false));
    assert_eq!(typed.rows[0][2], Value::Bool(true));
    assert!(matches!(typed.rows[0][3], Value::Jsonb(_)));
    assert_eq!(
        q(&mut g, "RETURN {a: 1} AS m").rows,
        vec![vec![Value::Jsonb(axion_json::parse("{\"a\":1}").unwrap())]]
    );

    for bad in [
        "RETURN keys([1])",
        "RETURN substr('abc', 'x')",
        "RETURN substr('abc', 1, -1)",
        "RETURN 'abc'[TRUE]",
        "RETURN {a: BLOB '00'}",
    ] {
        assert!(matches!(q_err(&mut g, bad), GraphError::Sql(_)), "expected error for {bad:?}");
    }
}

#[test]
fn correlated_exists_pattern_predicates() {
    let mut g = sample();
    let older = q(
        &mut g,
        "MATCH (p:Person) WHERE EXISTS { (p)-[:KNOWS]->(q:Person) WHERE q.age > p.age } RETURN p.name AS name ORDER BY name",
    );
    assert_eq!(older.rows, vec![vec![Value::Text("Bob".into())]]);

    let no_company = q(
        &mut g,
        "MATCH (p:Person) WHERE NOT EXISTS { (p)-[:WORKS_AT]->(:Company) } RETURN p.name AS name ORDER BY name",
    );
    assert_eq!(
        no_company.rows,
        vec![
            vec![Value::Text("Bob".into())],
            vec![Value::Text("Cara".into())],
            vec![Value::Text("Dana".into())],
        ]
    );

    let nested = q(
        &mut g,
        "MATCH (p:Person) WHERE EXISTS { (p)-[:KNOWS]->(q) WHERE EXISTS { (q)-[:KNOWS]->(r) } } RETURN p.name AS name ORDER BY name",
    );
    assert_eq!(
        nested.rows,
        vec![
            vec![Value::Text("Alice".into())],
            vec![Value::Text("Bob".into())],
            vec![Value::Text("Cara".into())],
        ]
    );

    let not_exists_null_optional = q(
        &mut g,
        "MATCH (p:Person) OPTIONAL MATCH (p)-[:KNOWS]->(f) WHERE EXISTS { (f)-[:WORKS_AT]->(:Company) } RETURN p.name AS name ORDER BY name",
    );
    assert_eq!(
        not_exists_null_optional.rows,
        vec![
            vec![Value::Text("Alice".into())],
            vec![Value::Text("Bob".into())],
            vec![Value::Text("Cara".into())],
            vec![Value::Text("Dana".into())],
        ]
    );

    for bad in [
        "MATCH (p) WHERE EXISTS { (p)-[:KNOWS]->(q) WHERE count(q) > 0 } RETURN p",
        "MATCH (p) WHERE EXISTS { (p) RETURN p",
        "MATCH (p) WHERE EXISTS { (p)-[e*1..2]->(q) RETURN p } RETURN p",
        "MATCH (p) WHERE EXISTS { (p)-[:E]->(q) WHERE missing = 1 } RETURN p",
        "MATCH (p) WHERE count(*) > 0 AND EXISTS { (p) } RETURN p",
    ] {
        assert!(
            prepare_graph_sql(bad).is_err(),
            "expected prepare error for {bad:?}"
        );
    }
}

#[test]
fn with_order_limit_offset_distinct_and_union_checks() {
    let mut g = sample();
    let ordered = q(
        &mut g,
        "MATCH (p:Person) WITH p.grp AS grp, p.name AS name, p.age AS age ORDER BY grp DESC, age ASC, name DESC LIMIT 4 OFFSET 1 RETURN grp, name, age",
    );
    assert_eq!(
        ordered.rows,
        vec![
            vec![Value::Text("x".into()), Value::Text("Bob".into()), Value::Int(25)],
            vec![Value::Text("x".into()), Value::Text("Alice".into()), Value::Int(30)],
            vec![Value::Null, Value::Text("Dana".into()), Value::Null],
        ]
    );

    let distinct_with = q(
        &mut g,
        "MATCH (p:Person) WITH DISTINCT p.grp AS grp ORDER BY grp RETURN grp",
    );
    assert_eq!(
        distinct_with.rows,
        vec![
            vec![Value::Text("x".into())],
            vec![Value::Text("y".into())],
            vec![Value::Null]
        ]
    );

    let agg_order = q(
        &mut g,
        "MATCH (p:Person) WITH p.grp AS grp, count(*) AS n ORDER BY count(*) DESC, grp LIMIT 2 RETURN grp, n",
    );
    assert_eq!(
        agg_order.rows,
        vec![
            vec![Value::Text("x".into()), Value::Int(2)],
            vec![Value::Text("y".into()), Value::Int(1)],
        ]
    );

    let with_where = q(
        &mut g,
        "MATCH (p:Person) WITH p.age AS age, p.name AS name WHERE age >= 25 ORDER BY age DESC LIMIT 2 RETURN name ORDER BY name",
    );
    assert_eq!(
        with_where.rows,
        vec![
            vec![Value::Text("Alice".into())],
            vec![Value::Text("Cara".into())],
        ]
    );

    let ordinals = q(
        &mut g,
        "MATCH (p:Person) WITH p.name AS name, p.age AS age ORDER BY 2 DESC, 1 LIMIT 2 RETURN name",
    );
    assert_eq!(ordinals.rows.len(), 2);

    // UNION requires same column count and statically compatible types; names from first branch.
    let union_types = q(
        &mut g,
        "RETURN 1 AS n UNION ALL RETURN 2.0 AS n ORDER BY n",
    );
    assert_eq!(union_types.columns, vec!["n"]);
    assert_eq!(
        union_types.rows,
        vec![vec![Value::Int(1)], vec![Value::Float(2.0)]]
    );
    for bad in [
        "RETURN 1 AS n UNION RETURN 'x' AS n",
        "RETURN 1 AS n UNION RETURN TRUE AS n",
        "RETURN 1 AS n UNION RETURN 1, 2",
        "MATCH (p:Person) WITH p.name AS name ORDER BY 2 RETURN name",
        "MATCH (p:Person) WITH p.name AS name ORDER BY missing RETURN name",
        "MATCH (p:Person) WITH p.name AS name, count(*) AS n ORDER BY count(p) RETURN name",
        "MATCH (p) SET p.x = 1 UNION MATCH (p) RETURN p",
    ] {
        assert!(
            prepare_graph_sql(bad).is_err(),
            "expected prepare error for {bad:?}"
        );
    }
}

#[test]
fn pattern_set_delete_mutations_and_atomicity() {
    let mut g = sample();

    let updated = q(
        &mut g,
        "MATCH (p:Person {name: 'Alice'}) SET p.age = p.age + 1, p.grp = 'z' RETURN p.age AS age, p.grp AS grp",
    );
    assert_eq!(
        updated.rows,
        vec![vec![Value::Int(31), Value::Text("z".into())]]
    );
    assert_eq!(
        g.node(&GraphId::Int(1)).unwrap().properties["grp"],
        Value::Text("z".into())
    );

    let replaced = q(
        &mut g,
        "MATCH (p:Person {name: 'Bob'}) SET p = {name: 'Robert', age: 26} RETURN p.name AS n, p.age AS a",
    );
    assert_eq!(
        replaced.rows,
        vec![vec![Value::Text("Robert".into()), Value::Int(26)]]
    );
    assert_eq!(
        g.node(&GraphId::Int(2)).unwrap().properties["name"],
        Value::Text("Robert".into())
    );

    q(&mut g, "MATCH (p:Person {name: 'Robert'}) SET p:VIP");
    assert_eq!(g.node(&GraphId::Int(2)).unwrap().label, "VIP");
    assert!(execute_graph_sql(
        &mut g,
        "MATCH (e:KNOWS {since: 2020})-[e]->(b) SET e.label = 'FRIEND'"
    )
    .is_err());
    let edge_set = q(
        &mut g,
        "MATCH ()-[e:KNOWS {since: 2020}]->() SET e.since = 2024, e:CLOSE RETURN e.since AS since",
    );
    assert_eq!(edge_set.rows, vec![vec![Value::Int(2024)]]);
    assert_eq!(g.edge(&GraphId::Int(10)).unwrap().label, "CLOSE");

    // Optional-null SET targets are skipped.
    let opt = q(
        &mut g,
        "MATCH (p:Person {name: 'Dana'}) OPTIONAL MATCH (p)-[:KNOWS]->(f) SET f.note = 'x' RETURN f",
    );
    assert_eq!(opt.rows, vec![vec![Value::Null]]);

    // Non-detach DELETE fails on incident edges and leaves state unchanged atomically.
    let before = g.encode_snapshot();
    assert!(execute_graph_sql_script(
        &mut g,
        "MATCH (p:Person {name: 'Cara'}) SET p.age = 99; MATCH (p:Person {name: 'Cara'}) DELETE p;"
    )
    .is_err());
    assert_eq!(g.encode_snapshot(), before);

    // Mutation-only summary returns operation/id rows; DETACH cascades.
    let detach = execute_graph_sql_script(
        &mut g,
        "MATCH (p:Person {name: 'Cara'}) DETACH DELETE p",
    )
    .unwrap();
    assert!(detach.mutated);
    assert_eq!(detach.results[0].columns, vec!["operation", "id"]);
    assert!(detach.results[0]
        .rows
        .contains(&vec![Value::Text("DELETE_NODE".into()), Value::Int(3)]));
    assert!(!g.contains_node(&GraphId::Int(3)));

    // Deleting an edge and then its node in one statement works because edges go first.
    let both = execute_graph_sql_script(
        &mut g,
        "MATCH (a:Person {name: 'Alice'})-[e:CLOSE]->(b) DELETE e, b",
    )
    .unwrap();
    assert!(both.mutated);
    assert!(!g.contains_edge(&GraphId::Int(10)));
    assert!(!g.contains_node(&GraphId::Int(2)));

    // Query mutation with RETURN continues to project; no-return zero match is a no-op.
    let zero = execute_graph_sql_script(
        &mut g,
        "MATCH (p:Person {name: 'Nobody'}) SET p.age = 1",
    )
    .unwrap();
    assert!(!zero.mutated);
    assert!(zero.results[0].rows.is_empty());

    for bad in [
        "MATCH (p:Person) SET p.missing.prop = 1 RETURN p",
        "MATCH (p:Person) SET p = 1 RETURN p",
        "MATCH (p:Person) DELETE p.missing",
        "MATCH (p:Person) DELETE p RETURN",
        "MATCH (p:Person) SET RETURN p",
        "MATCH (p:Person) RETURN count(*) SET p.x = 1",
    ] {
        assert!(prepare_graph_sql(bad).is_err(), "expected prepare error for {bad:?}");
    }
}

#[test]
fn graph_ddl_constraints_merge_and_transactions() {
    let mut g = Graph::new();
    let created = execute_graph_sql_script(
        &mut g,
        "CREATE NODE TABLE Person (name TEXT NOT NULL, age INT); CREATE EDGE TYPE KNOWS (since INT); CREATE NODE LABEL Company;",
    )
    .unwrap();
    assert!(created.mutated);
    assert_eq!(created.results[0].columns, vec!["operation", "label"]);
    assert_eq!(
        created.results[0].rows,
        vec![vec![
            Value::Text("CREATE_NODE_LABEL".into()),
            Value::Text("Person".into())
        ]]
    );
    assert!(g.node_label_schema("Person").unwrap().constrained);
    let schema = g.node_label_schema("Person").unwrap();
    assert_eq!(schema.fields["name"].ty, LabelFieldType::Text);
    assert!(schema.fields["name"].not_null);
    assert!(!schema.fields["age"].not_null);
    assert!(!g.node_label_schema("Company").unwrap().constrained);

    // Constraint validation on create/set/label-change and typed edges.
    assert!(execute_graph_sql(&mut g, "CREATE NODE 1 :Person {name: 'A', age: 30}").is_ok());
    assert!(execute_graph_sql(&mut g, "CREATE NODE 2 :Person {age: 30}").is_err());
    assert!(execute_graph_sql(&mut g, "CREATE NODE 2 :Person {name: NULL}").is_err());
    assert!(execute_graph_sql(&mut g, "CREATE NODE 2 :Person {name: 'B', age: 'x'}").is_err());
    assert!(execute_graph_sql(&mut g, "CREATE NODE 2 :Person {name: 'B', extra: 1}").is_err());
    assert!(execute_graph_sql(&mut g, "CREATE NODE 2 :Company {anything: 1}").is_ok());
    assert!(execute_graph_sql(&mut g, "CREATE EDGE 10 :KNOWS FROM 1 TO 2 {since: 2020}").is_ok());
    assert!(execute_graph_sql(&mut g, "CREATE EDGE 11 :KNOWS FROM 1 TO 2 {since: 'bad'}").is_err());
    assert!(execute_graph_sql(&mut g, "CREATE EDGE 11 :KNOWS FROM 1 TO 2 {extra: 1}").is_err());
    assert!(execute_graph_sql(&mut g, "SET NODE 1 {name: 'A2', age: 'bad'}").is_err());
    assert!(execute_graph_sql(&mut g, "SET NODE 1 :Person {name: 'A3'}").is_ok());
    assert!(execute_graph_sql(&mut g, "SET NODE 1 {name: 'A3'}").is_ok());
    assert!(execute_graph_sql(&mut g, "SET NODE 1 :Company {name: 'A4'}").is_ok());
    assert!(g.contains_node(&GraphId::Int(1)));
    assert!(g.node_label_catalog().contains_key("Person"));
    assert!(g.edge_label_schema("KNOWS").is_some());

    // Direct typed Graph API also enforces declared schema.
    assert!(matches!(
        g.add_node(9i64, "Person", props(vec![("name", Value::Int(1))])),
        Err(GraphError::InvalidProperty(_))
    ));
    assert!(matches!(
        g.set_node_label(&GraphId::Int(2), "Person"),
        Err(GraphError::InvalidProperty(_))
    ));
    g.set_node_label(&GraphId::Int(1), "Person").unwrap();
    assert!(matches!(
        g.set_node_properties(
            &GraphId::Int(1),
            props(vec![("age", Value::Int(3))])
        ),
        Err(GraphError::InvalidProperty(_))
    ));

    // DROP fails while labels are in use, succeeds after elements are gone.
    assert!(execute_graph_sql(&mut g, "DROP NODE TABLE Person").is_err());
    assert!(execute_graph_sql(&mut g, "DROP NODE LABEL Missing").is_err());
    assert!(execute_graph_sql(&mut g, "CREATE NODE TABLE Person (name TEXT)").is_err());
    execute_graph_sql(&mut g, "DELETE EDGE 10").unwrap();
    execute_graph_sql(&mut g, "DELETE NODE 2").unwrap();
    execute_graph_sql(&mut g, "DELETE NODE 1 CASCADE").unwrap();
    let dropped = execute_graph_sql(&mut g, "DROP NODE TABLE Person; DROP EDGE LABEL KNOWS; DROP NODE LABEL Company").unwrap();
    assert_eq!(dropped.rows[0][0], Value::Text("DROP_NODE_LABEL".into()));
    assert!(g.node_label_catalog().is_empty());
    assert!(g.edge_label_catalog().is_empty());

    // MERGE create/match/conflict semantics and rollback.
    let merge = execute_graph_sql_script(
        &mut g,
        "MERGE NODE 1 :Person {name: 'A'}; MERGE NODE 1 :Person {name: 'A'}; MERGE NODE 1 :Person {name: 'B'};",
    );
    assert!(merge.is_err());
    // Script failure restored all earlier statements (outside transaction).
    assert!(!g.contains_node(&GraphId::Int(1)));
    let merge = execute_graph_sql_script(
        &mut g,
        "MERGE NODE 1 :Person {name: 'A'}; MERGE NODE 1 :Person {name: 'A'}; MERGE NODE 2 :Person {name: 'B'}; MERGE EDGE 10 :KNOWS FROM 1 TO 2 {since: 1}; MERGE EDGE 10 :KNOWS FROM 1 TO 2 {since: 1};",
    )
    .unwrap();
    assert_eq!(
        merge.results[0].rows,
        vec![vec![
            Value::Text("MERGE_NODE".into()),
            Value::Int(1),
            Value::Bool(true)
        ]]
    );
    assert_eq!(
        merge.results[1].rows[0][2],
        Value::Bool(false)
    );
    assert_eq!(merge.results[4].rows[0][2], Value::Bool(false));
    assert!(execute_graph_sql(&mut g, "MERGE EDGE 10 :KNOWS FROM 1 TO 2 {since: 2}").is_err());
    assert!(execute_graph_sql(&mut g, "MERGE EDGE 11 :KNOWS FROM 1 TO 999").is_err());

    // DDL and MERGE participate in explicit transactions/savepoints.
    execute_graph_sql(&mut g, "BEGIN").unwrap();
    execute_graph_sql(&mut g, "SAVEPOINT s1").unwrap();
    execute_graph_sql(&mut g, "CREATE NODE TABLE Tmp (v INT)").unwrap();
    execute_graph_sql(&mut g, "ROLLBACK TO SAVEPOINT s1").unwrap();
    assert!(g.node_label_schema("Tmp").is_none());
    execute_graph_sql(&mut g, "MERGE NODE 3 :Person {name: 'C'}").unwrap();
    execute_graph_sql(&mut g, "ROLLBACK").unwrap();
    assert!(!g.contains_node(&GraphId::Int(3)));

    // Plan metadata for new statement kinds.
    assert_eq!(plan_graph_sql("CREATE NODE TABLE T (v INT)").statements[0].kind, "create_node_label");
    assert_eq!(plan_graph_sql("DROP EDGE TYPE E").algorithm, "graph-label-catalog");
    let mplan = plan_graph_sql("MERGE NODE 1 :A");
    assert_eq!(mplan.algorithm, "pgq-merge-upsert");
    assert!(mplan.mutating);
    assert_eq!(mplan.columns, vec!["operation", "id", "created"]);
    let mq = plan_graph_sql("MATCH (p) SET p.x = 1");
    assert_eq!(mq.algorithm, "pgq-pattern-mutation");
    assert!(mq.mutating);
    assert_eq!(GraphOperation::Ddl.name(), "ddl");
    assert!(is_graph_sql("DROP NODE LABEL X"));
    assert!(is_graph_sql("MERGE NODE 1 :A"));
    assert!(graph_sql_is_write("MERGE NODE 1 :A"));
    assert!(graph_sql_is_write("MATCH (p) SET p.x = 1"));
}

#[test]
fn parameters_prepared_plans_and_limits() {
    let mut g = sample();
    let prepared = prepare_graph_sql(
        "MATCH (p:Person) WHERE p.age >= $min AND p.name <> $skip RETURN p.name AS name ORDER BY name",
    )
    .unwrap();
    assert_eq!(prepared.parameters(), vec!["min".to_string(), "skip".to_string()]);
    let mut params = BTreeMap::new();
    params.insert("min".to_string(), Value::Int(30));
    params.insert("skip".to_string(), Value::Text("Alice".into()));
    let res = prepared.execute_with_params(&mut g, &params).unwrap();
    assert_eq!(res.rows, vec![vec![Value::Text("Cara".into())]]);
    assert!(prepared.execute(&mut g).is_err());
    let mut missing = BTreeMap::new();
    missing.insert("min".to_string(), Value::Int(30));
    let err = prepared.execute_with_params(&mut g, &missing).unwrap_err();
    assert!(matches!(err, GraphError::Sql(_)));
    let mut extra = params.clone();
    extra.insert("unused".to_string(), Value::Null);
    assert_eq!(
        prepared.execute_with_params(&mut g, &extra).unwrap().rows,
        res.rows
    );
    let direct = execute_graph_sql_with_params(
        &mut g,
        "RETURN $a + $b AS s",
        &BTreeMap::from([
            ("a".to_string(), Value::Int(2)),
            ("b".to_string(), Value::Float(1.5)),
        ]),
    )
    .unwrap();
    assert_eq!(direct.rows, vec![vec![Value::Float(3.5)]]);

    // Parameter can be used in mutation property expressions; tx rollback is atomic.
    let mut p2 = BTreeMap::new();
    p2.insert("v".to_string(), Value::Int(7));
    let upd = execute_graph_sql_with_params(
        &mut g,
        "MATCH (p:Person {name: 'Alice'}) SET p.age = $v RETURN p.age AS age",
        &p2,
    )
    .unwrap();
    assert_eq!(upd.rows, vec![vec![Value::Int(7)]]);
    assert_eq!(g.node(&GraphId::Int(1)).unwrap().properties["age"], Value::Int(7));

    // Alias scoping: WITH replaces scope; dropped variables fail validation.
    assert!(prepare_graph_sql("MATCH (p:Person) WITH p.age AS a RETURN p").is_err());
    assert!(prepare_graph_sql("MATCH (p:Person) WITH p.age AS a RETURN a").is_ok());
    assert!(prepare_graph_sql("MATCH (p:Person) WITH p AS q RETURN p").is_err());

    // Limits are deterministic and fail closed.
    let huge = format!("RETURN '{}'", "a".repeat(MAX_SQL_BYTES));
    assert!(prepare_graph_sql(&huge).is_err());
    let many = "RETURN 1; ".repeat(MAX_STATEMENTS + 1);
    assert!(prepare_graph_sql(&many).is_err());
    let mut deep = String::from("RETURN ");
    for _ in 0..MAX_EXPR_DEPTH + 1 {
        deep.push('(');
    }
    deep.push('1');
    for _ in 0..MAX_EXPR_DEPTH + 1 {
        deep.push(')');
    }
    assert!(prepare_graph_sql(&deep).is_err());
    let mut long_pattern = String::from("MATCH (a)");
    for _ in 0..=MAX_PATTERN_HOPS {
        long_pattern.push_str("-[:E]->(b)");
    }
    long_pattern.push_str(" RETURN a");
    assert!(prepare_graph_sql(&long_pattern).is_err());

    // Row expansion cap: one node with two parallel self loops and a 17-hop fixed chain
    // deterministically produces 2^17 > MAX_RESULT_ROWS matches.
    let mut cap_graph = Graph::new();
    cap_graph.add_node(1i64, "N", BTreeMap::new()).unwrap();
    cap_graph.add_edge(1i64, "E", 1i64, 1i64, BTreeMap::new()).unwrap();
    cap_graph.add_edge(2i64, "E", 1i64, 1i64, BTreeMap::new()).unwrap();
    let hops = 17usize;
    let mut chain = String::from("MATCH (n0)");
    for i in 0..hops {
        chain.push_str(&format!("-[:E]->(n{})", i + 1));
    }
    chain.push_str(" RETURN count(*) AS c");
    assert!(
        1usize << hops > MAX_RESULT_ROWS,
        "test assumption: 2^{hops} > {MAX_RESULT_ROWS}"
    );
    let err = q_err(&mut cap_graph, &chain);
    assert!(matches!(err, GraphError::Sql(_)));
    assert!(err.to_string().contains("row limit") || err.to_string().contains("exceeds"), "{err}");
}

fn lcg_next(state: &mut u64) -> u64 {
    *state = state
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    *state
}

#[test]
fn seeded_property_queries_match_independent_oracles() {
    for seed in [1u64, 7, 42, 99, 2026] {
        let mut state = seed ^ 0x9e3779b97f4a7c15;
        let mut g = Graph::new();
        let mut nodes: Vec<(GraphId, Option<i64>, bool, String)> = Vec::new();
        let n = 12 + (lcg_next(&mut state) % 10) as usize;
        for i in 0..n {
            let k = (lcg_next(&mut state) % 9) as i64 - 2;
            let flag = lcg_next(&mut state) % 2 == 0;
            let grp = ["a", "b", "c"][(lcg_next(&mut state) % 3) as usize].to_string();
            let mut p = BTreeMap::new();
            let k_opt = if lcg_next(&mut state) % 11 != 0 {
                p.insert("k".to_string(), Value::Int(k));
                Some(k)
            } else {
                None
            };
            p.insert("flag".to_string(), Value::Bool(flag));
            p.insert("grp".to_string(), Value::Text(grp.clone()));
            let id = i as i64;
            g.add_node(id, "N", p).unwrap();
            nodes.push((GraphId::Int(id), k_opt, flag, grp));
        }
        let mut edges: Vec<(i64, i64)> = Vec::new();
        for e in 0..(n / 2) {
            let a = (lcg_next(&mut state) % n as u64) as i64;
            let b = (lcg_next(&mut state) % n as u64) as i64;
            g.add_edge(100 + e as i64, "E", a, b, BTreeMap::new()).unwrap();
            edges.push((a, b));
        }
        let threshold = (lcg_next(&mut state) % 5) as i64 - 1;
        let lo = (lcg_next(&mut state) % 5) as i64 - 2;
        let hi = lo + 3;

        // WHERE filter oracle.
        let sql = format!(
            "MATCH (x:N) WHERE x.k >= {threshold} AND (x.flag = TRUE OR x.grp = 'a') RETURN x ORDER BY x"
        );
        let got: Vec<Value> = q(&mut g, &sql).rows.into_iter().map(|r| r[0].clone()).collect();
        let expected: Vec<Value> = nodes
            .iter()
            .filter(|(_, k, flag, grp)| {
                k.is_some_and(|k| k >= threshold) && (*flag || grp == "a")
            })
            .map(|(id, _, _, _)| match id {
                GraphId::Int(v) => Value::Int(*v),
                GraphId::Str(v) => Value::Text(v.clone()),
            })
            .collect();
        assert_eq!(got, expected, "seed {seed} filter SQL {sql}");

        // BETWEEN / IN oracles.
        let sql = format!("MATCH (x:N) WHERE x.k BETWEEN {lo} AND {hi} RETURN x ORDER BY x");
        let got: Vec<Value> = q(&mut g, &sql).rows.into_iter().map(|r| r[0].clone()).collect();
        let expected: Vec<Value> = nodes
            .iter()
            .filter(|(_, k, _, _)| k.is_some_and(|k| k >= lo && k <= hi))
            .map(|(id, _, _, _)| match id {
                GraphId::Int(v) => Value::Int(*v),
                GraphId::Str(v) => Value::Text(v.clone()),
            })
            .collect();
        assert_eq!(got, expected, "seed {seed} between");
        let sql = "MATCH (x:N) WHERE x.k IN (1, 3, NULL) RETURN count(*) AS c";
        let expected_count = nodes
            .iter()
            .filter(|(_, k, _, _)| matches!(*k, Some(1) | Some(3)))
            .count() as i64;
        assert_eq!(
            q(&mut g, sql).rows,
            vec![vec![Value::Int(expected_count)]],
            "seed {seed} IN"
        );

        // GROUP BY oracle.
        let grouped = q(
            &mut g,
            "MATCH (x:N) RETURN x.grp AS grp, count(*) AS n, sum(x.k) AS s GROUP BY x.grp ORDER BY grp",
        );
        let mut oracle_groups: BTreeMap<String, (i64, i64)> = BTreeMap::new();
        for (_, k, _, grp) in &nodes {
            let entry = oracle_groups.entry(grp.clone()).or_insert((0, 0));
            entry.0 += 1;
            entry.1 += k.unwrap_or(0);
        }
        let expected_rows: Vec<Vec<Value>> = oracle_groups
            .into_iter()
            .map(|(grp, (n, s))| vec![Value::Text(grp), Value::Int(n), Value::Int(s)])
            .collect();
        assert_eq!(grouped.rows, expected_rows, "seed {seed} group by");

        // DISTINCT modulo grouping oracle.
        let distinct = q(
            &mut g,
            "MATCH (x:N) RETURN DISTINCT x.grp AS grp ORDER BY grp",
        );
        let expected_groups: Vec<Vec<Value>> = nodes
            .iter()
            .map(|(_, _, _, grp)| grp.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .map(|grp| vec![Value::Text(grp)])
            .collect();
        assert_eq!(distinct.rows, expected_groups, "seed {seed} distinct");

        // Correlated EXISTS and edge count oracles.
        let sql = format!(
            "MATCH (x:N) WHERE EXISTS {{ (x)-[:E]->(y) WHERE y.k > {threshold} }} RETURN x ORDER BY x"
        );
        let got: Vec<Value> = q(&mut g, &sql).rows.into_iter().map(|r| r[0].clone()).collect();
        let expected: Vec<Value> = nodes
            .iter()
            .filter(|(id, _, _, _)| {
                edges.iter().any(|(a, b)| {
                    let a_id = GraphId::Int(*a);
                    a_id == *id
                        && nodes
                            .iter()
                            .find(|(nid, _, _, _)| *nid == GraphId::Int(*b))
                            .is_some_and(|(_, k, _, _)| k.is_some_and(|k| k > threshold))
                })
            })
            .map(|(id, _, _, _)| match id {
                GraphId::Int(v) => Value::Int(*v),
                GraphId::Str(v) => Value::Text(v.clone()),
            })
            .collect();
        assert_eq!(got, expected, "seed {seed} exists");

        let checked = q(&mut g, "MATCH (a:N)-[:E]->(b:N) RETURN count(*) AS c");
        assert_eq!(
            checked.rows,
            vec![vec![Value::Int(edges.len() as i64)]],
            "seed {seed} edges"
        );
        // CASE oracle.
        let sql = format!(
            "MATCH (x:N) WHERE CASE WHEN x.k > {threshold} THEN TRUE ELSE x.flag END RETURN x ORDER BY x"
        );
        let got: Vec<Value> = q(&mut g, &sql).rows.into_iter().map(|r| r[0].clone()).collect();
        let expected: Vec<Value> = nodes
            .iter()
            .filter(|(_, k, flag, _)| {
                if k.is_some_and(|k| k > threshold) {
                    true
                } else {
                    *flag
                }
            })
            .map(|(id, _, _, _)| match id {
                GraphId::Int(v) => Value::Int(*v),
                GraphId::Str(v) => Value::Text(v.clone()),
            })
            .collect();
        assert_eq!(got, expected, "seed {seed} case");

        // Snapshot roundtrip preserves query results byte-for-byte.
        let snap = g.encode_snapshot();
        let decoded = Graph::decode_snapshot(&snap).unwrap();
        assert_eq!(decoded.encode_snapshot(), snap);
        let mut d = decoded;
        assert_eq!(
            q(&mut d, "MATCH (x:N) RETURN x.grp AS grp, count(*) AS n, sum(x.k) AS s GROUP BY x.grp ORDER BY grp"),
            grouped
        );
    }
}

#[test]
fn typed_label_fields_and_snapshot_v2_catalog_roundtrip() {
    let mut g = Graph::new();
    let fields = BTreeMap::from([
        (
            "i".to_string(),
            LabelField {
                ty: LabelFieldType::Int,
                not_null: false,
            },
        ),
        (
            "f".to_string(),
            LabelField {
                ty: LabelFieldType::Float,
                not_null: false,
            },
        ),
        (
            "b".to_string(),
            LabelField {
                ty: LabelFieldType::Bool,
                not_null: false,
            },
        ),
        (
            "t".to_string(),
            LabelField {
                ty: LabelFieldType::Text,
                not_null: false,
            },
        ),
        (
            "blob".to_string(),
            LabelField {
                ty: LabelFieldType::Blob,
                not_null: false,
            },
        ),
        (
            "d".to_string(),
            LabelField {
                ty: LabelFieldType::Date,
                not_null: false,
            },
        ),
        (
            "ts".to_string(),
            LabelField {
                ty: LabelFieldType::Timestamp,
                not_null: false,
            },
        ),
        (
            "tz".to_string(),
            LabelField {
                ty: LabelFieldType::TimestampTz,
                not_null: false,
            },
        ),
        (
            "u".to_string(),
            LabelField {
                ty: LabelFieldType::Uuid,
                not_null: false,
            },
        ),
        (
            "j".to_string(),
            LabelField {
                ty: LabelFieldType::Jsonb,
                not_null: false,
            },
        ),
        (
            "arr".to_string(),
            LabelField {
                ty: LabelFieldType::Array,
                not_null: false,
            },
        ),
        (
            "net".to_string(),
            LabelField {
                ty: LabelFieldType::Inet,
                not_null: false,
            },
        ),
    ]);
    g.declare_node_label("Every", Some(LabelSchema::constrained(fields)))
        .unwrap();
    let created = execute_graph_sql(
        &mut g,
        "CREATE NODE 1 :Every {i: 1, f: 2.5, b: TRUE, t: 'x', blob: BLOB '00ff', d: DATE '2024-01-02', ts: TIMESTAMP '2024-01-02 03:04:05', tz: TIMESTAMPTZ '2024-01-02 03:04:05+00:00', u: UUID '00000000-0000-0000-0000-000000000007', j: JSONB '{\"a\":1}', arr: ARRAY '{1,two}', net: INET '127.0.0.1/32'}",
    )
    .unwrap();
    assert_eq!(created.rows[0][0], Value::Text("CREATE_NODE".into()));
    assert!(execute_graph_sql(&mut g, "SET NODE 1 {i: 1.5}").is_err());
    let dup = execute_graph_sql(&mut g, "CREATE NODE TABLE All (x INT)");
    assert!(dup.is_err());

    let bytes = g.encode_snapshot();
    let decoded = Graph::decode_snapshot(&bytes).unwrap();
    assert_eq!(decoded, g);
    assert_eq!(decoded.encode_snapshot(), bytes);
    assert_eq!(
        decoded.node_label_schema("Every").unwrap().fields["blob"].ty,
        LabelFieldType::Blob
    );
    assert!(decoded
        .node_label_catalog()
        .contains_key("Every"));
    // Tampered v2 payload fails closed.
    let mut bad = bytes.clone();
    let idx = bad.len() - 1;
    bad[idx] ^= 0xff;
    assert!(matches!(
        Graph::decode_snapshot(&bad),
        Err(GraphError::CorruptSnapshot(_))
    ));
}

#[test]
fn optional_match_parity_and_transaction_statement_atomicity() {
    let mut g = Graph::new();
    g.add_node(1i64, "A", props(vec![("id", Value::Int(1))])).unwrap();
    g.add_node(2i64, "B", props(vec![("id", Value::Int(2)), ("x", Value::Int(1))])).unwrap();
    g.add_node(3i64, "B", props(vec![("id", Value::Int(3)), ("x", Value::Int(2))])).unwrap();
    g.add_node(4i64, "C", props(vec![("id", Value::Int(4))])).unwrap();
    g.add_edge(10i64, "E", 1i64, 2i64, BTreeMap::new()).unwrap();
    g.add_edge(11i64, "E", 1i64, 3i64, BTreeMap::new()).unwrap();
    g.add_edge(12i64, "E", 2i64, 4i64, BTreeMap::new()).unwrap();

    let optional_where = q(
        &mut g,
        "MATCH (a:A) OPTIONAL MATCH (a)-[:E]->(b:B) WHERE b.x = 1 RETURN a.id AS a, b.id AS b ORDER BY a, b",
    );
    assert_eq!(
        optional_where.rows,
        vec![vec![Value::Int(1), Value::Int(2)]]
    );

    // Unmatched optional produces one null row per input row; a later MATCH on null drops it.
    let opt_null = q(
        &mut g,
        "MATCH (a:A) OPTIONAL MATCH (a)-[:NOPE]->(m) RETURN a.id AS a, m ORDER BY a",
    );
    assert_eq!(opt_null.rows, vec![vec![Value::Int(1), Value::Null]]);
    let after_null = q(
        &mut g,
        "MATCH (a:A) OPTIONAL MATCH (a)-[:NOPE]->(m) MATCH (m)-[:E]->(n) RETURN n",
    );
    assert!(after_null.rows.is_empty());

    // Reused variable in optional pattern behaves like a correlated match.
    let correlated = q(
        &mut g,
        "MATCH (a:A) OPTIONAL MATCH (a)-[:E]->(b:B)-[:E]->(c:C) RETURN a.id AS a, b.id AS b, c.id AS c",
    );
    assert_eq!(
        correlated.rows,
        vec![vec![
            Value::Int(1),
            Value::Int(2),
            Value::Int(4)
        ]]
    );

    // Mutation clause + WITH aggregation sees post-mutation bindings.
    let agg_after_set = q(
        &mut g,
        "MATCH (b:B) SET b.x = 9 WITH b.x AS x, count(*) AS n RETURN x, n",
    );
    assert_eq!(agg_after_set.rows, vec![vec![Value::Int(9), Value::Int(2)]]);

    // Outside a transaction, even a script that commits mid-way is atomic on later error.
    let before = g.encode_snapshot();
    assert!(execute_graph_sql_script(
        &mut g,
        "BEGIN; CREATE NODE 100 :T; COMMIT; CREATE NODE 100 :T;"
    )
    .is_err());
    assert_eq!(g.encode_snapshot(), before);
    assert!(!g.in_transaction());
    assert!(!g.contains_node(&GraphId::Int(100)));

    // Inside an active transaction, a commit followed by a failing statement restores the
    // entry transaction state in aborted mode (no committed mutation leaks to disk).
    execute_graph_sql(&mut g, "BEGIN").unwrap();
    execute_graph_sql(&mut g, "CREATE NODE 101 :T").unwrap();
    let snapshot_in_txn = g.encode_snapshot();
    assert!(execute_graph_sql_script(&mut g, "COMMIT; CREATE NODE 101 :T").is_err());
    assert!(g.in_transaction());
    assert!(g.transaction_aborted());
    assert_eq!(g.encode_snapshot(), snapshot_in_txn);
    assert!(execute_graph_sql(&mut g, "COMMIT").is_err());
    execute_graph_sql(&mut g, "ROLLBACK").unwrap();
    assert!(!g.in_transaction());
    assert!(!g.contains_node(&GraphId::Int(101)));

    // A failing query mutation statement inside a transaction restores that statement only
    // (first row update is undone), marks the txn aborted, and preserves earlier changes.
    execute_graph_sql(&mut g, "CREATE NODE TABLE Strict (name TEXT NOT NULL)").unwrap();
    execute_graph_sql(&mut g, "CREATE NODE 201 :Strict {name: 'a'}").unwrap();
    execute_graph_sql(&mut g, "CREATE NODE 202 :Strict {name: 'b'}").unwrap();
    execute_graph_sql(&mut g, "BEGIN").unwrap();
    execute_graph_sql(&mut g, "CREATE NODE 203 :Strict {name: 'before'}").unwrap();
    let err = execute_graph_sql(
        &mut g,
        "MATCH (s:Strict) SET s.name = CASE WHEN s.name = 'a' THEN 'z' ELSE NULL END",
    )
    .unwrap_err();
    assert!(matches!(err, GraphError::InvalidProperty(_)), "{err:?}");
    assert!(g.transaction_aborted());
    assert_eq!(
        g.node(&GraphId::Int(201)).unwrap().properties["name"],
        Value::Text("a".into())
    );
    assert_eq!(
        g.node(&GraphId::Int(202)).unwrap().properties["name"],
        Value::Text("b".into())
    );
    assert!(g.contains_node(&GraphId::Int(203)));
    execute_graph_sql(&mut g, "ROLLBACK").unwrap();
    assert!(g.contains_node(&GraphId::Int(201)));
    assert!(g.contains_node(&GraphId::Int(202)));
    assert!(!g.contains_node(&GraphId::Int(203)));
    assert_eq!(
        g.node(&GraphId::Int(201)).unwrap().properties["name"],
        Value::Text("a".into())
    );
}
