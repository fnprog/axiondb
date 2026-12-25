use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{QueryResult, SchemaError, TableEngine, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn udf_engine<'a>(env: &'a mut SimEnv) -> TableEngine<SimEnv> {
    let mut engine = TableEngine::open(env, "sql_udf").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, name TEXT, score FLOAT, bonus INT);
             INSERT INTO t VALUES
                (1, 'Alice', 1.234, NULL),
                (2, 'Bob', 2.0, 5);",
        )
        .unwrap();
    engine
}

#[test]
fn udfs_work_in_projection_where_nested_and_persist() {
    let mut env = SimEnv::new(4101, FaultConfig::lossless());
    let mut engine = udf_engine(&mut env);
    engine
        .execute_sql(
            "CREATE FUNCTION lower_name(val TEXT) RETURNS TEXT AS 'LOWER($1)';
             CREATE FUNCTION upper_name(val TEXT) RETURNS TEXT AS 'UPPER($1)';
             CREATE FUNCTION round2(val FLOAT) RETURNS FLOAT AS 'ROUND($1, 2)';
             CREATE FUNCTION coalesce0(val INT) RETURNS INT AS 'COALESCE($1, 0)';
             CREATE FUNCTION greet(name TEXT) RETURNS TEXT AS 'CONCAT(''hi '', upper_name(name))';",
        )
        .unwrap();

    let result = engine
        .execute_sql(
            "SELECT id, lower_name(name), round2(score), coalesce0(bonus), greet(name)
             FROM t ORDER BY id;",
        )
        .unwrap();
    assert_eq!(
        rows(&result[0]),
        &vec![
            vec![
                Value::Int(1),
                Value::Text("alice".into()),
                Value::Float(1.23),
                Value::Int(0),
                Value::Text("hi ALICE".into()),
            ],
            vec![
                Value::Int(2),
                Value::Text("bob".into()),
                Value::Float(2.0),
                Value::Int(5),
                Value::Text("hi BOB".into()),
            ],
        ]
    );

    let filtered = engine
        .execute_sql("SELECT id FROM t WHERE lower_name(name) = 'alice';")
        .unwrap();
    assert_eq!(rows(&filtered[0]), &vec![vec![Value::Int(1)]]);

    // Registered UDF calls in WHERE are also used by update/delete predicates.
    engine
        .execute_sql("UPDATE t SET bonus = 9 WHERE lower_name(name) = 'bob';")
        .unwrap();
    let updated = engine
        .execute_sql("SELECT bonus FROM t WHERE id = 2;")
        .unwrap();
    assert_eq!(rows(&updated[0]), &vec![vec![Value::Int(9)]]);

    drop(engine);
    let mut reopened = TableEngine::open(&mut env, "sql_udf").unwrap();
    assert_eq!(
        reopened.list_functions().unwrap(),
        vec![
            "coalesce0".to_string(),
            "greet".to_string(),
            "lower_name".to_string(),
            "round2".to_string(),
            "upper_name".to_string(),
        ]
    );
    let persisted = reopened
        .execute_sql("SELECT greet(name) FROM t WHERE id = 1;")
        .unwrap();
    assert_eq!(
        rows(&persisted[0]),
        &vec![vec![Value::Text("hi ALICE".into())]]
    );
}

#[test]
fn create_replace_if_not_exists_drop_and_show_functions() {
    let mut env = SimEnv::new(4102, FaultConfig::lossless());
    let mut engine = udf_engine(&mut env);
    engine
        .execute_sql("CREATE FUNCTION f(x TEXT) RETURNS TEXT AS 'LOWER($1)';")
        .unwrap();

    // IF NOT EXISTS is a no-op; plain duplicate creation errors.
    engine
        .execute_sql("CREATE FUNCTION IF NOT EXISTS f(x TEXT) RETURNS TEXT AS 'UPPER($1)';")
        .unwrap();
    let err = engine
        .execute_sql("CREATE FUNCTION f(x TEXT) RETURNS TEXT AS 'UPPER($1)';")
        .unwrap_err();
    assert!(matches!(err, SchemaError::FunctionAlreadyExists(_)));
    let unchanged = engine.execute_sql("SELECT f(name) FROM t WHERE id = 1;").unwrap();
    assert_eq!(rows(&unchanged[0]), &vec![vec![Value::Text("alice".into())]]);

    engine
        .execute_sql("CREATE OR REPLACE FUNCTION f(x TEXT) RETURNS TEXT AS 'UPPER($1)';")
        .unwrap();
    let replaced = engine.execute_sql("SELECT f(name) FROM t WHERE id = 1;").unwrap();
    assert_eq!(rows(&replaced[0]), &vec![vec![Value::Text("ALICE".into())]]);

    // Body may use named parameters as well as positional placeholders.
    engine
        .execute_sql("CREATE FUNCTION join_it(left TEXT, right TEXT) RETURNS TEXT AS 'CONCAT(left, ''-'', right)';")
        .unwrap();
    let joined = engine
        .execute_sql("SELECT join_it('a', 'b') FROM t WHERE id = 1;")
        .unwrap();
    assert_eq!(rows(&joined[0]), &vec![vec![Value::Text("a-b".into())]]);

    let shown = engine.execute_sql("SHOW FUNCTIONS;").unwrap();
    match &shown[0] {
        QueryResult::Rows { columns, rows, .. } => {
            assert_eq!(columns[0].0, "function_name");
            let names: Vec<Value> = rows.iter().map(|r| r[0].clone()).collect();
            assert_eq!(
                names,
                vec![Value::Text("f".into()), Value::Text("join_it".into())]
            );
            assert_eq!(rows[0][2], Value::Text("Text".into()));
            assert_eq!(rows[0][3], Value::Text("UPPER($1)".into()));
        }
        other => panic!("unexpected result: {other:?}"),
    }

    engine.execute_sql("DROP FUNCTION f;").unwrap();
    assert_eq!(engine.list_functions().unwrap(), vec!["join_it".to_string()]);
    let err = engine.execute_sql("SELECT f(name) FROM t;").unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));
    let err = engine.execute_sql("DROP FUNCTION f;").unwrap_err();
    assert!(matches!(err, SchemaError::FunctionNotFound(_)));
    engine.execute_sql("DROP FUNCTION IF EXISTS f;").unwrap();
}

#[test]
fn udf_arity_type_and_body_validation() {
    let mut env = SimEnv::new(4103, FaultConfig::lossless());
    let mut engine = udf_engine(&mut env);
    engine
        .execute_sql(
            "CREATE FUNCTION abs_one(x INT) RETURNS INT AS 'ABS($1)';
             CREATE FUNCTION text_ret(x TEXT) RETURNS INT AS 'LOWER($1)';",
        )
        .unwrap();

    let err = engine
        .execute_sql("SELECT abs_one(id, bonus) FROM t;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));

    let err = engine
        .execute_sql("SELECT abs_one(name) FROM t;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::TypeMismatch { .. }));

    // Declared return type is enforced when the body is evaluated.
    let err = engine
        .execute_sql("SELECT text_ret(name) FROM t;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::TypeMismatch { .. }));

    // Placeholders outside the parameter range and malformed bodies are rejected.
    let err = engine
        .execute_sql("CREATE FUNCTION bad(x INT) RETURNS INT AS 'ABS($2)';")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));
    let err = engine
        .execute_sql("CREATE FUNCTION bad(x INT) RETURNS INT AS 'LOWER(';")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));
    let err = engine
        .execute_sql("CREATE FUNCTION bad(x INT) RETURNS INT AS 'ABS(nope)';")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));
}

#[test]
fn procedural_function_bodies_support_declare_set_if_while_return_and_raise() {
    let mut env = SimEnv::new(4105, FaultConfig::lossless());
    let mut engine = udf_engine(&mut env);
    let bad = engine
        .execute_sql("CREATE FUNCTION broken(x INT) RETURNS INT AS 'BEGIN DECLARE a INT DEFAULT 1; SET b = 2; RETURN x; END';")
        .unwrap_err();
    assert!(matches!(bad, SchemaError::ParseError(_)));
    engine
        .execute_sql(
            "CREATE FUNCTION classify(x INT) RETURNS TEXT AS 'BEGIN
                DECLARE label TEXT DEFAULT ''small'';
                IF x > 10 THEN
                    SET label = ''big'';
                ELSE
                    IF x < 0 THEN
                        SET label = ''neg'';
                    END IF;
                END IF;
                RETURN UPPER(label);
             END';
             CREATE FUNCTION sum_to(n INT) RETURNS INT AS 'BEGIN
                DECLARE i INT DEFAULT 0;
                DECLARE total INT DEFAULT 0;
                WHILE i < n DO
                    SET total = total + i;
                    SET i = i + 1;
                END WHILE;
                RETURN total;
             END';
             CREATE FUNCTION fail(x INT) RETURNS INT AS 'BEGIN
                IF x = 0 THEN
                    RAISE ''zero not allowed'';
                END IF;
                RETURN x;
             END';",
        )
        .unwrap();
    let result = engine
        .execute_sql("SELECT classify(5), classify(20), classify(-1) FROM t WHERE id = 1;")
        .unwrap();
    assert_eq!(
        rows(&result[0]),
        &vec![vec![
            Value::Text("SMALL".into()),
            Value::Text("BIG".into()),
            Value::Text("NEG".into()),
        ]]
    );
    let result = engine
        .execute_sql("SELECT sum_to(5) FROM t WHERE id = 1;")
        .unwrap();
    assert_eq!(rows(&result[0]), &vec![vec![Value::Int(10)]]);
    let err = engine
        .execute_sql("SELECT fail(0) FROM t WHERE id = 1;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));
    let result = engine
        .execute_sql("SELECT fail(7) FROM t WHERE id = 1;")
        .unwrap();
    assert_eq!(rows(&result[0]), &vec![vec![Value::Int(7)]]);
    let bad = engine
        .execute_sql("CREATE FUNCTION bad(x INT) RETURNS INT AS 'BEGIN SET y = 1; RETURN x; END';")
        .unwrap_err();
    assert!(matches!(bad, SchemaError::ParseError(_)));
}

#[test]
fn udf_recursion_guard_reports_error_and_recovers() {
    let mut env = SimEnv::new(4104, FaultConfig::lossless());
    let mut engine = udf_engine(&mut env);
    engine
        .execute_sql(
            "CREATE FUNCTION rec(x INT) RETURNS INT AS 'rec($1)';
             CREATE FUNCTION ping(x INT) RETURNS INT AS 'pong($1)';
             CREATE FUNCTION pong(x INT) RETURNS INT AS 'ping($1)';",
        )
        .unwrap();
    let err = engine
        .execute_sql("SELECT rec(id) FROM t WHERE id = 1;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));
    let err = engine
        .execute_sql("SELECT ping(id) FROM t WHERE id = 1;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));

    // The guard is per evaluation, so later queries still work.
    let ok = engine
        .execute_sql("SELECT id FROM t WHERE id = 2;")
        .unwrap();
    assert_eq!(rows(&ok[0]), &vec![vec![Value::Int(2)]]);
}
