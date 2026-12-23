use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{QueryResult, SchemaError, TableEngine, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

#[test]
fn on_update_actions_support_composite_foreign_keys() {
    let mut env = SimEnv::new(5201, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "fk_on_update_composite").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE parents (
                id INT PRIMARY KEY, a INT, b INT, UNIQUE (a, b)
             );
             CREATE TABLE children (
                id INT PRIMARY KEY, pa INT, pb INT,
                FOREIGN KEY (pa, pb) REFERENCES parents(a, b) ON UPDATE CASCADE
             );
             CREATE TABLE restricted (
                id INT PRIMARY KEY, pa INT, pb INT,
                FOREIGN KEY (pa, pb) REFERENCES parents(a, b) ON UPDATE RESTRICT
             );
             CREATE TABLE nulled (
                id INT PRIMARY KEY, pa INT, pb INT,
                FOREIGN KEY (pa, pb) REFERENCES parents(a, b) ON UPDATE SET NULL
             );
             INSERT INTO parents VALUES (1, 10, 20), (2, 30, 40);
             INSERT INTO children VALUES (1, 10, 20), (2, 30, 40);
             INSERT INTO restricted VALUES (1, 30, 40);
             INSERT INTO nulled VALUES (1, 30, 40);",
        )
        .unwrap();

    let err = engine
        .execute_sql("UPDATE parents SET a = 31 WHERE id = 2;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ForeignKeyViolation { .. }));

    engine
        .execute_sql("UPDATE parents SET b = 21 WHERE id = 1;")
        .unwrap();
    let cascaded = engine
        .execute_sql("SELECT pa, pb FROM children WHERE id = 1;")
        .unwrap();
    assert_eq!(
        rows(&cascaded[0]),
        &vec![vec![Value::Int(10), Value::Int(21)]]
    );
    let still_old = engine
        .execute_sql("SELECT pa, pb FROM children WHERE id = 2;")
        .unwrap();
    assert_eq!(
        rows(&still_old[0]),
        &vec![vec![Value::Int(30), Value::Int(40)]]
    );

    engine.execute_sql("DROP TABLE restricted;").unwrap();
    engine
        .execute_sql("UPDATE parents SET a = 31 WHERE id = 2;")
        .unwrap();
    let nulled = engine
        .execute_sql("SELECT pa, pb FROM nulled;")
        .unwrap();
    assert_eq!(
        rows(&nulled[0]),
        &vec![vec![Value::Null, Value::Null]]
    );
}

#[test]
fn on_update_actions_recompute_generated_columns() {
    let mut env = SimEnv::new(5202, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "fk_on_update_generated").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE gp (
                id INT PRIMARY KEY, a INT, b INT,
                g INT GENERATED ALWAYS AS (ABS(a)) STORED,
                UNIQUE (g, b)
             );
             CREATE TABLE gc (
                id INT PRIMARY KEY, ga INT, gb INT, pid INT,
                ga_abs INT GENERATED ALWAYS AS (ABS(ga)) STORED,
                doubled INT GENERATED ALWAYS AS (ABS(pid)) STORED,
                FOREIGN KEY (ga, gb) REFERENCES gp(g, b) ON UPDATE CASCADE,
                FOREIGN KEY (pid) REFERENCES gp(id) ON UPDATE CASCADE
             );
             INSERT INTO gp (id, a, b) VALUES (1, -5, 7);
             INSERT INTO gc (id, ga, gb, pid) VALUES (10, 5, 7, 1);",
        )
        .unwrap();

    engine
        .execute_sql("UPDATE gp SET id = 2 WHERE id = 1;")
        .unwrap();
    let after_pk = engine
        .execute_sql("SELECT ga, gb, pid, doubled FROM gc WHERE id = 10;")
        .unwrap();
    assert_eq!(
        rows(&after_pk[0]),
        &vec![vec![
            Value::Int(5),
            Value::Int(7),
            Value::Int(2),
            Value::Int(2),
        ]]
    );

    engine
        .execute_sql("UPDATE gp SET a = -6 WHERE id = 2;")
        .unwrap();
    let after_gen = engine
        .execute_sql("SELECT ga, ga_abs, gb, doubled FROM gc WHERE id = 10;")
        .unwrap();
    assert_eq!(
        rows(&after_gen[0]),
        &vec![vec![
            Value::Int(6),
            Value::Int(6),
            Value::Int(7),
            Value::Int(2),
        ]]
    );
}
