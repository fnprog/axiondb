use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{QueryResult, ScanPlan, SchemaError, TableEngine, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

#[test]
fn drop_index_removes_index_entries_planner_usage_and_uniqueness() {
    let mut env = SimEnv::new(2411, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_drop_index").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE users (id INT PRIMARY KEY, email TEXT UNIQUE NOT NULL, team TEXT NOT NULL);
             CREATE INDEX team_idx ON users (team);
             INSERT INTO users VALUES
                (1, 'a@x', 'eng'), (2, 'b@x', 'sales'),
                (3, 'c@x', 'eng'), (4, 'd@x', 'sales');",
        )
        .unwrap();

    let before = engine
        .execute_sql("SELECT id FROM users WHERE email = 'a@x';")
        .unwrap();
    match &before[0] {
        QueryResult::Rows { plan, rows, .. } => {
            assert!(matches!(plan, ScanPlan::IndexScan(_)));
            assert_eq!(rows.len(), 1);
        }
        other => panic!("unexpected result: {other:?}"),
    }

    engine.execute_sql("DROP INDEX team_idx;").unwrap();
    let schema = engine.get_table("users").unwrap();
    assert_eq!(schema.indexes.len(), 1);

    engine.execute_sql("DROP INDEX __uniq_users_email;").unwrap();
    let schema = engine.get_table("users").unwrap();
    assert!(schema.indexes.is_empty());

    // No index remains; queries still return rows via full scan and duplicates are allowed.
    let after = engine
        .execute_sql("SELECT id FROM users WHERE email = 'a@x';")
        .unwrap();
    match &after[0] {
        QueryResult::Rows { plan, rows, .. } => {
            assert_eq!(*plan, ScanPlan::FullTableScan);
            assert_eq!(rows.len(), 1);
        }
        other => panic!("unexpected result: {other:?}"),
    }
    engine
        .execute_sql("INSERT INTO users VALUES (5, 'a@x', 'eng');")
        .unwrap();
    let dup = engine
        .execute_sql("SELECT id FROM users WHERE email = 'a@x' ORDER BY id;")
        .unwrap();
    assert_eq!(rows(&dup[0]).len(), 2);

    let err = engine.execute_sql("DROP INDEX missing_idx;").unwrap_err();
    assert!(matches!(err, SchemaError::IndexNotFound(_)));
    engine
        .execute_sql("DROP INDEX IF EXISTS missing_idx;")
        .unwrap();

    // Persistence across reopen: dropped index stays dropped.
    drop(engine);
    let mut reopened = TableEngine::open(&mut env, "sql_drop_index").unwrap();
    assert!(reopened.get_table("users").unwrap().indexes.is_empty());
    reopened
        .execute_sql("INSERT INTO users VALUES (6, 'a@x', 'eng');")
        .unwrap();
    let count = reopened.execute_sql("SELECT COUNT(*) FROM users;").unwrap();
    assert_eq!(rows(&count[0]), &vec![vec![Value::Int(6)]]);
}

#[test]
fn drop_index_with_on_clause_targets_named_table() {
    let mut env = SimEnv::new(2412, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_drop_index_on").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE a (id INT PRIMARY KEY, k INT UNIQUE);
             CREATE TABLE b (id INT PRIMARY KEY, k INT UNIQUE);
             CREATE INDEX shared_name ON a (k);
             CREATE INDEX shared_name ON b (k);",
        )
        .unwrap();
    // `CREATE INDEX` names collide only per table; drop by name without ON finds the first table.
    engine.execute_sql("DROP INDEX shared_name ON b;").unwrap();
    assert!(engine
        .get_table("b")
        .unwrap()
        .indexes
        .iter()
        .all(|idx| idx.name != "shared_name"));
    assert!(engine
        .get_table("a")
        .unwrap()
        .indexes
        .iter()
        .any(|idx| idx.name == "shared_name"));
    engine.execute_sql("DROP INDEX shared_name;").unwrap();
    assert!(engine
        .get_table("a")
        .unwrap()
        .indexes
        .iter()
        .all(|idx| idx.name != "shared_name"));
}
