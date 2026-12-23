use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{
    QueryResult, RowFilter, SchemaError, TableEngine, TriggerEvent, Value, MAX_TRIGGER_DEPTH,
};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn query_rows(engine: &mut TableEngine<SimEnv>, sql: &str) -> Vec<Vec<Value>> {
    let results = engine.execute_sql(sql).unwrap();
    rows(&results[0]).clone()
}

fn audit_schema(engine: &mut TableEngine<SimEnv>) {
    engine
        .execute_sql(
            "CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL, score INT NOT NULL);
             CREATE TABLE audit_ins (id INT PRIMARY KEY, name TEXT NOT NULL);
             CREATE TABLE audit_upd (id INT PRIMARY KEY, old_name TEXT NOT NULL, new_name TEXT NOT NULL);
             CREATE TABLE audit_del (id INT PRIMARY KEY, name TEXT NOT NULL);",
        )
        .unwrap();
}

#[test]
fn create_replace_drop_show_and_persist_triggers() {
    let mut env = SimEnv::new(1611, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_triggers_catalog").unwrap();
    audit_schema(&mut engine);

    engine
        .execute_sql(
            "CREATE TRIGGER trg_b AFTER INSERT ON items FOR EACH ROW
             EXECUTE 'INSERT INTO audit_ins (id, name) VALUES (:NEW.id, :NEW.name)';
             CREATE TRIGGER trg_a AFTER DELETE ON items FOR EACH ROW
             EXECUTE 'INSERT INTO audit_del (id, name) VALUES (:OLD.id, :OLD.name)';
             CREATE TRIGGER IF NOT EXISTS trg_a AFTER INSERT ON items FOR EACH ROW
             EXECUTE 'INSERT INTO audit_ins (id, name) VALUES (:NEW.id, :NEW.name)';",
        )
        .unwrap();

    let triggers = engine.list_triggers().unwrap();
    assert_eq!(
        triggers.iter().map(|t| t.name.as_str()).collect::<Vec<_>>(),
        vec!["trg_a", "trg_b"]
    );
    assert_eq!(triggers[0].event, TriggerEvent::Delete);
    assert_eq!(triggers[1].table, "items");
    assert!(engine
        .get_trigger("trg_b")
        .unwrap()
        .unwrap()
        .body
        .contains(":NEW.id"));
    assert_eq!(engine.list_triggers_for_table("items", TriggerEvent::Insert).unwrap().len(), 1);

    let show = engine.execute_sql("SHOW TRIGGERS;").unwrap();
    assert_eq!(rows(&show[0]).len(), 2);
    assert_eq!(rows(&show[0])[0][0], Value::Text("trg_a".into()));
    assert_eq!(rows(&show[0])[1][0], Value::Text("trg_b".into()));

    let dup = engine
        .execute_sql(
            "CREATE TRIGGER trg_b AFTER INSERT ON items FOR EACH ROW
             EXECUTE 'INSERT INTO audit_ins (id, name) VALUES (:NEW.id, :NEW.name)';",
        )
        .unwrap_err();
    assert!(matches!(dup, SchemaError::TriggerAlreadyExists(_)));
    assert_eq!(engine.list_triggers().unwrap().len(), 2);

    // CREATE OR REPLACE changes the stored body.
    engine
        .execute_sql(
            "CREATE OR REPLACE TRIGGER trg_b AFTER INSERT ON items FOR EACH ROW
             EXECUTE 'INSERT INTO audit_ins (id, name) VALUES (:NEW.id, ''replaced'')';",
        )
        .unwrap();
    assert!(engine
        .get_trigger("trg_b")
        .unwrap()
        .unwrap()
        .body
        .contains("'replaced'"));

    // Triggers and their definitions survive reopen.
    drop(engine);
    let mut reopened = TableEngine::open(&mut env, "sql_triggers_catalog").unwrap();
    reopened
        .execute_sql("INSERT INTO items VALUES (1, 'ALICE', 10);")
        .unwrap();
    assert_eq!(
        query_rows(&mut reopened, "SELECT id, name FROM audit_ins;"),
        vec![vec![Value::Int(1), Value::Text("replaced".into())]]
    );

    reopened
        .execute_sql("DROP TRIGGER trg_a; DROP TRIGGER IF EXISTS missing;")
        .unwrap();
    assert!(reopened.get_trigger("trg_a").unwrap().is_none());
    let missing = reopened.execute_sql("DROP TRIGGER trg_a;").unwrap_err();
    assert!(matches!(missing, SchemaError::TriggerNotFound(_)));

    // Dropping a table removes its triggers.
    reopened
        .execute_sql("INSERT INTO items VALUES (2, 'BOB', 20);")
        .unwrap();
    reopened.execute_sql("DROP TABLE items;").unwrap();
    assert!(reopened.list_triggers().unwrap().is_empty());
}

#[test]
fn after_triggers_log_insert_update_delete_with_new_and_old() {
    let mut env = SimEnv::new(1612, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_triggers_dml").unwrap();
    audit_schema(&mut engine);
    engine
        .execute_sql(
            "CREATE TRIGGER log_insert AFTER INSERT ON items FOR EACH ROW
             EXECUTE 'INSERT INTO audit_ins (id, name) VALUES (:NEW.id, :NEW.name)';
             CREATE TRIGGER log_update AFTER UPDATE ON items FOR EACH ROW
             EXECUTE 'INSERT INTO audit_upd (id, old_name, new_name)
                      VALUES (:NEW.id, :OLD.name, :NEW.name)';
             CREATE TRIGGER log_delete AFTER DELETE ON items FOR EACH ROW
             EXECUTE 'INSERT INTO audit_del (id, name) VALUES (:OLD.id, :OLD.name)';",
        )
        .unwrap();

    engine
        .execute_sql("INSERT INTO items VALUES (1, 'O''Brien', 5), (2, 'bob', 7);")
        .unwrap();
    engine
        .execute_sql("UPDATE items SET name = 'Bobby', score = 9 WHERE id = 2;")
        .unwrap();
    engine
        .execute_sql("DELETE FROM items WHERE id = 1;")
        .unwrap();

    assert_eq!(
        query_rows(&mut engine, "SELECT id, name FROM audit_ins ORDER BY id;"),
        vec![
            vec![Value::Int(1), Value::Text("O'Brien".into())],
            vec![Value::Int(2), Value::Text("bob".into())],
        ]
    );
    assert_eq!(
        query_rows(
            &mut engine,
            "SELECT id, old_name, new_name FROM audit_upd ORDER BY id;"
        ),
        vec![vec![
            Value::Int(2),
            Value::Text("bob".into()),
            Value::Text("Bobby".into())
        ]]
    );
    assert_eq!(
        query_rows(&mut engine, "SELECT id, name FROM audit_del ORDER BY id;"),
        vec![vec![Value::Int(1), Value::Text("O'Brien".into())]]
    );

    // Placeholders inside string literals are left untouched.
    engine
        .execute_sql(
            "CREATE TABLE audit_lit (id INT PRIMARY KEY, note TEXT NOT NULL);
             CREATE TRIGGER log_literal AFTER INSERT ON items FOR EACH ROW
             EXECUTE 'INSERT INTO audit_lit (id, note) VALUES (:NEW.id, '':OLD.name literal'')';",
        )
        .unwrap();
    engine
        .execute_sql("INSERT INTO items VALUES (3, 'carol', 1);")
        .unwrap();
    assert_eq!(
        query_rows(&mut engine, "SELECT id, note FROM audit_lit;"),
        vec![vec![Value::Int(3), Value::Text(":OLD.name literal".into())]]
    );
}

#[test]
fn trigger_validation_rejects_bad_bodies_and_before_timing() {
    let mut env = SimEnv::new(1613, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_triggers_validation").unwrap();
    audit_schema(&mut engine);

    let before = engine
        .execute_sql(
            "CREATE TRIGGER bad_timing BEFORE INSERT ON items FOR EACH ROW
             EXECUTE 'INSERT INTO audit_ins (id, name) VALUES (:NEW.id, :NEW.name)';",
        )
        .unwrap_err();
    assert!(matches!(before, SchemaError::ParseError(_)));
    assert!(engine.list_triggers().unwrap().is_empty());

    let old_on_insert = engine
        .execute_sql(
            "CREATE TRIGGER bad_old AFTER INSERT ON items FOR EACH ROW
             EXECUTE 'INSERT INTO audit_ins (id, name) VALUES (:OLD.id, :NEW.name)';",
        )
        .unwrap_err();
    assert!(matches!(old_on_insert, SchemaError::ParseError(_)));

    let new_on_delete = engine
        .execute_sql(
            "CREATE TRIGGER bad_new AFTER DELETE ON items FOR EACH ROW
             EXECUTE 'INSERT INTO audit_del (id, name) VALUES (:OLD.id, :NEW.name)';",
        )
        .unwrap_err();
    assert!(matches!(new_on_delete, SchemaError::ParseError(_)));

    let unknown_col = engine
        .execute_sql(
            "CREATE TRIGGER bad_col AFTER INSERT ON items FOR EACH ROW
             EXECUTE 'INSERT INTO audit_ins (id, name) VALUES (:NEW.id, :NEW.missing)';",
        )
        .unwrap_err();
    assert!(matches!(unknown_col, SchemaError::ParseError(_)));

    let bad_placeholder = engine
        .execute_sql(
            "CREATE TRIGGER bad_ph AFTER INSERT ON items FOR EACH ROW
             EXECUTE 'INSERT INTO audit_ins (id, name) VALUES (:NEW.id, :OTHER.name)';",
        )
        .unwrap_err();
    assert!(matches!(bad_placeholder, SchemaError::ParseError(_)));

    let two_statements = engine
        .execute_sql(
            "CREATE TRIGGER bad_multi AFTER INSERT ON items FOR EACH ROW
             EXECUTE 'INSERT INTO audit_ins (id, name) VALUES (1, ''a'');
                      INSERT INTO audit_ins (id, name) VALUES (2, ''b'')';",
        )
        .unwrap_err();
    assert!(matches!(two_statements, SchemaError::ParseError(_)));

    let non_dml = engine
        .execute_sql(
            "CREATE TRIGGER bad_select AFTER INSERT ON items FOR EACH ROW
             EXECUTE 'SELECT * FROM items';",
        )
        .unwrap_err();
    assert!(matches!(non_dml, SchemaError::ParseError(_)));

    let missing_table = engine
        .execute_sql(
            "CREATE TRIGGER bad_table AFTER INSERT ON nope FOR EACH ROW
             EXECUTE 'INSERT INTO audit_ins (id, name) VALUES (1, ''x'')';",
        )
        .unwrap_err();
    assert!(matches!(missing_table, SchemaError::TableNotFound(_)));

    assert!(engine.list_triggers().unwrap().is_empty());

    // A syntactically valid trigger still works after rejected attempts.
    engine
        .execute_sql(
            "CREATE TRIGGER good AFTER INSERT ON items FOR EACH ROW
             EXECUTE 'INSERT INTO audit_ins (id, name) VALUES (:NEW.id, :NEW.name)';",
        )
        .unwrap();
}

#[test]
fn trigger_loops_are_bounded_and_depth_recovers_after_error() {
    let mut env = SimEnv::new(1614, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_triggers_loop").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL);
             INSERT INTO t VALUES (1, 0);
             CREATE TRIGGER loop_update AFTER UPDATE ON t FOR EACH ROW
             EXECUTE 'UPDATE t SET v = :NEW.v WHERE id = :OLD.id';",
        )
        .unwrap();

    let err = engine
        .execute_sql("UPDATE t SET v = 1 WHERE id = 1;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::TriggerRecursionExceeded(MAX_TRIGGER_DEPTH)));
    assert!(err.to_string().contains("recursion"));

    // The depth counter is restored after the error, so later statements work.
    engine
        .execute_sql("DROP TRIGGER loop_update; UPDATE t SET v = 2 WHERE id = 1;")
        .unwrap();
    assert_eq!(
        query_rows(&mut engine, "SELECT v FROM t WHERE id = 1;"),
        vec![vec![Value::Int(2)]]
    );
}

#[test]
fn trigger_errors_propagate() {
    let mut env = SimEnv::new(1615, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_triggers_errors").unwrap();
    audit_schema(&mut engine);
    engine
        .execute_sql(
            "INSERT INTO audit_ins VALUES (2, 'existing');
             CREATE TRIGGER log_insert AFTER INSERT ON items FOR EACH ROW
             EXECUTE 'INSERT INTO audit_ins (id, name) VALUES (:NEW.id, :NEW.name)';",
        )
        .unwrap();

    let err = engine
        .execute_sql("INSERT INTO items VALUES (2, 'clash', 1);")
        .unwrap_err();
    assert!(matches!(err, SchemaError::PrimaryKeyViolation { .. }));
    // The row mutation completed before the AFTER trigger failed; the error is propagated.
    assert_eq!(
        query_rows(&mut engine, "SELECT id FROM items;"),
        vec![vec![Value::Int(2)]]
    );
    assert_eq!(
        query_rows(&mut engine, "SELECT id, name FROM audit_ins ORDER BY id;"),
        vec![vec![Value::Int(2), Value::Text("existing".into())]]
    );
}

#[test]
fn triggers_execute_for_direct_table_engine_dml() {
    let mut env = SimEnv::new(1616, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_triggers_api").unwrap();
    audit_schema(&mut engine);
    engine
        .execute_sql(
            "CREATE TRIGGER api_insert AFTER INSERT ON items FOR EACH ROW
             EXECUTE 'INSERT INTO audit_ins (id, name) VALUES (:NEW.id, :NEW.name)';
             CREATE TRIGGER api_update AFTER UPDATE ON items FOR EACH ROW
             EXECUTE 'INSERT INTO audit_upd (id, old_name, new_name)
                      VALUES (:NEW.id, :OLD.name, :NEW.name)';
             CREATE TRIGGER api_delete AFTER DELETE ON items FOR EACH ROW
             EXECUTE 'INSERT INTO audit_del (id, name) VALUES (:OLD.id, :OLD.name)';",
        )
        .unwrap();

    engine
        .insert_row(
            "items",
            vec![
                Value::Int(1),
                Value::Text("one".into()),
                Value::Int(10),
            ],
        )
        .unwrap();
    let old = engine.get_by_pk("items", &Value::Int(1)).unwrap().unwrap();
    let mut new = old.clone();
    new[1] = Value::Text("ONE".into());
    engine.update_rows_by_pk("items", vec![(old.clone(), new)]).unwrap();
    engine.delete_rows("items", &[old]).unwrap();

    assert_eq!(
        query_rows(&mut engine, "SELECT id, name FROM audit_ins;"),
        vec![vec![Value::Int(1), Value::Text("one".into())]]
    );
    assert_eq!(
        query_rows(&mut engine, "SELECT id, old_name, new_name FROM audit_upd;"),
        vec![vec![
            Value::Int(1),
            Value::Text("one".into()),
            Value::Text("ONE".into())
        ]]
    );
    assert_eq!(
        query_rows(&mut engine, "SELECT id, name FROM audit_del;"),
        vec![vec![Value::Int(1), Value::Text("one".into())]]
    );
}

#[test]
fn trigger_bodies_run_under_the_same_row_filters() {
    let mut env = SimEnv::new(1617, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_triggers_rls").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE docs (id INT PRIMARY KEY, owner INT NOT NULL);
             CREATE TABLE doc_audit (id INT PRIMARY KEY, owner INT NOT NULL);
             CREATE TRIGGER audit_docs AFTER INSERT ON docs FOR EACH ROW
             EXECUTE 'INSERT INTO doc_audit (id, owner) VALUES (:NEW.id, :NEW.owner)';",
        )
        .unwrap();

    let filters = vec![
        RowFilter {
            table: "docs".to_string(),
            column: "owner".to_string(),
            value: Value::Int(1),
        },
        RowFilter {
            table: "doc_audit".to_string(),
            column: "owner".to_string(),
            value: Value::Int(1),
        },
    ];

    // Row fails the docs policy before any trigger runs.
    let denied = engine
        .execute_sql_with_row_filters("INSERT INTO docs VALUES (1, 2);", &filters)
        .unwrap_err();
    assert!(matches!(denied, SchemaError::PermissionDenied(_)));

    // Docs row passes, but the trigger's insert into doc_audit is checked too.
    let denied_trigger = engine
        .execute_sql_with_row_filters("INSERT INTO docs VALUES (2, 1);", &[
            RowFilter {
                table: "docs".to_string(),
                column: "owner".to_string(),
                value: Value::Int(1),
            },
            RowFilter {
                table: "doc_audit".to_string(),
                column: "owner".to_string(),
                value: Value::Int(2),
            },
        ])
        .unwrap_err();
    assert!(matches!(denied_trigger, SchemaError::PermissionDenied(_)));

    engine
        .execute_sql_with_row_filters("INSERT INTO docs VALUES (3, 1);", &filters)
        .unwrap();
    assert_eq!(
        query_rows(&mut engine, "SELECT id, owner FROM doc_audit;"),
        vec![vec![Value::Int(3), Value::Int(1)]]
    );
}
