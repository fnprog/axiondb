use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{FkAction, QueryResult, SchemaError, TableEngine, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn select(engine: &mut TableEngine<SimEnv>, sql: &str) -> Vec<Vec<Value>> {
    rows(&engine.execute_sql(sql).unwrap()[0]).clone()
}

#[test]
fn on_update_restrict_rejects_referenced_parent_change_atomically() {
    let mut env = SimEnv::new(3101, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "fk_on_update_restrict").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE parents (id INT PRIMARY KEY, label TEXT);
             INSERT INTO parents VALUES (1, 'one'), (2, 'two');
             CREATE TABLE children (id INT PRIMARY KEY, pid INT REFERENCES parents(id));
             INSERT INTO children VALUES (10, 1), (11, 2);",
        )
        .unwrap();

    let err = engine
        .execute_sql("UPDATE parents SET id = 5 WHERE id = 1;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ForeignKeyViolation { .. }));
    assert_eq!(err.sqlstate(), "23503");
    assert_eq!(
        select(&mut engine, "SELECT id FROM parents ORDER BY id;"),
        vec![vec![Value::Int(1)], vec![Value::Int(2)]]
    );
    assert_eq!(
        select(&mut engine, "SELECT id, pid FROM children ORDER BY id;"),
        vec![
            vec![Value::Int(10), Value::Int(1)],
            vec![Value::Int(11), Value::Int(2)],
        ]
    );

    // Explicit RESTRICT and NO ACTION behave the same way.
    engine
        .execute_sql(
            "CREATE TABLE children_restrict (
                id INT PRIMARY KEY,
                pid INT REFERENCES parents(id) ON UPDATE RESTRICT
             );
             CREATE TABLE children_no_action (
                id INT PRIMARY KEY,
                pid INT REFERENCES parents(id) ON UPDATE NO ACTION
             );
             INSERT INTO children_restrict VALUES (1, 1);
             INSERT INTO children_no_action VALUES (1, 1);",
        )
        .unwrap();
    for sql in [
        "UPDATE parents SET id = 9 WHERE id = 1;",
        "UPDATE parents SET id = 9 WHERE id = 2;",
    ] {
        let err = engine.execute_sql(sql).unwrap_err();
        assert!(matches!(err, SchemaError::ForeignKeyViolation { .. }));
    }

    // Changing a non-referenced parent column succeeds.
    engine
        .execute_sql("UPDATE parents SET label = 'ONE' WHERE id = 1;")
        .unwrap();
    assert_eq!(
        select(&mut engine, "SELECT label FROM parents WHERE id = 1;"),
        vec![vec![Value::Text("ONE".to_string())]]
    );
}

#[test]
fn on_update_cascade_applies_recursively_and_through_unique_keys() {
    let mut env = SimEnv::new(3102, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "fk_on_update_cascade").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE p (id INT PRIMARY KEY, code TEXT UNIQUE NOT NULL);
             INSERT INTO p VALUES (1, 'a'), (2, 'b');
             CREATE TABLE c (
                id INT PRIMARY KEY,
                pid INT UNIQUE REFERENCES p(id) ON UPDATE CASCADE
             );
             INSERT INTO c VALUES (10, 1), (11, 2);
             CREATE TABLE g (
                id INT PRIMARY KEY,
                cpid INT REFERENCES c(pid) ON UPDATE CASCADE
             );
             INSERT INTO g VALUES (20, 1), (21, 2);
             CREATE TABLE by_code (
                id INT PRIMARY KEY,
                code TEXT REFERENCES p(code) ON UPDATE CASCADE
             );
             INSERT INTO by_code VALUES (30, 'a');",
        )
        .unwrap();

    engine
        .execute_sql("UPDATE p SET id = 100 WHERE id = 1;")
        .unwrap();
    assert_eq!(
        select(&mut engine, "SELECT id FROM p ORDER BY id;"),
        vec![vec![Value::Int(2)], vec![Value::Int(100)]]
    );
    assert_eq!(
        select(&mut engine, "SELECT id, pid FROM c ORDER BY id;"),
        vec![
            vec![Value::Int(10), Value::Int(100)],
            vec![Value::Int(11), Value::Int(2)],
        ]
    );
    assert_eq!(
        select(&mut engine, "SELECT id, cpid FROM g ORDER BY id;"),
        vec![
            vec![Value::Int(20), Value::Int(100)],
            vec![Value::Int(21), Value::Int(2)],
        ]
    );

    // Unique-key parent update cascades to referencing children.
    engine
        .execute_sql("UPDATE p SET code = 'z' WHERE id = 100;")
        .unwrap();
    assert_eq!(
        select(&mut engine, "SELECT id, code FROM by_code;"),
        vec![vec![Value::Int(30), Value::Text("z".to_string())]]
    );

    // Direct engine update path also cascades.
    let old = engine.get_by_pk("p", &Value::Int(100)).unwrap().unwrap();
    let mut new = old.clone();
    new[0] = Value::Int(101);
    engine
        .update_rows_by_pk("p", vec![(old, new)])
        .unwrap();
    assert_eq!(
        select(&mut engine, "SELECT id, pid FROM c ORDER BY id;"),
        vec![
            vec![Value::Int(10), Value::Int(101)],
            vec![Value::Int(11), Value::Int(2)],
        ]
    );
    assert_eq!(
        select(&mut engine, "SELECT id, cpid FROM g ORDER BY id;"),
        vec![
            vec![Value::Int(20), Value::Int(101)],
            vec![Value::Int(21), Value::Int(2)],
        ]
    );
}

#[test]
fn on_update_set_null_nulls_children_and_requires_nullable_column() {
    let mut env = SimEnv::new(3103, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "fk_on_update_set_null").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE p (id INT PRIMARY KEY);
             INSERT INTO p VALUES (1), (2);
             CREATE TABLE c (
                id INT PRIMARY KEY,
                pid INT UNIQUE REFERENCES p(id) ON UPDATE SET NULL
             );
             INSERT INTO c VALUES (10, 1), (11, 2);
             CREATE TABLE g (
                id INT PRIMARY KEY,
                cpid INT REFERENCES c(pid) ON UPDATE SET NULL
             );
             INSERT INTO g VALUES (20, 1), (21, 2);",
        )
        .unwrap();

    engine
        .execute_sql("UPDATE p SET id = 5 WHERE id = 1;")
        .unwrap();
    assert_eq!(
        select(&mut engine, "SELECT id, pid FROM c ORDER BY id;"),
        vec![
            vec![Value::Int(10), Value::Null],
            vec![Value::Int(11), Value::Int(2)],
        ]
    );
    assert_eq!(
        select(&mut engine, "SELECT id, cpid FROM g ORDER BY id;"),
        vec![
            vec![Value::Int(20), Value::Null],
            vec![Value::Int(21), Value::Int(2)],
        ]
    );

    for sql in [
        "CREATE TABLE bad1 (
            id INT PRIMARY KEY,
            pid INT NOT NULL REFERENCES p(id) ON UPDATE SET NULL
         );",
        "CREATE TABLE bad2 (
            id INT PRIMARY KEY,
            pid INT,
            FOREIGN KEY (pid) REFERENCES p(id) ON UPDATE SET NULL ON UPDATE CASCADE
         );",
    ] {
        assert!(engine.execute_sql(sql).is_err(), "sql should fail: {sql}");
    }
    let err = engine
        .execute_sql(
            "CREATE TABLE not_null_child (
                id INT PRIMARY KEY,
                pid INT NOT NULL
             );
             ALTER TABLE not_null_child
                ADD FOREIGN KEY (pid) REFERENCES p(id) ON UPDATE SET NULL;",
        )
        .unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)));
    assert!(engine.get_table("not_null_child").unwrap().foreign_keys.is_empty());
}

#[test]
fn on_delete_and_on_update_parse_in_either_order_for_all_forms() {
    let mut env = SimEnv::new(3104, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "fk_on_update_parse").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE p (id INT PRIMARY KEY);
             CREATE TABLE inline_a (
                id INT PRIMARY KEY,
                pid INT REFERENCES p(id) ON DELETE CASCADE ON UPDATE SET NULL
             );
             CREATE TABLE inline_b (
                id INT PRIMARY KEY,
                pid INT REFERENCES p(id) ON UPDATE CASCADE ON DELETE SET NULL
             );
             CREATE TABLE table_a (
                id INT PRIMARY KEY,
                pid INT,
                FOREIGN KEY (pid) REFERENCES p(id) ON DELETE CASCADE ON UPDATE SET NULL
             );
             CREATE TABLE table_b (
                id INT PRIMARY KEY,
                pid INT,
                FOREIGN KEY (pid) REFERENCES p(id) ON UPDATE CASCADE ON DELETE SET NULL
             );
             CREATE TABLE alter_a (id INT PRIMARY KEY, pid INT);
             ALTER TABLE alter_a ADD CONSTRAINT alter_a_fk
                FOREIGN KEY (pid) REFERENCES p(id) ON DELETE CASCADE ON UPDATE SET NULL;
             CREATE TABLE alter_b (id INT PRIMARY KEY, pid INT);
             ALTER TABLE alter_b ADD CONSTRAINT alter_b_fk
                FOREIGN KEY (pid) REFERENCES p(id) ON UPDATE CASCADE ON DELETE SET NULL;",
        )
        .unwrap();

    let schema = engine.get_table("inline_a").unwrap();
    assert_eq!(schema.foreign_keys[0].on_delete, FkAction::Cascade);
    assert_eq!(schema.foreign_keys[0].on_update, FkAction::SetNull);
    let schema = engine.get_table("inline_b").unwrap();
    assert_eq!(schema.foreign_keys[0].on_delete, FkAction::SetNull);
    assert_eq!(schema.foreign_keys[0].on_update, FkAction::Cascade);
    let schema = engine.get_table("table_a").unwrap();
    assert_eq!(schema.foreign_keys[0].on_delete, FkAction::Cascade);
    assert_eq!(schema.foreign_keys[0].on_update, FkAction::SetNull);
    let schema = engine.get_table("table_b").unwrap();
    assert_eq!(schema.foreign_keys[0].on_delete, FkAction::SetNull);
    assert_eq!(schema.foreign_keys[0].on_update, FkAction::Cascade);
    let schema = engine.get_table("alter_a").unwrap();
    assert_eq!(schema.foreign_keys[0].name, "alter_a_fk");
    assert_eq!(schema.foreign_keys[0].on_delete, FkAction::Cascade);
    assert_eq!(schema.foreign_keys[0].on_update, FkAction::SetNull);
    let schema = engine.get_table("alter_b").unwrap();
    assert_eq!(schema.foreign_keys[0].name, "alter_b_fk");
    assert_eq!(schema.foreign_keys[0].on_delete, FkAction::SetNull);
    assert_eq!(schema.foreign_keys[0].on_update, FkAction::Cascade);

    // Defaults remain RESTRICT when clauses are omitted.
    engine
        .execute_sql(
            "CREATE TABLE defaults (id INT PRIMARY KEY, pid INT REFERENCES p(id));",
        )
        .unwrap();
    let schema = engine.get_table("defaults").unwrap();
    assert_eq!(schema.foreign_keys[0].on_delete, FkAction::Restrict);
    assert_eq!(schema.foreign_keys[0].on_update, FkAction::Restrict);

    for sql in [
        "CREATE TABLE bad_action (
            id INT PRIMARY KEY,
            pid INT REFERENCES p(id) ON UPDATE BANANA
         );",
        "CREATE TABLE bad_clause (
            id INT PRIMARY KEY,
            pid INT REFERENCES p(id) ON BANANA
         );",
        "CREATE TABLE dup_delete (
            id INT PRIMARY KEY,
            pid INT REFERENCES p(id) ON DELETE CASCADE ON DELETE RESTRICT
         );",
    ] {
        let err = engine.execute_sql(sql).unwrap_err();
        assert!(matches!(err, SchemaError::ParseError(_)), "sql: {sql}, err: {err:?}");
    }
    let err = engine
        .execute_sql("UPDATE p SET id = 2 WHERE id = 99;")
        .unwrap();
    match &err[0] {
        QueryResult::Command { tag } => assert_eq!(tag, "UPDATE 0"),
        other => panic!("unexpected result: {other:?}"),
    }
}

#[test]
fn on_update_actions_persist_across_reopen() {
    let mut env = SimEnv::new(3105, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "fk_on_update_reopen").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE p (id INT PRIMARY KEY);
             INSERT INTO p VALUES (1), (2);
             CREATE TABLE c_cascade (
                id INT PRIMARY KEY,
                pid INT REFERENCES p(id) ON UPDATE CASCADE ON DELETE CASCADE
             );
             CREATE TABLE c_set_null (
                id INT PRIMARY KEY,
                pid INT REFERENCES p(id) ON UPDATE SET NULL ON DELETE SET NULL
             );
             CREATE TABLE c_restrict (
                id INT PRIMARY KEY,
                pid INT REFERENCES p(id) ON UPDATE RESTRICT
             );
             INSERT INTO c_cascade VALUES (10, 1);
             INSERT INTO c_set_null VALUES (20, 2);
             INSERT INTO c_restrict VALUES (30, 2);",
        )
        .unwrap();
    drop(engine);

    let mut reopened = TableEngine::open(&mut env, "fk_on_update_reopen").unwrap();
    let schema = reopened.get_table("c_cascade").unwrap();
    assert_eq!(schema.foreign_keys[0].on_update, FkAction::Cascade);
    assert_eq!(schema.foreign_keys[0].on_delete, FkAction::Cascade);
    let schema = reopened.get_table("c_set_null").unwrap();
    assert_eq!(schema.foreign_keys[0].on_update, FkAction::SetNull);
    let schema = reopened.get_table("c_restrict").unwrap();
    assert_eq!(schema.foreign_keys[0].on_update, FkAction::Restrict);

    assert!(reopened
        .execute_sql("UPDATE p SET id = 3 WHERE id = 2;")
        .is_err());
    reopened
        .execute_sql("UPDATE p SET id = 4 WHERE id = 1;")
        .unwrap();
    assert_eq!(
        select(&mut reopened, "SELECT id, pid FROM c_cascade;"),
        vec![vec![Value::Int(10), Value::Int(4)]]
    );
    reopened
        .execute_sql("DELETE FROM c_restrict WHERE pid = 2;")
        .unwrap();
    reopened
        .execute_sql("UPDATE p SET id = 3 WHERE id = 2;")
        .unwrap();
    assert_eq!(
        select(&mut reopened, "SELECT id, pid FROM c_set_null;"),
        vec![vec![Value::Int(20), Value::Null]]
    );

    let err = reopened
        .execute_sql("INSERT INTO c_cascade VALUES (99, 777);")
        .unwrap_err();
    assert!(matches!(err, SchemaError::ForeignKeyViolation { .. }));
}

#[test]
fn on_update_cascade_validates_constraints_and_rolls_back_on_failure() {
    let mut env = SimEnv::new(3106, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "fk_on_update_errors").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE p (id INT PRIMARY KEY);
             INSERT INTO p VALUES (1), (2);
             CREATE TABLE c (
                id INT PRIMARY KEY,
                pid INT REFERENCES p(id) ON UPDATE CASCADE,
                CHECK (pid < 100)
             );
             INSERT INTO c VALUES (10, 1);",
        )
        .unwrap();

    let err = engine
        .execute_sql("UPDATE p SET id = 200 WHERE id = 1;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::CheckViolation { .. }));
    assert_eq!(
        select(&mut engine, "SELECT id FROM p ORDER BY id;"),
        vec![vec![Value::Int(1)], vec![Value::Int(2)]]
    );
    assert_eq!(
        select(&mut engine, "SELECT id, pid FROM c;"),
        vec![vec![Value::Int(10), Value::Int(1)]]
    );

    // Cascaded updates still enforce the child's unique index and leave data unchanged.
    engine
        .execute_sql(
            "CREATE TABLE pu (id INT PRIMARY KEY);
             INSERT INTO pu VALUES (1), (2);
             CREATE TABLE cu (
                id INT PRIMARY KEY,
                pid INT REFERENCES pu(id) ON UPDATE CASCADE
             );
             CREATE UNIQUE INDEX uq_cu_pid ON cu(pid);
             INSERT INTO cu VALUES (10, 1), (11, 2);",
        )
        .unwrap();
    let err = engine
        .execute_sql("UPDATE pu SET id = 2 WHERE id = 1;")
        .unwrap_err();
    assert!(
        matches!(err, SchemaError::ForeignKeyViolation { .. })
            || matches!(err, SchemaError::UniqueViolation { .. })
            || matches!(err, SchemaError::PrimaryKeyViolation { .. }),
        "unexpected error: {err:?}"
    );
    assert_eq!(
        select(&mut engine, "SELECT id FROM pu ORDER BY id;"),
        vec![vec![Value::Int(1)], vec![Value::Int(2)]]
    );

    // A cascading update that would violate the parent's own unique constraint fails atomically.
    engine
        .execute_sql(
            "CREATE TABLE pp (id INT PRIMARY KEY, code TEXT UNIQUE);
             INSERT INTO pp VALUES (1, 'a'), (2, 'b');
             CREATE TABLE cc (
                id INT PRIMARY KEY,
                code TEXT REFERENCES pp(code) ON UPDATE CASCADE
             );
             INSERT INTO cc VALUES (10, 'a');",
        )
        .unwrap();
    let err = engine
        .execute_sql("UPDATE pp SET code = 'b' WHERE id = 1;")
        .unwrap_err();
    assert!(matches!(err, SchemaError::UniqueViolation { .. }));
    assert_eq!(
        select(&mut engine, "SELECT id, code FROM cc;"),
        vec![vec![Value::Int(10), Value::Text("a".to_string())]]
    );
}

fn push_str(buf: &mut Vec<u8>, s: &str) {
    buf.extend_from_slice(&(s.len() as u32).to_le_bytes());
    buf.extend_from_slice(s.as_bytes());
}

#[test]
fn legacy_schema_versions_decode_with_on_update_restrict() {
    for version in 1u8..=4 {
        let mut b = Vec::new();
        b.extend_from_slice(&0x4158_5453u32.to_le_bytes());
        b.push(version);
        b.extend_from_slice(&1u32.to_le_bytes());
        push_str(&mut b, "t");
        b.extend_from_slice(&0u32.to_le_bytes());
        b.extend_from_slice(&1u16.to_le_bytes());
        b.extend_from_slice(&1u32.to_le_bytes());
        push_str(&mut b, "id");
        b.push(1);
        b.push(0);
        b.push(1);
        b.push(1);
        if version >= 4 {
            b.push(0);
        }
        b.extend_from_slice(&0u32.to_le_bytes());
        if version >= 2 {
            b.extend_from_slice(&0u32.to_le_bytes());
        }
        if version >= 3 {
            b.extend_from_slice(&1u32.to_le_bytes());
            push_str(&mut b, "t_fk");
            push_str(&mut b, "id");
            push_str(&mut b, "p");
            push_str(&mut b, "id");
            b.push(2);
        }
        let schema = axion_schema::TableSchema::decode(&b).unwrap();
        assert_eq!(schema.name, "t");
        if version >= 3 {
            assert_eq!(schema.foreign_keys.len(), 1);
            assert_eq!(schema.foreign_keys[0].on_delete, FkAction::Cascade);
            assert_eq!(schema.foreign_keys[0].on_update, FkAction::Restrict);
        } else {
            assert!(schema.foreign_keys.is_empty());
        }
    }
}
