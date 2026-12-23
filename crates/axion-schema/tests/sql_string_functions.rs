use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{QueryResult, SchemaError, TableEngine, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn seeded_engine() -> TableEngine<SimEnv> {
    let mut env = SimEnv::new(3611, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "sql_string_functions").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE names (id INT PRIMARY KEY, first TEXT, last TEXT);
             INSERT INTO names VALUES
                (1, ' Alice ', 'Smith'),
                (2, 'BOB', 'Jones'),
                (3, NULL, 'Brown');",
        )
        .unwrap();
    engine
}

#[test]
fn concat_substr_trim_functions_work_in_projection_and_where() {
    let mut engine = seeded_engine();
    let result = engine
        .execute_sql(
            "SELECT id,
                    CONCAT(TRIM(first), ' ', last) AS full_name,
                    SUBSTR(last, 2, 3) AS middle,
                    LTRIM(first) AS ltrimmed,
                    RTRIM(first) AS rtrimmed,
                    TRIM(BOTH?) AS ignored
             FROM names ORDER BY id;",
        );
    // Unsupported TRIM syntax rejected; run the valid query below.
    assert!(result.is_err());

    let result = engine
        .execute_sql(
            "SELECT id,
                    CONCAT(TRIM(first), ' ', last) AS full_name,
                    SUBSTR(last, 2, 3) AS middle,
                    LTRIM(first) AS ltrimmed,
                    RTRIM(first) AS rtrimmed
             FROM names ORDER BY id;",
        )
        .unwrap();
    assert_eq!(
        rows(&result[0]),
        &vec![
            vec![
                Value::Int(1),
                Value::Text("Alice Smith".into()),
                Value::Text("mit".into()),
                Value::Text("Alice ".into()),
                Value::Text(" Alice".into()),
            ],
            vec![
                Value::Int(2),
                Value::Text("BOB Jones".into()),
                Value::Text("one".into()),
                Value::Text("BOB".into()),
                Value::Text("BOB".into()),
            ],
            vec![
                Value::Int(3),
                Value::Text(" Brown".into()),
                Value::Text("row".into()),
                Value::Null,
                Value::Null,
            ],
        ]
    );

    let substr_no_len = engine
        .execute_sql("SELECT SUBSTR('abcdef', 2) AS s FROM names WHERE id = 1;")
        .unwrap();
    assert_eq!(rows(&substr_no_len[0]), &vec![vec![Value::Text("bcdef".into())]]);

    let trim_chars = engine
        .execute_sql("SELECT TRIM('xxhellox', 'x') AS t, LTRIM('xyx', 'x') AS l, RTRIM('xyx', 'x') AS r FROM names WHERE id = 1;")
        .unwrap();
    assert_eq!(
        rows(&trim_chars[0]),
        &vec![vec![
            Value::Text("hello".into()),
            Value::Text("yx".into()),
            Value::Text("xy".into()),
        ]]
    );

    let nulls = engine
        .execute_sql(
            "SELECT SUBSTR(NULL, 1, 2) AS a, SUBSTR('abc', NULL) AS b,
                    TRIM(NULL) AS c, CONCAT('x', NULL, 'y') AS d FROM names WHERE id = 1;",
        )
        .unwrap();
    assert_eq!(
        rows(&nulls[0]),
        &vec![vec![
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Text("xy".into()),
        ]]
    );

    let filtered = engine
        .execute_sql(
            "SELECT id FROM names
             WHERE CONCAT(UPPER(TRIM(first)), ':', last) = 'ALICE:Smith';",
        )
        .unwrap();
    assert_eq!(rows(&filtered[0]), &vec![vec![Value::Int(1)]]);

    let ordered = engine
        .execute_sql(
            "SELECT id FROM names ORDER BY CONCAT(' ', TRIM(last)) DESC;",
        )
        .unwrap();
    assert_eq!(
        rows(&ordered[0]),
        &vec![
            vec![Value::Int(1)],
            vec![Value::Int(2)],
            vec![Value::Int(3)],
        ]
    );
}

#[test]
fn string_function_validation_errors() {
    let mut engine = seeded_engine();
    assert!(matches!(
        engine.execute_sql("SELECT CONCAT() FROM names;"),
        Err(SchemaError::ParseError(_))
    ));
    assert!(matches!(
        engine.execute_sql("SELECT SUBSTR(last) FROM names;"),
        Err(SchemaError::ParseError(_))
    ));
    assert!(matches!(
        engine.execute_sql("SELECT TRIM(last, last, last) FROM names;"),
        Err(SchemaError::ParseError(_))
    ));
    assert!(matches!(
        engine.execute_sql("SELECT CONCAT(id, last) FROM names;"),
        Err(SchemaError::TypeMismatch { .. })
    ));
    assert!(matches!(
        engine.execute_sql("SELECT SUBSTR(last, 'x') FROM names;"),
        Err(SchemaError::TypeMismatch { .. })
    ));
    assert!(matches!(
        engine.execute_sql("SELECT SUBSTR('abc', 1, -1) FROM names WHERE id = 1;"),
        Err(SchemaError::ParseError(_))
    ));
}
