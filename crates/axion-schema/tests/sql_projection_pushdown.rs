use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{QueryResult, RowFilter, TableEngine, Value};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn setup() -> TableEngine<SimEnv> {
    let mut env = SimEnv::new(9310, FaultConfig::lossless());
    let mut engine = TableEngine::open(&mut env, "projected_sql").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE wide (
                id INT PRIMARY KEY,
                grp INT NOT NULL,
                amount INT,
                note TEXT,
                extra TEXT
             );
             CREATE INDEX idx_wide_grp ON wide (grp);
             INSERT INTO wide VALUES
                (1, 1, 10, 'alpha', 'extra-1'),
                (2, 1, NULL, 'beta', 'extra-2'),
                (3, 2, 30, NULL, 'extra-3'),
                (4, 2, 40, 'delta', 'extra-4'),
                (5, 3, 50, 'epsilon', 'extra-5');",
        )
        .unwrap();
    engine
}

#[test]
fn projected_select_range_index_and_pk_preserve_results() {
    let mut engine = setup();

    // Projection omits the wide TEXT columns while predicate uses non-projected column.
    let filtered = engine
        .execute_sql("SELECT id, amount FROM wide WHERE grp = 2 ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&filtered[0]),
        &vec![
            vec![Value::Int(3), Value::Int(30)],
            vec![Value::Int(4), Value::Int(40)],
        ]
    );

    let pk = engine
        .execute_sql("SELECT note FROM wide WHERE id = 2;")
        .unwrap();
    assert_eq!(
        rows(&pk[0]),
        &vec![vec![Value::Text("beta".into())]]
    );

    let range = engine
        .execute_sql("SELECT id, grp, amount FROM wide WHERE grp >= 1 AND grp <= 2 ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&range[0]),
        &vec![
            vec![Value::Int(1), Value::Int(1), Value::Int(10)],
            vec![Value::Int(2), Value::Int(1), Value::Null],
            vec![Value::Int(3), Value::Int(2), Value::Int(30)],
            vec![Value::Int(4), Value::Int(2), Value::Int(40)],
        ]
    );

    // Predicate on a TEXT column not in the output.
    let text_pred = engine
        .execute_sql("SELECT id FROM wide WHERE note LIKE 'e%' ORDER BY id;")
        .unwrap();
    assert_eq!(
        rows(&text_pred[0]),
        &vec![vec![Value::Int(5)]]
    );

    // ORDER BY a column not in the projection.
    let ordered = engine
        .execute_sql("SELECT id FROM wide ORDER BY amount DESC, id ASC;")
        .unwrap();
    assert_eq!(
        rows(&ordered[0]),
        &vec![
            vec![Value::Int(5)],
            vec![Value::Int(4)],
            vec![Value::Int(3)],
            vec![Value::Int(1)],
            vec![Value::Int(2)],
        ]
    );

    let distinct = engine
        .execute_sql("SELECT DISTINCT grp FROM wide ORDER BY grp;")
        .unwrap();
    assert_eq!(
        rows(&distinct[0]),
        &vec![
            vec![Value::Int(1)],
            vec![Value::Int(2)],
            vec![Value::Int(3)],
        ]
    );
}

#[test]
fn projected_group_and_aggregate_paths_preserve_results() {
    let mut engine = setup();

    let grouped = engine
        .execute_sql(
            "SELECT grp, COUNT(*), SUM(amount), MIN(amount), MAX(amount)
             FROM wide GROUP BY grp ORDER BY grp;",
        )
        .unwrap();
    assert_eq!(
        rows(&grouped[0]),
        &vec![
            vec![
                Value::Int(1),
                Value::Int(2),
                Value::Int(10),
                Value::Int(10),
                Value::Int(10),
            ],
            vec![
                Value::Int(2),
                Value::Int(2),
                Value::Int(70),
                Value::Int(30),
                Value::Int(40),
            ],
            vec![
                Value::Int(3),
                Value::Int(1),
                Value::Int(50),
                Value::Int(50),
                Value::Int(50),
            ],
        ]
    );

    let filtered = engine
        .execute_sql(
            "SELECT grp, COUNT(amount) AS n FROM wide
             WHERE note IS NOT NULL GROUP BY grp HAVING COUNT(*) >= 1 ORDER BY grp;",
        )
        .unwrap();
    assert_eq!(
        rows(&filtered[0]),
        &vec![
            vec![Value::Int(1), Value::Int(1)],
            vec![Value::Int(2), Value::Int(1)],
            vec![Value::Int(3), Value::Int(1)],
        ]
    );

    let scalar = engine
        .execute_sql("SELECT SUM(amount), MAX(note) FROM wide;")
        .unwrap();
    assert_eq!(
        rows(&scalar[0]),
        &vec![vec![Value::Int(130), Value::Text("epsilon".into())]]
    );
}

#[test]
fn projected_select_respects_rls_filters_on_unselected_columns() {
    let mut engine = setup();
    let filters = vec![RowFilter {
        table: "wide".to_string(),
        column: "grp".to_string(),
        value: Value::Int(2),
    }];
    let result = engine
        .execute_sql_with_row_filters("SELECT id, note FROM wide ORDER BY id;", &filters)
        .unwrap();
    assert_eq!(
        rows(&result[0]),
        &vec![
            vec![Value::Int(3), Value::Null],
            vec![Value::Int(4), Value::Text("delta".into())],
        ]
    );
}

#[test]
fn projected_queries_fall_back_for_joins_ctes_views_and_alter() {
    let mut engine = setup();
    engine
        .execute_sql(
            "CREATE TABLE other (id INT PRIMARY KEY, tag TEXT);
             INSERT INTO other VALUES (1, 'one'), (2, 'two');",
        )
        .unwrap();

    let joined = engine
        .execute_sql(
            "SELECT w.id, o.tag FROM wide w JOIN other o ON w.id = o.id ORDER BY w.id;",
        )
        .unwrap();
    assert_eq!(
        rows(&joined[0]),
        &vec![
            vec![Value::Int(1), Value::Text("one".into())],
            vec![Value::Int(2), Value::Text("two".into())],
        ]
    );

    engine
        .execute_sql("ALTER TABLE wide ADD COLUMN score INT;")
        .unwrap();
    let padded = engine
        .execute_sql("SELECT id, score FROM wide WHERE id = 1;")
        .unwrap();
    assert_eq!(
        rows(&padded[0]),
        &vec![vec![Value::Int(1), Value::Null]]
    );
    engine
        .execute_sql("ALTER TABLE wide ADD COLUMN flag INT DEFAULT 7;")
        .unwrap();
    let defaulted = engine
        .execute_sql("SELECT id, flag FROM wide WHERE id = 1;")
        .unwrap();
    assert_eq!(
        rows(&defaulted[0]),
        &vec![vec![Value::Int(1), Value::Int(7)]]
    );

    engine
        .execute_sql("CREATE VIEW wide_v AS SELECT id, note FROM wide;")
        .unwrap();
    let viewed = engine
        .execute_sql("SELECT id, note FROM wide_v WHERE id = 1;")
        .unwrap();
    assert_eq!(
        rows(&viewed[0]),
        &vec![vec![Value::Int(1), Value::Text("alpha".into())]]
    );
}
