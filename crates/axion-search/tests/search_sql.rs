use axion_hal::{FaultConfig, SimEnv};
use axion_schema::{ColumnType, QueryResult, SchemaError, TableEngine, Value};
use axion_search::sql::{
    execute_search_sql, is_search_sql, parse_filter_expression, parse_vector_literal,
};

fn rows(result: &QueryResult) -> &Vec<Vec<Value>> {
    match result {
        QueryResult::Rows { rows, .. } => rows,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn columns(result: &QueryResult) -> &Vec<(String, ColumnType)> {
    match result {
        QueryResult::Rows { columns, .. } => columns,
        other => panic!("expected rows, got {other:?}"),
    }
}

fn tag(result: &QueryResult) -> &str {
    match result {
        QueryResult::Command { tag } => tag,
        other => panic!("expected command, got {other:?}"),
    }
}

fn ids(result: &QueryResult) -> Vec<String> {
    rows(result)
        .iter()
        .map(|row| match &row[0] {
            Value::Text(id) => id.clone(),
            other => panic!("expected text id, got {other:?}"),
        })
        .collect()
}

fn seeded_engine(env: &mut SimEnv) -> TableEngine<SimEnv> {
    let mut engine = TableEngine::open(env, "search_sql").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE docs (id INT PRIMARY KEY, body TEXT, embedding TEXT, lang TEXT, price INT);
             INSERT INTO docs VALUES
                (1, 'quick brown walrus', '[1.0, 0.0]', 'en', 10),
                (2, 'walrus walrus walrus', '[0.0, 1.0]', 'fr', 20),
                (3, 'slow turtle', '[0.9, 0.1]', 'en', 30),
                (4, 'unrelated words', '[0.0, 1.0]', 'de', 5);",
        )
        .unwrap();
    engine
}

#[test]
fn search_sql_create_text_vector_hybrid_filter_and_show() {
    let mut env = SimEnv::new(7, FaultConfig::lossless());
    let mut engine = seeded_engine(&mut env);

    let created = execute_search_sql(
        &mut engine,
        "CREATE SEARCH INDEX docs_idx ON docs TEXT body VECTOR embedding METADATA lang, price WITH (metric = 'cosine');",
        &[],
    )
    .unwrap();
    assert_eq!(tag(&created[0]), "CREATE SEARCH INDEX");
    assert!(is_search_sql(
        "  /* lead */ CREATE SEARCH INDEX docs_idx ON docs TEXT body;"
    ));
    assert!(!is_search_sql("CREATE TABLE t (id INT PRIMARY KEY);"));
    assert!(!is_search_sql("SELECT * FROM t;"));

    let text =
        execute_search_sql(&mut engine, "SEARCH docs_idx TEXT 'walrus' LIMIT 5;", &[]).unwrap();
    assert_eq!(
        columns(&text[0])
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<Vec<_>>(),
        vec!["id", "score", "vector_score", "text_score", "text"]
    );
    assert_eq!(ids(&text[0]), vec!["2", "1"]);
    assert_eq!(
        rows(&text[0])[0][4],
        Value::Text("walrus walrus walrus".into())
    );
    assert!(matches!(rows(&text[0])[0][2], Value::Null));
    assert!(matches!(rows(&text[0])[0][3], Value::Float(_)));

    let filtered = execute_search_sql(
        &mut engine,
        "SEARCH docs_idx TEXT 'walrus' FILTER lang = 'en' AND price >= 10 LIMIT 5;",
        &[],
    )
    .unwrap();
    assert_eq!(ids(&filtered[0]), vec!["1"]);

    let in_filter = execute_search_sql(
        &mut engine,
        "SEARCH docs_idx TEXT 'walrus' FILTER lang IN ('fr', 'de') LIMIT 5;",
        &[],
    )
    .unwrap();
    assert_eq!(ids(&in_filter[0]), vec!["2"]);

    let not_filter = execute_search_sql(
        &mut engine,
        "SEARCH docs_idx TEXT 'walrus' FILTER NOT (lang = 'en') AND price < 100 LIMIT 5;",
        &[],
    )
    .unwrap();
    assert_eq!(ids(&not_filter[0]), vec!["2"]);

    let vector = execute_search_sql(
        &mut engine,
        "SEARCH docs_idx VECTOR '[1.0, 0.0]' LIMIT 2;",
        &[],
    )
    .unwrap();
    assert_eq!(ids(&vector[0]), vec!["1", "3"]);
    assert!(matches!(rows(&vector[0])[0][1], Value::Float(_)));
    assert!(matches!(rows(&vector[0])[0][2], Value::Float(_)));

    let paren_vector = execute_search_sql(
        &mut engine,
        "SEARCH docs_idx VECTOR (0.0, 1.0) LIMIT 1;",
        &[],
    )
    .unwrap();
    assert_eq!(ids(&paren_vector[0]), vec!["2"]);

    let hybrid = execute_search_sql(
        &mut engine,
        "SEARCH docs_idx TEXT 'walrus' VECTOR '[1.0, 0.0]' HYBRID RRF K 10 LIMIT 2;",
        &[],
    )
    .unwrap();
    assert_eq!(ids(&hybrid[0]), vec!["1", "2"]);
    assert!(matches!(
        (&rows(&hybrid[0])[0][2], &rows(&hybrid[0])[0][3]),
        (Value::Float(_), Value::Float(_))
    ));
    assert_eq!(
        rows(&hybrid[0])[0][4],
        Value::Text("quick brown walrus".into())
    );

    let weighted = execute_search_sql(
        &mut engine,
        "SEARCH docs_idx TEXT 'walrus' VECTOR '[1.0, 0.0]' HYBRID WEIGHTED 0.0 1.0 FILTER lang = 'fr' LIMIT 2;",
        &[],
    )
    .unwrap();
    assert_eq!(ids(&weighted[0]), vec!["2"]);

    let show = execute_search_sql(&mut engine, "SHOW SEARCH INDEXES;", &[]).unwrap();
    assert_eq!(
        rows(&show[0]),
        &vec![vec![
            Value::Text("docs_idx".into()),
            Value::Text("docs".into()),
            Value::Int(4),
            Value::Text("cosine".into()),
        ]]
    );

    // Existing SQL behavior remains intact after search statements.
    let normal = engine
        .execute_sql("SELECT id FROM docs WHERE lang = 'de';")
        .unwrap();
    assert_eq!(rows(&normal[0]), &vec![vec![Value::Int(4)]]);
}

#[test]
fn search_sql_refresh_tracks_table_changes() {
    let mut env = SimEnv::new(9, FaultConfig::lossless());
    let mut engine = seeded_engine(&mut env);
    execute_search_sql(
        &mut engine,
        "CREATE SEARCH INDEX idx ON docs TEXT body VECTOR embedding METADATA lang, price;",
        &[],
    )
    .unwrap();
    engine
        .execute_sql("INSERT INTO docs VALUES (5, 'fresh walrus', '[1.0, 0.0]', 'en', 99);")
        .unwrap();

    let before = execute_search_sql(&mut engine, "SEARCH idx TEXT 'fresh' LIMIT 5;", &[]).unwrap();
    assert!(rows(&before[0]).is_empty());

    let refreshed = execute_search_sql(&mut engine, "SEARCH REFRESH idx;", &[]).unwrap();
    assert_eq!(tag(&refreshed[0]), "SEARCH REFRESH");
    let after = execute_search_sql(&mut engine, "SEARCH idx TEXT 'fresh' LIMIT 5;", &[]).unwrap();
    assert_eq!(ids(&after[0]), vec!["5"]);

    // Metadata filters see refreshed values too.
    let filtered = execute_search_sql(
        &mut engine,
        "SEARCH idx VECTOR '[1.0, 0.0]' FILTER price > 50 LIMIT 5;",
        &[],
    )
    .unwrap();
    assert_eq!(ids(&filtered[0]), vec!["5"]);
}

#[test]
fn search_sql_persists_and_reopens_with_binding_and_corruption_check() {
    let mut env = SimEnv::new(11, FaultConfig::lossless());
    {
        let mut engine = seeded_engine(&mut env);
        execute_search_sql(
            &mut engine,
            "CREATE SEARCH INDEX persisted ON docs TEXT body VECTOR embedding METADATA lang WITH (metric = 'l2', clusters = 2, nprobe = 2, rerank = 16);",
            &[],
        )
        .unwrap();
    }
    let mut reopened = TableEngine::open(&mut env, "search_sql").unwrap();
    let show = execute_search_sql(&mut reopened, "SHOW SEARCH INDEXES;", &[]).unwrap();
    assert_eq!(
        rows(&show[0]),
        &vec![vec![
            Value::Text("persisted".into()),
            Value::Text("docs".into()),
            Value::Int(4),
            Value::Text("l2".into()),
        ]]
    );
    let hit = execute_search_sql(
        &mut reopened,
        "SEARCH persisted TEXT 'walrus' FILTER lang = 'en' LIMIT 5;",
        &[],
    )
    .unwrap();
    assert_eq!(ids(&hit[0]), vec!["1"]);

    // Persisted IVF/L2 config still drives vector search after reopen.
    let ivf = execute_search_sql(
        &mut reopened,
        "SEARCH persisted VECTOR '[0.0, 1.0]' LIMIT 2;",
        &[],
    )
    .unwrap();
    assert_eq!(ids(&ivf[0]), vec!["2", "4"]);

    // Refresh still works after reopen because the table binding was persisted.
    reopened
        .execute_sql("INSERT INTO docs VALUES (6, 'post reopen walrus', '[1.0, 0.0]', 'en', 1);")
        .unwrap();
    execute_search_sql(&mut reopened, "SEARCH REFRESH persisted;", &[]).unwrap();
    let hit = execute_search_sql(
        &mut reopened,
        "SEARCH persisted TEXT 'reopen' LIMIT 5;",
        &[],
    )
    .unwrap();
    assert_eq!(ids(&hit[0]), vec!["6"]);

    // Corrupt persisted snapshot bytes are detected with a clear error.
    let key = b"__cat:search:index:persisted".to_vec();
    axion_storage::StorageEngine::put(reopened.store_mut(), &key, b"corrupt").unwrap();
    let err =
        execute_search_sql(&mut reopened, "SEARCH persisted TEXT 'walrus';", &[]).unwrap_err();
    assert!(matches!(err, SchemaError::CorruptCatalog(_)), "{err:?}");
}

#[test]
fn search_sql_errors_and_validation_are_clear() {
    let mut env = SimEnv::new(13, FaultConfig::lossless());
    let mut engine = seeded_engine(&mut env);

    let err = execute_search_sql(&mut engine, "SEARCH missing TEXT 'x';", &[]).unwrap_err();
    assert!(matches!(err, SchemaError::IndexNotFound(_)), "{err:?}");

    let err = execute_search_sql(
        &mut engine,
        "CREATE SEARCH INDEX bad ON nope TEXT body;",
        &[],
    )
    .unwrap_err();
    assert!(matches!(err, SchemaError::TableNotFound(_)), "{err:?}");

    let err = execute_search_sql(
        &mut engine,
        "CREATE SEARCH INDEX bad ON docs TEXT nope;",
        &[],
    )
    .unwrap_err();
    assert!(matches!(err, SchemaError::ColumnNotFound(_)), "{err:?}");

    let err = execute_search_sql(
        &mut engine,
        "CREATE SEARCH INDEX bad ON docs TEXT price;",
        &[],
    )
    .unwrap_err();
    assert!(err.to_string().contains("must have type TEXT"), "{err}");

    let err = execute_search_sql(
        &mut engine,
        "CREATE SEARCH INDEX bad ON docs TEXT body WITH (nprobe = 0);",
        &[],
    )
    .unwrap_err();
    assert!(err.to_string().contains("nprobe"), "{err}");

    let err = execute_search_sql(
        &mut engine,
        "CREATE SEARCH INDEX bad ON docs TEXT body WITH (bogus = 1);",
        &[],
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("unknown search index option"),
        "{err}"
    );

    execute_search_sql(
        &mut engine,
        "CREATE SEARCH INDEX idx ON docs TEXT body VECTOR embedding METADATA lang, price;",
        &[],
    )
    .unwrap();
    let err = execute_search_sql(
        &mut engine,
        "CREATE SEARCH INDEX idx ON docs TEXT body;",
        &[],
    )
    .unwrap_err();
    assert!(matches!(err, SchemaError::IndexAlreadyExists(_)), "{err:?}");
    let ok = execute_search_sql(
        &mut engine,
        "CREATE SEARCH INDEX IF NOT EXISTS idx ON docs TEXT body;",
        &[],
    )
    .unwrap();
    assert_eq!(tag(&ok[0]), "CREATE SEARCH INDEX");

    let err = execute_search_sql(&mut engine, "SEARCH idx LIMIT 5;", &[]).unwrap_err();
    assert!(
        err.to_string().contains("requires a TEXT or VECTOR"),
        "{err}"
    );

    let err =
        execute_search_sql(&mut engine, "SEARCH idx VECTOR '[1.0]' LIMIT 5;", &[]).unwrap_err();
    assert!(err.to_string().contains("dimension mismatch"), "{err}");

    let err = execute_search_sql(
        &mut engine,
        "SEARCH idx TEXT 'walrus' HYBRID WEIGHTED 0.0 0.0;",
        &[],
    )
    .unwrap_err();
    assert!(err.to_string().contains("weights"), "{err}");

    let err = execute_search_sql(
        &mut engine,
        "SEARCH idx TEXT 'walrus' FILTER bogus = ;",
        &[],
    )
    .unwrap_err();
    assert!(matches!(err, SchemaError::ParseError(_)), "{err:?}");

    let err = execute_search_sql(&mut engine, "SEARCH idx TEXT 'unterminated;", &[]).unwrap_err();
    assert!(err.to_string().contains("unterminated string"), "{err}");

    // An empty index is valid and returns no hits.
    execute_search_sql(&mut engine, "CREATE SEARCH INDEX empty;", &[]).unwrap();
    let empty = execute_search_sql(&mut engine, "SEARCH empty TEXT 'anything';", &[]).unwrap();
    assert!(rows(&empty[0]).is_empty());

    let dropped = execute_search_sql(&mut engine, "DROP SEARCH INDEX idx;", &[]).unwrap();
    assert_eq!(tag(&dropped[0]), "DROP SEARCH INDEX");
    let err = execute_search_sql(&mut engine, "DROP SEARCH INDEX idx;", &[]).unwrap_err();
    assert!(matches!(err, SchemaError::IndexNotFound(_)), "{err:?}");
    let ok = execute_search_sql(&mut engine, "DROP SEARCH INDEX IF EXISTS idx;", &[]).unwrap();
    assert_eq!(tag(&ok[0]), "DROP SEARCH INDEX");
}

#[test]
fn search_sql_helpers_validate_filters_and_vectors() {
    let filter = parse_filter_expression(
        "lang = 'en' AND price >= 10 OR (flag = true AND note IS NOT NULL)",
    )
    .unwrap();
    let doc = axion_search::Document::new("d")
        .with_attribute("lang", Value::Text("en".into()))
        .with_attribute("price", Value::Int(10))
        .with_attribute("flag", Value::Bool(true));
    assert!(filter.matches(&doc));

    assert!(parse_filter_expression("").is_err());
    assert!(parse_filter_expression("lang = 'en' trailing").is_err());
    assert!(parse_filter_expression("lang IN ()").is_err());

    assert_eq!(
        parse_vector_literal("[1.0, 2, -3.5]").unwrap(),
        vec![1.0, 2.0, -3.5]
    );
    assert_eq!(parse_vector_literal(" 1, 2 ").unwrap(), vec![1.0, 2.0]);
    assert!(parse_vector_literal("[]").is_err());
    assert!(parse_vector_literal("[1, x]").is_err());
    assert!(parse_vector_literal("[1, NaN]").is_err());
    assert!(parse_vector_literal("[1, 2").is_err());
}
