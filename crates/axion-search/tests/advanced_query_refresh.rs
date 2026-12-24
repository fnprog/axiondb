use axion_hal::{crc32c, FaultConfig, SimEnv};
use axion_schema::{ColumnType, QueryResult, SchemaError, TableEngine, Value};
use axion_search::sql::{
    execute_search_sql, parse_filter_expression, rebuild_search_index, refresh_search_index,
};
use axion_search::{
    decode_snapshot, encode_snapshot, BitmapFilterIndex, Document, FacetRequest, Filter, GeoPoint,
    Regex, RegexQuery, SearchError, SearchIndex, SearchIndexConfig, SearchQuery,
};
use axion_storage::StorageEngine;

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
    let mut engine = TableEngine::open(env, "advanced_search").unwrap();
    engine
        .execute_sql(
            "CREATE TABLE docs (
                id INT PRIMARY KEY,
                body TEXT,
                embedding TEXT,
                lang TEXT,
                price INT,
                location TEXT
             );
             INSERT INTO docs VALUES
                (1, 'Quick brown walrus', '[1.0, 0.0]', 'en', 10, '37.7749,-122.4194'),
                (2, 'walrus walrus walrus', '[0.0, 1.0]', 'fr', 20, '37.8044,-122.2712'),
                (3, 'slow turtle', '[0.9, 0.1]', 'en', 30, '40.7128,-74.0060'),
                (4, 'unrelated words', '[0.0, 1.0]', 'de', 5, '51.5074,-0.1278');",
        )
        .unwrap();
    engine
}

fn query_ids(engine: &mut TableEngine<SimEnv>, sql: &str) -> Vec<String> {
    let results = execute_search_sql(engine, sql, &[]).unwrap();
    ids(&results[0])
}

fn filter_docs() -> Vec<Document> {
    vec![
        Document::new("d1")
            .with_text("Quick brown fox 42")
            .with_attribute("lang", Value::Text("en".into()))
            .with_attribute("price", Value::Int(10))
            .with_attribute("location", Value::Text("37.7749,-122.4194".into())),
        Document::new("d2")
            .with_text("red fox jumps")
            .with_attribute("lang", Value::Text("fr".into()))
            .with_attribute("price", Value::Int(20))
            .with_attribute("location", Value::Text("37.8044,-122.2712".into())),
        Document::new("d3")
            .with_text("slow turtle 7")
            .with_attribute("lang", Value::Text("en".into()))
            .with_attribute("price", Value::Int(30))
            .with_attribute("location", Value::Text("40.7128,-74.0060".into())),
        Document::new("d4")
            .with_text("unrelated words")
            .with_attribute("lang", Value::Text("de".into()))
            .with_attribute("price", Value::Int(5))
            .with_attribute("location", Value::Text("not-a-point".into())),
    ]
}

fn build_index() -> SearchIndex {
    let mut index = SearchIndex::new(SearchIndexConfig::default()).unwrap();
    for doc in filter_docs() {
        index.upsert(doc).unwrap();
    }
    index
}

#[test]
fn regex_engine_supports_safe_subset_and_rejects_invalid_patterns() {
    let ci = Regex::compile_with(r"^quick (brown|red)\s+fox$", true).unwrap();
    assert!(ci.is_match("Quick Red\tFOX"));
    assert!(ci.is_match("quick brown fox"));
    assert!(!ci.is_match("quick blue fox"));
    assert!(!ci.is_match("the quick brown fox"));

    let case_sensitive = Regex::compile(r"^quick (brown|red)\s+fox$").unwrap();
    assert!(case_sensitive.is_match("quick brown fox"));
    assert!(!case_sensitive.is_match("Quick brown fox"));

    let classes = Regex::compile(r"^[a-z]+[0-9]{2,3}$").unwrap();
    assert!(classes.is_match("abc12"));
    assert!(classes.is_match("x999"));
    assert!(!classes.is_match("x1"));
    assert!(!classes.is_match("x1234"));

    let escaped = Regex::compile(r"a\.b\[c\]\d+").unwrap();
    assert!(escaped.is_match("xx a.b[c]123 yy"));
    assert!(!escaped.is_match("aXb[c]123"));
    let negated = Regex::compile(r"^[^0-9]+$").unwrap();
    assert!(negated.is_match("no digits"));
    assert!(!negated.is_match("has 1"));

    for bad in [
        "", "(", "[a-", "[z-a]", "*a", "a**", "a{1001}", "a{3,2}", r"\q", "(?i)a", "a{",
    ] {
        let err = Regex::compile(bad).unwrap_err();
        assert!(
            matches!(err, SearchError::InvalidQuery(_)),
            "{bad}: {err:?}"
        );
    }
}

#[test]
fn search_regex_uses_filter_index_and_deterministic_ordering() {
    let mut index = build_index();
    let hits = index
        .search_regex(&RegexQuery::new(r"^quick .*fox").limit(10))
        .unwrap();
    assert_eq!(
        hits.iter().map(|h| h.id.as_str()).collect::<Vec<_>>(),
        vec!["d1"]
    );

    let hits = index
        .search_regex(&RegexQuery::new("fox").case_insensitive(false).limit(10))
        .unwrap();
    assert_eq!(
        hits.iter().map(|h| h.id.as_str()).collect::<Vec<_>>(),
        vec!["d1", "d2"]
    );

    let filtered = index
        .search_regex(
            &RegexQuery::new("fox")
                .filter(Filter::eq("lang", Value::Text("fr".into())))
                .limit(10),
        )
        .unwrap();
    assert_eq!(
        filtered.iter().map(|h| h.id.as_str()).collect::<Vec<_>>(),
        vec!["d2"]
    );
    assert_eq!(filtered[0].score, 1.0);
    assert_eq!(filtered[0].text_score, Some(1.0));

    let invalid = index
        .search_regex(&RegexQuery::new("(unclosed"))
        .unwrap_err();
    assert!(matches!(invalid, SearchError::InvalidQuery(_)));
}

#[test]
fn geo_filters_work_through_matches_bitmap_index_and_planner() {
    let docs = filter_docs();
    let center = GeoPoint::new(37.7749, -122.4194).unwrap();
    assert!((center.distance_km(center)).abs() < 1e-9);
    let radius = Filter::geo_radius("location", center, 20.0).unwrap();
    let matching = docs.iter().filter(|d| radius.matches(d)).count();
    assert_eq!(matching, 2, "SF and Oakland are within 20km");

    let bbox = Filter::geo_bbox(
        "location",
        GeoPoint::new(40.0, -75.0).unwrap(),
        GeoPoint::new(41.0, -73.0).unwrap(),
    )
    .unwrap();
    assert_eq!(bbox.matches(&docs[2]), true);
    assert!(!bbox.matches(&docs[3])); // invalid point text never matches

    let by_id: std::collections::BTreeMap<String, Document> =
        docs.into_iter().map(|doc| (doc.id.clone(), doc)).collect();
    let bitmap = BitmapFilterIndex::build(&by_id);
    assert_eq!(bitmap.matching_ids(&radius), vec!["d1", "d2"]);
    assert_eq!(bitmap.matching_ids(&bbox), vec!["d3"]);

    let mut index = build_index();
    let plan = index
        .explain_query(
            &SearchQuery::new()
                .by_text("fox")
                .filter(radius.clone())
                .limit(5),
        )
        .unwrap();
    assert_eq!(plan.filter_matches, 2);
    let hits = index
        .search(&SearchQuery::new().by_text("fox").filter(radius).limit(5))
        .unwrap();
    assert_eq!(hits.len(), 2);

    assert!(GeoPoint::new(91.0, 0.0).is_err());
    assert!(GeoPoint::new(0.0, 181.0).is_err());
    assert!(Filter::geo_radius("location", center, -1.0).is_err());
    assert!(Filter::geo_bbox(
        "location",
        GeoPoint::new(41.0, -75.0).unwrap(),
        GeoPoint::new(40.0, -73.0).unwrap()
    )
    .is_err());
}

#[test]
fn facets_count_terms_and_ranges_deterministically() {
    let mut index = build_index();
    let results = index
        .facets(
            None,
            &[
                FacetRequest::terms("lang", 10),
                FacetRequest::range("price", 0.0, 40.0, 10.0),
                FacetRequest::terms("lang", 1),
            ],
        )
        .unwrap();
    assert_eq!(results.len(), 3);
    assert_eq!(results[0].column, "lang");
    assert_eq!(
        results[0]
            .buckets
            .iter()
            .map(|b| (b.key.clone(), b.count))
            .collect::<Vec<_>>(),
        vec![
            (Value::Text("en".into()), 2),
            (Value::Text("de".into()), 1),
            (Value::Text("fr".into()), 1),
        ]
    );
    assert_eq!(results[2].buckets.len(), 1);
    assert_eq!(results[2].buckets[0].key, Value::Text("en".into()));

    assert_eq!(
        results[1]
            .buckets
            .iter()
            .map(|b| (b.key.clone(), b.count))
            .collect::<Vec<_>>(),
        vec![
            (Value::Text("[0, 10)".into()), 1),
            (Value::Text("[10, 20)".into()), 1),
            (Value::Text("[20, 30)".into()), 1),
            (Value::Text("[30, 40)".into()), 1),
        ]
    );

    let filtered = index
        .facets(
            Some(&Filter::eq("lang", Value::Text("en".into()))),
            &[FacetRequest::terms("price", 10)],
        )
        .unwrap();
    assert_eq!(
        filtered[0]
            .buckets
            .iter()
            .map(|b| (b.key.clone(), b.count))
            .collect::<Vec<_>>(),
        vec![(Value::Int(10), 1), (Value::Int(30), 1)]
    );

    for bad in [
        FacetRequest::terms("lang", 0),
        FacetRequest::range("price", 0.0, 10.0, 0.0),
        FacetRequest::range("price", 10.0, 10.0, 1.0),
        FacetRequest::range("price", 0.0, 2000.0, 1.0),
        FacetRequest::range("price", f64::NAN, 10.0, 1.0),
    ] {
        let err = index.facets(None, &[bad]).unwrap_err();
        assert!(matches!(err, SearchError::InvalidQuery(_)));
    }
}

#[test]
fn snapshot_persists_documents_for_regex_geo_and_facets() {
    let mut index = build_index();
    let encoded = encode_snapshot(&index);
    let mut decoded = decode_snapshot(&encoded).unwrap();
    assert_eq!(decoded.len(), 4);

    assert_eq!(
        index
            .search_regex(&RegexQuery::new("^quick.*fox").limit(5))
            .unwrap(),
        decoded
            .search_regex(&RegexQuery::new("^quick.*fox").limit(5))
            .unwrap()
    );
    assert_eq!(
        index
            .facets(None, &[FacetRequest::terms("lang", 5)])
            .unwrap(),
        decoded
            .facets(None, &[FacetRequest::terms("lang", 5)])
            .unwrap()
    );
    let geo =
        Filter::geo_radius("location", GeoPoint::new(37.7749, -122.4194).unwrap(), 20.0).unwrap();
    assert_eq!(
        index
            .facets(Some(&geo), &[FacetRequest::terms("lang", 5)])
            .unwrap(),
        decoded
            .facets(Some(&geo), &[FacetRequest::terms("lang", 5)])
            .unwrap()
    );

    let mut env = SimEnv::new(21, FaultConfig::lossless());
    index.save(&mut env, "advanced.snap").unwrap();
    let mut reopened = SearchIndex::load(&mut env, "advanced.snap").unwrap();
    assert_eq!(
        reopened
            .search_regex(&RegexQuery::new("turtle").limit(5))
            .unwrap()
            .iter()
            .map(|h| h.id.as_str())
            .collect::<Vec<_>>(),
        vec!["d3"]
    );
    assert_eq!(
        reopened
            .search_regex(&RegexQuery::new("turtle").filter(geo).limit(5))
            .unwrap()
            .len(),
        0
    );
}

#[test]
fn search_sql_supports_regex_geo_facets_and_rejects_invalid_input() {
    let mut env = SimEnv::new(23, FaultConfig::lossless());
    let mut engine = seeded_engine(&mut env);
    execute_search_sql(
        &mut engine,
        "CREATE SEARCH INDEX adv ON docs TEXT body VECTOR embedding METADATA lang, price, location;",
        &[],
    )
    .unwrap();

    assert_eq!(
        query_ids(&mut engine, "SEARCH adv REGEX '^quick.*walrus$' LIMIT 5;"),
        vec!["1"]
    );
    assert_eq!(
        query_ids(
            &mut engine,
            "SEARCH adv REGEX 'WALRUS' FILTER lang = 'en' LIMIT 5;"
        ),
        vec!["1"]
    );

    let geo_radius = execute_search_sql(
        &mut engine,
        "SEARCH adv REGEX 'walrus' FILTER location WITHIN 20 KM OF (37.7749, -122.4194) LIMIT 5;",
        &[],
    )
    .unwrap();
    assert_eq!(ids(&geo_radius[0]), vec!["1", "2"]);
    if let Value::Text(location) = &rows(&geo_radius[0])[0][4] {
        assert_eq!(location, "Quick brown walrus");
    }

    let geo_bbox = execute_search_sql(
        &mut engine,
        "SEARCH adv REGEX '.' FILTER location IN BBOX (40.0, -75.0, 41.0, -73.0) LIMIT 5;",
        &[],
    )
    .unwrap();
    assert_eq!(ids(&geo_bbox[0]), vec!["3"]);

    let facets = execute_search_sql(
        &mut engine,
        "SEARCH adv FACET TERMS lang LIMIT 5 FACET RANGE price START 0 END 40 WIDTH 10;",
        &[],
    )
    .unwrap();
    assert_eq!(
        columns(&facets[0])
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<Vec<_>>(),
        vec!["facet", "bucket", "count"]
    );
    assert_eq!(
        rows(&facets[0]),
        &vec![
            vec![
                Value::Text("terms:lang".into()),
                Value::Text("en".into()),
                Value::Int(2)
            ],
            vec![
                Value::Text("terms:lang".into()),
                Value::Text("de".into()),
                Value::Int(1)
            ],
            vec![
                Value::Text("terms:lang".into()),
                Value::Text("fr".into()),
                Value::Int(1)
            ],
            vec![
                Value::Text("range:price".into()),
                Value::Text("[0, 10)".into()),
                Value::Int(1)
            ],
            vec![
                Value::Text("range:price".into()),
                Value::Text("[10, 20)".into()),
                Value::Int(1)
            ],
            vec![
                Value::Text("range:price".into()),
                Value::Text("[20, 30)".into()),
                Value::Int(1)
            ],
            vec![
                Value::Text("range:price".into()),
                Value::Text("[30, 40)".into()),
                Value::Int(1)
            ],
        ]
    );

    let filtered_facets = execute_search_sql(
        &mut engine,
        "SEARCH adv FILTER lang = 'en' FACET TERMS price LIMIT 5;",
        &[],
    )
    .unwrap();
    assert_eq!(
        rows(&filtered_facets[0]),
        &vec![
            vec![
                Value::Text("terms:price".into()),
                Value::Text("10".into()),
                Value::Int(1)
            ],
            vec![
                Value::Text("terms:price".into()),
                Value::Text("30".into()),
                Value::Int(1)
            ],
        ]
    );

    for bad in [
        "SEARCH adv REGEX '[a' LIMIT 5;",
        "SEARCH adv REGEX 'walrus' TEXT 'walrus';",
        "SEARCH adv REGEX 'walrus' VECTOR '[1.0, 0.0]';",
        "SEARCH adv FACET TERMS lang LIMIT 0;",
        "SEARCH adv FACET RANGE price START 10 END 0 WIDTH 1;",
        "SEARCH adv FACET BOGUS lang;",
        "SEARCH adv TEXT 'walrus' FACET TERMS lang;",
        "SEARCH adv FILTER location WITHIN 10 KM OF (100, 0);",
        "SEARCH adv FILTER location WITHIN -1 KM OF (0, 0);",
        "SEARCH adv FILTER location IN BBOX (50, 0, 40, 10);",
        "SEARCH adv FILTER location IN BBOX (0, 0, 10);",
        "CREATE SEARCH INDEX bad WITH (auto_refresh = true);",
        "CREATE SEARCH INDEX bad ON docs TEXT body WITH (auto_refresh = maybe);",
    ] {
        let err = execute_search_sql(&mut engine, bad, &[]).unwrap_err();
        assert!(matches!(err, SchemaError::ParseError(_)), "{bad}: {err:?}");
    }

    let filter = parse_filter_expression(
        "location WITHIN 20 KM OF (37.7749, -122.4194) AND location IN BBOX (37, -123, 38, -122)",
    )
    .unwrap();
    assert!(filter.matches(&filter_docs()[0]));
    assert!(!filter.matches(&filter_docs()[2]));
}

#[test]
fn incremental_refresh_applies_insert_update_delete_deltas() {
    let mut env = SimEnv::new(29, FaultConfig::lossless());
    let mut engine = seeded_engine(&mut env);
    execute_search_sql(
        &mut engine,
        "CREATE SEARCH INDEX live ON docs TEXT body VECTOR embedding METADATA lang, price, location;",
        &[],
    )
    .unwrap();

    engine
        .execute_sql(
            "INSERT INTO docs VALUES (5, 'fresh walrus', '[1.0, 0.0]', 'en', 99, '37.78,-122.40');
             UPDATE docs SET body = 'updated turtle', price = 77 WHERE id = 3;
             DELETE FROM docs WHERE id = 4;",
        )
        .unwrap();

    // Before refresh the stale snapshot still reflects the old rows.
    assert!(query_ids(&mut engine, "SEARCH live TEXT 'fresh' LIMIT 5;").is_empty());
    assert_eq!(
        query_ids(&mut engine, "SEARCH live TEXT 'turtle' LIMIT 5;"),
        vec!["3"]
    );

    let outcome = refresh_search_index(&mut engine, "live").unwrap();
    assert!(!outcome.full_rebuild);
    assert_eq!(outcome.applied_events, 3);

    assert_eq!(
        query_ids(&mut engine, "SEARCH live TEXT 'fresh' LIMIT 5;"),
        vec!["5"]
    );
    assert_eq!(
        query_ids(&mut engine, "SEARCH live TEXT 'updated' LIMIT 5;"),
        vec!["3"]
    );
    assert_eq!(
        query_ids(
            &mut engine,
            "SEARCH live VECTOR '[1.0, 0.0]' FILTER price = 77 LIMIT 5;"
        ),
        vec!["3"]
    );
    assert!(query_ids(&mut engine, "SEARCH live TEXT 'unrelated' LIMIT 5;").is_empty());

    let noop = refresh_search_index(&mut engine, "live").unwrap();
    assert!(!noop.full_rebuild);
    assert_eq!(noop.applied_events, 0);

    let forced = rebuild_search_index(&mut engine, "live").unwrap();
    assert!(forced.full_rebuild);
    assert_eq!(forced.applied_events, 0);
    assert_eq!(
        query_ids(&mut engine, "SEARCH live TEXT 'fresh' LIMIT 5;"),
        vec!["5"]
    );

    // Explicit SQL REFRESH remains compatible and also incrementally applies deltas.
    engine
        .execute_sql(
            "INSERT INTO docs VALUES (6, 'sql refresh walrus', '[0.0, 1.0]', 'fr', 12, '48.8566,2.3522');",
        )
        .unwrap();
    let refreshed = execute_search_sql(&mut engine, "SEARCH REFRESH live;", &[]).unwrap();
    assert_eq!(tag(&refreshed[0]), "SEARCH REFRESH");
    assert_eq!(
        query_ids(&mut engine, "SEARCH live TEXT 'sql' LIMIT 5;"),
        vec!["6"]
    );
    let full = execute_search_sql(&mut engine, "SEARCH REFRESH live FULL;", &[]).unwrap();
    assert_eq!(tag(&full[0]), "SEARCH REFRESH");
    assert_eq!(
        query_ids(&mut engine, "SEARCH live TEXT 'sql' LIMIT 5;"),
        vec!["6"]
    );
}

#[test]
fn auto_refresh_and_binding_persist_across_reopen() {
    let mut env = SimEnv::new(31, FaultConfig::lossless());
    {
        let mut engine = seeded_engine(&mut env);
        execute_search_sql(
            &mut engine,
            "CREATE SEARCH INDEX auto ON docs TEXT body METADATA lang, price, location WITH (auto_refresh = true);",
            &[],
        )
        .unwrap();
        engine
            .execute_sql(
                "INSERT INTO docs VALUES (7, 'brand new walrus', '[1.0, 0.0]', 'en', 42, '37.775,-122.419');",
            )
            .unwrap();
        assert_eq!(
            query_ids(&mut engine, "SEARCH auto TEXT 'brand' LIMIT 5;"),
            vec!["7"]
        );
        // A metadata filter still sees refreshed attributes without explicit REFRESH.
        assert_eq!(
            query_ids(
                &mut engine,
                "SEARCH auto REGEX 'walrus' FILTER price = 42 LIMIT 5;"
            ),
            vec!["7"]
        );
    }
    let mut reopened = TableEngine::open(&mut env, "advanced_search").unwrap();
    reopened
        .execute_sql(
            "INSERT INTO docs VALUES (8, 'post reopen walrus', '[0.0, 1.0]', 'fr', 55, '48.8566,2.3522');",
        )
        .unwrap();
    assert_eq!(
        query_ids(&mut reopened, "SEARCH auto TEXT 'reopen' LIMIT 5;"),
        vec!["8"]
    );
    let geo = execute_search_sql(
        &mut reopened,
        "SEARCH auto REGEX 'walrus' FILTER location IN BBOX (48.0, 2.0, 49.0, 3.0) LIMIT 5;",
        &[],
    )
    .unwrap();
    assert_eq!(ids(&geo[0]), vec!["8"]);
    let facets = execute_search_sql(
        &mut reopened,
        "SEARCH auto FILTER price >= 42 FACET TERMS lang LIMIT 5;",
        &[],
    )
    .unwrap();
    assert_eq!(
        rows(&facets[0]),
        &vec![
            vec![
                Value::Text("terms:lang".into()),
                Value::Text("en".into()),
                Value::Int(1)
            ],
            vec![
                Value::Text("terms:lang".into()),
                Value::Text("fr".into()),
                Value::Int(1)
            ],
        ]
    );
}

#[test]
fn refresh_falls_back_to_full_rebuild_when_cdc_cursor_expired() {
    let mut env = SimEnv::new(37, FaultConfig::lossless());
    let mut engine = seeded_engine(&mut env);
    execute_search_sql(
        &mut engine,
        "CREATE SEARCH INDEX pruned ON docs TEXT body METADATA lang, price;",
        &[],
    )
    .unwrap();
    engine
        .execute_sql(
            "INSERT INTO docs VALUES (9, 'one walrus', '[1.0, 0.0]', 'en', 1, '0,0');
             INSERT INTO docs VALUES (10, 'two walrus', '[1.0, 0.0]', 'en', 2, '0,0');",
        )
        .unwrap();
    engine.set_cdc_retention(Some(1)).unwrap();
    let outcome = refresh_search_index(&mut engine, "pruned").unwrap();
    assert!(outcome.full_rebuild);
    assert_eq!(
        query_ids(&mut engine, "SEARCH pruned TEXT 'one' LIMIT 5;"),
        vec!["9"]
    );
    assert_eq!(
        query_ids(&mut engine, "SEARCH pruned TEXT 'two' LIMIT 5;"),
        vec!["10"]
    );
}

#[test]
fn legacy_v1_binding_decodes_and_refreshes() {
    let mut env = SimEnv::new(41, FaultConfig::lossless());
    let mut engine = seeded_engine(&mut env);
    let mut index = SearchIndex::new(SearchIndexConfig::default()).unwrap();
    index
        .upsert(
            Document::new("1")
                .with_text("quick walrus")
                .with_attribute("lang", Value::Text("en".into()))
                .with_attribute("price", Value::Int(10)),
        )
        .unwrap();
    let snapshot = encode_snapshot(&index);
    let mut body = Vec::new();
    body.extend_from_slice(&0x4158_534du32.to_le_bytes());
    body.push(1u8); // binding v1
    for s in [Some("docs"), Some("body"), None] {
        match s {
            None => body.push(0),
            Some(text) => {
                body.push(1);
                body.extend_from_slice(&(text.len() as u32).to_le_bytes());
                body.extend_from_slice(text.as_bytes());
            }
        }
    }
    body.extend_from_slice(&2u32.to_le_bytes());
    for col in ["lang", "price"] {
        body.extend_from_slice(&(col.len() as u32).to_le_bytes());
        body.extend_from_slice(col.as_bytes());
    }
    body.extend_from_slice(&(snapshot.len() as u32).to_le_bytes());
    body.extend_from_slice(&snapshot);
    let crc = crc32c(&body);
    body.extend_from_slice(&crc.to_le_bytes());
    let key = b"__cat:search:index:legacy".to_vec();
    axion_storage::StorageEngine::put(engine.store_mut(), &key, &body).unwrap();
    engine.store_mut().flush().unwrap();

    let show = execute_search_sql(&mut engine, "SHOW SEARCH INDEXES;", &[]).unwrap();
    assert_eq!(rows(&show[0])[0][0], Value::Text("legacy".into()));

    // v1 has no cursor, so refresh performs a full rebuild from the bound table and
    // upgrades the stored binding to v2.
    assert_eq!(
        query_ids(&mut engine, "SEARCH legacy TEXT 'walrus' LIMIT 5;"),
        vec!["1"]
    );
    let outcome = refresh_search_index(&mut engine, "legacy").unwrap();
    assert!(outcome.full_rebuild);
    assert_eq!(
        query_ids(&mut engine, "SEARCH legacy TEXT 'walrus' LIMIT 5;"),
        vec!["2", "1"]
    );
    // New rows after upgrade are applied incrementally.
    engine
        .execute_sql(
            "INSERT INTO docs VALUES (11, 'legacy upgraded walrus', '[1.0, 0.0]', 'en', 3, '0,0');",
        )
        .unwrap();
    let outcome = refresh_search_index(&mut engine, "legacy").unwrap();
    assert!(!outcome.full_rebuild);
    assert_eq!(outcome.applied_events, 1);
    assert_eq!(
        query_ids(&mut engine, "SEARCH legacy TEXT 'upgraded' LIMIT 5;"),
        vec!["11"]
    );
}
