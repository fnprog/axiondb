use std::collections::BTreeMap;

use axion_hal::{crc32c, Environment, FaultConfig, SimEnv};
use axion_schema::Value;
use axion_search::{
    decode_snapshot, encode_snapshot, tokenize, Bm25Index, Bm25Params, DistanceMetric, Document,
    Filter, HybridMethod, IvfConfig, SearchError, SearchIndex, SearchIndexConfig, SearchQuery,
    VectorIndex,
};

fn approx(actual: f64, expected: f64) {
    assert!(
        (actual - expected).abs() < 1e-5,
        "expected {expected}, got {actual}"
    );
}

#[test]
fn tokenizer_splits_and_lowercases_deterministically() {
    assert_eq!(
        tokenize("Quick_Brown-fox  Café\t42! does-does"),
        vec!["quick", "brown", "fox", "café", "42", "does", "does"]
    );
    assert!(tokenize("  --- ").is_empty());
}

#[test]
fn bm25_ranks_relevant_documents_and_respects_filters() {
    let mut docs = BTreeMap::new();
    docs.insert(
        "d1".to_string(),
        Document::new("d1").with_text("quick brown fox"),
    );
    docs.insert(
        "d2".to_string(),
        Document::new("d2").with_text("quick walrus walrus walrus"),
    );
    docs.insert(
        "d3".to_string(),
        Document::new("d3").with_text("slow turtle"),
    );
    docs.insert("d4".to_string(), Document::new("d4"));

    let index = Bm25Index::build(&docs, Bm25Params::default());
    assert_eq!(index.doc_count(), 3);
    assert_eq!(index.term_count(), 6);

    let walrus = index.search("walrus", None);
    assert_eq!(walrus.len(), 1);
    assert_eq!(walrus[0].0, "d2");

    let quick = index.search("quick", None);
    assert_eq!(quick.len(), 2);
    assert_eq!(quick[0].0, "d1");
    assert!(quick[0].1 > quick[1].1);

    let filtered = index.search("quick", Some(&|id| id == "d1"));
    assert_eq!(filtered.len(), 1);
    assert_eq!(filtered[0].0, "d1");

    assert!(index.search("missing", None).is_empty());
    assert!(index.search("", None).is_empty());
}

#[test]
fn filters_cover_comparisons_boolean_composition_and_missing_attributes() {
    let doc = Document::new("a")
        .with_attribute("lang", Value::Text("en".to_string()))
        .with_attribute("price", Value::Int(10))
        .with_attribute("score", Value::Float(1.5));

    assert!(Filter::eq("lang", Value::Text("en".to_string())).matches(&doc));
    assert!(!Filter::ne("lang", Value::Text("en".to_string())).matches(&doc));
    assert!(Filter::ne("lang", Value::Text("fr".to_string())).matches(&doc));
    assert!(Filter::lt("price", Value::Int(11)).matches(&doc));
    assert!(Filter::le("price", Value::Int(10)).matches(&doc));
    assert!(Filter::gt("score", Value::Float(1.0)).matches(&doc));
    assert!(Filter::ge("score", Value::Float(1.5)).matches(&doc));
    assert!(Filter::in_list(
        "lang",
        vec![Value::Text("fr".to_string()), Value::Text("en".to_string())]
    )
    .matches(&doc));
    assert!(Filter::and(vec![
        Filter::eq("lang", Value::Text("en".to_string())),
        Filter::ge("price", Value::Int(10)),
    ])
    .matches(&doc));
    assert!(Filter::or(vec![
        Filter::eq("lang", Value::Text("fr".to_string())),
        Filter::gt("price", Value::Int(9)),
    ])
    .matches(&doc));
    assert!(Filter::not(Filter::eq("lang", Value::Text("fr".to_string()))).matches(&doc));

    // Missing attributes never satisfy direct predicates, but negation can.
    assert!(!Filter::eq("missing", Value::Int(1)).matches(&doc));
    assert!(!Filter::ne("missing", Value::Int(1)).matches(&doc));
    assert!(Filter::not(Filter::eq("missing", Value::Int(1))).matches(&doc));
}

#[test]
fn exact_vector_search_supports_all_metrics() {
    let mut docs = BTreeMap::new();
    docs.insert(
        "a".to_string(),
        Document::new("a").with_vector(vec![1.0, 0.0]),
    );
    docs.insert(
        "b".to_string(),
        Document::new("b").with_vector(vec![0.0, 1.0]),
    );
    docs.insert(
        "c".to_string(),
        Document::new("c").with_vector(vec![-1.0, 0.0]),
    );

    let cosine = VectorIndex::build(&docs, DistanceMetric::Cosine, &IvfConfig::default()).unwrap();
    let hits = cosine.search(&[1.0, 0.0], 3, None).unwrap();
    assert_eq!(
        hits.iter().map(|(id, _)| id.as_str()).collect::<Vec<_>>(),
        vec!["a", "b", "c"]
    );
    approx(hits[0].1, 1.0);
    approx(hits[1].1, 0.0);
    approx(hits[2].1, -1.0);
    assert!(cosine.contains("b"));

    let dot = VectorIndex::build(&docs, DistanceMetric::Dot, &IvfConfig::default()).unwrap();
    let hits = dot.search(&[1.0, 0.0], 2, None).unwrap();
    assert_eq!(hits[0].0, "a");
    approx(hits[0].1, 1.0);
    approx(hits[1].1, 0.0);

    let l2 = VectorIndex::build(&docs, DistanceMetric::L2, &IvfConfig::default()).unwrap();
    let hits = l2.search(&[1.0, 0.0], 3, None).unwrap();
    assert_eq!(hits[0].0, "a");
    approx(hits[0].1, 0.0);
    approx(hits[1].1, -2.0f64.sqrt());
    approx(hits[2].1, -2.0);

    let err = cosine.search(&[1.0, 0.0, 0.0], 1, None).unwrap_err();
    assert_eq!(
        err,
        SearchError::InvalidVectorDim {
            expected: 2,
            got: 3
        }
    );
}

#[test]
fn vector_validation_rejects_bad_documents_and_config() {
    let mut docs = BTreeMap::new();
    docs.insert(
        "a".to_string(),
        Document::new("a").with_vector(vec![1.0]),
    );
    docs.insert(
        "b".to_string(),
        Document::new("b").with_vector(vec![1.0, 2.0]),
    );
    let err = VectorIndex::build(&docs, DistanceMetric::Cosine, &IvfConfig::default()).unwrap_err();
    assert!(matches!(
        err,
        SearchError::InvalidVectorDim {
            expected: 1,
            got: 2
        }
    ));

    assert!(matches!(
        VectorIndex::build(&BTreeMap::new(), DistanceMetric::Cosine, &IvfConfig::default())
            .unwrap()
            .search(&[], 1, None),
        Err(SearchError::InvalidVector(_))
    ));
    assert!(matches!(
        VectorIndex::build(&BTreeMap::new(), DistanceMetric::Cosine, &IvfConfig::default())
            .unwrap()
            .search(&[f32::NAN], 1, None),
        Err(SearchError::InvalidVector(_))
    ));

    let bad_config = SearchIndexConfig {
        ivf: IvfConfig {
            clusters: Some(2),
            nprobe: 0,
            rerank: None,
        },
        ..SearchIndexConfig::default()
    };
    assert!(matches!(
        SearchIndex::new(bad_config),
        Err(SearchError::InvalidConfig(_))
    ));
}

fn clustered_docs() -> BTreeMap<String, Document> {
    let centers = [(0.0f32, 0.0f32), (10.0, 0.0), (0.0, 10.0), (10.0, 10.0)];
    let mut docs = BTreeMap::new();
    for (c, (cx, cy)) in centers.iter().enumerate() {
        for i in 0..15 {
            let id = format!("c{c}-{i:02}");
            let dx = (i as f32) * 0.01;
            let dy = (i as f32) * 0.02;
            docs.insert(
                id.clone(),
                Document::new(id).with_vector(vec![*cx + dx, *cy + dy]),
            );
        }
    }
    docs
}

#[test]
fn ivf_full_probe_matches_exact_and_approximate_finds_nearest_cluster() {
    let docs = clustered_docs();
    let exact = VectorIndex::build(&docs, DistanceMetric::L2, &IvfConfig::default()).unwrap();
    let ivf_config = IvfConfig {
        clusters: Some(4),
        nprobe: 4,
        rerank: None,
    };
    let ivf = VectorIndex::build(&docs, DistanceMetric::L2, &ivf_config).unwrap();

    for query in [
        vec![0.03, 0.04],
        vec![9.97, 0.01],
        vec![0.02, 9.98],
        vec![9.99, 9.99],
    ] {
        let exact_hits = exact.search(&query, 5, None).unwrap();
        let ivf_hits = ivf.search(&query, 5, None).unwrap();
        assert_eq!(exact_hits, ivf_hits);
    }

    let approximate = VectorIndex::build(
        &docs,
        DistanceMetric::L2,
        &IvfConfig {
            clusters: Some(0),
            nprobe: 2,
            rerank: Some(32),
        },
    )
    .unwrap();
    let hits = approximate.search(&[0.05, 0.05], 3, None).unwrap();
    assert_eq!(hits[0].0, "c0-03");
    let hits = approximate.search(&[9.95, 9.95], 3, None).unwrap();
    assert!(hits.iter().any(|(id, _)| id.starts_with("c3-")));
}

#[test]
fn hybrid_rrf_weighted_and_filter_paths_work() {
    let config = SearchIndexConfig {
        metric: DistanceMetric::Cosine,
        ..SearchIndexConfig::default()
    };
    let mut index = SearchIndex::new(config).unwrap();
    index
        .upsert(
            Document::new("vec")
                .with_vector(vec![1.0, 0.0])
                .with_text("unrelated words")
                .with_attribute("lang", Value::Text("en".to_string())),
        )
        .unwrap();
    index
        .upsert(
            Document::new("txt")
                .with_vector(vec![0.0, 1.0])
                .with_text("walrus walrus walrus")
                .with_attribute("lang", Value::Text("fr".to_string())),
        )
        .unwrap();
    index
        .upsert(
            Document::new("both")
                .with_vector(vec![0.9, 0.1])
                .with_text("walrus near vector")
                .with_attribute("lang", Value::Text("en".to_string())),
        )
        .unwrap();

    let rrf = index
        .search(
            &SearchQuery::new()
                .by_vector(vec![1.0, 0.0])
                .by_text("walrus")
                .limit(2),
        )
        .unwrap();
    assert_eq!(rrf.len(), 2);
    assert_eq!(rrf[0].id, "both");
    assert!(rrf.iter().all(|hit| hit.score > 0.0));

    let weighted = index
        .search(
            &SearchQuery::new()
                .by_vector(vec![1.0, 0.0])
                .by_text("walrus")
                .hybrid(HybridMethod::Weighted {
                    vector_weight: 0.0,
                    text_weight: 1.0,
                })
                .filter(Filter::eq("lang", Value::Text("fr".to_string())))
                .limit(2),
        )
        .unwrap();
    assert_eq!(weighted.len(), 1);
    assert_eq!(weighted[0].id, "txt");
    assert_eq!(weighted[0].vector_score, Some(0.0));
    assert!(weighted[0].text_score.unwrap() > 0.0);

    let text_only = index
        .search(&SearchQuery::new().by_text("walrus").limit(10))
        .unwrap();
    assert_eq!(
        text_only
            .iter()
            .map(|hit| hit.id.as_str())
            .collect::<Vec<_>>(),
        vec!["txt", "both"]
    );

    let vector_only = index
        .search(&SearchQuery::new().by_vector(vec![1.0, 0.0]).limit(1))
        .unwrap();
    assert_eq!(vector_only.len(), 1);
    assert_eq!(vector_only[0].id, "vec");

    assert_eq!(
        index
            .search(&SearchQuery::new().by_text("walrus").limit(0))
            .unwrap(),
        Vec::new()
    );
    assert!(matches!(
        index.search(&SearchQuery::new()),
        Err(SearchError::InvalidQuery(_))
    ));
    assert!(matches!(
        index.search(
            &SearchQuery::new()
                .by_vector(vec![1.0, 0.0])
                .by_text("walrus")
                .hybrid(HybridMethod::Weighted {
                    vector_weight: 0.0,
                    text_weight: 0.0
                })
        ),
        Err(SearchError::InvalidQuery(_))
    ));
}

#[test]
fn upsert_delete_and_rebuild_keep_indexes_consistent() {
    let mut index = SearchIndex::default();
    index
        .upsert(Document::new("a").with_text("alpha beta").with_vector(vec![1.0, 0.0]))
        .unwrap();
    index
        .upsert(Document::new("b").with_text("beta gamma").with_vector(vec![0.0, 1.0]))
        .unwrap();

    let hits = index
        .search(&SearchQuery::new().by_text("alpha").limit(5))
        .unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].id, "a");

    index
        .upsert(Document::new("a").with_text("delta").with_vector(vec![1.0, 0.0]))
        .unwrap();
    assert!(index
        .search(&SearchQuery::new().by_text("alpha").limit(5))
        .unwrap()
        .is_empty());
    assert_eq!(
        index
            .search(&SearchQuery::new().by_text("delta").limit(5))
            .unwrap()[0]
            .id,
        "a"
    );

    assert!(index.delete("b"));
    assert!(!index.delete("b"));
    let vector_hits = index
        .search(&SearchQuery::new().by_vector(vec![0.0, 1.0]).limit(5))
        .unwrap();
    assert_eq!(vector_hits.len(), 1);
    assert_eq!(vector_hits[0].id, "a");

    // Removing the final vector resets the dimension so a new shape can be inserted.
    assert!(index.delete("a"));
    index
        .upsert(Document::new("c").with_vector(vec![1.0, 2.0, 3.0]))
        .unwrap();
    assert_eq!(index.vector_dims(), Some(3));
    assert!(matches!(
        index.upsert(Document::new("bad").with_vector(vec![1.0])),
        Err(SearchError::InvalidVectorDim {
            expected: 3,
            got: 1
        })
    ));
    assert!(matches!(
        index.upsert(Document::new("").with_text("empty id")),
        Err(SearchError::InvalidDocument(_))
    ));
}

#[test]
fn snapshot_roundtrip_through_sim_env_and_corruption_detection() {
    let mut index = SearchIndex::new(SearchIndexConfig {
        metric: DistanceMetric::Dot,
        bm25: Bm25Params { k1: 1.5, b: 0.5 },
        ivf: IvfConfig {
            clusters: Some(2),
            nprobe: 2,
            rerank: Some(16),
        },
    })
    .unwrap();
    let mut doc = Document::new("d1")
        .with_text("quick walrus")
        .with_vector(vec![1.0, 0.0]);
    doc.attributes.insert("int".to_string(), Value::Int(-7));
    doc.attributes
        .insert("float".to_string(), Value::Float(2.5));
    doc.attributes.insert("bool".to_string(), Value::Bool(true));
    doc.attributes
        .insert("text".to_string(), Value::Text("hello".to_string()));
    doc.attributes
        .insert("blob".to_string(), Value::Blob(vec![1, 2, 3]));
    doc.attributes.insert("null".to_string(), Value::Null);
    index.upsert(doc).unwrap();
    index
        .upsert(Document::new("d2").with_text("slow turtle").with_vector(vec![0.0, 1.0]))
        .unwrap();

    let mut env = SimEnv::new(42, FaultConfig::lossless());
    index.save(&mut env, "search-index.snap").unwrap();
    assert!(env.file_exists("search-index.snap"));
    assert!(!env.file_exists("search-index.snap.tmp"));
    let mut loaded = SearchIndex::load(&mut env, "search-index.snap").unwrap();
    assert_eq!(loaded.len(), 2);
    assert_eq!(loaded.config(), index.config());
    assert_eq!(
        loaded.document("d1").unwrap().attributes.get("blob"),
        Some(&Value::Blob(vec![1, 2, 3]))
    );

    let query = SearchQuery::new()
        .by_vector(vec![1.0, 0.0])
        .by_text("walrus")
        .limit(2);
    assert_eq!(
        loaded.search(&query).unwrap(),
        index.search(&query).unwrap()
    );

    let encoded = encode_snapshot(&index);
    let decoded = decode_snapshot(&encoded).unwrap();
    assert_eq!(decoded.len(), 2);

    let mut corrupted = encoded.clone();
    corrupted[10] ^= 0xff;
    assert!(matches!(
        decode_snapshot(&corrupted),
        Err(SearchError::CorruptSnapshot(_))
    ));
    assert!(matches!(
        decode_snapshot(&encoded[..encoded.len() - 1]),
        Err(SearchError::CorruptSnapshot(_))
    ));

    // Change the version byte and recompute the checksum to hit version validation.
    let mut bad_version = encoded.clone();
    bad_version[4] = 99;
    let crc = crc32c(&bad_version[..bad_version.len() - 4]);
    let len = bad_version.len();
    bad_version[len - 4..].copy_from_slice(&crc.to_le_bytes());
    assert!(matches!(
        decode_snapshot(&bad_version),
        Err(SearchError::CorruptSnapshot(_))
    ));
}
